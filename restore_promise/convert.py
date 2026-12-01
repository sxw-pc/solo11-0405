"""Generation conversion into equivalence-validated new-format copies.

The original snapshot bytes and the bytes referenced by existing promises are
never rewritten.  A conversion produces *additional* encodings in
``converted_contents``, each traced to its source node, source encoding and the
interpreter that produced it, and accepted only when replaying the whole chain
through the new encoding reproduces the independently registered logical
digests.  An interrupted conversion leaves only individually validated
artifacts behind; pending nodes have no readable converted copy, so retiring
the old interpreter while a job is half-done cannot make an old promise look
valid.
"""
from .store import row, decision
from . import codec
from .snapshot import ancestors, reconstruct_chain


def _plan_nodes(con, chain, target_interpreter):
    plan = []
    for node in reversed(chain):  # root-first so replay order matches ancestry
        original = row(con, 'SELECT * FROM snapshot_contents WHERE snapshot_id=?',
                       (node['id'],))
        if original is None:
            plan.append((node['id'], None, 'bare'))
        elif original['interpreter'] == target_interpreter:
            plan.append((node['id'], original, 'unchanged'))
        else:
            plan.append((node['id'], original, 'convert'))
    return plan


def prepare(con, p):
    job_id = p['id']
    if row(con, 'SELECT id FROM conversions WHERE id=?', (job_id,)):
        return {'status': 'rejected', 'reason': 'conversion_exists'}
    target = row(con, 'SELECT * FROM interpreters WHERE interpreter=?',
                 (p['target_interpreter'],))
    if not target:
        return {'status': 'rejected', 'reason': 'interpreter_unavailable'}
    if target['state'] != 'active':
        return {'status': 'rejected', 'reason': 'interpreter_retired'}
    chain, error = ancestors(con, p['snapshot_id'])
    if error:
        return {'status': 'rejected', 'reason': error}
    baseline = reconstruct_chain(con, chain, registry_gate=False)
    if baseline.get('error'):
        return {'status': 'rejected', 'reason': baseline['error'],
                'snapshot_id': baseline.get('snapshot_id')}
    baseline_digest = baseline['nodes'][0]['logical_digest']
    con.execute('INSERT INTO conversions VALUES(?,?,?,?,?)',
                (job_id, p['target_interpreter'], 'preparing',
                 baseline_digest, p['event_id']))
    for sid, original, kind in _plan_nodes(con, chain, p['target_interpreter']):
        if kind == 'convert':
            con.execute('INSERT INTO conversion_nodes VALUES(?,?,?,?,?)',
                        (job_id, sid, original['encoding_id'], None, 'pending'))
    return _advance(con, p, chain, {n['snapshot_id']: n['logical_digest']
                                    for n in baseline['nodes']})


def resume(con, p):
    job = row(con, 'SELECT * FROM conversions WHERE id=?', (p['id'],))
    if not job:
        return {'status': 'rejected', 'reason': 'unknown_conversion'}
    if job['status'] != 'interrupted':
        return {'status': 'rejected', 'reason': 'conversion_not_interrupted'}
    chain, error = ancestors(con, p['snapshot_id'])
    if error:
        return {'status': 'rejected', 'reason': error}
    baseline = reconstruct_chain(con, chain, registry_gate=False)
    if baseline.get('error'):
        return {'status': 'rejected', 'reason': baseline['error']}
    return _advance(con, p, chain, {n['snapshot_id']: n['logical_digest']
                                    for n in baseline['nodes']})


def _advance(con, p, chain, baseline_digests):
    job = row(con, 'SELECT * FROM conversions WHERE id=?', (p['id'],))
    target = row(con, 'SELECT * FROM interpreters WHERE interpreter=?',
                 (job['target_interpreter'],))
    interrupt_after = p.get('interrupt_after')
    overrides = {}
    # Re-apply every artifact already produced by this job before continuing.
    for item in con.execute('SELECT * FROM conversion_nodes WHERE conversion_id=? ORDER BY rowid',
                            (p['id'],)):
        if item['status'] == 'done':
            converted = row(con, 'SELECT * FROM converted_contents WHERE snapshot_id=? AND encoding_id=?',
                            (item['snapshot_id'], item['converted_encoding_id']))
            overrides[item['snapshot_id']] = converted
    converted_now = []
    processed = 0
    for item in con.execute('SELECT * FROM conversion_nodes WHERE conversion_id=? ORDER BY rowid',
                            (p['id'],)):
        if item['status'] != 'pending':
            continue
        sid = item['snapshot_id']
        original = row(con, 'SELECT * FROM snapshot_contents WHERE snapshot_id=?', (sid,))
        try:
            _header, delta = codec.decode(original['payload'])
            if target['format'] == codec.FORMAT_SPARSE:
                # Re-encode the interpreter-neutral delta.  Every explicit
                # delete is carried over as its own tombstone segment.
                segments = codec.convert_legacy_delta(delta)
                new_payload = codec.encode_sparse(target['version'], segments)
            else:
                raise codec.FormatError('unknown_format', target['format'])
            candidate_header, _ = codec.decode(new_payload)
        except codec.FormatError as exc:
            con.execute('UPDATE conversions SET status="failed" WHERE id=?', (p['id'],))
            con.execute('UPDATE conversion_nodes SET status="failed" WHERE conversion_id=? AND snapshot_id=?',
                        (p['id'], sid))
            return {'status': 'rejected', 'reason': exc.code, 'snapshot_id': sid}
        new_encoding = codec.encoding_identity(new_payload)
        # Replay the WHOLE chain with every converted artifact in place and
        # compare against the reference logical digest for this node.
        candidate = {'snapshot_id': sid, 'payload': new_payload,
                     'encoding_id': new_encoding, 'format': candidate_header['format'],
                     'interpreter': candidate_header['interpreter'],
                     'logical_digest': None}
        check = reconstruct_chain(con, chain, {**overrides, sid: candidate},
                                  registry_gate=False, skip_digest_check=True)
        if check.get('error'):
            con.execute('UPDATE conversions SET status="failed" WHERE id=?', (p['id'],))
            con.execute('UPDATE conversion_nodes SET status="failed" WHERE conversion_id=? AND snapshot_id=?',
                        (p['id'], sid))
            return {'status': 'rejected', 'reason': check['error'], 'snapshot_id': sid}
        node_view = next(n for n in check['nodes'] if n['snapshot_id'] == sid)
        if node_view['logical_digest'] != baseline_digests[sid]:
            con.execute('UPDATE conversions SET status="failed" WHERE id=?', (p['id'],))
            con.execute('UPDATE conversion_nodes SET status="failed" WHERE conversion_id=? AND snapshot_id=?',
                        (p['id'], sid))
            return {'status': 'rejected', 'reason': 'equivalence_check_failed',
                    'snapshot_id': sid}
        con.execute('''INSERT INTO converted_contents
            VALUES(?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(snapshot_id,encoding_id) DO UPDATE SET
            payload=excluded.payload,validated=1''',
                    (sid, new_payload, new_encoding, candidate_header['format'],
                     candidate_header['interpreter'], candidate_header['version'],
                     original['encoding_id'], original['interpreter'],
                     node_view['logical_digest'], 1, p['event_id']))
        con.execute('''UPDATE conversion_nodes SET status="done",converted_encoding_id=?
            WHERE conversion_id=? AND snapshot_id=?''',
                    (new_encoding, p['id'], sid))
        overrides[sid] = {'snapshot_id': sid, 'payload': new_payload,
                          'encoding_id': new_encoding, 'format': candidate_header['format'],
                          'interpreter': candidate_header['interpreter'],
                          'logical_digest': node_view['logical_digest']}
        converted_now.append({'snapshot_id': sid, 'source_encoding_id': original['encoding_id'],
                              'source_interpreter': original['interpreter'],
                              'encoding_id': new_encoding,
                              'interpreter': candidate_header['interpreter']})
        processed += 1
        if interrupt_after is not None and processed >= interrupt_after:
            con.execute('UPDATE conversions SET status="interrupted" WHERE id=?', (p['id'],))
            result = {'status': 'interrupted', 'conversion_id': p['id'],
                      'converted': converted_now,
                      'pending': [x['snapshot_id'] for x in con.execute(
                          'SELECT snapshot_id FROM conversion_nodes WHERE conversion_id=? AND status="pending"',
                          (p['id'],))]}
            decision(con, p['snapshot_id'], '格式代际转换（中断）', 'interrupted', result)
            return result
    tip_digest = baseline_digests[chain[0]['id']]
    con.execute('UPDATE conversions SET status="completed" WHERE id=?', (p['id'],))
    result = {'status': 'completed', 'conversion_id': p['id'],
              'target_interpreter': job['target_interpreter'],
              'converted': converted_now,
              'baseline_digest': job['baseline_digest'], 'logical_digest': tip_digest}
    decision(con, p['snapshot_id'], '格式代际转换（等价验证）', 'completed', result)
    return result
