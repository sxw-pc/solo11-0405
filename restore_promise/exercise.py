"""Reconstruct the promised chain from real bytes and record a durable proof.

An exercise never trusts the top-level ``checksum`` field as the pass itself.
It serves actual bytes from a locally synthesised read-only medium, seals every
segment, and only a *complete, generation-consistent* view of the promise's
ancestor chain may support a passing proof.

Read protocols
--------------
``lease`` (default)
    The exerciser takes a fixed read lease over every ancestor for the whole
    view, verifies each segment against the leased generation, and rechecks the
    generations before accepting the picture.  A replacement aimed at a leased
    snapshot waits until the lease is released, so the view is one explainable
    picture and never a splice of pre-/post-replacement bytes.  Conflicting
    replacement waits; the exercise does not retry.
``reread``
    Segments are verified one by one against the generation seen at the start
    of the attempt, and all generations are rechecked when the view is complete.
    Replacement may proceed during the read; a moved generation discards the
    partial picture and the view is retried once from the new generation.  The
    replacement is never blocked, but it may cost a reread.  A second failure to
    obtain one coherent picture fails the exercise instead of fabricating a
    spliced success.

Reuse rules
-----------
A sealed *ancestor read proof* is shared between exercises only when both its
``media_generation`` and its byte-for-byte content hash still match the present
medium.  Two promises on different branches therefore read their common root
once; a stable snapshot id whose underlying medium was replaced or re-hosted
does not inherit the old "verified" stamp.  A failure on one branch touches only
the promise that committed debt there.

Every run persists a ``read_views`` row bound to the promise id *and version*,
linking the ancestor proofs it used.  An older version's view or proof can never
be presented for a newer version; ``report`` revalidates the exact stored bytes
and the current generations before calling a proof valid.

The evidence returned and journalled shows actual bytes (per-segment sha256),
read counts (``reads`` for this run, cumulative ``access_count`` per ancestor,
``shared_reads``), the generation map, and the sealed proofs -- not merely a
cache-hit rate.
"""
import hashlib
import json

from .store import row, rows, decision
from .snapshot import ancestors
from .promise import digest, proof_bound_to_version
from .content import ContentSource, SEGMENT_SIZE, content_identity, content_checksum

PROTOCOLS = ('lease', 'reread')


def _segment_bounds(medium):
    length = medium['byte_length'] or 0
    count = max(1, (length + SEGMENT_SIZE - 1) // SEGMENT_SIZE)
    bounds = [round(index * length / count) for index in range(count + 1)]
    return [(index, bounds[index], bounds[index + 1]) for index in range(count)]


def _content_digest(proofs):
    payload = [(proof['snapshot_id'], proof['media_generation'], proof['content_hash'])
               for proof in sorted(proofs, key=lambda item: item['snapshot_id'])]
    return hashlib.sha256(json.dumps(payload, separators=(',', ':')).encode()).hexdigest()


def _joined(con, read_id):
    segments = rows(con, 'SELECT * FROM ancestor_read_segments WHERE read_id=? ORDER BY segment',
                    (read_id,))
    if not segments:
        return None
    return b''.join(bytes.fromhex(seg['byte_hex']) for seg in segments)


# --- sealed per-ancestor reads ---------------------------------------------

def current_ancestor_read(con, node, generation=None):
    """A sealed read proof for one ancestor that still matches the medium.

    ``generation`` pins the required medium generation (used under a lease);
    otherwise the present medium generation must match.  Content hash is always
    re-derived from the stored bytes.
    """
    medium = row(con, 'SELECT * FROM content_mediums WHERE snapshot_id=?', (node['id'],))
    if not medium:
        return None
    wanted = medium['media_generation'] if generation is None else generation
    for proof in rows(con, 'SELECT * FROM ancestor_reads WHERE snapshot_id=? AND status="passed"'
                           ' ORDER BY at_time DESC,id DESC', (node['id'],)):
        if proof['media_generation'] != wanted:
            continue
        if proof['content_hash'] != medium['content_hash']:
            continue
        joined = _joined(con, proof['id'])
        if joined is None or hashlib.sha256(joined).hexdigest() != proof['content_hash']:
            continue
        # A proof of bytes that do not match the ledger's trusted content never
        # becomes a reusable "verified" stamp, even if the medium agrees with it.
        if content_identity(node) != proof['content_hash']:
            continue
        return proof
    return None


def _read_node(source, node, expected_generation):
    """Serve every segment of one ancestor once.

    Returns ``(segments, events, coherent)``.  ``coherent`` is false when any
    segment was served from a generation other than ``expected_generation`` or
    the medium moved by the end of the read.
    """
    segments = []
    events = []
    coherent = True
    medium = source.medium(node)
    for index, start, end in _segment_bounds(medium):
        info = source.read(node, index, start, end)
        events.append({key: info[key] for key in
                       ('snapshot_id', 'segment', 'offset', 'length', 'generation', 'sha256')})
        if info['generation'] != expected_generation:
            coherent = False
            break
        segments.append({'segment': index, 'offset': start, 'length': info['length'],
                         'sha256': info['sha256'], 'byte_hex': info['byte_hex']})
    if source.medium(node)['media_generation'] != expected_generation:
        coherent = False
    return segments, events, coherent


def _seal_read(con, node, segments, generation, protocol, at_time):
    joined = b''.join(bytes.fromhex(seg['byte_hex']) for seg in segments)
    content_hash = hashlib.sha256(joined).hexdigest()
    # The proof is only "passed" when the served bytes match the ledger's
    # trusted content identity; otherwise it is retained as failed evidence and
    # can never be reused by a later exercise.
    status = 'passed' if content_hash == content_identity(node) else 'failed'
    read_id = f"read:{node['id']}:{generation}:{content_hash[:16]}"
    if not row(con, 'SELECT id FROM ancestor_reads WHERE id=?', (read_id,)):
        con.execute('INSERT INTO ancestor_reads(id,snapshot_id,media_generation,content_hash,'
                    'reads,protocol,status,at_time) VALUES(?,?,?,?,?,?,?,?)',
                    (read_id, node['id'], generation, content_hash, len(segments),
                     protocol, status, at_time))
        for seg in segments:
            con.execute('INSERT INTO ancestor_read_segments(read_id,segment,offset,length,'
                        'sha256,byte_hex) VALUES(?,?,?,?,?,?)',
                        (read_id, seg['segment'], seg['offset'], seg['length'],
                         seg['sha256'], seg['byte_hex']))
    return row(con, 'SELECT * FROM ancestor_reads WHERE id=?', (read_id,))


# --- assembling one complete, generation-consistent view -------------------

def _lease_view(con, source, chain, at_time):
    """Read every ancestor under one fixed lease (replacements wait)."""
    proofs = []
    events = []
    takeover = []
    reads = shared = 0
    with source.lease([node['id'] for node in chain]) as fixed:
        for node in chain:
            proof = current_ancestor_read(con, node, fixed[node['id']])
            if proof:
                shared += 1
                proofs.append(proof)
                continue
            segments, node_events, coherent = _read_node(source, node, fixed[node['id']])
            events.extend(node_events)
            reads += len(node_events)
            if not coherent:
                takeover.append({'snapshot_id': node['id'], 'expected': fixed[node['id']],
                                 'observed': source.medium(node)['media_generation']})
                continue
            proofs.append(_seal_read(con, node, segments, fixed[node['id']], 'lease', at_time))
        # End-of-view generation recheck: a replacement that ignored the lease
        # (out-of-band/forced) invalidates the whole picture even if it landed
        # after an ancestor was already read.  Rehosting identical bytes still
        # counts as a moved generation, so the old view cannot be reused.
        end = source.generations([node['id'] for node in chain])
        moved = {sid: end[sid] for sid in fixed if end[sid] != fixed[sid]}
        for sid, generation in moved.items():
            takeover.append({'snapshot_id': sid, 'expected': fixed[sid], 'observed': generation})
        # The view is verified while the lease still holds, against the leased
        # content identity, before any deferred replacement is applied.
        problems = _verify_bytes(con, chain, proofs)
        if takeover:
            problems = sorted(set(problems) | {'content_replaced_during_read'})
        generations = dict(fixed)
    deferred = list(source.applied_deferred)
    return proofs, takeover, events, reads, shared, problems, generations, deferred


def _reread_view(con, source, chain, at_time):
    """Read every ancestor allowing replacement; recheck generations and retry."""
    proofs = []
    events = []
    takeover = []
    reads = shared = 0
    problems = []
    generations = {}
    for attempt in (1, 2):
        start = source.generations([node['id'] for node in chain])
        attempt_proofs = []
        attempt_events = []
        attempt_takeover = []
        attempt_reads = attempt_shared = 0
        coherent = True
        for node in chain:
            proof = current_ancestor_read(con, node, start[node['id']])
            if proof:
                attempt_shared += 1
                attempt_proofs.append(proof)
                continue
            segments, node_events, ok = _read_node(source, node, start[node['id']])
            attempt_events.extend(node_events)
            attempt_reads += len(node_events)
            if not ok:
                attempt_takeover.append({'snapshot_id': node['id'], 'attempt': attempt,
                                         'expected': start[node['id']],
                                         'observed': source.medium(node)['media_generation']})
                coherent = False
                break
            attempt_proofs.append(_seal_read(con, node, segments, start[node['id']],
                                             'reread', at_time))
        if coherent:
            end = source.generations([node['id'] for node in chain])
            moved = {sid: end[sid] for sid in start if end[sid] != start[sid]}
            if moved:
                coherent = False
                attempt_takeover.append({'snapshot_id': next(iter(moved)), 'attempt': attempt,
                                         'expected': start[next(iter(moved))],
                                         'observed': moved[next(iter(moved))]})
        proofs = attempt_proofs
        events.extend(attempt_events)
        takeover.extend(attempt_takeover)
        reads += attempt_reads
        shared = attempt_shared
        generations = start
        if coherent:
            problems = _verify_bytes(con, chain, proofs)
            break
        problems = ['content_replaced_during_read']
    return proofs, takeover, events, reads, shared, problems, generations, []


def _verify_bytes(con, chain, proofs):
    """Validate every assembled ancestor against its content identity."""
    problems = []
    for node in chain:
        proof = next((item for item in proofs if item['snapshot_id'] == node['id']), None)
        if not proof:
            problems.append('missing_ancestor_bytes')
            continue
        joined = _joined(con, proof['id'])
        if joined is None or hashlib.sha256(joined).hexdigest() != proof['content_hash']:
            problems.append('content_hash_mismatch')
            continue
        if content_identity(node) != hashlib.sha256(joined).hexdigest():
            problems.append('content_identity_mismatch')
    return sorted(set(problems))


def _checksum_reason(expected, chain, per_node):
    served = per_node.get(chain[0]['id'])
    if served is None:
        return 'checksum_mismatch'
    return None if content_checksum(chain[0], served) == expected else 'checksum_mismatch'


def _seal_view(con, p, promise, protocol, proofs, status, reads, at_time):
    view_id = p['id']
    con.execute('DELETE FROM view_reads WHERE view_id=?', (view_id,))
    con.execute('DELETE FROM read_views WHERE id=?', (view_id,))
    con.execute('INSERT INTO read_views(id,promise_id,promise_version,snapshot_id,protocol,'
                'generations,content_digest,status,reads,at_time) VALUES(?,?,?,?,?,?,?,?,?,?)',
                (view_id, promise['id'], promise['version'], promise['snapshot_id'], protocol,
                 json.dumps({proof['snapshot_id']: proof['media_generation'] for proof in proofs},
                            sort_keys=True),
                 _content_digest(proofs), status, reads, at_time))
    for proof in proofs:
        con.execute('INSERT INTO view_reads(view_id,snapshot_id,read_id) VALUES(?,?,?)',
                    (view_id, proof['snapshot_id'], proof['id']))
    return view_id


# --- exercise --------------------------------------------------------------

def run(con, p):
    promise = row(con, 'SELECT * FROM promises WHERE id=?', (p['promise_id'],))
    if not promise:
        return {'status': 'rejected', 'reason': 'unknown_promise'}
    if promise['state'] == 'released':
        return {'status': 'rejected', 'reason': 'promise_released'}
    if p['at_time'] < promise['issued_at']:
        return {'status': 'rejected', 'reason': 'exercise_before_promise'}
    if p['at_time'] > promise['expires_at']:
        return {'status': 'rejected', 'reason': 'promise_expired'}
    protocol = p.get('protocol', 'lease')
    if protocol not in PROTOCOLS:
        return {'status': 'rejected', 'reason': 'unknown_read_protocol'}

    chain, error = ancestors(con, promise['snapshot_id'])
    reasons = []
    if error:
        reasons.append(error)
    if chain and any(node['state'] != 'active' for node in chain):
        reasons.append('deleted_ancestor')
    if not error and digest(chain) != promise['chain_digest']:
        reasons.append('chain_changed')

    source = ContentSource(con, on_segment=p.get('on_segment'))
    for node in chain:
        source.ensure(node)

    proofs, takeover, events, reads, shared = [], [], [], 0, 0
    problems = []
    generations = {}
    deferred = []
    per_node = {}
    if not error and chain:
        reader = _lease_view if protocol == 'lease' else _reread_view
        proofs, takeover, events, reads, shared, problems, generations, deferred = reader(
            con, source, chain, p['at_time'])
        for proof in proofs:
            joined = _joined(con, proof['id'])
            if joined is not None:
                per_node[proof['snapshot_id']] = joined
        if p.get('expected_checksum') is not None:
            checksum_reason = _checksum_reason(p['expected_checksum'], chain, per_node)
            if checksum_reason:
                problems = sorted(set(problems) | {checksum_reason})

    reasons.extend(problems)
    status = 'passed' if not reasons and not error else 'failed'

    view_id = None
    if not error and chain and len(proofs) == len(chain):
        view_id = _seal_view(con, p, promise, protocol, proofs, status, reads, p['at_time'])
    evidence = {
        'chain': [node['id'] for node in chain],
        'reasons': reasons,
        'promise_version': promise['version'],
        'read_protocol': protocol,
        'reads': reads,
        'shared_reads': shared,
        'access_count': {node['id']: source.access_count(node) for node in chain},
        'generations': generations,
        'view_id': view_id,
        'content_digest': _content_digest(proofs) if proofs else None,
        'ancestor_reads': [{'snapshot_id': proof['snapshot_id'], 'read_id': proof['id'],
                            'media_generation': proof['media_generation'],
                            'content_hash': proof['content_hash'],
                            'reads': proof['reads']} for proof in proofs],
        'segments': [{'snapshot_id': proof['snapshot_id'], 'segment': seg['segment'],
                      'offset': seg['offset'], 'length': seg['length'], 'sha256': seg['sha256']}
                     for proof in proofs
                     for seg in rows(con, 'SELECT * FROM ancestor_read_segments'
                                          ' WHERE read_id=? ORDER BY segment', (proof['id'],))],
        'read_events': events,
        'takeover': takeover,
        'deferred_replacements': deferred,
    }
    con.execute('INSERT INTO exercises VALUES(?,?,?,?,?)',
                (p['id'], p['promise_id'], p['at_time'], status,
                 json.dumps(evidence, sort_keys=True)))
    if status == 'failed':
        con.execute('UPDATE promises SET state="suspended" WHERE id=?', (p['promise_id'],))
    decision(con, promise['snapshot_id'], 'promise exercise from verified bytes', status, evidence)
    return {'status': status, **evidence}


def _current_generations(con, chain):
    return ContentSource(con).generations([node['id'] for node in chain])


def _view_still_valid(con, view, chain):
    """Do all sealed reads in a view still match both the ledger and the medium?

    A view is valid only while every ancestor's stored bytes hash to that
    snapshot's trusted content identity *and* the medium still serves those
    same bytes.  Checking the present medium as well as the ledger means a
    snapshot id kept constant while its bytes were swapped -- even without a
    generation bump -- cannot keep an old proof valid.
    """
    links = {link['snapshot_id']: link['read_id']
             for link in rows(con, 'SELECT * FROM view_reads WHERE view_id=?', (view['id'],))}
    for node in chain:
        read_id = links.get(node['id'])
        if not read_id:
            return False
        joined = _joined(con, read_id)
        if joined is None or content_identity(node) != hashlib.sha256(joined).hexdigest():
            return False
        medium = row(con, 'SELECT content_hash FROM content_mediums WHERE snapshot_id=?', (node['id'],))
        if not medium or medium['content_hash'] != hashlib.sha256(joined).hexdigest():
            return False
    return True


def report(con, promise_id, at):
    promise = row(con, 'SELECT * FROM promises WHERE id=?', (promise_id,))
    if not promise:
        return {'status': 'unknown'}
    proof = row(con, 'SELECT * FROM exercises WHERE promise_id=? ORDER BY at_time DESC,id DESC LIMIT 1',
                (promise_id,))
    chain, error = ancestors(con, promise['snapshot_id'])
    current = digest(chain) if not error else None
    reasons = []
    if promise['state'] != 'active':
        reasons.append('not_active')
    if at >= promise['expires_at']:
        reasons.append('expired')
    if error:
        reasons.append(error)
    elif current != promise['chain_digest']:
        reasons.append('chain_changed')
    if not proof:
        reasons.append('no_exercise_proof')
    else:
        evidence = json.loads(proof['evidence'])
        if proof['status'] == 'failed':
            reasons.append('last_exercise_failed')
        elif not proof_bound_to_version(evidence, promise):
            reasons.append('proof_for_old_promise_version')
        else:
            view = row(con, 'SELECT * FROM read_views WHERE id=?', (evidence.get('view_id'),))
            if not view:
                reasons.append('read_view_missing')
            elif view['status'] != 'passed':
                reasons.append('read_view_not_passed')
            elif view['promise_id'] != promise['id'] or view['promise_version'] != promise['version']:
                reasons.append('proof_for_old_promise_version')
            elif not error and json.loads(view['generations']) != _current_generations(con, chain):
                reasons.append('content_generation_changed')
            elif not error and not _view_still_valid(con, view, chain):
                reasons.append('read_view_content_changed')
    return {'status': 'valid' if not reasons else 'invalid', 'reasons': reasons,
            'promise_version': promise['version'], 'debt_count': len(chain),
            'last_exercise': proof['status'] if proof else None}
