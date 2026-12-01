from .store import row,rows,decision
from . import codec


def ancestors(con,snapshot_id):
    chain=[]; seen=set(); cursor=snapshot_id
    while cursor:
        if cursor in seen: return chain,'cycle'
        seen.add(cursor)
        node=row(con,'SELECT * FROM snapshots WHERE id=?',(cursor,))
        if not node: return chain,'missing_parent'
        chain.append(node)
        cursor=node['parent']
    return chain,None

def accept(con,p):
    current=row(con,'SELECT * FROM snapshots WHERE id=?',(p['id'],))
    if current: return {'status':'rejected','reason':'snapshot_exists'}
    if p.get('requires_restore_ready'):
        ready=row(con,'SELECT status,snapshot_id FROM restores WHERE id=?',(p['requires_restore_ready'],))
        if not ready or ready['status']!='ready' or ready['snapshot_id']!=p.get('parent'):
            return {'status':'rejected','reason':'restore_not_ready'}
    parent=p.get('parent')
    parent_state=None
    if parent:
        chain,error=ancestors(con,parent)
        if error: return {'status':'rejected','reason':error}
        if any(node['state']!='active' for node in chain):
            return {'status':'rejected','reason':'deleted_ancestor'}
        if p['generation']!=chain[0]['generation']+1:
            return {'status':'rejected','reason':'generation_gap'}
        if p['captured_at']<chain[0]['captured_at']:
            return {'status':'rejected','reason':'time_regression'}
        # The parent chain must itself be reconstructable from its recorded
        # bytes so this increment has a definable logical base.  Registry
        # availability is not required to replay already-stored parent bytes;
        # the new node's own interpreter is checked separately below.
        parent_view=reconstruct_chain(con,chain,registry_gate=False)
        if parent_view.get('error'):
            return {'status':'rejected','reason':parent_view['error'],
                    'snapshot_id':parent_view.get('snapshot_id')}
        parent_state=parent_view['state']
    elif p['generation']!=0:
        return {'status':'rejected','reason':'root_generation'}
    if not p.get('checksum'): return {'status':'rejected','reason':'missing_checksum'}
    content=None
    if p.get('payload') is not None:
        try:
            header,delta=codec.decode(p['payload'])
        except codec.FormatError as exc:
            return {'status':'rejected','reason':exc.code,'detail':exc.detail}
        encoding_id=codec.encoding_identity(p['payload'])
        if p['checksum']!=encoding_id:
            return {'status':'rejected','reason':'encoding_checksum_mismatch'}
        interpreter=row(con,'SELECT * FROM interpreters WHERE interpreter=?',(header['interpreter'],))
        if not interpreter:
            return {'status':'rejected','reason':'interpreter_unavailable'}
        if interpreter['state']!='active':
            return {'status':'rejected','reason':'interpreter_retired'}
        node_state=codec.apply_delta(parent_state or {},delta)
        content={'payload':p['payload'],'encoding_id':encoding_id,
                 'format':header['format'],'interpreter':header['interpreter'],
                 'interpreter_version':header['version'],
                 'logical_digest':codec.logical_digest(node_state)}
    con.execute('INSERT INTO snapshots VALUES(?,?,?,?,?,?)',
                (p['id'],parent,p['generation'],p['checksum'],p['captured_at'],'active'))
    if content:
        con.execute('INSERT INTO snapshot_contents VALUES(?,?,?,?,?,?,?)',
                    (p['id'],content['payload'],content['encoding_id'],content['format'],
                     content['interpreter'],content['interpreter_version'],content['logical_digest']))
    outcome={'status':'accepted','chain':[x['id'] for x in ancestors(con,p['id'])[0]]}
    if content:
        outcome['encoding_id']=content['encoding_id']
        outcome['format']=content['format']
        outcome['interpreter']=content['interpreter']
        outcome['logical_digest']=content['logical_digest']
    decision(con,p['id'],'增量快照父节点可否接纳 时裁定业务可执行资格','accepted',outcome)
    return outcome

def _readable_content(con,snapshot_id,override=None):
    """Resolve the encoding actually usable for one node.

    The original bytes always win when their interpreter is still available;
    otherwise a *validated* converted copy under an active interpreter is used.
    Unvalidated half-conversions are never presented as readable content.
    Returns (row_dict, source) or (None, None) for a bare snapshot.
    """
    if override is not None:
        return dict(override),'override'
    original=row(con,'SELECT * FROM snapshot_contents WHERE snapshot_id=?',(snapshot_id,))
    if original:
        interp=row(con,'SELECT state FROM interpreters WHERE interpreter=?',(original['interpreter'],))
        if interp and interp['state']=='active':
            return original,'original'
        # Original interpreter gone: fall through to converted copies rather
        # than silently treating the node as an empty delta.
    converted=row(con,'''SELECT c.* FROM converted_contents c
        JOIN interpreters i ON i.interpreter=c.interpreter
        WHERE c.snapshot_id=? AND c.validated=1 AND i.state='active'
        ORDER BY c.interpreter_version DESC, c.encoding_id LIMIT 1''',(snapshot_id,))
    if converted:
        return converted,'converted'
    if original:
        interp=row(con,'SELECT state FROM interpreters WHERE interpreter=?',(original['interpreter'],))
        return original, ('interpreter_missing' if not interp else 'interpreter_retired')
    return None,None

def reconstruct_chain(con,chain,overrides=None,registry_gate=True,skip_digest_check=False):
    """Rebuild the logical mirror node by node using each node's real semantics.

    ``chain`` is tip-first (as returned by :func:`ancestors`).  Every encoding,
    format and interpreter identity is checked; any unknown format, missing
    interpreter or corruption is a hard error instead of an empty-delta
    fallback.

    When ``registry_gate`` is False the source bytes are replayed purely from
    their on-disk encoding (interpreter availability ignored).  This is the
    reference path used by format conversion, which must stay able to read
    source bytes whose interpreter has since been retired.

    When ``skip_digest_check`` is True the registered per-node logical digest
    is not compared against replay.  Only format conversion may use it for its
    freshly generated candidate, and it must perform its own equivalence
    check against the reference digest immediately afterwards.
    """
    state={}; nodes=[]
    for node in reversed(chain):
        sid=node['id']
        if overrides and sid in overrides:
            content,source=dict(overrides[sid]),'override'
        elif not registry_gate:
            original=row(con,'SELECT * FROM snapshot_contents WHERE snapshot_id=?',(sid,))
            if original is None:
                nodes.append({'snapshot_id':sid,'source':'bare',
                              'logical_digest':codec.logical_digest(state)})
                continue
            content,source=original,'original'
        else:
            content,source=_readable_content(con,sid)
            if content is None:
                nodes.append({'snapshot_id':sid,'source':'bare',
                              'logical_digest':codec.logical_digest(state)})
                continue
        if source in ('interpreter_missing','interpreter_retired'):
            return {'error':source,'snapshot_id':sid,'interpreter':content['interpreter']}
        try:
            header,delta=codec.decode(content['payload'])
            actual_encoding=codec.encoding_identity(content['payload'])
        except codec.FormatError as exc:
            return {'error':exc.code,'snapshot_id':sid}
        if actual_encoding!=content['encoding_id']:
            return {'error':'content_corrupt','snapshot_id':sid,
                    'detail':'stored bytes do not match encoding identity'}
        if registry_gate:
            interp=row(con,'SELECT * FROM interpreters WHERE interpreter=?',(header['interpreter'],))
            if not interp:
                return {'error':'interpreter_unavailable','snapshot_id':sid,
                        'interpreter':header['interpreter']}
            if interp['state']!='active':
                return {'error':'interpreter_retired','snapshot_id':sid,
                        'interpreter':header['interpreter']}
        if header['interpreter']!=content['interpreter'] or header['format']!=content['format']:
            return {'error':'content_corrupt','snapshot_id':sid,
                    'detail':'header does not match registered encoding'}
        state=codec.apply_delta(state,delta)
        node_digest=codec.logical_digest(state)
        if (not skip_digest_check and source!='override'
                and node_digest!=content['logical_digest']):
            return {'error':'content_corrupt','snapshot_id':sid,
                    'detail':'replayed logical digest differs from registered digest'}
        nodes.append({'snapshot_id':sid,'source':source,'format':header['format'],
                      'interpreter':header['interpreter'],'encoding_id':actual_encoding,
                      'logical_digest':node_digest})
    return {'state':state,'nodes':list(reversed(nodes))}

def descendants(con,snapshot_id):
    result=[]; queue=[snapshot_id]
    while queue:
        head=queue.pop(0)
        for child in rows(con,'SELECT id FROM snapshots WHERE parent=? ORDER BY id',(head,)):
            result.append(child['id']); queue.append(child['id'])
    return result

def root_of(con,snapshot_id):
    chain,error=ancestors(con,snapshot_id)
    return (chain[-1]['id'] if chain and not error else None,error)
