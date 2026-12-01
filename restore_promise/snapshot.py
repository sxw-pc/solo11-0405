import hashlib,json
from .store import row,rows,decision

def image_digest(entries):
    payload=json.dumps(sorted([list(entry) for entry in entries]),separators=(',',':'))
    return hashlib.sha256(payload.encode()).hexdigest()

def group_digest(members):
    payload=json.dumps(sorted([list(member) for member in members]),separators=(',',':'))
    return hashlib.sha256(payload.encode()).hexdigest()

def accept_group(con,snapshot_id,parent,captured_at,members):
    """Bind the sealed member images of a completed capture to a recovery
    point the existing snapshot chain can reference."""
    checksum=group_digest([(m['volume_id'],m['checksum']) for m in members])
    if parent:
        chain,error=ancestors(con,parent)
        if error:return {'status':'rejected','reason':error}
        generation=chain[0]['generation']+1
    else:
        generation=0
    return accept(con,{'id':snapshot_id,'parent':parent,'generation':generation,
                       'checksum':checksum,'captured_at':captured_at})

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
    if parent:
        chain,error=ancestors(con,parent)
        if error: return {'status':'rejected','reason':error}
        if any(node['state']!='active' for node in chain):
            return {'status':'rejected','reason':'deleted_ancestor'}
        if p['generation']!=chain[0]['generation']+1:
            return {'status':'rejected','reason':'generation_gap'}
        if p['captured_at']<chain[0]['captured_at']:
            return {'status':'rejected','reason':'time_regression'}
    elif p['generation']!=0:
        return {'status':'rejected','reason':'root_generation'}
    if not p.get('checksum'): return {'status':'rejected','reason':'missing_checksum'}
    con.execute('INSERT INTO snapshots VALUES(?,?,?,?,?,?)',
                (p['id'],parent,p['generation'],p['checksum'],p['captured_at'],'active'))
    outcome={'status':'accepted','chain':[x['id'] for x in ancestors(con,p['id'])[0]]}
    decision(con,p['id'],'增量快照父节点可否接纳 时裁定业务可执行资格','accepted',outcome)
    return outcome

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
