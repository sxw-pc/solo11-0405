"""Time-bounded promise debt across every snapshot ancestor."""
import hashlib,json
from .store import row,rows,decision,engine_var
from .snapshot import ancestors

def digest(chain):
    payload=[(n['id'],n['parent'],n['generation'],n['checksum'],n['captured_at'],n['state']) for n in chain]
    return hashlib.sha256(json.dumps(payload,separators=(',',':')).encode()).hexdigest()

def issue(con,p):
    chain,error=ancestors(con,p['snapshot_id'])
    if error:return {'status':'rejected','reason':error}
    if any(n['state']!='active' for n in chain):return {'status':'rejected','reason':'deleted_ancestor'}
    if p['issued_at']<chain[0]['captured_at'] or p['expires_at']<=p['issued_at']:
        return {'status':'rejected','reason':'invalid_promise_window'}
    old=row(con,'SELECT * FROM promises WHERE id=?',(p['id'],))
    if old and p['version']<=old['version']:
        return {'status':'rejected','reason':'stale_promise_version'}
    if old and old['snapshot_id']!=p['snapshot_id']:
        return {'status':'rejected','reason':'promise_snapshot_changed'}
    if old and old['state']=='suspended':
        latest=row(con,'SELECT * FROM exercises WHERE promise_id=? ORDER BY at_time DESC,id DESC LIMIT 1',(p['id'],))
        if not latest or latest['status']!='passed':
            return {'status':'rejected','reason':'fresh_exercise_required'}
    chain_hash=digest(chain)
    engine=engine_var.get()
    rehydration=None
    if engine is not None:
        # The whole ancestor chain must exist as real cold fragments before
        # a promise can be made; the rehydration task is versioned so a
        # renewed promise is adjudicated against its own new deadline.
        task_id=engine.open_promise_task(p['snapshot_id'],p['id'],p['version'],chain)
        rehydration={'task_id':task_id}
    con.execute('INSERT INTO promises VALUES(?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET snapshot_id=excluded.snapshot_id,version=excluded.version,issued_at=excluded.issued_at,expires_at=excluded.expires_at,state=excluded.state,chain_digest=excluded.chain_digest',
                (p['id'],p['snapshot_id'],p['version'],p['issued_at'],p['expires_at'],'active',chain_hash))
    con.execute('DELETE FROM promise_debts WHERE promise_id=?',(p['id'],))
    for ancestor in chain:
        con.execute('INSERT INTO promise_debts VALUES(?,?,?)',(p['id'],ancestor['id'],p['expires_at']))
    result={'status':'active','chain':[x['id'] for x in chain],'debt_count':len(chain),
            'chain_digest':chain_hash,'expires_at':p['expires_at']}
    if rehydration:result['rehydration']=rehydration
    decision(con,p['snapshot_id'],'time-bounded promise debt','active',result)
    return result

def active_debts(con,snapshot_id,at):
    return rows(con,'''SELECT d.promise_id,p.version,p.expires_at,p.state FROM promise_debts d
        JOIN promises p ON p.id=d.promise_id WHERE d.ancestor_id=? AND p.state IN ('active','suspended')
        AND p.expires_at>? ORDER BY d.promise_id''',(snapshot_id,at))

def release(con,p):
    promise=row(con,'SELECT * FROM promises WHERE id=?',(p['id'],))
    if not promise:return {'status':'rejected','reason':'unknown_promise'}
    if p['version']<=promise['version']:return {'status':'rejected','reason':'stale_release'}
    con.execute('UPDATE promises SET state="released",version=? WHERE id=?',(p['version'],p['id']))
    engine=engine_var.get()
    released=None
    if engine is not None:
        # Refund this caller's hot claims once.  Residents shared with
        # another branch survive because they are reference counted.
        released=engine.release_promise(p['id'])
    result={'status':'released','debt_count':len(rows(con,'SELECT * FROM promise_debts WHERE promise_id=?',(p['id'],)))}
    if released is not None:result['rehydration_releases']=released
    decision(con,promise['snapshot_id'],'promise release','released',result)
    return result

def deletion(con,p):
    debt=active_debts(con,p['snapshot_id'],p['at'])
    if debt:
        result={'status':'blocked','reason':'active_promise_debt','promises':[x['promise_id'] for x in debt]}
        decision(con,p['snapshot_id'],'deletion debt check','blocked',result)
        return result
    from .hold import delete
    return delete(con,p)
