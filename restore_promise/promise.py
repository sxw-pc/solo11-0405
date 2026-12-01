"""Time-bounded promise debt across every snapshot ancestor."""
import hashlib,json
from .store import row,rows,decision
from .snapshot import ancestors,reconstruct_chain

def digest(chain):
    payload=[(n['id'],n['parent'],n['generation'],n['checksum'],n['captured_at'],n['state']) for n in chain]
    return hashlib.sha256(json.dumps(payload,separators=(',',':')).encode()).hexdigest()

def issue(con,p):
    chain,error=ancestors(con,p['snapshot_id'])
    if error:return {'status':'rejected','reason':error}
    if any(n['state']!='active' for n in chain):return {'status':'rejected','reason':'deleted_ancestor'}
    if p['issued_at']<chain[0]['captured_at'] or p['expires_at']<=p['issued_at']:
        return {'status':'rejected','reason':'invalid_promise_window'}
    # A promise over encoded content is only issueable while the chain is
    # actually reconstructable by registered, active interpreters.
    view=reconstruct_chain(con,chain)
    if view.get('error'):
        return {'status':'rejected','reason':view['error'],
                'snapshot_id':view.get('snapshot_id')}
    logical_digest=view['nodes'][0]['logical_digest'] if view['nodes'] else None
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
    con.execute('INSERT INTO promises VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET snapshot_id=excluded.snapshot_id,version=excluded.version,issued_at=excluded.issued_at,expires_at=excluded.expires_at,state=excluded.state,chain_digest=excluded.chain_digest,logical_digest=excluded.logical_digest',
                (p['id'],p['snapshot_id'],p['version'],p['issued_at'],p['expires_at'],'active',chain_hash,logical_digest))
    con.execute('DELETE FROM promise_debts WHERE promise_id=?',(p['id'],))
    for ancestor in chain:
        con.execute('INSERT INTO promise_debts VALUES(?,?,?)',(p['id'],ancestor['id'],p['expires_at']))
    result={'status':'active','chain':[x['id'] for x in chain],'debt_count':len(chain),
            'chain_digest':chain_hash,'expires_at':p['expires_at']}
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
    result={'status':'released','debt_count':len(rows(con,'SELECT * FROM promise_debts WHERE promise_id=?',(p['id'],)))}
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
