"""Reconstruct the promised chain and record a durable proof."""
import json
from .store import row,decision
from .snapshot import ancestors
from .promise import digest
from .capture import group_for_snapshot,verify_group

def run(con,p):
    promise=row(con,'SELECT * FROM promises WHERE id=?',(p['promise_id'],))
    if not promise:return {'status':'rejected','reason':'unknown_promise'}
    if promise['state']=='released':return {'status':'rejected','reason':'promise_released'}
    if p['at_time']<promise['issued_at']:
        return {'status':'rejected','reason':'exercise_before_promise'}
    if p['at_time']>promise['expires_at']:
        return {'status':'rejected','reason':'promise_expired'}
    chain,error=ancestors(con,promise['snapshot_id'])
    reasons=[]
    if error:reasons.append(error)
    if chain and any(n['state']!='active' for n in chain):reasons.append('deleted_ancestor')
    if not error and digest(chain)!=promise['chain_digest']:reasons.append('chain_changed')
    if chain and p.get('expected_checksum') and chain[0]['checksum']!=p['expected_checksum']:
        reasons.append('checksum_mismatch')
    group=None
    capture=group_for_snapshot(con,promise['snapshot_id'])
    if capture:
        intact,group=verify_group(con,capture)
        if not intact:reasons.append('member_image_corrupted')
    status='passed' if not reasons else 'failed'
    evidence={'chain':[n['id'] for n in chain],'reasons':reasons,'promise_version':promise['version']}
    if group is not None:evidence['group']=group
    con.execute('INSERT INTO exercises VALUES(?,?,?,?,?)',
                (p['id'],p['promise_id'],p['at_time'],status,json.dumps(evidence,sort_keys=True)))
    if status=='failed':con.execute('UPDATE promises SET state="suspended" WHERE id=?',(p['promise_id'],))
    decision(con,promise['snapshot_id'],'promise exercise',status,evidence)
    return {'status':status,**evidence}

def report(con,promise_id,at):
    promise=row(con,'SELECT * FROM promises WHERE id=?',(promise_id,))
    if not promise:return {'status':'unknown'}
    proof=row(con,'SELECT * FROM exercises WHERE promise_id=? ORDER BY at_time DESC,id DESC LIMIT 1',(promise_id,))
    chain,error=ancestors(con,promise['snapshot_id'])
    current=digest(chain) if not error else None
    reasons=[]
    if promise['state']!='active':reasons.append('not_active')
    if at>=promise['expires_at']:reasons.append('expired')
    if error:reasons.append(error)
    elif current!=promise['chain_digest']:reasons.append('chain_changed')
    capture=group_for_snapshot(con,promise['snapshot_id'])
    if capture:
        intact,_=verify_group(con,capture)
        if not intact:reasons.append('member_image_corrupted')
    if not proof:reasons.append('no_exercise_proof')
    elif proof['status']=='failed':reasons.append('last_exercise_failed')
    elif json.loads(proof['evidence'])['promise_version']!=promise['version']:
        reasons.append('proof_for_old_promise_version')
    return {'status':'valid' if not reasons else 'invalid','reasons':reasons,
            'promise_version':promise['version'],'debt_count':len(chain),
            'last_exercise':proof['status'] if proof else None}
