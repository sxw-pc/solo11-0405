"""Reconstruct the promised chain and record a durable proof."""
import json
from .store import row,decision,engine_var
from .snapshot import ancestors
from .promise import digest

def run(con,p):
    promise=row(con,'SELECT * FROM promises WHERE id=?',(p['promise_id'],))
    if not promise:return {'status':'rejected','reason':'unknown_promise'}
    if promise['state']=='released':return {'status':'rejected','reason':'promise_released'}
    if p['at_time']<promise['issued_at']:
        return {'status':'rejected','reason':'exercise_before_promise'}
    expired=p['at_time']>promise['expires_at']
    if expired:return {'status':'rejected','reason':'promise_expired'}
    chain,error=ancestors(con,promise['snapshot_id'])
    reasons=[]
    if error:reasons.append(error)
    if chain and any(n['state']!='active' for n in chain):reasons.append('deleted_ancestor')
    if not error and digest(chain)!=promise['chain_digest']:reasons.append('chain_changed')
    if chain and p.get('expected_checksum') and chain[0]['checksum']!=p['expected_checksum']:
        reasons.append('checksum_mismatch')
    engine=engine_var.get()
    rehydration=None
    if engine is not None and not error:
        # A leaf sitting in the hot tier is not enough: every ancestor
        # fragment must have been actually fetched, digest-verified and
        # resident before the promise deadline.  Fixtures cannot declare
        # rehydration complete; the verdict comes from the hot task ledger.
        task=engine.task_for(promise['id'],promise['version'])
        ok,missing,mismatched=engine.verify_chain(chain)
        if not task:
            reasons.append('rehydration_not_started')
        elif task['state']!='completed':
            reasons.append('rehydration_'+task['state'])
        elif task['finished_tick']>promise['expires_at']:
            reasons.append('rehydration_deadline_exceeded')
        if missing:reasons.append('cold_fragments_missing')
        if mismatched:reasons.append('fragment_digest_mismatch')
        rehydration={'task_id':task['task_id'] if task else None,
                     'state':task['state'] if task else None,
                     'finished_tick':task['finished_tick'] if task else None,
                     'missing':missing,'mismatched':mismatched}
    status='passed' if not reasons else 'failed'
    evidence={'chain':[n['id'] for n in chain],'reasons':reasons,'promise_version':promise['version']}
    if rehydration:evidence['rehydration']=rehydration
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
    if not proof:reasons.append('no_exercise_proof')
    elif proof['status']=='failed':reasons.append('last_exercise_failed')
    elif json.loads(proof['evidence'])['promise_version']!=promise['version']:
        reasons.append('proof_for_old_promise_version')
    return {'status':'valid' if not reasons else 'invalid','reasons':reasons,
            'promise_version':promise['version'],'debt_count':len(chain),
            'last_exercise':proof['status'] if proof else None}
