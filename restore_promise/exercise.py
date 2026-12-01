"""Reconstruct the promised chain and record a durable proof."""
import json
from .store import row,decision
from .snapshot import ancestors,reconstruct_chain
from .promise import digest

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
    view=reconstruct_chain(con,chain) if chain and not error else {'nodes':[],'state':{}}
    if view.get('error'):
        # Unknown format, missing/retired interpreter or corruption: a hard
        # failure.  We never substitute an empty increment to keep going.
        reasons.append(view['error'])
    elif promise['logical_digest'] is not None:
        tip_digest=view['nodes'][0]['logical_digest'] if view['nodes'] else None
        if tip_digest!=promise['logical_digest']:
            reasons.append('logical_digest_mismatch')
    if chain and p.get('expected_checksum') and chain[0]['checksum']!=p['expected_checksum']:
        reasons.append('checksum_mismatch')
    status='passed' if not reasons else 'failed'
    current_tip_digest=(view['nodes'][0].get('logical_digest')
                        if view.get('nodes') else None)
    evidence={'chain':[n['id'] for n in chain],'reasons':reasons,
              'promise_version':promise['version'],
              'logical_digest':current_tip_digest,
              'content_nodes':view.get('nodes',[])}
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
    # Restore eligibility is recomputed against the content and interpreters
    # available *now*; a historical success cannot be copied onto a new
    # interpreter generation.
    view=reconstruct_chain(con,chain) if not error else {'nodes':[]}
    if view.get('error'):
        reasons.append(view['error'])
    elif promise['logical_digest'] is not None:
        tip_digest=view['nodes'][0]['logical_digest'] if view['nodes'] else None
        if tip_digest!=promise['logical_digest']:
            reasons.append('logical_digest_mismatch')
    if not proof:reasons.append('no_exercise_proof')
    elif proof['status']=='failed':reasons.append('last_exercise_failed')
    else:
        proof_evidence=json.loads(proof['evidence'])
        if proof_evidence['promise_version']!=promise['version']:
            reasons.append('proof_for_old_promise_version')
        else:
            used={node['interpreter'] for node in proof_evidence.get('content_nodes',[])
                  if 'interpreter' in node}
            for interpreter in sorted(used):
                record=row(con,'SELECT state FROM interpreters WHERE interpreter=?',(interpreter,))
                if not record:
                    reasons.append('proof_interpreter_unavailable:'+interpreter)
                elif record['state']!='active':
                    reasons.append('proof_interpreter_retired:'+interpreter)
    return {'status':'valid' if not reasons else 'invalid','reasons':reasons,
            'promise_version':promise['version'],'debt_count':len(chain),
            'last_exercise':proof['status'] if proof else None,
            'content_nodes':view.get('nodes',[])}
