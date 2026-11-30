import json
from .store import row,decision
from .snapshot import ancestors
from .hold import blockers

def clone(con,p):
    node=row(con,'SELECT * FROM snapshots WHERE id=?',(p['snapshot_id'],))
    if not node or node['state']!='active': return {'status':'rejected','reason':'snapshot_unavailable'}
    con.execute('INSERT INTO clones VALUES(?,?,1) ON CONFLICT(id) DO UPDATE SET snapshot_id=excluded.snapshot_id,active=1',
                (p['id'],p['snapshot_id']))
    return {'status':'accepted','snapshot_id':p['snapshot_id']}

def evaluate(con,p):
    chain,error=ancestors(con,p['snapshot_id'])
    reasons=[]
    if error: reasons.append(error)
    if any(x['state']!='active' for x in chain): reasons.append('deleted_ancestor')
    if chain and p.get('at',chain[0]['captured_at'])<chain[0]['captured_at']:
        reasons.append('restore_before_capture')
    if p.get('expected_checksum') and chain and p['expected_checksum']!=chain[0]['checksum']:
        reasons.append('checksum_mismatch')
    if p.get('expected_capture_at') is not None and chain and p['expected_capture_at']!=chain[0]['captured_at']:
        reasons.append('capture_time_mismatch')
    status='ready' if not reasons else 'blocked'
    evidence={'chain':[x['id'] for x in chain],'reasons':reasons,'hold_blockers':blockers(con,p['snapshot_id'],p.get('at',0)) if not error else []}
    con.execute('INSERT INTO restores VALUES(?,?,?,?) ON CONFLICT(id) DO UPDATE SET snapshot_id=excluded.snapshot_id,status=excluded.status,evidence=excluded.evidence',
                (p['id'],p['snapshot_id'],status,json.dumps(evidence,sort_keys=True)))
    decision(con,p['snapshot_id'],'祖先缺口是否阻断恢复 时裁定业务可执行资格',status,evidence)
    return {'status':status,**evidence}
