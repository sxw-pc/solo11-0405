"""Coordinated multi-volume capture on the quiesce-then-freeze strategy.

Why this strategy, stated on the very input it governs — a cross-volume
transfer that is mid-flight while the capture runs: the alternative (keep
writes flowing, capture logs of overwritten old values, then correct every
volume image to one cut) has to decide, for a transfer whose debit already
landed on volume A but whose credit has not landed on volume B, which half
belongs to the cut. That requires tracking transaction boundaries across
per-volume logs and reconciling them after the fact. Quiescing first makes
the cut atomic by construction: the barrier blocks new transfers touching
member volumes, in-flight transfers run to commit or abort, and only then
are the volumes frozen and copied one by one. Every transfer is therefore
either fully included in the recovery point (committed before the cut) or
fully excluded (aborted); a torn 90/100 image is impossible. The capture
journal records when writes were blocked and when they were allowed again,
and the sealed evidence names each in-flight transfer as included or
excluded, so the recovery point can explain itself.

State machine: quiescing -> copying -> thawing -> completed. Every advance
persists one step, so a process may die between member copies or mid-thaw
and resume under the same capture identity after restart. A volume stays
frozen only while its capture is active; completing the capture releases
every freeze it placed.
"""
import json
from .store import row,rows,decision
from .snapshot import accept_group,image_digest,group_digest
from .volumes import active_capture,capture_event

def _volumes(capture):
    return json.loads(capture['volumes'])

def _in_flight(con,held):
    flying=[]
    for tx in rows(con,"SELECT id,ops FROM transactions WHERE state='prepared' ORDER BY id"):
        if {op['volume'] for op in json.loads(tx['ops'])}&set(held):
            flying.append(tx['id'])
    return flying

def begin(con,p):
    if row(con,'SELECT id FROM captures WHERE id=?',(p['id'],)):
        return {'status':'rejected','reason':'capture_exists'}
    volumes=sorted(p['volumes'])
    for volume_id in volumes:
        if not row(con,'SELECT id FROM volumes WHERE id=?',(volume_id,)):
            return {'status':'rejected','reason':'unknown_volume','volume':volume_id}
    if active_capture(con):
        return {'status':'rejected','reason':'capture_in_progress'}
    flying=_in_flight(con,volumes)
    evidence={'strategy':'quiesce_then_freeze','in_flight_at_start':flying,
              'included':[],'excluded':[],'writes_blocked':[]}
    con.execute('INSERT INTO captures VALUES(?,?,?,?,?,?,?,?,?,?)',
                (p['id'],'quiescing',json.dumps(volumes),p.get('parent'),None,None,None,
                 p['at'],p['at'],json.dumps(evidence,sort_keys=True)))
    for volume_id in volumes:
        con.execute('INSERT INTO capture_members VALUES(?,?,?,NULL,NULL,NULL,NULL)',
                    (p['id'],volume_id,'pending'))
    capture_event(con,p['id'],p['at'],'barrier_raised',{'volumes':volumes,'in_flight':flying})
    outcome={'status':'quiescing','capture_id':p['id'],'volumes':volumes,'in_flight':flying}
    decision(con,p['id'],'多卷一致性采集 等待在途事务后协调冻结','quiescing',outcome)
    return outcome

def advance(con,p):
    capture=row(con,'SELECT * FROM captures WHERE id=?',(p['id'],))
    if not capture:return {'status':'rejected','reason':'unknown_capture'}
    if capture['state']=='quiescing':return _quiesce(con,capture,p)
    if capture['state']=='copying':return _copy_next(con,capture,p)
    if capture['state']=='thawing':return _thaw_next(con,capture,p)
    return {'status':capture['state'],'capture_id':capture['id'],
            'snapshot_id':capture['snapshot_id'],'already':True}

def _quiesce(con,capture,p):
    flying=_in_flight(con,_volumes(capture))
    if flying:
        capture_event(con,capture['id'],p['at'],'waiting_for_transactions',{'in_flight':flying})
        return {'status':'quiescing','capture_id':capture['id'],'waiting':flying}
    for volume_id in _volumes(capture):
        con.execute('UPDATE volumes SET frozen_by=? WHERE id=?',(capture['id'],volume_id))
        con.execute('UPDATE capture_members SET frozen_at=? WHERE capture_id=? AND volume_id=?',
                    (p['at'],capture['id'],volume_id))
    con.execute("UPDATE captures SET state='copying',cut_at=?,updated_at=? WHERE id=?",
                (p['at'],p['at'],capture['id']))
    capture_event(con,capture['id'],p['at'],'volumes_frozen',
                  {'volumes':_volumes(capture),'cut_at':p['at']})
    outcome={'status':'copying','capture_id':capture['id'],'frozen':_volumes(capture),'cut_at':p['at']}
    decision(con,capture['id'],'在途事务清零 冻结成员卷建立切面','copying',outcome)
    return outcome

def _copy_next(con,capture,p):
    member=row(con,"SELECT * FROM capture_members WHERE capture_id=? AND state='pending' ORDER BY volume_id LIMIT 1",
               (capture['id'],))
    if not member:
        con.execute("UPDATE captures SET state='thawing',updated_at=? WHERE id=?",(p['at'],capture['id']))
        return {'status':'thawing','capture_id':capture['id']}
    entries=rows(con,'SELECT key,value FROM kv WHERE volume_id=? ORDER BY key',(member['volume_id'],))
    for entry in entries:
        con.execute('INSERT INTO capture_images VALUES(?,?,?,?)',
                    (capture['id'],member['volume_id'],entry['key'],entry['value']))
    checksum=image_digest([(entry['key'],entry['value']) for entry in entries])
    con.execute("UPDATE capture_members SET state='copied',checksum=?,copied_at=? WHERE capture_id=? AND volume_id=?",
                (checksum,p['at'],capture['id'],member['volume_id']))
    capture_event(con,capture['id'],p['at'],'member_copied',
                  {'volume':member['volume_id'],'checksum':checksum,'keys':len(entries)})
    remaining=row(con,"SELECT COUNT(*) AS c FROM capture_members WHERE capture_id=? AND state='pending'",
                  (capture['id'],))['c']
    outcome={'status':'copying','capture_id':capture['id'],'copied':member['volume_id'],
             'checksum':checksum,'remaining':remaining}
    if not remaining:
        con.execute("UPDATE captures SET state='thawing',updated_at=? WHERE id=?",(p['at'],capture['id']))
        outcome['status']='thawing'
    return outcome

def _thaw_next(con,capture,p):
    member=row(con,'SELECT * FROM capture_members WHERE capture_id=? AND thawed_at IS NULL ORDER BY volume_id LIMIT 1',
               (capture['id'],))
    if member:
        con.execute('UPDATE volumes SET frozen_by=NULL WHERE id=? AND frozen_by=?',
                    (member['volume_id'],capture['id']))
        con.execute('UPDATE capture_members SET thawed_at=? WHERE capture_id=? AND volume_id=?',
                    (p['at'],capture['id'],member['volume_id']))
        capture_event(con,capture['id'],p['at'],'member_thawed',{'volume':member['volume_id']})
        left=row(con,'SELECT COUNT(*) AS c FROM capture_members WHERE capture_id=? AND thawed_at IS NULL',
                 (capture['id'],))['c']
        if left:
            return {'status':'thawing','capture_id':capture['id'],'thawed':member['volume_id'],'remaining':left}
    return _complete(con,capture,p)

def _complete(con,capture,p):
    members=rows(con,'SELECT volume_id,checksum FROM capture_members WHERE capture_id=? ORDER BY volume_id',
                 (capture['id'],))
    checksum=group_digest([(m['volume_id'],m['checksum']) for m in members])
    snapshot_id='group-'+capture['id']
    evidence=json.loads(capture['evidence'])
    included,excluded=[],[]
    for tx_id in evidence['in_flight_at_start']:
        tx=row(con,'SELECT state FROM transactions WHERE id=?',(tx_id,))
        (included if tx and tx['state']=='committed' else excluded).append(tx_id)
    blocked=[json.loads(e['detail']) for e in
             rows(con,"SELECT detail FROM capture_events WHERE capture_id=? AND kind='write_blocked' ORDER BY id",
                  (capture['id'],))]
    evidence.update(included=included,excluded=excluded,writes_blocked=blocked,
                    cut_at=capture['cut_at'],group_checksum=checksum,
                    members={m['volume_id']:m['checksum'] for m in members})
    accepted=accept_group(con,snapshot_id,capture['parent'],capture['cut_at'],members)
    if accepted['status']!='accepted':
        return {'status':'rejected','reason':'snapshot_rejected','detail':accepted}
    con.execute("UPDATE captures SET state='completed',snapshot_id=?,checksum=?,evidence=?,updated_at=? WHERE id=?",
                (snapshot_id,checksum,json.dumps(evidence,sort_keys=True),p['at'],capture['id']))
    capture_event(con,capture['id'],p['at'],'capture_completed',
                  {'snapshot_id':snapshot_id,'checksum':checksum,'included':included,'excluded':excluded})
    outcome={'status':'completed','capture_id':capture['id'],'snapshot_id':snapshot_id,
             'checksum':checksum,'included':included,'excluded':excluded}
    decision(con,capture['id'],'采集完成 成员镜像与证据绑定为恢复点','completed',outcome)
    return outcome

def status(con,p):
    capture=row(con,'SELECT * FROM captures WHERE id=?',(p['id'],))
    if not capture:return {'status':'rejected','reason':'unknown_capture'}
    members=rows(con,'SELECT volume_id,state,checksum,frozen_at,copied_at,thawed_at FROM capture_members WHERE capture_id=? ORDER BY volume_id',
                 (capture['id'],))
    frozen=[v['id'] for v in rows(con,'SELECT id FROM volumes WHERE frozen_by=? ORDER BY id',(capture['id'],))]
    journal=[{'at':e['at'],'kind':e['kind'],'detail':json.loads(e['detail'])}
             for e in rows(con,'SELECT at,kind,detail FROM capture_events WHERE capture_id=? ORDER BY id',(capture['id'],))]
    return {'status':capture['state'],'capture_id':capture['id'],'members':members,
            'frozen_volumes':frozen,'snapshot_id':capture['snapshot_id'],
            'checksum':capture['checksum'],'evidence':json.loads(capture['evidence']),
            'journal':journal}

def group_for_snapshot(con,snapshot_id):
    return row(con,"SELECT * FROM captures WHERE snapshot_id=? AND state='completed'",(snapshot_id,))

def group_balances(con,capture_id):
    balances={}
    for member in rows(con,'SELECT volume_id FROM capture_members WHERE capture_id=? ORDER BY volume_id',(capture_id,)):
        balances[member['volume_id']]={e['key']:e['value'] for e in rows(
            con,'SELECT key,value FROM capture_images WHERE capture_id=? AND volume_id=? ORDER BY key',
            (capture_id,member['volume_id']))}
    return balances

def verify_group(con,capture):
    """Re-derive member and group digests from the sealed images alone — the
    live volumes are never consulted, so a corrupted image cannot be
    laundered back to success from online data."""
    members=rows(con,'SELECT volume_id,checksum FROM capture_members WHERE capture_id=? ORDER BY volume_id',
                 (capture['id'],))
    detail={'members':[],'balances':group_balances(con,capture['id'])}
    intact=True
    for member in members:
        entries=rows(con,'SELECT key,value FROM capture_images WHERE capture_id=? AND volume_id=? ORDER BY key',
                     (capture['id'],member['volume_id']))
        actual=image_digest([(e['key'],e['value']) for e in entries])
        intact=intact and actual==member['checksum']
        detail['members'].append({'volume':member['volume_id'],'sealed':member['checksum'],
                                  'actual':actual,'ok':actual==member['checksum']})
    actual_group=group_digest([(m['volume_id'],m['checksum']) for m in members])
    sealed=row(con,'SELECT checksum FROM snapshots WHERE id=?',(capture['snapshot_id'],))
    group_ok=bool(sealed) and sealed['checksum']==actual_group==capture['checksum']
    detail['group_checksum']=actual_group
    detail['group_checksum_ok']=group_ok
    return intact and group_ok,detail
