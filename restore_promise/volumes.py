"""Two-volume key/value ledger with cross-volume transfer transactions.

A transfer prepares by sealing the old value of every key it touches, applies
per volume (the two applies may be arbitrarily far apart), and commits only
once every touched volume has been applied. Abort replays the sealed old
values onto the volumes already applied, so a half-applied transfer can
always be unwound. While a capture holds its barrier, new transfers touching
member volumes are blocked and the block is written to the capture journal;
while a volume is frozen, applies against it are blocked the same way.
"""
import json
from .store import row,rows,decision

def active_capture(con):
    return row(con,"SELECT * FROM captures WHERE state IN ('quiescing','copying','thawing') ORDER BY started_at,id LIMIT 1")

def capture_event(con,capture_id,at,kind,detail):
    con.execute('INSERT INTO capture_events(capture_id,at,kind,detail) VALUES(?,?,?,?)',
                (capture_id,at,kind,json.dumps(detail,sort_keys=True)))

def _touched(ops):
    return {op['volume'] for op in ops}

def volume(con,p):
    if row(con,'SELECT id FROM volumes WHERE id=?',(p['id'],)):
        return {'status':'rejected','reason':'volume_exists'}
    con.execute('INSERT INTO volumes(id,created_at,frozen_by) VALUES(?,?,NULL)',(p['id'],p['at']))
    for key,value in sorted(p.get('keys',{}).items()):
        con.execute('INSERT INTO kv VALUES(?,?,?)',(p['id'],key,value))
    outcome={'status':'accepted','volume':p['id'],'keys':sorted(p.get('keys',{}))}
    decision(con,p['id'],'卷注册与初始键值','accepted',outcome)
    return outcome

def prepare(con,p):
    if row(con,'SELECT id FROM transactions WHERE id=?',(p['id'],)):
        return {'status':'rejected','reason':'transaction_exists'}
    ops=p['ops']
    for op in ops:
        if not row(con,'SELECT id FROM volumes WHERE id=?',(op['volume'],)):
            return {'status':'rejected','reason':'unknown_volume','volume':op['volume']}
    capture=active_capture(con)
    if capture and _touched(ops)&set(json.loads(capture['volumes'])):
        capture_event(con,capture['id'],p['at'],'write_blocked',{'transaction':p['id'],'phase':'prepare'})
        return {'status':'blocked','reason':'capture_barrier','capture_id':capture['id']}
    undo={}
    for op in ops:
        found=row(con,'SELECT value FROM kv WHERE volume_id=? AND key=?',(op['volume'],op['key']))
        undo[op['volume']+':'+op['key']]=found['value'] if found else 0
    con.execute('INSERT INTO transactions VALUES(?,?,?,?,?,?,?)',
                (p['id'],'prepared',json.dumps(ops,sort_keys=True),json.dumps(undo,sort_keys=True),'[]',p['at'],p['at']))
    outcome={'status':'prepared','transaction':p['id'],'undo':undo}
    decision(con,p['id'],'跨卷转账预备 保存涉及键旧值','prepared',outcome)
    return outcome

def apply(con,p):
    tx=row(con,'SELECT * FROM transactions WHERE id=?',(p['id'],))
    if not tx:return {'status':'rejected','reason':'unknown_transaction'}
    if tx['state']!='prepared':
        return {'status':'rejected','reason':'transaction_not_prepared','state':tx['state']}
    ops=json.loads(tx['ops']);applied=json.loads(tx['applied'])
    if p['volume'] not in _touched(ops):
        return {'status':'rejected','reason':'volume_not_in_transaction'}
    if p['volume'] in applied:
        return {'status':'applied','transaction':p['id'],'volume':p['volume'],'already':True}
    frozen=row(con,'SELECT frozen_by FROM volumes WHERE id=?',(p['volume'],))['frozen_by']
    if frozen:
        capture_event(con,frozen,p['at'],'write_blocked',
                      {'transaction':p['id'],'phase':'apply','volume':p['volume']})
        return {'status':'blocked','reason':'volume_frozen','capture_id':frozen}
    for op in ops:
        if op['volume']!=p['volume']:continue
        found=row(con,'SELECT value FROM kv WHERE volume_id=? AND key=?',(p['volume'],op['key']))
        base=found['value'] if found else 0
        con.execute('INSERT INTO kv VALUES(?,?,?) ON CONFLICT(volume_id,key) DO UPDATE SET value=excluded.value',
                    (p['volume'],op['key'],base+op['delta']))
    applied.append(p['volume'])
    con.execute('UPDATE transactions SET applied=?,updated_at=? WHERE id=?',
                (json.dumps(sorted(applied)),p['at'],p['id']))
    return {'status':'applied','transaction':p['id'],'volume':p['volume'],'already':False}

def commit(con,p):
    tx=row(con,'SELECT * FROM transactions WHERE id=?',(p['id'],))
    if not tx:return {'status':'rejected','reason':'unknown_transaction'}
    if tx['state']=='committed':return {'status':'committed','transaction':p['id'],'already':True}
    if tx['state']!='prepared':
        return {'status':'rejected','reason':'transaction_not_prepared','state':tx['state']}
    missing=_touched(json.loads(tx['ops']))-set(json.loads(tx['applied']))
    if missing:
        return {'status':'blocked','reason':'not_fully_applied','missing':sorted(missing)}
    con.execute("UPDATE transactions SET state='committed',updated_at=? WHERE id=?",(p['at'],p['id']))
    capture=active_capture(con)
    if capture:
        capture_event(con,capture['id'],p['at'],'transaction_committed',{'transaction':p['id']})
    outcome={'status':'committed','transaction':p['id']}
    decision(con,p['id'],'跨卷转账提交 双卷均已应用','committed',outcome)
    return outcome

def abort(con,p):
    tx=row(con,'SELECT * FROM transactions WHERE id=?',(p['id'],))
    if not tx:return {'status':'rejected','reason':'unknown_transaction'}
    if tx['state']=='aborted':return {'status':'aborted','transaction':p['id'],'already':True}
    if tx['state']!='prepared':
        return {'status':'rejected','reason':'transaction_not_prepared','state':tx['state']}
    ops=json.loads(tx['ops']);undo=json.loads(tx['undo']);applied=json.loads(tx['applied'])
    for op in ops:
        if op['volume'] in applied:
            con.execute('INSERT INTO kv VALUES(?,?,?) ON CONFLICT(volume_id,key) DO UPDATE SET value=excluded.value',
                        (op['volume'],op['key'],undo[op['volume']+':'+op['key']]))
    con.execute("UPDATE transactions SET state='aborted',updated_at=? WHERE id=?",(p['at'],p['id']))
    capture=active_capture(con)
    if capture:
        capture_event(con,capture['id'],p['at'],'transaction_aborted',{'transaction':p['id']})
    return {'status':'aborted','transaction':p['id'],'rolled_back':sorted(applied)}
