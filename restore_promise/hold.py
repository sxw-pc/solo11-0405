import json
from .store import row,rows,decision
from .snapshot import ancestors,descendants
from . import promise

def apply(con,p):
    node=row(con,'SELECT * FROM snapshots WHERE id=?',(p['snapshot_id'],))
    if not node: return {'status':'rejected','reason':'unknown_snapshot'}
    old=row(con,'SELECT * FROM holds WHERE id=?',(p['id'],))
    if old and p['version']<=old['version']:
        return {'status':'rejected','reason':'stale_hold_version'}
    con.execute('INSERT INTO holds VALUES(?,?,?,?) ON CONFLICT(id) DO UPDATE SET snapshot_id=excluded.snapshot_id,active=excluded.active,version=excluded.version',
                (p['id'],p['snapshot_id'],int(p.get('active',True)),p['version']))
    affected=[p['snapshot_id']]+descendants(con,p['snapshot_id'])
    outcome={'status':'accepted','affected':affected,'active':bool(p.get('active',True))}
    decision(con,p['snapshot_id'],'冻结令覆盖哪些后代 时裁定业务可执行资格','accepted',outcome)
    return outcome

def retain(con,p):
    if not row(con,'SELECT id FROM snapshots WHERE id=?',(p['snapshot_id'],)):
        return {'status':'rejected','reason':'unknown_snapshot'}
    old=row(con,'SELECT version FROM policies WHERE id=?',(p['id'],))
    if old and p['version']<=old['version']: return {'status':'rejected','reason':'stale_policy'}
    con.execute('INSERT INTO policies VALUES(?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET snapshot_id=excluded.snapshot_id,retain_until=excluded.retain_until,version=excluded.version,state=excluded.state',
                (p['id'],p['snapshot_id'],p['retain_until'],p['version'],'active'))
    return {'status':'accepted','retain_until':p['retain_until']}

def blockers(con,snapshot_id,at):
    chain,error=ancestors(con,snapshot_id)
    if error: return [error]
    blockers=[]
    for node in chain:
        for h in rows(con,'SELECT id FROM holds WHERE snapshot_id=? AND active=1',(node['id'],)):
            blockers.append('hold:'+h['id'])
    for policy in rows(con,'SELECT id FROM policies WHERE snapshot_id=? AND state="active" AND retain_until>?',(snapshot_id,at)):
        blockers.append('retention:'+policy['id'])
    for clone in rows(con,'SELECT id,snapshot_id FROM clones WHERE active=1'):
        clone_chain,clone_error=ancestors(con,clone['snapshot_id'])
        if not clone_error and snapshot_id in {x['id'] for x in clone_chain}:
            blockers.append('clone:'+clone['id'])
    return blockers

def reference_count(con,snapshot_id):
    descendants_set=set(descendants(con,snapshot_id))
    descendants_set.add(snapshot_id)
    clones=rows(con,'SELECT snapshot_id FROM clones WHERE active=1')
    return sum(x['snapshot_id'] in descendants_set for x in clones)

def delete(con,p,debt_coverage=None):
    node=row(con,'SELECT * FROM snapshots WHERE id=?',(p['snapshot_id'],))
    if not node: return {'status':'rejected','reason':'unknown_snapshot'}
    reasons=blockers(con,p['snapshot_id'],p['at'])
    expected=p.get('expected_hold_version')
    if expected is not None:
        latest=con.execute('SELECT COALESCE(MAX(version),0) FROM holds WHERE snapshot_id=?',(p['snapshot_id'],)).fetchone()[0]
        if latest!=expected:reasons.append('hold_version_changed')
    if descendants(con,p['snapshot_id']): reasons.append('descendants')
    refs=reference_count(con,p['snapshot_id'])
    intent=row(con,'SELECT * FROM delete_intents WHERE id=?',(p['id'],))
    if intent and intent['observed_refs']!=refs:reasons.append('references_changed_on_resume')
    # 提交时复核准备阶段已覆盖的事实范围：准备与债务增量竞争时，
    # 续约/新承诺会改变债务指纹，旧的删除准备不得在新事实下静默生效。
    coverage_row=row(con,'SELECT * FROM debt_coverage WHERE delete_id=?',(p['id'],))
    if debt_coverage is None and not coverage_row:
        # 未经 promise.deletion 覆盖核对的直接调用：现场按事实范围核对一次。
        debt_coverage=promise.debt_view(con,p['snapshot_id'],p['at'])
    if debt_coverage is not None:
        if not debt_coverage.get('covered',True):
            reasons.append('debt_index_stale')
        # 任何未到期且未释放（含 suspended）的承诺仍保全该祖先，禁止删除。
        if debt_coverage.get('blocking_promises'):
            reasons.append('active_promise_debt')
        fingerprint=debt_coverage['fingerprint']
        if coverage_row is None:
            con.execute('INSERT INTO debt_coverage VALUES(?,?,?,?)',
                        (p['id'],p['snapshot_id'],fingerprint,
                         json.dumps(debt_coverage.get('blocking_promises',[]))))
        elif coverage_row['fingerprint']!=fingerprint:
            reasons.append('debt_coverage_changed')
    if not intent:
        con.execute('INSERT INTO delete_intents VALUES(?,?,?,?)',(p['id'],p['snapshot_id'],refs,'prepared'))
    if p.get('prepare_only'):
        prepared={'status':'prepared','observed_refs':refs,'reasons':sorted(reasons)}
        if 'active_promise_debt' in reasons:
            prepared['reason']='active_promise_debt'
            prepared['promises']=debt_coverage.get('blocking_promises',[]) if debt_coverage else []
        return prepared
    outcome={'status':'blocked' if reasons else 'deleted','reasons':sorted(reasons)}
    if reasons and 'active_promise_debt' in reasons:
        # 兼容旧调用方的顶层主因字段。
        outcome['reason']='active_promise_debt'
        outcome['promises']=debt_coverage.get('blocking_promises',[]) if debt_coverage else []
    if not reasons: con.execute('UPDATE snapshots SET state="deleted" WHERE id=?',(p['snapshot_id'],))
    con.execute('UPDATE delete_intents SET status=? WHERE id=?',(outcome['status'],p['id']))
    decision(con,p['snapshot_id'],'过期政策是否释放删除资格 时裁定业务可执行资格',outcome['status'],outcome)
    return outcome
