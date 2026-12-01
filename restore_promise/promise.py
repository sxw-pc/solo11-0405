"""Time-bounded promise debt across every snapshot ancestor.

祖先债务索引（方案一：每个祖先带成员证明的期限结构）
=====================================================

原始承诺（``promises`` 表）与签发/续约/释放事件是事实来源；``debt_index``
只是它们的物化视图，记录某承诺对其链上每个祖先的一条期限，并携带成员证明
（该祖先在承诺链中的位置 ``position`` 与签发时的链摘要 ``chain_digest``）。

索引按承诺维护水位线 ``debt_watermark``：水位线版本低于当前承诺版本、或
状态/期限与事实不一致，即说明该承诺的增量尚未追平。一个祖先只有在
**所有可能覆盖它的承诺** 都追平后才算被完整覆盖；缺项绝不能被当成零引用。
重建可限定在一个祖先（局部重建），因此一条无关祖先上进行中的全局重建
不会阻塞另一条已完整覆盖的祖先——覆盖范围始终可观察。

方案取舍：局部查询直接命中 ``debt_index``，但长链续约要重写该承诺链上的
每个节点（共享路径上的每次续约都更新全部共享祖先）。

suspended 不等于 released：暂停承诺的成员记录仍保全祖先到期限，只有明确
释放（或事实到期）才解除；一份共享分支的释放不解除另一份承诺的责任。
"""
import hashlib,json
from .store import row,rows,decision
from .snapshot import ancestors
from . import hold

# ---------------------------------------------------------------- 计数

def _bump(con,name,delta=1):
    con.execute('INSERT INTO debt_stats VALUES(?,?) ON CONFLICT(name) DO UPDATE SET value=value+?',
                (name,delta,delta))

def stats(con):
    """索引构建与访问分开计数；计数本身持久化，重启后可继续累加。"""
    found={x['name']:x['value'] for x in rows(con,'SELECT name,value FROM debt_stats')}
    def get(name): return found.get(name,0)
    return {'build':{'initial_entries':get('build_initial_entries'),
                     'incremental_entries':get('build_incremental_entries'),
                     'full_rebuilds':get('build_full_rebuilds'),
                     'local_rebuilds':get('build_local_rebuilds'),
                     'promises_reindexed':get('build_promises_reindexed')},
            'access':{'served_complete':get('access_served_complete'),
                      'blocked_stale':get('access_blocked_stale'),
                      'recovered_stale':get('access_recovered_stale')}}

def reset_index(con):
    """清空物化索引、水位线与计数（局部重建/恢复演练用），事实表不动。"""
    con.execute('DELETE FROM debt_index')
    con.execute('DELETE FROM debt_watermark')
    con.execute('DELETE FROM debt_stats')

# ---------------------------------------------------------------- 覆盖范围

def _attested_chain_ids(con,promise):
    """承诺用其签发时的链摘要证明当前链未变；证明失败返回 None。

    无法重新证明成员关系的承诺不允许进入索引（可能其祖先已被删除），
    覆盖判断会保守地把它视为缺口，而不是静默丢弃责任。
    """
    chain,error=ancestors(con,promise['snapshot_id'])
    if error or digest(chain)!=promise['chain_digest']:
        return None
    return chain

def missing_promises(con):
    """水位线尚未追平事实的承诺（增量竞争时这些是缺项，不是零引用）。"""
    return rows(con,'''SELECT p.id FROM promises p
        LEFT JOIN debt_watermark w ON w.promise_id=p.id
        WHERE w.promise_id IS NULL OR w.version<>p.version
           OR w.state<>p.state OR w.expires_at<>p.expires_at''')

def coverage_of(con,ancestor_id,at=None):
    """计算某祖先当前的可观察覆盖范围。

    返回 (missing, covered_promise_ids)。水位线未追平的承诺一律是缺项，
    绝不能当成零引用。水位线已追平但成员证明无法重建的承诺，只有在它仍
    可能保全该祖先（active/suspended 且未到期）时才保守视为缺口；已释放
    或已到期的承诺已无责任，不再阻塞祖先的完整覆盖判定。
    """
    fact=rows(con,'''SELECT p.* FROM promises p
        JOIN promise_debts d ON d.promise_id=p.id AND d.ancestor_id=?''',(ancestor_id,))
    watermarks={x['promise_id']:x for x in rows(con,'SELECT * FROM debt_watermark')}
    missing=[];covered=[]
    for p in fact:
        w=watermarks.get(p['id'])
        stale=(w is None or w['version']!=p['version'] or w['state']!=p['state']
               or w['expires_at']!=p['expires_at'])
        if stale:
            # 水位线未追平：缺项，绝不能当成零引用。
            missing.append(p['id']);continue
        protects=(p['state'] in ('active','suspended')
                  and (at is None or p['expires_at']>at))
        if _attested_chain_ids(con,p) is None:
            # 成员证明无法重建（如其链上某祖先已被删除）：仍有责任的保守
            # 视为缺口；已释放/已到期、不再保全任何祖先的计入已覆盖。
            if protects:missing.append(p['id'])
            else:covered.append(p['id'])
            continue
        covered.append(p['id'])
    return sorted(set(missing)),sorted(set(covered))

def _fingerprint(view):
    """对一次覆盖核对所依据的事实范围取指纹（成员证明排序后哈希）。"""
    payload=[(m['promise_id'],m['version'],m['state'],m['expires_at'],m['position'])
             for m in view['members']]
    return hashlib.sha256(json.dumps(payload,separators=(',',':')).encode()).hexdigest()

# ---------------------------------------------------------------- 构建

def reindex_promise(con,promise_id):
    """把单个承诺从事实表重新物化到索引（增量/局部重建的最小单位）。

    返回重写的成员条目数；首次建索引与之后的访问分开计数。
    """
    promise=row(con,'SELECT * FROM promises WHERE id=?',(promise_id,))
    if not promise:return 0
    before=row(con,'SELECT 1 FROM debt_watermark WHERE promise_id=?',(promise_id,))
    chain=_attested_chain_ids(con,promise)
    con.execute('DELETE FROM debt_index WHERE promise_id=?',(promise_id,))
    count=0
    if chain is not None:
        for position,node in enumerate(chain):
            con.execute('''INSERT INTO debt_index VALUES(?,?,?,?,?,?)
                ON CONFLICT(promise_id,ancestor_id) DO UPDATE SET
                 position=excluded.position,expires_at=excluded.expires_at,
                 state=excluded.state,chain_digest=excluded.chain_digest''',
                        (promise_id,node['id'],position,promise['expires_at'],
                         promise['state'],promise['chain_digest']))
            count+=1
    con.execute('''INSERT INTO debt_watermark VALUES(?,?,?,?)
        ON CONFLICT(promise_id) DO UPDATE SET version=excluded.version,
         state=excluded.state,expires_at=excluded.expires_at''',
                (promise_id,promise['version'],promise['state'],promise['expires_at']))
    _bump(con,'build_promises_reindexed')
    _bump(con,'build_initial_entries' if before is None else 'build_incremental_entries',count)
    return count

def rebuild(con,ancestor_id=None,limit=None,at=None):
    """局部（给定祖先）或全局重建，可限制本次追平的承诺数量。

    局部重建只处理事实成员包含该祖先的承诺；完整覆盖的无关祖先不需要
    等待全局重建结束。返回本次重建覆盖到的事实范围，供提交核对。
    """
    if ancestor_id is None:
        todo=[x['id'] for x in missing_promises(con)]
        scope='global'
    else:
        todo=sorted(x['promise_id'] for x in rows(
            con,'SELECT DISTINCT promise_id FROM promise_debts WHERE ancestor_id=?',
            (ancestor_id,)) if _stale(con,x['promise_id']))
        scope='local'
    if limit is not None:todo=todo[:max(0,limit)]
    rewritten=0
    for pid in todo:rewritten+=reindex_promise(con,pid)
    _bump(con,'build_full_rebuilds' if scope=='global' else 'build_local_rebuilds')
    missing=missing_promises(con)
    result={'scope':scope,'ancestor_id':ancestor_id,'reindexed':len(todo),
            'entries_rewritten':rewritten,
            'remaining_stale_promises':[x['id'] for x in missing],
            'caught_up':not missing}
    if ancestor_id is not None:
        gap,_=coverage_of(con,ancestor_id,at)
        result['ancestor_covered']=not gap
        result['coverage_gap']=gap
    return result

def _stale(con,promise_id):
    p=row(con,'SELECT * FROM promises WHERE id=?',(promise_id,))
    w=row(con,'SELECT * FROM debt_watermark WHERE promise_id=?',(promise_id,))
    return p is not None and (w is None or w['version']!=p['version']
        or w['state']!=p['state'] or w['expires_at']!=p['expires_at'])

# ---------------------------------------------------------------- 查询

def membership_facts(con,ancestor_id,at):
    """从事实表直接计算某祖先在 at 时刻的有效保全成员（参考实现同口径）。"""
    return rows(con,'''SELECT p.id AS promise_id,p.version,p.expires_at,p.state
        FROM promises p JOIN promise_debts d
         ON d.promise_id=p.id AND d.ancestor_id=?
        WHERE p.state IN ('active','suspended') AND p.expires_at>?
        ORDER BY p.id''',(ancestor_id,at))

def debt_view(con,ancestor_id,at,rebuild_limit=None):
    """可观察访问：返回带成员证明的期限结构与覆盖范围。

    索引未追平时不把缺项当成零引用：自动做一次该祖先的局部重建
    （rebuild_limit 可限制，受限而仍未追平则显式标记 incomplete/blocked）。
    """
    gap,covered=coverage_of(con,ancestor_id,at)
    was_stale=bool(gap)
    if gap:
        rebuild(con,ancestor_id,limit=rebuild_limit,at=at)
        gap,covered=coverage_of(con,ancestor_id,at)
        if gap:
            _bump(con,'access_blocked_stale')
        else:
            _bump(con,'access_recovered_stale')
    members=rows(con,'''SELECT i.promise_id,p.version,i.position,i.expires_at,i.state,i.chain_digest
        FROM debt_index i JOIN promises p ON p.id=i.promise_id
        WHERE i.ancestor_id=? ORDER BY i.promise_id''',(ancestor_id,))
    live=[m for m in members if m['state'] in ('active','suspended') and m['expires_at']>at]
    # 与事实范围交叉核对：索引条目必须仍是当前事实成员，防止陈旧成员证明放行删除。
    fact_ids={x['promise_id'] for x in membership_facts(con,ancestor_id,at)}
    live=[m for m in live if m['promise_id'] in fact_ids]
    if not was_stale:
        _bump(con,'access_served_complete')
    view={'ancestor_id':ancestor_id,'at':at,'covered':not gap,'coverage_gap':gap,
          'covered_promises':covered,'members':live,
          'blocking_promises':sorted(m['promise_id'] for m in live)}
    view['fingerprint']=_fingerprint(view)
    return view

def active_debts(con,snapshot_id,at):
    """兼容旧调用方：有效保全成员（active/suspended 且未到期）。"""
    return [{'promise_id':m['promise_id'],'version':row(
                con,'SELECT version FROM promises WHERE id=?',(m['promise_id'],))['version'],
             'expires_at':m['expires_at'],'state':m['state']}
            for m in debt_view(con,snapshot_id,at)['members']]

# ---------------------------------------------------------------- 承诺生命周期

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
    con.execute('INSERT INTO promises VALUES(?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET snapshot_id=excluded.snapshot_id,version=excluded.version,issued_at=excluded.issued_at,expires_at=excluded.expires_at,state=excluded.state,chain_digest=excluded.chain_digest',
                (p['id'],p['snapshot_id'],p['version'],p['issued_at'],p['expires_at'],'active',chain_hash))
    # 事实表：原始承诺仍是事实来源；物化索引随后从它重建。
    con.execute('DELETE FROM promise_debts WHERE promise_id=?',(p['id'],))
    for ancestor in chain:
        con.execute('INSERT INTO promise_debts VALUES(?,?,?)',(p['id'],ancestor['id'],p['expires_at']))
    reindex_promise(con,p['id'])
    result={'status':'active','chain':[x['id'] for x in chain],'debt_count':len(chain),
            'chain_digest':chain_hash,'expires_at':p['expires_at']}
    decision(con,p['snapshot_id'],'time-bounded promise debt','active',result)
    return result

def release(con,p):
    promise=row(con,'SELECT * FROM promises WHERE id=?',(p['id'],))
    if not promise:return {'status':'rejected','reason':'unknown_promise'}
    if p['version']<=promise['version']:return {'status':'rejected','reason':'stale_release'}
    con.execute('UPDATE promises SET state="released",version=? WHERE id=?',(p['version'],p['id']))
    # 释放是事实事件：索引追平后该承诺不再出现在任何祖先的有效成员里。
    reindex_promise(con,p['id'])
    result={'status':'released','debt_count':len(rows(con,'SELECT * FROM promise_debts WHERE promise_id=?',(p['id'],)))}
    decision(con,promise['snapshot_id'],'promise release','released',result)
    return result

def deletion(con,p):
    """删除入口：先核对可观察的事实覆盖范围，再进入 hold.delete。

    索引未追平绝不把缺项当零引用（局部重建受限而仍有缺口时显式 blocked）；
    覆盖核对的指纹随删除意图持久化，准备与债务增量竞争时在提交时复核——
    即使准备后产生了新的有效债务，也由 hold.delete 的指纹门禁统一拦截。
    """
    view=debt_view(con,p['snapshot_id'],p['at'],
                   rebuild_limit=p.get('index_rebuild_limit'))
    if not view['covered']:
        result={'status':'blocked','reason':'debt_index_stale',
                'coverage_gap':view['coverage_gap']}
        decision(con,p['snapshot_id'],'deletion debt check','blocked',result)
        return result
    return hold.delete(con,p,debt_coverage=view)
