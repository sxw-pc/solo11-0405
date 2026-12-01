"""祖先债务索引测试：逐步对照从所有原始承诺直接计算的参考债务。

覆盖：共享根、暂停（suspended≠released）、续约、释放、删除准备与债务
增量竞争、局部重建与可观察覆盖范围、长共享路径连续续约、删除后的重传/
新承诺/重启语义。索引的任何结论都必须与参考实现一致。
"""
import pathlib,tempfile,unittest
from restore_promise.__main__ import run
from restore_promise.store import database,row,rows
from restore_promise import promise
from restore_promise.snapshot import ancestors

# ---------------------------------------------------------------- 参考实现

def reference_debt(db,at):
    """只从事实表（promises/promise_debts 背后的原始承诺）直接计算参考债务。

    不读取 debt_index / debt_watermark，口径：state∈{active,suspended}
    且 expires_at>at 的承诺，按其实际祖先链覆盖每个祖先。
    """
    with database(db) as con:
        snaps={r['id']:dict(r) for r in rows(con,'SELECT * FROM snapshots')}
        out={}
        for p in rows(con,'SELECT * FROM promises'):
            if p['state'] not in ('active','suspended') or p['expires_at']<=at:
                continue
            cursor=p['snapshot_id'];seen=set()
            while cursor and cursor not in seen:
                seen.add(cursor)
                out.setdefault(cursor,[]).append(
                    (p['id'],p['version'],p['expires_at'],p['state']))
                cursor=snaps[cursor]['parent']
        return {k:sorted(v) for k,v in out.items()}

class DebtIndexTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.db=str(pathlib.Path(self.temp.name)/'debt.sqlite')
        # 共同根 root，两条短分支 a/b，一条长共享链 c->c1->c2->c3。
        self.snap('root',None,0,10)
        self.snap('a','root',1,11);self.snap('b','root',1,11);self.snap('c','root',1,11)
        self.snap('c1','c',2,12);self.snap('c2','c1',3,13);self.snap('c3','c2',4,14)

    def snap(self,sid,parent,gen,at):
        return run(self.db,'snapshot',dict(event_id='snap-'+sid,id=sid,version=1,
                                           parent=parent,generation=gen,
                                           checksum=sid+'-hash',captured_at=at))
    def issue(self,pid,snap,expires,version=1,event=None,issued=20):
        return run(self.db,'promise',dict(event_id=event or ('issue-'+pid),id=pid,
                                          version=version,snapshot_id=snap,
                                          issued_at=issued,expires_at=expires))
    def release(self,pid,version,event=None):
        return run(self.db,'release',dict(event_id=event or ('release-'+pid),
                                          id=pid,version=version))
    def fail_exercise(self,pid,eid,at=25):
        return run(self.db,'exercise',dict(event_id=eid,id=eid,version=1,
                                           promise_id=pid,at_time=at,
                                           expected_checksum='wrong'))
    def pass_exercise(self,pid,eid,snap,at=26):
        return run(self.db,'exercise',dict(event_id=eid,id=eid,version=1,
                                           promise_id=pid,at_time=at,
                                           expected_checksum=snap+'-hash'))
    def delete(self,did,sid,at,event=None,**extra):
        payload=dict(event_id=event or ('del-'+did),id=did,version=1,snapshot_id=sid,at=at)
        payload.update(extra)
        return run(self.db,'delete',payload)

    def assert_matches_reference(self,at,alive_only=False):
        """每个祖先的索引视图必须与参考债务逐一吻合（成员、期限、责任承诺）。

        alive_only=True 时跳过已删除祖先：指向它们的承诺无法重建成员证明，
        覆盖判断保守地保留缺口，这正是删除后不得再被放行的安全语义。
        """
        with database(self.db) as con:
            snap_rows=rows(con,'SELECT id,state FROM snapshots')
            ref=reference_debt(self.db,at)
            for r in snap_rows:
                sid=r['id']
                if alive_only and r['state']!='active':
                    self.assertNotIn(sid,ref)
                    continue
                view=promise.debt_view(con,sid,at)
                self.assertTrue(view['covered'],(sid,view['coverage_gap']))
                got=sorted((m['promise_id'],m['version'],m['expires_at'],m['state'])
                           for m in view['members'])
                self.assertEqual(got,ref.get(sid,[]),('reference mismatch',sid,at))
                self.assertEqual(view['blocking_promises'],
                                 sorted(x[0] for x in ref.get(sid,[])))
                # 成员证明：位置与链摘要必须可由承诺当前链重新验证。
                for m in view['members']:
                    pr=row(con,'SELECT snapshot_id,chain_digest FROM promises WHERE id=?',
                           (m['promise_id'],))
                    self.assertEqual(m['chain_digest'],pr['chain_digest'])
                    chain,_=ancestors(con,pr['snapshot_id'])
                    self.assertEqual(chain[m['position']]['id'],sid)
                    self.assertLess(m['position'],len(chain))

    # ------------------------------------------------------------ 共享根

    def test_shared_root_two_promises_reference_debt(self):
        self.issue('p1','a',100)          # P1 保全 root,a 到 100
        self.issue('p2','b',50)           # P2 保全 root,b 到 50
        self.assert_matches_reference(40)
        self.assert_matches_reference(60)   # P2 已到期，P1 仍在
        # 期限语义：60 时 root 只剩 P1 一份责任，而不是引用数减一的糊涂账。
        with database(self.db) as con:
            view=promise.debt_view(con,'root',60)
            self.assertEqual(view['blocking_promises'],['p1'])
            self.assertEqual([m['expires_at'] for m in view['members']],[100])

    def test_release_one_branch_keeps_other_and_opening_scenario(self):
        # 题设：共同根 P1 保全到 100、P2 保全到 50；P1 释放后 root 仍受 P2 保全。
        self.issue('p1','a',100);self.issue('p2','b',50)
        self.release('p1',2)
        self.assert_matches_reference(40)
        blocked=self.delete('d1','root',40)
        self.assertEqual(blocked['reason'],'active_promise_debt')
        self.assertEqual(blocked['promises'],['p2'])
        # P2 到期后，root 的债务解除（仍有后代，由 descendants 理由拦截，非债务）。
        free=self.delete('d2','a',51)       # a 是叶子，可真正删除
        self.assertEqual(free['status'],'deleted')

    def test_expired_promise_is_not_member_but_fact_remains(self):
        self.issue('p1','a',30)
        self.assert_matches_reference(31)
        with database(self.db) as con:
            view=promise.debt_view(con,'a',31)
            self.assertEqual(view['blocking_promises'],[])
            # 原始承诺事实仍在，只是不再是有效保全成员。
            self.assertEqual(row(con,'SELECT state FROM promises WHERE id="p1"')['state'],'active')
        self.assertEqual(self.delete('d','a',31)['status'],'deleted')

    # ------------------------------------------------------------ 暂停

    def test_suspended_is_not_released(self):
        self.issue('p1','a',100)
        self.fail_exercise('p1','e-bad')
        with database(self.db) as con:
            self.assertEqual(row(con,'SELECT state FROM promises WHERE id="p1"')['state'],'suspended')
        self.assert_matches_reference(30)
        # 暂停不等于释放：祖先仍被保全，删除被债务拦截。
        self.assertEqual(self.delete('d','a',30)['reason'],'active_promise_debt')
        # 只有明确释放才解除。
        self.release('p1',2)
        self.assert_matches_reference(30)
        self.assertEqual(self.delete('d2','a',30)['status'],'deleted')

    # ------------------------------------------------------------ 续约

    def test_renewal_extends_debt_over_whole_ancestor_chain(self):
        self.issue('p1','c3',30)            # 链 c3,c2,c1,c,root 全部保全到 30
        self.assert_matches_reference(31)   # 到期后整条链均无债务
        # 续约：延长期限必须重新覆盖整条实际祖先链。
        self.issue('p1','c3',120,version=2,event='renew-p1',issued=29)
        self.assert_matches_reference(60)
        # 叶子 c3：债务直接拦截；内部祖先在债务存续期间同样先被债务拦截。
        for sid in ('c3','c2','c1','c','root'):
            blocked=self.delete('d-'+sid,sid,60,event='pre-'+sid)
            self.assertEqual(blocked['reason'],'active_promise_debt',sid)
        with database(self.db) as con:
            self.assertEqual(promise.debt_view(con,'root',60)['blocking_promises'],['p1'])
        # 释放后整条链债务解除：叶子可删，内部祖先改由 descendants 拦截（非债务）。
        self.release('p1',3)
        self.assert_matches_reference(60)
        self.assertEqual(self.delete('d-leaf','c3',60)['status'],'deleted')
        inner=self.delete('d-inner','c2',60)
        self.assertEqual(inner['status'],'blocked')
        self.assertIn('descendants',inner['reasons'])
        self.assertNotIn('active_promise_debt',inner['reasons'])

    # ------------------------------------------------------------ 准备/竞争

    def test_prepare_then_debt_increment_blocks_resume_by_fingerprint(self):
        self.issue('p1','a',30)
        prepared=self.delete('intent','a',31,event='prep-1',prepare_only=True)
        self.assertEqual(prepared['status'],'prepared')
        # 准备与债务增量竞争：续约把期限延到 100，提交时必须核对已覆盖的事实范围。
        self.issue('p1','a',100,version=2,event='extend',issued=29)
        resumed=self.delete('intent','a',31,event='resume-1')
        self.assertIn('debt_coverage_changed',resumed['reasons'])
        with database(self.db) as con:
            self.assertEqual(row(con,'SELECT state FROM snapshots WHERE id="a"')['state'],'active')
        # 债务事实回落后（释放），重新准备的新意图可以提交。
        self.release('p1',3)
        ok=self.delete('intent2','a',31,event='commit-2')
        self.assertEqual(ok['status'],'deleted')

    def test_stale_index_must_not_treat_gap_as_zero_reference(self):
        self.issue('p1','a',100);self.issue('p2','b',100)
        with database(self.db) as con:
            promise.reset_index(con)       # 模拟索引落后于事实
            # 受限局部重建（limit=0 不追平任何承诺）：缺项不能被当成零引用。
            info=promise.rebuild(con,'root',limit=0)
            self.assertFalse(info['ancestor_covered'])
            self.assertEqual(set(info['coverage_gap']),{'p1','p2'})
        blocked=self.delete('d','root',40,index_rebuild_limit=0)
        self.assertEqual(blocked['reason'],'debt_index_stale')
        self.assertEqual(set(blocked['coverage_gap']),{'p1','p2'})
        with database(self.db) as con:
            self.assertEqual(row(con,'SELECT state FROM snapshots WHERE id="root"')['state'],'active')
        # 局部重建追平 root 的覆盖承诺后，债务被如实看到并拦截。
        with database(self.db) as con:
            info=promise.rebuild(con,'root')
            self.assertTrue(info['ancestor_covered'])
        self.assertEqual(self.delete('d2','root',40)['reason'],'active_promise_debt')

    def test_suspended_promise_gap_never_reads_as_zero_reference(self):
        # 暂停（suspended≠released）叠加索引落后：缺项仍必须拦住删除。
        self.issue('p1','a',100)
        self.fail_exercise('p1','e-bad')
        with database(self.db) as con:
            promise.reset_index(con)
            gap,_=promise.coverage_of(con,'a',at=40)
            self.assertEqual(gap,['p1'])     # 暂停承诺是缺口，不是零引用
        blocked=self.delete('d','a',40,index_rebuild_limit=0)
        self.assertEqual(blocked['reason'],'debt_index_stale')
        # 追平后看到的是暂停债务本身，而非放行。
        self.assertEqual(self.delete('d2','a',40)['reason'],'active_promise_debt')
        self.assert_matches_reference(40)

    # ------------------------------------------------------------ 局部重建

    def test_local_rebuild_does_not_block_fully_covered_unrelated_ancestor(self):
        self.issue('p1','c3',100)          # 覆盖 c3,c2,c1,c,root
        self.issue('p2','a',100)           # 覆盖 a,root
        self.issue('p3','b',100)           # 覆盖 b,root
        with database(self.db) as con:
            promise.reset_index(con)
            # 一次受限的“全局重建”只追平一个承诺，全局仍未追平。
            partial=promise.rebuild(con,limit=1)
            self.assertFalse(partial['caught_up'])
            self.assertTrue(partial['remaining_stale_promises'])
            # 但无关祖先 c1 只需自己的覆盖承诺追平即可得到完整索引。
            local=promise.rebuild(con,'c1')
            self.assertTrue(local['ancestor_covered'])
            view=promise.debt_view(con,'c1',50)
            self.assertTrue(view['covered'])
            self.assertEqual(view['blocking_promises'],['p1'])
            # 完整覆盖的祖先不被仍在进行的全局重建阻塞。
            self.assertEqual(promise.stats(con)['access']['blocked_stale'],0)
        # 收尾全局重建后，全部祖先重新与参考债务吻合。
        with database(self.db) as con:
            self.assertTrue(promise.rebuild(con)['caught_up'])
        self.assert_matches_reference(50)

    def test_rebuild_is_scope_observable_and_idempotent(self):
        self.issue('p1','a',100);self.issue('p2','b',50)
        with database(self.db) as con:
            promise.reset_index(con)
            local=promise.rebuild(con,'a')
            self.assertEqual(local['scope'],'local')
            self.assertEqual(local['reindexed'],1)
            self.assertTrue(local['ancestor_covered'])
            # 已追平后再次局部重建是空操作。
            again=promise.rebuild(con,'a')
            self.assertEqual(again['reindexed'],0)
            self.assertEqual(again['entries_rewritten'],0)
            full=promise.rebuild(con)
            self.assertEqual(full['scope'],'global')
            self.assertTrue(full['caught_up'])
            self.assertEqual(promise.stats(con)['build']['local_rebuilds'],2)
            self.assertEqual(promise.stats(con)['build']['full_rebuilds'],1)

    # ------------------------------------------------------------ 长共享路径续约

    def test_long_shared_path_renewals_and_who_gets_full_index_first(self):
        # 长共享链 c->c1->c2->c3 上连续续约；旁支 a 只有一份承诺。
        self.issue('p1','c3',100)
        chain=('c3','c2','c1','c','root')
        with database(self.db) as con:
            first=promise.stats(con)['build']
            # 首次建索引：5 个祖先全部是初始条目。
            self.assertEqual(first['initial_entries'],5)
            self.assertEqual(first['incremental_entries'],0)
        for ver,exp in ((2,120),(3,140),(4,160)):
            self.issue('p1','c3',exp,version=ver,event='renew-%d'%ver,issued=30+ver)
        with database(self.db) as con:
            after=promise.stats(con)['build']
            # 每次长链续约都重写整条链：3 次 × 5 个节点的增量更新。
            self.assertEqual(after['incremental_entries'],15)
            self.assertEqual(after['initial_entries'],5)
        # 旁支新承诺是它自己的初始建索引，与长链续约分开计数。
        self.issue('p2','a',100)
        with database(self.db) as con:
            self.assertEqual(promise.stats(con)['build']['initial_entries'],7)
        # 全库落后时，谁先得到完整索引：覆盖承诺更少的叶子先追平。
        with database(self.db) as con:
            promise.reset_index(con)
            leaf=promise.rebuild(con,'c3')            # 只有 p1 覆盖 c3
            self.assertTrue(leaf['ancestor_covered'])
            # root 被 p1,p2 共同覆盖：仅重建 p1 仍留下 p2 缺口，不能算完整索引。
            partial=promise.reindex_promise(con,'p1')
            self.assertEqual(partial,5)
            root_gap,_=promise.coverage_of(con,'root')
            self.assertEqual(root_gap,['p2'])
            # c3 的删除先得到完整索引（债务拦截是完整索引下的真实结论）。
            view=promise.debt_view(con,'c3',50)
            self.assertTrue(view['covered'])
            self.assertEqual(view['blocking_promises'],['p1'])
            # 追平 p2 后 root 才完整。
            promise.reindex_promise(con,'p2')
            self.assertEqual(promise.coverage_of(con,'root')[0],[])
        self.assert_matches_reference(50)

    def test_initial_build_and_later_access_counted_separately(self):
        self.issue('p1','a',100)
        with database(self.db) as con:
            self.assertEqual(promise.stats(con)['build']['initial_entries'],2)  # a,root
            promise.debt_view(con,'root',40)
            self.assertEqual(promise.stats(con)['access']['served_complete'],1)
            # 落后之后的访问走恢复计数，而不是混入首次建索引。
            promise.reset_index(con)
        self.assertEqual(self.delete('d','a',40)['reason'],'active_promise_debt')
        with database(self.db) as con:
            access=promise.stats(con)['access']
            self.assertEqual(access['recovered_stale'],1)
            self.assertEqual(access['blocked_stale'],0)
            # 清空水位线后的恢复属于重新首次建索引，与在线续约的增量桶区分。
            self.assertEqual(promise.stats(con)['build']['initial_entries'],2)
            self.assertEqual(promise.stats(con)['build']['incremental_entries'],0)

    # ------------------------------------------------------------ 删除后重传/重启

    def test_delete_survives_restart_replay_and_rejects_deleted_ancestor(self):
        self.issue('p1','a',30)
        self.issue('p2','b',100)
        # 叶子 a 的债务到期解除，删除成功。
        self.assertEqual(self.delete('d','a',31)['status'],'deleted')
        # 重启：事实与索引均持久化，删除结论不改写。
        with database(self.db) as con:
            self.assertEqual(row(con,'SELECT state FROM snapshots WHERE id="a"')['state'],'deleted')
            self.assertTrue(promise.rebuild(con)['caught_up'])
        # 重传旧事件（同 event_id）：幂等返回原结论，不重新执行。
        replay=self.issue('p1','a',30,event='issue-p1')
        self.assertEqual(replay['status'],'active')
        # 用新事件号向已删除祖先重传旧续约：事实链已断，拒绝且旧删除不变。
        stale_renew=self.issue('p1','a',200,version=2,event='late-renew',issued=29)
        self.assertEqual(stale_renew['reason'],'deleted_ancestor')
        # 仍存活分支上重传一个版本号不大于当前的旧释放：被拒绝，不产生新事实。
        stale_release=self.release('p2',1,event='late-release')
        self.assertEqual(stale_release['reason'],'stale_release')
        with database(self.db) as con:
            self.assertEqual(row(con,'SELECT state FROM snapshots WHERE id="a"')['state'],'deleted')
            self.assertEqual(row(con,'SELECT state FROM promises WHERE id="p2"')['state'],'active')
        # 另一分支提交新承诺：不得指向已删除祖先 a。
        bad=self.issue('p3','a',100,event='p3-on-deleted')
        self.assertEqual(bad['reason'],'deleted_ancestor')
        # 仍存在的祖先按当前真实债务判断：b 被 p2 保全，root 被 p2 保全。
        self.assertEqual(self.delete('d-b','b',40)['reason'],'active_promise_debt')
        self.assert_matches_reference(40,alive_only=True)
        # p2 释放后 b 可删；root 仍有后代 c 链，删除被 descendants 拦截而非债务。
        self.release('p2',2)
        self.assertEqual(self.delete('d-b2','b',40)['status'],'deleted')
        root=self.delete('d-root','root',40)
        self.assertIn('descendants',root['reasons'])
        self.assertNotIn('active_promise_debt',root['reasons'])

    def test_opening_scenario_remaining_responsibility_and_deadline(self):
        # 共同根上 P1 保全到 100、P2 保全到 50。
        self.issue('p1','a',100);self.issue('p2','b',50)
        with database(self.db) as con:
            view=promise.debt_view(con,'root',40)
            self.assertEqual(sorted((m['promise_id'],m['expires_at'])
                                    for m in view['members']),
                             [('p1',100),('p2',50)])
        # P1 释放：根不是“引用数减一就能删”，剩下的责任与期限仍可观察。
        self.release('p1',2)
        with database(self.db) as con:
            view=promise.debt_view(con,'root',40)
            self.assertEqual(view['blocking_promises'],['p2'])
            self.assertEqual(view['members'][0]['expires_at'],50)
            self.assertTrue(view['covered'])
        # 到 51，P2 也到期：root 的承诺债务清零（结构上仍有后代，另行处理）。
        with database(self.db) as con:
            self.assertEqual(promise.debt_view(con,'root',51)['blocking_promises'],[])
        # 叶子 a 上 P1 已释放，可删除；叶子 b 上 P2 已到期，可删除。
        self.assertEqual(self.delete('da','a',40)['status'],'deleted')
        self.assertEqual(self.delete('db','b',51)['status'],'deleted')

    def test_replay_identical_release_event_is_idempotent(self):
        self.issue('p1','a',100)
        first=self.release('p1',2,event='rel')
        second=self.release('p1',2,event='rel')   # 同 event_id 重传
        self.assertEqual(first,second)
        self.assert_matches_reference(40)
        self.assertEqual(self.delete('d','a',40)['status'],'deleted')


if __name__=='__main__':unittest.main()
