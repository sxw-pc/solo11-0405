"""Multi-volume consistent capture across two key/value volumes.

Every scenario drives the real SQLite ledger through the run() entry point;
each run() call opens a fresh connection, so the gap between any two actions
is a process restart. Balances, capture state and promise state are read back
from a freshly opened database — never from fixture constants — and the
sealed member images are copied from the live volumes at capture time, not
written into the fixture.
"""
import json,tempfile,unittest
from pathlib import Path
from restore_promise.__main__ import run
from restore_promise.store import database,row,rows
from restore_promise.capture import group_balances
from restore_promise.exercise import report

ISSUED=50
EXPIRES=500
AT_TIME=60

class GroupCaptureTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.db=str(Path(self.tmp.name)/'group.sqlite')
        self.clock=0
        self.step=0

    def at(self):
        self.clock+=1
        return self.clock

    def call(self,command,event,**payload):
        return run(self.db,command,{'event_id':event,'version':1,'at':self.at(),**payload})

    def make_volumes(self):
        self.call('volume','vol-a',id='va',keys={'A':100})
        self.call('volume','vol-b',id='vb',keys={'B':100})

    def prepare_transfer(self,tx='tx1',event=None):
        return self.call('tx-prepare',event or 'prepare-'+tx,id=tx,ops=[
            {'volume':'va','key':'A','delta':-10},
            {'volume':'vb','key':'B','delta':10}])

    def apply(self,tx,volume,event=None):
        return self.call('tx-apply',event or 'apply-%s-%s'%(tx,volume),id=tx,volume=volume)

    def commit(self,tx='tx1'):
        return self.call('tx-commit','commit-'+tx,id=tx)

    def begin_capture(self,cap='cap1',parent=None):
        return self.call('capture','begin-'+cap,id=cap,volumes=['va','vb'],parent=parent)

    def advance(self,cap='cap1'):
        self.step+=1
        return self.call('capture-advance','advance-%s-%d'%(cap,self.step),id=cap)

    def drive(self,cap='cap1'):
        last=None
        for _ in range(10):
            last=self.advance(cap)
            if last['status']=='completed':return last
        self.fail('capture did not complete: %r'%(last,))

    def live(self):
        with database(self.db) as con:
            balances={}
            for entry in rows(con,'SELECT volume_id,key,value FROM kv ORDER BY volume_id,key'):
                balances.setdefault(entry['volume_id'],{})[entry['key']]=entry['value']
            return balances

    def image(self,cap='cap1'):
        with database(self.db) as con:
            return group_balances(con,cap)

    def capture_row(self,cap='cap1'):
        with database(self.db) as con:
            return row(con,'SELECT * FROM captures WHERE id=?',(cap,))

    def promise(self,snapshot_id,event='promise-1'):
        return self.call('promise',event,id='p1',snapshot_id=snapshot_id,
                         issued_at=ISSUED,expires_at=EXPIRES)

    def exercise(self,checksum,event='exercise-1',exercise_id='e1'):
        return self.call('exercise',event,id=exercise_id,promise_id='p1',
                         at_time=AT_TIME,expected_checksum=checksum)

    def test_inflight_transfer_commits_during_capture_included_whole(self):
        self.make_volumes()
        self.prepare_transfer()
        self.apply('tx1','va')
        self.assertEqual(self.live(),{'va':{'A':90},'vb':{'B':100}})
        begun=self.begin_capture()
        self.assertEqual(begun['in_flight'],['tx1'])
        waiting=self.advance()
        self.assertEqual(waiting,{'status':'quiescing','capture_id':'cap1','waiting':['tx1']})
        # 采集等待期间,在途事务获准继续并提交
        self.apply('tx1','vb')
        self.assertEqual(self.commit()['status'],'committed')
        done=self.drive()
        self.assertEqual(done['included'],['tx1'])
        self.assertEqual(done['excluded'],[])
        # 恢复点必须包含完整事务:90/110,绝不能是只扣未转的 90/100
        self.assertEqual(self.image(),{'va':{'A':90},'vb':{'B':110}})
        self.assertNotEqual(self.image(),{'va':{'A':90},'vb':{'B':100}})

    def test_inflight_transfer_aborted_during_capture_excluded_whole(self):
        self.make_volumes()
        self.prepare_transfer()
        self.apply('tx1','va')
        self.begin_capture()
        self.advance()
        aborted=self.call('tx-abort','abort-tx1',id='tx1')
        self.assertEqual(aborted['rolled_back'],['va'])
        self.assertEqual(self.live(),{'va':{'A':100},'vb':{'B':100}})
        done=self.drive()
        self.assertEqual(done['included'],[])
        self.assertEqual(done['excluded'],['tx1'])
        # 整体排除:切面回到 100/100,同样不存在 90/100
        self.assertEqual(self.image(),{'va':{'A':100},'vb':{'B':100}})

    def test_transfer_committed_before_capture_is_in_the_cut(self):
        self.make_volumes()
        self.prepare_transfer()
        self.apply('tx1','va')
        self.apply('tx1','vb')
        self.commit()
        begun=self.begin_capture()
        self.assertEqual(begun['in_flight'],[])
        self.drive()
        self.assertEqual(self.image(),{'va':{'A':90},'vb':{'B':110}})

    def test_completed_capture_binds_images_to_chain_and_promise_flow(self):
        self.make_volumes()
        self.call('snapshot','root',id='root',parent=None,generation=0,
                  checksum='root-hash',captured_at=1)
        self.prepare_transfer()
        self.apply('tx1','va');self.apply('tx1','vb');self.commit()
        self.begin_capture(parent='root')
        done=self.drive()
        with database(self.db) as con:
            snap=row(con,'SELECT * FROM snapshots WHERE id=?',(done['snapshot_id'],))
            self.assertEqual(snap['parent'],'root')
            self.assertEqual(snap['generation'],1)
            self.assertEqual(snap['checksum'],done['checksum'])
        issued=self.promise(done['snapshot_id'])
        self.assertEqual(issued['status'],'active')
        self.assertEqual(issued['chain'],[done['snapshot_id'],'root'])
        result=self.exercise(done['checksum'])
        self.assertEqual(result['status'],'passed')
        self.assertEqual(result['group']['balances'],{'va':{'A':90},'vb':{'B':110}})
        with database(self.db) as con:
            self.assertEqual(report(con,'p1',AT_TIME+1)['status'],'valid')

    def test_writes_blocked_mid_capture_and_permitted_after(self):
        self.make_volumes()
        self.prepare_transfer()
        self.apply('tx1','va')
        self.begin_capture()
        self.advance()
        # 采集期间,在途事务把同一键 B 再次改写并提交,镜像须反映改写后的值
        self.apply('tx1','vb')
        self.commit()
        self.advance()  # 在途清零,冻结两卷
        copied=self.advance()  # 复制 va
        self.assertEqual(copied['copied'],'va')
        # A 已复制、采集未完成:涉及成员卷的新事务被 barrier 阻塞
        blocked=self.prepare_transfer('tx2')
        self.assertEqual(blocked['status'],'blocked')
        self.assertEqual(blocked['reason'],'capture_barrier')
        status=self.call('capture-status','status-mid',id='cap1')
        self.assertEqual(status['status'],'copying')
        self.assertEqual(status['frozen_volumes'],['va','vb'])
        journal_blocked=[e['detail'] for e in status['journal'] if e['kind']=='write_blocked']
        self.assertEqual(journal_blocked,[{'phase':'prepare','transaction':'tx2'}])
        done=self.drive()
        self.assertEqual(done['included'],['tx1'])
        # 采集完成后写入获准继续,已封存镜像保持切面不变
        self.assertEqual(self.prepare_transfer('tx2',event='prepare-tx2-retry')['status'],'prepared')
        self.apply('tx2','va');self.apply('tx2','vb');self.commit('tx2')
        self.assertEqual(self.live(),{'va':{'A':80},'vb':{'B':120}})
        self.assertEqual(self.image(),{'va':{'A':90},'vb':{'B':110}})

    def test_restart_between_member_copies_resumes_same_capture(self):
        self.make_volumes()
        self.begin_capture()
        self.advance()  # 冻结
        first=self.advance()  # 复制 va 后进程退出
        self.assertEqual(first['copied'],'va')
        with database(self.db) as con:
            self.assertEqual(row(con,"SELECT state FROM captures WHERE id='cap1'")['state'],'copying')
            self.assertEqual(row(con,"SELECT state FROM capture_members WHERE capture_id='cap1' AND volume_id='va'")['state'],'copied')
            self.assertEqual(row(con,"SELECT state FROM capture_members WHERE capture_id='cap1' AND volume_id='vb'")['state'],'pending')
            self.assertEqual(row(con,"SELECT frozen_by FROM volumes WHERE id='vb'")['frozen_by'],'cap1')
        # 重启:沿原采集身份推进,不重新开始
        second=self.advance()
        self.assertEqual(second['copied'],'vb')
        done=self.drive()
        self.assertEqual(done['status'],'completed')
        self.assertEqual(self.image(),{'va':{'A':100},'vb':{'B':100}})

    def test_restart_during_partial_thaw_releases_every_volume(self):
        self.make_volumes()
        self.begin_capture()
        self.advance();self.advance();self.advance()  # 冻结、复制两卷
        thawed=self.advance()  # 只解冻 va 后进程退出
        self.assertEqual(thawed['thawed'],'va')
        with database(self.db) as con:
            self.assertIsNone(row(con,"SELECT frozen_by FROM volumes WHERE id='va'")['frozen_by'])
            self.assertEqual(row(con,"SELECT frozen_by FROM volumes WHERE id='vb'")['frozen_by'],'cap1')
            self.assertEqual(row(con,"SELECT state FROM captures WHERE id='cap1'")['state'],'thawing')
        done=self.advance()  # 重启后继续解冻 vb 并完成
        self.assertEqual(done['status'],'completed')
        with database(self.db) as con:
            for volume_id in ('va','vb'):
                self.assertIsNone(row(con,'SELECT frozen_by FROM volumes WHERE id=?',(volume_id,))['frozen_by'])
            self.assertEqual(row(con,"SELECT state FROM captures WHERE id='cap1'")['state'],'completed')

    def test_half_copied_image_cannot_back_a_promise(self):
        self.make_volumes()
        self.begin_capture()
        self.advance()
        copied=self.advance()
        self.assertEqual(copied['copied'],'va')
        rejected=self.promise('group-cap1')
        self.assertEqual(rejected['status'],'rejected')
        self.assertEqual(rejected['reason'],'missing_parent')
        with database(self.db) as con:
            self.assertIsNone(row(con,"SELECT id FROM promises WHERE id='p1'"))

    def test_status_and_repeated_advance_have_no_side_effects(self):
        self.make_volumes()
        self.prepare_transfer()
        self.apply('tx1','va')
        again=self.apply('tx1','va',event='apply-tx1-va-again')
        self.assertTrue(again['already'])
        self.assertEqual(self.live()['va'],{'A':90})
        self.begin_capture()
        payload={'event_id':'advance-replayed','id':'cap1','version':1,'at':self.at()}
        first=run(self.db,'capture-advance',payload)
        self.assertEqual(run(self.db,'capture-advance',payload),first)
        self.assertEqual(first['status'],'quiescing')
        state=self.capture_row()['state']
        self.call('capture-status','status-1',id='cap1')
        self.call('capture-status','status-2',id='cap1')
        self.assertEqual(self.capture_row()['state'],state)
        with database(self.db) as con:
            self.assertEqual(row(con,"SELECT state FROM transactions WHERE id='tx1'")['state'],'prepared')
            self.assertEqual(len(rows(con,'SELECT * FROM kv')),2)

    def test_exercise_reads_sealed_image_after_later_transfer(self):
        self.make_volumes()
        self.prepare_transfer()
        self.apply('tx1','va');self.apply('tx1','vb');self.commit()
        self.begin_capture()
        done=self.drive()
        self.assertEqual(self.promise(done['snapshot_id'])['status'],'active')
        # 承诺生效后,一笔合法跨卷转账改变在线卷
        self.prepare_transfer('tx2')
        self.apply('tx2','va');self.apply('tx2','vb');self.commit('tx2')
        self.assertEqual(self.live(),{'va':{'A':80},'vb':{'B':120}})
        # 原承诺的演练仍读出旧镜像的整组余额
        result=self.exercise(done['checksum'])
        self.assertEqual(result['status'],'passed')
        self.assertEqual(result['group']['balances'],{'va':{'A':90},'vb':{'B':110}})
        with database(self.db) as con:
            self.assertEqual(report(con,'p1',AT_TIME+1)['status'],'valid')

    def test_tampered_member_image_fails_exercise_and_suspends(self):
        self.make_volumes()
        self.prepare_transfer()
        self.apply('tx1','va');self.apply('tx1','vb');self.commit()
        self.begin_capture()
        done=self.drive()
        self.promise(done['snapshot_id'])
        self.assertEqual(self.exercise(done['checksum'])['status'],'passed')
        # 有人改坏一份成员镜像;在线卷其实完好,演练不得从在线卷补齐
        with database(self.db) as con:
            con.execute("UPDATE capture_images SET value=95 WHERE capture_id='cap1' AND volume_id='va' AND key='A'")
        self.assertEqual(self.live(),{'va':{'A':90},'vb':{'B':110}})
        failed=self.exercise(done['checksum'],event='exercise-2',exercise_id='e2')
        self.assertEqual(failed['status'],'failed')
        self.assertIn('member_image_corrupted',failed['reasons'])
        with database(self.db) as con:
            self.assertEqual(row(con,"SELECT state FROM promises WHERE id='p1'")['state'],'suspended')
            outcome=report(con,'p1',AT_TIME+1)
            self.assertEqual(outcome['status'],'invalid')
            self.assertIn('member_image_corrupted',outcome['reasons'])

    def test_capture_journal_explains_inclusion_and_write_blocking(self):
        self.make_volumes()
        self.prepare_transfer()
        self.apply('tx1','va')
        self.begin_capture()
        self.advance()
        self.apply('tx1','vb')
        self.commit()
        self.advance()  # 冻结
        self.prepare_transfer('tx2')  # 被 barrier 阻塞
        self.drive()
        status=self.call('capture-status','status-final',id='cap1')
        kinds=[entry['kind'] for entry in status['journal']]
        self.assertEqual(kinds[0],'barrier_raised')
        self.assertEqual(status['journal'][0]['detail']['in_flight'],['tx1'])
        self.assertIn('transaction_committed',kinds)
        self.assertIn('volumes_frozen',kinds)
        self.assertEqual(kinds.count('member_copied'),2)
        self.assertEqual(kinds.count('member_thawed'),2)
        completed=[e['detail'] for e in status['journal'] if e['kind']=='capture_completed'][0]
        self.assertEqual(completed['included'],['tx1'])
        blocked=[e['detail'] for e in status['journal'] if e['kind']=='write_blocked']
        self.assertEqual(blocked,[{'phase':'prepare','transaction':'tx2'}])
        evidence=json.loads(self.capture_row()['evidence'])
        self.assertEqual(evidence['included'],['tx1'])
        self.assertEqual(evidence['writes_blocked'],blocked)
        self.assertEqual(evidence['strategy'],'quiesce_then_freeze')

    def test_unrelated_volume_stays_writable_and_unfrozen(self):
        self.make_volumes()
        self.call('volume','vol-c',id='vc',keys={'C':7})
        self.begin_capture()
        self.advance()  # 冻结 va、vb
        with database(self.db) as con:
            self.assertIsNone(row(con,"SELECT frozen_by FROM volumes WHERE id='vc'")['frozen_by'])
        prepared=self.call('tx-prepare','prepare-vc',id='tx-c',ops=[{'volume':'vc','key':'C','delta':3}])
        self.assertEqual(prepared['status'],'prepared')
        self.apply('tx-c','vc')
        self.commit('tx-c')
        self.assertEqual(self.live()['vc'],{'C':10})
        blocked=self.call('tx-prepare','prepare-blocked',id='tx-b',
                          ops=[{'volume':'vb','key':'B','delta':1}])
        self.assertEqual(blocked['reason'],'capture_barrier')
        self.drive()
        with database(self.db) as con:
            self.assertIsNone(row(con,"SELECT frozen_by FROM volumes WHERE id='vc'")['frozen_by'])

if __name__=='__main__':unittest.main()
