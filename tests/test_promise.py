import pathlib,tempfile,unittest
from restore_promise.__main__ import run
from restore_promise.store import database,row,rows
from restore_promise.exercise import report
import restore_promise
print('IMPORTED_MODULE_FILE',restore_promise.__file__)

class PromiseTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.path=str(pathlib.Path(self.temp.name)/'state.sqlite')
        self.root=dict(event_id='root',id='root',version=1,parent=None,generation=0,checksum='root-hash',captured_at=10)
        run(self.path,'snapshot',self.root)
        run(self.path,'snapshot',dict(event_id='branch-a',id='a',version=1,parent='root',generation=1,checksum='a-hash',captured_at=11))
        run(self.path,'snapshot',dict(event_id='branch-b',id='b',version=1,parent='root',generation=1,checksum='b-hash',captured_at=11))
    def promise(self,pid='p1',snapshot='a',expires=100,event='promise'):
        return run(self.path,'promise',dict(event_id=event,id=pid,version=1,snapshot_id=snapshot,issued_at=20,expires_at=expires))
    def test_full_ancestor_debt_and_branch_isolation(self):
        first=self.promise()
        self.assertEqual(first['chain'],['a','root'])
        second=self.promise(pid='p2',snapshot='b',event='promise2')
        self.assertEqual(second['chain'],['b','root'])
        with database(self.path) as con:
            self.assertEqual(len(rows(con,'SELECT * FROM promise_debts WHERE ancestor_id="root"')),2)
            self.assertEqual(len(rows(con,'SELECT * FROM promise_debts WHERE ancestor_id="a"')),1)
    def test_other_branch_promise_blocks_shared_ancestor_deletion(self):
        self.promise();self.promise(pid='p2',snapshot='b',event='promise2')
        run(self.path,'release',dict(event_id='release',id='p1',version=2))
        result=run(self.path,'delete',dict(event_id='delete',id='d1',version=1,snapshot_id='root',at=50))
        self.assertEqual(result['reason'],'active_promise_debt')
        self.assertEqual(result['promises'],['p2'])
    def test_expired_promise_releases_debt(self):
        self.promise(expires=30)
        result=run(self.path,'delete',dict(event_id='del',id='d',version=1,snapshot_id='a',at=31))
        self.assertEqual(result['status'],'deleted')
    def test_exercise_failure_suspends_promise_and_report(self):
        self.promise()
        bad=run(self.path,'exercise',dict(event_id='bad',id='e1',version=1,promise_id='p1',at_time=25,expected_checksum='wrong'))
        self.assertEqual(bad['status'],'failed')
        with database(self.path) as con:
            self.assertEqual(row(con,'SELECT state FROM promises WHERE id="p1"')['state'],'suspended')
            self.assertEqual(report(con,'p1',26)['status'],'invalid')
        renewal=run(self.path,'promise',dict(event_id='renew',id='p1',version=2,snapshot_id='a',issued_at=26,expires_at=120))
        self.assertEqual(renewal['reason'],'fresh_exercise_required')
    def test_reexercise_can_restore_renewal_eligibility(self):
        self.promise()
        run(self.path,'exercise',dict(event_id='bad',id='e1',version=1,promise_id='p1',at_time=25,expected_checksum='wrong'))
        good=run(self.path,'exercise',dict(event_id='good',id='e2',version=1,promise_id='p1',at_time=26,expected_checksum='a-hash'))
        self.assertEqual(good['status'],'passed')
        self.assertEqual(run(self.path,'promise',dict(event_id='renew',id='p1',version=2,snapshot_id='a',issued_at=27,expires_at=120))['status'],'active')
    def test_late_or_missing_parent_cannot_be_promised(self):
        bad=run(self.path,'snapshot',dict(event_id='orphan',id='orphan',version=1,parent='missing',generation=1,checksum='x',captured_at=12))
        self.assertEqual(bad['reason'],'missing_parent')
        result=run(self.path,'promise',dict(event_id='pbad',id='pbad',version=1,snapshot_id='orphan',issued_at=20,expires_at=100))
        self.assertEqual(result['reason'],'missing_parent')
    def test_duplicate_event_does_not_double_count_debt(self):
        p=dict(event_id='p',id='p1',version=1,snapshot_id='a',issued_at=20,expires_at=100)
        self.assertEqual(run(self.path,'promise',p),run(self.path,'promise',p))
        with database(self.path) as con:self.assertEqual(len(rows(con,'SELECT * FROM promise_debts WHERE promise_id="p1"')),2)
    def test_report_requires_current_version_exercise(self):
        self.promise()
        with database(self.path) as con:self.assertIn('no_exercise_proof',report(con,'p1',25)['reasons'])
        run(self.path,'exercise',dict(event_id='proof',id='e1',version=1,promise_id='p1',at_time=25,expected_checksum='a-hash'))
        with database(self.path) as con:self.assertEqual(report(con,'p1',26)['status'],'valid')
        renewed=run(self.path,'promise',dict(event_id='renew',id='p1',version=2,snapshot_id='a',issued_at=27,expires_at=120))
        self.assertEqual(renewed['status'],'active')
        with database(self.path) as con:self.assertIn('proof_for_old_promise_version',report(con,'p1',28)['reasons'])
    def test_promise_extension_blocks_prepared_deletion(self):
        self.promise(expires=30)
        prepared=run(self.path,'delete',dict(event_id='prep',id='intent',version=1,snapshot_id='a',at=31,prepare_only=True))
        self.assertEqual(prepared['status'],'prepared')
        run(self.path,'promise',dict(event_id='extend',id='p1',version=2,snapshot_id='a',issued_at=29,expires_at=100))
        resumed=run(self.path,'delete',dict(event_id='resume',id='intent',version=1,snapshot_id='a',at=31))
        self.assertEqual(resumed['reason'],'active_promise_debt')
    def test_capture_time_regression_rejects_new_recovery_point(self):
        result=run(self.path,'snapshot',dict(event_id='late',id='late',version=1,parent='root',generation=1,
                                             checksum='new',captured_at=9))
        self.assertEqual(result['reason'],'time_regression')
    def test_exercise_cannot_predate_promise_issuance(self):
        self.promise()
        result=run(self.path,'exercise',dict(event_id='retro',id='retro',version=1,promise_id='p1',
                                             at_time=19,expected_checksum='a-hash'))
        self.assertEqual(result['reason'],'exercise_before_promise')
    def test_promise_identity_cannot_switch_snapshot_branch(self):
        self.promise()
        changed=run(self.path,'promise',dict(event_id='switch',id='p1',version=2,
                                             snapshot_id='b',issued_at=21,expires_at=110))
        self.assertEqual(changed['reason'],'promise_snapshot_changed')
    def test_suspended_promise_keeps_ancestor_debt_until_release(self):
        self.promise()
        run(self.path,'exercise',dict(event_id='failed',id='failed',version=1,promise_id='p1',
                                      at_time=25,expected_checksum='wrong'))
        result=run(self.path,'delete',dict(event_id='delete',id='d',version=1,snapshot_id='a',at=26))
        self.assertEqual(result['reason'],'active_promise_debt')

if __name__=='__main__':unittest.main()
