import tempfile,unittest
from pathlib import Path
from restore_promise.__main__ import run
from restore_promise.store import database,row,rows

class WorkflowTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.db=str(Path(self.tmp.name)/'test.sqlite')
        self.root={'event_id':'root','id':'s0','version':1,'parent':None,'generation':0,'checksum':'h0','captured_at':10}

    def root_event(self): return run(self.db,'snapshot',self.root)

    def test_parent_generation_and_orphan(self):
        self.assertEqual(self.root_event()['status'],'accepted')
        bad={'event_id':'bad','id':'s1','version':1,'parent':'s0','generation':3,'checksum':'h1','captured_at':11}
        self.assertEqual(run(self.db,'snapshot',bad)['reason'],'generation_gap')
        bad['event_id']='orphan';bad['parent']='missing';bad['generation']=1
        self.assertEqual(run(self.db,'snapshot',bad)['reason'],'missing_parent')
        with database(self.db) as con:self.assertEqual(len(rows(con,'SELECT * FROM snapshots')),1)

    def test_hold_blocks_delete_and_release(self):
        self.root_event()
        hold={'event_id':'hold','id':'h','version':1,'snapshot_id':'s0','active':True}
        self.assertEqual(run(self.db,'hold',hold)['status'],'accepted')
        delete={'event_id':'del1','id':'d1','version':1,'snapshot_id':'s0','at':100}
        self.assertEqual(run(self.db,'delete',delete)['status'],'blocked')
        hold.update(event_id='release',version=2,active=False)
        run(self.db,'hold',hold)
        delete.update(event_id='del2')
        self.assertEqual(run(self.db,'delete',delete)['status'],'deleted')

    def test_clone_ancestor_and_restore(self):
        self.root_event()
        child={'event_id':'child','id':'s1','version':1,'parent':'s0','generation':1,'checksum':'h1','captured_at':11}
        run(self.db,'snapshot',child)
        self.assertEqual(run(self.db,'clone',{'event_id':'cl','id':'c1','version':1,'snapshot_id':'s1'})['status'],'accepted')
        deletion={'event_id':'del','id':'d1','version':1,'snapshot_id':'s1','at':100}
        self.assertIn('clone:c1',run(self.db,'delete',deletion)['reasons'])
        good={'event_id':'r1','id':'r1','version':1,'snapshot_id':'s1','at':11,'expected_checksum':'h1'}
        self.assertEqual(run(self.db,'restore',good)['status'],'ready')
        bad={**good,'event_id':'r2','id':'r2','expected_checksum':'wrong'}
        self.assertEqual(run(self.db,'restore',bad)['reasons'],['checksum_mismatch'])

    def test_idempotency_and_conflicting_replay(self):
        first=self.root_event();self.assertEqual(run(self.db,'snapshot',self.root),first)
        with self.assertRaises(ValueError):run(self.db,'snapshot',{**self.root,'checksum':'other'})
        with database(self.db) as con:self.assertEqual(len(rows(con,'SELECT * FROM events')),1)

    def test_forked_lineage_and_descendant_hold(self):
        self.root_event()
        for name in ('a','b'):
            run(self.db,'snapshot',dict(event_id=name,id=name,version=1,parent='s0',generation=1,checksum=name,captured_at=11))
        hold=dict(event_id='hold',id='h',version=1,snapshot_id='s0',active=True)
        self.assertEqual(set(run(self.db,'hold',hold)['affected']),{'s0','a','b'})
        restore=dict(event_id='restore',id='r',version=1,snapshot_id='b',at=11)
        self.assertEqual(run(self.db,'restore',restore)['chain'],['b','s0'])

    def test_retention_and_clone_ancestor_reference(self):
        self.root_event()
        run(self.db,'snapshot',dict(event_id='child',id='child',version=1,parent='s0',generation=1,checksum='h1',captured_at=11))
        run(self.db,'policy',dict(event_id='policy',id='p',version=1,snapshot_id='child',retain_until=50))
        before=run(self.db,'delete',dict(event_id='d1',id='d1',version=1,snapshot_id='child',at=49))
        self.assertIn('retention:p',before['reasons'])
        run(self.db,'clone',dict(event_id='clone',id='c',version=1,snapshot_id='child'))
        after=run(self.db,'delete',dict(event_id='d2',id='d2',version=1,snapshot_id='s0',at=60))
        self.assertIn('clone:c',after['reasons'])

    def test_hold_delete_order_and_capture_time(self):
        self.root_event()
        run(self.db,'hold',dict(event_id='h',id='h',version=1,snapshot_id='s0',active=True))
        run(self.db,'hold',dict(event_id='h2',id='h',version=2,snapshot_id='s0',active=False))
        result=run(self.db,'delete',dict(event_id='d',id='d',version=1,snapshot_id='s0',at=20,expected_hold_version=1))
        self.assertIn('hold_version_changed',result['reasons'])
        restore=run(self.db,'restore',dict(event_id='r',id='r',version=1,snapshot_id='s0',at=20,expected_capture_at=9))
        self.assertIn('capture_time_mismatch',restore['reasons'])
    def test_interrupted_delete_recounts_clone_references(self):
        self.root_event()
        prepared=run(self.db,'delete',dict(event_id='prepare',id='intent',version=1,snapshot_id='s0',at=20,prepare_only=True))
        self.assertEqual(prepared['observed_refs'],0)
        run(self.db,'clone',dict(event_id='clone',id='c',version=1,snapshot_id='s0'))
        resumed=run(self.db,'delete',dict(event_id='resume',id='intent',version=1,snapshot_id='s0',at=20))
        self.assertIn('references_changed_on_resume',resumed['reasons'])
        with database(self.db) as con:self.assertEqual(row(con,'SELECT state FROM snapshots WHERE id="s0"')['state'],'active')
    def test_restore_readiness_changes_new_snapshot_admission(self):
        self.root_event()
        candidate=dict(event_id='before',id='child',version=1,parent='s0',generation=1,
                       checksum='h1',captured_at=11,requires_restore_ready='restore-job')
        self.assertEqual(run(self.db,'snapshot',candidate)['reason'],'restore_not_ready')
        run(self.db,'restore',dict(event_id='restore-event',id='restore-job',version=1,snapshot_id='s0',at=11))
        candidate['event_id']='after'
        self.assertEqual(run(self.db,'snapshot',candidate)['status'],'accepted')
    def test_deleted_parent_cannot_accept_new_incremental(self):
        self.root_event()
        self.assertEqual(run(self.db,'delete',dict(event_id='delete',id='d',version=1,snapshot_id='s0',at=20))['status'],'deleted')
        child=dict(event_id='child',id='child',version=1,parent='s0',generation=1,checksum='h1',captured_at=21)
        self.assertEqual(run(self.db,'snapshot',child)['reason'],'deleted_ancestor')

