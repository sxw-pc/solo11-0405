"""End-to-end cold rehydration: real fragments, real queue, real verdicts.

Scenarios required by the cold-archive story:
  * two branches share one cold ancestor and reuse verified content,
  * cancelling one caller never deletes the other caller's data nor
    refunds its hot space twice,
  * a damaged root tail cannot be hidden by a ready leaf,
  * hot capacity exhaustion fails the recovery mid-chain,
  * completion after the promise deadline is not a success,
  * an interrupted fetch resumes the same task after an engine restart,
  * after release a renewed promise with higher cold latency is
    re-adjudicated against its own new deadline; the old proof keeps its
    historical ownership and an old cache hit is not new content.

Completion is always produced by pumping the simulated clock through the
cold/hot libraries — no fixture is allowed to declare rehydration done.
"""
import pathlib
import sqlite3
import tempfile
import unittest

from restore_promise.__main__ import run
from restore_promise.rehydration import RehydrationEngine

CONTENT = {
    'root': b'root-block-' * 8,   # two 64-byte cold fragments
    'a': b'leaf-alpha-' * 4,      # 44 bytes -> one fragment
    'b': b'leaf-bravo-' * 4,      # 44 bytes -> one fragment
}
START_TICK = 20  # simulated clock baseline aligned with promise issued_at


class ColdRehydrationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        base = pathlib.Path(self.temp.name)
        self.ledger = str(base / 'ledger.sqlite')
        self.cold_db = str(base / 'cold.sqlite')
        self.hot_db = str(base / 'hot.sqlite')
        self._snapshot('root', None, 0, 'root-hash', 10)
        self._snapshot('a', 'root', 1, 'a-hash', 11)
        self._snapshot('b', 'root', 1, 'b-hash', 11)
        self.engine = self._engine(capacity=10_000, bandwidth=32)
        for node_id, blob in CONTENT.items():
            self.engine.cold.seed(node_id, blob, fragment_size=64)
        self.pump_counter = 0

    def tearDown(self):
        self.engine.close()

    # -- helpers -------------------------------------------------------------

    def _engine(self, capacity, bandwidth=32, latency=2, start_tick=START_TICK):
        return RehydrationEngine.open(self.cold_db, self.hot_db,
                                      capacity=capacity, bandwidth=bandwidth,
                                      start_tick=start_tick, latency=latency)

    def _snapshot(self, node_id, parent, generation, checksum, captured_at):
        return run(self.ledger, 'snapshot', dict(
            event_id='snap-' + node_id, id=node_id, version=1, parent=parent,
            generation=generation, checksum=checksum, captured_at=captured_at))

    def _promise(self, event, pid, snapshot, expires, issued=20, version=1):
        return run(self.ledger, 'promise', dict(
            event_id=event, id=pid, version=version, snapshot_id=snapshot,
            issued_at=issued, expires_at=expires), engine=self.engine)

    def _release(self, event, pid, version):
        return run(self.ledger, 'release', dict(
            event_id=event, id=pid, version=version), engine=self.engine)

    def _exercise(self, event, eid, pid, at_time, checksum):
        return run(self.ledger, 'exercise', dict(
            event_id=event, id=eid, version=1, promise_id=pid,
            at_time=at_time, expected_checksum=checksum), engine=self.engine)

    def _pump(self, promise_id=None, max_ticks=None):
        payload = {'event_id': 'pump-%d' % self._pump_seq(), 'id': 'pump',
                   'version': 1, 'max_ticks': max_ticks}
        if promise_id:
            payload['promise_id'] = promise_id
        return run(self.ledger, 'pump', payload, engine=self.engine)

    def _pump_seq(self):
        self.pump_counter += 1
        return self.pump_counter

    def _task(self, pid, version=1):
        return self.engine.task_for(pid, version)

    def _cold_query(self, sql, args=()):
        con = sqlite3.connect(self.cold_db)
        try:
            return con.execute(sql, args).fetchall()
        finally:
            con.close()

    def _hot_query(self, sql, args=()):
        con = sqlite3.connect(self.hot_db)
        try:
            return con.execute(sql, args).fetchall()
        finally:
            con.close()

    # -- scenarios -----------------------------------------------------------

    def test_shared_root_is_reused_and_transient_failure_retries(self):
        first = self._promise('promise-a', 'pa', 'a', expires=200)
        second = self._promise('promise-b', 'pb', 'b', expires=200)
        self.assertEqual(first['chain'], ['a', 'root'])
        self.assertEqual(second['chain'], ['b', 'root'])

        # One cold read of the first root fragment fails transiently, then
        # succeeds on retry: real queue + real retry, not a fixture claim.
        self.engine.cold.fail_next('root', 0, times=1)

        state = self._pump()
        self.assertFalse(state['queued'])
        task_a, task_b = self._task('pa'), self._task('pb')
        self.assertEqual(task_a['state'], 'completed')
        self.assertEqual(task_b['state'], 'completed')

        # Fragments and task references are readable from both libraries.
        fragments = self._cold_query(
            'SELECT node_id,COUNT(*) FROM manifest GROUP BY node_id ORDER BY node_id')
        self.assertEqual(dict(fragments), {'a': 1, 'b': 1, 'root': 2})
        residents = self._hot_query(
            'SELECT node_id,COUNT(*),MIN(refs) FROM residents GROUP BY node_id ORDER BY node_id')
        counts = {row[0]: (row[1], row[2]) for row in residents}
        # Root is shared by two rehydration tasks, so each root fragment
        # holds exactly one blob with two references.
        self.assertEqual(counts['root'], (2, 2))
        self.assertEqual(counts['a'], (1, 1))
        self.assertEqual(counts['b'], (1, 1))
        refs = self._hot_query(
            'SELECT task_id,COUNT(*) FROM task_refs GROUP BY task_id ORDER BY task_id')
        self.assertEqual(dict(refs), {task_a['task_id']: 3, task_b['task_id']: 3})

        # The transient failure left a durable attempt trail and retried
        # inside the same fetch task instead of starting a new side effect.
        outcomes = dict(self._cold_query(
            'SELECT outcome,COUNT(*) FROM fetch_attempts WHERE node_id="root" '
            'AND frag_index=0 GROUP BY outcome'))
        self.assertEqual(outcomes['transient_failure'], 1)
        self.assertGreaterEqual(outcomes['started'], 1)
        # The retry transfer carries the attempt number forward on the
        # shared hot queue.
        retries = self._hot_query(
            'SELECT COUNT(*) FROM transfers WHERE node_id="root" AND frag_index=0 '
            'AND attempts>0')
        self.assertGreaterEqual(retries[0][0], 1)
        jobs = self._cold_query(
            'SELECT DISTINCT task_id FROM fetch_jobs WHERE node_id="root" AND frag_index=0')
        self.assertEqual(len(jobs), 2)

        exercise = self._exercise('ex-a', 'ea', 'pa', at_time=100, checksum='a-hash')
        self.assertEqual(exercise['status'], 'passed')
        self.assertEqual(exercise['rehydration']['state'], 'completed')

    def test_cancel_keeps_shared_data_and_refunds_once(self):
        self._promise('promise-a', 'pa', 'a', expires=200)
        self._promise('promise-b', 'pb', 'b', expires=200)
        self._pump()
        used_when_shared = self.engine.hot.used()

        # Interrupt branch A after only one pump tick: its task stays open.
        self.engine2 = self._engine(capacity=10_000)
        run(self.ledger, 'cancel', dict(event_id='cancel-a', id='cancel-a', version=1,
                                        promise_id='pa'), engine=self.engine2)
        self.engine2.close()

        # Cancelling twice is idempotent: no second space refund.
        again = run(self.ledger, 'cancel', dict(event_id='cancel-a-2', id='cancel-a-2',
                                                version=1, promise_id='pa'),
                    engine=self.engine)
        self.assertEqual(again['refunded_bytes'], 0)

        # Branch B still needs the root, so every root fragment survives.
        root_rows = self._hot_query(
            'SELECT COUNT(*),MIN(refs) FROM residents WHERE node_id="root"')
        self.assertEqual(root_rows, [(2, 1)])
        self.assertFalse(self._hot_query(
            'SELECT 1 FROM residents WHERE node_id="a"'))
        self.assertEqual(self.engine.hot.used(), used_when_shared - len(CONTENT['a']))

        task_b = self._task('pb')
        self.assertEqual(task_b['state'], 'completed')
        exercise = self._exercise('ex-b', 'eb', 'pb', at_time=100, checksum='b-hash')
        self.assertEqual(exercise['status'], 'passed')

    def test_damaged_root_tail_fails_despite_ready_leaf(self):
        self._promise('promise-a', 'pa', 'a', expires=200)
        # Damage the last root fragment: leaf "a" can still arrive first.
        tail = self.engine.cold.corrupt_tail('root')
        self.assertEqual(tail, 1)

        state = self._pump()
        self.assertFalse(state['queued'])
        task = self._task('pa')
        self.assertEqual(task['state'], 'failed')
        self.assertEqual(task['failure'], 'digest_mismatch')

        # The verified leaf and good root fragment remain as partial,
        # proven progress; the damaged tail never enters the hot tier.
        self.assertTrue(self.engine.hot.has('a', 0))
        self.assertTrue(self.engine.hot.has('root', 0))
        self.assertFalse(self.engine.hot.has('root', 1))
        attempts = self._cold_query(
            'SELECT COUNT(*) FROM fetch_attempts WHERE node_id="root" AND frag_index=1')
        self.assertEqual(attempts[0][0], 3)  # retried the configured maximum

        exercise = self._exercise('ex-bad', 'ebad', 'pa', at_time=100, checksum='a-hash')
        self.assertEqual(exercise['status'], 'failed')
        self.assertIn('rehydration_failed', exercise['reasons'])
        self.assertIn('cold_fragments_missing', exercise['reasons'])
        self.assertEqual(exercise['rehydration']['missing'],
                         [{'frag_index': 1, 'node_id': 'root'}])

    def test_one_branch_failure_does_not_halt_the_shared_branch(self):
        # Two branches on the shared root, ample shared hot space.  Branch A's
        # root tail is corrupt, so A fails after retries; branch B needs the
        # same root and must keep its own queue rather than be collateral.
        self._promise('promise-a', 'pa', 'a', expires=200)
        self._promise('promise-b', 'pb', 'b', expires=200)
        self.engine.cold.corrupt_tail('root')
        self._pump()
        self.assertEqual(self._task('pa')['state'], 'failed')
        self.assertEqual(self._task('pa')['failure'], 'digest_mismatch')
        # The shared root tail cannot be verified by B either, so B fails on
        # content — but on its own terms, with its own transfers consumed,
        # not because A deleted the shared queue.
        self.assertEqual(self._task('pb')['state'], 'failed')
        self.assertEqual(
            self._hot_query('SELECT COUNT(*) FROM transfers WHERE state="queued"')[0][0], 0)
        # Now repair the cold tail and open a fresh promise: the good leaf
        # and first root fragment remain reusable, and a clean branch passes.
        self.engine.cold.seed('root', CONTENT['root'], fragment_size=64)
        self.engine.cold.con.execute('DELETE FROM corruption')
        self._promise('promise-c', 'pc', 'b', expires=400)
        self._pump()
        self.assertEqual(self._task('pc')['state'], 'completed')
        exercise = self._exercise('ex-c', 'ec', 'pc', at_time=300, checksum='b-hash')
        self.assertEqual(exercise['status'], 'passed')

    def test_hot_capacity_exhaustion_fails_the_chain(self):
        # Budget only enough for the leaf plus one root fragment.
        self.engine.close()
        self.engine = self._engine(capacity=len(CONTENT['a']) + 64)
        self._promise('promise-a', 'pa', 'a', expires=200)

        state = self._pump()
        task = self._task('pa')
        self.assertEqual(task['state'], 'failed')
        self.assertEqual(task['failure'], 'hot_space_exhausted')
        self.assertLessEqual(self.engine.hot.used(), state['capacity'])
        # Nothing was evicted to force success; the queue was halted.
        self.assertFalse(self.engine.hot.any_queued())
        exercise = self._exercise('ex-full', 'efull', 'pa', at_time=100, checksum='a-hash')
        self.assertEqual(exercise['status'], 'failed')
        self.assertIn('rehydration_failed', exercise['reasons'])

    def test_completion_after_deadline_cannot_pass(self):
        # Cold latency alone (12 ticks/fragment) makes the three-fragment
        # chain finish well after a 10-tick promise window.
        self.engine.close()
        self.engine = self._engine(capacity=10_000, bandwidth=32, latency=12)
        self._promise('promise-late', 'pl', 'a', issued=START_TICK, expires=START_TICK + 10)
        self._pump()
        task = self._task('pl')
        self.assertEqual(task['state'], 'completed')
        self.assertGreater(task['finished_tick'], START_TICK + 10)

        # Before expiry but after completion: measured finish is too late.
        exercise = self._exercise('ex-late', 'elate', 'pl',
                                  at_time=START_TICK + 9, checksum='a-hash')
        self.assertEqual(exercise['status'], 'failed')
        self.assertIn('rehydration_deadline_exceeded', exercise['reasons'])

        # After expiry the ledger rejects the exercise outright.
        rejected = self._exercise('ex-expired', 'eexp', 'pl',
                                  at_time=START_TICK + 11, checksum='a-hash')
        self.assertEqual(rejected['status'], 'rejected')
        self.assertEqual(rejected['reason'], 'promise_expired')

    def test_interrupted_restart_resumes_same_task_without_double_side_effect(self):
        self._promise('promise-a', 'pa', 'a', expires=200)
        # Pump far enough that at least one transfer has actually started and
        # recorded cold-side side effects, while the task is still open.
        self._pump(max_ticks=4)
        task_id = self._task('pa')['task_id']
        jobs_before = self._cold_query('SELECT COUNT(*) FROM fetch_jobs')[0][0]
        self.assertGreaterEqual(jobs_before, 1)
        queued_before = self._hot_query(
            'SELECT COUNT(*) FROM transfers WHERE state="queued"')[0][0]
        self.assertGreater(queued_before, 0)

        # Simulate process restart: brand new engine objects over the same
        # durable cold/hot libraries.
        self.engine.close()
        restarted = self._engine(capacity=10_000)
        self.assertEqual(restarted.task_for('pa', 1)['task_id'], task_id)
        run(self.ledger, 'pump', {'event_id': 'pump-after-restart', 'id': 'pump-r',
                                  'version': 1, 'max_ticks': 100}, engine=restarted)
        self.assertEqual(restarted.task_for('pa', 1)['state'], 'completed')
        # No second task and no duplicate fetch-job side effects: the same
        # cold fragment jobs are simply continued after restart.
        self.assertEqual(
            self._hot_query('SELECT COUNT(*) FROM tasks')[0][0], 1)
        self.assertEqual(
            self._cold_query('SELECT COUNT(DISTINCT task_id) FROM fetch_jobs')[0][0], 1)
        self.assertEqual(
            self._hot_query('SELECT COUNT(*) FROM transfers WHERE state="queued"')[0][0], 0)
        restarted.close()
        self.engine = self._engine(capacity=10_000)

    def test_release_then_renewal_judged_against_new_latency_and_deadline(self):
        # First contract: comfortable deadline, full success on record.
        self._promise('promise-a-v1', 'pa', 'a', issued=START_TICK,
                      expires=START_TICK + 200, version=1)
        self._pump()
        first = self._exercise('ex-v1', 'ev1', 'pa',
                               at_time=START_TICK + 30, checksum='a-hash')
        self.assertEqual(first['status'], 'passed')
        old_task = self._task('pa', 1)
        self.assertEqual(old_task['state'], 'completed')

        # Release this branch: hot claims are refunded once and the
        # verified residents are evicted, while the historical proof stays.
        release = self._release('release-pa', 'pa', version=2)
        self.assertEqual(release['status'], 'released')
        self.assertEqual(
            self._hot_query('SELECT COUNT(*) FROM residents')[0][0], 0)
        self.assertEqual(
            self._hot_query('SELECT COUNT(*) FROM task_refs WHERE released=0')[0][0], 0)

        # The cold tier then gets slower and the same caller submits a new
        # promise under a tight window.  Advance the simulated clock to the
        # new issuance time; nothing is resident anymore, so the new
        # versioned task must fetch every fragment again at the new latency
        # instead of treating an old cache hit as current content.
        self.engine.cold.latency = 20
        issued_v2 = START_TICK + 60
        self.engine.advance_idle(issued_v2 - self.engine.hot.now)
        renewed = self._promise('promise-a-v2', 'pa', 'a',
                                issued=issued_v2, expires=START_TICK + 75,
                                version=3)
        self.assertEqual(renewed['status'], 'active')
        new_task = self._task('pa', 3)
        self.assertNotEqual(new_task['task_id'], old_task['task_id'])
        self.assertEqual(new_task['state'], 'running')
        self.assertEqual(
            self._hot_query('SELECT COUNT(*) FROM transfers WHERE state="queued"')[0][0], 3)

        self._pump()
        finished = self._task('pa', 3)
        self.assertEqual(finished['state'], 'completed')
        self.assertGreater(finished['finished_tick'], START_TICK + 75)

        # The old success proof keeps its historical ownership: the ledger
        # still shows ev1 passed at promise version 1.
        import json
        import sqlite3 as _sql
        ledger_con = _sql.connect(self.ledger)
        rows = ledger_con.execute('SELECT id,status,evidence FROM exercises ORDER BY id').fetchall()
        ledger_con.close()
        proven = [(rid, status, json.loads(evidence)['promise_version'])
                  for rid, status, evidence in rows]
        self.assertIn(('ev1', 'passed', 1), proven)

        # The new promise is adjudicated against its own new deadline even
        # though every fragment was genuinely re-fetched and verified.
        second = self._exercise('ex-v2-fail', 'ev2f', 'pa',
                                at_time=START_TICK + 70, checksum='a-hash')
        self.assertEqual(second['status'], 'failed')
        self.assertIn('rehydration_deadline_exceeded', second['reasons'])

        # A later contract with a deadline that fits the new latency passes.
        issued_v3 = START_TICK + 200
        self.engine.advance_idle(issued_v3 - self.engine.hot.now)
        self._promise('promise-a-v3', 'pa3', 'a', issued=issued_v3,
                      expires=issued_v3 + 300, version=1)
        self._pump()
        third = self._exercise('ex-v3', 'ev3', 'pa3',
                               at_time=issued_v3 + 150, checksum='a-hash')
        self.assertEqual(third['status'], 'passed')


if __name__ == '__main__':
    unittest.main()
