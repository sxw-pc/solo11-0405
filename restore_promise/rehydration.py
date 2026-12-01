"""Deterministic cold-to-hot rehydration engine.

Strategy: pipelined verification at fragment boundaries.  As soon as a
fragment lands it is re-hashed against the cold manifest; only verified
bytes enter the hot tier, so proven fragments are consumed early without
needing hot space for the entire image at once.  A failing tail leaves the
task running with partial progress and can never masquerade as a completed
restore — a task completes only when every fragment of every ancestor node
is verified and resident.

Fetch queueing, segmented returns, failures and retries are real persisted
actions in the cold and hot libraries, and every transfer is scheduled on
the deterministic simulated clock, so completion time is measured, not
declared.
"""
import hashlib

from .cold import ColdStore
from .hot import HotStore, HotSpaceExhausted
from .snapshot import ancestors
from .store import engine_var, row

MAX_ATTEMPTS = 3


class RehydrationEngine:
    def __init__(self, cold, hot):
        self.cold = cold
        self.hot = hot

    @classmethod
    def open(cls, cold_path, hot_path, capacity=4096, bandwidth=32, start_tick=0, latency=2):
        cold = ColdStore(cold_path, latency=latency)
        hot = HotStore(hot_path, capacity=capacity, bandwidth=bandwidth, start_tick=start_tick)
        return cls(cold, hot)

    def close(self):
        self.cold.close()
        self.hot.close()

    # ---- task construction -------------------------------------------------

    def open_promise_task(self, snapshot_id, promise_id, promise_version, chain):
        """Open (or re-attach to) the versioned rehydration task for a promise.

        A new promise version gets a new task id, so an old cache hit can
        never be counted as a new proof.  Missing cold content rejects the
        task instead of scheduling phantom transfers.  Fragments already
        verified and resident (e.g. a shared cold ancestor restored by
        another branch) are adopted immediately by reference; if the whole
        chain is resident the task completes at the current simulated tick.
        """
        task_id = self._task_id(promise_id, promise_version)
        if self.hot.task(task_id):
            return task_id
        plan = []
        for node in chain:
            count = self.cold.fragment_count(node['id'])
            if count == 0:
                raise KeyError('no cold content for node %s' % node['id'])
            plan.append((node['id'], count))
        self.hot.create_task(task_id, snapshot_id, promise_id, promise_version, plan)
        self._adopt_residents(task_id)
        self._schedule_missing(task_id)
        self._maybe_complete(task_id)
        return task_id

    def _adopt_residents(self, task_id):
        """Reuse already-verified hot fragments, taking one reference each."""
        for ref in self.hot.refs(task_id):
            node_id, frag_index = ref['node_id'], ref['frag_index']
            if self.hot.has(node_id, frag_index):
                blob, digest = self.hot.blob_of(node_id, frag_index)
                self.hot.adopt_verified(task_id, node_id, frag_index, blob, digest)

    @staticmethod
    def _task_id(promise_id, promise_version):
        return 'rh:%s:v%d' % (promise_id, promise_version)

    def _schedule_missing(self, task_id):
        """Queue a fetch for every required fragment not already verified hot."""
        for ref in self.hot.refs(task_id):
            node_id, frag_index = ref['node_id'], ref['frag_index']
            if self.hot.has(node_id, frag_index):
                continue
            queued = self.hot.con.execute(
                'SELECT 1 FROM transfers WHERE task_id=? AND node_id=? AND frag_index=? '
                'AND state="queued"', (task_id, node_id, frag_index)).fetchone()
            if queued:
                continue
            cost = self.cold.transfer_ticks(node_id, frag_index, self.hot.bandwidth)
            self.hot.enqueue(task_id, node_id, frag_index, 0, self.hot.now + cost)

    # ---- clock-driven pump -------------------------------------------------

    def pump(self, max_ticks=None):
        """Advance the simulated clock one tick at a time, servicing the queue.

        With a tick budget the clock keeps moving even when the queue is
        momentarily empty (e.g. after an engine restart), so callers can
        wait out a deadline deterministically.  Without one the pump stops
        as soon as no transfers remain.
        """
        ticks = 0
        while max_ticks is None or ticks < max_ticks:
            if max_ticks is None and not self.hot.any_queued():
                break
            self.hot.advance(1)
            ticks += 1
            transfer = self.hot.due_transfer()
            if not transfer:
                continue
            self._process(transfer)
        return self._snapshot()

    def advance_idle(self, ticks):
        """Move the clock with no queue work (used to cross deadlines)."""
        self.hot.advance(ticks)
        return self._snapshot()

    def _process(self, transfer):
        task_id, node_id, frag_index = (
            transfer['task_id'], transfer['node_id'], transfer['frag_index'])
        # Another branch may have verified this fragment while we queued.
        if self.hot.has(node_id, frag_index):
            self.hot.mark_transfer(transfer['id'], 'shared_hit')
            self.hot.adopt_verified(task_id, node_id, frag_index, *self.hot.blob_of(node_id, frag_index))
            self._maybe_complete(task_id)
            return
        attempt = self.cold.start_attempt(task_id, node_id, frag_index, self.hot.now)
        if attempt['outcome'] == 'transient':
            self.hot.mark_transfer(transfer['id'], 'failed')
            self._retry_or_fail(task_id, node_id, frag_index, attempt['attempts'],
                                attempt['retry_tick'], 'transient_failures_exhausted')
            return
        payload = self.cold.read_payload(node_id, frag_index)
        actual = hashlib.sha256(payload).hexdigest()
        expected = self.cold.digest_of(node_id, frag_index)
        if actual != expected:
            self.hot.mark_transfer(transfer['id'], 'corrupt')
            retry_tick = self.hot.now + self.cold.latency
            self._retry_or_fail(task_id, node_id, frag_index, attempt['attempts'],
                                retry_tick, 'digest_mismatch')
            return
        self.hot.mark_transfer(transfer['id'], 'delivered')
        try:
            self.hot.adopt_verified(task_id, node_id, frag_index, payload, actual)
        except HotSpaceExhausted:
            # Halt only this task's queue; another branch sharing the cold
            # ancestor keeps its own transfers and its verified residents.
            self.hot.fail_task(task_id, 'hot_space_exhausted', self.hot.now)
            self.hot.con.execute(
                'DELETE FROM transfers WHERE task_id=? AND state="queued"', (task_id,))
            return
        self._maybe_complete(task_id)

    def _retry_or_fail(self, task_id, node_id, frag_index, attempts, retry_tick, failure):
        if attempts >= MAX_ATTEMPTS:
            self.hot.fail_task(task_id, failure, self.hot.now)
            self.hot.con.execute(
                'DELETE FROM transfers WHERE task_id=? AND state="queued"', (task_id,))
            return
        self.hot.enqueue(task_id, node_id, frag_index, attempts, retry_tick)

    def _maybe_complete(self, task_id):
        task = self.hot.task(task_id)
        if not task or task['state'] != 'running':
            return
        if self.hot.active_transfers(task_id):
            return
        for ref in self.hot.refs(task_id):
            if not self.hot.has(ref['node_id'], ref['frag_index']):
                return
        self.hot.complete_task(task_id, self.hot.now)

    # ---- release / cancellation -------------------------------------------

    def cancel(self, task_id):
        return self.hot.cancel_task(task_id)

    def release_promise(self, promise_id):
        """Release every task version of a promise once, refunding its claims."""
        results = []
        for task in self.hot.tasks_for_promise(promise_id):
            results.append(self.hot.cancel_task(task['task_id'], reason='released'))
        return results

    # ---- verification used by exercises ------------------------------------

    def verify_chain(self, chain):
        """Re-hash every hot fragment against the cold manifest right now.

        Returns (ok, missing, mismatched).  A leaf resident in the hot tier
        cannot pass while a cold ancestor fragment is missing or damaged.
        """
        missing, mismatched = [], []
        for node in chain:
            count = self.cold.fragment_count(node['id'])
            if count == 0:
                missing.append({'node_id': node['id'], 'frag_index': None})
                continue
            for frag_index in range(count):
                if not self.hot.has(node['id'], frag_index):
                    missing.append({'node_id': node['id'], 'frag_index': frag_index})
                    continue
                blob, hot_digest = self.hot.blob_of(node['id'], frag_index)
                cold_digest = self.cold.digest_of(node['id'], frag_index)
                if hot_digest != cold_digest or hashlib.sha256(blob).hexdigest() != cold_digest:
                    mismatched.append({'node_id': node['id'], 'frag_index': frag_index})
        return not missing and not mismatched, missing, mismatched

    def task_for(self, promise_id, promise_version):
        return self.hot.task(self._task_id(promise_id, promise_version))

    def _snapshot(self):
        return {'now': self.hot.now, 'queued': self.hot.any_queued(),
                'used': self.hot.used(), 'capacity': self.hot.capacity}


# --------------------------------------------------------------------------
# Command boundary handlers: they take the engine from the request context
# rather than trusting any completion flag carried in the payload.
# --------------------------------------------------------------------------

def open_task(con, p):
    engine = engine_var.get()
    if engine is None:
        return {'status': 'rejected', 'reason': 'rehydration_engine_unavailable'}
    promise = row(con, 'SELECT * FROM promises WHERE id=?', (p['promise_id'],))
    if not promise:
        return {'status': 'rejected', 'reason': 'unknown_promise'}
    chain, error = ancestors(con, promise['snapshot_id'])
    if error:
        return {'status': 'rejected', 'reason': error}
    task_id = engine.open_promise_task(promise['snapshot_id'], promise['id'],
                                       promise['version'], chain)
    return {'status': 'accepted', 'task_id': task_id,
            'state': engine.task_for(promise['id'], promise['version'])['state']}


def pump(con, p):
    engine = engine_var.get()
    if engine is None:
        return {'status': 'rejected', 'reason': 'rehydration_engine_unavailable'}
    max_ticks = p.get('max_ticks')
    result = engine.pump(max_ticks=max_ticks)
    if 'promise_id' in p:
        promise = row(con, 'SELECT * FROM promises WHERE id=?', (p['promise_id'],))
        if promise:
            task = engine.task_for(promise['id'], promise['version'])
            result['task_id'] = task['task_id']
            result['task_state'] = task['state']
            result['failure'] = task['failure']
            result['finished_tick'] = task['finished_tick']
    return result


def cancel(con, p):
    engine = engine_var.get()
    if engine is None:
        return {'status': 'rejected', 'reason': 'rehydration_engine_unavailable'}
    promise = row(con, 'SELECT * FROM promises WHERE id=?', (p['promise_id'],))
    if not promise:
        return {'status': 'rejected', 'reason': 'unknown_promise'}
    task_id = p.get('task_id') or RehydrationEngine._task_id(promise['id'], promise['version'])
    return engine.cancel(task_id)
