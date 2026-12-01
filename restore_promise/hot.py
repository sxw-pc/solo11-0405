"""Independent local hot-tier content source with bounded hot space.

The hot tier keeps only *verified* fragment blobs.  Residents are shared by
reference count, so two branches restoring the same cold ancestor reuse one
verified copy, and one caller's cancellation can never delete data another
caller still needs.  Reclaimed space is refunded exactly once per task
release because every task fragment ref is a durable row.

The hot store also owns the deterministic simulated clock, the rehydration
task table, task-to-fragment references and the transfer queue; all are
durable so an interrupted engine restart resumes the same task rather than
re-collecting side effects.
"""
import sqlite3

HOT_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS residents(node_id TEXT NOT NULL, frag_index INTEGER NOT NULL,
 data BLOB NOT NULL, digest TEXT NOT NULL, size INTEGER NOT NULL,
 refs INTEGER NOT NULL, PRIMARY KEY(node_id, frag_index));
CREATE TABLE IF NOT EXISTS tasks(task_id TEXT PRIMARY KEY, snapshot_id TEXT NOT NULL,
 promise_id TEXT NOT NULL, promise_version INTEGER NOT NULL, state TEXT NOT NULL,
 failure TEXT, created_tick INTEGER NOT NULL, finished_tick INTEGER);
CREATE TABLE IF NOT EXISTS task_refs(task_id TEXT NOT NULL, node_id TEXT NOT NULL,
 frag_index INTEGER NOT NULL, released INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(task_id, node_id, frag_index));
CREATE TABLE IF NOT EXISTS transfers(id INTEGER PRIMARY KEY AUTOINCREMENT,
 task_id TEXT NOT NULL, node_id TEXT NOT NULL, frag_index INTEGER NOT NULL,
 attempts INTEGER NOT NULL, ready_tick INTEGER NOT NULL, state TEXT NOT NULL);
"""


class HotSpaceExhausted(Exception):
    """Raised when a verified fragment cannot fit into the hot tier."""

    def __init__(self, node_id, frag_index, need, used, capacity):
        super().__init__(f'hot space exhausted: need {need}, used {used}/{capacity}')
        self.node_id = node_id
        self.frag_index = frag_index
        self.need = need
        self.used = used
        self.capacity = capacity


class HotStore:
    """Bounded hot cache and durable rehydration task ledger."""

    def __init__(self, path, capacity, bandwidth, start_tick=0):
        self.path = path
        self.capacity = capacity
        self.bandwidth = bandwidth
        # isolation_level=None -> autocommit: task and transfer state must
        # survive an engine restart and stay visible to other connections.
        self.con = sqlite3.connect(path, isolation_level=None)
        self.con.row_factory = sqlite3.Row
        self.con.executescript(HOT_SCHEMA)
        self.con.execute('INSERT OR IGNORE INTO meta VALUES("now",?)', (start_tick,))

    def close(self):
        if getattr(self, '_closed', False):
            return
        self.con.commit()
        self.con.close()
        self._closed = True

    @property
    def now(self):
        return self.con.execute('SELECT value FROM meta WHERE key="now"').fetchone()[0]

    def advance(self, ticks):
        if ticks < 0:
            raise ValueError('clock cannot move backwards')
        self.con.execute('UPDATE meta SET value=value+? WHERE key="now"', (ticks,))
        self.con.commit()

    def used(self):
        row = self.con.execute('SELECT COALESCE(SUM(size),0) AS total FROM residents').fetchone()
        return row['total']

    def has(self, node_id, frag_index):
        return self.con.execute(
            'SELECT 1 FROM residents WHERE node_id=? AND frag_index=?',
            (node_id, frag_index)).fetchone() is not None

    def digest_of(self, node_id, frag_index):
        row = self.con.execute(
            'SELECT digest FROM residents WHERE node_id=? AND frag_index=?',
            (node_id, frag_index)).fetchone()
        return row['digest'] if row else None

    def blob_of(self, node_id, frag_index):
        row = self.con.execute(
            'SELECT data,digest FROM residents WHERE node_id=? AND frag_index=?',
            (node_id, frag_index)).fetchone()
        return (bytes(row['data']), row['digest']) if row else (None, None)

    def task(self, task_id):
        row = self.con.execute('SELECT * FROM tasks WHERE task_id=?', (task_id,)).fetchone()
        return dict(row) if row else None

    def tasks_for_promise(self, promise_id):
        return [dict(r) for r in self.con.execute(
            'SELECT * FROM tasks WHERE promise_id=? ORDER BY promise_version', (promise_id,))]

    def create_task(self, task_id, snapshot_id, promise_id, promise_version, chain):
        if self.task(task_id):
            return
        self.con.execute('INSERT INTO tasks VALUES(?,?,?,?,?,?,?,?)',
                         (task_id, snapshot_id, promise_id, promise_version,
                          'running', None, self.now, None))
        for node_id, count in chain:
            for frag_index in range(count):
                self.con.execute('INSERT OR IGNORE INTO task_refs(task_id,node_id,frag_index,released) '
                                 'VALUES(?,?,?,0)', (task_id, node_id, frag_index))
        self.con.commit()

    def refs(self, task_id):
        return [dict(r) for r in self.con.execute(
            'SELECT * FROM task_refs WHERE task_id=? ORDER BY node_id,frag_index', (task_id,))]

    def enqueue(self, task_id, node_id, frag_index, attempts, ready_tick):
        self.con.execute(
            'INSERT INTO transfers(task_id,node_id,frag_index,attempts,ready_tick,state) '
            'VALUES(?,?,?,?,?,"queued")',
            (task_id, node_id, frag_index, attempts, ready_tick))
        self.con.commit()

    def due_transfer(self):
        return self.con.execute(
            'SELECT * FROM transfers WHERE state="queued" AND ready_tick<=(SELECT value FROM meta '
            'WHERE key="now") ORDER BY ready_tick,id LIMIT 1').fetchone()

    def any_queued(self):
        return self.con.execute(
            'SELECT 1 FROM transfers WHERE state="queued" LIMIT 1').fetchone() is not None

    def mark_transfer(self, transfer_id, state):
        self.con.execute('UPDATE transfers SET state=? WHERE id=?', (state, transfer_id))
        self.con.commit()

    def active_transfers(self, task_id):
        return self.con.execute(
            'SELECT COUNT(*) AS n FROM transfers WHERE task_id=? AND state="queued"',
            (task_id,)).fetchone()['n']

    def adopt_verified(self, task_id, node_id, frag_index, blob, digest):
        """Place a verified fragment in the hot tier, honoring the space cap.

        An existing resident is shared via reference count at zero extra
        bytes.  A new resident raises HotSpaceExhausted instead of silently
        evicting another caller's data.
        """
        resident = self.con.execute(
            'SELECT * FROM residents WHERE node_id=? AND frag_index=?',
            (node_id, frag_index)).fetchone()
        if resident:
            self.con.execute('UPDATE residents SET refs=refs+1 WHERE node_id=? AND frag_index=?',
                             (node_id, frag_index))
            self.con.execute(
                'UPDATE task_refs SET released=0 WHERE task_id=? AND node_id=? AND frag_index=?',
                (task_id, node_id, frag_index))
            self.con.commit()
            return {'resident': False, 'added_bytes': 0}
        size = len(blob)
        if self.used() + size > self.capacity:
            raise HotSpaceExhausted(node_id, frag_index, size, self.used(), self.capacity)
        self.con.execute('INSERT INTO residents VALUES(?,?,?,?,?,1)',
                         (node_id, frag_index, blob, digest, size))
        self.con.commit()
        return {'resident': False, 'added_bytes': size}

    def fail_task(self, task_id, failure, now):
        self.con.execute('UPDATE tasks SET state="failed",failure=?,finished_tick=? WHERE task_id=?',
                         (failure, now, task_id))
        self.con.commit()

    def complete_task(self, task_id, now):
        self.con.execute('UPDATE tasks SET state="completed",finished_tick=? WHERE task_id=?',
                         (now, task_id))
        self.con.commit()

    def cancel_task(self, task_id, reason='cancelled'):
        """Release a caller's claims; shared residents survive via refcount.

        Completed tasks are releasable too: a successful rehydration still
        holds hot space until the caller cancels or the promise is released.
        Idempotent — a second release finds no live refs and refunds zero.
        """
        task = self.task(task_id)
        if not task:
            return {'status': 'rejected', 'reason': 'unknown_rehydration_task'}
        if task['state'] in ('cancelled', 'released'):
            return {'status': task['state'], 'refunded_bytes': 0}
        self.con.execute('DELETE FROM transfers WHERE task_id=? AND state="queued"', (task_id,))
        refunded = 0
        for ref in self.con.execute(
                'SELECT * FROM task_refs WHERE task_id=? AND released=0', (task_id,)):
            resident = self.con.execute(
                'SELECT size,refs FROM residents WHERE node_id=? AND frag_index=?',
                (ref['node_id'], ref['frag_index'])).fetchone()
            if resident:
                if resident['refs'] > 1:
                    self.con.execute('UPDATE residents SET refs=refs-1 WHERE node_id=? AND frag_index=?',
                                     (ref['node_id'], ref['frag_index']))
                else:
                    self.con.execute('DELETE FROM residents WHERE node_id=? AND frag_index=?',
                                     (ref['node_id'], ref['frag_index']))
                    refunded += resident['size']
            self.con.execute('UPDATE task_refs SET released=1 WHERE task_id=? AND node_id=? AND frag_index=?',
                             (task_id, ref['node_id'], ref['frag_index']))
        self.con.execute('UPDATE tasks SET state=?,failure=?,finished_tick=? WHERE task_id=?',
                         (reason, reason, self.now, task_id))
        self.con.commit()
        return {'status': reason, 'refunded_bytes': refunded}
