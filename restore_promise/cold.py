"""Independent local cold-tier fragment library.

Snapshot images are stored as *real* byte fragments, each with a sha256
digest in a durable manifest.  Fetch work is recorded as persistent job and
attempt rows, so an engine that is interrupted and restarted continues the
same fetch task instead of creating a second side effect.

The library never invents completion: callers only get bytes (which may be
damaged) and attempt bookkeeping.  All timing is expressed in the caller's
deterministic simulated clock ticks.
"""
import hashlib
import math
import sqlite3

COLD_SCHEMA = """
CREATE TABLE IF NOT EXISTS config(key TEXT PRIMARY KEY, value INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS manifest(node_id TEXT NOT NULL, frag_index INTEGER NOT NULL,
 size INTEGER NOT NULL, digest TEXT NOT NULL, PRIMARY KEY(node_id, frag_index));
CREATE TABLE IF NOT EXISTS fragments(node_id TEXT NOT NULL, frag_index INTEGER NOT NULL,
 data BLOB NOT NULL, PRIMARY KEY(node_id, frag_index));
CREATE TABLE IF NOT EXISTS corruption(node_id TEXT NOT NULL, frag_index INTEGER NOT NULL,
 mode TEXT NOT NULL, PRIMARY KEY(node_id, frag_index));
CREATE TABLE IF NOT EXISTS transient_failures(node_id TEXT NOT NULL, frag_index INTEGER NOT NULL,
 remaining INTEGER NOT NULL, PRIMARY KEY(node_id, frag_index));
CREATE TABLE IF NOT EXISTS fetch_jobs(task_id TEXT NOT NULL, node_id TEXT NOT NULL,
 frag_index INTEGER NOT NULL, attempts INTEGER NOT NULL, state TEXT NOT NULL,
 updated_tick INTEGER NOT NULL, PRIMARY KEY(task_id, node_id, frag_index));
CREATE TABLE IF NOT EXISTS fetch_attempts(id INTEGER PRIMARY KEY AUTOINCREMENT,
 task_id TEXT NOT NULL, node_id TEXT NOT NULL, frag_index INTEGER NOT NULL,
 at_tick INTEGER NOT NULL, outcome TEXT NOT NULL);
"""


class ColdStore:
    """On-disk cold archive backed by its own SQLite database."""

    def __init__(self, path, latency=None):
        self.path = path
        # isolation_level=None -> autocommit: every durable side effect is
        # visible immediately to other connections (and after a restart).
        self.con = sqlite3.connect(path, isolation_level=None)
        self.con.row_factory = sqlite3.Row
        self.con.executescript(COLD_SCHEMA)
        if latency is None:
            self.con.execute('INSERT OR IGNORE INTO config VALUES("latency",2)')
        else:
            # An explicit constructor argument always wins over a value
            # left in the library by a previous engine instance.
            self.con.execute('INSERT INTO config VALUES("latency",?) '
                             'ON CONFLICT(key) DO UPDATE SET value=excluded.value',
                             (latency,))

    def close(self):
        if getattr(self, '_closed', False):
            return
        self.con.commit()
        self.con.close()
        self._closed = True

    @property
    def latency(self):
        return self.con.execute('SELECT value FROM config WHERE key="latency"').fetchone()[0]

    @latency.setter
    def latency(self, ticks):
        self.con.execute('UPDATE config SET value=? WHERE key="latency"', (ticks,))
        self.con.commit()

    def seed(self, node_id, data, fragment_size=64):
        """Split real content into digest-addressed fragments."""
        pieces = [data[i:i + fragment_size] for i in range(0, len(data), fragment_size)]
        if not pieces:
            pieces = [b'']
        for index, blob in enumerate(pieces):
            digest = hashlib.sha256(blob).hexdigest()
            self.con.execute('INSERT OR REPLACE INTO manifest VALUES(?,?,?,?)',
                             (node_id, index, len(blob), digest))
            self.con.execute('INSERT OR REPLACE INTO fragments VALUES(?,?,?)',
                             (node_id, index, blob))
        self.con.commit()
        return len(pieces)

    def fragment_count(self, node_id):
        row = self.con.execute(
            'SELECT COALESCE(MAX(frag_index)+1,0) AS n FROM manifest WHERE node_id=?',
            (node_id,)).fetchone()
        return row['n']

    def manifest(self, node_id, frag_index):
        row = self.con.execute('SELECT * FROM manifest WHERE node_id=? AND frag_index=?',
                               (node_id, frag_index)).fetchone()
        return dict(row) if row else None

    def digest_of(self, node_id, frag_index):
        row = self.manifest(node_id, frag_index)
        return row['digest'] if row else None

    def transfer_ticks(self, node_id, frag_index, bandwidth):
        """Cold latency plus size-derived transfer time on a deterministic clock."""
        row = self.manifest(node_id, frag_index)
        if not row:
            return None
        return self.latency + math.ceil(row['size'] / bandwidth)

    def fail_next(self, node_id, frag_index, times):
        """Arm `times` transient read failures; later attempts then succeed."""
        self.con.execute(
            'INSERT INTO transient_failures VALUES(?,?,?) ON CONFLICT(node_id,frag_index) '
            'DO UPDATE SET remaining=excluded.remaining',
            (node_id, frag_index, times))
        self.con.commit()

    def corrupt(self, node_id, frag_index, mode='permanent'):
        """Mark a fragment damaged; every served payload then fails digest check."""
        self.con.execute('INSERT OR REPLACE INTO corruption VALUES(?,?,?)',
                         (node_id, frag_index, mode))
        self.con.commit()

    def corrupt_tail(self, node_id):
        count = self.fragment_count(node_id)
        if count == 0:
            raise KeyError(node_id)
        self.corrupt(node_id, count - 1)
        return count - 1

    def start_attempt(self, task_id, node_id, frag_index, now):
        """Begin one fetch attempt, durably logging the side effect.

        Returns a transient-failure verdict (retry later) or a started
        transfer carrying the cold latency charged for this attempt.
        """
        job = self.con.execute(
            'SELECT * FROM fetch_jobs WHERE task_id=? AND node_id=? AND frag_index=?',
            (task_id, node_id, frag_index)).fetchone()
        attempts = (job['attempts'] + 1) if job else 1
        armed = self.con.execute(
            'SELECT * FROM transient_failures WHERE node_id=? AND frag_index=?',
            (node_id, frag_index)).fetchone()
        if armed and armed['remaining'] > 0:
            self.con.execute('UPDATE transient_failures SET remaining=remaining-1 '
                             'WHERE node_id=? AND frag_index=?', (node_id, frag_index))
            self.con.execute(
                'INSERT INTO fetch_attempts(task_id,node_id,frag_index,at_tick,outcome) '
                'VALUES(?,?,?,?,"transient_failure")', (task_id, node_id, frag_index, now))
            self._upsert_job(task_id, node_id, frag_index, attempts, 'retry', now)
            self.con.commit()
            return {'outcome': 'transient', 'retry_tick': now + self.latency,
                    'attempts': attempts}
        self.con.execute(
            'INSERT INTO fetch_attempts(task_id,node_id,frag_index,at_tick,outcome) '
            'VALUES(?,?,?,?,"started")', (task_id, node_id, frag_index, now))
        self._upsert_job(task_id, node_id, frag_index, attempts, 'transferring', now)
        self.con.commit()
        return {'outcome': 'started', 'latency': self.latency, 'attempts': attempts}

    def _upsert_job(self, task_id, node_id, frag_index, attempts, state, now):
        self.con.execute(
            'INSERT INTO fetch_jobs VALUES(?,?,?,?,?,?) ON CONFLICT(task_id,node_id,frag_index) '
            'DO UPDATE SET attempts=excluded.attempts,state=excluded.state,'
            'updated_tick=excluded.updated_tick',
            (task_id, node_id, frag_index, attempts, state, now))

    def read_payload(self, node_id, frag_index):
        """Return the stored bytes, flipped when the fragment is corrupted."""
        row = self.con.execute('SELECT data FROM fragments WHERE node_id=? AND frag_index=?',
                               (node_id, frag_index)).fetchone()
        if not row:
            raise KeyError((node_id, frag_index))
        blob = bytes(row['data'])
        bad = self.con.execute('SELECT 1 FROM corruption WHERE node_id=? AND frag_index=?',
                               (node_id, frag_index)).fetchone()
        if bad and blob:
            blob = bytes([blob[0] ^ 0xFF]) + blob[1:]
        elif bad:
            blob = b'\x01'
        return blob
