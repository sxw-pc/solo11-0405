"""Locally synthesised, read-only content medium for recovery exercises.

Normal operation never touches a real storage backend.  Every snapshot is
materialised as deterministic local bytes.  What the exercise reasons about is
not the snapshot's top-level ``checksum`` field but this actual content:

``content_identity(node)``
    The trusted identity of a snapshot's bytes, derived from the ledger row.
    A medium whose bytes no longer hash to this identity has been replaced or
    damaged and can never support a passing exercise.

``media_generation``
    A monotonic counter.  Re-hosting *identical* bytes and replacing them with
    different bytes both bump it, so a sealed read taken at generation N is
    never silently reused for generation N+1 -- even though the snapshot id is
    unchanged.

``access_count``
    Number of real read actions served, so evidence can distinguish a genuine
    fresh read from a shared, cached read.

Replacement during an exercise is an external action.  Under the lease read
protocol used by ``exercise`` a replacement targeting a leased snapshot waits;
``_apply`` runs it when the lease is released.  ``force=True`` models a medium
that ignores the lease (or an out-of-band replacement) and must be caught by
the exerciser's end-of-view generation recheck.
"""
import hashlib
from contextlib import contextmanager

from .store import row

SEGMENT_SIZE = 64


def sha256_hex(data):
    return hashlib.sha256(data).hexdigest()


def canonical_bytes(node):
    """Deterministic synthesised content for one snapshot row (128 bytes)."""
    seed = f"{node['id']}\x1f{node['generation']}\x1f{node['checksum']}".encode('utf-8')
    return b''.join(hashlib.sha256(seed + bytes([index])).digest() for index in range(4))


def content_identity(node):
    """Trusted content address derived from the ledger, not from the medium."""
    return sha256_hex(canonical_bytes(node))


def content_checksum(node, data):
    """Content-derived checksum used to validate ``expected_checksum``.

    Returns the snapshot's declared checksum only when the bytes are exactly the
    canonical content; otherwise it returns the hash of the bytes actually
    served, so a mismatch is detected from content rather than by copying a
    top-level field.
    """
    if data == canonical_bytes(node):
        return node['checksum']
    return 'sha256:' + sha256_hex(data)


class ContentSource:
    """Read-only content source with lease-aware replacement."""

    def __init__(self, con, on_segment=None):
        self.con = con
        self.on_segment = on_segment
        self.reads = 0
        self.applied_deferred = []
        self._lease = None
        self._deferred = []

    def node(self, snapshot_id):
        found = row(self.con, 'SELECT * FROM snapshots WHERE id=?', (snapshot_id,))
        if not found:
            raise KeyError(snapshot_id)
        return found

    def ensure(self, node):
        medium = row(self.con, 'SELECT * FROM content_mediums WHERE snapshot_id=?', (node['id'],))
        if medium:
            return medium
        data = canonical_bytes(node)
        self.con.execute(
            'INSERT INTO content_mediums(snapshot_id,media_generation,content_hex,content_hash,byte_length,access_count)'
            ' VALUES(?,?,?,?,?,0)',
            (node['id'], 0, data.hex(), sha256_hex(data), len(data)))
        return row(self.con, 'SELECT * FROM content_mediums WHERE snapshot_id=?', (node['id'],))

    def medium(self, node):
        return self.ensure(node)

    def access_count(self, node):
        return self.ensure(node)['access_count']

    def generations(self, snapshot_ids):
        return {snapshot_id: self.ensure(self.node(snapshot_id))['media_generation']
                for snapshot_id in snapshot_ids}

    def _leased(self, snapshot_id):
        return self._lease is not None and snapshot_id in self._lease

    @contextmanager
    def lease(self, snapshot_ids):
        """Fix the medium generations for a set of snapshots.

        While the lease is held, ``replace``/``rehost`` on a leased snapshot is
        queued and only applied when the lease is released.  The dict yielded is
        the fixed generation map the caller must verify against.
        """
        if self._lease is not None:
            raise RuntimeError('nested content lease')
        ids = list(dict.fromkeys(snapshot_ids))
        self._lease = self.generations(ids)
        self._deferred = []
        self.applied_deferred = []
        try:
            yield dict(self._lease)
        finally:
            self._lease = None
            deferred, self._deferred = self._deferred, []
            self.applied_deferred = [self._apply(*item) for item in deferred]

    def replace(self, snapshot_id, data=None, force=False):
        """Replace served bytes (``None`` flips one byte).

        Returns ``{'status': 'deferred'}`` when a lease holds the snapshot and
        ``force`` is false, otherwise the applied generation.
        """
        self.node(snapshot_id)
        if not force and self._leased(snapshot_id):
            self._deferred.append((snapshot_id, 'replace', data))
            return {'status': 'deferred', 'operation': 'replace', 'snapshot_id': snapshot_id}
        return self._apply(snapshot_id, 'replace', data)

    def corrupt(self, snapshot_id, force=False):
        return self.replace(snapshot_id, None, force=force)

    def rehost(self, snapshot_id, force=False):
        """Move identical bytes to a new media version (same content, new generation)."""
        self.node(snapshot_id)
        if not force and self._leased(snapshot_id):
            self._deferred.append((snapshot_id, 'rehost', None))
            return {'status': 'deferred', 'operation': 'rehost', 'snapshot_id': snapshot_id}
        return self._apply(snapshot_id, 'rehost', None)

    def _apply(self, snapshot_id, operation, data):
        node = self.node(snapshot_id)
        medium = self.medium(node)
        if operation == 'rehost':
            served = bytes.fromhex(medium['content_hex'])
        elif data is None:
            base = bytes.fromhex(medium['content_hex'])
            served = base[:-1] + bytes([base[-1] ^ 1]) if base else b'\x00'
        else:
            served = bytes(data)
        generation = medium['media_generation'] + 1
        self.con.execute(
            'UPDATE content_mediums SET media_generation=?,content_hex=?,content_hash=?,byte_length=?'
            ' WHERE snapshot_id=?',
            (generation, served.hex(), sha256_hex(served), len(served), snapshot_id))
        return {'status': 'applied', 'operation': operation, 'snapshot_id': snapshot_id,
                'generation': generation, 'sha256': sha256_hex(served)}

    def read(self, node, segment, start, end):
        """Serve one segment of actual bytes and count the read action."""
        medium = self.medium(node)
        served = bytes.fromhex(medium['content_hex'])[start:end]
        self.con.execute(
            'UPDATE content_mediums SET access_count=access_count+1 WHERE snapshot_id=?', (node['id'],))
        self.reads += 1
        info = {'snapshot_id': node['id'], 'segment': segment, 'offset': start,
                'length': len(served), 'generation': medium['media_generation'],
                'sha256': sha256_hex(served), 'byte_hex': served.hex(), 'data': served}
        if self.on_segment:
            self.on_segment(self, info)
        return info
