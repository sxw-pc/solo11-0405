"""Verified-read reuse: shared ancestors, branch isolation, corruption, races.

Two promises that share a large ancestor should not each re-read it.  They may
share the read only while the content identity and a valid read proof still
cover the ancestor; a stable snapshot id whose underlying medium was replaced
must not keep the old "verified" stamp.  A failure on one branch must not mark
another branch that committed no debt there.

The exercise reads real (locally synthesised) bytes, not the top-level checksum
field, and a view spliced from pre- and post-replacement segments is never
reported as success.
"""
import pathlib
import tempfile
import unittest

from restore_promise.__main__ import run
from restore_promise.store import database, row, rows
from restore_promise import exercise
from restore_promise.content import ContentSource


class VerifiedReadReuseTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = str(pathlib.Path(self.temp.name) / 'state.sqlite')
        self._snapshot('root', parent=None, generation=0, checksum='root-hash', captured_at=10)
        self._snapshot('a', parent='root', generation=1, checksum='a-hash', captured_at=11)
        self._snapshot('b', parent='root', generation=1, checksum='b-hash', captured_at=11)

    # -- helpers ---------------------------------------------------------
    def _snapshot(self, sid, parent, generation, checksum, captured_at):
        return run(self.path, 'snapshot', dict(event_id=f'snap-{sid}', id=sid, version=1,
                                               parent=parent, generation=generation,
                                               checksum=checksum, captured_at=captured_at))

    def _promise(self, pid, snapshot, version=1, issued=20, expires=100):
        event = f'promise-{pid}-{version}'
        return run(self.path, 'promise', dict(event_id=event, id=pid, version=version,
                                              snapshot_id=snapshot, issued_at=issued,
                                              expires_at=expires))

    def _exercise(self, eid, pid, at, expected, protocol=None, on_segment=None):
        payload = dict(event_id=eid, id=eid, version=1, promise_id=pid, at_time=at,
                       expected_checksum=expected)
        if protocol:
            payload['protocol'] = protocol
        if on_segment:
            payload['on_segment'] = on_segment
        return run(self.path, 'exercise', payload)

    def _report(self, pid, at=50):
        with database(self.path) as con:
            return exercise.report(con, pid, at)

    def _access(self, snapshot_id):
        with database(self.path) as con:
            return ContentSource(con).access_count(ContentSource(con).node(snapshot_id))

    # -- sharing ---------------------------------------------------------
    def test_shared_ancestor_is_read_once_across_branches(self):
        self._promise('p1', 'a')
        self._promise('p2', 'b')
        first = self._exercise('e1', 'p1', 25, 'a-hash')
        self.assertEqual(first['status'], 'passed')
        self.assertEqual(first['shared_reads'], 0)
        root_after_first = self._access('root')
        self.assertGreaterEqual(root_after_first, 2)  # real bytes read

        second = self._exercise('e2', 'p2', 25, 'b-hash')
        self.assertEqual(second['status'], 'passed')
        # The common root was shared: its cumulative access count did not move.
        self.assertEqual(second['shared_reads'], 1)
        self.assertEqual(self._access('root'), root_after_first)
        self.assertEqual(second['reads'], 2)  # only the leaf b was read
        with database(self.path) as con:
            self.assertEqual(len(rows(con, 'SELECT * FROM ancestor_reads WHERE snapshot_id="root"')), 1)

    def test_shared_byte_reads_increase_access_count(self):
        self._promise('p1', 'a')
        first = self._exercise('e1', 'p1', 25, 'a-hash')
        self.assertEqual(first['reads'], 4)  # two ancestors x two segments
        self.assertEqual(sum(first['access_count'].values()), 4)
        self.assertEqual(len(first['segments']), 4)

    # -- independent branches -------------------------------------------
    def test_branch_failure_does_not_poison_other_branch(self):
        self._promise('p1', 'a')
        self._promise('p2', 'b')
        self.assertEqual(self._exercise('e1', 'p1', 25, 'a-hash')['status'], 'passed')
        self.assertEqual(self._exercise('e2', 'p2', 25, 'b-hash')['status'], 'passed')
        with database(self.path) as con:
            ContentSource(con).corrupt('a')
        failed = self._exercise('e3', 'p1', 26, 'a-hash')
        self.assertEqual(failed['status'], 'failed')
        self.assertIn('content_identity_mismatch', failed['reasons'])
        # p2's historical success is untouched and its root read is still valid.
        self.assertEqual(self._report('p2', 27)['status'], 'valid')
        still = self._exercise('e4', 'p2', 27, 'b-hash')
        self.assertEqual(still['status'], 'passed')
        self.assertEqual(still['shared_reads'], 2)

    # -- corruption, not the checksum field -----------------------------
    def test_corruption_in_leaf_is_detected_from_bytes(self):
        self._promise('p1', 'a')
        with database(self.path) as con:
            ContentSource(con).corrupt('a')
        result = self._exercise('e1', 'p1', 25, 'a-hash')
        self.assertEqual(result['status'], 'failed')
        self.assertIn('content_identity_mismatch', result['reasons'])
        self.assertEqual(self._report('p1', 26)['status'], 'invalid')

    def test_expected_checksum_is_compared_to_served_root_bytes(self):
        self._promise('p1', 'a')
        self.assertEqual(self._exercise('good', 'p1', 25, 'a-hash')['status'], 'passed')
        # The promise was suspended only by failures; a fresh promise lets us
        # prove a wrong expectation is rejected on the root content.
        self._promise('p3', 'a', issued=30, expires=120)
        wrong = self._exercise('wrong', 'p3', 31, 'not-a-hash')
        self.assertEqual(wrong['status'], 'failed')
        self.assertIn('checksum_mismatch', wrong['reasons'])

    def test_rehost_identical_bytes_invalidates_old_proof(self):
        self._promise('p1', 'a')
        self.assertEqual(self._exercise('e1', 'p1', 25, 'a-hash')['status'], 'passed')
        with database(self.path) as con:
            ContentSource(con).rehost('a')
        # Same snapshot id, same bytes, new medium generation: the old proof may
        # not be reused and the old report is no longer current.
        self.assertIn('content_generation_changed', self._report('p1', 26)['reasons'])
        second = self._exercise('e2', 'p1', 27, 'a-hash')
        self.assertEqual(second['status'], 'passed')
        self.assertEqual(second['shared_reads'], 1)  # root shared, leaf a re-read
        self.assertGreaterEqual(second['reads'], 2)
        self.assertEqual(self._report('p1', 28)['status'], 'valid')

    # -- replacement races ----------------------------------------------
    def test_lease_defers_conflicting_replacement_and_passes(self):
        self._promise('p1', 'a')
        seen = {}

        def on_segment(source, info):
            if 'first' not in seen and info['snapshot_id'] == 'root':
                seen['first'] = source.replace('root')  # lease -> deferred

        result = self._exercise('e1', 'p1', 25, 'a-hash', protocol='lease', on_segment=on_segment)
        self.assertEqual(result['status'], 'passed')
        self.assertEqual(seen['first']['status'], 'deferred')
        self.assertEqual(len(result['deferred_replacements']), 1)
        self.assertEqual(result['takeover'], [])
        # The deferred replacement is applied only after the coherent view.
        with database(self.path) as con:
            self.assertEqual(row(con, 'SELECT media_generation FROM content_mediums'
                                      ' WHERE snapshot_id="root"')['media_generation'], 1)
        self.assertIn('content_generation_changed', self._report('p1', 26)['reasons'])

    def test_replacement_between_two_reads_never_splices_success(self):
        self._promise('p1', 'a')
        fired = {'done': False}

        def on_segment(source, info):
            # First half of the view is read, then the medium is force-replaced
            # while the second half is being read.  A pass here would be a mirror
            # that never existed.
            if not fired['done'] and info['snapshot_id'] == 'a' and info['segment'] == 1:
                fired['done'] = True
                source.replace('a', force=True)

        result = self._exercise('race', 'p1', 25, 'a-hash', protocol='lease', on_segment=on_segment)
        self.assertEqual(result['status'], 'failed')
        self.assertIn('content_replaced_during_read', result['reasons'])
        self.assertTrue(result['takeover'])
        # A failed race must leave the promise suspended, not silently passed.
        with database(self.path) as con:
            self.assertEqual(row(con, 'SELECT state FROM promises WHERE id="p1"')['state'], 'suspended')
        self.assertNotEqual(self._report('p1', 26)['status'], 'valid')

    def test_reread_protocol_retries_after_replacement_and_reports_takeover(self):
        self._promise('p1', 'a')
        fired = {'done': False}

        def on_segment(source, info):
            if not fired['done'] and info['snapshot_id'] == 'root' and info['segment'] == 1:
                fired['done'] = True
                source.replace('root', force=True)

        result = self._exercise('rr', 'p1', 25, 'a-hash', protocol='reread', on_segment=on_segment)
        # The replacement corrupts root.  Reread may retry into a coherent view,
        # but that view serves bytes that no longer match the promise content,
        # so it must not pass.
        self.assertEqual(result['status'], 'failed')
        self.assertTrue(result['takeover'])
        self.assertIn('content_identity_mismatch', result['reasons'])
        # The evidence names actual read actions and generations, not a cache rate.
        self.assertGreaterEqual(result['reads'], 4)
        self.assertTrue(all('sha256' in event for event in result['read_events']))

    def test_reread_recovers_when_replacement_keeps_content_identity(self):
        self._promise('p1', 'a')
        fired = {'done': False}

        def on_segment(source, info):
            if not fired['done'] and info['snapshot_id'] == 'root' and info['segment'] == 0:
                fired['done'] = True
                source.rehost('root', force=True)  # generation moves, bytes identical

        result = self._exercise('rr', 'p1', 25, 'a-hash', protocol='reread', on_segment=on_segment)
        # Rehosting keeps content identity, so a coherent retry legitimately
        # passes -- but the takeover is still recorded and generations moved.
        self.assertEqual(result['status'], 'passed')
        self.assertEqual(result['read_protocol'], 'reread')
        self.assertTrue(result['takeover'])
        self.assertEqual(result['reasons'], [])
        self.assertGreaterEqual(result['reads'], 4)

    # -- version boundary -----------------------------------------------
    def test_extension_and_leaf_replacement_keep_version_boundaries(self):
        self._promise('p1', 'a')
        self._promise('p2', 'b')
        first = self._exercise('e1', 'p1', 25, 'a-hash')
        second = self._exercise('e2', 'p2', 25, 'b-hash')
        self.assertEqual(first['status'], 'passed')
        self.assertEqual(second['status'], 'passed')
        self.assertEqual(self._report('p2', 26)['status'], 'valid')

        # Legally extend p1 to version 2 on the same snapshot...
        extended = run(self.path, 'promise', dict(event_id='extend', id='p1', version=2,
                                                  snapshot_id='a', issued_at=26, expires_at=150))
        self.assertEqual(extended['status'], 'active')
        # ...and replace one of its leaf media with identical bytes.
        with database(self.path) as con:
            ContentSource(con).rehost('a')
        # p1's old proof is for version 1 and cannot vouch for version 2.
        self.assertIn('proof_for_old_promise_version', self._report('p1', 27)['reasons'])
        # p2's historical success is not rewritten by p1's extension/replacement.
        self.assertEqual(self._report('p2', 27)['status'], 'valid')

        fresh = self._exercise('e3', 'p1', 28, 'a-hash')
        self.assertEqual(fresh['status'], 'passed')
        self.assertEqual(fresh['promise_version'], 2)
        with database(self.path) as con:
            new_view = row(con, 'SELECT * FROM read_views WHERE id=?', (fresh['view_id'],))
            old_view = row(con, 'SELECT * FROM read_views WHERE id=?', (first['view_id'],))
        self.assertEqual(new_view['promise_version'], 2)
        self.assertEqual(old_view['promise_version'], 1)
        self.assertNotEqual(new_view['id'], old_view['id'])
        # The new exercise re-read the replaced leaf; it may not carry forward
        # the version-1 view proof.
        self.assertEqual(fresh['shared_reads'], 1)  # root shared, leaf a re-read
        self.assertEqual(self._report('p1', 29)['status'], 'valid')
        self.assertEqual(self._report('p2', 29)['status'], 'valid')

    def test_byte_swap_without_generation_bump_still_invalidates_report(self):
        self._promise('p1', 'a')
        self.assertEqual(self._exercise('e1', 'p1', 25, 'a-hash')['status'], 'passed')
        self.assertEqual(self._report('p1', 26)['status'], 'valid')
        # Rewrite the leaf bytes in place, leaving media_generation untouched,
        # to prove validity is tied to the served content, not the snapshot id.
        with database(self.path) as con:
            node = ContentSource(con).node('a')
            from restore_promise.content import canonical_bytes, sha256_hex
            tampered = canonical_bytes(node)[:-1] + bytes([canonical_bytes(node)[-1] ^ 1])
            con.execute('UPDATE content_mediums SET content_hex=?,content_hash=? WHERE snapshot_id=?',
                        (tampered.hex(), sha256_hex(tampered), 'a'))
        self.assertIn('read_view_content_changed', self._report('p1', 27)['reasons'])
        # A fresh exercise over the same snapshot id must also fail on real bytes.
        result = self._exercise('e2', 'p1', 28, 'a-hash')
        self.assertEqual(result['status'], 'failed')

    def test_new_version_cannot_reuse_old_version_exercise_proof(self):
        self._promise('p1', 'a')
        self.assertEqual(self._exercise('e1', 'p1', 25, 'a-hash')['status'], 'passed')
        self.assertEqual(self._report('p1', 26)['status'], 'valid')
        run(self.path, 'promise', dict(event_id='extend', id='p1', version=2,
                                       snapshot_id='a', issued_at=26, expires_at=150))
        # No extension of the old view may make report valid for v2.
        self.assertIn('proof_for_old_promise_version', self._report('p1', 27)['reasons'])
        # The old view row stays version 1 and is never relabelled.
        with database(self.path) as con:
            views = rows(con, 'SELECT * FROM read_views WHERE promise_id="p1"')
        self.assertTrue(all(view['promise_version'] == 1 for view in views))


if __name__ == '__main__':
    unittest.main()
