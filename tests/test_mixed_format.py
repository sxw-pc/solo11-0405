"""Mixed-format restore chain semantics, checked against an independent
reference interpreter.

The reference interpreter below is deliberately self-contained: it parses the
two on-disk formats itself instead of importing restore_promise.codec, so a
shared bug in the production decoder cannot make the comparison vacuous.
"""
import copy
import hashlib
import json
import pathlib
import tempfile
import unittest

from restore_promise.__main__ import run
from restore_promise.store import database, row, rows
from restore_promise import codec
from restore_promise.snapshot import ancestors, reconstruct_chain
from restore_promise.exercise import report

LEGACY = 'legacy-ordered'
SPARSE = 'sparse-segments'


# ---------------------------------------------------------------------------
# Independent reference interpreter (own parser, own state machine)
# ---------------------------------------------------------------------------
def ref_encoding_id(payload_text):
    return hashlib.sha256(payload_text.encode('utf-8')).hexdigest()


def ref_logical_digest(state):
    blob = json.dumps(state, sort_keys=True, separators=(',', ':'),
                      ensure_ascii=False).encode('utf-8')
    return hashlib.sha256(blob).hexdigest()


def ref_delta(payload_text):
    """Parse one node's bytes into an ordered list of ('set',k,v)/('delete',k)."""
    obj = json.loads(payload_text)
    assert obj['format'] in (LEGACY, SPARSE), obj
    delta = []
    if obj['format'] == LEGACY:
        assert obj['interpreter'] == 'legacy/1'
        for op in obj['ops']:
            if op[0] == 'set':
                delta.append(('set', op[1], op[2]))
            else:
                assert op[0] == 'delete'
                delta.append(('delete', op[1]))
    else:
        assert obj['interpreter'].startswith('sparse/')
        for segment in obj['segments']:
            for key in sorted(segment.get('entries', {})):
                delta.append(('set', key, segment['entries'][key]))
            for key in segment.get('deletes', []):
                delta.append(('delete', key))
    return delta


def ref_apply(state, delta):
    state = copy.deepcopy(state)
    for op in delta:
        if op[0] == 'set':
            state[op[1]] = op[2]
        else:
            state.pop(op[1], None)
    return state


def ref_reconstruct(payloads_tip_first):
    """Return (tip_state, tip_digest, per-node-digests tip-first)."""
    state = {}
    per_node = []
    for payload in reversed(payloads_tip_first):
        state = ref_apply(state, ref_delta(payload))
        per_node.append(ref_logical_digest(state))
    return state, ref_logical_digest(state), list(reversed(per_node))


def legacy_payload(ops):
    body = {'format': LEGACY, 'interpreter': 'legacy/1', 'version': 1, 'ops': ops}
    return json.dumps(body, sort_keys=True, separators=(',', ':'), ensure_ascii=False)


def sparse_payload(segments, version=1):
    body = {'format': SPARSE, 'interpreter': 'sparse/%d' % version,
            'version': version, 'segments': segments}
    return json.dumps(body, sort_keys=True, separators=(',', ':'), ensure_ascii=False)


class MixedFormatTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.db = str(pathlib.Path(self.temp.name) / 'mixed.sqlite')
        # tip-first list of payloads, mirroring snapshot ancestry order
        self.payloads = []
        self.snapshot_ids = []

    def _add(self, sid, parent, generation, captured_at, payload):
        checksum = ref_encoding_id(payload)
        result = run(self.db, 'snapshot', dict(
            event_id='ev-' + sid, id=sid, version=1, parent=parent,
            generation=generation, checksum=checksum,
            captured_at=captured_at, payload=payload))
        self.assertEqual(result['status'], 'accepted', result)
        self.payloads.insert(0, payload)
        self.snapshot_ids.insert(0, sid)
        return result

    def build_chain(self):
        """s0 legacy -> s1 sparse -> s2 legacy -> s3 sparse -> s4 legacy.

        Covers repeated assignment, delete then recreate, explicit tombstone
        of an inherited key, and sparse inheritance of untouched keys.
        """
        self._add('s0', None, 0, 10, legacy_payload([
            ('set', 'a', 1), ('set', 'b', 2), ('set', 'c', 3)]))
        self._add('s1', 's0', 1, 11, sparse_payload([
            {'entries': {'b': 20, 'd': 40}, 'deletes': []},
            {'entries': {}, 'deletes': ['c']}]))  # sparse: a inherited, c tombstoned
        self._add('s2', 's1', 2, 12, legacy_payload([
            ('delete', 'b'), ('set', 'b', 200),   # repeated assignment wins
            ('delete', 'a')]))                    # inherited key explicitly removed
        self._add('s3', 's2', 3, 13, sparse_payload([
            {'entries': {'a': 100}, 'deletes': []},
            {'entries': {}, 'deletes': ['a']},    # delete
            {'entries': {'a': 1000}, 'deletes': []}]))  # recreate within node
        self._add('s4', 's3', 4, 14, legacy_payload([
            ('set', 'e', 50), ('delete', 'e'), ('set', 'e', 500),
            ('set', 'd', 400)]))
        return {'a': 1000, 'b': 200, 'd': 400, 'e': 500}

    # ------------------------------------------------------------------
    def test_logical_mirror_matches_reference_interpreter_node_by_node(self):
        expected = self.build_chain()
        ref_state, ref_tip, ref_digests = ref_reconstruct(self.payloads)
        self.assertEqual(ref_state, expected)
        from restore_promise.snapshot import ancestors, reconstruct_chain
        with database(self.db) as con:
            chain, error = ancestors(con, 's4')
            self.assertIsNone(error)
            view = reconstruct_chain(con, chain)
        self.assertNotIn('error', view, view)
        self.assertEqual(view['state'], ref_state)
        self.assertEqual(view['nodes'][0]['logical_digest'], ref_tip)
        # Per-node comparison against the independent reference.
        for node, ref_digest in zip(view['nodes'], ref_digests):
            self.assertEqual(node['logical_digest'], ref_digest)
        # Mixed formats/interpreters are recorded per node, in ancestry order.
        self.assertEqual([n['format'] for n in view['nodes']],
                         [LEGACY, SPARSE, LEGACY, SPARSE, LEGACY])
        self.assertEqual([n['interpreter'] for n in view['nodes']],
                         ['legacy/1', 'sparse/1', 'legacy/1', 'sparse/1', 'legacy/1'])

    def test_encoding_identity_is_separate_from_logical_identity(self):
        self.build_chain()
        with database(self.db) as con:
            content = rows(con, 'SELECT * FROM snapshot_contents ORDER BY snapshot_id')
        for item, payload in zip(content, self.payloads[::-1]):
            self.assertEqual(item['encoding_id'], ref_encoding_id(payload))
        # Two different encodings with identical logical content: a sparse
        # payload whose only segment re-encodes the root's legacy delta.
        alt = sparse_payload([
            {'entries': {'a': 1}, 'deletes': []},
            {'entries': {'b': 2}, 'deletes': []},
            {'entries': {'c': 3}, 'deletes': []}])
        self.assertNotEqual(ref_encoding_id(alt), self.payloads[-1])  # bytes differ
        alt_state = ref_apply({}, ref_delta(alt))
        root_state = ref_apply({}, ref_delta(self.payloads[-1]))
        self.assertEqual(ref_logical_digest(alt_state), ref_logical_digest(root_state))

    def test_explicit_delete_does_not_reappear_via_sparse_inheritance(self):
        self.build_chain()
        view2 = None
        with database(self.db) as con:
            view = reconstruct_chain(con, ancestors(con, 's2')[0])
            view2 = reconstruct_chain(con, ancestors(con, 's1')[0])
        # 'a' was explicitly deleted at s2 and must not come back merely
        # because later sparse nodes omit the key.
        self.assertNotIn('a', view['state'])
        self.assertNotIn('c', view['state'])
        self.assertNotIn('c', view2['state'])      # tombstoned
        self.assertEqual(view2['state']['a'], 1)  # sparse inheritance

    def test_unknown_format_corruption_and_missing_interpreter_are_hard_failures(self):
        self.build_chain()
        # 1. corrupted bytes: stored payload no longer matches its encoding id
        empty_legacy = json.dumps({'format': LEGACY, 'interpreter': 'legacy/1',
                                   'version': 1, 'ops': []})
        with database(self.db) as con:
            original = row(con, 'SELECT * FROM snapshot_contents WHERE snapshot_id="s2"')
            con.execute('UPDATE snapshots SET checksum=? WHERE id="s2"',
                        (original['encoding_id'],))
            con.execute('UPDATE snapshot_contents SET payload=? WHERE snapshot_id="s2"',
                        (empty_legacy,))
        with database(self.db) as con:
            from restore_promise.snapshot import ancestors, reconstruct_chain
            view = reconstruct_chain(con, ancestors(con, 's4')[0])
        self.assertEqual(view['error'], 'content_corrupt')
        with database(self.db) as con:
            con.execute('UPDATE snapshot_contents SET payload=? WHERE snapshot_id="s2"',
                        (original['payload'],))

        # 2. unknown format rejected at admission
        bad = json.dumps({'format': 'mystery-format', 'interpreter': 'mystery/9',
                          'version': 9, 'ops': []})
        result = run(self.db, 'snapshot', dict(
            event_id='ev-bad-format', id='sx', version=1, parent='s4', generation=5,
            checksum=ref_encoding_id(bad), captured_at=15, payload=bad))
        self.assertEqual(result['reason'], 'unknown_format')
        with database(self.db) as con:
            self.assertIsNone(row(con, 'SELECT id FROM snapshots WHERE id="sx"'))

        # 3. self-consistent header naming an interpreter never registered
        bad2 = json.dumps({'format': LEGACY, 'interpreter': 'legacy/2',
                           'version': 2, 'ops': [['set', 'z', 1]]},
                          sort_keys=True, separators=(',', ':'))
        result = run(self.db, 'snapshot', dict(
            event_id='ev-bad-interp', id='sy', version=1, parent='s4', generation=5,
            checksum=ref_encoding_id(bad2), captured_at=15, payload=bad2))
        self.assertEqual(result['reason'], 'interpreter_unavailable')

        # 4. checksum that does not bind the exact bytes is rejected
        good = legacy_payload([('set', 'z', 1)])
        result = run(self.db, 'snapshot', dict(
            event_id='ev-bad-checksum', id='sz', version=1, parent='s4', generation=5,
            checksum='not-the-byte-hash', captured_at=15, payload=good))
        self.assertEqual(result['reason'], 'encoding_checksum_mismatch')

        # 5. corrupt JSON never falls back to an empty delta
        with database(self.db) as con:
            con.execute('UPDATE snapshot_contents SET payload=? WHERE snapshot_id="s2"',
                        ('{not json',))
        with database(self.db) as con:
            from restore_promise.snapshot import ancestors, reconstruct_chain
            view = reconstruct_chain(con, ancestors(con, 's4')[0])
        self.assertEqual(view['error'], 'content_corrupt')

    def _promise_and_exercise(self, pid='pm', snapshot='s4', at=30):
        issued = run(self.db, 'promise', dict(
            event_id='ev-promise-' + pid, id=pid, version=1, snapshot_id=snapshot,
            issued_at=20, expires_at=100))
        self.assertEqual(issued['status'], 'active', issued)
        result = run(self.db, 'exercise', dict(
            event_id='ev-exercise-' + pid, id='ex-' + pid, version=1,
            promise_id=pid, at_time=at))
        return issued, result

    def test_successful_exercise_records_actual_encodings_and_interpreters(self):
        expected = self.build_chain()
        _, exercised = self._promise_and_exercise()
        self.assertEqual(exercised['status'], 'passed', exercised)
        used = exercised['content_nodes']
        self.assertEqual(len(used), 5)
        for node, payload in zip(used, self.payloads):
            self.assertEqual(node['encoding_id'], ref_encoding_id(payload))
        self.assertEqual({n['interpreter'] for n in used}, {'legacy/1', 'sparse/1'})
        # The chosen compatibility contract carries deletes: every node's
        # logical digest equals the independent reference digest.
        _, _, ref_digests = ref_reconstruct(self.payloads)
        self.assertEqual([n['logical_digest'] for n in used], ref_digests)
        with database(self.db) as con:
            self.assertEqual(report(con, 'pm', 31)['status'], 'valid')

    def test_conversion_preserves_original_bytes_and_carries_provenance(self):
        self.build_chain()
        with database(self.db) as con:
            before = {r['snapshot_id']: dict(r)
                      for r in rows(con, 'SELECT * FROM snapshot_contents')}
        result = run(self.db, 'convert', dict(
            event_id='ev-convert', id='cv', version=1, snapshot_id='s4',
            target_interpreter='sparse/1'))
        self.assertEqual(result['status'], 'completed', result)
        self.assertEqual(len(result['converted']), 3)  # the three legacy nodes
        with database(self.db) as con:
            after = {r['snapshot_id']: dict(r)
                     for r in rows(con, 'SELECT * FROM snapshot_contents')}
            copies = rows(con, 'SELECT * FROM converted_contents ORDER BY snapshot_id')
        # Original snapshot bytes and registered encoding identity untouched.
        self.assertEqual(after, before)
        self.assertEqual(len(copies), 3)
        for copy_row in copies:
            self.assertEqual(copy_row['format'], SPARSE)
            self.assertEqual(copy_row['interpreter'], 'sparse/1')
            self.assertEqual(copy_row['validated'], 1)
            source = before[copy_row['snapshot_id']]
            self.assertEqual(copy_row['source_encoding_id'], source['encoding_id'])
            self.assertEqual(copy_row['source_interpreter'], 'legacy/1')
            # Re-validated against the reference: same logical digest.
        ref_state, _, ref_digests = ref_reconstruct(self.payloads)
        # Reading through converted artifacts still yields the reference mirror.
        with database(self.db) as con:
            from restore_promise.snapshot import ancestors, reconstruct_chain
            view = reconstruct_chain(con, ancestors(con, 's4')[0])
        self.assertEqual(view['state'], ref_state)
        self.assertEqual([n['logical_digest'] for n in view['nodes']], ref_digests)

    def test_interrupted_conversion_does_not_validate_old_promise_after_retire(self):
        self.build_chain()
        _, exercised = self._promise_and_exercise()
        self.assertEqual(exercised['status'], 'passed')
        interrupted = run(self.db, 'convert', dict(
            event_id='ev-convert-partial', id='cv-part', version=1,
            snapshot_id='s4', target_interpreter='sparse/1', interrupt_after=1))
        self.assertEqual(interrupted['status'], 'interrupted')
        converted_ids = {n['snapshot_id'] for n in interrupted['converted']}
        self.assertEqual(len(converted_ids), 1)
        pending = set(interrupted['pending'])
        self.assertEqual(converted_ids & pending, set())
        with database(self.db) as con:
            # Only the processed node got a validated artifact.
            validated = {r['snapshot_id'] for r in rows(
                con, 'SELECT snapshot_id FROM converted_contents WHERE validated=1')}
            self.assertEqual(validated, converted_ids)
            job = row(con, 'SELECT status FROM conversions WHERE id="cv-part"')
            self.assertEqual(job['status'], 'interrupted')
            # Historical proof is preserved...
            old_proof = row(con, 'SELECT status,evidence FROM exercises WHERE id="ex-pm"')
            self.assertEqual(old_proof['status'], 'passed')

        # Retire the legacy interpreter while the conversion is half-done.
        retired = run(self.db, 'interpreter', dict(
            event_id='ev-retire', id='retire-legacy', version=1,
            action='retire', interpreter='legacy/1', at=40))
        self.assertEqual(retired['status'], 'retired')
        with database(self.db) as con:
            result = report(con, 'pm', 41)
        self.assertEqual(result['status'], 'invalid')
        # Current eligibility is recomputed: pending legacy nodes are unreadable
        # and the old success cannot be copied onto the new generation.
        self.assertTrue(any(r.startswith(('interpreter_retired',
                                          'proof_interpreter_retired'))
                            for r in result['reasons']), result['reasons'])
        # A fresh exercise now fails instead of pretending the delta is empty.
        fresh = run(self.db, 'exercise', dict(
            event_id='ev-exercise-fresh', id='ex-fresh', version=1,
            promise_id='pm', at_time=42))
        self.assertEqual(fresh['status'], 'failed')
        self.assertIn('interpreter_retired', fresh['reasons'])
        with database(self.db) as con:
            self.assertEqual(row(con, 'SELECT state FROM promises WHERE id="pm"')['state'],
                             'suspended')

        # Resume the interrupted conversion; previously done work is not redone.
        resumed = run(self.db, 'convert', dict(
            event_id='ev-convert-resume', id='cv-part', version=2,
            action='resume', snapshot_id='s4'))
        self.assertEqual(resumed['status'], 'completed', resumed)
        with database(self.db) as con:
            copies = rows(con, 'SELECT * FROM converted_contents')
            self.assertEqual(len(copies), 3)
            self.assertTrue(all(r['validated'] == 1 for r in copies))

        # Re-exercise under sparse/1 first; the renewed proof names the actual
        # converted content and interpreters.
        revived = run(self.db, 'exercise', dict(
            event_id='ev-exercise-revive', id='ex-revive', version=1,
            promise_id='pm', at_time=43))
        self.assertEqual(revived['status'], 'passed', revived)
        run(self.db, 'promise', dict(
            event_id='ev-promise-renew', id='pm', version=2, snapshot_id='s4',
            issued_at=44, expires_at=120))
        renewed_exercise = run(self.db, 'exercise', dict(
            event_id='ev-exercise-new', id='ex-new', version=1,
            promise_id='pm', at_time=45))
        self.assertEqual(renewed_exercise['status'], 'passed', renewed_exercise)
        self.assertEqual({n['interpreter'] for n in renewed_exercise['content_nodes']},
                         {'sparse/1'})
        self.assertTrue(all(n['source'] in ('converted', 'original')
                            for n in renewed_exercise['content_nodes']))
        ref_state, _, ref_digests = ref_reconstruct(self.payloads)
        self.assertEqual([n['logical_digest'] for n in renewed_exercise['content_nodes']],
                         ref_digests)
        with database(self.db) as con:
            final = report(con, 'pm', 46)
        self.assertEqual(final['status'], 'valid', final)
        # The historical proof row remains untouched in the ledger.
        with database(self.db) as con:
            self.assertEqual(row(con, 'SELECT status FROM exercises WHERE id="ex-pm"')['status'],
                             'passed')

    def test_register_new_interpreter_generation_requires_fresh_eligibility(self):
        self.build_chain()
        self._promise_and_exercise()
        # Register a second sparse generation and retire the first.
        registered = run(self.db, 'interpreter', dict(
            event_id='ev-register-v2', id='reg-sparse-2',
            action='register', format=SPARSE, version=2, at=50))
        self.assertEqual(registered['status'], 'registered')
        self.assertEqual(registered['interpreter'], 'sparse/2')
        run(self.db, 'interpreter', dict(
            event_id='ev-retire-sparse1', id='retire-sparse1', version=1,
            action='retire', interpreter='sparse/1', at=51))
        with database(self.db) as con:
            result = report(con, 'pm', 52)
        self.assertEqual(result['status'], 'invalid')
        self.assertIn('proof_interpreter_retired:sparse/1', result['reasons'])
        # Retiring is irreversible; re-registering the same interpreter fails.
        again = run(self.db, 'interpreter', dict(
            event_id='ev-register-again', id='reg-again',
            action='register', format=SPARSE, version=1, at=53))
        self.assertEqual(again['reason'], 'interpreter_retired')

    def test_conversion_with_equivalence_failure_is_rejected_and_not_validated(self):
        self.build_chain()
        # Simulate the exact historical bug class: a translation that drops
        # explicit delete tombstones.  Whole-chain replay then diverges from
        # the reference logical digest and the copy must not be certified.
        from restore_promise import convert as convert_mod

        original_fn = convert_mod.codec.convert_legacy_delta

        def lossy(delta):
            return original_fn([op for op in delta if op[0] != 'delete'])

        convert_mod.codec.convert_legacy_delta = lossy
        try:
            result = run(self.db, 'convert', dict(
                event_id='ev-convert-bad', id='cv-bad', version=1,
                snapshot_id='s4', target_interpreter='sparse/1'))
        finally:
            convert_mod.codec.convert_legacy_delta = original_fn
        self.assertEqual(result['status'], 'rejected')
        self.assertEqual(result['reason'], 'equivalence_check_failed')
        with database(self.db) as con:
            self.assertEqual(row(con, 'SELECT status FROM conversions WHERE id="cv-bad"')['status'],
                             'failed')
            certified = rows(con, 'SELECT * FROM converted_contents WHERE validated=1')
            # Nodes finished before the divergence keep their individually
            # validated copies; the failing node and everything after it have
            # no readable converted copy (half-done work cannot certify all).
            self.assertTrue(all(r['snapshot_id'] < result['snapshot_id']
                                for r in certified))
            self.assertEqual(row(
                con,
                'SELECT status FROM conversion_nodes WHERE conversion_id="cv-bad" AND snapshot_id=?',
                (result['snapshot_id'],))['status'], 'failed')
            pending = rows(
                con,
                'SELECT snapshot_id FROM conversion_nodes WHERE conversion_id="cv-bad" AND status="pending"')
            self.assertTrue(pending)
        # The original bytes and their encoding identity were never rewritten.
        with database(self.db) as con:
            contents = rows(con, 'SELECT snapshot_id,payload,encoding_id FROM snapshot_contents')
        for item in contents:
            self.assertEqual(codec.encoding_identity(item['payload']), item['encoding_id'])


if __name__ == '__main__':
    unittest.main()
