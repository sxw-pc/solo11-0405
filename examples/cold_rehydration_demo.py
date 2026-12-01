"""Drive the real cold-to-hot data channel through an engine.

Unlike examples/demo.py (ledger-only legacy flow), this wires an actual
RehydrationEngine: images are split into digest-addressed cold fragments,
fetched over a deterministic clock, verified fragment-by-fragment into a
bounded hot tier, and only then allowed to back a promise exercise.
"""
import json
import tempfile
from pathlib import Path

from restore_promise.__main__ import run
from restore_promise.rehydration import RehydrationEngine

IMAGES = {
    'root': b'root-block-' * 8,   # two cold fragments
    'a': b'leaf-alpha-' * 4,
    'b': b'leaf-bravo-' * 4,
}

with tempfile.TemporaryDirectory() as work:
    base = Path(work)
    ledger, cold_db, hot_db = (str(base / name)
                               for name in ('ledger.sqlite', 'cold.sqlite', 'hot.sqlite'))
    engine = RehydrationEngine.open(cold_db, hot_db, capacity=4096,
                                    bandwidth=32, start_tick=20, latency=2)
    for node, blob in IMAGES.items():
        engine.cold.seed(node, blob, fragment_size=64)

    for node, parent, gen in (('root', None, 0), ('a', 'root', 1), ('b', 'root', 1)):
        run(ledger, 'snapshot', dict(event_id='snap-' + node, id=node, version=1,
                                     parent=parent, generation=gen,
                                     checksum=node + '-hash', captured_at=10 + gen))

    # Two branches share one cold ancestor.
    run(ledger, 'promise', dict(event_id='promise-a', id='pa', version=1,
                                snapshot_id='a', issued_at=20, expires_at=200),
        engine=engine)
    run(ledger, 'promise', dict(event_id='promise-b', id='pb', version=1,
                                snapshot_id='b', issued_at=20, expires_at=200),
        engine=engine)

    pump = run(ledger, 'pump', {'event_id': 'pump-1', 'id': 'pump-1',
                                'version': 1}, engine=engine)
    print('pump:', json.dumps(pump, sort_keys=True))

    exercise = run(ledger, 'exercise', dict(
        event_id='exercise-a', id='ea', version=1, promise_id='pa',
        at_time=100, expected_checksum='a-hash'), engine=engine)
    print('exercise A:', exercise['status'])

    # Cancel branch A; shared root fragments survive for branch B.
    cancel = run(ledger, 'cancel', dict(event_id='cancel-a', id='cancel-a',
                                        version=1, promise_id='pa'), engine=engine)
    print('cancel A:', json.dumps(cancel, sort_keys=True))
    exercise_b = run(ledger, 'exercise', dict(
        event_id='exercise-b', id='eb', version=1, promise_id='pb',
        at_time=101, expected_checksum='b-hash'), engine=engine)
    print('exercise B after A cancelled:', exercise_b['status'])
    engine.close()
