"""Run a complete recovery-promise decision against an isolated SQLite ledger."""
import json
import tempfile
from pathlib import Path

from restore_promise.__main__ import run


fixtures = Path(__file__).resolve().parents[1] / 'fixtures'
with tempfile.TemporaryDirectory() as work:
    ledger = str(Path(work) / 'promise.sqlite')
    for command, name in (
        ('snapshot', 'snapshot-normal.json'),
        ('promise', 'promise-normal.json'),
        ('exercise', 'exercise-normal.json'),
    ):
        result = run(ledger, command, json.loads((fixtures / name).read_text(encoding='utf8')))
        print(json.dumps({'command': command, 'result': result}, ensure_ascii=False, sort_keys=True))
    if result.get('status') != 'passed':
        raise SystemExit('recovery exercise did not pass')
