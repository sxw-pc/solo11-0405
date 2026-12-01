"""Durable registry of format interpreters a ledger can actually run."""
from .store import row, decision
from . import codec


def register(con, p):
    fmt = p.get('format')
    version = p.get('version')
    if fmt not in codec.KNOWN_FORMATS:
        return {'status': 'rejected', 'reason': 'unknown_format'}
    if not isinstance(version, int) or isinstance(version, bool) or version < 1:
        return {'status': 'rejected', 'reason': 'bad_interpreter_version'}
    interpreter = codec.interpreter_id_for(fmt, version)
    existing = row(con, 'SELECT * FROM interpreters WHERE interpreter=?', (interpreter,))
    if existing:
        if existing['state'] == 'active':
            return {'status': 'rejected', 'reason': 'interpreter_exists'}
        # A retired interpreter is never silently revived: retiring a
        # generation is an irreversible decision for this ledger.
        return {'status': 'rejected', 'reason': 'interpreter_retired'}
    con.execute('INSERT INTO interpreters VALUES(?,?,?,?,?)',
                (interpreter, fmt, version, 'active', p['at']))
    result = {'status': 'registered', 'interpreter': interpreter,
              'format': fmt, 'version': version}
    decision(con, interpreter, '解释器版本登记', 'registered', result)
    return result


def retire(con, p):
    interpreter = p.get('interpreter')
    existing = row(con, 'SELECT * FROM interpreters WHERE interpreter=?', (interpreter,))
    if not existing:
        return {'status': 'rejected', 'reason': 'interpreter_unavailable'}
    if existing['state'] != 'active':
        return {'status': 'rejected', 'reason': 'interpreter_retired'}
    con.execute('UPDATE interpreters SET state="retired" WHERE interpreter=?', (interpreter,))
    result = {'status': 'retired', 'interpreter': interpreter}
    decision(con, interpreter, '解释器版本停用', 'retired', result)
    return result
