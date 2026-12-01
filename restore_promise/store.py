"""Durable snapshot lineage and decision journal."""
import json
import sqlite3
from contextlib import contextmanager

SCHEMA = """
PRAGMA foreign_keys=ON;
CREATE TABLE IF NOT EXISTS snapshots(id TEXT PRIMARY KEY, parent TEXT, generation INTEGER NOT NULL,
 checksum TEXT NOT NULL, captured_at INTEGER NOT NULL, state TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS policies(id TEXT PRIMARY KEY, snapshot_id TEXT NOT NULL, retain_until INTEGER NOT NULL,
 version INTEGER NOT NULL, state TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS holds(id TEXT PRIMARY KEY, snapshot_id TEXT NOT NULL, active INTEGER NOT NULL,
 version INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS clones(id TEXT PRIMARY KEY, snapshot_id TEXT NOT NULL, active INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS restores(id TEXT PRIMARY KEY, snapshot_id TEXT NOT NULL, status TEXT NOT NULL,
 evidence TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS events(id TEXT PRIMARY KEY, kind TEXT NOT NULL, object_id TEXT NOT NULL,
 version INTEGER NOT NULL, payload TEXT NOT NULL, result TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS decisions(id INTEGER PRIMARY KEY, object_id TEXT NOT NULL,
 surface TEXT NOT NULL, result TEXT NOT NULL, evidence TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS delete_intents(id TEXT PRIMARY KEY, snapshot_id TEXT NOT NULL,
 observed_refs INTEGER NOT NULL, status TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS promises(id TEXT PRIMARY KEY, snapshot_id TEXT NOT NULL,
 version INTEGER NOT NULL, issued_at INTEGER NOT NULL, expires_at INTEGER NOT NULL,
 state TEXT NOT NULL, chain_digest TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS promise_debts(promise_id TEXT NOT NULL, ancestor_id TEXT NOT NULL,
 expires_at INTEGER NOT NULL, PRIMARY KEY(promise_id,ancestor_id));
CREATE TABLE IF NOT EXISTS exercises(id TEXT PRIMARY KEY,promise_id TEXT NOT NULL,
 at_time INTEGER NOT NULL,status TEXT NOT NULL,evidence TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS interpreters(interpreter TEXT PRIMARY KEY, format TEXT NOT NULL,
 version INTEGER NOT NULL, state TEXT NOT NULL, registered_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS snapshot_contents(snapshot_id TEXT PRIMARY KEY, payload TEXT NOT NULL,
 encoding_id TEXT NOT NULL, format TEXT NOT NULL, interpreter TEXT NOT NULL,
 interpreter_version INTEGER NOT NULL, logical_digest TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS converted_contents(snapshot_id TEXT NOT NULL, payload TEXT NOT NULL,
 encoding_id TEXT NOT NULL, format TEXT NOT NULL, interpreter TEXT NOT NULL,
 interpreter_version INTEGER NOT NULL, source_encoding_id TEXT NOT NULL,
 source_interpreter TEXT NOT NULL, logical_digest TEXT NOT NULL, validated INTEGER NOT NULL,
 created_event TEXT NOT NULL, PRIMARY KEY(snapshot_id,encoding_id));
CREATE TABLE IF NOT EXISTS conversions(id TEXT PRIMARY KEY, target_interpreter TEXT NOT NULL,
 status TEXT NOT NULL, baseline_digest TEXT, created_event TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS conversion_nodes(conversion_id TEXT NOT NULL, snapshot_id TEXT NOT NULL,
 source_encoding_id TEXT NOT NULL, converted_encoding_id TEXT, status TEXT NOT NULL,
 PRIMARY KEY(conversion_id,snapshot_id));
"""

# Columns added after the first release; applied only when absent so existing
# ledgers keep opening without losing the original bytes or promises.
_MIGRATIONS = (
    ('promises', 'logical_digest',
     'ALTER TABLE promises ADD COLUMN logical_digest TEXT'),
)


def _migrate(con):
    for table, column, ddl in _MIGRATIONS:
        cols = {item['name'] for item in con.execute(f'PRAGMA table_info({table})')}
        if column not in cols:
            con.execute(ddl)

@contextmanager
def database(path):
    con=sqlite3.connect(path)
    con.row_factory=sqlite3.Row
    con.executescript(SCHEMA)
    _migrate(con)
    from .codec import FORMAT_LEGACY, FORMAT_SPARSE, interpreter_id_for
    # Interpreters shipped with the package.  Registration is durable inside
    # each ledger; tests may retire them or register a newer generation.
    con.execute('INSERT OR IGNORE INTO interpreters VALUES(?,?,?,?,?)',
                (interpreter_id_for(FORMAT_LEGACY,1),FORMAT_LEGACY,1,'active',0))
    con.execute('INSERT OR IGNORE INTO interpreters VALUES(?,?,?,?,?)',
                (interpreter_id_for(FORMAT_SPARSE,1),FORMAT_SPARSE,1,'active',0))
    try:
        yield con
        con.commit()
    except Exception:
        con.rollback()
        raise
    finally:
        con.close()

def row(con,sql,args=()):
    found=con.execute(sql,args).fetchone()
    return dict(found) if found else None

def rows(con,sql,args=()):
    return [dict(item) for item in con.execute(sql,args)]

def decision(con,object_id,surface,result,evidence):
    con.execute('INSERT INTO decisions(object_id,surface,result,evidence) VALUES(?,?,?,?)',
                (object_id,surface,result,json.dumps(evidence,sort_keys=True)))

def event(con,kind,payload,result):
    con.execute('INSERT INTO events VALUES(?,?,?,?,?,?)',
                (payload['event_id'],kind,payload['id'],payload['version'],json.dumps(payload,sort_keys=True),json.dumps(result,sort_keys=True)))

def prior(con,event_id):
    item=row(con,'SELECT payload,result FROM events WHERE id=?',(event_id,))
    return (json.loads(item['payload']),json.loads(item['result'])) if item else None
