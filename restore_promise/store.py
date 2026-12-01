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
-- Actual bytes served for a snapshot.  media_generation changes whenever the
-- medium is replaced, re-hosted or corrupted; access_count counts real reads.
CREATE TABLE IF NOT EXISTS content_mediums(snapshot_id TEXT PRIMARY KEY,
 media_generation INTEGER NOT NULL, content_hex TEXT NOT NULL, content_hash TEXT NOT NULL,
 byte_length INTEGER NOT NULL, access_count INTEGER NOT NULL);
-- A sealed read proof covering one ancestor, bound to the exact medium
-- generation and content identity it was read at.  Shared across promises
-- only when both still match.
CREATE TABLE IF NOT EXISTS ancestor_reads(id TEXT PRIMARY KEY, snapshot_id TEXT NOT NULL,
 media_generation INTEGER NOT NULL, content_hash TEXT NOT NULL, reads INTEGER NOT NULL,
 protocol TEXT NOT NULL, status TEXT NOT NULL, at_time INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS ancestor_read_segments(read_id TEXT NOT NULL, segment INTEGER NOT NULL,
 offset INTEGER NOT NULL, length INTEGER NOT NULL, sha256 TEXT NOT NULL, byte_hex TEXT NOT NULL,
 PRIMARY KEY(read_id,segment));
-- One exercise's complete, generation-consistent view of every ancestor.  The
-- view is bound to a promise id *and version*; a new version must create a new
-- view even if it reuses ancestor read proofs.
CREATE TABLE IF NOT EXISTS read_views(id TEXT PRIMARY KEY, promise_id TEXT NOT NULL,
 promise_version INTEGER NOT NULL, snapshot_id TEXT NOT NULL, protocol TEXT NOT NULL,
 generations TEXT NOT NULL, content_digest TEXT NOT NULL, status TEXT NOT NULL,
 reads INTEGER NOT NULL, at_time INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS view_reads(view_id TEXT NOT NULL, snapshot_id TEXT NOT NULL,
 read_id TEXT NOT NULL, PRIMARY KEY(view_id,snapshot_id));
"""

@contextmanager
def database(path):
    con=sqlite3.connect(path)
    con.row_factory=sqlite3.Row
    con.executescript(SCHEMA)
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
