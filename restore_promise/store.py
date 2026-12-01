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
-- 祖先债务索引：每个祖先一条带成员证明（链位置+链摘要）的期限结构。
-- 原始 promises 表与 release/renew 事件是事实来源，本表只是可局部重建的物化视图。
CREATE TABLE IF NOT EXISTS debt_index(promise_id TEXT NOT NULL, ancestor_id TEXT NOT NULL,
 position INTEGER NOT NULL, expires_at INTEGER NOT NULL, state TEXT NOT NULL,
 chain_digest TEXT NOT NULL, PRIMARY KEY(promise_id,ancestor_id));
CREATE TABLE IF NOT EXISTS debt_watermark(promise_id TEXT PRIMARY KEY, version INTEGER NOT NULL,
 state TEXT NOT NULL, expires_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS debt_coverage(delete_id TEXT PRIMARY KEY, snapshot_id TEXT NOT NULL,
 fingerprint TEXT NOT NULL, blocking TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS debt_stats(name TEXT PRIMARY KEY, value INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS idx_debt_index_ancestor ON debt_index(ancestor_id);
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
