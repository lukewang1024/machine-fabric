"""Offline, exclusive import/export of a local machine-fabric controller."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import sqlite3

def payloads(state):
    for task in state["tasks"]:
        for key in ("inputRef", "outputRef"):
            ref = task.get(key)
            if ref:
                digest = ref["digest"].removeprefix("sha256:")
                if len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
                    raise ValueError("invalid digest")
                if ref["locator"] not in ("task-payloads/"+digest+".json", "task-payloads/sha256:"+digest+".json"):
                    raise ValueError("invalid locator")
                yield ref["locator"], digest, ref["bytes"]

def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)

def read(db):
    if db.execute("pragma integrity_check").fetchall() != [("ok",)] or db.execute("pragma user_version").fetchone() != (1,):
        raise ValueError("database integrity/version mismatch")
    state = json.loads(db.execute("select body from controller where id=1").fetchone()[0])
    state["tasks"] = [json.loads(r[0]) for r in db.execute("select body from tasks order by rowid")]
    state["sessions"] = [json.loads(r[0]) for r in db.execute("select body from sessions order by pos")]
    state["leaseFences"] = {k:int(v) for k,v in db.execute("select resource,fence from fences")}
    return state

def verified(data, digest, size):
    if len(data) != size or hashlib.sha256(data).hexdigest() != digest:
        raise ValueError("payload mismatch")
    json.loads(data)
    return data

def migrate(source, dest):
    state = json.loads(source.read_bytes())
    if not state["controllerId"] or any(t["state"] in ("queued","running") for t in state["tasks"]):
        raise ValueError("missing controller identity or unfinished tasks")
    if any((s.get("authority") or {}).get("pendingControllerId") for s in state["sessions"]):
        raise ValueError("pending session handoff")
    dest.touch(exist_ok=False,mode=0o600)
    db = sqlite3.connect(dest)
    with db:
        db.executescript("""
        PRAGMA journal_mode=WAL;
        PRAGMA synchronous=FULL;
        BEGIN IMMEDIATE;
        CREATE TABLE controller(id INTEGER PRIMARY KEY CHECK(id=1),body TEXT NOT NULL);
        CREATE TABLE tasks(id TEXT PRIMARY KEY NOT NULL,body TEXT NOT NULL);
        CREATE TABLE sessions(pos INTEGER PRIMARY KEY,body TEXT NOT NULL);
        CREATE TABLE fences(resource TEXT PRIMARY KEY NOT NULL,fence TEXT NOT NULL);
        CREATE TABLE payloads(digest TEXT PRIMARY KEY NOT NULL,body BLOB NOT NULL);
        PRAGMA user_version=1;
        """)
        head = dict(state,tasks=[],sessions=[],leaseFences={})
        db.execute("insert into controller values(1,?)",(encode(head),))
        db.executemany("insert into tasks values(?,?)",((t["id"],encode(t)) for t in state["tasks"]))
        db.executemany("insert into sessions values(?,?)",((i,encode(s)) for i,s in enumerate(state["sessions"])))
        db.executemany("insert into fences values(?,?)",((k,str(v)) for k,v in state["leaseFences"].items()))
        for name,digest,size in set(payloads(state)):
            data = verified((source.parent/name).read_bytes(),digest,size)
            db.execute("insert or ignore into payloads values(?,?)",(digest,data))
    if read(db)!=state:
        raise ValueError("round trip mismatch")
    for _,digest,size in set(payloads(state)):
        verified(db.execute("select body from payloads where digest=?",(digest,)).fetchone()[0],digest,size)
    db.execute("pragma wal_checkpoint(truncate)")
    db.close()
    return state

def export(source, dest):
    db = sqlite3.connect(source.resolve().as_uri()+"?mode=ro",uri=True)
    db.execute("begin")
    state = read(db)
    for name,digest,size in set(payloads(state)):
        target = dest.parent/name
        target.parent.mkdir(exist_ok=True,mode=0o700)
        if target.exists():
            verified(target.read_bytes(),digest,size)
        else:
            data = db.execute("select body from payloads where digest=?",(digest,)).fetchone()[0]
            with target.open("xb") as out:
                out.write(verified(data,digest,size))
                out.flush()
                os.fsync(out.fileno())
    with dest.open("x") as out:
        out.write(encode(state))
        out.flush()
        os.fsync(out.fileno())
    db.close()
    return state

if __name__ == "__main__":
    os.umask(0o077)
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=["import","export"])
    p.add_argument("source",type=Path)
    p.add_argument("destination",type=Path)
    a = p.parse_args()
    state = (migrate if a.action=="import" else export)(a.source,a.destination)
    print(a.action,len(state["tasks"]),"tasks",len(state["sessions"]),"sessions",len(state["leaseFences"]),"fences")
