//! Single-node persistence. RPC routing and session authority stay with Controller.
use anyhow::{Result, ensure};
use machine_fabric_core::{FabricState, PendingLeaseChange, PendingTaskChange, sha256_bytes};
use machine_fabric_schema::{Task, TaskPayloadRef, WorkspaceSession};
use rusqlite::{Connection, OpenFlags, params};
use std::{fs::File, path::Path};

pub(crate) struct LocalDb {
    db: Connection,
    sessions: Vec<WorkspaceSession>,
    header: String,
    _lock: File,
}

impl LocalDb {
    pub fn open(path: &Path) -> Result<(Self, FabricState)> {
        let lock = File::open(path)?;
        lock.try_lock()?;
        let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        db.execute_batch("PRAGMA synchronous=FULL; PRAGMA busy_timeout=5000;")?;
        ensure!(
            db.query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0))? == "wal",
            "expected WAL"
        );
        ensure!(
            db.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))? == 1,
            "unknown state schema"
        );
        let body: String =
            db.query_row("SELECT body FROM controller WHERE id=1", [], |r| r.get(0))?;
        let mut state: FabricState = serde_json::from_str(&body)?;
        ensure!(
            state.tasks.is_empty() && state.sessions.is_empty() && state.lease_fences.is_empty()
        );
        {
            let mut stmt = db.prepare("SELECT id,body FROM tasks ORDER BY rowid")?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                let task: Task = serde_json::from_str(row.get_ref(1)?.as_str()?)?;
                ensure!(
                    task.id == row.get_ref(0)?.as_str()?,
                    "task identity mismatch"
                );
                state.tasks.push(task);
            }
            let mut stmt = db.prepare("SELECT pos,body FROM sessions ORDER BY pos")?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                ensure!(state.sessions.len() == row.get::<_, usize>(0)?);
                state
                    .sessions
                    .push(serde_json::from_str(row.get_ref(1)?.as_str()?)?);
            }
            let mut stmt = db.prepare("SELECT resource,fence FROM fences")?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                state
                    .lease_fences
                    .insert(row.get(0)?, row.get_ref(1)?.as_str()?.parse()?);
            }
        }
        Ok((
            Self {
                db,
                sessions: state.sessions.clone(),
                header: body,
                _lock: lock,
            },
            state,
        ))
    }

    pub fn commit(
        &mut self,
        mut state: FabricState,
        tasks: &[PendingTaskChange],
        leases: &[PendingLeaseChange],
    ) -> Result<()> {
        let sessions = std::mem::take(&mut state.sessions);
        ensure!(state.tasks.is_empty() && state.lease_fences.is_empty());
        let tx = self.db.transaction()?;
        let body = serde_json::to_string(&state)?;
        if self.header != body {
            ensure!(tx.execute("UPDATE controller SET body=? WHERE id=1", [&body])? == 1);
        }
        for (pos, s) in sessions.iter().enumerate() {
            if self.sessions.get(pos) != Some(s) {
                ensure!(tx.execute("INSERT INTO sessions VALUES(?,?) ON CONFLICT(pos) DO UPDATE SET body=excluded.body",params![pos,serde_json::to_string(s)?])?==1);
            }
        }
        if sessions.len() < self.sessions.len() {
            tx.execute("DELETE FROM sessions WHERE pos>=?", [sessions.len()])?;
        }
        for change in leases {
            if let Some(fence) = change.fence {
                ensure!(tx.execute("INSERT INTO fences VALUES(?,?) ON CONFLICT(resource) DO UPDATE SET fence=excluded.fence",params![change.resource,fence.to_string()])?==1);
            }
        }
        for change in tasks {
            if let Some(task) = &change.task {
                ensure!(tx.execute("INSERT INTO tasks VALUES(?,?) ON CONFLICT(id) DO UPDATE SET body=excluded.body",params![change.id,serde_json::to_string(task)?])?==1);
            } else {
                tx.execute("DELETE FROM tasks WHERE id=?", [&change.id])?;
            }
        }
        tx.commit()?;
        self.header = body;
        self.sessions = sessions;
        Ok(())
    }
}

pub(crate) fn payload(path: &Path, reference: &TaskPayloadRef) -> Result<serde_json::Value> {
    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let data: Vec<u8> = db.query_row(
        "SELECT body FROM payloads WHERE digest=?",
        [&reference.digest[7..]],
        |r| r.get(0),
    )?;
    ensure!(
        data.len() as u64 == reference.bytes && sha256_bytes(&data) == reference.digest,
        "invalid payload"
    );
    Ok(serde_json::from_slice(&data)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Controller;
    use machine_fabric_protocol::Request;
    use serde_json::json;
    #[test]
    fn local_state_roundtrip_and_transaction_failure() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("state.sqlite");
        let db = Connection::open(&path).unwrap();
        db.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA user_version=1;
            CREATE TABLE controller(id INTEGER PRIMARY KEY,body TEXT);
            CREATE TABLE tasks(id TEXT PRIMARY KEY,body TEXT);
            CREATE TABLE sessions(pos INTEGER PRIMARY KEY,body TEXT);
            CREATE TABLE fences(resource TEXT PRIMARY KEY,fence TEXT);
            INSERT INTO controller VALUES(1,'{\"controllerId\":\"test\"}');",
        )
        .unwrap();
        assert!(Controller::open_local(&path, "other".into()).is_err());
        let node = Controller::open_local(&path, "test".into()).unwrap();
        assert!(Controller::open_local(&path, "test".into()).is_err());
        let create = json!({"apiVersion":"machine-fabric.dev/v1","metadata":{"id":"s","createdAt":1,"updatedAt":2},"objective":"test"});
        assert!(node.handle(Request::new("session.put", create)).ok);
        let args = json!({"workspaceSessionId":"s","executorId":"e","capability":"test","idempotencyKey":"1"});
        assert!(node.handle(Request::new("task.submit", args.clone())).ok);
        drop(node);
        let node = Controller::open_local(&path, "test".into()).unwrap();
        let r = node
            .handle(Request::new("task.submit", args))
            .result
            .unwrap();
        assert_eq!(r["reused"], true);
        assert_eq!(r["task"]["state"], "outcome-unknown");
        drop(node);
        let (mut store, mut state) = LocalDb::open(&path).unwrap();
        assert_eq!(state.sessions[0].objective, "test");
        state.tasks.clear();
        state.sessions[0].objective = "abort".into();
        state.controller_id = Some("abort".into());
        db.execute_batch(
            "CREATE TRIGGER fail BEFORE UPDATE ON sessions BEGIN SELECT RAISE(ABORT,'test'); END;",
        )
        .unwrap();
        assert!(store.commit(state, &[], &[]).is_err());
        drop(store);
        let (_, state) = LocalDb::open(&path).unwrap();
        assert_eq!(state.controller_id.as_deref(), Some("test"));
        assert_eq!(state.sessions[0].objective, "test");
    }
}
