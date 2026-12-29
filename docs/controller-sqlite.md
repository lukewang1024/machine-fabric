# Local controller SQLite storage (Linux)

Linux release archives include SQLite support. For source builds use `cargo build --release --locked --bin machine-fabric --features sqlite-local`.
This selects the normal RPC protocol and the shared change tracking for tasks
and lease fences. Use one local filesystem per controller.
The database contains controller metadata, sessions, leases and fence counters,
tasks, and imported payload bytes. Newly submitted values stay in their task row.
Do not share the database across nodes.

## Migration and recovery

1. Back up the old state, payloads and service definition. Quiesce all writers
   including automatic restart paths, and check for inflight work and handoffs.
   Run `python3 scripts/controller-sqlite.py import OLD.json NEW.sqlite` in an
   owner-only directory. OLD.json must have its adjacent task-payloads directory.
   The tool requires a fresh destination and verifies the round trip.
2. Fence the legacy state path and make the controller service run
   `machine-fabric --socket SOCKET controller serve-sqlite --database NEW.sqlite --id NODE`.
   Keep the same node ID and socket. A nonempty directory at the former JSON
   path causes the old file loader to fail. Verify the service PID, ping,
   status, historic task and live writes. Keep the old data offline.
3. Use the SQLite backup API for online backups. Never copy the main file
   alone while WAL is active. The service must restart on a failed commit
   to discard uncommitted memory. A second controller is excluded with a
   file lock, which does not protect against unrelated tools modifying the DB.
4. For rollback stop the service and check for other writers. Export with
   `python3 scripts/controller-sqlite.py export NEW.sqlite RESTORE/controller.json`
   into a fresh private directory. Restore that JSON and its validated
   task-payloads under the original state root before resuming the old binary.
   Keep the DB and WAL. Restoring only the pre-cutover snapshot loses newer work.

Executor state, external artifact files and logs are separate from this controller database.
