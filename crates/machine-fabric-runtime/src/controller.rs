use machine_fabric_core::{
    FabricState, JsonStore, LeaseError, LeaseTable, TaskTable, now_ms, sha256_bytes,
};
use machine_fabric_protocol::{Request, Response, RpcError};
use machine_fabric_schema::{
    ActivationTransaction, AgentInstance, AgentState, Approval, ApprovalState, Artifact,
    ArtifactLocation, CapabilityDescriptor, ControllerPeer, Executor, ExecutorEndpoint, Generation,
    GenerationState, Handoff, HealthStatus, LeaseKind, Metadata, Provenance, SessionAuthority,
    SessionState, Task, TaskPayloadRef, TaskState, TransactionJournalEntry, TransactionState,
    TransactionStepState, WorkspaceSession,
};
use serde_json::{Value, json};
use std::cell::RefCell;
use std::collections::HashMap;
use std::fs;
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use uuid::Uuid;

use crate::telemetry::{event_fields, request_event};
use crate::transport::call_executor;

#[derive(Clone, Default)]
struct TraceContext {
    correlation_id: String,
    request_id: String,
}

thread_local! { static CURRENT_TRACE: RefCell<Option<TraceContext>> = const { RefCell::new(None) }; }

const TASK_PAYLOAD_INLINE_LIMIT: usize = 64 * 1024;
const TASK_LIST_DEFAULT_LIMIT: usize = 100;
const TASK_LIST_MAX_LIMIT: usize = 200;
const TASK_SUMMARY_TEXT_LIMIT: usize = 512;

fn unavailable_executor_probe(code: &str) -> Value {
    json!({
        "available": false,
        "status": "unreachable",
        "probe": {"status": "failed", "errorCode": code, "scope": "executor-route"},
    })
}

/// Report route failure without echoing transport commands, paths or error data.
fn executor_availability_result(
    endpoint: &ExecutorEndpoint,
    response: anyhow::Result<Response>,
) -> Value {
    match response {
        Ok(response) if response.ok => match response.result {
            Some(value) if value.is_object() && value["available"].is_boolean() => value,
            _ => unavailable_executor_probe("INVALID_AVAILABILITY_RESPONSE"),
        },
        Ok(response) => {
            let code = response.error.as_ref().map(|error| error.code.as_str());
            let code = code
                .filter(|code| {
                    !code.is_empty()
                        && code.len() <= 64
                        && code.bytes().next().is_some_and(|c| c.is_ascii_uppercase())
                        && code
                            .bytes()
                            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == b'_')
                })
                .unwrap_or("EXECUTOR_PROBE_FAILED");
            unavailable_executor_probe(code)
        }
        Err(error) => {
            let kind = error.chain().find_map(|cause| {
                cause
                    .downcast_ref::<std::io::Error>()
                    .map(std::io::Error::kind)
            });
            let code = match kind {
                Some(std::io::ErrorKind::NotFound)
                    if matches!(endpoint, ExecutorEndpoint::Local { .. }) =>
                {
                    "EXECUTOR_ENDPOINT_NOT_FOUND"
                }
                Some(
                    std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::AddrNotAvailable,
                ) => "EXECUTOR_ENDPOINT_UNAVAILABLE",
                Some(std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock) => {
                    "EXECUTOR_PROBE_TIMEOUT"
                }
                Some(
                    std::io::ErrorKind::UnexpectedEof
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
                    | std::io::ErrorKind::BrokenPipe,
                ) => "EXECUTOR_CONNECTION_CLOSED",
                _ if error.chain().any(|cause| cause.is::<serde_json::Error>()) => {
                    "INVALID_EXECUTOR_RESPONSE"
                }
                _ => "EXECUTOR_TRANSPORT_FAILED",
            };
            unavailable_executor_probe(code)
        }
    }
}

fn traced_request(action: impl Into<String>, params: Value) -> Request {
    let mut request = Request::new(action, params);
    CURRENT_TRACE.with(|current| {
        if let Some(trace) = current.borrow().as_ref() {
            request.correlation_id = Some(trace.correlation_id.clone());
            request.parent_request_id = Some(trace.request_id.clone());
        }
    });
    request
}

fn current_trace() -> (Option<String>, Option<String>) {
    CURRENT_TRACE.with(|current| {
        current
            .borrow()
            .as_ref()
            .map(|trace| {
                (
                    Some(trace.correlation_id.clone()),
                    Some(trace.request_id.clone()),
                )
            })
            .unwrap_or_default()
    })
}

fn transfer_event(stage: &str, fields: Value) {
    let (correlation_id, request_id) = current_trace();
    event_fields(
        "info",
        "artifact.transfer.stage",
        json!({"stage": stage, "correlationId": correlation_id, "requestId": request_id, "fields": fields}),
    );
}

fn transfer_error(mut error: RpcError, stage: &str, offset: u64, chunks: u64) -> RpcError {
    let original_details = std::mem::take(&mut error.details);
    error.details = json!({
        "stage": stage,
        "failureOffset": offset,
        "transferredBytes": offset,
        "chunks": chunks,
        "retryCount": 0,
        "cause": original_details,
    });
    transfer_event(
        "failed",
        json!({
            "stage": stage,
            "failureOffset": offset,
            "transferredBytes": offset,
            "chunks": chunks,
            "retryCount": 0,
            "errorCode": error.code,
            "errorMessage": error.message,
        }),
    );
    error
}

pub struct Controller {
    #[cfg(feature = "sqlite-local")]
    local: Option<Mutex<crate::local_sqlite::LocalDb>>,
    id: String,
    store: JsonStore,
    state: Mutex<FabricState>,
    leases: Mutex<LeaseTable>,
    tasks: Mutex<TaskTable>,
    session_gates: Mutex<HashMap<String, Arc<Mutex<()>>>>,
    persist_lock: Mutex<()>,
}

impl Controller {
    pub fn open(store: JsonStore) -> Result<Self, machine_fabric_core::StoreError> {
        Self::open_with_id(store, None)
    }

    pub fn open_with_id(
        store: JsonStore,
        configured_id: Option<String>,
    ) -> Result<Self, machine_fabric_core::StoreError> {
        let mut state = store.load()?;
        if let (Some(stored), Some(configured)) = (&state.controller_id, &configured_id)
            && stored != configured
        {
            return Err(
                machine_fabric_core::StoreError::ControllerIdentityMismatch {
                    stored: stored.clone(),
                    configured: configured.clone(),
                },
            );
        }
        let id = configured_id
            .or_else(|| state.controller_id.clone())
            .unwrap_or_else(|| format!("controller_{}", Uuid::new_v4().simple()));
        let mut identity_changed = state.controller_id.as_deref() != Some(&id);
        state.controller_id = Some(id.clone());
        for session in &mut state.sessions {
            if session.authority.is_none() {
                session.authority = Some(SessionAuthority {
                    controller_id: id.clone(),
                    epoch: 1,
                    pending_controller_id: None,
                });
                identity_changed = true;
            }
        }
        // Validate and convert deployed markers before any compaction or state write.
        // Keep only references resident; at most one sidecar is decoded at a time.
        let migrated =
            migrate_deployed_task_payloads(&store, &mut state.tasks).map_err(|error| {
                machine_fabric_core::StoreError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("{}: {}", error.code, error.message),
                ))
            })?;
        let compacted = compact_persisted_evidence(&mut state);
        let mut leases =
            LeaseTable::from_snapshot(state.leases.clone(), state.lease_fences.clone());
        let reaped = leases.reap_expired();
        let mut tasks = TaskTable::from_tasks(std::mem::take(&mut state.tasks));
        let recovered = tasks.recover_orphans();
        if migrated || identity_changed || compacted || !reaped.is_empty() || !recovered.is_empty()
        {
            state.leases = leases.snapshot();
            state.lease_fences = leases.fence_snapshot();
            state.tasks = tasks.snapshot();
            store.save(&state)?;
        }
        // TaskTable is the single resident owner of task history.  FabricState
        // keeps the field empty between commits so opening a large legacy state
        // does not retain a second in-memory copy.
        state.tasks.clear();
        Ok(Self {
            #[cfg(feature = "sqlite-local")]
            local: None,
            id,
            leases: Mutex::new(leases),
            tasks: Mutex::new(tasks),
            session_gates: Mutex::new(HashMap::new()),
            persist_lock: Mutex::new(()),
            state: Mutex::new(state),
            store,
        })
    }

    #[cfg(feature = "sqlite-local")]
    pub fn open_local(path: &std::path::Path, id: String) -> anyhow::Result<Self> {
        anyhow::ensure!(path.extension().is_some_and(|v| v == "sqlite") && !id.is_empty());
        let (db, mut state) = crate::local_sqlite::LocalDb::open(path)?;
        anyhow::ensure!(
            state.controller_id.as_ref() == Some(&id),
            "controller identity mismatch"
        );
        let mut leases = LeaseTable::from_snapshot(
            std::mem::take(&mut state.leases),
            std::mem::take(&mut state.lease_fences),
        );
        let mut tasks = TaskTable::from_tasks(std::mem::take(&mut state.tasks));
        let expired = leases.reap_expired();
        let recovered = tasks.recover_orphans();
        let controller = Self {
            local: Some(Mutex::new(db)),
            id,
            store: JsonStore::new(path),
            state: Mutex::new(state),
            leases: Mutex::new(leases),
            tasks: Mutex::new(tasks),
            session_gates: Mutex::new(HashMap::new()),
            persist_lock: Mutex::new(()),
        };
        if !expired.is_empty() || !recovered.is_empty() {
            controller
                .persist()
                .map_err(|e| anyhow::anyhow!("{}", e.message))?;
        }
        Ok(controller)
    }

    pub fn handle(&self, request: Request) -> Response {
        let correlation_id = request
            .correlation_id
            .clone()
            .unwrap_or_else(|| request.request_id.clone());
        let previous = CURRENT_TRACE.with(|current| {
            current.replace(Some(TraceContext {
                correlation_id,
                request_id: request.request_id.clone(),
            }))
        });
        let started = Instant::now();
        request_event("info", "request.started", &request, json!({}));
        let finish_fields = json!({
            "requestId": request.request_id.clone(),
            "correlationId": request.correlation_id.as_deref().unwrap_or(&request.request_id),
            "parentRequestId": request.parent_request_id.clone(),
            "action": request.action.clone(),
        });
        let session_gate = self
            .session_id_for_action(&request.action, &request.params)
            .map(|session_id| self.session_gate(&session_id));
        let _session_guard = session_gate
            .as_ref()
            .map(|gate| gate.lock().expect("session gate"));
        let reaped = self.leases.lock().expect("lease lock").reap_expired();
        let result = if reaped.is_empty() {
            self.dispatch(&request.action, request.params)
        } else {
            self.persist()
                .and_then(|()| self.dispatch(&request.action, request.params))
        };
        let response = match result {
            Ok(value) => Response::success(request.request_id.clone(), value),
            Err(error) => Response::failure(request.request_id.clone(), error),
        };
        event_fields(
            if response.ok { "info" } else { "error" },
            "request.finished",
            json!({"request": finish_fields, "ok": response.ok, "durationMs": started.elapsed().as_millis()}),
        );
        CURRENT_TRACE.with(|current| {
            current.replace(previous);
        });
        response
    }

    fn dispatch(&self, action: &str, params: Value) -> Result<Value, RpcError> {
        if action.starts_with("desktop.") {
            let executor_id = required_str(&params, "executorId")?.to_owned();
            return self.call_registered_executor(&executor_id, action, params);
        }
        if let Some(routed) = self.route_session_action(action, &params)? {
            return Ok(routed);
        }
        match action {
            "ping" => Ok(json!({
                "controller": {"id": self.id, "status": "ready", "runtimeVersion": env!("CARGO_PKG_VERSION"), "pid": std::process::id()},
            })),
            "fabric.context" => {
                let requested_executor = params.get("executorId").and_then(Value::as_str);
                let requested_capability = params.get("capability").and_then(Value::as_str);
                let resources = params
                    .get("resources")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let executors = self.state.lock().expect("state lock").executors.clone();
                let mut nodes = Vec::new();
                for executor in executors {
                    if requested_executor.is_some_and(|id| id != executor.metadata.id) {
                        continue;
                    }
                    let capabilities: Vec<Value> = executor
                        .capabilities
                        .iter()
                        .filter(|capability| {
                            requested_capability.is_none_or(|name| name == capability.name)
                        })
                        .map(|capability| {
                            if requested_capability.is_some() {
                                json!({
                                    "name": capability.name,
                                    "effect": capability.effect,
                                    "requiredExecutorFeatures": capability.required_executor_features,
                                    "locks": capability.locks,
                                    "timeoutMs": capability.timeout_ms,
                                })
                            } else {
                                json!(capability.name)
                            }
                        })
                        .collect();
                    if requested_capability.is_some() && capabilities.is_empty() {
                        continue;
                    }
                    let availability = executor_availability_result(
                        &executor.endpoint,
                        call_executor(
                            &executor.endpoint,
                            &traced_request("availability", json!({"resources": resources})),
                        ),
                    );
                    let observed_health = if availability["status"] == "unreachable" {
                        HealthStatus::Offline
                    } else {
                        executor.health.clone()
                    };
                    nodes.push(json!({
                        "executorId": executor.metadata.id,
                        "health": observed_health,
                        "registeredHealth": executor.health,
                        "availability": availability,
                        "capabilityCount": executor.capabilities.len(),
                        "capabilities": capabilities,
                    }));
                }
                Ok(json!({
                    "controllerId": self.id,
                    "taskOwnership": "this Controller owns tasks submitted by its local Agent",
                    "executionAuthority": "each target Executor owns node-local resource admission and queue state",
                    "executors": nodes,
                }))
            }
            "capability.describe" => {
                let executor_id = required_str(&params, "executorId")?;
                let capability_name = required_str(&params, "capability")?;
                let state = self.state.lock().expect("state lock");
                let executor = state
                    .executors
                    .iter()
                    .find(|executor| executor.metadata.id == executor_id)
                    .ok_or_else(|| {
                        RpcError::new(
                            "EXECUTOR_NOT_FOUND",
                            format!("unknown executor: {executor_id}"),
                        )
                    })?;
                let capability = executor
                    .capabilities
                    .iter()
                    .find(|capability| capability.name == capability_name)
                    .ok_or_else(|| {
                        RpcError::new(
                            "CAPABILITY_NOT_FOUND",
                            format!("executor {executor_id} does not provide {capability_name}"),
                        )
                    })?;
                Ok(serde_json::to_value(capability).expect("capability serializes"))
            }
            "status" => {
                let (mut controllers, mut executors) = {
                    let state = self.state.lock().expect("state lock");
                    (state.controllers.clone(), state.executors.clone())
                };
                refresh_local_endpoint_health(&mut controllers, &mut executors);
                let task_table = self.tasks.lock().expect("task lock");
                let tasks =
                    bounded_task_page_from_table(&task_table, None, TASK_LIST_DEFAULT_LIMIT, 0);
                Ok(json!({
                    "controller": {"id": self.id, "status": "ready", "runtimeVersion": env!("CARGO_PKG_VERSION"), "pid": std::process::id()},
                    "controllers": controllers,
                    "executors": executors,
                    "leases": self.leases.lock().expect("lease lock").snapshot(),
                    "tasks": tasks,
                }))
            }
            "executor.list" => Ok(serde_json::to_value(
                &self.state.lock().expect("state lock").executors,
            )
            .expect("executors serialize")),
            "controller.list" => Ok(serde_json::to_value(
                &self.state.lock().expect("state lock").controllers,
            )
            .expect("controllers serialize")),
            "executor.unregister" => {
                let id = required_str(&params, "executorId")?;
                let mut state = self.state.lock().expect("state lock");
                let before = state.executors.len();
                state
                    .executors
                    .retain(|executor| executor.metadata.id != id);
                let removed = state.executors.len() != before;
                drop(state);
                if removed {
                    self.persist()?;
                }
                Ok(json!({"executorId": id, "removed": removed}))
            }
            "controller.unregister" => {
                let id = required_str(&params, "controllerId")?;
                if id == self.id {
                    return Err(RpcError::new(
                        "CONTROLLER_SELF_UNREGISTER",
                        "a Controller cannot unregister itself",
                    ));
                }
                let mut state = self.state.lock().expect("state lock");
                let before = state.controllers.len();
                state
                    .controllers
                    .retain(|controller| controller.metadata.id != id);
                let removed = state.controllers.len() != before;
                drop(state);
                if removed {
                    self.persist()?;
                }
                Ok(json!({"controllerId": id, "removed": removed}))
            }
            "controller.register" => {
                let id = required_str(&params, "controllerId")?.to_owned();
                let endpoint: ExecutorEndpoint = serde_json::from_value(
                    params
                        .get("endpoint")
                        .cloned()
                        .ok_or_else(|| RpcError::new("INVALID_PARAMS", "endpoint is required"))?,
                )
                .map_err(|error| RpcError::new("INVALID_PARAMS", error.to_string()))?;
                let response = call_executor(&endpoint, &traced_request("ping", Value::Null))
                    .map_err(|error| {
                        let mut rpc = RpcError::new("CONTROLLER_UNAVAILABLE", error.to_string());
                        rpc.retryable = true;
                        rpc
                    })?;
                if !response.ok {
                    return Err(response.error.unwrap_or_else(|| {
                        RpcError::new("CONTROLLER_FAILED", "controller failed")
                    }));
                }
                let status = response.result.unwrap_or(Value::Null);
                let actual_id = status
                    .get("controller")
                    .and_then(|controller| controller.get("id"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        RpcError::new(
                            "CONTROLLER_INVALID",
                            "controller status did not report an identity",
                        )
                    })?;
                if actual_id != id {
                    return Err(RpcError::new(
                        "CONTROLLER_IDENTITY_MISMATCH",
                        format!("endpoint reported Controller {actual_id}, expected {id}"),
                    ));
                }
                let now = now_ms();
                let controller = ControllerPeer {
                    api_version: "machine-fabric.dev/v1".to_owned(),
                    metadata: Metadata {
                        id: id.clone(),
                        labels: Default::default(),
                        created_at: now,
                        updated_at: now,
                    },
                    endpoint,
                    health: HealthStatus::Ready,
                };
                let mut state = self.state.lock().expect("state lock");
                upsert_by(&mut state.controllers, controller.clone(), |existing| {
                    existing.metadata.id == id
                });
                drop(state);
                self.persist()?;
                Ok(serde_json::to_value(controller).expect("controller serializes"))
            }
            "controller.call" => {
                let id = required_str(&params, "controllerId")?;
                let controller = self
                    .state
                    .lock()
                    .expect("state lock")
                    .controllers
                    .iter()
                    .find(|controller| controller.metadata.id == id)
                    .cloned()
                    .ok_or_else(|| {
                        RpcError::new("CONTROLLER_NOT_FOUND", format!("unknown controller: {id}"))
                    })?;
                let nested = traced_request(
                    required_str(&params, "action")?,
                    params.get("params").cloned().unwrap_or(Value::Null),
                );
                let response = call_executor(&controller.endpoint, &nested).map_err(|error| {
                    let mut rpc = RpcError::new("CONTROLLER_UNAVAILABLE", error.to_string());
                    rpc.retryable = true;
                    rpc
                })?;
                if response.ok {
                    Ok(response.result.unwrap_or(Value::Null))
                } else {
                    Err(response
                        .error
                        .unwrap_or_else(|| RpcError::new("CONTROLLER_FAILED", "controller failed")))
                }
            }
            "doctor" => {
                let executors = self.state.lock().expect("state lock").executors.clone();
                let checks: Vec<Value> = executors
                    .iter()
                    .map(|executor| {
                        match call_executor(
                            &executor.endpoint,
                            &traced_request("status", Value::Null),
                        ) {
                            Ok(response) if response.ok => json!({
                                "executorId": executor.metadata.id,
                                "status": "ready",
                                "capabilities": executor.capabilities.len()
                            }),
                            Ok(response) => json!({
                                "executorId": executor.metadata.id,
                                "status": "failed",
                                "error": response.error
                            }),
                            Err(error) => json!({
                                "executorId": executor.metadata.id,
                                "status": "offline",
                                "error": error.to_string()
                            }),
                        }
                    })
                    .collect();
                let healthy = checks.iter().all(|check| check["status"] == "ready");
                Ok(json!({
                    "healthy": healthy,
                    "controller": {"id": self.id, "status": "ready", "runtimeVersion": env!("CARGO_PKG_VERSION"), "pid": std::process::id()},
                    "checks": checks
                }))
            }
            "dashboard.snapshot" => {
                let state = self.state.lock().expect("state lock").clone();
                Ok(json!({
                    "generatedAt": now_ms(),
                    "controller": {"id": self.id, "status": "ready", "runtimeVersion": env!("CARGO_PKG_VERSION"), "pid": std::process::id()},
                    "controllers": state.controllers,
                    "sessions": state.sessions,
                    "executors": state.executors,
                    "leases": self.leases.lock().expect("lease lock").snapshot(),
                    "tasks": self.tasks.lock().expect("task lock").snapshot(),
                    "artifacts": state.artifacts,
                    "generations": state.generations,
                    "transactions": state.transactions,
                    "agents": state.agents,
                    "handoffs": state.handoffs
                }))
            }
            "session.put" => {
                let mut session: WorkspaceSession = serde_json::from_value(params)
                    .map_err(|error| RpcError::new("INVALID_PARAMS", error.to_string()))?;
                match &session.authority {
                    None => {
                        session.authority = Some(SessionAuthority {
                            controller_id: self.id.clone(),
                            epoch: 1,
                            pending_controller_id: None,
                        });
                    }
                    Some(authority) if authority.controller_id == self.id => {
                        let existing = self
                            .state
                            .lock()
                            .expect("state lock")
                            .sessions
                            .iter()
                            .find(|existing| existing.metadata.id == session.metadata.id)
                            .and_then(|existing| existing.authority.as_ref())
                            .cloned();
                        if existing.as_ref() != Some(authority) {
                            return Err(RpcError::new(
                                "INVALID_AUTHORITY",
                                "session authority can only change through handoff",
                            ));
                        }
                    }
                    Some(authority) => {
                        return Err(RpcError::new(
                            "NOT_SESSION_AUTHORITY",
                            format!(
                                "session {} is owned by controller {}",
                                session.metadata.id, authority.controller_id
                            ),
                        ));
                    }
                }
                let mut state = self.state.lock().expect("state lock");
                upsert_by(&mut state.sessions, session.clone(), |item| {
                    item.metadata.id == session.metadata.id
                });
                drop(state);
                self.persist()?;
                Ok(serde_json::to_value(session).expect("session serializes"))
            }
            "session.accept-handoff" => {
                let session: WorkspaceSession = serde_json::from_value(
                    params
                        .get("session")
                        .cloned()
                        .ok_or_else(|| RpcError::new("INVALID_PARAMS", "session is required"))?,
                )
                .map_err(|error| RpcError::new("INVALID_PARAMS", error.to_string()))?;
                let authority = session.authority.as_ref().ok_or_else(|| {
                    RpcError::new("INVALID_AUTHORITY", "handoff has no session authority")
                })?;
                if authority.controller_id != self.id {
                    return Err(RpcError::new(
                        "INVALID_AUTHORITY",
                        "handoff target does not match this controller",
                    ));
                }
                let mut state = self.state.lock().expect("state lock");
                if let Some(existing) = state
                    .sessions
                    .iter()
                    .find(|existing| existing.metadata.id == session.metadata.id)
                {
                    if existing.authority.as_ref() == Some(authority) {
                        return Ok(serde_json::to_value(existing).expect("session serializes"));
                    }
                    if existing
                        .authority
                        .as_ref()
                        .is_some_and(|current| current.epoch >= authority.epoch)
                    {
                        return Err(RpcError::new(
                            "STALE_AUTHORITY_EPOCH",
                            "handoff epoch must increase",
                        ));
                    }
                }
                #[cfg(feature = "sqlite-local")]
                let local = self.local.is_some();
                #[cfg(not(feature = "sqlite-local"))]
                let local = false;
                #[cfg(feature = "sqlite-local")]
                if self.local.is_some() {
                    let tasks = optional_array::<Task>(&params, "tasks")?;
                    if tasks.iter().any(|t| {
                        t.workspace_session_id != session.metadata.id
                            || t.input_ref.is_some()
                            || t.output_ref.is_some()
                    }) {
                        return Err(RpcError::new(
                            "TASK_IMPORT_FAILED",
                            "require session-scoped inline tasks",
                        ));
                    }
                    optional_array::<Artifact>(&params, "artifacts")?;
                    optional_array::<Generation>(&params, "generations")?;
                    optional_array::<ActivationTransaction>(&params, "transactions")?;
                    optional_array::<AgentInstance>(&params, "agents")?;
                    optional_array::<Handoff>(&params, "handoffs")?;
                    self.tasks
                        .lock()
                        .expect("task lock")
                        .merge_imported(tasks)
                        .map_err(|e| RpcError::new("TASK_IMPORT_FAILED", e))?;
                }
                upsert_by(&mut state.sessions, session.clone(), |existing| {
                    existing.metadata.id == session.metadata.id
                });
                if !local {
                    for task in optional_array::<Task>(&params, "tasks")? {
                        let id = task.id.clone();
                        upsert_by(&mut state.tasks, task, |existing| existing.id == id);
                    }
                }
                for artifact in optional_array::<Artifact>(&params, "artifacts")? {
                    let digest = artifact.digest.clone();
                    upsert_by(&mut state.artifacts, artifact, |existing| {
                        existing.digest == digest
                    });
                }
                for generation in optional_array::<Generation>(&params, "generations")? {
                    let id = generation.id.clone();
                    upsert_by(&mut state.generations, generation, |existing| {
                        existing.id == id
                    });
                }
                for transaction in optional_array::<ActivationTransaction>(&params, "transactions")?
                {
                    let id = transaction.id.clone();
                    upsert_by(&mut state.transactions, transaction, |existing| {
                        existing.id == id
                    });
                }
                for agent in optional_array::<AgentInstance>(&params, "agents")? {
                    let id = agent.id.clone();
                    upsert_by(&mut state.agents, agent, |existing| existing.id == id);
                }
                for handoff in optional_array::<Handoff>(&params, "handoffs")? {
                    let id = handoff.id.clone();
                    upsert_by(&mut state.handoffs, handoff, |existing| existing.id == id);
                }
                if !local {
                    *self.tasks.lock().expect("task lock") =
                        TaskTable::from_tasks(std::mem::take(&mut state.tasks));
                }
                drop(state);
                self.persist()?;
                Ok(serde_json::to_value(session).expect("session serializes"))
            }
            "session.handoff" => {
                let session_id = required_str(&params, "sessionId")?;
                let target_id = required_str(&params, "targetControllerId")?;
                let target = self
                    .state
                    .lock()
                    .expect("state lock")
                    .controllers
                    .iter()
                    .find(|controller| controller.metadata.id == target_id)
                    .cloned()
                    .ok_or_else(|| {
                        RpcError::new("CONTROLLER_NOT_FOUND", "target not registered")
                    })?;
                if self
                    .tasks
                    .lock()
                    .expect("task lock")
                    .snapshot()
                    .iter()
                    .any(|task| {
                        task.workspace_session_id == session_id
                            && !matches!(
                                task.state,
                                TaskState::Succeeded
                                    | TaskState::Failed
                                    | TaskState::Cancelled
                                    | TaskState::TimedOut
                                    | TaskState::OutcomeUnknown
                            )
                    })
                {
                    return Err(RpcError::new(
                        "SESSION_NOT_QUIESCENT",
                        "session has queued or running tasks",
                    ));
                }
                let mut session = self
                    .state
                    .lock()
                    .expect("state lock")
                    .sessions
                    .iter()
                    .find(|session| session.metadata.id == session_id)
                    .cloned()
                    .ok_or_else(|| RpcError::new("SESSION_NOT_FOUND", "session not found"))?;
                let current = session.authority.clone().ok_or_else(|| {
                    RpcError::new("INVALID_AUTHORITY", "session has no authority")
                })?;
                if current.controller_id != self.id {
                    return Err(RpcError::new(
                        "NOT_SESSION_AUTHORITY",
                        format!("session is owned by {}", current.controller_id),
                    ));
                }
                if current
                    .pending_controller_id
                    .as_deref()
                    .is_some_and(|pending| pending != target_id)
                {
                    return Err(RpcError::new(
                        "HANDOFF_IN_PROGRESS",
                        format!(
                            "handoff is already pending to {:?}",
                            current.pending_controller_id
                        ),
                    ));
                }
                if current.pending_controller_id.is_none() {
                    session.authority = Some(SessionAuthority {
                        controller_id: self.id.clone(),
                        epoch: current.epoch,
                        pending_controller_id: Some(target_id.to_owned()),
                    });
                    let mut state = self.state.lock().expect("state lock");
                    upsert_by(&mut state.sessions, session.clone(), |existing| {
                        existing.metadata.id == session.metadata.id
                    });
                    drop(state);
                    self.persist()?;
                }
                session.authority = Some(SessionAuthority {
                    controller_id: target_id.to_owned(),
                    epoch: current.epoch.saturating_add(1),
                    pending_controller_id: None,
                });
                session.metadata.updated_at = now_ms();
                let bundle = self.session_bundle(&session)?;
                let response = call_executor(
                    &target.endpoint,
                    &traced_request("session.accept-handoff", bundle),
                )
                .map_err(|error| RpcError::new("CONTROLLER_UNAVAILABLE", error.to_string()))?;
                if !response.ok {
                    return Err(response.error.unwrap_or_else(|| {
                        RpcError::new("HANDOFF_REJECTED", "target rejected session handoff")
                    }));
                }
                let mut state = self.state.lock().expect("state lock");
                upsert_by(&mut state.sessions, session.clone(), |existing| {
                    existing.metadata.id == session.metadata.id
                });
                drop(state);
                self.persist()?;
                Ok(serde_json::to_value(session).expect("session serializes"))
            }
            "session.get" => {
                let id = required_str(&params, "sessionId")?;
                let state = self.state.lock().expect("state lock");
                let value = state
                    .sessions
                    .iter()
                    .find(|item| item.metadata.id == id)
                    .ok_or_else(|| {
                        RpcError::new("SESSION_NOT_FOUND", format!("unknown session: {id}"))
                    })?;
                Ok(serde_json::to_value(value).expect("session serializes"))
            }
            "session.list" => Ok(serde_json::to_value(
                &self.state.lock().expect("state lock").sessions,
            )
            .expect("sessions serialize")),
            "session.transition" => {
                let id = required_str(&params, "sessionId")?;
                let session_state: SessionState = serde_json::from_value(
                    params
                        .get("state")
                        .cloned()
                        .ok_or_else(|| RpcError::new("INVALID_PARAMS", "state is required"))?,
                )
                .map_err(|error| RpcError::new("INVALID_PARAMS", error.to_string()))?;
                let mut state = self.state.lock().expect("state lock");
                let session = state
                    .sessions
                    .iter_mut()
                    .find(|item| item.metadata.id == id)
                    .ok_or_else(|| {
                        RpcError::new("SESSION_NOT_FOUND", format!("unknown session: {id}"))
                    })?;
                session.state = session_state;
                session.metadata.updated_at = now_ms();
                let result = session.clone();
                drop(state);
                self.persist()?;
                Ok(serde_json::to_value(result).expect("session serializes"))
            }
            "artifact.put" => {
                let artifact: Artifact = serde_json::from_value(params)
                    .map_err(|error| RpcError::new("INVALID_PARAMS", error.to_string()))?;
                let mut state = self.state.lock().expect("state lock");
                upsert_by(&mut state.artifacts, artifact.clone(), |item| {
                    item.digest == artifact.digest
                });
                drop(state);
                self.persist()?;
                Ok(serde_json::to_value(artifact).expect("artifact serializes"))
            }
            "artifact.get" => {
                let digest = required_str(&params, "digest")?;
                let state = self.state.lock().expect("state lock");
                let value = state
                    .artifacts
                    .iter()
                    .find(|item| item.digest == digest)
                    .ok_or_else(|| {
                        RpcError::new("ARTIFACT_NOT_FOUND", format!("unknown artifact: {digest}"))
                    })?;
                Ok(serde_json::to_value(value).expect("artifact serializes"))
            }
            "artifact.list" => Ok(serde_json::to_value(
                &self.state.lock().expect("state lock").artifacts,
            )
            .expect("artifacts serialize")),
            "artifact.transfer" => self.relay_artifact(&params),
            "generation.put" => {
                let generation: Generation = serde_json::from_value(params)
                    .map_err(|error| RpcError::new("INVALID_PARAMS", error.to_string()))?;
                let mut state = self.state.lock().expect("state lock");
                if let Some(existing) = state
                    .generations
                    .iter()
                    .find(|item| item.id == generation.id)
                {
                    if existing.workspace_session_id != generation.workspace_session_id
                        || existing.root != generation.root
                        || existing.baseline.digest != generation.baseline.digest
                    {
                        return Err(RpcError::new(
                            "GENERATION_IDENTITY_CONFLICT",
                            "generation identity fields are immutable",
                        ));
                    }
                    if !generation_transition_allowed(&existing.state, &generation.state) {
                        return Err(RpcError::new(
                            "INVALID_GENERATION_STATE",
                            format!(
                                "invalid generation transition {:?} -> {:?}",
                                existing.state, generation.state
                            ),
                        ));
                    }
                }
                upsert_by(&mut state.generations, generation.clone(), |item| {
                    item.id == generation.id
                });
                drop(state);
                self.persist()?;
                Ok(serde_json::to_value(generation).expect("generation serializes"))
            }
            "generation.get" => {
                let id = required_str(&params, "generationId")?;
                let state = self.state.lock().expect("state lock");
                let value = state
                    .generations
                    .iter()
                    .find(|item| item.id == id)
                    .ok_or_else(|| {
                        RpcError::new("GENERATION_NOT_FOUND", format!("unknown generation: {id}"))
                    })?;
                Ok(serde_json::to_value(value).expect("generation serializes"))
            }
            "generation.list" => Ok(serde_json::to_value(
                &self.state.lock().expect("state lock").generations,
            )
            .expect("generations serialize")),
            "agent.put" => {
                let agent: AgentInstance = serde_json::from_value(params)
                    .map_err(|error| RpcError::new("INVALID_PARAMS", error.to_string()))?;
                let mut state = self.state.lock().expect("state lock");
                upsert_by(&mut state.agents, agent.clone(), |item| item.id == agent.id);
                drop(state);
                self.persist()?;
                Ok(serde_json::to_value(agent).expect("agent serializes"))
            }
            "agent.get" => {
                let id = required_str(&params, "agentId")?;
                let state = self.state.lock().expect("state lock");
                let value = state
                    .agents
                    .iter()
                    .find(|item| item.id == id)
                    .ok_or_else(|| {
                        RpcError::new("AGENT_NOT_FOUND", format!("unknown agent: {id}"))
                    })?;
                Ok(serde_json::to_value(value).expect("agent serializes"))
            }
            "agent.list" => Ok(serde_json::to_value(
                &self.state.lock().expect("state lock").agents,
            )
            .expect("agents serialize")),
            "agent.transition" => {
                let id = required_str(&params, "agentId")?;
                let agent_state: AgentState = serde_json::from_value(
                    params
                        .get("state")
                        .cloned()
                        .ok_or_else(|| RpcError::new("INVALID_PARAMS", "state is required"))?,
                )
                .map_err(|error| RpcError::new("INVALID_PARAMS", error.to_string()))?;
                let mut state = self.state.lock().expect("state lock");
                let agent = state
                    .agents
                    .iter_mut()
                    .find(|item| item.id == id)
                    .ok_or_else(|| {
                        RpcError::new("AGENT_NOT_FOUND", format!("unknown agent: {id}"))
                    })?;
                agent.state = agent_state;
                let result = agent.clone();
                drop(state);
                self.persist()?;
                Ok(serde_json::to_value(result).expect("agent serializes"))
            }
            "executor.put" => {
                let executor: Executor = serde_json::from_value(params)
                    .map_err(|error| RpcError::new("INVALID_PARAMS", error.to_string()))?;
                let mut state = self.state.lock().expect("state lock");
                if let Some(existing) = state
                    .executors
                    .iter_mut()
                    .find(|existing| existing.metadata.id == executor.metadata.id)
                {
                    *existing = executor.clone();
                } else {
                    state.executors.push(executor.clone());
                }
                drop(state);
                self.persist()?;
                Ok(serde_json::to_value(executor).expect("executor serializes"))
            }
            "executor.register" => {
                let id = required_str(&params, "executorId")?.to_owned();
                let endpoint: ExecutorEndpoint = serde_json::from_value(
                    params
                        .get("endpoint")
                        .cloned()
                        .ok_or_else(|| RpcError::new("INVALID_PARAMS", "endpoint is required"))?,
                )
                .map_err(|error| RpcError::new("INVALID_PARAMS", error.to_string()))?;
                let response = call_executor(&endpoint, &traced_request("status", Value::Null))
                    .map_err(|error| {
                        let mut rpc = RpcError::new("EXECUTOR_UNAVAILABLE", error.to_string());
                        rpc.retryable = true;
                        rpc
                    })?;
                if !response.ok {
                    return Err(response
                        .error
                        .unwrap_or_else(|| RpcError::new("EXECUTOR_FAILED", "executor failed")));
                }
                let status = response.result.unwrap_or(Value::Null);
                let actual_id = status
                    .get("executorId")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        RpcError::new(
                            "EXECUTOR_INVALID",
                            "executor status did not report an identity",
                        )
                    })?;
                if actual_id != id {
                    return Err(RpcError::new(
                        "EXECUTOR_IDENTITY_MISMATCH",
                        format!("endpoint reported Executor {actual_id}, expected {id}"),
                    ));
                }
                let capabilities: Vec<CapabilityDescriptor> = serde_json::from_value(
                    status
                        .get("capabilities")
                        .cloned()
                        .unwrap_or_else(|| json!([])),
                )
                .map_err(|error| RpcError::new("EXECUTOR_INVALID", error.to_string()))?;
                let allowed_roots: Vec<String> = serde_json::from_value(
                    status
                        .get("allowedRoots")
                        .cloned()
                        .unwrap_or_else(|| json!([])),
                )
                .map_err(|error| RpcError::new("EXECUTOR_INVALID", error.to_string()))?;
                let now = now_ms();
                let executor = Executor {
                    api_version: "machine-fabric.dev/v1".to_owned(),
                    metadata: Metadata {
                        id: id.clone(),
                        labels: Default::default(),
                        created_at: now,
                        updated_at: now,
                    },
                    endpoint,
                    capabilities,
                    allowed_roots,
                    health: HealthStatus::Ready,
                };
                let mut state = self.state.lock().expect("state lock");
                upsert_by(&mut state.executors, executor.clone(), |existing| {
                    existing.metadata.id == id
                });
                drop(state);
                self.persist()?;
                Ok(serde_json::to_value(executor).expect("executor serializes"))
            }
            "executor.remove" => {
                let id = required_str(&params, "executorId")?;
                let mut state = self.state.lock().expect("state lock");
                let before = state.executors.len();
                state
                    .executors
                    .retain(|executor| executor.metadata.id != id);
                if state.executors.len() == before {
                    return Err(RpcError::new(
                        "EXECUTOR_NOT_FOUND",
                        format!("unknown executor: {id}"),
                    ));
                }
                drop(state);
                self.persist()?;
                Ok(json!({"executorId": id, "removed": true}))
            }
            "executor.call" => {
                let id = required_str(&params, "executorId")?;
                let executor = self
                    .state
                    .lock()
                    .expect("state lock")
                    .executors
                    .iter()
                    .find(|executor| executor.metadata.id == id)
                    .cloned()
                    .ok_or_else(|| {
                        RpcError::new("EXECUTOR_NOT_FOUND", format!("unknown executor: {id}"))
                    })?;
                let nested_action = required_str(&params, "action")?;
                let mut nested_params = params.get("params").cloned().unwrap_or(Value::Null);
                let lease_params = params
                    .get("leases")
                    .and_then(Value::as_array)
                    .cloned()
                    .or_else(|| {
                        params.get("leaseResource").map(|resource| {
                            vec![json!({
                                "resource": resource,
                                "owner": params.get("owner"),
                                "token": params.get("token"),
                            })]
                        })
                    });
                if let Some(lease_params) = lease_params {
                    let leases = self.leases.lock().expect("lease lock");
                    let authorities = lease_params
                        .iter()
                        .map(|item| {
                            let lease = leases
                                .validate(
                                    required_str(item, "resource")?,
                                    required_str(item, "owner")?,
                                    required_str(item, "token")?,
                                )
                                .map_err(map_lease_error)?;
                            Ok(json!({
                                "controllerId": self.id,
                                "resource": lease.resource,
                                "fence": lease.fence,
                            }))
                        })
                        .collect::<Result<Vec<_>, RpcError>>()?;
                    nested_params["_authority"] = Value::Array(authorities);
                }
                let nested = traced_request(nested_action, nested_params);
                let response = call_executor(&executor.endpoint, &nested).map_err(|error| {
                    let mut rpc = RpcError::new("EXECUTOR_UNAVAILABLE", error.to_string());
                    rpc.retryable = true;
                    rpc
                })?;
                if response.ok {
                    Ok(response.result.unwrap_or(Value::Null))
                } else {
                    Err(response
                        .error
                        .unwrap_or_else(|| RpcError::new("EXECUTOR_FAILED", "executor failed")))
                }
            }
            "approval.request" => {
                let digest = required_str(&params, "digest")?.to_owned();
                let owner = required_str(&params, "owner")?.to_owned();
                let mut state = self.state.lock().expect("state lock");
                if let Some(existing) = state.approvals.iter().find(|approval| {
                    approval.digest == digest
                        && approval.owner == owner
                        && matches!(
                            approval.state,
                            ApprovalState::Pending | ApprovalState::Approved
                        )
                }) {
                    return Ok(serde_json::to_value(existing).expect("approval serializes"));
                }
                let approval = Approval {
                    id: format!("approval_{}", Uuid::new_v4().simple()),
                    digest,
                    owner,
                    reason: required_str(&params, "reason")?.to_owned(),
                    state: ApprovalState::Pending,
                    created_at: now_ms(),
                    approved_at: None,
                    consumed_at: None,
                    expires_at: None,
                };
                state.approvals.push(approval.clone());
                drop(state);
                self.persist()?;
                Ok(serde_json::to_value(approval).expect("approval serializes"))
            }
            "approval.list" => Ok(serde_json::to_value(
                &self.state.lock().expect("state lock").approvals,
            )
            .expect("approvals serialize")),
            "approval.approve" | "approval.revoke" => {
                let id = required_str(&params, "approvalId")?;
                let mut state = self.state.lock().expect("state lock");
                let approval = state
                    .approvals
                    .iter_mut()
                    .find(|approval| approval.id == id)
                    .ok_or_else(|| {
                        RpcError::new("APPROVAL_NOT_FOUND", format!("unknown approval: {id}"))
                    })?;
                if action == "approval.approve" {
                    if !matches!(approval.state, ApprovalState::Pending) {
                        return Err(RpcError::new(
                            "APPROVAL_NOT_PENDING",
                            "approval is not pending",
                        ));
                    }
                    let now = now_ms();
                    approval.state = ApprovalState::Approved;
                    approval.approved_at = Some(now);
                    approval.expires_at = Some(
                        now.saturating_add(
                            params
                                .get("ttlMs")
                                .and_then(Value::as_u64)
                                .unwrap_or(300_000),
                        ),
                    );
                } else {
                    approval.state = ApprovalState::Revoked;
                }
                let result = approval.clone();
                drop(state);
                self.persist()?;
                Ok(serde_json::to_value(result).expect("approval serializes"))
            }
            "capability.invoke" => {
                let executor_id = required_str(&params, "executorId")?;
                let capability_name = required_str(&params, "capability")?;
                let workspace_session_id = required_str(&params, "workspaceSessionId")?;
                let session_authority = self
                    .state
                    .lock()
                    .expect("state lock")
                    .sessions
                    .iter()
                    .find(|session| session.metadata.id == workspace_session_id)
                    .and_then(|session| session.authority.clone())
                    .ok_or_else(|| {
                        RpcError::new(
                            "SESSION_NOT_FOUND",
                            format!("unknown session: {workspace_session_id}"),
                        )
                    })?;
                if session_authority.controller_id != self.id {
                    return Err(RpcError::new(
                        "NOT_SESSION_AUTHORITY",
                        format!("session is owned by {}", session_authority.controller_id),
                    ));
                }
                let owner = required_str(&params, "owner")?;
                let idempotency_key = required_str(&params, "idempotencyKey")?;
                let mut input = params.get("input").cloned().unwrap_or_else(|| json!({}));
                let executor = self
                    .state
                    .lock()
                    .expect("state lock")
                    .executors
                    .iter()
                    .find(|executor| executor.metadata.id == executor_id)
                    .cloned()
                    .ok_or_else(|| {
                        RpcError::new(
                            "EXECUTOR_NOT_FOUND",
                            format!("unknown executor: {executor_id}"),
                        )
                    })?;
                let contract = executor
                    .capabilities
                    .iter()
                    .find(|capability| capability.name == capability_name)
                    .cloned()
                    .ok_or_else(|| {
                        RpcError::new(
                            "CAPABILITY_NOT_FOUND",
                            format!("executor does not provide {capability_name}"),
                        )
                    })?;
                if !matches!(contract.effect, machine_fabric_schema::Effect::ReadOnly) {
                    self.leases
                        .lock()
                        .expect("lease lock")
                        .validate(
                            &format!("workspace:{workspace_session_id}"),
                            owner,
                            required_str(&params, "driverToken")?,
                        )
                        .map_err(map_lease_error)?;
                }
                validate_schema(&contract.input_schema, &input, "input")?;
                if matches!(
                    capability_name,
                    "process.start" | "command.run" | "artifact.build" | "agent.start"
                ) && command_requires_approval(&input)
                {
                    let digest = command_digest(&input)?;
                    let approval_id = required_str(&params, "approvalId")?;
                    let mut state = self.state.lock().expect("state lock");
                    let approval = state
                        .approvals
                        .iter_mut()
                        .find(|approval| approval.id == approval_id)
                        .ok_or_else(|| RpcError::new("APPROVAL_NOT_FOUND", "approval not found"))?;
                    if approval.digest != digest
                        || approval.owner != owner
                        || !matches!(approval.state, ApprovalState::Approved)
                        || approval
                            .expires_at
                            .is_none_or(|expires| expires <= now_ms())
                    {
                        return Err(RpcError::new(
                            "APPROVAL_INVALID",
                            "approval does not authorize this exact command",
                        ));
                    }
                    approval.state = ApprovalState::Consumed;
                    approval.consumed_at = Some(now_ms());
                    input["approvalDigest"] = Value::String(digest);
                    drop(state);
                    self.persist()?;
                }
                let (correlation_id, request_id) = current_trace();
                let (task, reused) = self.tasks.lock().expect("task lock").submit_traced(
                    workspace_session_id,
                    executor_id,
                    capability_name,
                    input.clone(),
                    idempotency_key,
                    correlation_id,
                    request_id,
                );
                let task = if reused {
                    match task.state {
                        TaskState::Succeeded => {
                            let task = task_with_payload(&self.store, &task)?;
                            return Ok(
                                json!({"task": task, "reused": true, "result": task.output}),
                            );
                        }
                        TaskState::Failed | TaskState::TimedOut | TaskState::OutcomeUnknown
                            if task.attempt < contract.retry.max_attempts =>
                        {
                            let restored = task_with_payload(&self.store, &task)?;
                            if restored.input != input {
                                return Err(RpcError::new(
                                    "TASK_RETRY_INPUT_MISMATCH",
                                    "retry input differs from the original task",
                                ));
                            }
                            self.tasks
                                .lock()
                                .expect("task lock")
                                .retry_with_input(&task.id, restored.input)
                                .map_err(|error| {
                                    RpcError::new("INVALID_TASK_STATE", error.to_string())
                                })?
                        }
                        TaskState::Queued | TaskState::Running => {
                            return Err(RpcError::new(
                                "TASK_IN_PROGRESS",
                                format!("task {} is already in progress", task.id),
                            ));
                        }
                        _ => {
                            return Err(RpcError::new(
                                "TASK_RETRY_EXHAUSTED",
                                format!("task {} exhausted retry policy", task.id),
                            ));
                        }
                    }
                } else {
                    task
                };
                let task = self
                    .tasks
                    .lock()
                    .expect("task lock")
                    .transition(&task.id, TaskState::Running, None, None)
                    .map_err(|error| RpcError::new("INVALID_TASK_STATE", error.to_string()))?;
                if !matches!(contract.effect, machine_fabric_schema::Effect::ReadOnly) {
                    input["_workspaceSessionId"] = Value::String(workspace_session_id.to_owned());
                }
                let response = call_executor(
                    &executor.endpoint,
                    &traced_request(capability_name, input.clone()),
                );
                match response {
                    Ok(response) if response.ok => {
                        let mut result = response.result.unwrap_or(Value::Null);
                        if capability_name == "process.start"
                            && input.get("waitReady").and_then(Value::as_bool) == Some(true)
                        {
                            match wait_for_process_readiness(&executor.endpoint, &input, result) {
                                Ok(ready) => result = ready,
                                Err(error) => {
                                    let _ = self.tasks.lock().expect("task lock").transition(
                                        &task.id,
                                        TaskState::Failed,
                                        None,
                                        Some(machine_fabric_schema::TaskError {
                                            code: error.code.clone(),
                                            message: error.message.clone(),
                                            retryable: error.retryable,
                                            details: error.details.clone(),
                                        }),
                                    );
                                    self.persist()?;
                                    return Err(error);
                                }
                            }
                        }
                        if let Err(error) =
                            validate_schema(&contract.output_schema, &result, "output")
                        {
                            let _ = self.tasks.lock().expect("task lock").transition(
                                &task.id,
                                TaskState::Failed,
                                None,
                                Some(machine_fabric_schema::TaskError {
                                    code: error.code.clone(),
                                    message: error.message.clone(),
                                    retryable: false,
                                    details: error.details.clone(),
                                }),
                            );
                            self.persist()?;
                            return Err(error);
                        }
                        let retained_output = retained_task_output(capability_name, &result);
                        let task = self
                            .tasks
                            .lock()
                            .expect("task lock")
                            .transition(&task.id, TaskState::Succeeded, Some(retained_output), None)
                            .map_err(|error| {
                                RpcError::new("INVALID_TASK_STATE", error.to_string())
                            })?;
                        if let Some(artifact) = artifact_from_result(
                            capability_name,
                            &input,
                            &result,
                            workspace_session_id,
                            executor_id,
                            &task.id,
                        ) {
                            let mut state = self.state.lock().expect("state lock");
                            upsert_by(&mut state.artifacts, artifact.clone(), |existing| {
                                existing.digest == artifact.digest
                            });
                        }
                        if capability_name == "agent.start" {
                            let agent = AgentInstance {
                                id: required_str(&input, "agentId")?.to_owned(),
                                workspace_session_id: workspace_session_id.to_owned(),
                                executor_id: executor_id.to_owned(),
                                role: required_str(&input, "role")?.to_owned(),
                                provider: input
                                    .get("provider")
                                    .and_then(Value::as_str)
                                    .unwrap_or("process")
                                    .to_owned(),
                                state: AgentState::Running,
                                metadata: result.clone(),
                            };
                            let mut state = self.state.lock().expect("state lock");
                            upsert_by(&mut state.agents, agent.clone(), |existing| {
                                existing.id == agent.id
                            });
                        } else if capability_name == "agent.stop"
                            && let Some(agent) = self
                                .state
                                .lock()
                                .expect("state lock")
                                .agents
                                .iter_mut()
                                .find(|agent| {
                                    agent.id
                                        == input
                                            .get("agentId")
                                            .and_then(Value::as_str)
                                            .unwrap_or_default()
                                })
                        {
                            agent.state = AgentState::Stopped;
                            agent.metadata = result.clone();
                        }
                        self.persist()?;
                        Ok(json!({"task": task, "reused": false, "result": result}))
                    }
                    Ok(response) => {
                        let error = response
                            .error
                            .unwrap_or_else(|| RpcError::new("EXECUTOR_FAILED", "executor failed"));
                        let _ = self.tasks.lock().expect("task lock").transition(
                            &task.id,
                            TaskState::Failed,
                            None,
                            Some(machine_fabric_schema::TaskError {
                                code: error.code.clone(),
                                message: error.message.clone(),
                                retryable: error.retryable,
                                details: error.details.clone(),
                            }),
                        );
                        self.persist()?;
                        Err(error)
                    }
                    Err(error) => {
                        let rpc = RpcError::new("EXECUTOR_UNAVAILABLE", error.to_string());
                        let _ = self.tasks.lock().expect("task lock").transition(
                            &task.id,
                            TaskState::Failed,
                            None,
                            Some(machine_fabric_schema::TaskError {
                                code: rpc.code.clone(),
                                message: rpc.message.clone(),
                                retryable: true,
                                details: Value::Null,
                            }),
                        );
                        self.persist()?;
                        Err(rpc)
                    }
                }
            }
            "driver.status" | "lease.status" => {
                let resource = required_str(&params, "resource")?;
                Ok(
                    serde_json::to_value(self.leases.lock().expect("lease lock").get(resource))
                        .expect("lease serializes"),
                )
            }
            "driver.acquire" | "lease.acquire" => {
                let resource = required_str(&params, "resource")?;
                let owner = required_str(&params, "owner")?;
                let ttl_ms = params
                    .get("ttlMs")
                    .and_then(Value::as_u64)
                    .unwrap_or(300_000);
                let kind = if action.starts_with("driver") {
                    LeaseKind::Driver
                } else {
                    LeaseKind::Resource
                };
                let lease = self
                    .leases
                    .lock()
                    .expect("lease lock")
                    .acquire(kind, resource, owner, ttl_ms)
                    .map_err(map_lease_error)?;
                self.persist()?;
                Ok(serde_json::to_value(lease).expect("lease serializes"))
            }
            "driver.renew" | "lease.renew" => {
                let lease = self
                    .leases
                    .lock()
                    .expect("lease lock")
                    .renew(
                        required_str(&params, "resource")?,
                        required_str(&params, "owner")?,
                        required_str(&params, "token")?,
                        params
                            .get("ttlMs")
                            .and_then(Value::as_u64)
                            .unwrap_or(300_000),
                    )
                    .map_err(map_lease_error)?;
                self.persist()?;
                Ok(serde_json::to_value(lease).expect("lease serializes"))
            }
            "driver.handoff" => {
                let lease = self
                    .leases
                    .lock()
                    .expect("lease lock")
                    .handoff(
                        required_str(&params, "resource")?,
                        required_str(&params, "owner")?,
                        required_str(&params, "token")?,
                        required_str(&params, "target")?,
                    )
                    .map_err(map_lease_error)?;
                self.persist()?;
                Ok(serde_json::to_value(lease).expect("lease serializes"))
            }
            "driver.take" => {
                let resource = required_str(&params, "resource")?;
                let owner = required_str(&params, "owner")?;
                let ttl_ms = params
                    .get("ttlMs")
                    .and_then(Value::as_u64)
                    .unwrap_or(300_000);
                let mut leases = self.leases.lock().expect("lease lock");
                let lease = if leases.get(resource).is_some() {
                    leases.take_handoff(resource, owner, ttl_ms)
                } else {
                    leases.acquire(LeaseKind::Driver, resource, owner, ttl_ms)
                }
                .map_err(map_lease_error)?;
                drop(leases);
                self.persist()?;
                Ok(serde_json::to_value(lease).expect("lease serializes"))
            }
            "driver.release" | "lease.release" => {
                let lease = self
                    .leases
                    .lock()
                    .expect("lease lock")
                    .release(
                        required_str(&params, "resource")?,
                        required_str(&params, "owner")?,
                        required_str(&params, "token")?,
                    )
                    .map_err(map_lease_error)?;
                self.persist()?;
                Ok(serde_json::to_value(lease).expect("lease serializes"))
            }
            "task.submit" => {
                let (correlation_id, request_id) = current_trace();
                let (task, reused) = self.tasks.lock().expect("task lock").submit_traced(
                    required_str(&params, "workspaceSessionId")?,
                    required_str(&params, "executorId")?,
                    required_str(&params, "capability")?,
                    params.get("input").cloned().unwrap_or(Value::Null),
                    required_str(&params, "idempotencyKey")?,
                    correlation_id,
                    request_id,
                );
                self.persist()?;
                let task = task_with_payload(&self.store, &task)?;
                Ok(json!({"task": task, "reused": reused}))
            }
            "task.get" => {
                let id = required_str(&params, "taskId")?;
                let task = self
                    .tasks
                    .lock()
                    .expect("task lock")
                    .get(id)
                    .cloned()
                    .ok_or_else(|| {
                        RpcError::new("TASK_NOT_FOUND", format!("unknown task: {id}"))
                    })?;
                let task = task_with_payload(&self.store, &task)?;
                Ok(serde_json::to_value(task).expect("task serializes"))
            }
            "task.list" => {
                let state_filter = params.get("state").and_then(Value::as_str);
                let limit = params
                    .get("limit")
                    .and_then(Value::as_u64)
                    .unwrap_or(TASK_LIST_DEFAULT_LIMIT as u64)
                    .clamp(1, TASK_LIST_MAX_LIMIT as u64) as usize;
                let cursor = params
                    .get("cursor")
                    .and_then(|value| value.as_u64().or_else(|| value.as_str()?.parse().ok()))
                    .unwrap_or(0) as usize;
                if params.get("includeDetails").and_then(Value::as_bool) == Some(true) {
                    return Err(RpcError::new(
                        "TASK_DETAILS_EXPLICIT",
                        "use task.get for one complete task payload",
                    ));
                }
                let task_table = self.tasks.lock().expect("task lock");
                Ok(bounded_task_page_from_table(
                    &task_table,
                    state_filter,
                    limit,
                    cursor,
                ))
            }
            "task.events" => {
                let id = required_str(&params, "taskId")?;
                let tasks = self.tasks.lock().expect("task lock");
                let task = tasks.get(id).ok_or_else(|| {
                    RpcError::new("TASK_NOT_FOUND", format!("unknown task: {id}"))
                })?;
                Ok(json!({"taskId": id, "events": task.events}))
            }
            "task.wait" => {
                let id = required_str(&params, "taskId")?.to_owned();
                let timeout_ms = params
                    .get("timeoutMs")
                    .and_then(Value::as_u64)
                    .unwrap_or(30_000)
                    .min(3_600_000);
                let deadline = Instant::now() + Duration::from_millis(timeout_ms);
                loop {
                    let task = self
                        .tasks
                        .lock()
                        .expect("task lock")
                        .get(&id)
                        .cloned()
                        .ok_or_else(|| {
                            RpcError::new("TASK_NOT_FOUND", format!("unknown task: {id}"))
                        })?;
                    if task.state.terminal() {
                        let task = task_with_payload(&self.store, &task)?;
                        break Ok(serde_json::to_value(task).expect("task serializes"));
                    }
                    if Instant::now() >= deadline {
                        break Err(RpcError::new(
                            "TASK_WAIT_TIMEOUT",
                            format!("task {id} did not finish before timeout"),
                        ));
                    }
                    thread::sleep(Duration::from_millis(50));
                }
            }
            "task.prune" => {
                let cutoff = params
                    .get("before")
                    .and_then(Value::as_u64)
                    .unwrap_or_else(now_ms);
                let removed = self
                    .tasks
                    .lock()
                    .expect("task lock")
                    .prune_terminal_before(cutoff);
                self.persist()?;
                Ok(json!({
                    "pruned": removed.len(),
                    "taskIds": removed.into_iter().map(|task| task.id).collect::<Vec<_>>()
                }))
            }
            "task.transition" => {
                let state: TaskState = serde_json::from_value(
                    params
                        .get("state")
                        .cloned()
                        .ok_or_else(|| RpcError::new("INVALID_PARAMS", "state is required"))?,
                )
                .map_err(|error| RpcError::new("INVALID_PARAMS", error.to_string()))?;
                let task = self
                    .tasks
                    .lock()
                    .expect("task lock")
                    .transition(
                        required_str(&params, "taskId")?,
                        state,
                        params.get("output").cloned(),
                        None,
                    )
                    .map_err(|error| RpcError::new("INVALID_TASK_STATE", error.to_string()))?;
                self.persist()?;
                Ok(serde_json::to_value(task).expect("task serializes"))
            }
            "port.list" => Ok(serde_json::to_value(
                self.leases
                    .lock()
                    .expect("lease lock")
                    .snapshot()
                    .into_iter()
                    .filter(|lease| lease.resource.starts_with("port:"))
                    .collect::<Vec<_>>(),
            )
            .expect("port leases serialize")),
            "port.allocate" => {
                let executor_id = required_str(&params, "executorId")?;
                let owner = required_str(&params, "owner")?;
                let start = params
                    .get("start")
                    .and_then(Value::as_u64)
                    .unwrap_or(20_000);
                let end = params.get("end").and_then(Value::as_u64).unwrap_or(40_000);
                if start == 0 || end > 65_535 || start > end {
                    return Err(RpcError::new("INVALID_PARAMS", "invalid port range"));
                }
                let executor = self
                    .state
                    .lock()
                    .expect("state lock")
                    .executors
                    .iter()
                    .find(|executor| executor.metadata.id == executor_id)
                    .cloned()
                    .ok_or_else(|| RpcError::new("EXECUTOR_NOT_FOUND", "executor not found"))?;
                for port in start..=end {
                    let resource = format!("port:{executor_id}:{port}");
                    let lease = match self.leases.lock().expect("lease lock").acquire(
                        LeaseKind::Resource,
                        &resource,
                        owner,
                        params
                            .get("ttlMs")
                            .and_then(Value::as_u64)
                            .unwrap_or(300_000),
                    ) {
                        Ok(lease) => lease,
                        Err(LeaseError::Active { .. }) => continue,
                        Err(error) => return Err(map_lease_error(error)),
                    };
                    let response = call_executor(
                        &executor.endpoint,
                        &traced_request("port.check", json!({"port": port})),
                    );
                    let available = response
                        .ok()
                        .and_then(|response| response.result)
                        .and_then(|result| result.get("available").and_then(Value::as_bool))
                        .unwrap_or(false);
                    if available {
                        self.persist()?;
                        return Ok(
                            json!({"executorId": executor_id, "port": port, "lease": lease}),
                        );
                    }
                    let _ = self.leases.lock().expect("lease lock").release(
                        &resource,
                        owner,
                        &lease.token,
                    );
                }
                Err(RpcError::new(
                    "PORT_UNAVAILABLE",
                    format!("no available port in {start}..={end}"),
                ))
            }
            "transaction.begin" => {
                let idempotency_key = required_str(&params, "idempotencyKey")?;
                let mut state = self.state.lock().expect("state lock");
                if let Some(existing) = state
                    .transactions
                    .iter()
                    .find(|transaction| transaction.idempotency_key == idempotency_key)
                {
                    return Ok(json!({"transaction": existing, "reused": true}));
                }
                let now = now_ms();
                let transaction = ActivationTransaction {
                    id: format!("transaction_{}", Uuid::new_v4().simple()),
                    workspace_session_id: required_str(&params, "workspaceSessionId")?.to_owned(),
                    idempotency_key: idempotency_key.to_owned(),
                    target: required_str(&params, "target")?.to_owned(),
                    generation_id: required_str(&params, "generationId")?.to_owned(),
                    previous_generation_id: params
                        .get("previousGenerationId")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                    state: TransactionState::Planned,
                    created_at: now,
                    updated_at: now,
                    completed_steps: Vec::new(),
                    journal: Vec::new(),
                    lease_fence: params.get("leaseFence").and_then(Value::as_u64),
                    evidence: Vec::new(),
                    error: None,
                };
                state.transactions.push(transaction.clone());
                drop(state);
                self.persist()?;
                Ok(json!({"transaction": transaction, "reused": false}))
            }
            "transaction.get" => {
                let id = required_str(&params, "transactionId")?;
                let state = self.state.lock().expect("state lock");
                let transaction = state
                    .transactions
                    .iter()
                    .find(|transaction| transaction.id == id)
                    .ok_or_else(|| {
                        RpcError::new(
                            "TRANSACTION_NOT_FOUND",
                            format!("unknown transaction: {id}"),
                        )
                    })?;
                Ok(serde_json::to_value(transaction).expect("transaction serializes"))
            }
            "transaction.list" => Ok(serde_json::to_value(
                &self.state.lock().expect("state lock").transactions,
            )
            .expect("transactions serialize")),
            "transaction.record" => {
                let id = required_str(&params, "transactionId")?;
                let step = required_str(&params, "step")?.to_owned();
                let step_state: TransactionStepState = serde_json::from_value(
                    params
                        .get("state")
                        .cloned()
                        .ok_or_else(|| RpcError::new("INVALID_PARAMS", "state is required"))?,
                )
                .map_err(|error| RpcError::new("INVALID_PARAMS", error.to_string()))?;
                let mut state = self.state.lock().expect("state lock");
                let transaction = state
                    .transactions
                    .iter_mut()
                    .find(|transaction| transaction.id == id)
                    .ok_or_else(|| {
                        RpcError::new(
                            "TRANSACTION_NOT_FOUND",
                            format!("unknown transaction: {id}"),
                        )
                    })?;
                if let (Some(expected), Some(actual)) = (
                    transaction.lease_fence,
                    params.get("fence").and_then(Value::as_u64),
                ) && expected != actual
                {
                    return Err(RpcError::new(
                        "STALE_FENCING_TOKEN",
                        format!("transaction fence is {expected}, request used {actual}"),
                    ));
                }
                let now = now_ms();
                let attempt = params.get("attempt").and_then(Value::as_u64).unwrap_or(1) as u32;
                transaction.journal.push(TransactionJournalEntry {
                    sequence: transaction.journal.len() as u64 + 1,
                    step: step.clone(),
                    state: step_state.clone(),
                    attempt,
                    started_at: params
                        .get("startedAt")
                        .and_then(Value::as_u64)
                        .unwrap_or(now),
                    finished_at: if matches!(
                        step_state,
                        TransactionStepState::Succeeded
                            | TransactionStepState::Failed
                            | TransactionStepState::Compensated
                            | TransactionStepState::OutcomeUnknown
                    ) {
                        Some(now)
                    } else {
                        None
                    },
                    input_digest: params
                        .get("inputDigest")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                    output_digest: params
                        .get("outputDigest")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                    executor_id: params
                        .get("executorId")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                    fence: params.get("fence").and_then(Value::as_u64),
                    details: params.get("details").cloned().unwrap_or(Value::Null),
                });
                transaction.updated_at = now;
                if step == "activate"
                    && let Some(previous) =
                        params.get("previousGenerationId").and_then(Value::as_str)
                {
                    transaction.previous_generation_id = Some(previous.to_owned());
                }
                match step_state {
                    TransactionStepState::Started => transaction.state = TransactionState::Running,
                    TransactionStepState::Succeeded => {
                        if !transaction.completed_steps.contains(&step) {
                            transaction.completed_steps.push(step.clone());
                        }
                        if step == "activate" {
                            transaction.state = TransactionState::Activated;
                        }
                    }
                    TransactionStepState::Failed => transaction.state = TransactionState::Failed,
                    TransactionStepState::OutcomeUnknown => {
                        transaction.state = TransactionState::OutcomeUnknown
                    }
                    TransactionStepState::Compensated => {
                        transaction.state = TransactionState::RolledBack
                    }
                    TransactionStepState::Planned => {}
                }
                let result = transaction.clone();
                drop(state);
                self.persist()?;
                Ok(serde_json::to_value(result).expect("transaction serializes"))
            }
            "handoff.create" => {
                let mut handoff: Handoff = serde_json::from_value(params)
                    .map_err(|error| RpcError::new("INVALID_PARAMS", error.to_string()))?;
                if handoff.id.is_empty() {
                    handoff.id = format!("handoff_{}", Uuid::new_v4().simple());
                }
                if handoff.created_at == 0 {
                    handoff.created_at = now_ms();
                }
                self.state
                    .lock()
                    .expect("state lock")
                    .handoffs
                    .push(handoff.clone());
                self.persist()?;
                Ok(serde_json::to_value(handoff).expect("handoff serializes"))
            }
            "handoff.get" => {
                let id = required_str(&params, "handoffId")?;
                let state = self.state.lock().expect("state lock");
                let handoff = state
                    .handoffs
                    .iter()
                    .find(|handoff| handoff.id == id)
                    .ok_or_else(|| {
                        RpcError::new("HANDOFF_NOT_FOUND", format!("unknown handoff: {id}"))
                    })?;
                Ok(serde_json::to_value(handoff).expect("handoff serializes"))
            }
            "handoff.list" => Ok(serde_json::to_value(
                &self.state.lock().expect("state lock").handoffs,
            )
            .expect("handoffs serialize")),
            "handoff.acknowledge" | "handoff.complete" => {
                let id = required_str(&params, "handoffId")?;
                let mut state = self.state.lock().expect("state lock");
                let handoff = state
                    .handoffs
                    .iter_mut()
                    .find(|handoff| handoff.id == id)
                    .ok_or_else(|| {
                        RpcError::new("HANDOFF_NOT_FOUND", format!("unknown handoff: {id}"))
                    })?;
                let now = now_ms();
                if action == "handoff.acknowledge" {
                    if handoff.acknowledged_at.is_some() {
                        return Err(RpcError::new(
                            "HANDOFF_ALREADY_ACKNOWLEDGED",
                            format!("handoff already acknowledged: {id}"),
                        ));
                    }
                    handoff.acknowledged_at = Some(now);
                } else {
                    if handoff.acknowledged_at.is_none() {
                        return Err(RpcError::new(
                            "HANDOFF_NOT_ACKNOWLEDGED",
                            "handoff must be acknowledged before completion",
                        ));
                    }
                    handoff.completed_at = Some(now);
                }
                let result = handoff.clone();
                drop(state);
                self.persist()?;
                Ok(serde_json::to_value(result).expect("handoff serializes"))
            }
            _ => Err(RpcError::new(
                "UNKNOWN_ACTION",
                format!("unknown action: {action}"),
            )),
        }
    }

    fn call_registered_executor(
        &self,
        executor_id: &str,
        action: &str,
        params: Value,
    ) -> Result<Value, RpcError> {
        let executor = self
            .state
            .lock()
            .expect("state lock")
            .executors
            .iter()
            .find(|executor| executor.metadata.id == executor_id)
            .cloned()
            .ok_or_else(|| {
                RpcError::new(
                    "EXECUTOR_NOT_FOUND",
                    format!("unknown executor: {executor_id}"),
                )
            })?;
        let response = call_executor(&executor.endpoint, &traced_request(action, params)).map_err(
            |error| {
                let mut rpc = RpcError::new("EXECUTOR_UNAVAILABLE", error.to_string());
                rpc.retryable = true;
                rpc
            },
        )?;
        if response.ok {
            Ok(response.result.unwrap_or(Value::Null))
        } else {
            Err(response
                .error
                .unwrap_or_else(|| RpcError::new("EXECUTOR_FAILED", "executor failed")))
        }
    }

    fn relay_artifact(&self, params: &Value) -> Result<Value, RpcError> {
        let transfer_started = Instant::now();
        let source = params
            .get("source")
            .ok_or_else(|| RpcError::new("INVALID_PARAMS", "source is required"))?;
        let destination = params
            .get("destination")
            .ok_or_else(|| RpcError::new("INVALID_PARAMS", "destination is required"))?;
        let source_executor = required_str(source, "executorId")?;
        let source_path = required_str(source, "path")?;
        let destination_executor = required_str(destination, "executorId")?;
        let destination_path = required_str(destination, "path")?;
        let mode = params
            .get("mode")
            .and_then(Value::as_str)
            .unwrap_or("mirror");
        if mode != "mirror" {
            return Err(RpcError::new(
                "INVALID_PARAMS",
                "Controller artifact relay currently requires mode=mirror",
            ));
        }
        transfer_event(
            "manifesting",
            json!({"sourceExecutorId": source_executor, "destinationExecutorId": destination_executor, "sourcePath": source_path, "destinationPath": destination_path}),
        );
        let archive_started = Instant::now();
        match self.call_registered_executor(
            source_executor,
            "artifact.relay.archive.create",
            json!({"path": source_path}),
        ) {
            Ok(archive) => {
                transfer_event(
                    "archived",
                    json!({"durationMs": archive_started.elapsed().as_millis(), "archiveSize": archive.get("archiveSize"), "size": archive.get("size"), "files": archive.get("files")}),
                );
                let token = required_str(&archive, "token")?.to_owned();
                let result = self.relay_archive(
                    source_executor,
                    destination_executor,
                    destination_path,
                    mode,
                    archive,
                );
                let _ = self.call_registered_executor(
                    source_executor,
                    "artifact.relay.archive.remove",
                    json!({"token": token}),
                );
                return result.map(|mut value| {
                    value["transfer"]["totalDurationMs"] =
                        json!(transfer_started.elapsed().as_millis());
                    value
                });
            }
            Err(error) if error.code == "UNKNOWN_ACTION" => {}
            Err(error) => return Err(error),
        }
        let mut manifest = self.call_registered_executor(
            source_executor,
            "artifact.relay.manifest",
            json!({"path": source_path}),
        )?;
        let stability_deadline = Instant::now() + Duration::from_secs(30);
        loop {
            thread::sleep(Duration::from_millis(250));
            let next = self.call_registered_executor(
                source_executor,
                "artifact.relay.manifest",
                json!({"path": source_path}),
            )?;
            if next.get("digest") == manifest.get("digest")
                && next.get("entries") == manifest.get("entries")
            {
                manifest = next;
                break;
            }
            if Instant::now() >= stability_deadline {
                return Err(RpcError::new(
                    "ARTIFACT_NOT_STABLE",
                    "source artifact changed during the stability window",
                ));
            }
            manifest = next;
        }
        let entries = manifest
            .get("entries")
            .and_then(Value::as_array)
            .cloned()
            .ok_or_else(|| RpcError::new("INVALID_ARTIFACT", "source manifest has no entries"))?;
        if params.get("rejectEmptyFiles").and_then(Value::as_bool) == Some(true)
            && entries.iter().any(|entry| {
                entry.get("kind").and_then(Value::as_str) == Some("file")
                    && entry.get("size").and_then(Value::as_u64) == Some(0)
            })
        {
            return Err(RpcError::new(
                "ARTIFACT_INCOMPLETE",
                "source artifact contains an empty file",
            ));
        }
        let expected_digest = required_str(&manifest, "digest")?.to_owned();
        let resource = format!("artifact-relay:{destination_path}");
        let owner = format!("controller:{}", self.id);
        let lease = self
            .leases
            .lock()
            .expect("lease lock")
            .acquire(
                LeaseKind::Resource,
                resource.clone(),
                owner.clone(),
                3_600_000,
            )
            .map_err(map_lease_error)?;
        self.persist()?;
        let staging = format!(
            "{destination_path}.machine-fabric-relay-{}",
            Uuid::new_v4().simple()
        );
        let authority =
            json!([{"controllerId": self.id, "resource": resource, "fence": lease.fence}]);
        let result = (|| {
            self.call_registered_executor(
                destination_executor,
                "artifact.relay.prepare",
                json!({"destination": destination_path, "staging": staging, "entries": entries, "_authority": authority}),
            )?;
            for entry in &entries {
                if required_str(entry, "kind")? != "file" {
                    continue;
                }
                let relative = required_str(entry, "path")?;
                let size = entry
                    .get("size")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| RpcError::new("INVALID_ARTIFACT", "file size is required"))?;
                let mut offset = 0_u64;
                while offset < size {
                    let chunk = self.call_registered_executor(
                        source_executor,
                        "artifact.relay.read",
                        json!({"path": source_path, "relativePath": relative, "offset": offset, "limit": 1024 * 1024}),
                    )?;
                    let bytes = chunk.get("bytes").and_then(Value::as_u64).ok_or_else(|| {
                        RpcError::new("INVALID_ARTIFACT", "relay chunk has no byte count")
                    })?;
                    if bytes == 0 {
                        return Err(RpcError::new(
                            "ARTIFACT_TRANSFER_FAILED",
                            format!("unexpected EOF while reading {relative}"),
                        ));
                    }
                    self.call_registered_executor(
                        destination_executor,
                        "artifact.relay.write",
                        json!({"destination": destination_path, "staging": staging, "relativePath": relative, "offset": offset, "data": chunk["data"], "_authority": authority}),
                    )?;
                    offset = offset.saturating_add(bytes);
                }
            }
            let committed = self.call_registered_executor(
                destination_executor,
                "artifact.relay.commit",
                json!({"destination": destination_path, "staging": staging, "expectedDigest": expected_digest, "_authority": authority}),
            )?;
            Ok(json!({
                "source": {"executorId": source_executor, "path": source_path},
                "destination": {"executorId": destination_executor, "path": destination_path},
                "mode": mode,
                "digest": committed["digest"], "size": committed["size"], "files": committed["files"]
            }))
        })();
        let _ = self
            .leases
            .lock()
            .expect("lease lock")
            .release(&resource, &owner, &lease.token);
        self.persist()?;
        result
    }

    fn relay_archive(
        &self,
        source_executor: &str,
        destination_executor: &str,
        destination_path: &str,
        mode: &str,
        archive: Value,
    ) -> Result<Value, RpcError> {
        let token = required_str(&archive, "token")?.to_owned();
        let expected_digest = required_str(&archive, "digest")?.to_owned();
        let archive_size = archive
            .get("archiveSize")
            .and_then(Value::as_u64)
            .ok_or_else(|| RpcError::new("INVALID_ARTIFACT", "archive size is required"))?;
        let size = archive
            .get("size")
            .and_then(Value::as_u64)
            .ok_or_else(|| RpcError::new("INVALID_ARTIFACT", "artifact size is required"))?;
        let files = archive
            .get("files")
            .and_then(Value::as_u64)
            .ok_or_else(|| RpcError::new("INVALID_ARTIFACT", "artifact file count is required"))?;
        let resource = format!("artifact-relay:{destination_path}");
        let owner = format!("controller:{}", self.id);
        let lease = self
            .leases
            .lock()
            .expect("lease lock")
            .acquire(
                LeaseKind::Resource,
                resource.clone(),
                owner.clone(),
                3_600_000,
            )
            .map_err(map_lease_error)?;
        self.persist()?;
        let staging = format!(
            "{destination_path}.machine-fabric-relay-{}",
            Uuid::new_v4().simple()
        );
        let authority =
            json!([{"controllerId": self.id, "resource": resource, "fence": lease.fence}]);
        let result = (|| {
            let prepare_started = Instant::now();
            transfer_event(
                "preparing",
                json!({"destinationExecutorId": destination_executor, "archiveSize": archive_size}),
            );
            self.call_registered_executor(
                destination_executor,
                "artifact.relay.archive.prepare",
                json!({"destination": destination_path, "staging": staging, "_authority": authority}),
            )
            .map_err(|error| transfer_error(error, "preparing", 0, 0))?;
            transfer_event(
                "prepared",
                json!({"durationMs": prepare_started.elapsed().as_millis()}),
            );
            let mut offset = 0_u64;
            let mut chunks = 0_u64;
            let mut encoded_bytes = 0_u64;
            let relay_started = Instant::now();
            transfer_event(
                "relay-started",
                json!({"chunkSize": 8 * 1024 * 1024, "archiveSize": archive_size}),
            );
            while offset < archive_size {
                let chunk = self
                    .call_registered_executor(
                        source_executor,
                        "artifact.relay.archive.read",
                        json!({"token": token, "offset": offset, "limit": 8 * 1024 * 1024}),
                    )
                    .map_err(|error| transfer_error(error, "reading", offset, chunks))?;
                let bytes = chunk.get("bytes").and_then(Value::as_u64).ok_or_else(|| {
                    RpcError::new("INVALID_ARTIFACT", "archive chunk has no byte count")
                })?;
                if bytes == 0 {
                    return Err(transfer_error(
                        RpcError::new(
                            "ARTIFACT_TRANSFER_FAILED",
                            "unexpected EOF while reading archive",
                        ),
                        "reading",
                        offset,
                        chunks,
                    ));
                }
                chunks += 1;
                encoded_bytes += chunk
                    .get("data")
                    .and_then(Value::as_str)
                    .map(|data| data.len() as u64)
                    .unwrap_or(0);
                self.call_registered_executor(
                    destination_executor,
                    "artifact.relay.archive.write",
                    json!({"destination": destination_path, "staging": staging, "offset": offset, "data": chunk["data"], "_authority": authority}),
                )
                .map_err(|error| transfer_error(error, "writing", offset, chunks))?;
                offset = offset.saturating_add(bytes);
                transfer_event(
                    "chunk-transferred",
                    json!({"chunk": chunks, "bytes": bytes, "transferredBytes": offset.min(archive_size), "archiveSize": archive_size}),
                );
            }
            let relay_duration_ms = relay_started.elapsed().as_millis();
            transfer_event(
                "relay-completed",
                json!({"chunks": chunks, "transferredBytes": offset, "encodedBytes": encoded_bytes, "durationMs": relay_duration_ms}),
            );
            let commit_started = Instant::now();
            transfer_event("verifying", json!({"expectedDigest": expected_digest}));
            let committed = self
                .call_registered_executor(
                    destination_executor,
                    "artifact.relay.archive.commit",
                    json!({
                        "destination": destination_path, "staging": staging,
                        "expectedDigest": expected_digest, "archiveSize": archive_size,
                        "size": size, "files": files, "_authority": authority
                    }),
                )
                .map_err(|error| transfer_error(error, "committing", offset, chunks))?;
            let commit_duration_ms = commit_started.elapsed().as_millis();
            transfer_event(
                "committed",
                json!({"durationMs": commit_duration_ms, "digest": committed.get("digest")}),
            );
            Ok(json!({
                "source": {"executorId": source_executor},
                "destination": {"executorId": destination_executor, "path": destination_path},
                "mode": mode, "transport": "archive", "compression": "gzip",
                "archiveSize": archive_size,
                "digest": committed["digest"], "size": committed["size"], "files": committed["files"],
                "transfer": {
                    "rawBytes": size, "archiveBytes": archive_size, "transferredBytes": offset,
                    "encodedBytes": encoded_bytes, "chunks": chunks, "chunkSize": 8 * 1024 * 1024,
                    "retryCount": 0,
                    "relayDurationMs": relay_duration_ms, "commitDurationMs": commit_duration_ms,
                    "throughputBytesPerSecond": if relay_duration_ms == 0 { archive_size * 1000 } else { archive_size.saturating_mul(1000) / relay_duration_ms as u64 }
                }
            }))
        })();
        let _ = self
            .leases
            .lock()
            .expect("lease lock")
            .release(&resource, &owner, &lease.token);
        self.persist()?;
        result
    }

    fn route_session_action(
        &self,
        action: &str,
        params: &Value,
    ) -> Result<Option<Value>, RpcError> {
        if matches!(action, "session.put" | "session.accept-handoff") {
            return Ok(None);
        }
        let session_id = self.session_id_for_action(action, params);
        let Some(session_id) = session_id else {
            return Ok(None);
        };
        let authority_id = self
            .state
            .lock()
            .expect("state lock")
            .sessions
            .iter()
            .find(|session| session.metadata.id == session_id)
            .and_then(|session| session.authority.as_ref())
            .map(|authority| authority.controller_id.clone());
        let pending = self
            .state
            .lock()
            .expect("state lock")
            .sessions
            .iter()
            .find(|session| session.metadata.id == session_id)
            .and_then(|session| session.authority.as_ref())
            .and_then(|authority| authority.pending_controller_id.clone());
        if let Some(target) = pending
            && !matches!(action, "session.get" | "session.handoff")
        {
            return Err(RpcError::new(
                "SESSION_HANDOFF_IN_PROGRESS",
                format!("session handoff to {target} is in progress"),
            ));
        }
        let Some(authority_id) = authority_id else {
            return Ok(None);
        };
        if authority_id == self.id {
            return Ok(None);
        }
        let controller = self
            .state
            .lock()
            .expect("state lock")
            .controllers
            .iter()
            .find(|controller| controller.metadata.id == authority_id)
            .cloned()
            .ok_or_else(|| {
                RpcError::new(
                    "SESSION_AUTHORITY_UNAVAILABLE",
                    format!("home controller {authority_id} is not registered"),
                )
            })?;
        let response = call_executor(
            &controller.endpoint,
            &traced_request(action, params.clone()),
        )
        .map_err(|error| RpcError::new("SESSION_AUTHORITY_UNAVAILABLE", error.to_string()))?;
        if response.ok {
            Ok(Some(response.result.unwrap_or(Value::Null)))
        } else {
            Err(response.error.unwrap_or_else(|| {
                RpcError::new(
                    "SESSION_AUTHORITY_FAILED",
                    "home controller rejected request",
                )
            }))
        }
    }

    fn session_gate(&self, session_id: &str) -> Arc<Mutex<()>> {
        let mut gates = self.session_gates.lock().expect("session gates lock");
        Arc::clone(
            gates
                .entry(session_id.to_owned())
                .or_insert_with(|| Arc::new(Mutex::new(()))),
        )
    }

    fn session_id_for_action(&self, action: &str, params: &Value) -> Option<String> {
        let mut session_id = params
            .get("workspaceSessionId")
            .or_else(|| params.get("sessionId"))
            .and_then(Value::as_str)
            .map(str::to_owned);
        if session_id.is_none() && action == "session.put" {
            session_id = params
                .pointer("/metadata/id")
                .and_then(Value::as_str)
                .map(str::to_owned);
        }
        if session_id.is_none() && action == "session.accept-handoff" {
            session_id = params
                .pointer("/session/metadata/id")
                .and_then(Value::as_str)
                .map(str::to_owned);
        }
        if session_id.is_none() && action == "artifact.put" {
            session_id = params
                .pointer("/provenance/workspaceSessionId")
                .and_then(Value::as_str)
                .map(str::to_owned);
        }
        if session_id.is_none() && (action.starts_with("driver.") || action.starts_with("lease.")) {
            session_id = params
                .get("resource")
                .and_then(Value::as_str)
                .and_then(|resource| resource.strip_prefix("workspace:"))
                .map(str::to_owned);
        }
        if session_id.is_none() {
            let state = self.state.lock().expect("state lock");
            session_id = match action {
                name if name.starts_with("agent.") => params
                    .get("agentId")
                    .and_then(Value::as_str)
                    .and_then(|id| state.agents.iter().find(|agent| agent.id == id))
                    .map(|agent| agent.workspace_session_id.clone()),
                name if name.starts_with("task.") => {
                    params.get("taskId").and_then(Value::as_str).and_then(|id| {
                        self.tasks
                            .lock()
                            .expect("task lock")
                            .get(id)
                            .map(|task| task.workspace_session_id.clone())
                    })
                }
                name if name.starts_with("transaction.") => params
                    .get("transactionId")
                    .and_then(Value::as_str)
                    .and_then(|id| {
                        state
                            .transactions
                            .iter()
                            .find(|transaction| transaction.id == id)
                    })
                    .map(|transaction| transaction.workspace_session_id.clone()),
                name if name.starts_with("handoff.") => params
                    .get("handoffId")
                    .and_then(Value::as_str)
                    .and_then(|id| state.handoffs.iter().find(|handoff| handoff.id == id))
                    .map(|handoff| handoff.workspace_session_id.clone()),
                _ => None,
            };
        }
        session_id
    }

    fn session_bundle(&self, session: &WorkspaceSession) -> Result<Value, RpcError> {
        let session_id = &session.metadata.id;
        let state = self.state.lock().expect("state lock");
        let tasks = self
            .tasks
            .lock()
            .expect("task lock")
            .snapshot()
            .into_iter()
            .filter(|task| &task.workspace_session_id == session_id)
            .collect::<Vec<_>>();
        #[cfg(feature = "sqlite-local")]
        let mut tasks = tasks;
        #[cfg(feature = "sqlite-local")]
        if self.local.is_some() {
            for task in &mut tasks {
                *task = task_with_payload(&self.store, task)?;
                task.input_ref = None;
                task.output_ref = None;
            }
        }
        Ok(json!({
            "session": session,
            "tasks": tasks,
            "artifacts": state.artifacts.iter()
                .filter(|artifact| &artifact.provenance.workspace_session_id == session_id).cloned().collect::<Vec<_>>(),
            "generations": state.generations.iter()
                .filter(|generation| &generation.workspace_session_id == session_id).cloned().collect::<Vec<_>>(),
            "transactions": state.transactions.iter()
                .filter(|transaction| &transaction.workspace_session_id == session_id).cloned().collect::<Vec<_>>(),
            "agents": state.agents.iter()
                .filter(|agent| &agent.workspace_session_id == session_id).cloned().collect::<Vec<_>>(),
            "handoffs": state.handoffs.iter()
                .filter(|handoff| &handoff.workspace_session_id == session_id).cloned().collect::<Vec<_>>(),
        }))
    }

    fn persist(&self) -> Result<(), RpcError> {
        let _commit_guard = self.persist_lock.lock().map_err(|error| {
            RpcError::new("STATE_COMMIT_FAILED", format!("persist lock: {error}"))
        })?;
        #[cfg(feature = "sqlite-local")]
        if let Some(db) = &self.local {
            let mut state = self.state.lock().expect("state lock").clone();
            let (active, leases) = self.leases.lock().expect("lease lock").pending_state();
            state.leases = active;
            let tasks = self.tasks.lock().expect("task lock").pending_changes();
            if let Err(error) = db.lock().expect("local db").commit(state, &tasks, &leases) {
                // Never allow another request to persist an unacknowledged mutation.
                // The service manager reopens the last durable transaction.
                eprintln!("controller SQLite commit failed: {error}");
                std::process::exit(1);
            }
            self.tasks
                .lock()
                .expect("task lock")
                .acknowledge_changes(&tasks);
            self.leases
                .lock()
                .expect("lease lock")
                .acknowledge_changes(&leases);
            return Ok(());
        }
        let mut state = self.state.lock().expect("state lock").clone();
        #[cfg(feature = "sqlite-local")]
        {
            self.tasks.lock().expect("task lock").clear_journal();
            self.leases.lock().expect("lease lock").clear_journal();
        }
        let leases = self.leases.lock().expect("lease lock");
        state.leases = leases.snapshot();
        state.lease_fences = leases.fence_snapshot();
        drop(leases);
        state.tasks = self.tasks.lock().expect("task lock").snapshot();
        let updates = externalize_task_payloads(&self.store, &mut state.tasks)?;
        self.store.save(&state).map_err(|error| {
            RpcError::new(
                "STATE_WRITE_FAILED",
                format!("state commit {}: {error}", self.store.path().display()),
            )
        })?;
        let mut tasks = self.tasks.lock().expect("task lock");
        for update in updates {
            if let Some((marker, reference)) = update.input {
                tasks.replace_input_ref_if_unchanged(
                    &update.id,
                    update.revision,
                    marker,
                    reference,
                );
            }
            if let Some((marker, reference)) = update.output {
                tasks.replace_output_ref_if_unchanged(
                    &update.id,
                    update.revision,
                    marker,
                    reference,
                );
            }
        }
        Ok(())
    }
}

struct PayloadUpdate {
    id: String,
    revision: u64,
    input: Option<(Value, TaskPayloadRef)>,
    output: Option<(Value, TaskPayloadRef)>,
}

fn task_with_payload(store: &JsonStore, task: &Task) -> Result<Task, RpcError> {
    let mut hydrated = task.clone();
    if let Some(reference) = hydrated.input_ref.as_ref() {
        hydrated.input = read_task_payload(store, reference)?;
    }
    if let Some(reference) = hydrated.output_ref.as_ref() {
        hydrated.output = Some(read_task_payload(store, reference)?);
    }
    // Compatibility for records introduced through handoff or older task writers.
    hydrate_deployed_payload(store, &mut hydrated.input)?;
    if let Some(output) = &mut hydrated.output {
        hydrate_deployed_payload(store, output)?;
    }
    if let Some(error) = &mut hydrated.error {
        hydrate_deployed_payload(store, &mut error.details)?;
    }
    for event in &mut hydrated.events {
        hydrate_deployed_payload(store, &mut event.details)?;
    }
    Ok(hydrated)
}

fn deployed_payload(store: &JsonStore, value: &Value) -> Result<Option<Value>, RpcError> {
    let Some(marker) = value.get("$machineFabricPayload") else {
        return Ok(None);
    };
    let invalid = |reason: &str| RpcError::new("TASK_PAYLOAD_UNAVAILABLE", reason);
    if value.as_object().is_none_or(|object| object.len() != 1)
        || marker.as_object().is_none_or(|object| object.len() != 2)
    {
        return Err(invalid("invalid deployed payload marker fields"));
    }
    let digest = marker
        .get("sha256")
        .and_then(Value::as_str)
        .filter(|digest| {
            digest.len() == 64
                && digest
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
        .ok_or_else(|| invalid("invalid deployed payload digest"))?;
    let size = marker
        .get("bytes")
        .and_then(Value::as_u64)
        .ok_or_else(|| invalid("invalid deployed payload byte count"))?;
    let name = store
        .path()
        .file_name()
        .ok_or_else(|| invalid("state filename missing"))?;
    let mut directory_name = name.to_os_string();
    directory_name.push(".payloads");
    let directory = store.path().with_file_name(directory_name);
    let path = directory.join(format!("{digest}.json"));
    let bytes = read_payload_bytes(&directory, &path, size, &format!("sha256:{digest}"))?;
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|error| invalid(&format!("invalid deployed payload JSON: {error}")))
}

fn hydrate_deployed_payload(store: &JsonStore, value: &mut Value) -> Result<(), RpcError> {
    if let Some(restored) = deployed_payload(store, value)? {
        *value = restored;
    }
    Ok(())
}

fn migrate_deployed_task_payloads(store: &JsonStore, tasks: &mut [Task]) -> Result<bool, RpcError> {
    let mut changed = false;
    for task in tasks {
        let mut fields = vec![(&mut task.input, &mut task.input_ref)];
        if let Some(output) = task.output.as_mut() {
            fields.push((output, &mut task.output_ref));
        }
        for (value, reference) in fields {
            if let Some(restored) = deployed_payload(store, value)? {
                if reference.is_some() {
                    return Err(RpcError::new(
                        "TASK_PAYLOAD_UNAVAILABLE",
                        "conflicting deployed and candidate references",
                    ));
                }
                if task.state.terminal() {
                    let bytes = serde_json::to_vec(&restored).map_err(|error| {
                        RpcError::new("STATE_PAYLOAD_ENCODE_FAILED", error.to_string())
                    })?;
                    let converted = write_task_payload(store, &bytes)?;
                    *value = json!({"$taskPayloadRef": converted.digest, "bytes": converted.bytes});
                    *reference = Some(converted);
                } else {
                    // Queued/running input remains executable data, never a marker.
                    *value = restored;
                }
                changed = true;
            }
        }
        // Deployed retain_task also covers these fields; keep compatibility lazy.
        if let Some(error) = &task.error {
            deployed_payload(store, &error.details)?;
        }
        for event in &task.events {
            deployed_payload(store, &event.details)?;
        }
    }
    Ok(changed)
}

fn read_payload_bytes(
    directory: &std::path::Path,
    path: &std::path::Path,
    size: u64,
    digest: &str,
) -> Result<Vec<u8>, RpcError> {
    let invalid = |reason: String| {
        RpcError::new(
            "TASK_PAYLOAD_UNAVAILABLE",
            format!("{}: {reason}", path.display()),
        )
    };
    if fs::symlink_metadata(directory)
        .map_err(|e| invalid(e.to_string()))?
        .file_type()
        .is_symlink()
        || !fs::symlink_metadata(path)
            .map_err(|e| invalid(e.to_string()))?
            .file_type()
            .is_file()
    {
        return Err(invalid(
            "payload directory/file must not be symlinks".to_owned(),
        ));
    }
    let mut options = fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NOFOLLOW);
    let mut file = options.open(path).map_err(|e| invalid(e.to_string()))?;
    if file.metadata().map_err(|e| invalid(e.to_string()))?.len() != size {
        return Err(invalid("byte count mismatch".to_owned()));
    }
    let mut bytes = Vec::new();
    std::io::Read::read_to_end(&mut file, &mut bytes).map_err(|e| invalid(e.to_string()))?;
    if bytes.len() as u64 != size || sha256_bytes(&bytes) != digest {
        return Err(invalid("SHA-256 or byte count mismatch".to_owned()));
    }
    Ok(bytes)
}

fn read_task_payload(store: &JsonStore, reference: &TaskPayloadRef) -> Result<Value, RpcError> {
    if !valid_payload_digest(&reference.digest) {
        return Err(payload_error(reference, "invalid digest"));
    }
    let expected_locator = format!("task-payloads/{}.json", &reference.digest[7..]);
    // v0.1.27 macOS/Linux records used a colon-bearing filename. Read that exact
    // digest-derived legacy path without accepting arbitrary locators. Windows
    // must never interpret a colon as an NTFS alternate data stream.
    #[cfg(unix)]
    let legacy_locator = format!("task-payloads/{}.json", reference.digest);
    #[cfg(unix)]
    let locator_valid =
        reference.locator == expected_locator || reference.locator == legacy_locator;
    #[cfg(not(unix))]
    let locator_valid = reference.locator == expected_locator;
    if !locator_valid {
        return Err(payload_error(
            reference,
            "locator is not the canonical digest path",
        ));
    }
    #[cfg(feature = "sqlite-local")]
    if store.path().extension().is_some_and(|ext| ext == "sqlite") {
        return crate::local_sqlite::payload(store.path(), reference)
            .map_err(|e| payload_error(reference, e.to_string()));
    }
    let path = store
        .path()
        .parent()
        .unwrap_or_else(|| std::path::Path::new("."))
        .join(&reference.locator);
    let bytes = read_payload_bytes(
        path.parent().expect("payload parent"),
        &path,
        reference.bytes,
        &reference.digest,
    )?;
    serde_json::from_slice(&bytes)
        .map_err(|error| payload_error(reference, format!("invalid JSON: {error}")))
}

fn valid_payload_digest(digest: &str) -> bool {
    let Some(hex) = digest.strip_prefix("sha256:") else {
        return false;
    };
    hex.len() == 64 && hex.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn payload_error(reference: &TaskPayloadRef, reason: impl Into<String>) -> RpcError {
    RpcError::new(
        "TASK_PAYLOAD_UNAVAILABLE",
        format!(
            "{} (digest={}, locator={})",
            reason.into(),
            reference.digest,
            reference.locator
        ),
    )
}

fn externalize_task_payloads(
    store: &JsonStore,
    tasks: &mut [Task],
) -> Result<Vec<PayloadUpdate>, RpcError> {
    let mut updates = Vec::new();
    for task in tasks.iter_mut().filter(|task| task.state.terminal()) {
        let mut update = PayloadUpdate {
            id: task.id.clone(),
            revision: task.revision,
            input: None,
            output: None,
        };
        if task.input_ref.is_none() {
            let bytes = serde_json::to_vec(&task.input)
                .map_err(|error| RpcError::new("STATE_PAYLOAD_ENCODE_FAILED", error.to_string()))?;
            if bytes.len() > TASK_PAYLOAD_INLINE_LIMIT {
                let reference = write_task_payload(store, &bytes)?;
                task.input = json!({"$taskPayloadRef": reference.digest, "bytes": reference.bytes});
                update.input = Some((task.input.clone(), reference.clone()));
                task.input_ref = Some(reference);
            }
        }
        if let Some(output) = task.output.as_ref()
            && task.output_ref.is_none()
        {
            let bytes = serde_json::to_vec(output)
                .map_err(|error| RpcError::new("STATE_PAYLOAD_ENCODE_FAILED", error.to_string()))?;
            if bytes.len() > TASK_PAYLOAD_INLINE_LIMIT {
                let reference = write_task_payload(store, &bytes)?;
                let marker = json!({"$taskPayloadRef": reference.digest, "bytes": reference.bytes});
                task.output = Some(marker.clone());
                update.output = Some((marker, reference.clone()));
                task.output_ref = Some(reference);
            }
        }
        if update.input.is_some() || update.output.is_some() {
            updates.push(update);
        }
    }
    Ok(updates)
}

fn write_task_payload(store: &JsonStore, bytes: &[u8]) -> Result<TaskPayloadRef, RpcError> {
    let digest = sha256_bytes(bytes);
    let locator = format!("task-payloads/{}.json", &digest[7..]);
    let path = store
        .path()
        .parent()
        .unwrap_or_else(|| std::path::Path::new("."))
        .join(&locator);
    if path.exists() {
        read_payload_bytes(
            path.parent().expect("payload parent"),
            &path,
            bytes.len() as u64,
            &digest,
        )?;
    } else {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|error| {
                RpcError::new(
                    "STATE_PAYLOAD_WRITE_FAILED",
                    format!("create {}: {error}", parent.display()),
                )
            })?;
        }
        let temporary = path.with_file_name(format!(
            ".{}.{}.tmp",
            path.file_name().unwrap().to_string_lossy(),
            Uuid::new_v4().simple()
        ));
        let write_result = (|| {
            let mut options = fs::OpenOptions::new();
            options.create_new(true).write(true);
            #[cfg(unix)]
            options.mode(0o600);
            let mut file = options
                .open(&temporary)
                .map_err(|error| format!("open {}: {error}", temporary.display()))?;
            std::io::Write::write_all(&mut file, bytes)
                .and_then(|()| file.sync_all())
                .map_err(|error| format!("write {}: {error}", temporary.display()))?;
            fs::rename(&temporary, &path)
                .map_err(|error| format!("rename {}: {error}", temporary.display()))
        })();
        if let Err(error) = write_result {
            let _ = fs::remove_file(&temporary);
            return Err(RpcError::new("STATE_PAYLOAD_WRITE_FAILED", error));
        }
    }
    Ok(TaskPayloadRef {
        digest,
        bytes: bytes.len() as u64,
        locator,
        chunk: None,
    })
}

fn required_str<'a>(params: &'a Value, key: &str) -> Result<&'a str, RpcError> {
    params
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| RpcError::new("INVALID_PARAMS", format!("{key} is required")))
}

fn bounded_task_page_from_table(
    tasks: &TaskTable,
    state_filter: Option<&str>,
    limit: usize,
    cursor: usize,
) -> Value {
    let (total, page) = tasks.page_by(cursor, limit, |task| {
        state_filter.is_none_or(|state| task_state_name(&task.state) == state)
    });
    let items = page
        .iter()
        .map(|task| task_summary(task))
        .collect::<Vec<_>>();
    let end = cursor.saturating_add(items.len()).min(total);
    json!({
        "tasks": items,
        "total": total,
        "cursor": cursor,
        "limit": limit,
        "nextCursor": (end < total).then_some(end),
    })
}

fn task_state_name(state: &TaskState) -> &'static str {
    match state {
        TaskState::Queued => "queued",
        TaskState::Running => "running",
        TaskState::Succeeded => "succeeded",
        TaskState::Failed => "failed",
        TaskState::Cancelled => "cancelled",
        TaskState::TimedOut => "timed-out",
        TaskState::OutcomeUnknown => "outcome-unknown",
    }
}

fn task_summary(task: &Task) -> Value {
    json!({
        "id": bounded_text(&task.id),
        "correlationId": task.correlation_id.as_deref().map(bounded_text),
        "requestId": task.request_id.as_deref().map(bounded_text),
        "workspaceSessionId": bounded_text(&task.workspace_session_id),
        "executorId": bounded_text(&task.executor_id),
        "capability": bounded_text(&task.capability),
        "idempotencyKey": bounded_text(&task.idempotency_key),
        "state": task_state_name(&task.state),
        "attempt": task.attempt,
        "revision": task.revision,
        "createdAt": task.created_at,
        "updatedAt": task.updated_at,
        "inputBytes": task.input_ref.as_ref().map(|reference| reference.bytes),
        "outputBytes": task.output_ref.as_ref().map(|reference| reference.bytes),
        "hasOutput": task.output.is_some(),
        "error": task.error.as_ref().map(|error| json!({
            "code": bounded_text(&error.code),
            "message": bounded_text(&error.message),
            "retryable": error.retryable,
        })),
        "eventCount": task.events.len(),
        "inputRef": task.input_ref,
        "outputRef": task.output_ref,
    })
}

fn bounded_text(value: &str) -> String {
    value.chars().take(TASK_SUMMARY_TEXT_LIMIT).collect()
}

fn optional_array<T: serde::de::DeserializeOwned>(
    params: &Value,
    key: &str,
) -> Result<Vec<T>, RpcError> {
    params
        .get(key)
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|error| RpcError::new("INVALID_PARAMS", format!("{key}: {error}")))
        .map(Option::unwrap_or_default)
}

pub(crate) fn validate_schema(schema: &Value, value: &Value, path: &str) -> Result<(), RpcError> {
    if schema.as_object().is_none_or(|object| object.is_empty()) {
        return Ok(());
    }
    if let Some(allowed) = schema.get("enum").and_then(Value::as_array)
        && !allowed.contains(value)
    {
        return Err(schema_error(path, "value is not in enum"));
    }
    if let Some(types) = schema.get("type") {
        let matches = match types {
            Value::String(kind) => value_matches_type(value, kind),
            Value::Array(kinds) => kinds
                .iter()
                .filter_map(Value::as_str)
                .any(|kind| value_matches_type(value, kind)),
            _ => false,
        };
        if !matches {
            return Err(schema_error(path, &format!("does not match type {types}")));
        }
    }
    if let Some(minimum) = schema.get("minimum").and_then(Value::as_f64)
        && value.as_f64().is_some_and(|number| number < minimum)
    {
        return Err(schema_error(path, &format!("is below minimum {minimum}")));
    }
    if let Some(maximum) = schema.get("maximum").and_then(Value::as_f64)
        && value.as_f64().is_some_and(|number| number > maximum)
    {
        return Err(schema_error(path, &format!("is above maximum {maximum}")));
    }
    if let Some(object) = value.as_object() {
        if let Some(required) = schema.get("required").and_then(Value::as_array) {
            for key in required.iter().filter_map(Value::as_str) {
                if !object.contains_key(key) {
                    return Err(schema_error(&format!("{path}.{key}"), "is required"));
                }
            }
        }
        if let Some(properties) = schema.get("properties").and_then(Value::as_object) {
            for (key, child) in object {
                if let Some(child_schema) = properties.get(key) {
                    validate_schema(child_schema, child, &format!("{path}.{key}"))?;
                } else if schema.get("additionalProperties") == Some(&Value::Bool(false)) {
                    return Err(schema_error(&format!("{path}.{key}"), "is not allowed"));
                }
            }
        }
    }
    if let (Some(items), Some(values)) = (schema.get("items"), value.as_array()) {
        for (index, child) in values.iter().enumerate() {
            validate_schema(items, child, &format!("{path}[{index}]"))?;
        }
    }
    Ok(())
}

fn value_matches_type(value: &Value, kind: &str) -> bool {
    match kind {
        "null" => value.is_null(),
        "boolean" => value.is_boolean(),
        "integer" => value.as_i64().is_some() || value.as_u64().is_some(),
        "number" => value.is_number(),
        "string" => value.is_string(),
        "array" => value.is_array(),
        "object" => value.is_object(),
        _ => false,
    }
}

fn retained_task_output(capability: &str, result: &Value) -> Value {
    if capability != "ui.native-inspect"
        || result.get("$machineFabricPayload").is_some()
        || result.get("$taskPayloadRef").is_some()
        || result.pointer("/inspection/processCount").is_some()
    {
        return result.clone();
    }
    json!({
        "applicationPath": result.get("applicationPath").cloned().unwrap_or(Value::Null),
        "pids": result.get("pids").cloned().unwrap_or_else(|| json!([])),
        "inspection": {
            "accessibilityTrusted": result.pointer("/inspection/accessibilityTrusted")
                .cloned().unwrap_or(Value::Bool(false)),
            "processCount": result.pointer("/inspection/processes")
                .and_then(Value::as_array).map_or(0, Vec::len),
        },
        "inspectedAt": result.get("inspectedAt").cloned().unwrap_or(Value::Null),
    })
}

fn compact_task_outputs(tasks: &mut [Task]) -> bool {
    let mut changed = false;
    for task in tasks {
        if task.capability == "ui.native-inspect"
            && task.output_ref.is_none()
            && let Some(output) = task.output.as_ref()
        {
            let compact = retained_task_output(&task.capability, output);
            if &compact != output {
                task.output = Some(compact);
                changed = true;
            }
        }
    }
    changed
}

fn compact_persisted_evidence(state: &mut FabricState) -> bool {
    let mut changed = compact_task_outputs(&mut state.tasks);
    for task in &mut state.tasks {
        changed |= compact_value(&mut task.input);
        if let Some(output) = &mut task.output {
            changed |= compact_value(output);
        }
        if let Some(error) = &mut task.error {
            changed |= compact_value(&mut error.details);
        }
    }
    for transaction in &mut state.transactions {
        for entry in &mut transaction.journal {
            changed |= compact_value(&mut entry.details);
        }
        if let Some(error) = &mut transaction.error {
            changed |= compact_value(&mut error.details);
        }
    }
    for generation in &mut state.generations {
        for evidence in [
            &mut generation.validation,
            &mut generation.finalization,
            &mut generation.smoke,
        ]
        .into_iter()
        .flatten()
        {
            changed |= compact_value(&mut evidence.details);
        }
        if let Some(error) = &mut generation.failure {
            changed |= compact_value(&mut error.details);
        }
    }
    for handoff in &mut state.handoffs {
        for evidence in &mut handoff.evidence {
            changed |= compact_value(evidence);
        }
    }
    for agent in &mut state.agents {
        changed |= compact_value(&mut agent.metadata);
    }
    changed
}

fn compact_value(value: &mut Value) -> bool {
    let mut changed = false;
    match value {
        Value::Object(object) => {
            if let Some(evaluations) = object.remove("nativeEvaluations") {
                let count = evaluations.as_array().map_or(0, Vec::len);
                object.insert("nativeObservationCount".to_owned(), json!(count));
                changed = true;
            }
            for child in object.values_mut() {
                changed |= compact_value(child);
            }
        }
        Value::Array(array) => {
            for child in array {
                changed |= compact_value(child);
            }
        }
        _ => {}
    }
    changed
}

fn schema_error(path: &str, message: &str) -> RpcError {
    RpcError::new("SCHEMA_VALIDATION_FAILED", format!("{path} {message}"))
}

fn artifact_from_result(
    capability: &str,
    input: &Value,
    result: &Value,
    workspace_session_id: &str,
    executor_id: &str,
    task_id: &str,
) -> Option<Artifact> {
    let value = match capability {
        "artifact.build" => result.get("artifact")?,
        "artifact.describe" | "artifact.transfer" => result,
        _ => return None,
    };
    let digest = value.get("digest")?.as_str()?.to_owned();
    let size = value.get("size").and_then(Value::as_u64).unwrap_or(0);
    let path = value
        .get("path")
        .or_else(|| value.get("destination"))?
        .as_str()?
        .to_owned();
    let artifact_type = input
        .get("artifactType")
        .and_then(Value::as_str)
        .unwrap_or("generic")
        .to_owned();
    let source_digests = input
        .get("digest")
        .and_then(Value::as_str)
        .map(|digest| vec![digest.to_owned()])
        .unwrap_or_default();
    Some(Artifact {
        digest,
        artifact_type,
        schema: "machine-fabric.dev/artifact/v1".to_owned(),
        size,
        locations: vec![ArtifactLocation::File {
            executor_id: executor_id.to_owned(),
            path,
        }],
        provenance: Provenance {
            workspace_session_id: workspace_session_id.to_owned(),
            task_id: Some(task_id.to_owned()),
            source_digests,
            attributes: Default::default(),
        },
        created_at: now_ms(),
    })
}

fn generation_transition_allowed(from: &GenerationState, to: &GenerationState) -> bool {
    from == to
        || matches!(
            (from, to),
            (GenerationState::Reserved, GenerationState::Materializing)
                | (GenerationState::Reserved, GenerationState::Failed)
                | (
                    GenerationState::Materializing,
                    GenerationState::Materialized
                )
                | (GenerationState::Materializing, GenerationState::Failed)
                | (GenerationState::Materialized, GenerationState::Validated)
                | (GenerationState::Materialized, GenerationState::Failed)
                | (GenerationState::Validated, GenerationState::Finalized)
                | (GenerationState::Validated, GenerationState::Failed)
                | (GenerationState::Finalized, GenerationState::SmokePassed)
                | (GenerationState::Finalized, GenerationState::Failed)
                | (GenerationState::SmokePassed, GenerationState::Active)
                | (GenerationState::SmokePassed, GenerationState::Failed)
                | (GenerationState::Active, GenerationState::Superseded)
        )
}

fn upsert_by<T>(items: &mut Vec<T>, value: T, predicate: impl Fn(&T) -> bool) {
    if let Some(existing) = items.iter_mut().find(|item| predicate(item)) {
        *existing = value;
    } else {
        items.push(value);
    }
}

fn wait_for_process_readiness(
    endpoint: &ExecutorEndpoint,
    input: &Value,
    mut result: Value,
) -> Result<Value, RpcError> {
    let process_id = required_str(input, "processId")?;
    let timeout_ms = input
        .get("readinessTimeoutMs")
        .and_then(Value::as_u64)
        .or_else(|| {
            input
                .get("readiness")
                .and_then(|value| value.get("timeoutMs"))
                .and_then(Value::as_u64)
        })
        .unwrap_or(180_000);
    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    loop {
        let readiness = result
            .get("readiness")
            .and_then(|value| value.get("state"))
            .and_then(Value::as_str);
        let process_state = result.get("state").and_then(Value::as_str);
        if readiness == Some("ready") {
            return Ok(result);
        }
        if matches!(readiness, Some("failed" | "timeout")) || process_state != Some("running") {
            return Err(RpcError::new(
                "PROCESS_NOT_READY",
                format!(
                    "process readiness ended in {}",
                    readiness.or(process_state).unwrap_or("unknown")
                ),
            ));
        }
        if Instant::now() >= deadline {
            let mut error = RpcError::new(
                "READINESS_TIMEOUT",
                format!("process did not become ready: {process_id}"),
            );
            error.retryable = true;
            return Err(error);
        }
        thread::sleep(Duration::from_millis(250));
        let polled = call_executor(
            endpoint,
            &traced_request("process.get", json!({"processId": process_id})),
        )
        .map_err(|error| RpcError::new("EXECUTOR_UNAVAILABLE", error.to_string()))?;
        if !polled.ok {
            return Err(polled
                .error
                .unwrap_or_else(|| RpcError::new("EXECUTOR_FAILED", "process.get failed")));
        }
        result = polled.result.unwrap_or(Value::Null);
    }
}

fn command_requires_approval(input: &Value) -> bool {
    input
        .get("argv")
        .and_then(Value::as_array)
        .and_then(|argv| argv.first())
        .and_then(Value::as_str)
        .and_then(|path| std::path::Path::new(path).file_name())
        .and_then(|name| name.to_str())
        .is_some_and(|name| matches!(name, "rm" | "sudo" | "su" | "dd" | "mkfs"))
}

fn command_digest(input: &Value) -> Result<String, RpcError> {
    let canonical = json!({
        "cwd": input.get("cwd").ok_or_else(|| RpcError::new("INVALID_PARAMS", "cwd is required"))?,
        "argv": input.get("argv").ok_or_else(|| RpcError::new("INVALID_PARAMS", "argv is required"))?,
    });
    serde_json::to_vec(&canonical)
        .map(|bytes| sha256_bytes(&bytes))
        .map_err(|error| RpcError::new("INVALID_PARAMS", error.to_string()))
}

fn map_lease_error(error: LeaseError) -> RpcError {
    let code = match error {
        LeaseError::Active { .. } => "LEASE_ACTIVE",
        LeaseError::NotFound => "LEASE_NOT_FOUND",
        LeaseError::OwnedByOther => "LEASE_OWNED_BY_OTHER",
        LeaseError::InvalidHandoff => "INVALID_HANDOFF",
    };
    RpcError::new(code, error.to_string())
}

#[cfg(unix)]
fn refresh_local_endpoint_health(controllers: &mut [ControllerPeer], executors: &mut [Executor]) {
    for controller in controllers {
        if let ExecutorEndpoint::Local { socket } = &controller.endpoint {
            controller.health = if std::path::Path::new(socket).exists() {
                HealthStatus::Ready
            } else {
                HealthStatus::Offline
            };
        }
    }
    for executor in executors {
        if let ExecutorEndpoint::Local { socket } = &executor.endpoint {
            executor.health = if std::path::Path::new(socket).exists() {
                HealthStatus::Ready
            } else {
                HealthStatus::Offline
            };
        }
    }
}

#[cfg(not(unix))]
fn refresh_local_endpoint_health(_controllers: &mut [ControllerPeer], _executors: &mut [Executor]) {
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RpcServer;
    use machine_fabric_protocol::Request;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, mpsc};

    #[test]
    fn unregister_removes_persisted_peer_registrations_idempotently() {
        let directory = tempfile::tempdir().unwrap();
        let store = JsonStore::new(directory.path().join("controller.json"));
        let controller = Controller::open_with_id(store.clone(), Some("local".to_owned())).unwrap();
        let now = now_ms();
        controller
            .state
            .lock()
            .unwrap()
            .controllers
            .push(ControllerPeer {
                api_version: "machine-fabric.dev/v1".to_owned(),
                metadata: Metadata {
                    id: "stale".to_owned(),
                    labels: Default::default(),
                    created_at: now,
                    updated_at: now,
                },
                endpoint: ExecutorEndpoint::Local {
                    socket: "missing-controller.sock".to_owned(),
                },
                health: HealthStatus::Offline,
            });
        controller.state.lock().unwrap().executors.push(Executor {
            api_version: "machine-fabric.dev/v1".to_owned(),
            metadata: Metadata {
                id: "stale-rust".to_owned(),
                labels: Default::default(),
                created_at: now,
                updated_at: now,
            },
            endpoint: ExecutorEndpoint::Local {
                socket: "missing-executor.sock".to_owned(),
            },
            capabilities: Vec::new(),
            allowed_roots: Vec::new(),
            health: HealthStatus::Offline,
        });
        controller.persist().unwrap();
        assert!(
            controller
                .handle(Request::new(
                    "controller.unregister",
                    json!({"controllerId": "stale"})
                ))
                .ok
        );
        assert!(
            controller
                .handle(Request::new(
                    "executor.unregister",
                    json!({"executorId": "stale-rust"})
                ))
                .ok
        );
        let reopened = Controller::open_with_id(store, Some("local".to_owned())).unwrap();
        assert!(reopened.state.lock().unwrap().controllers.is_empty());
        assert!(reopened.state.lock().unwrap().executors.is_empty());
        assert_eq!(
            reopened
                .handle(Request::new(
                    "controller.unregister",
                    json!({"controllerId": "stale"})
                ))
                .result
                .unwrap()["removed"],
            false
        );
    }

    #[cfg(unix)]
    #[test]
    fn status_marks_missing_peer_socket_offline_without_forgetting_registration() {
        let directory = tempfile::tempdir().unwrap();
        let controller =
            Controller::open(JsonStore::new(directory.path().join("controller.json"))).unwrap();
        controller.state.lock().unwrap().executors.push(Executor {
            api_version: "machine-fabric.dev/v1".to_owned(),
            metadata: Metadata {
                id: "peer-rust".to_owned(),
                labels: Default::default(),
                created_at: 1,
                updated_at: 1,
            },
            endpoint: ExecutorEndpoint::Local {
                socket: directory
                    .path()
                    .join("disconnected-peer.sock")
                    .to_string_lossy()
                    .into_owned(),
            },
            capabilities: Vec::new(),
            allowed_roots: Vec::new(),
            health: HealthStatus::Ready,
        });
        let status = controller.handle(Request::new("status", Value::Null));
        assert!(status.ok, "{:?}", status.error);
        assert_eq!(status.result.unwrap()["executors"][0]["health"], "offline");
        assert_eq!(controller.state.lock().unwrap().executors.len(), 1);
    }

    #[test]
    fn agent_context_lists_capabilities_without_sending_their_schemas() {
        let directory = tempfile::tempdir().unwrap();
        let controller = Controller::open_with_id(
            JsonStore::new(directory.path().join("controller.json")),
            Some("mac-agent".to_owned()),
        )
        .unwrap();
        let now = now_ms();
        controller.state.lock().unwrap().executors.push(Executor {
            api_version: "machine-fabric.dev/v1".to_owned(),
            metadata: Metadata {
                id: "linux-build".to_owned(),
                labels: Default::default(),
                created_at: now,
                updated_at: now,
            },
            endpoint: ExecutorEndpoint::Local {
                socket: directory.path().join("missing.sock").display().to_string(),
            },
            capabilities: crate::capability_catalog(),
            allowed_roots: vec!["/workspace".to_owned()],
            health: HealthStatus::Ready,
        });

        let context = controller.handle(Request::new(
            "fabric.context",
            json!({"executorId": "linux-build", "capability": "command.run"}),
        ));
        assert!(context.ok, "{:?}", context.error);
        let executor = &context.result.unwrap()["executors"][0];
        assert_eq!(executor["executorId"], "linux-build");
        assert_eq!(executor["health"], "offline");
        assert_eq!(executor["registeredHealth"], "ready");
        assert_eq!(executor["availability"]["status"], "unreachable");
        assert_eq!(executor["availability"]["probe"]["scope"], "executor-route");
        #[cfg(unix)]
        assert_eq!(
            executor["availability"]["probe"]["errorCode"],
            "EXECUTOR_ENDPOINT_NOT_FOUND"
        );
        assert_eq!(executor["capabilities"][0]["name"], "command.run");
        assert!(executor["capabilities"][0].get("inputSchema").is_none());

        let description = controller.handle(Request::new(
            "capability.describe",
            json!({"executorId": "linux-build", "capability": "command.run"}),
        ));
        assert!(description.ok, "{:?}", description.error);
        assert!(description.result.unwrap().get("inputSchema").is_some());
    }

    #[test]
    fn availability_capacity_exhaustion_is_not_a_route_failure() {
        let endpoint = ExecutorEndpoint::Local {
            socket: "unused.sock".to_owned(),
        };
        let value = json!({"executorId":"busy-node", "available":false, "active":4, "maximum":4});
        let observed =
            executor_availability_result(&endpoint, Ok(Response::success("probe", value.clone())));
        assert_eq!(observed, value);
        assert!(observed.get("probe").is_none());
    }

    #[test]
    fn availability_rejects_malformed_success_and_redacts_failed_probe_payloads() {
        let endpoint = ExecutorEndpoint::Local {
            socket: "private-path.sock".to_owned(),
        };
        for value in [
            Value::Null,
            json!([]),
            json!({"available":"true", "secret":"never-echo"}),
        ] {
            let observed =
                executor_availability_result(&endpoint, Ok(Response::success("probe", value)));
            assert_eq!(
                observed["probe"]["errorCode"],
                "INVALID_AVAILABILITY_RESPONSE"
            );
            assert!(!observed.to_string().contains("never-echo"));
        }
        let failed = executor_availability_result(
            &endpoint,
            Ok(Response::failure(
                "probe",
                RpcError::new(
                    "PEER_RESPONSE_TIMEOUT",
                    "private command and credentials: never-echo",
                ),
            )),
        );
        assert_eq!(failed["probe"]["errorCode"], "PEER_RESPONSE_TIMEOUT");
        assert!(!failed.to_string().contains("never-echo"));
        let invalid_code = executor_availability_result(
            &endpoint,
            Ok(Response::failure(
                "probe",
                RpcError::new("SECRET=never-echo\ncommand", "never-echo"),
            )),
        );
        assert_eq!(invalid_code["probe"]["errorCode"], "EXECUTOR_PROBE_FAILED");
        assert!(!invalid_code.to_string().contains("never-echo"));
    }

    #[test]
    fn availability_missing_local_endpoint_differs_from_missing_transport_helper() {
        let local = ExecutorEndpoint::Local {
            socket: "private-path.sock".to_owned(),
        };
        let missing = || {
            anyhow::Error::new(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "private path: never-echo",
            ))
            .context("private context: never-echo")
        };
        let observed = executor_availability_result(&local, Err(missing()));
        assert_eq!(
            observed["probe"]["errorCode"],
            "EXECUTOR_ENDPOINT_NOT_FOUND"
        );
        assert!(!observed.to_string().contains("never-echo"));
        let command = ExecutorEndpoint::Command {
            executable: "private-helper".to_owned(),
            args: vec![],
            cwd: None,
        };
        let observed = executor_availability_result(&command, Err(missing()));
        assert_eq!(observed["probe"]["errorCode"], "EXECUTOR_TRANSPORT_FAILED");
    }

    #[test]
    fn controller_invokes_recovery_inspector_through_readonly_contract() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("allowed");
        let application = root.join("Example.app");
        std::fs::create_dir_all(&application).unwrap();
        let socket = directory.path().join("executor.sock");
        let server_socket = socket.clone();
        let server_application = application.clone();
        let allowed_root = root.canonicalize().unwrap();
        let (received_tx, received_rx) = mpsc::channel();
        std::thread::spawn(move || {
            RpcServer::new(server_socket)
                .serve(move |request| match request.action.as_str() {
                    "status" => Response::success(
                        request.request_id,
                        json!({
                            "executorId": "executor-recovery",
                            "allowedRoots": [allowed_root.clone()],
                            "capabilities": [crate::executor::recovery_inspection_test_contract()],
                        }),
                    ),
                    "ui.native-inspect" => {
                        let input = request.params.clone();
                        let result = crate::desktop::validate_recovery_inspection_params(
                            "ui.native-inspect",
                            &input,
                        );
                        if let Err(error) = result {
                            return Response::failure(request.request_id, error);
                        }
                        let path_allowed = input["applicationPath"]
                            .as_str()
                            .and_then(|raw| std::path::PathBuf::from(raw).canonicalize().ok())
                            .is_some_and(|path| path.starts_with(&allowed_root));
                        if !path_allowed {
                            return Response::failure(
                                request.request_id,
                                RpcError::new(
                                    "PATH_OUTSIDE_APPLICATION_ROOTS",
                                    "application path is outside the fake Executor manifest roots",
                                ),
                            );
                        }
                        let _ = received_tx.send(input.clone());
                        Response::success(
                            request.request_id,
                            json!({
                                "applicationPath": input["applicationPath"],
                                "executable": server_application.join("Contents/MacOS/Example"),
                                "pids": [],
                                "inspection": {"accessibilityTrusted": null, "processes": []},
                                "inspectedAt": 123,
                            }),
                        )
                    }
                    _ => Response::failure(
                        request.request_id,
                        RpcError::new("UNKNOWN_ACTION", request.action),
                    ),
                })
                .unwrap();
        });
        for _ in 0..100 {
            if socket.exists() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }

        let controller = Controller::open_with_id(
            JsonStore::new(directory.path().join("controller.json")),
            Some("controller-local".to_owned()),
        )
        .unwrap();
        let registered = controller.handle(Request::new(
            "executor.register",
            json!({
                "executorId": "executor-recovery",
                "endpoint": {"transport": "local", "socket": socket}
            }),
        ));
        assert!(registered.ok, "{:?}", registered.error);
        let session = controller.handle(Request::new(
            "session.put",
            json!({
                "apiVersion": "machine-fabric.dev/v1",
                "metadata": {"id": "recovery-session", "labels": {}, "createdAt": 1, "updatedAt": 1},
                "objective": "exercise read-only recovery inspection",
                "state": "active"
            }),
        ));
        assert!(session.ok, "{:?}", session.error);

        let input = json!({
            "applicationPath": application,
            "requestPermission": false,
            "recoveryInspection": true
        });
        let invoked = controller.handle(Request::new(
            "capability.invoke",
            json!({
                "executorId": "executor-recovery",
                "capability": "ui.native-inspect",
                "workspaceSessionId": "recovery-session",
                "owner": "luna",
                "idempotencyKey": "recovery-inspect-1",
                "input": input
            }),
        ));
        assert!(invoked.ok, "{:?}", invoked.error);
        let delivered = received_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        assert_eq!(
            delivered,
            json!({
                "applicationPath": application,
                "requestPermission": false,
                "recoveryInspection": true
            })
        );
        assert!(delivered.get("_workspaceSessionId").is_none());
        assert!(delivered.get("_authority").is_none());

        let denied = controller.handle(Request::new(
            "capability.invoke",
            json!({
                "executorId": "executor-recovery",
                "capability": "ui.native-inspect",
                "workspaceSessionId": "recovery-session",
                "owner": "luna",
                "idempotencyKey": "recovery-inspect-invalid-1",
                "input": {
                    "applicationPath": application,
                    "requestPermission": false,
                    "recoveryInspection": true,
                    "expression": "document.body.innerText"
                }
            }),
        ));
        assert!(
            !denied.ok,
            "arbitrary business keys must fail Controller schema validation"
        );
        assert!(received_rx.try_recv().is_err());

        let outside_application = directory.path().join("Outside.app");
        std::fs::create_dir_all(&outside_application).unwrap();
        let outside = controller.handle(Request::new(
            "capability.invoke",
            json!({
                "executorId": "executor-recovery",
                "capability": "ui.native-inspect",
                "workspaceSessionId": "recovery-session",
                "owner": "luna",
                "idempotencyKey": "recovery-inspect-outside-root",
                "input": {
                    "applicationPath": outside_application,
                    "requestPermission": false,
                    "recoveryInspection": true
                }
            }),
        ));
        assert_eq!(
            outside.error.unwrap().code,
            "PATH_OUTSIDE_APPLICATION_ROOTS"
        );
        assert!(received_rx.try_recv().is_err());

        let unauthorized = controller.handle(Request::new(
            "capability.invoke",
            json!({
                "executorId": "executor-recovery",
                "capability": "ui.native-inspect",
                "workspaceSessionId": "missing-session",
                "owner": "luna",
                "idempotencyKey": "recovery-inspect-invalid-2",
                "input": {
                    "applicationPath": application,
                    "requestPermission": false,
                    "recoveryInspection": true
                }
            }),
        ));
        assert_eq!(unauthorized.error.unwrap().code, "SESSION_NOT_FOUND");
        assert!(received_rx.try_recv().is_err());
    }

    #[test]
    fn readiness_wait_polls_until_the_executor_reports_ready() {
        let directory = tempfile::tempdir().unwrap();
        let socket = directory.path().join("readiness.sock");
        let calls = Arc::new(AtomicUsize::new(0));
        let server_calls = Arc::clone(&calls);
        let server_socket = socket.clone();
        std::thread::spawn(move || {
            RpcServer::new(server_socket).serve(move |request| {
            let call = server_calls.fetch_add(1, Ordering::SeqCst);
            Response::success(request.request_id, json!({
                "id": "process-1", "state": "running",
                "readiness": {"state": if call == 0 { "starting" } else { "ready" }, "attempts": call + 1}
            }))
        }).unwrap()
        });
        for _ in 0..100 {
            if socket.exists() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let endpoint: ExecutorEndpoint =
            serde_json::from_value(json!({"transport": "local", "socket": socket})).unwrap();
        let ready = wait_for_process_readiness(
            &endpoint,
            &json!({"processId": "process-1", "readinessTimeoutMs": 2_000}),
            json!({"id": "process-1", "state": "running", "readiness": {"state": "starting", "attempts": 0}}),
        ).unwrap();
        assert_eq!(ready["readiness"]["state"], "ready");
        assert!(calls.load(Ordering::SeqCst) >= 2);
    }

    #[test]
    fn driver_ttl_is_not_silently_capped_at_five_minutes() {
        let directory = tempfile::tempdir().unwrap();
        let controller =
            Controller::open(JsonStore::new(directory.path().join("controller.json"))).unwrap();
        let acquired = controller.handle(Request::new(
            "driver.take",
            json!({"resource": "workspace:test", "owner": "agent", "ttlMs": 900_000}),
        ));
        assert!(acquired.ok, "{:?}", acquired.error);
        let lease = acquired.result.unwrap();
        assert_eq!(
            lease["expiresAt"].as_u64().unwrap() - lease["acquiredAt"].as_u64().unwrap(),
            900_000
        );
        let renewed = controller.handle(Request::new(
            "driver.renew",
            json!({"resource": "workspace:test", "owner": "agent", "token": lease["token"], "ttlMs": 900_000}),
        ));
        let lease = renewed.result.unwrap();
        assert_eq!(
            lease["expiresAt"].as_u64().unwrap() - lease["updatedAt"].as_u64().unwrap(),
            900_000
        );
    }

    #[test]
    fn controller_relays_artifacts_between_executors_without_hostnames() {
        let directory = tempfile::tempdir().unwrap();
        let source_root = directory.path().join("source");
        let destination_root = directory.path().join("destination");
        std::fs::create_dir_all(&source_root).unwrap();
        std::fs::create_dir_all(&destination_root).unwrap();
        std::fs::write(
            source_root.join("chunk.js"),
            vec![7_u8; 2 * 1024 * 1024 + 17],
        )
        .unwrap();
        let source_runtime =
            Arc::new(crate::ExecutorRuntime::new("source", vec![source_root.clone()]).unwrap());
        let destination_runtime = Arc::new(
            crate::ExecutorRuntime::new("destination", vec![destination_root.clone()]).unwrap(),
        );
        let source_socket = directory.path().join("source.sock");
        let destination_socket = directory.path().join("destination.sock");
        for (runtime, socket) in [
            (source_runtime, source_socket.clone()),
            (destination_runtime, destination_socket.clone()),
        ] {
            std::thread::spawn(move || {
                RpcServer::new(socket)
                    .serve(move |request| runtime.handle(request))
                    .unwrap()
            });
        }
        for _ in 0..100 {
            if source_socket.exists() && destination_socket.exists() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let controller =
            Controller::open(JsonStore::new(directory.path().join("controller.json"))).unwrap();
        for (id, socket) in [
            ("source", source_socket),
            ("destination", destination_socket),
        ] {
            assert!(controller.handle(Request::new("executor.register", json!({"executorId": id, "endpoint": {"transport": "local", "socket": socket}}))).ok);
        }
        let transferred = controller.handle(Request::new(
            "artifact.transfer",
            json!({
                "source": {"executorId": "source", "path": source_root},
                "destination": {"executorId": "destination", "path": destination_root.join("copy")},
                "mode": "mirror"
            }),
        ));
        assert!(transferred.ok, "{:?}", transferred.error);
        let transferred = transferred.result.unwrap();
        assert_eq!(transferred["transport"], "archive");
        assert_eq!(transferred["compression"], "gzip");
        assert_eq!(
            transferred["transfer"]["transferredBytes"],
            transferred["archiveSize"]
        );
        assert!(transferred["transfer"]["chunks"].as_u64().unwrap() >= 1);
        assert!(
            transferred["transfer"]["encodedBytes"].as_u64().unwrap()
                >= transferred["archiveSize"].as_u64().unwrap()
        );
        assert!(transferred["transfer"].get("relayDurationMs").is_some());
        assert!(transferred["transfer"].get("commitDurationMs").is_some());
        assert!(transferred["transfer"].get("totalDurationMs").is_some());
        assert!(
            transferred["archiveSize"].as_u64().unwrap() < transferred["size"].as_u64().unwrap()
        );
        assert_eq!(
            std::fs::metadata(destination_root.join("copy/chunk.js"))
                .unwrap()
                .len(),
            2 * 1024 * 1024 + 17
        );
        let reverse = controller.handle(Request::new(
            "artifact.transfer",
            json!({
                "source": {"executorId": "destination", "path": destination_root.join("copy")},
                "destination": {"executorId": "source", "path": source_root.join("roundtrip")},
                "mode": "mirror"
            }),
        ));
        assert!(reverse.ok, "{:?}", reverse.error);
        assert_eq!(
            std::fs::metadata(source_root.join("roundtrip/chunk.js"))
                .unwrap()
                .len(),
            2 * 1024 * 1024 + 17
        );
    }

    #[test]
    fn registers_and_calls_a_peer_controller_independently_of_transport_role() {
        let directory = tempfile::tempdir().unwrap();
        let socket = directory.path().join("peer-controller.sock");
        let server_socket = socket.clone();
        std::thread::spawn(move || {
            RpcServer::new(server_socket)
                .serve(|request| {
                    Response::success(
                        request.request_id,
                        json!({"peer": "ready", "controller": {"id": "peer-b", "status": "ready"}}),
                    )
                })
                .unwrap();
        });
        for _ in 0..100 {
            if socket.exists() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let controller = Arc::new(
            Controller::open(JsonStore::new(directory.path().join("controller.json"))).unwrap(),
        );
        let mismatched = controller.handle(Request::new(
            "controller.register",
            json!({
                "controllerId": "wrong-peer",
                "endpoint": {"transport": "local", "socket": socket}
            }),
        ));
        assert_eq!(
            mismatched.error.unwrap().code,
            "CONTROLLER_IDENTITY_MISMATCH"
        );
        let registered = controller.handle(Request::new(
            "controller.register",
            json!({
                "controllerId": "peer-b",
                "endpoint": {"transport": "local", "socket": socket}
            }),
        ));
        assert!(registered.ok, "{:?}", registered.error);
        let called = controller.handle(Request::new(
            "controller.call",
            json!({"controllerId": "peer-b", "action": "ping", "params": {}}),
        ));
        assert!(called.ok, "{:?}", called.error);
        assert_eq!(called.result.unwrap()["peer"], "ready");
    }

    #[test]
    fn executor_registration_rejects_an_endpoint_with_another_identity() {
        let directory = tempfile::tempdir().unwrap();
        let socket = directory.path().join("peer-executor.sock");
        let server_socket = socket.clone();
        std::thread::spawn(move || {
            RpcServer::new(server_socket)
                .serve(|request| {
                    Response::success(
                        request.request_id,
                        json!({
                            "executorId": "executor-b",
                            "status": "ready",
                            "capabilities": [],
                            "allowedRoots": []
                        }),
                    )
                })
                .unwrap();
        });
        for _ in 0..100 {
            if socket.exists() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let controller =
            Controller::open(JsonStore::new(directory.path().join("controller.json"))).unwrap();
        let mismatched = controller.handle(Request::new(
            "executor.register",
            json!({
                "executorId": "wrong-executor",
                "endpoint": {"transport": "local", "socket": socket}
            }),
        ));
        assert_eq!(mismatched.error.unwrap().code, "EXECUTOR_IDENTITY_MISMATCH");
        let registered = controller.handle(Request::new(
            "executor.register",
            json!({
                "executorId": "executor-b",
                "endpoint": {"transport": "local", "socket": socket}
            }),
        ));
        assert!(registered.ok, "{:?}", registered.error);
    }

    #[test]
    fn controller_identity_persists_across_restart() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("controller.json");
        let first =
            Controller::open_with_id(JsonStore::new(&path), Some("node-a".to_owned())).unwrap();
        assert_eq!(first.id, "node-a");
        drop(first);
        let reopened = Controller::open(JsonStore::new(path)).unwrap();
        assert_eq!(reopened.id, "node-a");
    }

    #[test]
    fn session_handoff_moves_authority_and_routes_through_old_home() {
        let directory = tempfile::tempdir().unwrap();
        let controller_b = Arc::new(
            Controller::open_with_id(
                JsonStore::new(directory.path().join("b.json")),
                Some("node-b".to_owned()),
            )
            .unwrap(),
        );
        let socket_b = directory.path().join("b.sock");
        let server_b = Arc::clone(&controller_b);
        let listen_b = socket_b.clone();
        std::thread::spawn(move || {
            RpcServer::new(listen_b)
                .serve(move |request| server_b.handle(request))
                .unwrap();
        });
        for _ in 0..100 {
            if socket_b.exists() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let controller_a = Controller::open_with_id(
            JsonStore::new(directory.path().join("a.json")),
            Some("node-a".to_owned()),
        )
        .unwrap();
        assert!(
            controller_a
                .handle(Request::new(
                    "controller.register",
                    json!({"controllerId": "node-b", "endpoint": {"transport": "local", "socket": socket_b}}),
                ))
                .ok
        );
        let session = controller_a.handle(Request::new(
            "session.put",
            json!({
                "apiVersion": "machine-fabric.dev/v1",
                "metadata": {"id": "session-1", "labels": {}, "createdAt": 1, "updatedAt": 1},
                "objective": "test",
                "state": "active"
            }),
        ));
        assert_eq!(
            session.result.unwrap()["authority"]["controllerId"],
            "node-a"
        );
        let submitted = controller_a.handle(Request::new(
            "task.submit",
            json!({
                "workspaceSessionId": "session-1",
                "executorId": "executor-1",
                "capability": "test",
                "input": {},
                "idempotencyKey": "handoff-task"
            }),
        ));
        let task_id = submitted.result.unwrap()["task"]["id"]
            .as_str()
            .unwrap()
            .to_owned();
        for state in ["running", "succeeded"] {
            assert!(
                controller_a
                    .handle(Request::new(
                        "task.transition",
                        json!({"taskId": task_id, "state": state})
                    ))
                    .ok
            );
        }
        let moved = controller_a.handle(Request::new(
            "session.handoff",
            json!({"sessionId": "session-1", "targetControllerId": "node-b"}),
        ));
        assert!(moved.ok, "{:?}", moved.error);
        assert_eq!(moved.result.unwrap()["authority"]["epoch"], 2);
        assert_eq!(
            controller_b
                .handle(Request::new("task.get", json!({"taskId": task_id})))
                .result
                .unwrap()["state"],
            "succeeded"
        );
        let transitioned = controller_a.handle(Request::new(
            "session.transition",
            json!({"sessionId": "session-1", "state": "completed"}),
        ));
        assert!(transitioned.ok, "{:?}", transitioned.error);
        assert_eq!(transitioned.result.unwrap()["state"], "completed");
        assert_eq!(
            controller_b
                .handle(Request::new(
                    "session.get",
                    json!({"sessionId": "session-1"})
                ))
                .result
                .unwrap()["state"],
            "completed"
        );
    }

    #[test]
    fn session_gate_prevents_mutation_from_crossing_a_handoff() {
        let directory = tempfile::tempdir().unwrap();
        let socket = directory.path().join("target.sock");
        let server_socket = socket.clone();
        let (accept_started_tx, accept_started_rx) = mpsc::channel();
        let (release_accept_tx, release_accept_rx) = mpsc::channel();
        let release_accept_rx = Arc::new(Mutex::new(release_accept_rx));
        std::thread::spawn(move || {
            RpcServer::new(server_socket)
                .serve(move |request| match request.action.as_str() {
                    "session.accept-handoff" => {
                        let _ = accept_started_tx.send(());
                        release_accept_rx
                            .lock()
                            .expect("release receiver")
                            .recv()
                            .expect("handoff release");
                        Response::success(request.request_id, json!({"accepted": true}))
                    }
                    "session.transition" => Response::success(
                        request.request_id,
                        json!({"id": "session-gated", "state": "completed"}),
                    ),
                    _ => Response::success(
                        request.request_id,
                        json!({"controller": {"id": "node-b", "status": "ready"}}),
                    ),
                })
                .unwrap();
        });
        for _ in 0..100 {
            if socket.exists() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let controller = Arc::new(
            Controller::open_with_id(
                JsonStore::new(directory.path().join("source.json")),
                Some("node-a".to_owned()),
            )
            .unwrap(),
        );
        assert!(
            controller
                .handle(Request::new(
                    "controller.register",
                    json!({"controllerId": "node-b", "endpoint": {"transport": "local", "socket": socket}}),
                ))
                .ok
        );
        assert!(
            controller
                .handle(Request::new(
                    "session.put",
                    json!({
                        "apiVersion": "machine-fabric.dev/v1",
                        "metadata": {"id": "session-gated", "labels": {}, "createdAt": 1, "updatedAt": 1},
                        "objective": "test gate",
                        "state": "active"
                    }),
                ))
                .ok
        );
        let handoff_controller = Arc::clone(&controller);
        let handoff = std::thread::spawn(move || {
            handoff_controller.handle(Request::new(
                "session.handoff",
                json!({"sessionId": "session-gated", "targetControllerId": "node-b"}),
            ))
        });
        accept_started_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("handoff reached target");
        let transition_controller = Arc::clone(&controller);
        let (transition_tx, transition_rx) = mpsc::channel();
        std::thread::spawn(move || {
            let response = transition_controller.handle(Request::new(
                "session.transition",
                json!({"sessionId": "session-gated", "state": "completed"}),
            ));
            transition_tx.send(response).unwrap();
        });
        assert!(
            transition_rx
                .recv_timeout(Duration::from_millis(50))
                .is_err()
        );
        release_accept_tx.send(()).unwrap();
        assert!(handoff.join().unwrap().ok);
        let transitioned = transition_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("transition unblocked after handoff");
        assert!(transitioned.ok, "{:?}", transitioned.error);
    }

    #[test]
    fn handoff_requires_acknowledgement_before_completion() {
        let directory = tempfile::tempdir().unwrap();
        let controller =
            Controller::open(JsonStore::new(directory.path().join("state.json"))).unwrap();
        let created = controller.handle(Request::new(
            "handoff.create",
            json!({
                "id": "handoff-1",
                "workspaceSessionId": "session-1",
                "objective": "accept",
                "from": {"role": "coding"},
                "to": {"role": "gui-acceptance"},
                "createdAt": 0
            }),
        ));
        assert!(created.ok);
        let premature = controller.handle(Request::new(
            "handoff.complete",
            json!({"handoffId": "handoff-1"}),
        ));
        assert_eq!(premature.error.unwrap().code, "HANDOFF_NOT_ACKNOWLEDGED");
        assert!(
            controller
                .handle(Request::new(
                    "handoff.acknowledge",
                    json!({"handoffId": "handoff-1"}),
                ))
                .ok
        );
        assert!(
            controller
                .handle(Request::new(
                    "handoff.complete",
                    json!({"handoffId": "handoff-1"}),
                ))
                .ok
        );
    }

    #[test]
    fn transaction_journal_is_idempotent_and_fenced() {
        let directory = tempfile::tempdir().unwrap();
        let controller =
            Controller::open(JsonStore::new(directory.path().join("state.json"))).unwrap();
        let begin = json!({
            "workspaceSessionId": "session-1",
            "idempotencyKey": "publish-1",
            "target": "client/current",
            "generationId": "generation-1",
            "leaseFence": 7
        });
        let first = controller.handle(Request::new("transaction.begin", begin.clone()));
        assert!(first.ok);
        let transaction_id = first.result.unwrap()["transaction"]["id"]
            .as_str()
            .unwrap()
            .to_owned();
        let reused = controller.handle(Request::new("transaction.begin", begin));
        assert!(reused.result.unwrap()["reused"].as_bool().unwrap());
        let stale = controller.handle(Request::new(
            "transaction.record",
            json!({
                "transactionId": transaction_id,
                "step": "materialize",
                "state": "started",
                "fence": 6
            }),
        ));
        assert_eq!(stale.error.unwrap().code, "STALE_FENCING_TOKEN");
        let recorded = controller.handle(Request::new(
            "transaction.record",
            json!({
                "transactionId": transaction_id,
                "step": "materialize",
                "state": "succeeded",
                "fence": 7,
                "outputDigest": "sha256:ok"
            }),
        ));
        assert!(recorded.ok);
        let activated = controller.handle(Request::new(
            "transaction.record",
            json!({
                "transactionId": transaction_id,
                "step": "activate",
                "state": "succeeded",
                "fence": 7,
                "previousGenerationId": "generation-0"
            }),
        ));
        assert_eq!(
            activated.result.unwrap()["previousGenerationId"],
            "generation-0"
        );
    }

    #[test]
    fn approvals_are_exact_expiring_objects() {
        let directory = tempfile::tempdir().unwrap();
        let controller =
            Controller::open(JsonStore::new(directory.path().join("state.json"))).unwrap();
        let requested = controller.handle(Request::new(
            "approval.request",
            json!({"digest": "sha256:exact", "owner": "agent", "reason": "test"}),
        ));
        assert!(requested.ok);
        let id = requested.result.unwrap()["id"].as_str().unwrap().to_owned();
        let approved = controller.handle(Request::new(
            "approval.approve",
            json!({"approvalId": id, "ttlMs": 1000}),
        ));
        assert_eq!(approved.result.unwrap()["state"], "approved");
        let duplicate =
            controller.handle(Request::new("approval.approve", json!({"approvalId": id})));
        assert_eq!(duplicate.error.unwrap().code, "APPROVAL_NOT_PENDING");
    }

    #[test]
    fn native_inspection_schema_accepts_desktop_lease_without_opening_other_fields() {
        let schema = crate::executor::recovery_inspection_test_contract().input_schema;
        let legacy = json!({"applicationPath": "/fixture/Example.app"});
        assert!(validate_schema(&schema, &legacy, "input").is_ok());
        let scoped = json!({
            "applicationPath": "/fixture/Example.app",
            "_desktop": {"owner": "fixture-owner", "token": "fixture-token"}
        });
        assert!(validate_schema(&schema, &scoped, "input").is_ok());
        for metadata in [
            json!({"owner": "fixture-owner"}),
            json!({"owner": 42, "token": "fixture-token"}),
            json!({"owner": "fixture-owner", "token": "fixture-token", "bypass": true}),
        ] {
            let mut invalid = legacy.clone();
            invalid["_desktop"] = metadata;
            assert!(validate_schema(&schema, &invalid, "input").is_err());
        }
        let mut invalid = scoped;
        invalid["expression"] = json!("unexpected script");
        assert!(validate_schema(&schema, &invalid, "input").is_err());
    }

    #[test]
    fn capability_schema_validation_checks_required_types_and_bounds() {
        let schema = json!({
            "type": "object",
            "required": ["port", "args"],
            "properties": {
                "port": {"type": "integer", "minimum": 1, "maximum": 65535},
                "args": {"type": "array", "items": {"type": "string"}}
            },
            "additionalProperties": false
        });
        assert!(
            validate_schema(&schema, &json!({"port": 9222, "args": ["--safe"]}), "input").is_ok()
        );
        assert_eq!(
            validate_schema(&schema, &json!({"port": 0, "args": ["--safe"]}), "input")
                .unwrap_err()
                .code,
            "SCHEMA_VALIDATION_FAILED"
        );
        assert!(validate_schema(&schema, &json!({"port": 9222}), "input").is_err());
        assert!(validate_schema(&schema, &json!({"port": 9222, "args": [7]}), "input").is_err());
    }

    #[test]
    fn generation_identity_and_state_transitions_are_enforced() {
        let directory = tempfile::tempdir().unwrap();
        let controller =
            Controller::open(JsonStore::new(directory.path().join("state.json"))).unwrap();
        let generation = json!({
            "id": "g1", "workspaceSessionId": "s1", "applicationType": "application",
            "root": "/state/g1", "state": "materializing",
            "baseline": {"digest": "sha256:base", "source": "/baseline"},
            "appliedArtifacts": [], "digest": "sha256:base", "createdAt": 1
        });
        assert!(
            controller
                .handle(Request::new("generation.put", generation.clone()))
                .ok
        );
        let mut active = generation;
        active["state"] = Value::String("active".to_owned());
        let invalid = controller.handle(Request::new("generation.put", active));
        assert_eq!(invalid.error.unwrap().code, "INVALID_GENERATION_STATE");
    }

    #[test]
    fn native_inspection_task_output_retains_only_a_bounded_summary() {
        let output = json!({
            "applicationPath": "/state/App.app",
            "pids": [42],
            "inspection": {
                "accessibilityTrusted": true,
                "processes": [{"pid": 42, "windows": [{"children": [null, null]}]}]
            },
            "inspectedAt": 123
        });
        let compact = retained_task_output("ui.native-inspect", &output);
        assert_eq!(compact["inspection"]["accessibilityTrusted"], true);
        assert_eq!(compact["inspection"]["processCount"], 1);
        assert!(compact["inspection"].get("processes").is_none());
        assert_eq!(retained_task_output("ui.evaluate", &output), output);
    }

    #[test]
    fn live_status_and_ping_identify_the_running_binary() {
        let directory = tempfile::tempdir().unwrap();
        let controller =
            Controller::open(JsonStore::new(directory.path().join("state.json"))).unwrap();
        for action in ["ping", "status"] {
            let response = controller.dispatch(action, json!({})).unwrap();
            assert_eq!(
                response["controller"]["runtimeVersion"],
                env!("CARGO_PKG_VERSION")
            );
            assert_eq!(response["controller"]["pid"], std::process::id());
        }
    }

    #[test]
    fn task_list_is_bounded_and_preserves_active_inputs() {
        let directory = tempfile::tempdir().unwrap();
        let controller =
            Controller::open(JsonStore::new(directory.path().join("state.json"))).unwrap();
        let active = controller
            .tasks
            .lock()
            .unwrap()
            .submit(
                "session",
                "executor",
                "command.run",
                json!({"argv":["echo"]}),
                "active",
            )
            .0;
        let terminal = controller
            .tasks
            .lock()
            .unwrap()
            .submit(
                "session",
                "executor",
                "filesystem.read",
                json!({"path":"/tmp"}),
                "done",
            )
            .0;
        controller
            .tasks
            .lock()
            .unwrap()
            .transition(&terminal.id, TaskState::Running, None, None)
            .unwrap();
        controller
            .tasks
            .lock()
            .unwrap()
            .transition(
                &terminal.id,
                TaskState::Succeeded,
                Some(json!({"blob":"hidden"})),
                None,
            )
            .unwrap();
        let page = controller.handle(Request::new("task.list", json!({"limit":1,"cursor":0})));
        assert!(page.ok, "{:?}", page.error);
        let page = page.result.unwrap();
        assert_eq!(page["tasks"].as_array().unwrap().len(), 1);
        assert_eq!(page["total"].as_u64(), Some(2));
        let active_summary = task_summary(&active);
        assert!(active_summary.get("input").is_none());
        assert_eq!(active_summary["eventCount"], 1);
        let terminal_summary = task_summary(&terminal);
        assert!(terminal_summary.get("output").is_none());
        let mut noisy = terminal.clone();
        noisy.error = Some(machine_fabric_schema::TaskError {
            code: "ERR".to_owned(),
            message: "m".repeat(TASK_SUMMARY_TEXT_LIMIT * 4),
            retryable: true,
            details: Value::Null,
        });
        assert_eq!(
            task_summary(&noisy)["error"]["message"]
                .as_str()
                .unwrap()
                .len(),
            TASK_SUMMARY_TEXT_LIMIT
        );
    }

    #[test]
    fn status_and_ping_do_not_serialize_large_terminal_payloads() {
        let directory = tempfile::tempdir().unwrap();
        let controller = Arc::new(
            Controller::open(JsonStore::new(directory.path().join("state.json"))).unwrap(),
        );
        let task = controller
            .tasks
            .lock()
            .unwrap()
            .submit(
                "session",
                "executor",
                "artifact.relay.archive.read",
                Value::Null,
                "large-status",
            )
            .0;
        controller
            .tasks
            .lock()
            .unwrap()
            .transition(&task.id, TaskState::Running, None, None)
            .unwrap();
        controller
            .tasks
            .lock()
            .unwrap()
            .transition(
                &task.id,
                TaskState::Succeeded,
                Some(json!({"archive":"x".repeat(2 * 1024 * 1024)})),
                None,
            )
            .unwrap();
        let status_controller = Arc::clone(&controller);
        let status_thread = std::thread::spawn(move || {
            status_controller.handle(Request::new("status", Value::Null))
        });
        let started = Instant::now();
        let ping = controller.handle(Request::new("ping", Value::Null));
        assert!(ping.ok, "{:?}", ping.error);
        assert!(started.elapsed() < Duration::from_secs(1));
        let status = status_thread.join().unwrap();
        assert!(status.ok, "{:?}", status.error);
        assert!(
            status.result.unwrap()["tasks"]["tasks"][0]
                .get("output")
                .is_none()
        );
    }

    #[test]
    fn payload_locator_is_portable_and_strict() {
        let directory = tempfile::tempdir().unwrap();
        let store = JsonStore::new(directory.path().join("controller.json"));
        let bytes = br#"{"payload":"exact"}"#;
        let reference = write_task_payload(&store, bytes).unwrap();
        assert!(!reference.locator.contains(':'));
        assert_eq!(
            read_task_payload(&store, &reference).unwrap(),
            json!({"payload":"exact"})
        );
        for locator in [
            "../payload.json".to_owned(),
            "/tmp/payload.json".to_owned(),
            format!("task-payloads/{}.json:stream", &reference.digest[7..]),
        ] {
            let mut bad = reference.clone();
            bad.locator = locator;
            assert!(read_task_payload(&store, &bad).is_err());
        }
    }

    #[cfg(unix)]
    #[test]
    fn prior_colon_payload_locator_remains_hash_checked() {
        let directory = tempfile::tempdir().unwrap();
        let store = JsonStore::new(directory.path().join("controller.json"));
        let mut reference = write_task_payload(&store, br#"{"old":true}"#).unwrap();
        let old = format!("task-payloads/{}.json", reference.digest);
        fs::rename(
            directory.path().join(&reference.locator),
            directory.path().join(&old),
        )
        .unwrap();
        reference.locator = old;
        assert_eq!(
            read_task_payload(&store, &reference).unwrap(),
            json!({"old":true})
        );
        fs::write(directory.path().join(&reference.locator), b"corrupt").unwrap();
        assert!(read_task_payload(&store, &reference).is_err());
    }

    #[test]
    fn terminal_task_payloads_are_externalized_and_hydrated_after_restart() {
        let directory = tempfile::tempdir().unwrap();
        let state_path = directory.path().join("state.json");
        let controller = Controller::open(JsonStore::new(&state_path)).unwrap();
        let task = controller
            .tasks
            .lock()
            .unwrap()
            .submit(
                "session",
                "executor",
                "artifact.relay.archive.read",
                json!({"path":"/tmp"}),
                "payload",
            )
            .0;
        controller
            .tasks
            .lock()
            .unwrap()
            .transition(&task.id, TaskState::Running, None, None)
            .unwrap();
        let large = json!({"archive":"x".repeat(TASK_PAYLOAD_INLINE_LIMIT + 1024)});
        controller
            .tasks
            .lock()
            .unwrap()
            .transition(&task.id, TaskState::Succeeded, Some(large.clone()), None)
            .unwrap();
        controller.persist().unwrap();
        let payloads = directory.path().join("task-payloads");
        assert!(payloads.is_dir());
        assert!(fs::read_dir(payloads).unwrap().next().is_some());
        drop(controller);
        let reopened = Controller::open(JsonStore::new(&state_path)).unwrap();
        let status = reopened.handle(Request::new("status", Value::Null));
        assert!(status.ok, "{:?}", status.error);
        assert!(
            status.result.unwrap()["tasks"]["tasks"][0]
                .get("output")
                .is_none()
        );
        let result = reopened.handle(Request::new("task.get", json!({"taskId":task.id.clone()})));
        assert!(result.ok, "{:?}", result.error);
        assert_eq!(result.result.unwrap()["output"], large);
        let waited = reopened.handle(Request::new(
            "task.wait",
            json!({"taskId":task.id.clone(),"timeoutMs":0}),
        ));
        assert!(waited.ok, "{:?}", waited.error);
        assert_eq!(waited.result.unwrap()["output"], large);
        reopened.persist().unwrap();
        let persisted: Value = serde_json::from_slice(&fs::read(&state_path).unwrap()).unwrap();
        assert!(persisted["tasks"][0]["output"]["$taskPayloadRef"].is_string());

        let locator = persisted["tasks"][0]["outputRef"]["locator"]
            .as_str()
            .unwrap();
        fs::write(directory.path().join(locator), b"corrupt").unwrap();
        let failed = reopened.handle(Request::new("task.get", json!({"taskId":task.id})));
        assert!(!failed.ok);
        assert_eq!(failed.error.unwrap().code, "TASK_PAYLOAD_UNAVAILABLE");
        let failed_wait = reopened.handle(Request::new(
            "task.wait",
            json!({"taskId":task.id,"timeoutMs":0}),
        ));
        assert!(!failed_wait.ok);
        assert_eq!(failed_wait.error.unwrap().code, "TASK_PAYLOAD_UNAVAILABLE");
    }

    #[test]
    fn failed_externalized_input_survives_retry_without_executing_marker() {
        let directory = tempfile::tempdir().unwrap();
        let state_path = directory.path().join("state.json");
        let controller = Controller::open(JsonStore::new(&state_path)).unwrap();
        let original_input = json!({
            "fixture": "clean-task",
            "bytes": "i".repeat(TASK_PAYLOAD_INLINE_LIMIT + 1024)
        });
        let task = controller
            .tasks
            .lock()
            .unwrap()
            .submit(
                "session",
                "executor",
                "artifact.relay.archive.read",
                original_input.clone(),
                "failed-retry",
            )
            .0;
        controller
            .tasks
            .lock()
            .unwrap()
            .transition(&task.id, TaskState::Running, None, None)
            .unwrap();
        controller
            .tasks
            .lock()
            .unwrap()
            .transition(
                &task.id,
                TaskState::Failed,
                None,
                Some(machine_fabric_schema::TaskError {
                    code: "TRANSPORT_UNKNOWN".to_owned(),
                    message: "transport ended before receipt".to_owned(),
                    retryable: true,
                    details: Value::Null,
                }),
            )
            .unwrap();
        controller.persist().unwrap();
        drop(controller);

        let reopened = Controller::open(JsonStore::new(&state_path)).unwrap();
        let stored = reopened
            .tasks
            .lock()
            .unwrap()
            .get(&task.id)
            .unwrap()
            .clone();
        assert!(stored.input.get("$taskPayloadRef").is_some());
        assert!(stored.input_ref.is_some());
        assert_eq!(
            task_with_payload(&reopened.store, &stored).unwrap().input,
            original_input
        );

        let retried = reopened.tasks.lock().unwrap().retry(&task.id).unwrap();
        assert_eq!(retried.state, TaskState::Queued);
        assert!(retried.input.get("$taskPayloadRef").is_some());
        assert_eq!(
            task_with_payload(&reopened.store, &retried).unwrap().input,
            original_input
        );
        reopened.persist().unwrap();
        let after_persist = reopened
            .tasks
            .lock()
            .unwrap()
            .get(&task.id)
            .unwrap()
            .clone();
        assert_eq!(
            task_with_payload(&reopened.store, &after_persist)
                .unwrap()
                .input,
            original_input
        );
    }

    fn deployed_marker_fixture(store: &JsonStore, value: &Value) -> (Value, std::path::PathBuf) {
        let bytes = serde_json::to_vec(value).unwrap();
        let digest = sha256_bytes(&bytes)
            .trim_start_matches("sha256:")
            .to_owned();
        let directory = store.path().with_file_name(format!(
            "{}.payloads",
            store.path().file_name().unwrap().to_string_lossy()
        ));
        fs::create_dir_all(&directory).unwrap();
        let path = directory.join(format!("{digest}.json"));
        fs::write(&path, &bytes).unwrap();
        (
            json!({"$machineFabricPayload":{"sha256":digest,"bytes":bytes.len()}}),
            path,
        )
    }

    #[test]
    fn deployed_marker_migration_get_wait_reused_and_restart_are_complete() {
        let directory = tempfile::tempdir().unwrap();
        let store = JsonStore::new(directory.path().join("controller.json"));
        let seed = Controller::open(store.clone()).unwrap();
        let original = json!({"data":"雪".repeat(9000),"bytes":27000});
        let (marker, _) = deployed_marker_fixture(&store, &original);
        let task = seed
            .tasks
            .lock()
            .unwrap()
            .submit(
                "s",
                "e",
                "artifact.relay.archive.read",
                marker.clone(),
                "legacy",
            )
            .0;
        seed.tasks
            .lock()
            .unwrap()
            .transition(&task.id, TaskState::Running, None, None)
            .unwrap();
        seed.tasks
            .lock()
            .unwrap()
            .transition(&task.id, TaskState::Succeeded, Some(marker), None)
            .unwrap();
        seed.persist().unwrap();
        drop(seed);
        let controller = Controller::open(store.clone()).unwrap();
        for action in ["task.get", "task.wait"] {
            let r = controller.handle(Request::new(
                action,
                json!({"taskId":task.id,"timeoutMs":0}),
            ));
            assert!(r.ok, "{:?}", r.error);
            let v = r.result.unwrap();
            assert_eq!(v["input"], original);
            assert_eq!(v["output"], original);
            assert!(v.get("Ok").is_none());
        }
        let reused=controller.handle(Request::new("task.submit",json!({"workspaceSessionId":"s","executorId":"e","capability":"artifact.relay.archive.read","input":original,"idempotencyKey":"legacy"})));
        assert!(reused.ok, "{:?}", reused.error);
        let reused = reused.result.unwrap();
        assert_eq!(reused["reused"], true);
        assert_eq!(reused["task"]["output"], original);
        let state = store.load().unwrap();
        let reference = state.tasks[0].output_ref.as_ref().unwrap();
        let sidecar = directory.path().join(&reference.locator);
        assert_eq!(state.tasks[0].state, TaskState::Succeeded);
        let size = fs::metadata(store.path()).unwrap().len();
        controller.persist().unwrap();
        drop(controller);
        let controller = Controller::open(store.clone()).unwrap();
        controller.persist().unwrap();
        assert_eq!(fs::metadata(store.path()).unwrap().len(), size);
        fs::write(&sidecar, b"corrupt").unwrap();
        for action in ["task.get", "task.wait"] {
            let r = controller.handle(Request::new(
                action,
                json!({"taskId":task.id,"timeoutMs":0}),
            ));
            assert_eq!(r.error.unwrap().code, "TASK_PAYLOAD_UNAVAILABLE");
        }
    }

    #[test]
    fn deployed_marker_missing_corrupt_digest_paths_and_active_input_fail_closed() {
        let directory = tempfile::tempdir().unwrap();
        let store = JsonStore::new(directory.path().join("controller.json"));
        let original = json!({"data":"x".repeat(20000)});
        let (marker, path) = deployed_marker_fixture(&store, &original);
        let mut table = TaskTable::default();
        table.submit("s", "e", "relay", marker.clone(), "k");
        store
            .save(&FabricState {
                tasks: table.snapshot(),
                ..Default::default()
            })
            .unwrap();
        let pristine = fs::read(store.path()).unwrap();
        let saved = fs::read(&path).unwrap();
        fs::write(&path, vec![b'x'; saved.len()]).unwrap();
        assert!(Controller::open(store.clone()).is_err());
        assert_eq!(fs::read(store.path()).unwrap(), pristine);
        fs::remove_file(&path).unwrap();
        assert!(Controller::open(store.clone()).is_err());
        assert_eq!(fs::read(store.path()).unwrap(), pristine);
        fs::write(&path, &saved).unwrap();
        let mut bad = marker.clone();
        bad["$machineFabricPayload"]["sha256"] = json!("../escape");
        assert!(deployed_payload(&store, &bad).is_err());
        bad = marker.clone();
        bad["$machineFabricPayload"]["bytes"] = json!(1);
        assert!(deployed_payload(&store, &bad).is_err());
        #[cfg(unix)]
        {
            fs::remove_file(&path).unwrap();
            let target = directory.path().join("outside.json");
            fs::write(&target, &saved).unwrap();
            std::os::unix::fs::symlink(&target, &path).unwrap();
            assert!(deployed_payload(&store, &marker).is_err());
            fs::remove_file(&path).unwrap();
            fs::write(&path, &saved).unwrap();
        }
        let mut tasks = table.snapshot();
        migrate_deployed_task_payloads(&store, &mut tasks).unwrap();
        assert_eq!(tasks[0].state, TaskState::Queued);
        assert_eq!(tasks[0].input, original);
        assert!(tasks[0].input_ref.is_none());
    }

    #[test]
    fn native_compaction_keeps_existing_summary_and_payload_markers() {
        let summary =
            json!({"inspection":{"accessibilityTrusted":true,"processCount":1},"pids":[42]});
        assert_eq!(retained_task_output("ui.native-inspect", &summary), summary);
        let marker = json!({"$machineFabricPayload":{"sha256":"a".repeat(64),"bytes":3}});
        assert_eq!(retained_task_output("ui.native-inspect", &marker), marker);
    }

    #[test]
    fn deployed_failed_retry_and_capability_reused_invoke_actual_fake_executor() {
        let directory = tempfile::tempdir().unwrap();
        let store = JsonStore::new(directory.path().join("controller.json"));
        let socket = directory.path().join("executor.sock");
        let server_socket = socket.clone();
        let (sent, received) = mpsc::channel();
        thread::spawn(move || {
            RpcServer::new(server_socket)
                .serve(move |request| {
                    sent.send(request.params.clone()).unwrap();
                    Response::success(request.request_id, json!({"path":"/fixture","content":"ok","size":2,"digest":"sha256:fixture"}))
                })
                .unwrap()
        });
        for _ in 0..100 {
            if socket.exists() {
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
        let seed = Controller::open_with_id(store.clone(), Some("c".to_owned())).unwrap();
        let session=seed.handle(Request::new("session.put",json!({"apiVersion":"machine-fabric.dev/v1","metadata":{"id":"s","labels":{},"createdAt":1,"updatedAt":1},"objective":"fixture","state":"active"})));
        assert!(session.ok, "{:?}", session.error);
        seed.state.lock().unwrap().executors.push(Executor {
            api_version: "machine-fabric.dev/v1".to_owned(),
            metadata: Metadata {
                id: "e".to_owned(),
                labels: Default::default(),
                created_at: 1,
                updated_at: 1,
            },
            endpoint: ExecutorEndpoint::Local {
                socket: socket.to_string_lossy().into_owned(),
            },
            capabilities: crate::capability_catalog(),
            allowed_roots: vec![],
            health: HealthStatus::Ready,
        });
        let input = json!({"path":format!("/fixture/{}","x".repeat(20000))});
        let output = json!({"content":"原始数据".repeat(5000)});
        let (input_marker, _) = deployed_marker_fixture(&store, &input);
        let (output_marker, _) = deployed_marker_fixture(&store, &output);
        let failed = seed
            .tasks
            .lock()
            .unwrap()
            .submit("s", "e", "filesystem.read", input_marker.clone(), "failed")
            .0;
        let done = seed
            .tasks
            .lock()
            .unwrap()
            .submit("s", "e", "filesystem.read", input_marker, "done")
            .0;
        for task in [&failed, &done] {
            seed.tasks
                .lock()
                .unwrap()
                .transition(&task.id, TaskState::Running, None, None)
                .unwrap();
        }
        seed.tasks
            .lock()
            .unwrap()
            .transition(&failed.id, TaskState::Failed, None, None)
            .unwrap();
        seed.tasks
            .lock()
            .unwrap()
            .transition(&done.id, TaskState::Succeeded, Some(output_marker), None)
            .unwrap();
        seed.persist().unwrap();
        drop(seed);
        let controller = Controller::open(store.clone()).unwrap();
        let invoke = |key: &str, input: Value| {
            controller.handle(Request::new("capability.invoke",json!({"workspaceSessionId":"s","executorId":"e","capability":"filesystem.read","owner":"agent","idempotencyKey":key,"input":input})))
        };
        let reused = invoke("done", input.clone());
        assert!(reused.ok, "{:?}", reused.error);
        assert_eq!(reused.result.unwrap()["result"], output);
        assert!(received.try_recv().is_err());
        let mismatch = invoke("failed", json!({"path":"/other"}));
        assert_eq!(mismatch.error.unwrap().code, "TASK_RETRY_INPUT_MISMATCH");
        assert!(received.try_recv().is_err());
        let original_ref = controller
            .tasks
            .lock()
            .unwrap()
            .get(&failed.id)
            .unwrap()
            .input_ref
            .clone()
            .unwrap();
        let original_path = directory.path().join(original_ref.locator);
        let original_bytes = fs::read(&original_path).unwrap();
        fs::write(&original_path, b"corrupt input").unwrap();
        let corrupt_retry = invoke("failed", input.clone());
        assert_eq!(
            corrupt_retry.error.unwrap().code,
            "TASK_PAYLOAD_UNAVAILABLE"
        );
        assert_eq!(
            controller
                .tasks
                .lock()
                .unwrap()
                .get(&failed.id)
                .unwrap()
                .state,
            TaskState::Failed
        );
        assert!(received.try_recv().is_err());
        fs::write(&original_path, original_bytes).unwrap();
        let retried = invoke("failed", input.clone());
        assert!(retried.ok, "{:?}", retried.error);
        assert_eq!(
            received.recv_timeout(Duration::from_secs(2)).unwrap(),
            input
        );
        assert_eq!(retried.result.unwrap()["task"]["input"], input);
        // Corruption prevents an otherwise allowed retry before dispatch/state transition.
        let ref_path = controller
            .tasks
            .lock()
            .unwrap()
            .get(&done.id)
            .unwrap()
            .output_ref
            .as_ref()
            .unwrap()
            .locator
            .clone();
        fs::write(directory.path().join(ref_path), b"bad").unwrap();
        let failed_reuse = invoke("done", input);
        assert_eq!(failed_reuse.error.unwrap().code, "TASK_PAYLOAD_UNAVAILABLE");
        assert!(received.try_recv().is_err());
    }

    #[test]
    fn legacy_inline_state_becomes_single_reference_owner_after_first_persist() {
        let directory = tempfile::tempdir().unwrap();
        let state_path = directory.path().join("state.json");
        let seed = Controller::open(JsonStore::new(&state_path)).unwrap();
        let task = seed
            .tasks
            .lock()
            .unwrap()
            .submit(
                "session",
                "executor",
                "artifact.relay.archive.read",
                Value::Null,
                "legacy-inline",
            )
            .0;
        seed.tasks
            .lock()
            .unwrap()
            .transition(&task.id, TaskState::Running, None, None)
            .unwrap();
        seed.tasks
            .lock()
            .unwrap()
            .transition(
                &task.id,
                TaskState::Succeeded,
                Some(json!({"archive":"x".repeat(TASK_PAYLOAD_INLINE_LIMIT + 2048)})),
                None,
            )
            .unwrap();
        let legacy_task = seed.tasks.lock().unwrap().snapshot().pop().unwrap();
        let mut legacy_state = FabricState::default();
        legacy_state.tasks.push(legacy_task);
        JsonStore::new(&state_path).save(&legacy_state).unwrap();
        drop(seed);

        let reopened = Controller::open(JsonStore::new(&state_path)).unwrap();
        assert!(reopened.state.lock().unwrap().tasks.is_empty());
        reopened.persist().unwrap();
        let first_size = fs::metadata(&state_path).unwrap().len();
        let persisted: Value = serde_json::from_slice(&fs::read(&state_path).unwrap()).unwrap();
        assert!(persisted["tasks"][0]["outputRef"].is_object());
        reopened.persist().unwrap();
        let second_size = fs::metadata(&state_path).unwrap().len();
        assert_eq!(first_size, second_size);
        drop(reopened);
        let reopened_again = Controller::open(JsonStore::new(&state_path)).unwrap();
        assert!(reopened_again.state.lock().unwrap().tasks.is_empty());
        reopened_again.persist().unwrap();
        assert_eq!(second_size, fs::metadata(&state_path).unwrap().len());
    }

    #[cfg(unix)]
    #[test]
    fn controller_tunnel_behavior_harness_proves_authority_idempotence_and_bind_ownership() {
        use std::os::unix::fs::PermissionsExt;

        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("executor-root");
        let fake_bin = directory.path().join("bin");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&fake_bin).unwrap();
        let exit_marker = directory.path().join("exit-next");
        let ssh = fake_bin.join("ssh");
        std::fs::write(
            &ssh,
            format!(
                "#!/bin/sh\nif [ \"$1\" = \"-G\" ]; then echo 'host fake-target'; exit 0; fi\nif [ -f '{}' ]; then rm -f '{}'; exit 0; fi\ntrap 'exit 0' TERM INT\nwhile :; do sleep 1; done\n",
                exit_marker.display(),
                exit_marker.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&ssh, std::fs::Permissions::from_mode(0o700)).unwrap();

        // ProcessTable intentionally inherits PATH. Keep this test serialized by
        // the process-wide environment lock and restore PATH before returning.
        static PATH_LOCK: Mutex<()> = Mutex::new(());
        let _path_guard = PATH_LOCK.lock().unwrap();
        let old_path = std::env::var_os("PATH");
        let mut path = fake_bin.as_os_str().to_owned();
        path.push(":");
        if let Some(old_path) = old_path.as_deref() {
            path.push(old_path);
        }
        unsafe { std::env::set_var("PATH", &path) };

        let runtime =
            Arc::new(crate::ExecutorRuntime::new("tunnel-executor", vec![root.clone()]).unwrap());
        let socket = directory.path().join("executor.sock");
        let server_runtime = Arc::clone(&runtime);
        std::thread::spawn(move || {
            RpcServer::new(socket)
                .serve(move |request| server_runtime.handle(request))
                .unwrap()
        });
        let socket = directory.path().join("executor.sock");
        for _ in 0..100 {
            if socket.exists() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }

        let controller = Controller::open_with_id(
            JsonStore::new(directory.path().join("controller.json")),
            Some("controller-a".to_owned()),
        )
        .unwrap();
        assert!(controller
            .handle(Request::new(
                "executor.register",
                json!({"executorId":"tunnel-executor","endpoint":{"transport":"local","socket":socket}}),
            ))
            .ok);
        for session_id in ["session-a", "session-b"] {
            assert!(
                controller
                    .handle(Request::new(
                        "session.put",
                        json!({
                            "apiVersion":"machine-fabric.dev/v1",
                            "metadata":{"id":session_id,"labels":{},"createdAt":1,"updatedAt":1},
                            "objective":"tunnel behavior harness","state":"active"
                        }),
                    ))
                    .ok
            );
        }
        let lease = controller.handle(Request::new(
            "driver.take",
            json!({"resource":"workspace:session-a","owner":"agent-a","ttlMs":600_000}),
        ));
        assert!(lease.ok, "{:?}", lease.error);
        let token = lease.result.unwrap()["token"].as_str().unwrap().to_owned();
        let input = json!({
            "tunnelId":"demo",
            "sshHost":"fake-target",
            "direction":"remote-forward",
            "bindHost":"127.0.0.1",
            "bindPort":43127,
            "targetHost":"127.0.0.1",
            "targetPort":8080,
            "cwd":root,
            "workspaceSessionId":"session-a"
        });
        let invoke = |session: &str,
                      owner: &str,
                      driver_token: Option<&str>,
                      capability: &str,
                      idempotency_key: &str,
                      input: Value| {
            let mut params = json!({
                "executorId":"tunnel-executor",
                "capability":capability,
                "workspaceSessionId":session,
                "owner":owner,
                "idempotencyKey":idempotency_key,
                "input":input
            });
            if let Some(driver_token) = driver_token {
                params["driverToken"] = Value::String(driver_token.to_owned());
            }
            controller.handle(Request::new("capability.invoke", params))
        };

        let first = invoke(
            "session-a",
            "agent-a",
            Some(&token),
            "tunnel.ensure",
            "tunnel-ensure-1",
            input.clone(),
        );
        assert!(first.ok, "{:?}", first.error);
        assert_eq!(first.result.as_ref().unwrap()["result"]["state"], "running");

        let second = invoke(
            "session-a",
            "agent-a",
            Some(&token),
            "tunnel.ensure",
            "tunnel-ensure-2",
            input.clone(),
        );
        assert!(second.ok, "{:?}", second.error);
        assert_eq!(second.result.unwrap()["result"]["reused"], true);

        let bind_conflict = invoke(
            "session-a",
            "agent-a",
            Some(&token),
            "tunnel.ensure",
            "tunnel-ensure-conflict",
            {
                let mut value = input.clone();
                value["tunnelId"] = Value::String("other".to_owned());
                value
            },
        );
        assert!(!bind_conflict.ok);
        assert_eq!(bind_conflict.error.unwrap().code, "TUNNEL_BIND_CONFLICT");

        let wrong_session = invoke(
            "session-b",
            "agent-a",
            Some(&token),
            "tunnel.stop",
            "tunnel-stop-wrong-session",
            json!({"tunnelId":"demo"}),
        );
        assert!(!wrong_session.ok);
        assert!(matches!(
            wrong_session.error.unwrap().code.as_str(),
            "LEASE_NOT_FOUND" | "LEASE_OWNER_MISMATCH" | "LEASE_TOKEN_MISMATCH"
        ));

        let wrong_owner = invoke(
            "session-a",
            "agent-b",
            Some(&token),
            "tunnel.stop",
            "tunnel-stop-wrong-owner",
            json!({"tunnelId":"demo"}),
        );
        assert!(!wrong_owner.ok);
        assert!(matches!(
            wrong_owner.error.unwrap().code.as_str(),
            "LEASE_OWNER_MISMATCH" | "LEASE_OWNED_BY_OTHER"
        ));

        let stopped = invoke(
            "session-a",
            "agent-a",
            Some(&token),
            "tunnel.stop",
            "tunnel-stop-1",
            json!({"tunnelId":"demo"}),
        );
        assert!(stopped.ok, "{:?}", stopped.error);
        assert_eq!(stopped.result.unwrap()["result"]["state"], "stopped");

        // A stopped tunnel can be explicitly ensured again; the fake ssh marker
        // makes this second process exit, proving the observed exit is retained.
        std::fs::write(&exit_marker, b"exit").unwrap();
        let restarted = invoke(
            "session-a",
            "agent-a",
            Some(&token),
            "tunnel.ensure",
            "tunnel-ensure-restart",
            input,
        );
        assert!(restarted.ok, "{:?}", restarted.error);
        let mut observed_state = Value::Null;
        for attempt in 0..20 {
            let observed = invoke(
                "session-a",
                "agent-a",
                Some(&token),
                "tunnel.get",
                &format!("tunnel-get-after-exit-{attempt}"),
                json!({"tunnelId":"demo"}),
            );
            assert!(observed.ok, "{:?}", observed.error);
            observed_state = observed.result.unwrap()["result"]["state"].clone();
            if observed_state == "stopped" {
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        assert_eq!(observed_state, "stopped");

        if let Some(old_path) = old_path {
            unsafe { std::env::set_var("PATH", old_path) };
        } else {
            unsafe { std::env::remove_var("PATH") };
        }
    }
}
