use anyhow::{Result, bail};
use clap::{Parser, Subcommand, ValueEnum};
use machine_fabric_core::JsonStore;
use machine_fabric_protocol::Request;
use machine_fabric_runtime::{
    Controller, ExecutorRuntime, PeerAcceptConfig, PeerChannelConfig, PeerConnectConfig, RpcServer,
    accept_peer, call_unix, connect_peer, init_logging, read_peer_status, run_peer_channel,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashSet;
use std::env;
#[cfg(windows)]
use std::ffi::{OsStr, OsString};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
#[cfg(windows)]
use std::process::{Command as ProcessCommand, Stdio};
use std::sync::Arc;
#[cfg(windows)]
use std::time::Duration;

mod clipboard_cli;
mod computer_use_cli;
mod desktop_run;

#[derive(Debug, Parser)]
#[command(
    name = "machine-fabric",
    version,
    about = "Manage a small fabric of machines for agent workloads"
)]
struct Cli {
    #[arg(long, global = true)]
    socket: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    Status,
    Context {
        #[arg(long)]
        executor: Option<String>,
        #[arg(long)]
        capability: Option<String>,
        #[arg(long = "resource")]
        resources: Vec<String>,
    },
    Logs {
        #[arg(long)]
        component: Option<String>,
        #[arg(long)]
        correlation_id: Option<String>,
        #[arg(long)]
        request_id: Option<String>,
        #[arg(long)]
        task_id: Option<String>,
        #[arg(long)]
        connection_id: Option<String>,
        #[arg(long)]
        since_ms: Option<u64>,
        #[arg(long, default_value_t = 200)]
        tail: usize,
    },
    Call {
        action: String,
        #[arg(conflicts_with = "params_file")]
        params: Option<String>,
        /// Read JSON parameters from a UTF-8 file, avoiding native-shell quoting limits.
        #[arg(long, conflicts_with = "params")]
        params_file: Option<PathBuf>,
    },
    Controller {
        #[command(subcommand)]
        command: ControllerCommand,
    },
    Executor {
        #[command(subcommand)]
        command: ExecutorCommand,
    },
    Peer {
        #[command(subcommand)]
        command: Box<PeerCommand>,
    },
    Manifest {
        #[command(subcommand)]
        command: ManifestCommand,
    },
    ComputerUse {
        #[command(subcommand)]
        command: computer_use_cli::ComputerUseCommand,
    },
    Clipboard {
        #[command(subcommand)]
        command: ClipboardCommand,
    },
}

#[derive(Debug, Subcommand)]
enum ClipboardCommand {
    /// Launch a program against the managed Linux image clipboard.
    Exec {
        #[arg(required = true, trailing_var_arg = true, allow_hyphen_values = true)]
        command: Vec<String>,
    },
    /// List connected peer nodes and their image clipboard readiness.
    Targets {
        #[arg(long)]
        json: bool,
    },
    /// Send the current local image once. Never watches or forwards text.
    Push {
        #[arg(long)]
        target: String,
        #[arg(long)]
        image_only: bool,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Subcommand)]
enum ControllerCommand {
    #[cfg(feature = "sqlite-local")]
    ServeSqlite {
        #[arg(long)]
        database: PathBuf,
        #[arg(long)]
        id: String,
    },
    Serve {
        #[arg(long)]
        state: Option<PathBuf>,
        #[arg(long)]
        id: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
enum ExecutorCommand {
    /// Validate administrator path mappings without starting or changing services.
    ValidatePathPolicy {
        #[arg(long)]
        policy_home: PathBuf,
        #[arg(long = "managed-path-mapping")]
        managed_path_mappings: Vec<String>,
    },
    Serve {
        #[arg(long)]
        id: String,
        #[arg(long = "allow-root", required = true)]
        allow_roots: Vec<PathBuf>,
        #[arg(long = "path-policy", default_value = "legacy", value_parser = ["legacy", "desktop"])]
        path_policy: String,
        #[arg(long = "policy-home")]
        policy_home: Option<PathBuf>,
        /// Administrator-approved LOGICAL=PHYSICAL directory mapping (repeatable).
        #[arg(long = "managed-path-mapping")]
        managed_path_mappings: Vec<String>,
        #[arg(long)]
        state: Option<PathBuf>,
    },
}

#[derive(Debug, Subcommand)]
enum PeerCommand {
    /// Executor-owned scoped SSH channel; requires no Fabric Controller.
    ChannelConnect {
        #[arg(long)]
        config: PathBuf,
    },
    /// Fixed SSH-stdio entrypoint for an executor-owned scoped channel.
    ChannelAccept {
        #[arg(long)]
        config: PathBuf,
    },
    Connect {
        #[arg(long)]
        id: String,
        #[arg(long)]
        local_id: String,
        #[arg(long)]
        host: String,
        #[arg(long)]
        expose_controller_socket: PathBuf,
        #[arg(long)]
        expose_executor_socket: PathBuf,
        #[arg(long)]
        remote_executable: Option<String>,
        #[arg(long)]
        remote_state_root: String,
        #[arg(long, value_enum, default_value_t = RemotePlatform::Posix)]
        remote_platform: RemotePlatform,
        #[arg(long)]
        state: PathBuf,
        #[arg(long)]
        local_controller_socket: Option<PathBuf>,
        #[arg(long)]
        local_executor_socket: Option<PathBuf>,
    },
    Accept {
        #[arg(long)]
        id: String,
        #[arg(long)]
        local_id: String,
        #[arg(long)]
        expose_controller_socket: PathBuf,
        #[arg(long)]
        expose_executor_socket: PathBuf,
        #[arg(long)]
        local_controller_socket: Option<PathBuf>,
        #[arg(long)]
        local_executor_socket: Option<PathBuf>,
    },
    Status {
        #[arg(long)]
        state: PathBuf,
    },
}

#[derive(Debug, Subcommand)]
enum ManifestCommand {
    Validate {
        #[arg(long)]
        file: PathBuf,
    },
    Plan {
        #[arg(long)]
        file: PathBuf,
    },
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FabricManifest {
    #[serde(rename = "apiVersion")]
    api_version: String,
    kind: String,
    initiator_node: String,
    nodes: Vec<FabricNode>,
    topology: FabricTopology,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FabricNode {
    id: String,
    platform: FabricPlatform,
    architecture: FabricArchitecture,
    #[serde(default)]
    connection: Option<FabricConnection>,
    allow_roots: Vec<String>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FabricConnection {
    ssh_alias: String,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
enum FabricPlatform {
    Macos,
    Linux,
    Windows,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
enum FabricArchitecture {
    #[serde(rename = "aarch64")]
    Aarch64,
    #[serde(rename = "x86_64")]
    X86_64,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FabricTopology {
    mode: FabricTopologyMode,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
enum FabricTopologyMode {
    FullMesh,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum RemotePlatform {
    Posix,
    Windows,
}

fn main() -> Result<()> {
    #[cfg(windows)]
    {
        let args = env::args_os().collect::<Vec<_>>();
        if args
            .get(1)
            .is_some_and(|argument| argument == OsStr::new("--service"))
        {
            let service_name = args
                .get(2)
                .ok_or_else(|| anyhow::anyhow!("--service requires a service name"))?;
            windows_service::service_dispatcher::start(service_name, ffi_service_main)
                .map_err(|error| anyhow::anyhow!("connect Windows service dispatcher: {error}"))?;
            return Ok(());
        }
    }
    run_cli()
}

fn run_cli() -> Result<()> {
    let cli = Cli::parse();
    match &cli.command {
        Command::Controller { .. } => {
            init_logging("controller", default_log_dir().join("controller.jsonl"))
        }
        Command::Executor { .. } => {
            init_logging("executor", default_log_dir().join("executor.jsonl"))
        }
        Command::Peer { .. } => init_logging("peer", default_log_dir().join("peer.jsonl")),
        _ => {}
    }
    match cli.command {
        Command::Clipboard { command } => {
            let socket = cli.socket.unwrap_or_else(default_controller_socket);
            match command {
                ClipboardCommand::Exec { command } => clipboard_cli::exec(&command),
                ClipboardCommand::Targets { json } => clipboard_cli::targets(&socket, json),
                ClipboardCommand::Push { target, json, .. } => {
                    clipboard_cli::push(&socket, &target, json)
                }
            }
        }
        Command::Status => print_response(call_unix(
            cli.socket.unwrap_or_else(default_controller_socket),
            &Request::new("status", Value::Null),
        )?),
        Command::Context {
            executor,
            capability,
            resources,
        } => print_response(call_unix(
            cli.socket.unwrap_or_else(default_controller_socket),
            &Request::new(
                "fabric.context",
                serde_json::json!({
                    "executorId": executor,
                    "capability": capability,
                    "resources": resources,
                }),
            ),
        )?),
        Command::Logs {
            component,
            correlation_id,
            request_id,
            task_id,
            connection_id,
            since_ms,
            tail,
        } => print_logs(
            component.as_deref(),
            correlation_id.as_deref(),
            request_id.as_deref(),
            task_id.as_deref(),
            connection_id.as_deref(),
            since_ms,
            tail,
        ),
        Command::Call {
            action,
            params,
            params_file,
        } => {
            let params = match params_file {
                Some(path) => serde_json::from_slice(&std::fs::read(path)?)?,
                None => serde_json::from_str(params.as_deref().unwrap_or("{}"))?,
            };
            print_response(call_unix(
                cli.socket.unwrap_or_else(default_controller_socket),
                &Request::new(action, params),
            )?)
        }
        #[cfg(feature = "sqlite-local")]
        Command::Controller {
            command: ControllerCommand::ServeSqlite { database, id },
        } => {
            let controller = Controller::open_local(&database, id)?;
            RpcServer::new(cli.socket.unwrap_or_else(default_controller_socket))
                .serve(move |request| controller.handle(request))
        }
        Command::Controller {
            command: ControllerCommand::Serve { state, id },
        } => {
            let controller = Arc::new(Controller::open_with_id(
                JsonStore::new(state.unwrap_or_else(default_controller_state)),
                id,
            )?);
            let handler = Arc::clone(&controller);
            RpcServer::new(cli.socket.unwrap_or_else(default_controller_socket))
                .serve(move |request| handler.handle(request))
        }
        Command::Executor {
            command:
                ExecutorCommand::ValidatePathPolicy {
                    policy_home,
                    managed_path_mappings,
                },
        } => {
            let mappings = managed_path_mappings
                .iter()
                .map(|value| {
                    let (logical, physical) = value.split_once('=').ok_or_else(|| {
                        anyhow::anyhow!("managed mapping must be LOGICAL=PHYSICAL")
                    })?;
                    Ok((PathBuf::from(logical), PathBuf::from(physical)))
                })
                .collect::<Result<Vec<_>>>()?;
            ExecutorRuntime::validate_managed_path_mappings(&policy_home, mappings)
                .map_err(|error| anyhow::anyhow!("{}: {}", error.code, error.message))?;
            println!("{{\"valid\":true}}");
            Ok(())
        }
        Command::Executor {
            command:
                ExecutorCommand::Serve {
                    id,
                    allow_roots,
                    path_policy,
                    policy_home,
                    managed_path_mappings,
                    state,
                },
        } => {
            let state = state.unwrap_or_else(default_executor_state);
            let executor = Arc::new(
                if path_policy == "desktop" {
                    anyhow::ensure!(
                        cfg!(any(target_os = "macos", windows)),
                        "desktop path policy is supported only on macOS and Windows"
                    );
                    let home = policy_home.ok_or_else(|| {
                        anyhow::anyhow!("--policy-home is required for desktop path policy")
                    })?;
                    let mut runtime =
                        ExecutorRuntime::open_with_desktop_policy(id, allow_roots, state, &home)
                            .map_err(|error| {
                                anyhow::anyhow!("{}: {}", error.code, error.message)
                            })?;
                    let mappings = managed_path_mappings
                        .iter()
                        .map(|value| {
                            let (logical, physical) = value.split_once('=').ok_or_else(|| {
                                anyhow::anyhow!("managed mapping must be LOGICAL=PHYSICAL")
                            })?;
                            Ok((PathBuf::from(logical), PathBuf::from(physical)))
                        })
                        .collect::<Result<Vec<_>>>()?;
                    runtime
                        .register_managed_path_mappings(mappings)
                        .map_err(|error| anyhow::anyhow!("{}: {}", error.code, error.message))?;
                    Ok(runtime)
                } else {
                    anyhow::ensure!(
                        policy_home.is_none() && managed_path_mappings.is_empty(),
                        "--policy-home and --managed-path-mapping require desktop path policy"
                    );
                    ExecutorRuntime::open(id, allow_roots, state)
                }
                .map_err(|error| anyhow::anyhow!("{}: {}", error.code, error.message))?,
            );
            let handler = Arc::clone(&executor);
            RpcServer::new(cli.socket.unwrap_or_else(default_executor_socket))
                .serve(move |request| handler.handle(request))
        }
        Command::Peer { command } => match *command {
            PeerCommand::ChannelConnect { config } => {
                run_peer_channel(PeerChannelConfig::read(&config)?, true)
            }
            PeerCommand::ChannelAccept { config } => {
                run_peer_channel(PeerChannelConfig::read(&config)?, false)
            }
            PeerCommand::Connect {
                id,
                local_id,
                host,
                expose_controller_socket,
                expose_executor_socket,
                remote_executable,
                remote_state_root,
                remote_platform,
                state,
                local_controller_socket,
                local_executor_socket,
            } => connect_peer(PeerConnectConfig {
                local_id,
                peer_id: id,
                host,
                local_controller_socket: local_controller_socket
                    .unwrap_or_else(default_controller_socket),
                local_executor_socket: local_executor_socket
                    .unwrap_or_else(default_executor_socket),
                expose_controller_socket,
                expose_executor_socket,
                remote_executable: remote_executable
                    .unwrap_or_else(|| ".local/bin/machine-fabric".to_owned()),
                remote_state_root,
                remote_windows: matches!(remote_platform, RemotePlatform::Windows),
                state_path: state,
            }),
            PeerCommand::Accept {
                id,
                local_id,
                expose_controller_socket,
                expose_executor_socket,
                local_controller_socket,
                local_executor_socket,
            } => accept_peer(PeerAcceptConfig {
                peer_id: id,
                local_id,
                local_controller_socket: local_controller_socket
                    .unwrap_or_else(default_controller_socket),
                local_executor_socket: local_executor_socket
                    .unwrap_or_else(default_executor_socket),
                expose_controller_socket,
                expose_executor_socket,
            }),
            PeerCommand::Status { state } => {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&read_peer_status(state)?)?
                );
                Ok(())
            }
        },
        Command::Manifest {
            command: ManifestCommand::Validate { file },
        } => validate_fabric_manifest(&file),
        Command::Manifest {
            command: ManifestCommand::Plan { file },
        } => plan_fabric_manifest(&file),
        Command::ComputerUse { command } => computer_use_cli::run(
            &cli.socket.unwrap_or_else(default_controller_socket),
            command,
        ),
    }
}

#[cfg(windows)]
windows_service::define_windows_service!(ffi_service_main, windows_service_main);

#[cfg(windows)]
fn windows_service_main(_arguments: Vec<OsString>) {
    if let Err(error) = run_windows_service() {
        eprintln!("machine-fabric Windows service failed: {error:#}");
    }
}

#[cfg(windows)]
fn run_windows_service() -> Result<()> {
    use std::sync::mpsc::{self, RecvTimeoutError};
    use windows_service::service::{
        ServiceControl, ServiceControlAccept, ServiceExitCode, ServiceState, ServiceStatus,
        ServiceType,
    };
    use windows_service::service_control_handler::{self, ServiceControlHandlerResult};

    let args = env::args_os().collect::<Vec<_>>();
    let service_name = args
        .get(2)
        .ok_or_else(|| anyhow::anyhow!("Windows service name is missing"))?;
    let worker_args = args.iter().skip(3).cloned().collect::<Vec<_>>();
    let (shutdown_tx, shutdown_rx) = mpsc::channel();
    let status_handle =
        service_control_handler::register(service_name, move |event| match event {
            ServiceControl::Stop | ServiceControl::Shutdown => {
                let _ = shutdown_tx.send(());
                ServiceControlHandlerResult::NoError
            }
            ServiceControl::Interrogate => ServiceControlHandlerResult::NoError,
            _ => ServiceControlHandlerResult::NotImplemented,
        })?;

    status_handle.set_service_status(ServiceStatus {
        service_type: ServiceType::OWN_PROCESS,
        current_state: ServiceState::StartPending,
        controls_accepted: ServiceControlAccept::empty(),
        exit_code: ServiceExitCode::Win32(0),
        checkpoint: 1,
        wait_hint: Duration::from_secs(30),
        process_id: None,
    })?;

    let executable = env::current_exe()?;
    let mut worker = match ProcessCommand::new(executable)
        .args(worker_args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
    {
        Ok(worker) => worker,
        Err(error) => {
            status_handle.set_service_status(ServiceStatus {
                service_type: ServiceType::OWN_PROCESS,
                current_state: ServiceState::Stopped,
                controls_accepted: ServiceControlAccept::empty(),
                exit_code: ServiceExitCode::Win32(1),
                checkpoint: 0,
                wait_hint: Duration::default(),
                process_id: None,
            })?;
            return Err(error.into());
        }
    };

    status_handle.set_service_status(ServiceStatus {
        service_type: ServiceType::OWN_PROCESS,
        current_state: ServiceState::Running,
        controls_accepted: ServiceControlAccept::STOP | ServiceControlAccept::SHUTDOWN,
        exit_code: ServiceExitCode::Win32(0),
        checkpoint: 0,
        wait_hint: Duration::default(),
        process_id: None,
    })?;

    loop {
        if let Some(status) = worker.try_wait()? {
            status_handle.set_service_status(ServiceStatus {
                service_type: ServiceType::OWN_PROCESS,
                current_state: ServiceState::Stopped,
                controls_accepted: ServiceControlAccept::empty(),
                exit_code: ServiceExitCode::Win32(status.code().unwrap_or(1) as u32),
                checkpoint: 0,
                wait_hint: Duration::default(),
                process_id: None,
            })?;
            return Ok(());
        }

        match shutdown_rx.recv_timeout(Duration::from_millis(250)) {
            Ok(()) | Err(RecvTimeoutError::Disconnected) => {
                status_handle.set_service_status(ServiceStatus {
                    service_type: ServiceType::OWN_PROCESS,
                    current_state: ServiceState::StopPending,
                    controls_accepted: ServiceControlAccept::empty(),
                    exit_code: ServiceExitCode::Win32(0),
                    checkpoint: 1,
                    wait_hint: Duration::from_secs(10),
                    process_id: None,
                })?;
                let _ = worker.kill();
                let _ = worker.wait();
                status_handle.set_service_status(ServiceStatus {
                    service_type: ServiceType::OWN_PROCESS,
                    current_state: ServiceState::Stopped,
                    controls_accepted: ServiceControlAccept::empty(),
                    exit_code: ServiceExitCode::Win32(0),
                    checkpoint: 0,
                    wait_hint: Duration::default(),
                    process_id: None,
                })?;
                return Ok(());
            }
            Err(RecvTimeoutError::Timeout) => {}
        }
    }
}

fn validate_fabric_manifest(path: &Path) -> Result<()> {
    let manifest = load_fabric_manifest(path)?;
    println!("{}", serde_json::to_string_pretty(&manifest)?);
    Ok(())
}

fn load_fabric_manifest(path: &Path) -> Result<FabricManifest> {
    let manifest: FabricManifest = serde_yaml::from_slice(&std::fs::read(path)?)?;
    if manifest.api_version != "machine-fabric.dev/v1" {
        bail!("apiVersion must be machine-fabric.dev/v1");
    }
    if manifest.kind != "Fabric" {
        bail!("kind must be Fabric");
    }
    if manifest.nodes.is_empty() {
        bail!("nodes must not be empty");
    }
    let mut identities = HashSet::new();
    for node in &manifest.nodes {
        validate_identity(&node.id)?;
        if !identities.insert(node.id.as_str()) {
            bail!("duplicate node id: {}", node.id);
        }
        if node.id != manifest.initiator_node {
            let connection = node.connection.as_ref().ok_or_else(|| {
                anyhow::anyhow!("remote node {} needs connection.sshAlias", node.id)
            })?;
            validate_identity(&connection.ssh_alias)?;
        }
        if !matches!(
            (node.platform, node.architecture),
            (FabricPlatform::Macos, FabricArchitecture::Aarch64)
                | (FabricPlatform::Macos, FabricArchitecture::X86_64)
                | (FabricPlatform::Windows, FabricArchitecture::Aarch64)
                | (FabricPlatform::Linux, FabricArchitecture::Aarch64)
                | (FabricPlatform::Linux, FabricArchitecture::X86_64)
                | (FabricPlatform::Windows, FabricArchitecture::X86_64)
        ) {
            bail!(
                "node {} uses an unsupported release platform/architecture combination",
                node.id
            );
        }
        if node.allow_roots.is_empty() {
            bail!("node {} needs at least one allowRoot", node.id);
        }
        for root in &node.allow_roots {
            validate_allow_root(root)
                .map_err(|error| anyhow::anyhow!("node {}: {error}", node.id))?;
        }
    }
    if !identities.contains(manifest.initiator_node.as_str()) {
        bail!("initiatorNode does not reference a node");
    }
    Ok(manifest)
}

fn plan_fabric_manifest(path: &Path) -> Result<()> {
    let manifest = load_fabric_manifest(path)?;
    let remote_nodes: Vec<&FabricNode> = manifest
        .nodes
        .iter()
        .filter(|node| node.id != manifest.initiator_node)
        .collect();
    let mut links = Vec::new();
    for node in &remote_nodes {
        links.push(serde_json::json!({
            "dialer": manifest.initiator_node,
            "peer": node.id,
            "sshAlias": node.connection.as_ref().map(|connection| &connection.ssh_alias),
        }));
    }
    for (index, left) in remote_nodes.iter().enumerate() {
        for right in remote_nodes.iter().skip(index + 1) {
            let (dialer, peer) = if !matches!(left.platform, FabricPlatform::Windows)
                && matches!(right.platform, FabricPlatform::Windows)
            {
                (*left, *right)
            } else if matches!(left.platform, FabricPlatform::Windows)
                && !matches!(right.platform, FabricPlatform::Windows)
            {
                (*right, *left)
            } else if left.id <= right.id {
                (*left, *right)
            } else {
                (*right, *left)
            };
            links.push(serde_json::json!({
                "dialer": dialer.id,
                "peer": peer.id,
                "sshAlias": peer.connection.as_ref().map(|connection| &connection.ssh_alias),
            }));
        }
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "apiVersion": manifest.api_version,
            "kind": "FabricPlan",
            "initiatorNode": manifest.initiator_node,
            "nodes": manifest.nodes,
            "links": links,
        }))?
    );
    Ok(())
}

fn validate_identity(value: &str) -> Result<()> {
    if value.is_empty()
        || value
            .bytes()
            .any(|byte| !byte.is_ascii_alphanumeric() && !matches!(byte, b'.' | b'_' | b'-'))
    {
        bail!("invalid node identity or SSH alias: {value}");
    }
    Ok(())
}

fn validate_allow_root(value: &str) -> Result<()> {
    let trimmed = value.trim_end_matches(['/', '\\']);
    if value.is_empty()
        || matches!(value, "/" | "~" | "$HOME" | "${user.home}")
        || (trimmed.len() == 2
            && trimmed.as_bytes()[0].is_ascii_alphabetic()
            && trimmed.as_bytes()[1] == b':')
    {
        bail!("allowRoot must be a narrow non-root path: {value}");
    }
    if !(value.starts_with('/')
        || value.starts_with("${user.home}/")
        || (value.len() > 3
            && value.as_bytes()[0].is_ascii_alphabetic()
            && value.as_bytes()[1] == b':'
            && matches!(value.as_bytes()[2], b'\\' | b'/')))
    {
        bail!("allowRoot must be absolute or start with ${{user.home}}/: {value}");
    }
    Ok(())
}

fn print_response(response: machine_fabric_protocol::Response) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(&response)?);
    if !response.ok {
        let error = response
            .error
            .ok_or_else(|| anyhow::anyhow!("request failed without an RPC error"))?;
        bail!("{}: {}", error.code, error.message)
    }
    Ok(())
}

fn state_home() -> PathBuf {
    platform_state_home().join("machine-fabric")
}

fn default_log_dir() -> PathBuf {
    state_home().join("logs")
}

fn print_logs(
    component: Option<&str>,
    correlation_id: Option<&str>,
    request_id: Option<&str>,
    task_id: Option<&str>,
    connection_id: Option<&str>,
    since_ms: Option<u64>,
    tail: usize,
) -> Result<()> {
    let task_correlation = task_id.and_then(|task_id| {
        #[cfg(feature = "sqlite-local")]
        if state_home().join("controller.json").is_dir() {
            let response = call_unix(
                default_controller_socket(),
                &Request::new("task.get", serde_json::json!({"taskId":task_id})),
            )
            .ok()?;
            return response
                .result?
                .get("correlationId")?
                .as_str()
                .map(str::to_owned);
        }
        let state = std::fs::read_to_string(state_home().join("controller.json")).ok()?;
        let state: Value = serde_json::from_str(&state).ok()?;
        state
            .get("tasks")?
            .as_array()?
            .iter()
            .find(|task| task.get("id").and_then(Value::as_str) == Some(task_id))?
            .get("correlationId")?
            .as_str()
            .map(str::to_owned)
    });
    let components: Vec<&str> = component
        .map(|value| vec![value])
        .unwrap_or_else(|| vec!["controller", "executor", "peer"]);
    let mut records = Vec::new();
    for name in components {
        let path = default_log_dir().join(format!("{name}.jsonl"));
        let Ok(file) = std::fs::File::open(path) else {
            continue;
        };
        for line in BufReader::new(file).lines().map_while(Result::ok) {
            let Ok(value) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            if since_ms.is_some_and(|since| {
                value.get("timestamp").and_then(Value::as_u64).unwrap_or(0) < since
            }) {
                continue;
            }
            let text = value.to_string();
            if [correlation_id, request_id, connection_id]
                .into_iter()
                .flatten()
                .any(|needle| !text.contains(needle))
            {
                continue;
            }
            if task_id.is_some_and(|task_id| {
                !text.contains(task_id)
                    && task_correlation
                        .as_deref()
                        .is_none_or(|correlation_id| !text.contains(correlation_id))
            }) {
                continue;
            }
            records.push(value);
        }
    }
    records.sort_by_key(|value| value.get("timestamp").and_then(Value::as_u64).unwrap_or(0));
    let start = records.len().saturating_sub(tail);
    for record in &records[start..] {
        println!("{}", serde_json::to_string(record)?);
    }
    Ok(())
}

#[cfg(unix)]
fn platform_state_home() -> PathBuf {
    env::var_os("XDG_STATE_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(env::var_os("HOME").expect("HOME is required")).join(".local/state")
        })
}

#[cfg(windows)]
fn platform_state_home() -> PathBuf {
    env::var_os("LOCALAPPDATA")
        .or_else(|| env::var_os("PROGRAMDATA"))
        .map(PathBuf::from)
        .expect("LOCALAPPDATA or PROGRAMDATA is required")
}

fn default_controller_socket() -> PathBuf {
    state_home().join("controller.sock")
}

fn default_executor_socket() -> PathBuf {
    state_home().join("executor.sock")
}

fn default_controller_state() -> PathBuf {
    state_home().join("controller.json")
}

fn default_executor_state() -> PathBuf {
    state_home().join("executor-fences.json")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fabric_manifest_is_domain_neutral_and_strict() {
        let manifest: FabricManifest = serde_yaml::from_str(
            r#"
apiVersion: machine-fabric.dev/v1
kind: Fabric
initiatorNode: laptop
nodes:
  - id: laptop
    platform: macos
    architecture: aarch64
    allowRoots: ["${user.home}/Code"]
  - id: devbox-a
    platform: linux
    architecture: x86_64
    connection: {sshAlias: devbox-a}
    allowRoots: ["/srv/workspace"]
topology: {mode: full-mesh}
"#,
        )
        .unwrap();
        assert_eq!(manifest.nodes.len(), 2);
        assert!(
            serde_yaml::from_str::<FabricManifest>(
                r#"
apiVersion: machine-fabric.dev/v1
kind: Fabric
initiatorNode: laptop
nodes: []
topology: {mode: full-mesh}
domains: []
"#
            )
            .is_err()
        );
    }

    #[test]
    fn released_fabric_platform_architectures_are_accepted() {
        for (platform, architecture, supported) in [
            ("macos", "aarch64", true),
            ("macos", "x86_64", true),
            ("windows", "aarch64", true),
            ("windows", "x86_64", true),
            ("linux", "x86_64", true),
            ("linux", "aarch64", true),
        ] {
            let unique = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let path = std::env::temp_dir().join(format!(
                "machine-fabric-platform-{}-{unique}.yaml",
                std::process::id()
            ));
            std::fs::write(
                &path,
                format!(
                    "apiVersion: machine-fabric.dev/v1\nkind: Fabric\ninitiatorNode: laptop\nnodes:\n  - id: laptop\n    platform: {platform}\n    architecture: {architecture}\n    allowRoots: [\"${{user.home}}/Workspace\"]\ntopology: {{mode: full-mesh}}\n"
                ),
            )
            .unwrap();
            let result = validate_fabric_manifest(&path);
            std::fs::remove_file(&path).unwrap();
            assert_eq!(
                result.is_ok(),
                supported,
                "{platform}/{architecture}: {result:?}"
            );
        }
    }

    #[test]
    fn allow_roots_reject_broad_or_relative_paths() {
        for root in ["/", "~", "$HOME", "${user.home}", "C:\\", "relative/path"] {
            assert!(validate_allow_root(root).is_err(), "accepted {root}");
        }
        for root in ["/srv/workspace", "${user.home}/Code", "D:\\Workspace"] {
            validate_allow_root(root).unwrap();
        }
    }

    #[test]
    fn fabric_architecture_is_explicit() {
        assert!(
            serde_yaml::from_str::<FabricManifest>(
                r#"
apiVersion: machine-fabric.dev/v1
kind: Fabric
initiatorNode: laptop
nodes:
  - id: laptop
    platform: macos
    allowRoots: ["${user.home}/Code"]
topology: {mode: full-mesh}
"#,
            )
            .is_err()
        );
    }
}
