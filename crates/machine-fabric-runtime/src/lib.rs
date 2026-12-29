#[cfg(not(target_os = "android"))]
pub mod clipboard;
#[cfg(target_os = "android")]
#[path = "clipboard_unsupported.rs"]
pub mod clipboard;
mod command;
mod computer_use;
mod controller;
mod datapack;
mod desktop;
mod desktop_worker;
mod executor;
mod filesystem_capacity;
mod generation;
#[cfg(feature = "sqlite-local")]
mod local_sqlite;
#[cfg(target_os = "macos")]
mod macos;
mod path_policy;
mod peer;
mod peer_channel;
mod process;
mod rpc;
mod telemetry;
mod transport;
#[cfg(windows)]
mod windows;
#[cfg(windows)]
mod windows_computer_use;

pub use controller::Controller;
pub use executor::{ExecutorRuntime, capability_catalog};
pub use peer::{
    PeerAcceptConfig, PeerConnectConfig, PeerStatus, accept_peer, connect_peer, read_peer_status,
};
pub use peer_channel::{PeerChannelConfig, run_peer_channel};
pub use rpc::{RpcServer, call_unix};
pub use telemetry::{event_fields as log_event, init_logging, request_event};
pub use transport::deploy_binary_over_ssh;
