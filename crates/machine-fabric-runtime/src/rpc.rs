use anyhow::{Context, Result, anyhow};
use interprocess::local_socket::{
    GenericFilePath, Listener, ListenerNonblockingMode, ListenerOptions, Stream, prelude::*,
};
use machine_fabric_protocol::{Request, Response, RpcError};
use std::fs;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::thread;
use std::time::{Duration, Instant};

pub struct RpcServer {
    socket: PathBuf,
}

impl RpcServer {
    pub fn new(socket: impl Into<PathBuf>) -> Self {
        Self {
            socket: socket.into(),
        }
    }

    pub fn serve<F>(&self, handler: F) -> Result<()>
    where
        F: Fn(Request) -> Response + Send + Sync + 'static,
    {
        self.bind()?.serve(handler, None)
    }

    // Bind synchronously: a peer is not ready until both role endpoints exist.
    pub(crate) fn bind(&self) -> Result<BoundRpcServer> {
        if let Some(parent) = self.socket.parent() {
            fs::create_dir_all(parent)?;
        }
        #[cfg(unix)]
        let ownership = SocketOwnership::acquire(&self.socket)?;
        let ipc_path = ipc_path(&self.socket);
        let name = ipc_path
            .as_os_str()
            .to_fs_name::<GenericFilePath>()
            .with_context(|| format!("map local IPC name {}", self.socket.display()))?;
        let options = ListenerOptions::new()
            .name(name)
            .try_overwrite(true)
            .reclaim_name(false);
        #[cfg(windows)]
        let options = windows_pipe_permissions(options)?;
        let listener = options
            .create_sync()
            .with_context(|| format!("bind local IPC {}", self.socket.display()))?;
        #[cfg(unix)]
        let ownership = ownership.bound()?;
        let server = BoundRpcServer {
            listener,
            #[cfg(unix)]
            _ownership: ownership,
        };
        set_owner_only_permissions(&self.socket)?;
        Ok(server)
    }
}

pub(crate) struct BoundRpcServer {
    listener: Listener,
    #[cfg(unix)]
    _ownership: SocketOwnership,
}

impl BoundRpcServer {
    pub(crate) fn serve<F>(self, handler: F, stop: Option<Arc<AtomicBool>>) -> Result<()>
    where
        F: Fn(Request) -> Response + Send + Sync + 'static,
    {
        if stop.is_some() {
            self.listener
                .set_nonblocking(ListenerNonblockingMode::Accept)?;
        }
        let handler = Arc::new(handler);
        loop {
            if stop
                .as_ref()
                .is_some_and(|flag| flag.load(Ordering::Acquire))
            {
                break;
            }
            match self.listener.accept() {
                Ok(stream) => {
                    let handler = Arc::clone(&handler);
                    thread::spawn(move || {
                        if let Err(error) = handle_stream(stream, handler) {
                            eprintln!("fabric RPC connection failed: {error:#}");
                        }
                    });
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(20));
                }
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error).context("fabric RPC accept failed"),
            }
        }
        Ok(())
    }
}

// Keep the lock file in place: removing it would let another generation acquire
// a different inode while this generation still owns the old lock.
#[cfg(unix)]
struct SocketOwnership {
    path: PathBuf,
    identity: Option<(u64, u64)>,
    _lock: fs::File,
}

#[cfg(unix)]
impl SocketOwnership {
    fn acquire(path: &Path) -> Result<Self> {
        use std::os::unix::{
            fs::{FileTypeExt, OpenOptionsExt},
            io::AsRawFd,
        };
        let mut lock_path = path.as_os_str().to_os_string();
        lock_path.push(".lock");
        let lock = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(lock_path)?;
        if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err(std::io::Error::last_os_error()).context("IPC endpoint already owned");
        }
        let ownership = Self {
            path: path.to_path_buf(),
            identity: None,
            _lock: lock,
        };
        match fs::symlink_metadata(path) {
            Ok(metadata) if !metadata.file_type().is_socket() => {
                return Err(anyhow!(
                    "refusing to replace non-socket IPC endpoint {}",
                    path.display()
                ));
            }
            Ok(_) => {
                // Existing versions do not hold our lock. Do not unlink their
                // live listener during a rollout or a concurrent peer reconnect.
                let probe_path = path.to_path_buf();
                let (sender, receiver) = std::sync::mpsc::sync_channel(1);
                thread::spawn(move || {
                    let result = std::os::unix::net::UnixStream::connect(probe_path)
                        .map(|_| ())
                        .map_err(|error| error.kind());
                    let _ = sender.send(result);
                });
                match receiver.recv_timeout(Duration::from_millis(200)) {
                    Ok(Err(
                        std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::NotFound,
                    )) => {}
                    _ => {
                        return Err(anyhow!(
                            "IPC endpoint live or liveness unconfirmed: {}",
                            path.display()
                        ));
                    }
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        Ok(ownership)
    }

    fn bound(mut self) -> Result<Self> {
        use std::os::unix::fs::MetadataExt;
        let metadata = fs::symlink_metadata(&self.path)?;
        self.identity = Some((metadata.dev(), metadata.ino()));
        Ok(self)
    }
}

#[cfg(unix)]
impl Drop for SocketOwnership {
    fn drop(&mut self) {
        use std::os::unix::{fs::MetadataExt, io::AsRawFd};
        if let Some(identity) = self.identity
            && let Ok(metadata) = fs::symlink_metadata(&self.path)
            && (metadata.dev(), metadata.ino()) == identity
            && let Err(error) = fs::remove_file(&self.path)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            eprintln!("remove owned IPC endpoint failed: {error}");
        }
        // Explicit unlock also retires any brief fork-before-exec inheritance
        // of this open file description in unrelated process-starting threads.
        unsafe {
            libc::flock(self._lock.as_raw_fd(), libc::LOCK_UN);
        }
    }
}

// Keep local IPC writes bounded and coalesced, without buffering a whole response.
fn write_json_frame(writer: &mut impl Write, frame: &impl serde::Serialize) -> Result<()> {
    let mut buffered = BufWriter::with_capacity(64 * 1024, writer);
    let result = (|| {
        serde_json::to_writer(&mut buffered, frame)?;
        buffered.write_all(b"\n")?;
        buffered.flush()?;
        Ok(())
    })();
    // Drop must not retry pending bytes after a partial write or failed flush.
    let _ = buffered.into_parts();
    result
}

fn handle_stream<F>(mut stream: Stream, handler: Arc<F>) -> Result<()>
where
    F: Fn(Request) -> Response,
{
    // Darwin inherits O_NONBLOCK from the listener on accepted sockets.
    // Peer listeners poll accept for shutdown, but each JSON RPC stream must
    // block through its entire frame instead of closing on a partial write.
    stream
        .set_nonblocking(false)
        .context("set accepted RPC stream blocking")?;
    let mut line = String::new();
    BufReader::new(&mut stream)
        .read_line(&mut line)
        .context("read request")?;
    let response = match serde_json::from_str::<Request>(&line) {
        Ok(request) => handler(request),
        Err(error) => Response::failure(
            "unknown",
            RpcError::new("INVALID_REQUEST", format!("invalid JSON request: {error}")),
        ),
    };
    write_json_frame(&mut stream, &response)?;
    Ok(())
}

pub fn call_unix(socket: impl AsRef<Path>, request: &Request) -> Result<Response> {
    let ipc_path = ipc_path(socket.as_ref());
    let name = ipc_path
        .as_os_str()
        .to_fs_name::<GenericFilePath>()
        .with_context(|| format!("map local IPC name {}", socket.as_ref().display()))?;
    let mut stream = Stream::connect(name)
        .with_context(|| format!("connect local IPC {}", socket.as_ref().display()))?;
    write_json_frame(&mut stream, request)?;
    let mut line = String::new();
    BufReader::new(stream).read_line(&mut line)?;
    if line.is_empty() {
        return Err(anyhow!("server closed connection without a response"));
    }
    Ok(serde_json::from_str(&line)?)
}

#[cfg(unix)]
fn ipc_path(path: &Path) -> PathBuf {
    path.to_path_buf()
}

#[cfg(windows)]
fn ipc_path(path: &Path) -> PathBuf {
    use machine_fabric_core::sha256_bytes;

    let digest = sha256_bytes(path.to_string_lossy().to_ascii_lowercase().as_bytes());
    PathBuf::from(format!(r"\\.\pipe\machine-fabric-{digest}"))
}

#[cfg(unix)]
fn set_owner_only_permissions(path: &Path) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    Ok(())
}

#[cfg(windows)]
fn set_owner_only_permissions(_path: &Path) -> Result<()> {
    Ok(())
}

#[cfg(windows)]
fn windows_pipe_permissions(options: ListenerOptions<'_>) -> Result<ListenerOptions<'_>> {
    use interprocess::os::windows::{
        local_socket::ListenerOptionsExt, security_descriptor::SecurityDescriptor,
    };
    use widestring::U16CString;

    // LocalSystem, administrators, and authenticated local users may exchange
    // RPC frames. SSH still authenticates cross-node access; the pipe is never
    // exposed on the network.
    let sddl = U16CString::from_str("D:P(A;;GA;;;SY)(A;;GA;;;BA)(A;;GRGW;;;AU)")?;
    let descriptor = SecurityDescriptor::deserialize(&sddl)?;
    Ok(options.security_descriptor(descriptor))
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::net::UnixListener;

    #[test]
    fn stoppable_listener_delivers_large_response_to_slow_reader() {
        use std::os::unix::net::UnixStream;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("large.sock");
        let server = RpcServer::new(&path).bind().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let listener_stop = Arc::clone(&stop);
        let payload = "response".repeat(32768);
        let expected = payload.clone();
        let listener = thread::spawn(move || {
            server.serve(
                move |request| {
                    Response::success(request.request_id, serde_json::json!({"payload":payload}))
                },
                Some(listener_stop),
            )
        });
        let mut client = UnixStream::connect(&path).unwrap();
        write_json_frame(
            &mut client,
            &Request::new("status", serde_json::Value::Null),
        )
        .unwrap();
        // Force the response past the socket send buffer before draining it.
        thread::sleep(Duration::from_millis(100));
        let mut line = String::new();
        let read = BufReader::new(client).read_line(&mut line);
        stop.store(true, Ordering::Release);
        listener.join().unwrap().unwrap();
        read.unwrap();
        let response: Response = serde_json::from_str(&line).unwrap();
        assert!(response.ok);
        assert_eq!(response.result.unwrap()["payload"], expected);
    }

    #[test]
    fn concurrent_bind_cannot_unlink_active_endpoint() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("rpc.sock");
        let server = RpcServer::new(&path).bind().unwrap();
        assert!(RpcServer::new(&path).bind().is_err());
        assert!(std::os::unix::net::UnixStream::connect(&path).is_ok());
        drop(server);
        assert!(!path.exists());
        assert!(RpcServer::new(&path).bind().is_ok());
    }

    #[test]
    fn old_generation_drop_preserves_replacement_socket() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("rpc.sock");
        let server = RpcServer::new(&path).bind().unwrap();
        fs::remove_file(&path).unwrap();
        let replacement = UnixListener::bind(&path).unwrap();
        drop(server);
        assert!(path.exists());
        assert!(std::os::unix::net::UnixStream::connect(&path).is_ok());
        drop(replacement);
    }

    #[test]
    fn rollout_preserves_unlocked_legacy_listener_and_recovers_stale_socket() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("rpc.sock");
        let old = UnixListener::bind(&path).unwrap();
        assert!(RpcServer::new(&path).bind().is_err());
        assert!(path.exists());
        drop(old);
        // Parallel process tests can briefly inherit the legacy listener until
        // exec closes its CLOEXEC fd. Preserve it until it is actually dead.
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        let server = loop {
            match RpcServer::new(&path).bind() {
                Ok(server) => break server,
                Err(error) => {
                    assert!(std::time::Instant::now() < deadline, "{error:#}");
                    thread::sleep(Duration::from_millis(10));
                }
            }
        };
        drop(server);
        assert!(!path.exists());
    }

    #[test]
    fn bind_preserves_non_socket_file() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("rpc.sock");
        fs::write(&path, "important").unwrap();
        assert!(RpcServer::new(&path).bind().is_err());
        assert_eq!(fs::read_to_string(path).unwrap(), "important");
    }
}

#[cfg(test)]
mod frame_write_tests {
    use super::*;
    #[derive(Default)]
    struct Probe {
        bytes: Vec<u8>,
        writes: usize,
        flushes: usize,
        limit: usize,
        fail_after: Option<usize>,
    }
    impl Write for Probe {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.writes += 1;
            if self.fail_after.is_some_and(|n| self.bytes.len() >= n) {
                return Err(std::io::Error::other("controlled write failure"));
            }
            let count = bytes.len().min(self.limit);
            self.bytes.extend_from_slice(&bytes[..count]);
            Ok(count)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            self.flushes += 1;
            Ok(())
        }
    }
    fn large_response() -> Response {
        Response::success(
            "owned",
            serde_json::json!({"nodes":(0..12000).map(|i|
            serde_json::json!({"ref":format!("@e{i}"),"value":"Owned 中文🙂 with \"quotes\" and newline\n"})).collect::<Vec<_>>()}),
        )
    }
    #[test]
    fn large_frames_are_byte_exact_with_bounded_write_count() {
        let frame = large_response();
        let mut expected = serde_json::to_vec(&frame).unwrap();
        expected.push(b'\n');
        let mut p = Probe {
            limit: usize::MAX,
            ..Probe::default()
        };
        write_json_frame(&mut p, &frame).unwrap();
        assert_eq!(p.bytes, expected);
        assert!(p.writes <= expected.len().div_ceil(64 * 1024));
        assert_eq!(p.flushes, 1);
    }
    #[test]
    fn short_writes_preserve_unicode_and_one_complete_frame() {
        let frame = large_response();
        let mut expected = serde_json::to_vec(&frame).unwrap();
        expected.push(b'\n');
        let mut p = Probe {
            limit: 7,
            ..Probe::default()
        };
        write_json_frame(&mut p, &frame).unwrap();
        assert_eq!(p.bytes, expected);
    }
    #[test]
    fn partial_write_failure_never_retries_during_drop() {
        let frame = large_response();
        let expected = serde_json::to_vec(&frame).unwrap();
        let mut p = Probe {
            limit: 7,
            fail_after: Some(7),
            ..Probe::default()
        };
        assert!(write_json_frame(&mut p, &frame).is_err());
        assert_eq!(p.bytes, expected[..7]);
        assert_eq!(p.writes, 2);
        assert_eq!(p.flushes, 0);
    }
}

#[cfg(all(test, unix))]
mod controlled_ownership_tests {
    use super::*;
    #[test]
    fn both_listener_types_protect_each_others_live_endpoint() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("shared.sock");
        let legacy = RpcServer::new(&path).bind().unwrap();
        assert!(ControlledRpcServer::bind(&path).is_err());
        assert!(ControlledRpcServer::bind_legacy(&path).is_err());
        drop(legacy);
        let owned = ControlledRpcServer::bind_legacy(&path).unwrap();
        assert!(RpcServer::new(&path).bind().is_err());
        assert!(ControlledRpcServer::bind_legacy(&path).is_err());
        fs::remove_file(&path).unwrap();
        let replacement = std::os::unix::net::UnixListener::bind(&path).unwrap();
        drop(owned);
        assert!(path.exists());
        drop(replacement);
    }
}

/// A daemon-owned listener whose lifecycle is bounded by its caller. Unlike the
/// legacy permanent listener it never overwrites an existing endpoint.
pub(crate) struct ControlledRpcServer {
    listener: Listener,
    control_evidence: Option<Arc<fs::File>>,
    #[cfg(unix)]
    _ownership: SocketOwnership,
}

impl ControlledRpcServer {
    pub(crate) fn bind(path: &Path) -> Result<Self> {
        Self::bind_with_overwrite(path, false)
    }

    pub(crate) fn bind_legacy(path: &Path) -> Result<Self> {
        Self::bind_with_overwrite(path, true)
    }

    fn bind_with_overwrite(path: &Path, legacy: bool) -> Result<Self> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        #[cfg(unix)]
        let ownership = SocketOwnership::acquire(path)?;
        let mapped = ipc_path(path);
        let name = mapped.as_os_str().to_fs_name::<GenericFilePath>()?;
        let options = ListenerOptions::new()
            .name(name)
            .try_overwrite(legacy)
            .reclaim_name(false)
            // A Windows pipe is created in this mode. Accept-only would switch the
            // connected pipe back to blocking and race a disconnect before setup.
            .nonblocking(ListenerNonblockingMode::Both);
        #[cfg(windows)]
        let options = if legacy {
            windows_pipe_permissions(options)?
        } else {
            use interprocess::os::windows::{
                local_socket::ListenerOptionsExt, security_descriptor::SecurityDescriptor,
            };
            use widestring::U16CString;
            let sddl = U16CString::from_str("D:P(A;;GA;;;SY)(A;;GA;;;BA)(A;;GRGW;;;OW)")?;
            options.security_descriptor(SecurityDescriptor::deserialize(&sddl)?)
        };
        let listener = options.create_sync().context("bind daemon IPC")?;
        #[cfg(unix)]
        let ownership = ownership.bound()?;
        let server = Self {
            listener,
            control_evidence: None,
            #[cfg(unix)]
            _ownership: ownership,
        };
        set_owner_only_permissions(path)?;
        Ok(server)
    }

    // The executor creates this optional, fixed-size file in its protected lease directory.
    // A missing file keeps older executors compatible. Evidence never authorizes an action.
    pub(crate) fn observe_control(&mut self, path: &Path) {
        use std::io::Read;
        let mut options = fs::OpenOptions::new();
        options.read(true).write(true);
        #[cfg(windows)]
        std::os::windows::fs::OpenOptionsExt::custom_flags(
            &mut options,
            windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT,
        );
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::custom_flags(
            &mut options,
            libc::O_NOFOLLOW | libc::O_NONBLOCK,
        );
        let Ok(mut file) = options.open(path) else {
            return;
        };
        let Ok(meta) = file.metadata() else { return };
        let mut header = [0; 8];
        if meta.is_file()
            && meta.len() == 8200
            && file.read_exact(&mut header).is_ok()
            && &header == b"CCMCTRL1"
        {
            self.control_evidence = Some(Arc::new(file));
        }
    }

    pub(crate) fn serve(
        self,
        handler: impl Fn(Request) -> Response + Send + Sync + 'static,
        stopped: impl Fn() -> bool + Send + Sync + 'static,
        maximum_frame: usize,
        maximum_clients: usize,
    ) -> Result<()> {
        let handler = Arc::new(handler);
        let stopped: Arc<dyn Fn() -> bool + Send + Sync> = Arc::new(stopped);
        let active = Arc::new(AtomicUsize::new(0));
        while !stopped() {
            match self.listener.accept() {
                Ok(mut stream) => {
                    if active.load(Ordering::Acquire) >= maximum_clients {
                        drop(stream);
                        continue;
                    }
                    active.fetch_add(1, Ordering::AcqRel);
                    let active = active.clone();
                    let evidence = self.control_evidence.clone();
                    let handler = handler.clone();
                    let stopped = stopped.clone();
                    thread::spawn(move || {
                        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                            || -> Result<()> {
                                let deadline = Instant::now() + Duration::from_secs(30);
                                let bytes = read_controlled(
                                    &mut stream,
                                    maximum_frame,
                                    deadline,
                                    &*stopped,
                                )?;
                                let request: Request = serde_json::from_slice(&bytes)?;
                                let trace = evidence.as_deref().and_then(|file| {
                                    if request.action != "peer.status"
                                        && request.action != "peer.renew"
                                    {
                                        return None;
                                    }
                                    let raw = request
                                        .request_id
                                        .strip_prefix("req_")
                                        .unwrap_or(&request.request_id);
                                    uuid::Uuid::parse_str(raw).ok().map(|id| (file, id))
                                });
                                write_control_evidence(trace, ControlStage::Received);
                                if stopped() {
                                    write_control_evidence(trace, ControlStage::ChannelStopped);
                                    return Ok(());
                                }
                                let response = handler(request);
                                let mut bytes = serde_json::to_vec(&response)?;
                                if bytes.len() >= maximum_frame {
                                    bytes = serde_json::to_vec(&Response::failure(
                                        response.request_id,
                                        RpcError::new(
                                            "IPC_FRAME_TOO_LARGE",
                                            "response exceeds IPC limit",
                                        ),
                                    ))?;
                                }
                                bytes.push(b'\n');
                                let result = write_controlled(
                                    &mut stream,
                                    &bytes,
                                    Instant::now() + Duration::from_secs(30),
                                    &*stopped,
                                );
                                write_control_evidence(
                                    trace,
                                    if result.is_ok() {
                                        ControlStage::ReplyWritten
                                    } else {
                                        ControlStage::WriteFailed
                                    },
                                );
                                result
                            },
                        ));
                        active.fetch_sub(1, Ordering::AcqRel);
                    });
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }
}

#[repr(u8)]
enum ControlStage {
    Received = 1,
    ReplyWritten = 2,
    WriteFailed = 3,
    ChannelStopped = 4,
}

// Each UUID selects one of 256 slots. Readers must compare the full UUID before using
// a slot. Fixed offsets bound storage and avoid replacing files on a live Windows lease.
fn write_control_evidence(trace: Option<(&fs::File, uuid::Uuid)>, stage: ControlStage) {
    let Some((file, id)) = trace else { return };
    let mut record = [0u8; 32];
    record[..16].copy_from_slice(id.as_bytes());
    record[16..20].copy_from_slice(&std::process::id().to_le_bytes());
    record[20] = stage as u8;
    let time = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    record[24..].copy_from_slice(&(time.as_millis() as u64).to_le_bytes());
    let offset = 8 + u64::from(id.as_bytes()[0]) * 32;
    #[cfg(unix)]
    let _ = std::os::unix::fs::FileExt::write_at(file, &record, offset);
    #[cfg(windows)]
    let _ = std::os::windows::fs::FileExt::seek_write(file, &record, offset);
}

fn check_io(deadline: Instant, stopped: &dyn Fn() -> bool) -> Result<()> {
    if stopped() {
        return Err(anyhow!("IPC cancelled"));
    }
    if Instant::now() >= deadline {
        return Err(anyhow!("IPC deadline elapsed"));
    }
    Ok(())
}

fn read_controlled(
    stream: &mut Stream,
    maximum: usize,
    deadline: Instant,
    stopped: &dyn Fn() -> bool,
) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut buffer = [0u8; 16 * 1024];
    loop {
        check_io(deadline, stopped)?;
        match controlled_read(stream, &mut buffer) {
            Ok(0) => return Err(anyhow!("IPC closed before a complete frame")),
            Ok(count) => {
                let count = buffer[..count]
                    .iter()
                    .position(|b| *b == b'\n')
                    .map(|i| i + 1)
                    .unwrap_or(count);
                if count > maximum.saturating_sub(bytes.len()) {
                    return Err(anyhow!("IPC frame limit exceeded"));
                }
                bytes.extend_from_slice(&buffer[..count]);
                if bytes.last() == Some(&b'\n') {
                    return Ok(bytes);
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(5))
            }
            Err(error) => return Err(error.into()),
        }
    }
}

fn controlled_read(stream: &mut Stream, buffer: &mut [u8]) -> std::io::Result<usize> {
    use std::io::Read;
    #[cfg(windows)]
    {
        use std::os::windows::io::{AsHandle, AsRawHandle};
        use windows_sys::Win32::System::Pipes::PeekNamedPipe;
        let Stream::NamedPipe(pipe) = &*stream;
        let mut available = 0;
        // PIPE_NOWAIT reports ERROR_NO_DATA for an idle connected pipe. Some
        // std/interprocess versions turn this into BrokenPipe or EOF. Peek
        // preserves the distinction between idle and disconnected, and this
        // connection has exactly one reader so no other read can consume it.
        let ok = unsafe {
            PeekNamedPipe(
                pipe.as_handle().as_raw_handle(),
                std::ptr::null_mut(),
                0,
                std::ptr::null_mut(),
                &mut available,
                std::ptr::null_mut(),
            )
        };
        if ok == 0 {
            return Err(std::io::Error::last_os_error());
        }
        if available == 0 {
            return Err(std::io::ErrorKind::WouldBlock.into());
        }
    }
    stream.read(buffer)
}

fn write_controlled(
    stream: &mut Stream,
    mut bytes: &[u8],
    deadline: Instant,
    stopped: &dyn Fn() -> bool,
) -> Result<()> {
    while !bytes.is_empty() {
        check_io(deadline, stopped)?;
        match stream.write(bytes) {
            // A full PIPE_NOWAIT buffer completes a byte-mode write with zero
            // progress. It is backpressure, not evidence of a closed pipe.
            #[cfg(windows)]
            Ok(0) => thread::sleep(Duration::from_millis(5)),
            #[cfg(not(windows))]
            Ok(0) => return Err(anyhow!("IPC closed while writing")),
            Ok(count) => bytes = &bytes[count..],
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(5))
            }
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

pub(crate) fn call_unix_controlled(
    socket: &Path,
    request: &Request,
    maximum_frame: usize,
    timeout: Duration,
    stopped: &dyn Fn() -> bool,
) -> Result<Response> {
    use interprocess::{ConnectWaitMode, local_socket::ConnectOptions};
    let deadline = Instant::now() + timeout;
    check_io(deadline, stopped)?;
    let mapped = ipc_path(socket);
    let name = mapped.as_os_str().to_fs_name::<GenericFilePath>()?;
    let mut stream = loop {
        check_io(deadline, stopped)?;
        let slice =
            Duration::from_millis(20).min(deadline.saturating_duration_since(Instant::now()));
        match ConnectOptions::new()
            .name(name.clone())
            .wait_mode(ConnectWaitMode::Timeout(slice))
            .nonblocking_stream(true)
            .connect_sync()
        {
            Ok(stream) => break stream,
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::TimedOut
                        | std::io::ErrorKind::WouldBlock
                        | std::io::ErrorKind::Interrupted
                ) =>
            {
                thread::sleep(Duration::from_millis(5));
            }
            Err(error) => return Err(error.into()),
        }
    };
    let mut bytes = serde_json::to_vec(request)?;
    if bytes.len() >= maximum_frame {
        return Err(anyhow!("IPC request exceeds frame limit"));
    }
    bytes.push(b'\n');
    write_controlled(&mut stream, &bytes, deadline, stopped)?;
    let bytes = read_controlled(&mut stream, maximum_frame, deadline, stopped)?;
    Ok(serde_json::from_slice(&bytes)?)
}

#[cfg(test)]
mod controlled_tests {
    use super::*;

    #[test]
    fn controlled_rpc_waits_for_idle_pipe_and_cancels_without_a_response() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("controlled.sock");
        let server = ControlledRpcServer::bind(&path).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let listener_stop = stop.clone();
        let thread = thread::spawn(move || {
            server.serve(
                |request| {
                    thread::sleep(Duration::from_millis(150));
                    Response::success(request.request_id, serde_json::json!({"ready":true}))
                },
                move || listener_stop.load(Ordering::Acquire),
                1024 * 1024,
                4,
            )
        });
        let response = call_unix_controlled(
            &path,
            &Request::new("ping", serde_json::Value::Null),
            1024 * 1024,
            Duration::from_secs(3),
            &|| false,
        )
        .unwrap();
        assert!(response.ok);
        let started = Instant::now();
        assert!(
            call_unix_controlled(
                &path,
                &Request::new("ping", serde_json::Value::Null),
                1024 * 1024,
                Duration::from_secs(3),
                &|| started.elapsed() > Duration::from_millis(40)
            )
            .is_err()
        );
        assert!(started.elapsed() < Duration::from_secs(1));
        stop.store(true, Ordering::Release);
        thread.join().unwrap().unwrap();
    }
}

#[cfg(test)]
mod control_evidence_tests {
    use super::*;
    use std::sync::atomic::AtomicBool;

    #[test]
    fn abandoning_a_partial_request_does_not_close_the_listener() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("control");
        let server = ControlledRpcServer::bind(&path).unwrap();
        let done = Arc::new(AtomicBool::new(false));
        let stop = done.clone();
        let worker = thread::spawn(move || {
            server.serve(
                |r| Response::success(r.request_id, serde_json::Value::Null),
                move || stop.load(Ordering::Acquire),
                2048,
                2,
            )
        });
        let mapped = ipc_path(&path);
        let name = mapped.as_os_str().to_fs_name::<GenericFilePath>().unwrap();
        let mut abandoned = Stream::connect(name).unwrap();
        abandoned.write_all(b"{").unwrap();
        drop(abandoned);
        let reply = call_unix_controlled(
            &path,
            &Request::new("peer.status", serde_json::Value::Null),
            2048,
            Duration::from_secs(2),
            &|| false,
        )
        .unwrap();
        done.store(true, Ordering::Release);
        worker.join().unwrap().unwrap();
        assert!(reply.ok);
    }

    #[test]
    fn default_control_request_ids_are_recorded_after_reply() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("control");
        let evidence = root.path().join("control-evidence.bin");
        let mut bytes = vec![0; 8200];
        bytes[..8].copy_from_slice(b"CCMCTRL1");
        fs::write(&evidence, bytes).unwrap();
        let mut server = ControlledRpcServer::bind(&path).unwrap();
        server.observe_control(&evidence);
        let done = Arc::new(AtomicBool::new(false));
        let stopping = done.clone();
        let worker = thread::spawn(move || {
            server.serve(
                |r| Response::success(r.request_id, serde_json::Value::Null),
                move || stopping.load(Ordering::Acquire),
                2048,
                2,
            )
        });
        for action in ["peer.status", "peer.renew"] {
            let request = Request::new(action, serde_json::Value::Null);
            let id =
                uuid::Uuid::parse_str(request.request_id.strip_prefix("req_").unwrap()).unwrap();
            let response =
                call_unix_controlled(&path, &request, 2048, Duration::from_secs(2), &|| false)
                    .unwrap();
            assert_eq!(response.request_id, request.request_id);
            let offset = 8 + usize::from(id.as_bytes()[0]) * 32;
            let deadline = Instant::now() + Duration::from_secs(2);
            loop {
                let bytes = fs::read(&evidence).unwrap();
                if &bytes[offset..offset + 16] == id.as_bytes() && bytes[offset + 20] == 2 {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "missing reply evidence for {action}"
                );
                thread::sleep(Duration::from_millis(5));
            }
        }
        done.store(true, Ordering::Release);
        worker.join().unwrap().unwrap();
    }

    #[test]
    fn capture_request_when_channel_closes_between_receive_and_reply() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("control");
        let evidence = root.path().join("control-evidence.bin");
        let mut bytes = vec![0u8; 8200];
        bytes[..8].copy_from_slice(b"CCMCTRL1");
        fs::write(&evidence, bytes).unwrap();
        let mut server = ControlledRpcServer::bind(&path).unwrap();
        server.observe_control(&evidence);
        let done = Arc::new(AtomicBool::new(false));
        let stopping = done.clone();
        let worker = thread::spawn(move || {
            server.serve(
                move |r| {
                    done.store(true, Ordering::Release);
                    Response::success(r.request_id, serde_json::Value::Null)
                },
                move || stopping.load(Ordering::Acquire),
                2048,
                2,
            )
        });
        let mut request = Request::new("peer.status", serde_json::Value::Null);
        let id = uuid::Uuid::new_v4();
        request.request_id = id.to_string();
        assert!(
            call_unix_controlled(&path, &request, 2048, Duration::from_secs(2), &|| false).is_err()
        );
        worker.join().unwrap().unwrap();
        let bytes = fs::read(evidence).unwrap();
        let offset = 8 + usize::from(id.as_bytes()[0]) * 32;
        assert_eq!(&bytes[offset..offset + 16], id.as_bytes());
        assert_eq!(bytes[offset + 20], 3);
    }
}
