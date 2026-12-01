//! The client half of the Muse Session Protocol.
//!
//! `muse serve` speaks newline-delimited JSON-RPC 2.0 on its stdin and stdout,
//! and the process that owns those pipes is its only client. This module is
//! that client and nothing more: it numbers requests, matches their answers,
//! and hands everything the host says unprompted to whoever reads the event
//! channel. Server requests are passed with their id so the bridge decides how
//! to answer each one via [`Msp::respond`].

use serde_json::{Value, json};
use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{mpsc, oneshot};

/// Maximum line length accepted from `muse serve` (16 MiB).
const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;
/// Maximum characters logged when a frame cannot be parsed as JSON.
const MAX_LOG_CHARS: usize = 200;
const MAX_STDERR_BYTES: usize = 64 * 1024;
const MAX_STDERR_LINE_CHARS: usize = 500;

/// User-facing error when the `muse` executable cannot be found.
pub const MISSING_MUSE_MESSAGE: &str = "Muse Code is not installed. Install it from https://dev.meta.ai (curl -fsSL https://dev.meta.ai/install.sh | bash, or irm https://dev.meta.ai/install.ps1 | iex on Windows), or pass --muse <PATH>.";

/// Resolves the `muse` executable through `PATH` and `PATHEXT` (or as a direct path).
pub fn resolve_muse(muse: &Path) -> Result<PathBuf, String> {
    which::which(muse).map_err(|_| MISSING_MUSE_MESSAGE.to_string())
}

/// Something the host said that was not an answer to one of our requests.
#[derive(Debug)]
pub enum Event {
    Notification {
        method: String,
        params: Value,
    },
    /// A server-initiated request (`approval/request`, `userInput/request`, or
    /// an unknown method). The bridge answers via [`Msp::respond`].
    Request {
        id: Value,
        method: String,
        params: Value,
    },
    /// Internal barrier used by [`Msp::flush_events`] so handlers can wait for
    /// earlier host notifications to be routed before answering a request.
    Sync(oneshot::Sender<()>),
}

/// An error answer from the host, or the host having gone away.
#[derive(Clone, Debug, PartialEq)]
pub struct RpcError {
    pub code: i64,
    pub message: String,
    pub data: Option<Value>,
}

impl RpcError {
    fn host_gone() -> Self {
        Self {
            code: -32603,
            message: "muse serve has exited".to_string(),
            data: None,
        }
    }

    pub fn method_not_found() -> Self {
        Self {
            code: -32601,
            message: "method not found".to_string(),
            data: Some(json!({"kind": "methodNotFound", "retryable": false})),
        }
    }

    /// The stable `error.data.kind` MSP puts on every error, when present.
    pub fn kind(&self) -> Option<&str> {
        self.data.as_ref()?.get("kind")?.as_str()
    }
}

impl std::fmt::Display for RpcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.kind() {
            Some(kind) => write!(f, "{} ({kind})", self.message),
            None => f.write_str(&self.message),
        }
    }
}

type Pending = Arc<Mutex<HashMap<u64, oneshot::Sender<Result<Value, RpcError>>>>>;

/// A connection to one `muse serve` host.
pub struct Msp {
    outgoing: mpsc::UnboundedSender<String>,
    events: mpsc::WeakUnboundedSender<Event>,
    pending: Pending,
    next_id: AtomicU64,
}

impl Msp {
    /// Speaks MSP over a pair of byte streams. Production passes the child's
    /// pipes; tests pass an in-memory duplex with a scripted host behind it.
    pub fn connect(
        reader: impl AsyncRead + Unpin + Send + 'static,
        writer: impl AsyncWrite + Unpin + Send + 'static,
    ) -> (Self, mpsc::UnboundedReceiver<Event>) {
        let (outgoing, lines) = mpsc::unbounded_channel();
        let (events, received) = mpsc::unbounded_channel();
        let weak_events = events.downgrade();
        let weak_outgoing = outgoing.downgrade();
        let pending: Pending = Arc::default();
        tokio::spawn(write_lines(writer, lines));
        tokio::spawn(read_lines(reader, pending.clone(), events, weak_outgoing));
        let msp = Self {
            outgoing,
            events: weak_events,
            pending,
            next_id: AtomicU64::new(1),
        };
        (msp, received)
    }

    /// Waits until every host event queued before this call has been processed
    /// by the event router, preserving wire order between a host notification
    /// and the response that followed it.
    pub(crate) async fn flush_events(&self) {
        if let Some(events) = self.events.upgrade() {
            let (tx, rx) = oneshot::channel();
            if events.send(Event::Sync(tx)).is_ok() {
                let _ = rx.await;
            }
        }
    }

    pub async fn request(&self, method: &str, params: Value) -> Result<Value, RpcError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (answer, answered) = oneshot::channel();
        lock(&self.pending).insert(id, answer);
        let line = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        if self.outgoing.send(line.to_string()).is_err() {
            lock(&self.pending).remove(&id);
            return Err(RpcError::host_gone());
        }
        answered
            .await
            .unwrap_or_else(|_| Err(RpcError::host_gone()))
    }

    pub async fn request_within(
        &self,
        method: &str,
        params: Value,
        bound: Duration,
    ) -> Result<Value, RpcError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (answer, answered) = oneshot::channel();
        lock(&self.pending).insert(id, answer);
        let line = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        if self.outgoing.send(line.to_string()).is_err() {
            lock(&self.pending).remove(&id);
            return Err(RpcError::host_gone());
        }
        match tokio::time::timeout(bound, answered).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(RpcError::host_gone()),
            Err(_) => {
                lock(&self.pending).remove(&id);
                Err(RpcError {
                    code: -32603,
                    message: format!(
                        "muse serve did not answer {method} within {}s",
                        bound.as_secs()
                    ),
                    data: Some(json!({"kind": "timeout"})),
                })
            }
        }
    }

    pub fn respond(&self, id: Value, response: Result<Value, RpcError>) {
        let frame = match response {
            Ok(result) => json!({"jsonrpc": "2.0", "id": id, "result": result}),
            Err(error) => {
                let mut err = json!({"code": error.code, "message": error.message});
                if let Some(data) = error.data {
                    err["data"] = data;
                }
                json!({"jsonrpc": "2.0", "id": id, "error": err})
            }
        };
        let _ = self.outgoing.send(frame.to_string());
    }

    pub fn notify(&self, method: &str, params: Option<Value>) {
        let mut line = json!({"jsonrpc": "2.0", "method": method});
        if let Some(params) = params {
            line["params"] = params;
        }
        let _ = self.outgoing.send(line.to_string());
    }
}

/// Arguments and executable for spawning `muse serve`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServeArgs {
    pub muse: PathBuf,
    pub settings: Vec<(String, String)>,
    pub trust_workspace: bool,
    pub extra: Vec<String>,
}

impl ServeArgs {
    pub fn new(
        muse: PathBuf,
        settings: Vec<(String, String)>,
        trust_workspace: bool,
        extra: Vec<String>,
    ) -> Self {
        Self {
            muse,
            settings,
            trust_workspace,
            extra,
        }
    }

    /// Separate argv entries passed to the `muse` executable (never through a shell).
    pub fn command_args(&self) -> Vec<String> {
        let mut argv = vec!["serve".to_string()];
        for (key, value) in &self.settings {
            argv.push("-c".to_string());
            argv.push(format!("{key}={value}"));
        }
        if self.trust_workspace {
            argv.push("--trust-workspace".to_string());
        }
        argv.extend(self.extra.iter().cloned());
        argv
    }

    /// True if the caller explicitly passed `--disable-sandbox` to `muse serve`.
    pub fn disable_sandbox(&self) -> bool {
        self.extra.iter().any(|arg| arg == "--disable-sandbox")
    }

    /// Builds the `muse serve` command without spawning it.
    pub fn build_command(&self) -> Command {
        let mut cmd = Command::new(&self.muse);
        cmd.args(self.command_args())
            .env("MUSE_NO_AUTO_UPDATE", "1")
            .env_remove("META_API_KEY")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(windows)]
        cmd.creation_flags(0x0800_0000); // CREATE_NO_WINDOW
        cmd
    }
}

/// Starts `muse serve` with the given arguments.
///
/// `META_API_KEY` is removed from the child's environment because Muse
/// prefers it over the account login, and this adapter exists to run on the
/// person's subscription. A key stored with `muse auth set` is unaffected.
pub fn spawn(args: &ServeArgs) -> std::io::Result<(Child, Msp, mpsc::UnboundedReceiver<Event>)> {
    let (child, msp, events, _stderr) = spawn_with_stderr(args)?;
    Ok((child, msp, events))
}

/// Like [`spawn`], also returning the handle for the stderr-forwarding task so
/// callers can drain remaining lines before process exit.
pub(crate) fn spawn_with_stderr(
    args: &ServeArgs,
) -> std::io::Result<(
    Child,
    Msp,
    mpsc::UnboundedReceiver<Event>,
    tokio::task::JoinHandle<()>,
)> {
    let mut child = args.build_command().spawn()?;
    let stdin = child.stdin.take().expect("stdin was piped");
    let stdout = child.stdout.take().expect("stdout was piped");
    let stderr = child.stderr.take().expect("stderr was piped");
    let stderr_task = tokio::spawn(forward_stderr(stderr));
    let (msp, events) = Msp::connect(stdout, stdin);
    Ok((child, msp, events, stderr_task))
}

pub(crate) fn format_stderr_line(raw: &[u8]) -> Option<String> {
    let decoded = String::from_utf8_lossy(raw);
    let trimmed = decoded.trim_end_matches(['\n', '\r']);
    if trimmed.is_empty() {
        return None;
    }
    let body = trimmed.strip_prefix("muse serve: ").unwrap_or(trimmed);
    let truncated: String = body.chars().take(MAX_STDERR_LINE_CHARS).collect();
    Some(format!("muse serve: {truncated}"))
}

async fn forward_stderr(stderr: impl AsyncRead + Unpin) {
    forward_stderr_to(stderr, std::io::stderr()).await;
}

async fn forward_stderr_to(stderr: impl AsyncRead + Unpin, mut out: impl Write) {
    let mut reader = BufReader::new(stderr);
    while let Ok(outcome) = read_bounded_line(&mut reader, MAX_STDERR_BYTES).await {
        match outcome {
            LineOutcome::Eof => break,
            LineOutcome::Oversized { bytes, .. } => {
                let _ = writeln!(
                    out,
                    "muse serve: <dropped oversized stderr line ({bytes} bytes)>"
                );
            }
            LineOutcome::Line(raw) => {
                if let Some(line) = format_stderr_line(&raw) {
                    let _ = writeln!(out, "{line}");
                }
            }
        }
    }
}

/// A fresh MSP idempotency handle. Every command carries one, and the host
/// derives a turn's id from the `turn/start` that created it.
pub(crate) fn command_id() -> String {
    uuid::Uuid::now_v7().to_string()
}

async fn write_lines(
    mut writer: impl AsyncWrite + Unpin,
    mut lines: mpsc::UnboundedReceiver<String>,
) {
    while let Some(line) = lines.recv().await {
        let written = async {
            writer.write_all(line.as_bytes()).await?;
            writer.write_all(b"\n").await?;
            writer.flush().await
        };
        if written.await.is_err() {
            break;
        }
    }
    // Dropping the writer closes the host's stdin, which is how it is told
    // to shut down.
}

/// Bytes kept from the start of an oversized frame to recover its JSON-RPC `id`.
const OVERSIZED_HEAD_BYTES: usize = 512;

#[derive(Debug, PartialEq, Eq)]
enum LineOutcome {
    Line(Vec<u8>),
    Oversized { bytes: usize, head: Vec<u8> },
    Eof,
}

/// Reads one `\n`-terminated byte line without buffering more than `max_bytes`.
async fn read_bounded_line(
    reader: &mut BufReader<impl AsyncRead + Unpin>,
    max_bytes: usize,
) -> std::io::Result<LineOutcome> {
    let mut buf = Vec::new();
    let mut total = 0usize;
    let mut oversized = false;
    loop {
        let chunk = reader.fill_buf().await?;
        if chunk.is_empty() {
            return Ok(if total == 0 {
                LineOutcome::Eof
            } else if oversized {
                LineOutcome::Oversized {
                    bytes: total,
                    head: buf,
                }
            } else {
                LineOutcome::Line(buf)
            });
        }
        let newline = chunk.iter().position(|&b| b == b'\n');
        let take = newline.map_or(chunk.len(), |i| i + 1);
        total += take;
        if !oversized {
            if total > max_bytes {
                oversized = true;
                let keep = OVERSIZED_HEAD_BYTES.min(max_bytes);
                if buf.len() < keep {
                    let need = (keep - buf.len()).min(take);
                    buf.extend_from_slice(&chunk[..need]);
                }
                buf.truncate(keep);
                buf.shrink_to_fit();
            } else {
                buf.extend_from_slice(&chunk[..take]);
            }
        }
        reader.consume(take);
        if newline.is_some() {
            return Ok(if oversized {
                LineOutcome::Oversized {
                    bytes: total,
                    head: buf,
                }
            } else {
                LineOutcome::Line(buf)
            });
        }
    }
}

/// Scans the prefix of an oversized JSON-RPC object for its top-level (depth 1)
/// `"id"` and `"method"` members, ignoring anything nested or inside strings.
fn extract_top_level_header(head: &[u8]) -> (Option<Value>, bool) {
    let mut i = 0;
    while i < head.len() && head[i].is_ascii_whitespace() {
        i += 1;
    }
    if head.get(i) != Some(&b'{') {
        return (None, false);
    }
    i += 1;
    let mut depth = 1usize;
    let mut id: Option<Value> = None;
    let mut has_method = false;

    while i < head.len() && depth > 0 {
        match head[i] {
            b'{' | b'[' => {
                depth += 1;
                i += 1;
            }
            b'}' | b']' => {
                depth = depth.saturating_sub(1);
                i += 1;
            }
            b'"' => {
                let start = i;
                let Some(end) = scan_json_string(head, i) else {
                    break;
                };
                i = end;
                if depth != 1 {
                    continue;
                }
                let mut j = i;
                while j < head.len() && head[j].is_ascii_whitespace() {
                    j += 1;
                }
                if head.get(j) != Some(&b':') {
                    continue;
                }
                let key = &head[start..end];
                if key == b"\"method\"" {
                    has_method = true;
                } else if key == b"\"id\"" {
                    j += 1;
                    while j < head.len() && head[j].is_ascii_whitespace() {
                        j += 1;
                    }
                    if head.get(j) == Some(&b'"') {
                        if let Some(val_end) = scan_json_string(head, j) {
                            if let Ok(s) = serde_json::from_slice::<String>(&head[j..val_end]) {
                                id = Some(Value::String(s));
                            }
                            i = val_end;
                        } else {
                            break;
                        }
                    } else if matches!(head.get(j), Some(b'-' | b'0'..=b'9')) {
                        let val_start = j;
                        if head[j] == b'-' {
                            j += 1;
                        }
                        let digits_start = j;
                        while j < head.len() && head[j].is_ascii_digit() {
                            j += 1;
                        }
                        // Require a closing JSON delimiter so a truncated number at the end
                        // of the 512-byte head is never misread as a shorter id.
                        if j > digits_start
                            && matches!(
                                head.get(j),
                                Some(b',' | b'}' | b' ' | b'\t' | b'\r' | b'\n')
                            )
                            && let Ok(raw) = std::str::from_utf8(&head[val_start..j])
                        {
                            if let Ok(n) = raw.parse::<u64>() {
                                id = Some(json!(n));
                            } else if let Ok(n) = raw.parse::<i64>() {
                                id = Some(json!(n));
                            }
                        }
                        i = j;
                    }
                }
            }
            _ => i += 1,
        }
    }
    (id, has_method)
}

/// Returns the byte index just past the closing `"` of a JSON string starting at `start`,
/// or `None` if the string is truncated before closing.
fn scan_json_string(bytes: &[u8], start: usize) -> Option<usize> {
    let mut i = start + 1;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => i += 2,
            b'"' => return Some(i + 1),
            _ => i += 1,
        }
    }
    None
}

async fn read_lines(
    reader: impl AsyncRead + Unpin,
    pending: Pending,
    events: mpsc::UnboundedSender<Event>,
    outgoing: mpsc::WeakUnboundedSender<String>,
) {
    let mut reader = BufReader::new(reader);
    while let Ok(outcome) = read_bounded_line(&mut reader, MAX_FRAME_BYTES).await {
        let raw = match outcome {
            LineOutcome::Eof => break,
            LineOutcome::Oversized { bytes, head } => {
                crate::log_line(&format!(
                    "muse-acp: dropped an oversized frame ({bytes} bytes)"
                ));
                let (id, has_method) = extract_top_level_header(&head);
                if has_method {
                    if let Some(id) = id
                        && let Some(outgoing) = outgoing.upgrade()
                    {
                        let frame = json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": {
                                "code": -32603,
                                "message": format!(
                                    "muse serve request was too large ({bytes} bytes, limit {} MiB)",
                                    MAX_FRAME_BYTES / (1024 * 1024)
                                ),
                                "data": {"kind": "requestTooLarge", "retryable": false}
                            }
                        });
                        let _ = outgoing.send(frame.to_string());
                    }
                } else if let Some(id) = id.as_ref().and_then(Value::as_u64)
                    && let Some(answer) = lock(&pending).remove(&id)
                {
                    let _ = answer.send(Err(RpcError {
                        code: -32603,
                        message: format!(
                            "muse serve reply was too large ({bytes} bytes, limit {} MiB)",
                            MAX_FRAME_BYTES / (1024 * 1024)
                        ),
                        data: Some(json!({"kind": "responseTooLarge"})),
                    }));
                }
                continue;
            }
            LineOutcome::Line(bytes) => bytes,
        };
        let decoded = String::from_utf8_lossy(&raw);
        let line = decoded.trim_end_matches(['\n', '\r']);
        if line.trim().is_empty() {
            continue;
        }
        let Ok(message) = serde_json::from_str::<Value>(line) else {
            let preview: String = line.chars().take(MAX_LOG_CHARS).collect();
            crate::log_line(&format!(
                "muse-acp: unreadable line from muse serve: {preview}"
            ));
            continue;
        };
        let method = message
            .get("method")
            .and_then(Value::as_str)
            .map(str::to_string);
        let id = message.get("id").cloned().filter(|id| !id.is_null());
        let params = message.get("params").cloned().unwrap_or(Value::Null);
        match (method, id) {
            (Some(method), Some(id)) => {
                let _ = events.send(Event::Request { id, method, params });
            }
            (Some(method), None) => {
                let _ = events.send(Event::Notification { method, params });
            }
            (None, Some(id)) => {
                let Some(answer) = id.as_u64().and_then(|id| lock(&pending).remove(&id)) else {
                    continue;
                };
                let _ = answer.send(match message.get("error") {
                    Some(error) => Err(RpcError {
                        code: error.get("code").and_then(Value::as_i64).unwrap_or(-32603),
                        message: error
                            .get("message")
                            .and_then(Value::as_str)
                            .unwrap_or("muse serve refused the request")
                            .to_string(),
                        data: error.get("data").cloned(),
                    }),
                    None => Ok(message.get("result").cloned().unwrap_or(Value::Null)),
                });
            }
            (None, None) => {}
        }
    }
    // The host is gone: every caller still waiting hears so, and the event
    // channel closes when `events` drops here.
    for (_, answer) in lock(&pending).drain() {
        let _ = answer.send(Err(RpcError::host_gone()));
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsStr;

    #[test]
    fn spawn_sets_no_auto_update_and_drops_the_api_key() {
        let args = ServeArgs::new(
            PathBuf::from("muse"),
            vec![("reasoning_effort".to_string(), "high".to_string())],
            false,
            vec!["--provider".to_string(), "echo".to_string()],
        );
        let cmd = args.build_command();
        let envs: Vec<(&OsStr, Option<&OsStr>)> = cmd.as_std().get_envs().collect();
        assert!(
            envs.contains(&(OsStr::new("MUSE_NO_AUTO_UPDATE"), Some(OsStr::new("1")))),
            "expected MUSE_NO_AUTO_UPDATE=1 in {envs:?}"
        );
        assert!(
            envs.contains(&(OsStr::new("META_API_KEY"), None)),
            "expected META_API_KEY removal in {envs:?}"
        );
    }

    #[test]
    fn stderr_lines_are_prefixed_and_truncated() {
        assert_eq!(
            format_stderr_line(b"exit reason recorded: stdin_closed\n").as_deref(),
            Some("muse serve: exit reason recorded: stdin_closed")
        );
        assert_eq!(
            format_stderr_line(b"muse serve: exit reason recorded: stdin_closed\r\n").as_deref(),
            Some("muse serve: exit reason recorded: stdin_closed")
        );
        let huge = format!("{}\n", "x".repeat(800));
        let formatted = format_stderr_line(huge.as_bytes()).unwrap();
        assert!(formatted.starts_with("muse serve: "));
        assert_eq!(
            formatted.len(),
            "muse serve: ".len() + MAX_STDERR_LINE_CHARS
        );
    }

    #[tokio::test]
    async fn oversized_reply_fails_matching_pending_request_immediately() {
        let (client_io, host_io) = tokio::io::duplex(64 * 1024);
        let (client_read, client_write) = tokio::io::split(client_io);
        let (host_read, mut host_write) = tokio::io::split(host_io);
        let (msp, _events) = Msp::connect(client_read, client_write);

        let host = tokio::spawn(async move {
            let mut reader = BufReader::new(host_read);
            let mut req_line = String::new();
            tokio::io::AsyncBufReadExt::read_line(&mut reader, &mut req_line)
                .await
                .unwrap();
            let req: Value = serde_json::from_str(&req_line).unwrap();
            let id = req["id"].as_u64().unwrap();
            let header = format!(r#"{{"jsonrpc":"2.0","id":{id},"result":{{"blob":""#);
            host_write.write_all(header.as_bytes()).await.unwrap();
            let chunk = vec![b'a'; 64 * 1024];
            let mut written = header.len();
            while written <= MAX_FRAME_BYTES {
                host_write.write_all(&chunk).await.unwrap();
                written += chunk.len();
            }
            host_write.write_all(b"\"}\n").await.unwrap();
            host_write.flush().await.unwrap();
        });

        let err = tokio::time::timeout(
            Duration::from_secs(5),
            msp.request_within("session/resume", json!({}), Duration::from_secs(60)),
        )
        .await
        .expect("oversized reply must fail at once, not wait for the 60s timeout")
        .expect_err("oversized reply must return an error");
        assert_eq!(err.kind(), Some("responseTooLarge"));
        assert!(
            err.message.contains("too large"),
            "unexpected error: {}",
            err.message
        );
        host.await.unwrap();
    }

    #[test]
    fn oversized_header_only_reads_top_level_id_and_method() {
        // Nested "id":999 inside result must never be treated as the top-level id.
        let nested_only = br#"{"jsonrpc":"2.0","result":{"id":999,"blob":"aaaa"#;
        assert_eq!(extract_top_level_header(nested_only), (None, false));

        // Escaped "\"id\":99" inside a string value must be ignored; real depth-1 id wins.
        let escaped_str = br#"{"jsonrpc":"2.0","note":"\"id\":99","id":42,"result":{"id":7}}"#;
        assert_eq!(
            extract_top_level_header(escaped_str),
            (Some(json!(42)), false)
        );

        // Server request with string or numeric id at depth 1.
        let req_str =
            br#"{"jsonrpc":"2.0","id":"srv-9","method":"approval/request","params":{"id":1}}"#;
        assert_eq!(
            extract_top_level_header(req_str),
            (Some(json!("srv-9")), true)
        );
        let req_num = br#"{"jsonrpc":"2.0","method":"approval/request","id":7,"params":{"blob":"x"#;
        assert_eq!(extract_top_level_header(req_num), (Some(json!(7)), true));

        // A truncated digit at the end of the 512-byte prefix must not be misread.
        let truncated = br#"{"jsonrpc":"2.0","id":123"#;
        assert_eq!(extract_top_level_header(truncated), (None, false));
    }

    #[tokio::test]
    async fn oversized_server_request_receives_error_response() {
        let (client_io, host_io) = tokio::io::duplex(64 * 1024);
        let (client_read, client_write) = tokio::io::split(client_io);
        let (host_read, mut host_write) = tokio::io::split(host_io);
        let (_msp, _events) = Msp::connect(client_read, client_write);

        let host = tokio::spawn(async move {
            let header = r#"{"jsonrpc":"2.0","id":"req-big-1","method":"approval/request","params":{"id":999,"blob":""#;
            host_write.write_all(header.as_bytes()).await.unwrap();
            let chunk = vec![b'z'; 64 * 1024];
            let mut written = header.len();
            while written <= MAX_FRAME_BYTES {
                host_write.write_all(&chunk).await.unwrap();
                written += chunk.len();
            }
            host_write.write_all(b"\"}}\n").await.unwrap();
            host_write.flush().await.unwrap();

            let mut reader = BufReader::new(host_read);
            let mut reply_line = String::new();
            tokio::io::AsyncBufReadExt::read_line(&mut reader, &mut reply_line)
                .await
                .unwrap();
            serde_json::from_str::<Value>(&reply_line).unwrap()
        });

        let reply = tokio::time::timeout(Duration::from_secs(5), host)
            .await
            .expect("oversized server request must be answered promptly")
            .unwrap();
        assert_eq!(reply["id"], "req-big-1");
        assert_eq!(reply["error"]["code"], -32603);
        assert_eq!(reply["error"]["data"]["kind"], "requestTooLarge");
    }

    #[tokio::test]
    async fn forward_stderr_ignores_broken_pipe() {
        struct BrokenWriter;
        impl Write for BrokenWriter {
            fn write(&mut self, _buf: &[u8]) -> std::io::Result<usize> {
                Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "broken pipe",
                ))
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let oversized = format!("normal line\n{}\n", "x".repeat(MAX_STDERR_BYTES + 16));
        forward_stderr_to(std::io::Cursor::new(oversized.into_bytes()), BrokenWriter).await;
    }

    #[tokio::test]
    async fn read_bounded_line_enforces_limit_crlf_exact_bound_and_eof() {
        assert_eq!(MAX_FRAME_BYTES, 16 * 1024 * 1024);

        // Normal line, exact-limit line (8 bytes including '\n'), 1-byte-over line (9 bytes),
        // CRLF line, and a partial line at EOF without trailing newline.
        let input = b"ok\n1234567\n12345678\ncrlf\r\npartial";
        let mut reader = BufReader::new(std::io::Cursor::new(input.as_slice()));

        assert_eq!(
            read_bounded_line(&mut reader, 8).await.unwrap(),
            LineOutcome::Line(b"ok\n".to_vec())
        );
        // Exactly at max_bytes (8 bytes including '\n') is accepted.
        assert_eq!(
            read_bounded_line(&mut reader, 8).await.unwrap(),
            LineOutcome::Line(b"1234567\n".to_vec())
        );
        // 1 byte over max_bytes (9 bytes) returns Oversized with preserved prefix, and
        // still leaves the reader aligned on the next line.
        assert_eq!(
            read_bounded_line(&mut reader, 8).await.unwrap(),
            LineOutcome::Oversized {
                bytes: 9,
                head: b"12345678".to_vec(),
            }
        );
        // CRLF line.
        assert_eq!(
            read_bounded_line(&mut reader, 8).await.unwrap(),
            LineOutcome::Line(b"crlf\r\n".to_vec())
        );
        // Partial line at EOF (no trailing '\n').
        assert_eq!(
            read_bounded_line(&mut reader, 8).await.unwrap(),
            LineOutcome::Line(b"partial".to_vec())
        );
        // Clean EOF afterwards.
        assert_eq!(
            read_bounded_line(&mut reader, 8).await.unwrap(),
            LineOutcome::Eof
        );

        // Oversized partial line at EOF (no trailing '\n').
        let mut eof_over = BufReader::new(std::io::Cursor::new(b"123456789".as_slice()));
        assert_eq!(
            read_bounded_line(&mut eof_over, 8).await.unwrap(),
            LineOutcome::Oversized {
                bytes: 9,
                head: b"12345678".to_vec(),
            }
        );
        assert_eq!(
            read_bounded_line(&mut eof_over, 8).await.unwrap(),
            LineOutcome::Eof
        );
    }
}
