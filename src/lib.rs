//! Muse Code as an Agent Client Protocol agent.
//!
//! [`msp`] is a client for the Muse Session Protocol that `muse serve` speaks;
//! [`bridge`] is the ACP agent in front of it. [`parse`] and [`run`] are the
//! process entry point used both by the standalone `muse-acp` binary and by
//! hosts (such as Hotline) that embed the adapter as a library.

pub mod bridge;
pub mod msp;
mod translate;

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

/// Environment variable that forces `Command::Login` regardless of CLI arguments.
pub const LOGIN_ENV: &str = "MUSE_ACP_LOGIN";

/// Usage text printed for `--help` and on CLI argument errors.
pub const USAGE: &str = "\
muse-acp: Muse Code over the Agent Client Protocol

Usage:
  muse-acp [OPTIONS] [-- <muse serve arguments>...]
  muse-acp [OPTIONS] login

With no command, serves ACP on stdin and stdout, backed by `muse serve`.
Arguments after `--` go to `muse serve` as they are, for example
`-- --provider meta --model muse-spark-1.3` or `-- --disable-sandbox`.

`login` runs `muse login`, which an ACP client offers as its sign-in.

Options:
  --muse <PATH>      The muse executable (default: `muse` on PATH)
  -c <KEY=VALUE>     Pass a config override to `muse serve` (repeatable)
  --trust-workspace  Pass `--trust-workspace` to `muse serve`
  -h, --help         Print this help
  -V, --version      Print the version";

/// Parsed launch options shared by [`Command::Serve`] and [`Command::Login`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Options {
    pub muse: PathBuf,
    pub settings: Vec<(String, String)>,
    pub trust_workspace: bool,
    pub serve_args: Vec<String>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            muse: PathBuf::from("muse"),
            settings: Vec::new(),
            trust_workspace: false,
            serve_args: Vec::new(),
        }
    }
}

impl Options {
    /// Builds the [`msp::ServeArgs`] passed to `muse serve`.
    pub fn to_serve_args(&self) -> msp::ServeArgs {
        msp::ServeArgs::new(
            self.muse.clone(),
            self.settings.clone(),
            self.trust_workspace,
            self.serve_args.clone(),
        )
    }
}

/// Top-level command selected from CLI arguments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Serve(Options),
    Login(Options),
    Version,
    Help,
}

/// Parses command-line arguments (without argv[0]).
pub fn parse(args: impl IntoIterator<Item = OsString>) -> Result<Command, String> {
    let login_env = std::env::var_os(LOGIN_ENV).as_deref() == Some(std::ffi::OsStr::new("1"));
    parse_with_login(args, login_env)
}

fn parse_with_login(
    args: impl IntoIterator<Item = OsString>,
    login_env: bool,
) -> Result<Command, String> {
    let mut options = Options::default();
    if login_env {
        // Terminal auth runs with the configured launch argv plus `MUSE_ACP_LOGIN=1`;
        // recover `--muse <path>` if present and ignore every serve flag or `--` tail.
        let mut args = args.into_iter();
        while let Some(raw) = args.next() {
            if raw == "--" {
                break;
            }
            if raw == "--muse"
                && let Some(path) = args.next()
            {
                options.muse = PathBuf::from(path);
            }
        }
        return Ok(Command::Login(options));
    }
    let mut login = false;
    let mut args = args.into_iter();
    while let Some(raw) = args.next() {
        let Some(arg) = raw.to_str() else {
            return Err(format!("non-UTF-8 argument `{}`", raw.to_string_lossy()));
        };
        match arg {
            "--muse" => match args.next() {
                Some(path) => options.muse = PathBuf::from(path),
                None => return Err("--muse needs a path".to_string()),
            },
            "-c" => match args.next() {
                Some(raw_setting) => {
                    let Some(setting) = raw_setting.to_str() else {
                        return Err("-c setting must be valid UTF-8".to_string());
                    };
                    let Some((key, value)) = setting.split_once('=') else {
                        return Err(format!("-c expects KEY=VALUE, got `{setting}`"));
                    };
                    if key.is_empty() {
                        return Err(format!("-c key must not be empty in `{setting}`"));
                    }
                    options.settings.push((key.to_string(), value.to_string()));
                }
                None => return Err("-c needs KEY=VALUE".to_string()),
            },
            "--trust-workspace" => options.trust_workspace = true,
            "login" => login = true,
            "--" => {
                for tail in args.by_ref() {
                    let Some(s) = tail.to_str() else {
                        return Err(format!(
                            "non-UTF-8 argument after `--`: `{}`",
                            tail.to_string_lossy()
                        ));
                    };
                    options.serve_args.push(s.to_string());
                }
            }
            "-h" | "--help" => return Ok(Command::Help),
            "-V" | "--version" => return Ok(Command::Version),
            other => return Err(format!("unexpected argument `{other}`")),
        }
    }
    if login {
        Ok(Command::Login(options))
    } else {
        Ok(Command::Serve(options))
    }
}

#[cfg(test)]
static TEST_LOG_SINK: std::sync::Mutex<Option<Vec<String>>> = std::sync::Mutex::new(None);

/// Writes one diagnostic line produced by `muse-acp` itself to stderr without
/// panicking on a broken pipe. Under `#[cfg(test)]`, active log captures see it.
pub(crate) fn log_line(line: &str) {
    #[cfg(test)]
    if let Some(sink) = TEST_LOG_SINK
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_mut()
    {
        sink.push(line.to_string());
    }
    let _ = std::io::Write::write_fmt(&mut std::io::stderr(), format_args!("{line}\n"));
}

/// Runs a whole `muse-acp` process body and returns its exit code.
///
/// `Command::Serve` owns the process's stdin and stdout and is meant to run as
/// its own process (for example as a hidden `--muse-acp` subcommand invoked
/// before any async runtime starts). If called from inside an existing tokio
/// runtime, it runs its runtime on a fresh OS thread so it never panics.
pub fn run(command: Command) -> ExitCode {
    match command {
        Command::Help => {
            println!("{USAGE}");
            ExitCode::SUCCESS
        }
        Command::Version => {
            println!("muse-acp {}", env!("CARGO_PKG_VERSION"));
            ExitCode::SUCCESS
        }
        Command::Login(options) => run_login(&options.muse),
        Command::Serve(options) => {
            if tokio::runtime::Handle::try_current().is_ok() {
                match std::thread::Builder::new()
                    .name("muse-acp".to_string())
                    .spawn(move || run_serve_blocking(options))
                {
                    Ok(handle) => handle.join().unwrap_or(ExitCode::FAILURE),
                    Err(error) => {
                        log_line(&format!("muse-acp: could not start thread: {error}"));
                        ExitCode::FAILURE
                    }
                }
            } else {
                run_serve_blocking(options)
            }
        }
    }
}

fn run_serve_blocking(options: Options) -> ExitCode {
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(error) => {
            log_line(&format!("muse-acp: could not start runtime: {error}"));
            return ExitCode::FAILURE;
        }
    };
    runtime.block_on(run_serve(options))
}

/// Ensures `muse serve` is killed and reaped even if the task unwinds.
struct ChildGuard(Option<tokio::process::Child>);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.start_kill();
            let _ = child.try_wait();
        }
    }
}

async fn run_serve(mut options: Options) -> ExitCode {
    let resolved = match msp::resolve_muse(&options.muse) {
        Ok(path) => path,
        Err(message) => {
            log_line(&format!("muse-acp: {message}"));
            return ExitCode::FAILURE;
        }
    };
    log_line(&format!("muse-acp: using muse at {}", resolved.display()));
    options.muse = resolved;
    let serve_args = options.to_serve_args();
    let bridge_options = bridge::BridgeOptions {
        disable_sandbox: serve_args.disable_sandbox(),
    };
    let (child, msp, events, stderr_task) = match msp::spawn_with_stderr(&serve_args) {
        Ok(started) => started,
        Err(error) => {
            log_line(&format!(
                "muse-acp: could not start `{} serve`: {error}",
                options.muse.display()
            ));
            return ExitCode::FAILURE;
        }
    };
    let mut guard = ChildGuard(Some(child));
    let served = bridge::serve_with_options(
        agent_client_protocol::Stdio::new(),
        msp,
        events,
        bridge_options,
    )
    .await;
    // The bridge has dropped its end of the host's stdin, which is how
    // `muse serve` is told to shut down; it gets 5s before kill and reap.
    let status = if let Some(mut child) = guard.0.take() {
        match tokio::time::timeout(Duration::from_secs(5), child.wait()).await {
            Ok(res) => res.ok(),
            Err(_) => {
                let _ = child.kill().await;
                child.wait().await.ok()
            }
        }
    } else {
        None
    };
    let _ = tokio::time::timeout(Duration::from_millis(250), stderr_task).await;
    match served {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) if error.message == bridge::HOST_EXITED => {
            match status {
                Some(status) => log_line(&format!("muse-acp: muse serve exited ({status})")),
                None => log_line("muse-acp: muse serve exited"),
            }
            ExitCode::FAILURE
        }
        Err(error) => {
            log_line(&format!("muse-acp: {error:?}"));
            ExitCode::FAILURE
        }
    }
}

/// `muse login`, run in the terminal the client opened for it. The child
/// inherits that terminal, so its browser code and prompts are the person's.
fn run_login(muse: &Path) -> ExitCode {
    let resolved = match msp::resolve_muse(muse) {
        Ok(path) => path,
        Err(message) => {
            log_line(&format!("muse-acp: {message}"));
            return ExitCode::FAILURE;
        }
    };
    println!("Starting `muse login`. Approve the code in your browser.");
    match std::process::Command::new(&resolved)
        .arg("login")
        .env("MUSE_NO_AUTO_UPDATE", "1")
        .env_remove("META_API_KEY")
        .status()
    {
        Ok(status) => match status.code() {
            Some(code) => ExitCode::from(u8::try_from(code).unwrap_or(1)),
            None => ExitCode::FAILURE,
        },
        Err(error) => {
            log_line(&format!(
                "muse-acp: could not run `{} login`: {error}",
                muse.display()
            ));
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_strs(args: &[&str]) -> Result<Command, String> {
        parse_with_login(args.iter().map(OsString::from), false)
    }

    #[test]
    fn parse_defaults_to_serve() {
        assert_eq!(parse_strs(&[]), Ok(Command::Serve(Options::default())));
    }

    #[test]
    fn parse_login_and_muse_path() {
        let cmd = parse_strs(&["--muse", "/opt/muse/bin/muse", "login"]).unwrap();
        assert_eq!(
            cmd,
            Command::Login(Options {
                muse: PathBuf::from("/opt/muse/bin/muse"),
                ..Options::default()
            })
        );
    }

    #[test]
    fn parse_repeated_settings_trust_and_passthrough() {
        let cmd = parse_strs(&[
            "-c",
            r#"reasoning_effort="high""#,
            "-c",
            "foo=bar=baz",
            "--trust-workspace",
            "--",
            "--provider",
            "echo",
        ])
        .unwrap();
        assert_eq!(
            cmd,
            Command::Serve(Options {
                muse: PathBuf::from("muse"),
                settings: vec![
                    ("reasoning_effort".to_string(), r#""high""#.to_string()),
                    ("foo".to_string(), "bar=baz".to_string()),
                ],
                trust_workspace: true,
                serve_args: vec!["--provider".to_string(), "echo".to_string()],
            })
        );
    }

    #[test]
    fn parse_settings_before_login() {
        let cmd = parse_strs(&["-c", r#"reasoning_effort="high""#, "login"]).unwrap();
        assert_eq!(
            cmd,
            Command::Login(Options {
                muse: PathBuf::from("muse"),
                settings: vec![("reasoning_effort".to_string(), r#""high""#.to_string())],
                trust_workspace: false,
                serve_args: Vec::new(),
            })
        );
    }

    #[test]
    fn parse_version_and_help() {
        assert_eq!(parse_strs(&["--version"]), Ok(Command::Version));
        assert_eq!(parse_strs(&["-V"]), Ok(Command::Version));
        assert_eq!(parse_strs(&["--help"]), Ok(Command::Help));
        assert_eq!(parse_strs(&["-h"]), Ok(Command::Help));
    }

    #[test]
    fn launch_settings_reach_muse_serve_as_separate_arguments() {
        let Command::Serve(options) = parse_strs(&[
            "--muse",
            "/usr/local/bin/muse",
            "-c",
            "reasoning_effort=high",
            "-c",
            "model=muse-wonder-1.0",
            "--trust-workspace",
            "--",
            "--disable-sandbox",
            "--provider",
            "echo",
        ])
        .unwrap() else {
            panic!("expected Serve");
        };
        let serve = options.to_serve_args();
        assert!(serve.disable_sandbox());
        assert_eq!(
            serve.command_args(),
            vec![
                "serve",
                "-c",
                "reasoning_effort=high",
                "-c",
                "model=muse-wonder-1.0",
                "--trust-workspace",
                "--disable-sandbox",
                "--provider",
                "echo",
            ]
        );
    }

    #[test]
    fn parse_rejects_bad_flags() {
        assert!(parse_strs(&["--muse"]).is_err());
        assert!(parse_strs(&["-c"]).is_err());
        assert!(parse_strs(&["-c", "noequals"]).is_err());
        assert!(parse_strs(&["-c", "=val"]).is_err());
        assert!(parse_strs(&["--bogus"]).is_err());
    }

    #[test]
    fn the_login_env_wins_over_serve_arguments() {
        let cmd = parse_with_login(
            [
                "--muse",
                "/opt/muse/bin/muse",
                "-c",
                "reasoning_effort=high",
                "--",
                "--provider",
                "echo",
                "login",
            ]
            .into_iter()
            .map(OsString::from),
            true,
        )
        .unwrap();
        assert_eq!(
            cmd,
            Command::Login(Options {
                muse: PathBuf::from("/opt/muse/bin/muse"),
                ..Options::default()
            })
        );

        let even_unknown = parse_with_login(
            ["--unknown-flag", "--help"].into_iter().map(OsString::from),
            true,
        )
        .unwrap();
        assert_eq!(even_unknown, Command::Login(Options::default()));
    }

    #[test]
    fn auth_required_error_matches_hotlines_classifier() {
        let err = bridge::auth_required_error();
        let serialized = serde_json::to_string(&err).unwrap().to_lowercase();
        const CLASSIFIER: &[&str] = &[
            "auth_required",
            "authentication required",
            "authentication_failed",
            "failed to authenticate",
            "oauth session expired",
            "not logged in",
            "please run /login",
            r#""code":-32000"#,
        ];
        assert!(
            CLASSIFIER.iter().any(|needle| serialized.contains(needle)),
            "serialized error `{serialized}` did not match Hotline's AgentAuth classifier"
        );
    }

    #[tokio::test]
    async fn run_does_not_panic_inside_an_existing_tokio_runtime() {
        let missing = std::env::temp_dir().join("muse-acp-nonexistent-binary-d1");
        let code = run(Command::Serve(Options {
            muse: missing,
            ..Options::default()
        }));
        assert_eq!(code, ExitCode::FAILURE);
    }

    #[tokio::test]
    async fn logs_never_carry_mcp_headers_or_env() {
        use agent_client_protocol::schema::ProtocolVersion;
        use agent_client_protocol::v1::schema::{
            EnvVariable, HttpHeader, InitializeRequest, McpServer, McpServerHttp, McpServerSse,
            McpServerStdio, NewSessionRequest,
        };
        use agent_client_protocol::{ByteStreams, Client};
        use serde_json::{Value, json};
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};

        struct CaptureGuard;
        impl Drop for CaptureGuard {
            fn drop(&mut self) {
                *TEST_LOG_SINK.lock().unwrap_or_else(|e| e.into_inner()) = None;
            }
        }
        *TEST_LOG_SINK.lock().unwrap_or_else(|e| e.into_inner()) = Some(Vec::new());
        let _guard = CaptureGuard;

        let secret_token = "Bearer super-secret-hotline-token-999";
        let secret_env = "sk-top-secret-env-value-888";
        let servers = vec![
            McpServer::Http(
                McpServerHttp::new("hotline", "http://127.0.0.1:9999/mcp")
                    .headers(vec![HttpHeader::new("Authorization", secret_token)]),
            ),
            McpServer::Stdio(
                McpServerStdio::new("local-tool", "/usr/bin/env")
                    .env(vec![EnvVariable::new("SECRET_API_KEY", secret_env)]),
            ),
            McpServer::Sse(
                McpServerSse::new("legacy-sse", "http://127.0.0.1:9999/sse")
                    .headers(vec![HttpHeader::new("Authorization", secret_token)]),
            ),
        ];

        // Run two real bridge sessions: one with `sessionMcp` granted (exercises
        // SSE skip, model/list RpcError with secrets in data, unknown notification,
        // unsupported server request, and unreadable host line) and one without
        // `sessionMcp` (exercises the "does not take MCP servers" log path).
        for grant_mcp in [true, false] {
            let (client_end, agent_end) = tokio::io::duplex(64 * 1024);
            let (bridge_end, host_end) = tokio::io::duplex(64 * 1024);
            let (b_read, b_write) = tokio::io::split(bridge_end);
            let (msp, events) = msp::Msp::connect(b_read, b_write);
            let (a_read, a_write) = tokio::io::split(agent_end);
            let agent_task = tokio::spawn(bridge::serve(
                ByteStreams::new(a_write.compat_write(), a_read.compat()),
                msp,
                events,
            ));

            let tok = secret_token.to_string();
            let env_val = secret_env.to_string();
            let host_task = tokio::spawn(async move {
                let (h_read, mut h_write) = tokio::io::split(host_end);
                let mut lines = BufReader::new(h_read).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    let msg: Value = serde_json::from_str(&line).unwrap();
                    let Some(method) = msg["method"].as_str() else {
                        continue;
                    };
                    let id = msg["id"].clone();
                    let reply = match method {
                        "initialize" => json!({
                            "jsonrpc": "2.0", "id": id, "result": {
                                "serverInfo": {"name": "muse", "version": bridge::TESTED_MUSE},
                                "schema": {
                                    "version": 1,
                                    "fingerprint": bridge::TESTED_FINGERPRINT,
                                    "experimentalFingerprint": bridge::TESTED_EXPERIMENTAL_FINGERPRINT,
                                    "compatibilityEpoch": 0
                                },
                                "grantedCapabilities": if grant_mcp { json!(["sessionMcp"]) } else { json!([]) },
                                "experimentalApi": true,
                                "sessionDurability": "durable"
                            }
                        }),
                        "session/start" => {
                            // Emit an unknown notification, unsupported request, and unreadable line.
                            for extra in [
                                json!({"jsonrpc": "2.0", "method": "unknown/event", "params": {"sessionId": "01950000-0000-7000-8000-000000000001"}}).to_string(),
                                json!({"jsonrpc": "2.0", "id": 77, "method": "host/unsupported", "params": {}}).to_string(),
                                "not-json-at-all".to_string(),
                            ] {
                                let _ = h_write.write_all(extra.as_bytes()).await;
                                let _ = h_write.write_all(b"\n").await;
                            }
                            json!({
                                "jsonrpc": "2.0", "id": id, "result": {
                                    "session": {
                                        "sessionId": "01950000-0000-7000-8000-000000000001",
                                        "providerId": "echo",
                                        "approvalMode": {"mode": "onRequest"},
                                        "activeTurnId": null
                                    },
                                    "viewCursor": ""
                                }
                            })
                        }
                        "model/list" => json!({
                            "jsonrpc": "2.0", "id": id, "error": {
                                "code": -32603,
                                "message": "catalog unavailable",
                                "data": {
                                    "kind": "internal",
                                    "headers": {"Authorization": tok},
                                    "env": {"SECRET_API_KEY": env_val}
                                }
                            }
                        }),
                        _ => json!({"jsonrpc": "2.0", "id": id, "result": {}}),
                    };
                    let _ = h_write.write_all(reply.to_string().as_bytes()).await;
                    let _ = h_write.write_all(b"\n").await;
                    let _ = h_write.flush().await;
                }
            });

            let (c_read, c_write) = tokio::io::split(client_end);
            let req_servers = servers.clone();
            Client
                .v1()
                .connect_with(
                    ByteStreams::new(c_write.compat_write(), c_read.compat()),
                    async move |cx| {
                        cx.send_request(InitializeRequest::new(ProtocolVersion::V1))
                            .block_task()
                            .await?;
                        cx.send_request(
                            NewSessionRequest::new(std::env::temp_dir()).mcp_servers(req_servers),
                        )
                        .block_task()
                        .await?;
                        Ok(())
                    },
                )
                .await
                .unwrap();
            let _ = agent_task.await;
            host_task.abort();
        }

        let captured = TEST_LOG_SINK
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .unwrap_or_default();
        assert!(
            captured.iter().any(|l| l.contains("no SSE transport")),
            "expected SSE skip log in {captured:?}"
        );
        assert!(
            captured.iter().any(|l| l.contains("model/list failed")),
            "expected model/list failure log in {captured:?}"
        );
        assert!(
            captured
                .iter()
                .any(|l| l.contains("does not take MCP servers")),
            "expected MCP unsupported log in {captured:?}"
        );
        assert!(
            captured.iter().any(|l| l.contains("unreadable line")),
            "expected unreadable line log in {captured:?}"
        );
        for line in &captured {
            assert!(!line.contains(secret_token), "token leaked in log: {line}");
            assert!(
                !line.contains(secret_env),
                "env secret leaked in log: {line}"
            );
        }
    }
}
