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

/// Runs a whole `muse-acp` process body on the current thread: builds its own
/// multi-thread tokio runtime, serves ACP on stdin/stdout, and returns the
/// process exit code.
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
            let runtime = match tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(error) => {
                    eprintln!("muse-acp: could not start runtime: {error}");
                    return ExitCode::FAILURE;
                }
            };
            runtime.block_on(run_serve(options))
        }
    }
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
            eprintln!("muse-acp: {message}");
            return ExitCode::FAILURE;
        }
    };
    eprintln!("muse-acp: using muse at {}", resolved.display());
    options.muse = resolved;
    let serve_args = options.to_serve_args();
    let bridge_options = bridge::BridgeOptions {
        disable_sandbox: serve_args.disable_sandbox(),
    };
    let (child, msp, events, stderr_task) = match msp::spawn_with_stderr(&serve_args) {
        Ok(started) => started,
        Err(error) => {
            eprintln!(
                "muse-acp: could not start `{} serve`: {error}",
                options.muse.display()
            );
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
                Some(status) => eprintln!("muse-acp: muse serve exited ({status})"),
                None => eprintln!("muse-acp: muse serve exited"),
            }
            ExitCode::FAILURE
        }
        Err(error) => {
            eprintln!("muse-acp: {error:?}");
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
            eprintln!("muse-acp: {message}");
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
            eprintln!(
                "muse-acp: could not run `{} login`: {error}",
                muse.display()
            );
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

    #[test]
    fn logs_never_carry_mcp_headers_or_env() {
        use agent_client_protocol::v1::schema::{
            EnvVariable, HttpHeader, McpServer, McpServerHttp, McpServerSse, McpServerStdio,
        };
        let secret_token = "Bearer super-secret-hotline-token-999";
        let secret_env = "sk-top-secret-env-value-888";

        let http = McpServer::Http(
            McpServerHttp::new("hotline", "http://127.0.0.1:9999/mcp")
                .headers(vec![HttpHeader::new("Authorization", secret_token)]),
        );
        let stdio = McpServer::Stdio(
            McpServerStdio::new("local-tool", "/usr/bin/env")
                .env(vec![EnvVariable::new("SECRET_API_KEY", secret_env)]),
        );
        let sse = McpServer::Sse(
            McpServerSse::new("legacy-sse", "http://127.0.0.1:9999/sse")
                .headers(vec![HttpHeader::new("Authorization", secret_token)]),
        );

        assert!(translate::mcp_server(&http).is_some());
        assert!(translate::mcp_server(&stdio).is_some());
        let sse_log = translate::format_sse_skip(match &sse {
            McpServer::Sse(s) => &s.name,
            _ => unreachable!(),
        });
        let rpc_log = format!(
            "muse-acp: model/list failed: {}",
            msp::RpcError {
                code: -32603,
                message: "method failed".to_string(),
                data: Some(serde_json::json!({
                    "kind": "internal",
                    "headers": {"Authorization": secret_token},
                    "env": {"SECRET_API_KEY": secret_env}
                })),
            }
        );
        let stderr_log = msp::format_stderr_line(b"exit reason recorded: stdin_closed\n").unwrap();
        let auth_log = serde_json::to_string(&bridge::auth_required_error()).unwrap();

        for line in [&sse_log, &rpc_log, &stderr_log, &auth_log] {
            assert!(!line.contains(secret_token), "token leaked in log: {line}");
            assert!(
                !line.contains(secret_env),
                "env secret leaked in log: {line}"
            );
        }
    }
}
