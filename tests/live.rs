//! The binary in front of a real `muse serve`, on Muse's echo provider: no
//! account, no network, no quota. Skipped when `muse` is not installed unless
//! `MUSE_ACP_REQUIRE_LIVE=1` is set.

use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::v1::schema::{
    ContentBlock, InitializeRequest, ListSessionsRequest, NewSessionRequest, PromptRequest,
    SessionConfigKind, SessionConfigOptionCategory, SessionConfigSelectOptions,
    SessionNotification, SessionUpdate, SetSessionConfigOptionRequest, SetSessionModeRequest,
    StopReason,
};
use agent_client_protocol::{ByteStreams, Client, UntypedMessage};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::process::Command;
use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};

fn require_muse() -> bool {
    let available = std::process::Command::new("muse")
        .arg("--version")
        .env("MUSE_NO_AUTO_UPDATE", "1")
        .output()
        .is_ok_and(|out| out.status.success());
    if !available {
        let required = std::env::var("MUSE_ACP_REQUIRE_LIVE")
            .ok()
            .is_some_and(|v| !v.is_empty() && v != "0");
        assert!(
            !required,
            "MUSE_ACP_REQUIRE_LIVE=1 is set, but `muse` is not on PATH"
        );
        eprintln!("skipped: `muse` is not on PATH");
    }
    available
}

#[tokio::test]
async fn a_real_muse_host_answers_through_the_adapter() {
    if !require_muse() {
        return;
    }
    let workspace = std::env::temp_dir().join(format!("muse-acp-live-{}", std::process::id()));
    std::fs::create_dir_all(&workspace).unwrap();
    let mut adapter = Command::new(env!("CARGO_BIN_EXE_muse-acp"))
        .args(["--", "--provider", "echo", "--no-session-log"])
        .env("MUSE_NO_AUTO_UPDATE", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("muse-acp starts");
    let stdin = adapter.stdin.take().unwrap();
    let stdout = adapter.stdout.take().unwrap();

    let said = Arc::new(Mutex::new(String::new()));
    let heard = said.clone();
    let conversation = Client
        .v1()
        .on_receive_notification(
            move |notification: SessionNotification, _cx| {
                let heard = heard.clone();
                async move {
                    if let SessionUpdate::AgentMessageChunk(chunk) = notification.update
                        && let ContentBlock::Text(text) = chunk.content
                    {
                        heard.lock().unwrap().push_str(&text.text);
                    }
                    Ok(())
                }
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .connect_with(
            ByteStreams::new(stdin.compat_write(), stdout.compat()),
            async |cx| {
                let init = cx
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                assert_eq!(
                    init.agent_info.map(|info| info.name),
                    Some("muse-acp".to_string())
                );
                let session = cx
                    .send_request(NewSessionRequest::new(&workspace))
                    .block_task()
                    .await?;
                let prompt =
                    PromptRequest::new(session.session_id, vec![ContentBlock::from("hello there")]);
                let answer = cx.send_request(prompt).block_task().await?;
                assert_eq!(answer.stop_reason, StopReason::EndTurn);
                Ok(())
            },
        );
    tokio::time::timeout(Duration::from_secs(30), conversation)
        .await
        .expect("the conversation finished in time")
        .expect("the conversation succeeded");
    assert_eq!(said.lock().unwrap().as_str(), "echo: hello there");
    let _ = std::fs::remove_dir_all(&workspace);
}

#[tokio::test]
async fn the_installed_muse_passes_the_handshake() {
    if !require_muse() {
        return;
    }
    let out = std::process::Command::new("muse")
        .arg("--version")
        .env("MUSE_NO_AUTO_UPDATE", "1")
        .output()
        .expect("muse --version runs");
    let stdout = String::from_utf8_lossy(&out.stdout);
    // Format: `Muse Code 1.4.25 (1.4.25-R9361.1)`
    let expected_version = stdout
        .split_whitespace()
        .find(|tok| tok.chars().next().is_some_and(|c| c.is_ascii_digit()))
        .expect("version number in muse --version")
        .to_string();

    let mut adapter = Command::new(env!("CARGO_BIN_EXE_muse-acp"))
        .args(["--", "--provider", "echo", "--no-session-log"])
        .env("MUSE_NO_AUTO_UPDATE", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("muse-acp starts");
    let stdin = adapter.stdin.take().unwrap();
    let stdout = adapter.stdout.take().unwrap();

    let conversation = Client.v1().connect_with(
        ByteStreams::new(stdin.compat_write(), stdout.compat()),
        async |cx| {
            let init = cx
                .send_request(InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            let info = init.agent_info.expect("agent_info present");
            let meta = info.meta.expect("agent_info._meta present");
            assert_eq!(meta["muse"]["version"], expected_version);
            assert_eq!(meta["muse"]["schema"], 1);
            Ok(())
        },
    );
    tokio::time::timeout(Duration::from_secs(30), conversation)
        .await
        .expect("handshake finished in time")
        .expect("handshake succeeded");
}

#[tokio::test]
async fn effort_changes_without_restart() {
    if !require_muse() {
        return;
    }
    let workspace =
        std::env::temp_dir().join(format!("muse-acp-live-effort-{}", std::process::id()));
    std::fs::create_dir_all(&workspace).unwrap();
    let mut adapter = Command::new(env!("CARGO_BIN_EXE_muse-acp"))
        .args(["--", "--provider", "echo", "--no-session-log"])
        .env("MUSE_NO_AUTO_UPDATE", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("muse-acp starts");
    let pid_before = adapter.id();
    let stdin = adapter.stdin.take().unwrap();
    let stdout = adapter.stdout.take().unwrap();

    let updates = Arc::new(Mutex::new(Vec::<SessionUpdate>::new()));
    let heard = updates.clone();
    let updates_in_conv = updates.clone();
    let conversation = Client
        .v1()
        .on_receive_notification(
            move |notification: SessionNotification, _cx| {
                let heard = heard.clone();
                async move {
                    heard.lock().unwrap().push(notification.update);
                    Ok(())
                }
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .connect_with(
            ByteStreams::new(stdin.compat_write(), stdout.compat()),
            async |cx| {
                cx.send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let session = cx
                    .send_request(NewSessionRequest::new(&workspace))
                    .block_task()
                    .await?;
                let opts = session.config_options.expect("config options present");
                let effort = opts
                    .iter()
                    .find(|o| o.category == Some(SessionConfigOptionCategory::ThoughtLevel))
                    .expect("Effort option with thought_level category");
                assert_eq!(effort.id.0.as_ref(), "effort");

                cx.send_request(SetSessionConfigOptionRequest::new(
                    session.session_id.clone(),
                    "effort",
                    "low",
                ))
                .block_task()
                .await?;
                let high = cx
                    .send_request(SetSessionConfigOptionRequest::new(
                        session.session_id,
                        "effort",
                        "high",
                    ))
                    .block_task()
                    .await?;
                let effort_after = high
                    .config_options
                    .iter()
                    .find(|o| o.id.0.as_ref() == "effort")
                    .expect("effort option after set");
                let SessionConfigKind::Select(sel) = &effort_after.kind else {
                    panic!("expected select");
                };
                assert_eq!(sel.current_value.0.as_ref(), "high");
                // Wait inside the live connection so client-side notification dispatch
                // delivers ConfigOptionUpdate before the stream closes.
                for _ in 0..200 {
                    let saw_high = updates_in_conv.lock().unwrap().iter().any(|u| {
                        matches!(u, SessionUpdate::ConfigOptionUpdate(cfg) if cfg.config_options.iter().any(|o| {
                            o.id.0.as_ref() == "effort"
                                && matches!(&o.kind, SessionConfigKind::Select(s) if s.current_value.0.as_ref() == "high")
                        }))
                    });
                    if saw_high {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Ok(())
            },
        );
    tokio::time::timeout(Duration::from_secs(30), conversation)
        .await
        .expect("effort test finished in time")
        .expect("effort test succeeded");
    assert_eq!(adapter.id(), pid_before);
    assert!(updates.lock().unwrap().iter().any(|u| {
        matches!(u, SessionUpdate::ConfigOptionUpdate(cfg) if cfg.config_options.iter().any(|o| {
            o.id.0.as_ref() == "effort"
                && matches!(&o.kind, SessionConfigKind::Select(s) if s.current_value.0.as_ref() == "high")
        }))
    }));
    let _ = std::fs::remove_dir_all(&workspace);
}

#[tokio::test]
async fn the_catalogue_lists_wonder_as_default() {
    if !require_muse() {
        return;
    }
    let workspace =
        std::env::temp_dir().join(format!("muse-acp-live-models-{}", std::process::id()));
    std::fs::create_dir_all(&workspace).unwrap();
    let mut adapter = Command::new(env!("CARGO_BIN_EXE_muse-acp"))
        .args(["--", "--provider", "echo", "--no-session-log"])
        .env("MUSE_NO_AUTO_UPDATE", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("muse-acp starts");
    let stdin = adapter.stdin.take().unwrap();
    let stdout = adapter.stdout.take().unwrap();

    let conversation = Client.v1().connect_with(
        ByteStreams::new(stdin.compat_write(), stdout.compat()),
        async |cx| {
            cx.send_request(InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            let session = cx
                .send_request(NewSessionRequest::new(&workspace))
                .block_task()
                .await?;
            let opts = session.config_options.expect("config options present");
            let model = opts
                .iter()
                .find(|o| o.category == Some(SessionConfigOptionCategory::Model))
                .expect("model option present");
            let SessionConfigKind::Select(sel) = &model.kind else {
                panic!("expected select");
            };
            let SessionConfigSelectOptions::Ungrouped(choices) = &sel.options else {
                panic!("expected ungrouped choices");
            };
            assert!(
                sel.current_value.0.contains("wonder"),
                "expected wonder as default, got {}",
                sel.current_value.0
            );
            assert!(
                choices[0].name.starts_with("Muse Wonder"),
                "expected friendly default label first, got {:?}",
                choices[0].name
            );
            Ok(())
        },
    );
    tokio::time::timeout(Duration::from_secs(30), conversation)
        .await
        .expect("models test finished in time")
        .expect("models test succeeded");
    let _ = std::fs::remove_dir_all(&workspace);
}

#[tokio::test]
async fn context_usage_is_forwarded() {
    if !require_muse() {
        return;
    }
    let workspace =
        std::env::temp_dir().join(format!("muse-acp-live-context-{}", std::process::id()));
    std::fs::create_dir_all(&workspace).unwrap();
    let mut adapter = Command::new(env!("CARGO_BIN_EXE_muse-acp"))
        .args(["--", "--provider", "echo", "--no-session-log"])
        .env("MUSE_NO_AUTO_UPDATE", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("muse-acp starts");
    let stdin = adapter.stdin.take().unwrap();
    let stdout = adapter.stdout.take().unwrap();

    let usage_updates = Arc::new(Mutex::new(Vec::<(u64, u64)>::new()));
    let seen_usage = usage_updates.clone();
    let conversation = Client
        .v1()
        .on_receive_notification(
            move |notification: SessionNotification, _cx| {
                let seen_usage = seen_usage.clone();
                async move {
                    if let SessionUpdate::UsageUpdate(usage) = notification.update {
                        assert!(usage.cost.is_none());
                        seen_usage.lock().unwrap().push((usage.used, usage.size));
                    }
                    Ok(())
                }
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .connect_with(
            ByteStreams::new(stdin.compat_write(), stdout.compat()),
            async |cx| {
                cx.send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                let session = cx
                    .send_request(NewSessionRequest::new(&workspace))
                    .block_task()
                    .await?;
                let answer = cx
                    .send_request(PromptRequest::new(
                        session.session_id,
                        vec![ContentBlock::from("hello context")],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(answer.stop_reason, StopReason::EndTurn);
                Ok(())
            },
        );
    tokio::time::timeout(Duration::from_secs(30), conversation)
        .await
        .expect("context test finished in time")
        .expect("context test succeeded");
    let updates = usage_updates.lock().unwrap();
    assert!(
        updates.iter().any(|(_, size)| *size > 0),
        "expected at least one usage_update with non-zero context window, got {updates:?}"
    );
    let _ = std::fs::remove_dir_all(&workspace);
}

#[tokio::test]
async fn plan_usage_read_on_a_fresh_host_is_empty() {
    if !require_muse() {
        return;
    }
    let mut adapter = Command::new(env!("CARGO_BIN_EXE_muse-acp"))
        .args(["--", "--provider", "echo", "--no-session-log"])
        .env("MUSE_NO_AUTO_UPDATE", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("muse-acp starts");
    let stdin = adapter.stdin.take().unwrap();
    let stdout = adapter.stdout.take().unwrap();

    let conversation = Client.v1().connect_with(
        ByteStreams::new(stdin.compat_write(), stdout.compat()),
        async |cx| {
            cx.send_request(InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            let req = UntypedMessage::new("_muse/planUsage", serde_json::json!({}))?;
            let resp: serde_json::Value = cx.send_request(req).block_task().await?;
            assert_eq!(resp["planUsage"], serde_json::Value::Null);
            assert_eq!(resp["reason"], "notObservedYet");
            Ok(())
        },
    );
    tokio::time::timeout(Duration::from_secs(30), conversation)
        .await
        .expect("plan read test finished in time")
        .expect("plan read test succeeded");
}

#[tokio::test]
async fn echo_mode_never_asks_for_a_login() {
    if !require_muse() {
        return;
    }
    let mut adapter = Command::new(env!("CARGO_BIN_EXE_muse-acp"))
        .args(["--", "--provider", "echo", "--no-session-log"])
        .env("MUSE_NO_AUTO_UPDATE", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("muse-acp starts");
    let stdin = adapter.stdin.take().unwrap();
    let stdout = adapter.stdout.take().unwrap();

    let conversation = Client.v1().connect_with(
        ByteStreams::new(stdin.compat_write(), stdout.compat()),
        async |cx| {
            cx.send_request(InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            let session = cx
                .send_request(NewSessionRequest::new(std::env::temp_dir()))
                .block_task()
                .await?;
            let reply = cx
                .send_request(PromptRequest::new(
                    session.session_id,
                    vec![ContentBlock::from("hello from echo")],
                ))
                .block_task()
                .await?;
            assert_eq!(reply.stop_reason, StopReason::EndTurn);
            Ok(())
        },
    );
    tokio::time::timeout(Duration::from_secs(30), conversation)
        .await
        .expect("echo login test finished in time")
        .expect("echo mode succeeded without asking for login");
}

#[tokio::test]
async fn list_answers_on_a_real_host() {
    if !require_muse() {
        return;
    }
    let mut adapter = Command::new(env!("CARGO_BIN_EXE_muse-acp"))
        .args(["--", "--provider", "echo", "--no-session-log"])
        .env("MUSE_NO_AUTO_UPDATE", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("muse-acp starts");
    let stdin = adapter.stdin.take().unwrap();
    let stdout = adapter.stdout.take().unwrap();

    let conversation = Client.v1().connect_with(
        ByteStreams::new(stdin.compat_write(), stdout.compat()),
        async |cx| {
            let init = cx
                .send_request(InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            assert!(init.agent_capabilities.session_capabilities.list.is_some());
            let listed = cx
                .send_request(ListSessionsRequest::new())
                .block_task()
                .await?;
            let _ = listed.sessions.len();
            Ok(())
        },
    );
    tokio::time::timeout(Duration::from_secs(30), conversation)
        .await
        .expect("list test finished in time")
        .expect("session/list answered cleanly on a real host");
}

#[tokio::test]
async fn muse_stderr_arrives_prefixed() {
    if !require_muse() {
        return;
    }
    let mut adapter = Command::new(env!("CARGO_BIN_EXE_muse-acp"))
        .args(["--", "--provider", "echo", "--no-session-log"])
        .env("MUSE_NO_AUTO_UPDATE", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("muse-acp starts");
    let stdin = adapter.stdin.take().unwrap();
    let stdout = adapter.stdout.take().unwrap();

    let conversation = Client.v1().connect_with(
        ByteStreams::new(stdin.compat_write(), stdout.compat()),
        async |cx| {
            cx.send_request(InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            Ok(())
        },
    );
    tokio::time::timeout(Duration::from_secs(30), conversation)
        .await
        .expect("handshake finished in time")
        .expect("handshake succeeded");

    let output = tokio::time::timeout(Duration::from_secs(10), adapter.wait_with_output())
        .await
        .expect("adapter exited cleanly")
        .expect("wait_with_output succeeded");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("muse serve: exit reason recorded"),
        "expected prefixed muse serve stderr line, got:\n{stderr}"
    );
}

#[tokio::test]
async fn durable_echo_host_applies_ask_me_and_switches_modes() {
    if !require_muse() {
        return;
    }
    let root = std::env::temp_dir().join(format!("muse-acp-durable-{}", std::process::id()));
    let home = root.join("home");
    let workspace = root.join("ws");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(&workspace).unwrap();

    let mut adapter = Command::new(env!("CARGO_BIN_EXE_muse-acp"))
        .args(["--", "--provider", "echo"])
        .env("MUSE_NO_AUTO_UPDATE", "1")
        .env("HOME", &home)
        .env("XDG_DATA_HOME", home.join("data"))
        .env("XDG_CONFIG_HOME", home.join("config"))
        .env("XDG_STATE_HOME", home.join("state"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("muse-acp starts on durable echo host");
    let stdin = adapter.stdin.take().unwrap();
    let stdout = adapter.stdout.take().unwrap();

    let conversation = Client.v1().connect_with(
        ByteStreams::new(stdin.compat_write(), stdout.compat()),
        async |cx| {
            cx.send_request(InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            let session = cx
                .send_request(NewSessionRequest::new(&workspace))
                .block_task()
                .await?;
            let meta = session
                .meta
                .as_ref()
                .expect("durable host reports posture _meta");
            assert_eq!(meta["muse"]["permissionProfile"], ":ask-me");
            assert_eq!(meta["muse"]["approvalAxis"], "onRequest");
            assert_eq!(
                session.modes.as_ref().unwrap().current_mode_id.0.as_ref(),
                "onRequest"
            );

            // Switch to allowAll and tighten back to promptUnmatched on a real durable host;
            // without --disable-sandbox, the :ask-me sandbox profile stays active across switches.
            let allow_resp = cx
                .send_request(SetSessionModeRequest::new(
                    session.session_id.clone(),
                    "allowAll",
                ))
                .block_task()
                .await?;
            let allow_meta = allow_resp
                .meta
                .as_ref()
                .expect("set_mode response reports posture _meta");
            assert_eq!(allow_meta["muse"]["permissionProfile"], ":ask-me");
            assert_eq!(allow_meta["muse"]["approvalAxis"], "onRequest");

            let tighten_resp = cx
                .send_request(SetSessionModeRequest::new(
                    session.session_id.clone(),
                    "promptUnmatched",
                ))
                .block_task()
                .await?;
            let tighten_meta = tighten_resp
                .meta
                .as_ref()
                .expect("set_mode response reports posture _meta");
            assert_eq!(tighten_meta["muse"]["permissionProfile"], ":ask-me");
            assert_eq!(tighten_meta["muse"]["approvalAxis"], "onRequest");

            let answer = cx
                .send_request(PromptRequest::new(
                    session.session_id,
                    vec![ContentBlock::from("durable hello")],
                ))
                .block_task()
                .await?;
            assert_eq!(answer.stop_reason, StopReason::EndTurn);
            Ok(())
        },
    );
    tokio::time::timeout(Duration::from_secs(30), conversation)
        .await
        .expect("durable echo conversation finished in time")
        .expect("durable echo conversation succeeded");

    // Also verify --disable-sandbox switches the real durable host's profile
    // :ask-me -> :unrestricted (sticks without snap-back) -> :ask-me.
    let mut unsandboxed = Command::new(env!("CARGO_BIN_EXE_muse-acp"))
        .args(["--", "--provider", "echo", "--disable-sandbox"])
        .env("MUSE_NO_AUTO_UPDATE", "1")
        .env("HOME", &home)
        .env("XDG_DATA_HOME", home.join("data"))
        .env("XDG_CONFIG_HOME", home.join("config"))
        .env("XDG_STATE_HOME", home.join("state"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("muse-acp starts on durable echo host with --disable-sandbox");
    let u_stdin = unsandboxed.stdin.take().unwrap();
    let u_stdout = unsandboxed.stdout.take().unwrap();
    let unsandboxed_conv = Client.v1().connect_with(
        ByteStreams::new(u_stdin.compat_write(), u_stdout.compat()),
        async |cx| {
            cx.send_request(InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            let session = cx
                .send_request(NewSessionRequest::new(&workspace))
                .block_task()
                .await?;
            let meta = session.meta.as_ref().expect("initial posture _meta");
            assert_eq!(meta["muse"]["permissionProfile"], ":ask-me");
            assert_eq!(meta["muse"]["approvalAxis"], "onRequest");

            let allow_resp = cx
                .send_request(SetSessionModeRequest::new(
                    session.session_id.clone(),
                    "allowAll",
                ))
                .block_task()
                .await?;
            let allow_meta = allow_resp.meta.as_ref().expect("allowAll posture _meta");
            assert_eq!(allow_meta["muse"]["permissionProfile"], ":unrestricted");
            assert_eq!(allow_meta["muse"]["approvalAxis"], "allowAll");

            let tighten_resp = cx
                .send_request(SetSessionModeRequest::new(
                    session.session_id,
                    "promptUnmatched",
                ))
                .block_task()
                .await?;
            let tighten_meta = tighten_resp.meta.as_ref().expect("tightened posture _meta");
            assert_eq!(tighten_meta["muse"]["permissionProfile"], ":ask-me");
            assert_eq!(tighten_meta["muse"]["approvalAxis"], "onRequest");
            Ok(())
        },
    );
    tokio::time::timeout(Duration::from_secs(30), unsandboxed_conv)
        .await
        .expect("unsandboxed durable echo conversation finished in time")
        .expect("unsandboxed durable echo conversation succeeded");
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn ephemeral_echo_host_reports_allow_all_and_refuses_tightening() {
    if !require_muse() {
        return;
    }
    let workspace = std::env::temp_dir().join(format!("muse-acp-ephemeral-{}", std::process::id()));
    std::fs::create_dir_all(&workspace).unwrap();

    let mut adapter = Command::new(env!("CARGO_BIN_EXE_muse-acp"))
        .args(["--", "--provider", "echo", "--no-session-log"])
        .env("MUSE_NO_AUTO_UPDATE", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("muse-acp starts on ephemeral echo host");
    let stdin = adapter.stdin.take().unwrap();
    let stdout = adapter.stdout.take().unwrap();

    let conversation = Client.v1().connect_with(
        ByteStreams::new(stdin.compat_write(), stdout.compat()),
        async |cx| {
            cx.send_request(InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            let session = cx
                .send_request(NewSessionRequest::new(&workspace))
                .block_task()
                .await?;
            assert_eq!(
                session.modes.as_ref().unwrap().current_mode_id.0.as_ref(),
                "allowAll"
            );
            let err = cx
                .send_request(SetSessionModeRequest::new(session.session_id, "onRequest"))
                .block_task()
                .await
                .expect_err("ephemeral host must refuse tightening");
            let detail = format!("{} {:?}", err.message, err.data);
            assert!(
                detail.to_lowercase().contains("ephemeral"),
                "expected clear ephemeral refusal, got: {detail}"
            );
            Ok(())
        },
    );
    tokio::time::timeout(Duration::from_secs(30), conversation)
        .await
        .expect("ephemeral check finished in time")
        .expect("ephemeral check succeeded");
    let _ = std::fs::remove_dir_all(&workspace);
}
