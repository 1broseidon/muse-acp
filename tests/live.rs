//! The binary in front of a real `muse serve`, on Muse's echo provider: no
//! account, no network, no quota. Skipped when `muse` is not installed unless
//! `MUSE_ACP_REQUIRE_LIVE=1` is set.

use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::v1::schema::{
    ContentBlock, InitializeRequest, NewSessionRequest, PromptRequest, SessionNotification,
    SessionUpdate, StopReason,
};
use agent_client_protocol::{ByteStreams, Client};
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
