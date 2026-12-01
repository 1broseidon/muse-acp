//! The bridge, driven end to end: a real ACP client on one side, a scripted
//! Muse host on the other, both on in-memory pipes.
//!
//! The fake host speaks MSP as `muse serve` 1.4.7 does on the wire (shapes
//! taken from a live session), and decides what a turn does from its
//! prompt: `hello` replies, `tool` asks for an approval, `wait` runs until it
//! is interrupted or steered, `login` fails for want of a login.

use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::v1::schema::{
    AuthMethod, AuthenticateRequest, CancelNotification, ContentBlock, ErrorCode, ImageContent,
    InitializeRequest, InitializeResponse, ListSessionsRequest, LoadSessionRequest, McpServer,
    McpServerStdio, NewSessionRequest, PermissionOptionKind, PromptRequest,
    RequestPermissionOutcome, RequestPermissionRequest, RequestPermissionResponse,
    ResumeSessionRequest, SelectedPermissionOutcome, SessionConfigKind, SessionNotification,
    SessionUpdate, SetSessionConfigOptionRequest, SetSessionModeRequest, StopReason,
    ToolCallStatus,
};
use agent_client_protocol::v1::{ConnectionTo, Responder};
use agent_client_protocol::{ByteStreams, Client, UntypedMessage};
use muse_acp::{bridge, msp::Msp};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader, DuplexStream};
use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};

const TEST_SESSION_ID: &str = "01950000-0000-7000-8000-000000000001";
const STORED_SESSION_ID: &str = "01950000-0000-7000-8000-000000000002";
const MISSING_SESSION_ID: &str = "01950000-0000-7000-8000-000000000099";

/// What the client saw, and what the host was asked.
#[derive(Clone, Default)]
struct Seen {
    updates: Arc<Mutex<Vec<SessionUpdate>>>,
    permissions: Arc<Mutex<Vec<RequestPermissionRequest>>>,
    host: Arc<Mutex<Vec<(String, Value)>>>,
    host_replies: Arc<Mutex<Vec<Value>>>,
}

impl Seen {
    fn texts(&self) -> Vec<(String, String)> {
        self.updates
            .lock()
            .unwrap()
            .iter()
            .filter_map(|update| {
                let (kind, chunk) = match update {
                    SessionUpdate::AgentMessageChunk(chunk) => ("agent", chunk),
                    SessionUpdate::AgentThoughtChunk(chunk) => ("thought", chunk),
                    SessionUpdate::UserMessageChunk(chunk) => ("user", chunk),
                    _ => return None,
                };
                let ContentBlock::Text(text) = &chunk.content else {
                    return None;
                };
                Some((kind.to_string(), text.text.clone()))
            })
            .collect()
    }

    fn asked(&self, method: &str) -> Vec<Value> {
        let host = self.host.lock().unwrap();
        host.iter()
            .filter(|(asked, _)| asked == method)
            .map(|(_, params)| params.clone())
            .collect()
    }

    /// Waits until the client has read `text` from the agent.
    async fn until_said(&self, text: &str) {
        for _ in 0..200 {
            if self.texts().iter().any(|(_, said)| said == text) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the agent never said {text:?}; saw {:?}", self.texts());
    }
}

#[derive(Clone)]
struct FakeConfig {
    muse_version: String,
    schema_version: u64,
    compatibility_epoch: u64,
    experimental_api: bool,
    omit_session_id: bool,
    silent_session_start: bool,
    ignore_interrupt: bool,
    null_model_id: bool,
    disable_sandbox: bool,
    account: Option<Arc<Mutex<Value>>>,
    empty_models: Arc<std::sync::atomic::AtomicBool>,
    listed_sessions: Option<Value>,
    ephemeral: bool,
    set_profile_error: Option<(i64, String, String)>,
    slow_resume: bool,
    slow_turn_start: bool,
    hang_set_approval_mode: bool,
    reissue_approval_on_resume: bool,
    snapshot_history: bool,
    distinct_turn_id: bool,
}

impl Default for FakeConfig {
    fn default() -> Self {
        Self {
            muse_version: bridge::TESTED_MUSE.to_string(),
            schema_version: 1,
            compatibility_epoch: 0,
            experimental_api: true,
            omit_session_id: false,
            silent_session_start: false,
            ignore_interrupt: false,
            null_model_id: false,
            disable_sandbox: false,
            account: None,
            empty_models: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            listed_sessions: None,
            ephemeral: false,
            set_profile_error: None,
            slow_resume: false,
            slow_turn_start: false,
            hang_set_approval_mode: false,
            reissue_approval_on_resume: false,
            snapshot_history: false,
            distinct_turn_id: false,
        }
    }
}

/// Runs `body` as an ACP client against the bridge and a fake host.
async fn with_agent<F>(body: F) -> Seen
where
    F: AsyncFnOnce(
        ConnectionTo<agent_client_protocol::Agent>,
        Seen,
    ) -> Result<(), agent_client_protocol::Error>,
{
    with_agent_config(FakeConfig::default(), body).await
}

async fn with_agent_config<F>(config: FakeConfig, body: F) -> Seen
where
    F: AsyncFnOnce(
        ConnectionTo<agent_client_protocol::Agent>,
        Seen,
    ) -> Result<(), agent_client_protocol::Error>,
{
    let seen = Seen::default();
    let (client_io, agent_io) = tokio::io::duplex(1 << 16);
    let (bridge_io, host_io) = tokio::io::duplex(1 << 16);

    let bridge_options = bridge::BridgeOptions {
        disable_sandbox: config.disable_sandbox,
    };
    tokio::spawn(fake_muse(
        host_io,
        seen.host.clone(),
        seen.host_replies.clone(),
        config,
    ));
    let (bridge_read, bridge_write) = tokio::io::split(bridge_io);
    let (msp, events) = Msp::connect(bridge_read, bridge_write);
    let (agent_read, agent_write) = tokio::io::split(agent_io);
    tokio::spawn(bridge::serve_with_options(
        ByteStreams::new(agent_write.compat_write(), agent_read.compat()),
        msp,
        events,
        bridge_options,
    ));

    let (client_read, client_write) = tokio::io::split(client_io);
    let updates = seen.updates.clone();
    let permissions = seen.permissions.clone();
    let body_seen = seen.clone();
    let run = Client
        .v1()
        .on_receive_notification(
            move |notification: SessionNotification, _cx| {
                let updates = updates.clone();
                async move {
                    updates.lock().unwrap().push(notification.update);
                    Ok(())
                }
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .on_receive_request(
            move |request: RequestPermissionRequest,
                  responder: Responder<RequestPermissionResponse>,
                  _cx| {
                let permissions = permissions.clone();
                async move {
                    let allow = request
                        .options
                        .iter()
                        .find(|option| option.kind == PermissionOptionKind::AllowOnce)
                        .map(|option| option.option_id.clone());
                    permissions.lock().unwrap().push(request);
                    let outcome = match allow {
                        Some(option) => RequestPermissionOutcome::Selected(
                            SelectedPermissionOutcome::new(option),
                        ),
                        None => RequestPermissionOutcome::Cancelled,
                    };
                    responder.respond(RequestPermissionResponse::new(outcome))
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .connect_with(
            ByteStreams::new(client_write.compat_write(), client_read.compat()),
            async move |cx| body(cx, body_seen).await,
        );
    tokio::time::timeout(Duration::from_secs(120), run)
        .await
        .expect("the conversation finished in time")
        .expect("the conversation succeeded");
    seen
}

async fn initialize(cx: &ConnectionTo<agent_client_protocol::Agent>) -> InitializeResponse {
    cx.send_request(InitializeRequest::new(ProtocolVersion::V1))
        .block_task()
        .await
        .expect("initialize")
}

async fn open(cx: &ConnectionTo<agent_client_protocol::Agent>) -> String {
    initialize(cx).await;
    let session = cx
        .send_request(NewSessionRequest::new(std::env::temp_dir()))
        .block_task()
        .await
        .expect("session/new");
    session.session_id.0.to_string()
}

fn prompt(session: &str, text: &str) -> PromptRequest {
    PromptRequest::new(session.to_string(), vec![ContentBlock::from(text)])
}

#[tokio::test]
async fn initialize_offers_terminal_login_steering_and_resume() {
    with_agent(async |cx, _| {
        let init = initialize(&cx).await;
        let AuthMethod::Terminal(login) = &init.auth_methods[0] else {
            panic!("expected a terminal login, got {:?}", init.auth_methods);
        };
        assert_eq!(login.args, vec!["login"]);
        assert_eq!(
            login.env.get("MUSE_ACP_LOGIN").map(String::as_str),
            Some("1")
        );
        assert_eq!(
            init.meta.as_ref().and_then(|meta| meta.get("steering")),
            Some(&json!({"supported": true}))
        );
        assert!(init.agent_capabilities.load_session);
        assert!(
            init.agent_capabilities
                .session_capabilities
                .resume
                .is_some()
        );
        assert!(
            init.agent_capabilities
                .session_capabilities
                .additional_directories
                .is_some()
        );
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_prompt_streams_the_reply_and_ends_with_its_usage() {
    let seen = with_agent(async |cx, _| {
        let session = open(&cx).await;
        let answer = cx
            .send_request(prompt(&session, "hello"))
            .block_task()
            .await?;
        assert_eq!(answer.stop_reason, StopReason::EndTurn);
        let usage = answer.usage.expect("usage");
        assert_eq!((usage.input_tokens, usage.output_tokens), (12, 3));
        Ok(())
    })
    .await;
    assert_eq!(
        seen.texts(),
        vec![
            ("thought".to_string(), "Greeting.".to_string()),
            ("agent".to_string(), "echo: ".to_string()),
            ("agent".to_string(), "hello".to_string()),
        ]
    );
    let start = &seen.asked("turn/start")[0];
    assert_eq!(start["input"], json!([{"type": "text", "text": "hello"}]));
    assert_eq!(start["ifBusy"], "queue");
}

#[tokio::test]
async fn a_session_hands_muse_its_folders_and_mcp_servers() {
    let seen = with_agent(async |cx, _| {
        initialize(&cx).await;
        let server = McpServer::Stdio(
            McpServerStdio::new("hotline", "/usr/local/bin/hotline-mcp")
                .args(vec!["--stdio".into()]),
        );
        cx.send_request(
            NewSessionRequest::new(std::env::temp_dir())
                .additional_directories(vec![std::env::temp_dir()])
                .mcp_servers(vec![server]),
        )
        .block_task()
        .await?;
        Ok(())
    })
    .await;
    let start = &seen.asked("session/start")[0];
    assert_eq!(start["workspaceRoots"].as_array().map(Vec::len), Some(2));
    assert_eq!(
        start["config"]["mcpServers"]["hotline"],
        json!({"transport": "stdio", "command": "/usr/local/bin/hotline-mcp", "args": ["--stdio"], "env": {}, "mode": "optional"})
    );
}

#[tokio::test]
async fn an_approval_is_asked_of_the_client_and_decided_with_its_answer() {
    let seen = with_agent(async |cx, _| {
        let session = open(&cx).await;
        let answer = cx
            .send_request(prompt(&session, "tool"))
            .block_task()
            .await?;
        assert_eq!(answer.stop_reason, StopReason::EndTurn);
        Ok(())
    })
    .await;
    let permissions = seen.permissions.lock().unwrap().clone();
    assert_eq!(permissions.len(), 1);
    assert_eq!(
        permissions[0].tool_call.fields.title.as_deref(),
        Some("Run `ls -1`")
    );
    let decided = &seen.asked("approval/decide")[0];
    assert_eq!(decided["choiceId"], "allow-once");
    assert_eq!(
        decided["requirementId"],
        json!({"approvalId": "ap-1", "sourceIndex": 0})
    );

    let updates = seen.updates.lock().unwrap();
    let statuses: Vec<_> = updates
        .iter()
        .filter_map(|update| match update {
            SessionUpdate::ToolCall(call) => Some(call.status),
            SessionUpdate::ToolCallUpdate(update) => update.fields.status,
            _ => None,
        })
        .collect();
    assert_eq!(
        statuses,
        vec![ToolCallStatus::InProgress, ToolCallStatus::Completed]
    );
}

#[tokio::test]
async fn cancel_interrupts_the_running_turn() {
    let seen = with_agent(async |cx, seen| {
        let session = open(&cx).await;
        let running = cx.send_request(prompt(&session, "wait")).block_task();
        let watch = async {
            seen.until_said("working").await;
            cx.send_notification(CancelNotification::new(session.clone()))
                .unwrap();
        };
        let (answer, ()) = tokio::join!(running, watch);
        assert_eq!(answer?.stop_reason, StopReason::Cancelled);
        Ok(())
    })
    .await;
    let interrupt = &seen.asked("turn/interrupt")[0];
    assert_eq!(
        interrupt["turnId"],
        seen.asked("turn/start")[0]["commandId"]
    );
}

#[tokio::test]
async fn steering_reaches_the_running_turn_and_an_idle_one_asks_for_a_prompt() {
    let seen = with_agent(async |cx, seen| {
        let session = open(&cx).await;
        let steer = |text: &str| {
            UntypedMessage::new(
                "_session/steering",
                json!({
                    "sessionId": session,
                    "prompt": [{"type": "text", "text": text}],
                    "_meta": {"steering": {"idleBehavior": "promptRequired"}},
                }),
            )
            .unwrap()
        };
        let idle = cx.send_request(steer("too early")).block_task().await?;
        assert_eq!(idle["outcome"], "promptRequired");

        let running = cx.send_request(prompt(&session, "wait")).block_task();
        let steering = async {
            seen.until_said("working").await;
            cx.send_request(steer("also this")).block_task().await
        };
        let (answer, steered) = tokio::join!(running, steering);
        assert_eq!(steered?["outcome"], "injected");
        assert_eq!(answer?.stop_reason, StopReason::EndTurn);
        Ok(())
    })
    .await;
    let steer = &seen.asked("turn/steer")[0];
    assert_eq!(
        steer["expectedTurnId"],
        seen.asked("turn/start")[0]["commandId"]
    );
    assert!(
        steer.get("workspaceRoots").is_none(),
        "turn/steer must never carry workspaceRoots: {steer}"
    );
    assert!(
        seen.texts()
            .contains(&("agent".to_string(), "steered: also this".to_string()))
    );
}

#[tokio::test]
async fn an_unloaded_session_is_reopened_with_its_tools_and_folders() {
    let seen = with_agent(async |cx, _| {
        initialize(&cx).await;
        let server = McpServer::Stdio(McpServerStdio::new("hotline", "/usr/local/bin/hotline-mcp"));
        let session = cx
            .send_request(NewSessionRequest::new(std::env::temp_dir()).mcp_servers(vec![server]))
            .block_task()
            .await?;
        let id = session.session_id.0.to_string();
        let answer = cx
            .send_request(prompt(&id, "after a nap"))
            .block_task()
            .await?;
        assert_eq!(answer.stop_reason, StopReason::EndTurn);
        Ok(())
    })
    .await;
    let reopened = &seen.asked("session/resume")[0];
    assert_eq!(reopened["sessionId"], TEST_SESSION_ID);
    assert!(
        reopened["config"]["mcpServers"]["hotline"].is_object(),
        "{reopened}"
    );
    let starts = seen.asked("turn/start");
    assert_eq!(starts.len(), 2);
    assert_ne!(
        starts[1]["commandId"], starts[0]["commandId"],
        "asked again as a new command"
    );
    assert!(starts[1]["workspaceRoots"].is_array());
    assert!(
        seen.texts()
            .contains(&("agent".to_string(), "awake".to_string()))
    );
}

#[tokio::test]
async fn a_turn_that_needs_a_login_fails_as_auth_required() {
    with_agent(async |cx, _| {
        let session = open(&cx).await;
        let error = cx
            .send_request(prompt(&session, "login"))
            .block_task()
            .await
            .expect_err("the turn needs a login");
        assert_eq!(error.code, ErrorCode::AuthRequired);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_failed_turn_carries_muses_reason() {
    with_agent(async |cx, _| {
        let session = open(&cx).await;
        let error = cx
            .send_request(prompt(&session, "quota"))
            .block_task()
            .await
            .expect_err("the turn is over quota");
        assert!(
            error.message.contains("Subscription quota exhausted"),
            "{}",
            error.message
        );
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn load_replays_the_stored_conversation_before_answering() {
    let seen = with_agent(async |cx, _| {
        initialize(&cx).await;
        cx.send_request(LoadSessionRequest::new(
            STORED_SESSION_ID,
            std::env::temp_dir(),
        ))
        .block_task()
        .await?;
        Ok(())
    })
    .await;
    assert_eq!(
        seen.texts(),
        vec![
            ("user".to_string(), "earlier question".to_string()),
            ("agent".to_string(), "earlier answer".to_string()),
        ]
    );
    assert_eq!(seen.asked("session/resume")[0]["history"], "auto");
}

#[tokio::test]
async fn the_pickers_set_muses_mode_model_and_effort() {
    let seen = with_agent(async |cx, _| {
        initialize(&cx).await;
        let session = cx
            .send_request(NewSessionRequest::new(std::env::temp_dir()))
            .block_task()
            .await?;
        let id = session.session_id.0.to_string();
        assert_eq!(
            session
                .modes
                .as_ref()
                .map(|modes| modes.current_mode_id.0.to_string()),
            Some("onRequest".into())
        );
        assert_eq!(session.config_options.as_ref().map(Vec::len), Some(2));

        cx.send_request(SetSessionModeRequest::new(id.clone(), "allowAll"))
            .block_task()
            .await?;
        let picked = cx
            .send_request(SetSessionConfigOptionRequest::new(
                id.clone(),
                "model",
                "spark",
            ))
            .block_task()
            .await?;
        assert_eq!(picked.config_options.len(), 2);
        cx.send_request(SetSessionConfigOptionRequest::new(id, "effort", "max"))
            .block_task()
            .await?;
        Ok(())
    })
    .await;
    assert_eq!(seen.asked("session/setApprovalMode")[0]["mode"], "allowAll");
    assert_eq!(
        seen.asked("session/setModel")[0]["model"]["modelId"],
        "spark"
    );
    assert_eq!(
        seen.asked("session/setReasoningEffort")[0]["reasoningEffort"],
        "max"
    );
}

#[tokio::test]
async fn an_unknown_schema_version_refuses_initialize_with_an_update_hint() {
    let config = FakeConfig {
        schema_version: 2,
        ..FakeConfig::default()
    };
    with_agent_config(config, async |cx, _| {
        let err = cx
            .send_request(InitializeRequest::new(ProtocolVersion::V1))
            .block_task()
            .await
            .expect_err("schema v2 must be refused");
        assert_eq!(err.code, ErrorCode::InternalError);
        assert!(
            err.message.contains("schema 2") && err.message.contains("Update muse-acp"),
            "unexpected message: {}",
            err.message
        );
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn an_old_muse_is_refused_by_name() {
    let config = FakeConfig {
        muse_version: "1.4.7".to_string(),
        ..FakeConfig::default()
    };
    with_agent_config(config, async |cx, _| {
        let err = cx
            .send_request(InitializeRequest::new(ProtocolVersion::V1))
            .block_task()
            .await
            .expect_err("old Muse must be refused");
        assert_eq!(err.code, ErrorCode::InternalError);
        assert!(
            err.message.contains("1.4.7") && err.message.contains(bridge::MIN_MUSE),
            "unexpected message: {}",
            err.message
        );
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_session_without_an_id_names_muse_and_its_version() {
    let config = FakeConfig {
        omit_session_id: true,
        ..FakeConfig::default()
    };
    with_agent_config(config, async |cx, _| {
        initialize(&cx).await;
        let err = cx
            .send_request(NewSessionRequest::new(std::env::temp_dir()))
            .block_task()
            .await
            .expect_err("missing sessionId must fail");
        let text = format!("{} {:?}", err.message, err.data);
        assert!(
            text.contains("muse serve") && text.contains(bridge::TESTED_MUSE),
            "expected Muse version in error, got: {text}"
        );
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_non_utf8_byte_costs_one_character_not_the_session() {
    let seen = with_agent(async |cx, _| {
        let session = open(&cx).await;
        let answer = cx
            .send_request(PromptRequest::new(
                session,
                vec![ContentBlock::from("non-utf8")],
            ))
            .block_task()
            .await?;
        assert_eq!(answer.stop_reason, StopReason::EndTurn);
        Ok(())
    })
    .await;
    assert_eq!(
        seen.texts(),
        vec![("agent".to_string(), "ok \u{FFFD} end".to_string())]
    );
}

#[tokio::test]
async fn a_user_input_request_is_cancelled_not_left_waiting() {
    let seen = with_agent(async |cx, _| {
        let session = open(&cx).await;
        let answer = cx
            .send_request(PromptRequest::new(
                session,
                vec![ContentBlock::from("user-input")],
            ))
            .block_task()
            .await?;
        assert_eq!(answer.stop_reason, StopReason::EndTurn);
        Ok(())
    })
    .await;
    let cancels = seen.asked("userInput/cancel");
    assert_eq!(cancels.len(), 1);
    assert_eq!(cancels[0]["userInputId"], "ui-1");
    assert_eq!(
        cancels[0]["reason"],
        "This client cannot show Muse's questions."
    );
}

#[tokio::test]
async fn an_unknown_host_request_gets_method_not_found() {
    let seen = with_agent(async |cx, _| {
        let session = open(&cx).await;
        let answer = cx
            .send_request(PromptRequest::new(
                session,
                vec![ContentBlock::from("unknown-request")],
            ))
            .block_task()
            .await?;
        assert_eq!(answer.stop_reason, StopReason::EndTurn);
        Ok(())
    })
    .await;
    let reply = seen
        .host_replies
        .lock()
        .unwrap()
        .iter()
        .find(|m| m["id"] == 901)
        .cloned()
        .expect("bridge replied to unknown host request");
    assert_eq!(reply["error"]["code"], -32601);
    assert_eq!(reply["error"]["data"]["kind"], "methodNotFound");
}

#[tokio::test(start_paused = true)]
async fn a_silent_host_times_out_session_new() {
    let config = FakeConfig {
        silent_session_start: true,
        ..FakeConfig::default()
    };
    with_agent_config(config, async |cx, _| {
        initialize(&cx).await;
        let err = cx
            .send_request(NewSessionRequest::new(std::env::temp_dir()))
            .block_task()
            .await
            .expect_err("silent session/start must time out");
        assert!(
            err.message.contains("session/start") && err.message.contains("60s"),
            "unexpected timeout error: {}",
            err.message
        );
        Ok(())
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn cancel_ends_the_prompt_even_if_muse_never_confirms() {
    let config = FakeConfig {
        ignore_interrupt: true,
        ..FakeConfig::default()
    };
    with_agent_config(config, async |cx, seen| {
        let session = open(&cx).await;
        let waiting = cx.send_request(PromptRequest::new(
            session.clone(),
            vec![ContentBlock::from("wait")],
        ));
        seen.until_said("working").await;
        cx.send_notification(CancelNotification::new(session))?;
        let answer = waiting.block_task().await?;
        assert_eq!(answer.stop_reason, StopReason::Cancelled);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn cancel_before_turn_started_names_the_queued_turn() {
    let seen = with_agent(async |cx, seen| {
        let session = open(&cx).await;
        let waiting = cx.send_request(PromptRequest::new(
            session.clone(),
            vec![ContentBlock::from("early-cancel")],
        ));
        for _ in 0..200 {
            if !seen.asked("turn/start").is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cx.send_notification(CancelNotification::new(session))?;
        let answer = waiting.block_task().await?;
        assert_eq!(answer.stop_reason, StopReason::Cancelled);
        Ok(())
    })
    .await;
    let started_cmd = seen.asked("turn/start")[0]["commandId"].clone();
    let interrupts = seen.asked("turn/interrupt");
    assert_eq!(interrupts.len(), 1);
    assert_eq!(interrupts[0]["turnId"], started_cmd);
}

#[tokio::test]
async fn steering_right_after_the_prompt_reaches_the_turn() {
    let seen = with_agent(async |cx, seen| {
        let session = open(&cx).await;
        let waiting = cx.send_request(PromptRequest::new(
            session.clone(),
            vec![ContentBlock::from("early-steer")],
        ));
        for _ in 0..200 {
            if !seen.asked("turn/start").is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let steer = UntypedMessage::new(
            "_session/steering",
            json!({"sessionId": session, "prompt": [{"type": "text", "text": "course correct"}]}),
        )?;
        let steered: Value = cx.send_request(steer).block_task().await?;
        assert_eq!(steered["outcome"], "injected");
        let answer = waiting.block_task().await?;
        assert_eq!(answer.stop_reason, StopReason::EndTurn);
        Ok(())
    })
    .await;
    let started_cmd = seen.asked("turn/start")[0]["commandId"].clone();
    assert_eq!(seen.asked("turn/steer")[0]["expectedTurnId"], started_cmd);
}

#[tokio::test]
async fn an_oversized_image_is_refused_before_muse_sees_it() {
    let seen = with_agent(async |cx, _| {
        let session = open(&cx).await;
        let big = "A".repeat(5 * 1024 * 1024 + 1);
        let err = cx
            .send_request(PromptRequest::new(
                session,
                vec![ContentBlock::Image(ImageContent::new(big, "image/png"))],
            ))
            .block_task()
            .await
            .expect_err("oversized image must fail");
        assert_eq!(err.code, ErrorCode::InvalidParams);
        let text = format!("{} {:?}", err.message, err.data);
        assert!(
            text.contains("5 MiB"),
            "expected size limit in error, got: {text}"
        );
        Ok(())
    })
    .await;
    assert!(seen.asked("turn/start").is_empty());
}

#[tokio::test]
async fn effort_is_set_live_and_reported_back() {
    let seen = with_agent(async |cx, _| {
        let session = open(&cx).await;
        let updated = cx
            .send_request(SetSessionConfigOptionRequest::new(session, "effort", "low"))
            .block_task()
            .await?;
        let effort = updated
            .config_options
            .iter()
            .find(|o| o.id.0.as_ref() == "effort")
            .expect("effort option");
        let agent_client_protocol::v1::schema::SessionConfigKind::Select(select) = &effort.kind
        else {
            panic!("expected select");
        };
        assert_eq!(select.current_value.0.as_ref(), "low");
        Ok(())
    })
    .await;
    assert!(seen.updates.lock().unwrap().iter().any(|u| {
        matches!(
            u,
            SessionUpdate::ConfigOptionUpdate(cfg)
            if cfg.config_options.iter().any(|o| o.id.0.as_ref() == "effort")
        )
    }));
}

#[tokio::test]
async fn a_bad_tier_returns_muses_list() {
    with_agent(async |cx, _| {
        let session = open(&cx).await;
        let err = cx
            .send_request(SetSessionConfigOptionRequest::new(
                session, "effort", "bogus",
            ))
            .block_task()
            .await
            .expect_err("bogus effort must fail");
        assert_eq!(err.code, ErrorCode::InvalidParams);
        let text = format!("{} {:?}", err.message, err.data);
        assert!(
            text.contains("bogus") && text.contains("high") && text.contains("max"),
            "expected Muse's valid tier list, got: {text}"
        );
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_model_change_keeps_a_level_it_has() {
    with_agent(async |cx, _| {
        let session = open(&cx).await;
        // Both wonder ([low, high, max]) and spark ([low, max]) have "low".
        cx.send_request(SetSessionConfigOptionRequest::new(
            session.clone(),
            "effort",
            "low",
        ))
        .block_task()
        .await?;
        let kept = cx
            .send_request(SetSessionConfigOptionRequest::new(
                session.clone(),
                "model",
                "spark",
            ))
            .block_task()
            .await?;
        let effort_of = |opts: &[agent_client_protocol::v1::schema::SessionConfigOption]| {
            let opt = opts.iter().find(|o| o.id.0.as_ref() == "effort").unwrap();
            let agent_client_protocol::v1::schema::SessionConfigKind::Select(s) = &opt.kind else {
                panic!("expected select");
            };
            s.current_value.0.to_string()
        };
        assert_eq!(effort_of(&kept.config_options), "low");

        // Switch back to wonder, pick "high" (which spark lacks), then switch to spark -> resets to default.
        cx.send_request(SetSessionConfigOptionRequest::new(
            session.clone(),
            "model",
            "wonder",
        ))
        .block_task()
        .await?;
        cx.send_request(SetSessionConfigOptionRequest::new(
            session.clone(),
            "effort",
            "high",
        ))
        .block_task()
        .await?;
        let reset = cx
            .send_request(SetSessionConfigOptionRequest::new(
                session, "model", "spark",
            ))
            .block_task()
            .await?;
        assert_eq!(effort_of(&reset.config_options), "default");
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_session_with_no_model_shows_muses_default() {
    let config = FakeConfig {
        null_model_id: true,
        ..FakeConfig::default()
    };
    with_agent_config(config, async |cx, _| {
        initialize(&cx).await;
        let session = cx
            .send_request(NewSessionRequest::new(std::env::temp_dir()))
            .block_task()
            .await?;
        let opts = session.config_options.expect("config options");
        let model = opts
            .iter()
            .find(|o| o.id.0.as_ref() == "model")
            .expect("model option");
        let agent_client_protocol::v1::schema::SessionConfigKind::Select(sel) = &model.kind else {
            panic!("expected select");
        };
        assert_eq!(sel.current_value.0.as_ref(), "wonder");
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn ask_first_sends_the_ask_me_profile() {
    let config = FakeConfig {
        disable_sandbox: true,
        ..FakeConfig::default()
    };
    let seen = with_agent_config(config, async |cx, _| {
        initialize(&cx).await;
        let session = cx
            .send_request(NewSessionRequest::new(std::env::temp_dir()))
            .block_task()
            .await?;
        let meta = session.meta.expect("posture _meta present");
        assert_eq!(meta["muse"]["permissionProfile"], ":ask-me");
        assert_eq!(meta["muse"]["approvalAxis"], "onRequest");

        cx.send_request(SetSessionModeRequest::new(
            session.session_id.clone(),
            "allowAll",
        ))
        .block_task()
        .await?;
        cx.send_request(SetSessionModeRequest::new(
            session.session_id,
            "promptUnmatched",
        ))
        .block_task()
        .await?;
        Ok(())
    })
    .await;
    assert_eq!(
        seen.asked("session/start")[0]["permissionProfile"],
        ":ask-me"
    );
    let prof_sets = seen.asked("session/setPermissionProfile");
    assert_eq!(prof_sets.len(), 2);
    assert_eq!(prof_sets[0]["profileId"], ":unrestricted");
    assert_eq!(prof_sets[1]["profileId"], ":ask-me");
}

#[tokio::test]
async fn usage_changed_reaches_every_session_as_a_usage_update() {
    let seen = with_agent(async |cx, _| {
        let session = open(&cx).await;
        let answer = cx
            .send_request(PromptRequest::new(
                session.clone(),
                vec![ContentBlock::from("plan")],
            ))
            .block_task()
            .await?;
        assert_eq!(answer.stop_reason, StopReason::EndTurn);

        // Subsequent `_muse/planUsage` returns the cached reading without hitting `usage/read`.
        let req = UntypedMessage::new("_muse/planUsage", json!({"sessionId": session}))?;
        let resp: Value = cx.send_request(req).block_task().await?;
        assert_eq!(resp["planUsage"]["schema"], 1);
        assert_eq!(resp["planUsage"]["plan"], "pro");
        assert_eq!(resp["planUsage"]["windows"][0]["kind"], "five_hour");
        assert_eq!(resp["planUsage"]["windows"][0]["usedPercent"], 12);
        assert_eq!(resp["planUsage"]["windows"][1]["kind"], "seven_day");
        assert_eq!(resp["planUsage"]["windows"][1]["usedPercent"], 3);
        Ok(())
    })
    .await;
    let updates = seen.updates.lock().unwrap();
    let with_plan = updates
        .iter()
        .find_map(|u| match u {
            SessionUpdate::UsageUpdate(usage) => {
                assert!(
                    usage.cost.is_none(),
                    "cost must never be set on usage_update"
                );
                let plan = usage.meta.as_ref()?.get("_muse/planUsage")?;
                Some((usage.used, usage.size, plan.clone()))
            }
            _ => None,
        })
        .expect("usage_update with _muse/planUsage");
    assert_eq!(with_plan.0, 42);
    assert_eq!(with_plan.1, 1_007_997);
    assert_eq!(with_plan.2["plan"], "pro");
    assert!(seen.asked("usage/read").is_empty());
}

#[tokio::test]
async fn a_plan_read_before_any_turn_says_not_observed_yet() {
    let seen = with_agent(async |cx, _| {
        let _session = open(&cx).await;
        let req = UntypedMessage::new("_muse/planUsage", json!({}))?;
        let resp: Value = cx.send_request(req).block_task().await?;
        assert_eq!(resp["planUsage"], Value::Null);
        assert_eq!(resp["reason"], "notObservedYet");
        Ok(())
    })
    .await;
    assert_eq!(seen.asked("usage/read").len(), 1);
}

#[tokio::test]
async fn a_signed_out_muse_refuses_session_new_with_auth_required() {
    let config = FakeConfig {
        account: Some(Arc::new(Mutex::new(json!({
            "state": "loggedOut",
            "credentialRequired": true
        })))),
        ..FakeConfig::default()
    };
    with_agent_config(config, async |cx, _| {
        initialize(&cx).await;
        let err = cx
            .send_request(NewSessionRequest::new(std::env::temp_dir()))
            .block_task()
            .await
            .expect_err("signed-out host must fail session/new");
        assert_eq!(err.code, ErrorCode::AuthRequired);
        let text = format!("{} {:?}", err.message, err.data);
        assert!(text.contains("muse login"), "unexpected error: {text}");
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_not_logged_in_message_is_auth_required() {
    with_agent(async |cx, _| {
        let session = open(&cx).await;
        let err = cx
            .send_request(prompt(&session, "login-text"))
            .block_task()
            .await
            .expect_err("not logged in text must fail as auth_required");
        assert_eq!(err.code, ErrorCode::AuthRequired);
        let data = err.data.as_ref().and_then(Value::as_str).unwrap_or("");
        assert!(data.contains("Not logged in"), "got: {data}");
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn signed_in_without_a_plan_is_not_a_sign_in_loop() {
    let signed_in = Arc::new(Mutex::new(json!({
        "state": "accountLogin",
        "credentialRequired": true,
        "label": "alice@meta"
    })));
    let empty = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let config = FakeConfig {
        account: Some(signed_in.clone()),
        empty_models: empty,
        ..FakeConfig::default()
    };
    with_agent_config(config, async |cx, _| {
        initialize(&cx).await;
        let err = cx
            .send_request(NewSessionRequest::new(std::env::temp_dir()))
            .block_task()
            .await
            .expect_err("empty model list while signed in must fail");
        assert_eq!(err.code, ErrorCode::InternalError);
        assert!(
            err.message.contains("signed in as alice@meta")
                && err.message.contains("no active Muse plan"),
            "got: {}",
            err.message
        );
        Ok(())
    })
    .await;

    // On a turn auth failure, report "no active Muse plan" only when model/list
    // also confirms zero models for the signed-in account.
    let toggle_empty = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let config = FakeConfig {
        account: Some(signed_in.clone()),
        empty_models: toggle_empty.clone(),
        ..FakeConfig::default()
    };
    with_agent_config(config, async |cx, _| {
        let session = open(&cx).await;
        toggle_empty.store(true, std::sync::atomic::Ordering::Relaxed);
        let err = cx
            .send_request(prompt(&session, "login"))
            .block_task()
            .await
            .expect_err("auth error with empty model/list must report no plan");
        assert_eq!(err.code, ErrorCode::InternalError);
        assert!(
            err.message.contains("no active Muse plan"),
            "got: {}",
            err.message
        );
        Ok(())
    })
    .await;

    // C4: An expired or revoked login still has accountLogin + non-empty models,
    // so it must return AuthRequired so the client offers sign-in.
    let config = FakeConfig {
        account: Some(signed_in),
        ..FakeConfig::default()
    };
    with_agent_config(config, async |cx, _| {
        let session = open(&cx).await;
        let err = cx
            .send_request(prompt(&session, "login"))
            .block_task()
            .await
            .expect_err("expired login with models must ask to sign in");
        assert_eq!(err.code, ErrorCode::AuthRequired);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn authenticate_checks_the_login() {
    let account = Arc::new(Mutex::new(json!({
        "state": "loggedOut",
        "credentialRequired": true
    })));
    let config = FakeConfig {
        account: Some(account.clone()),
        ..FakeConfig::default()
    };
    with_agent_config(config, async |cx, _| {
        initialize(&cx).await;
        let bad = cx
            .send_request(AuthenticateRequest::new("unknown-method"))
            .block_task()
            .await
            .expect_err("unknown auth method must be rejected");
        assert_eq!(bad.code, ErrorCode::InvalidParams);

        let out = cx
            .send_request(AuthenticateRequest::new(bridge::LOGIN_METHOD))
            .block_task()
            .await
            .expect_err("logged-out host must fail authenticate");
        assert_eq!(out.code, ErrorCode::AuthRequired);

        *account.lock().unwrap() = json!({
            "state": "accountLogin",
            "credentialRequired": true,
            "label": "alice@meta"
        });
        cx.send_request(AuthenticateRequest::new(bridge::LOGIN_METHOD))
            .block_task()
            .await
            .expect("signed-in host succeeds authenticate");
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_missing_session_is_not_found() {
    with_agent(async |cx, _| {
        initialize(&cx).await;
        let err = cx
            .send_request(ResumeSessionRequest::new(
                MISSING_SESSION_ID,
                std::env::temp_dir(),
            ))
            .block_task()
            .await
            .expect_err("missing session must fail");
        assert_eq!(err.code, ErrorCode::ResourceNotFound);
        assert!(
            err.message.contains(MISSING_SESSION_ID),
            "got: {}",
            err.message
        );
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_malformed_session_id_never_reaches_muse() {
    let seen = with_agent(async |cx, _| {
        initialize(&cx).await;
        let load_err = cx
            .send_request(LoadSessionRequest::new(
                "../etc/passwd",
                std::env::temp_dir(),
            ))
            .block_task()
            .await
            .expect_err("malformed load id must fail");
        assert_eq!(load_err.code, ErrorCode::InvalidParams);

        let resume_err = cx
            .send_request(ResumeSessionRequest::new(
                "not-a-uuid",
                std::env::temp_dir(),
            ))
            .block_task()
            .await
            .expect_err("malformed resume id must fail");
        assert_eq!(resume_err.code, ErrorCode::InvalidParams);
        Ok(())
    })
    .await;
    assert!(
        seen.asked("session/resume").is_empty(),
        "malformed session ids must never reach Muse"
    );
}

#[tokio::test]
async fn list_shows_this_folders_sessions() {
    let want = std::fs::canonicalize(std::env::temp_dir()).unwrap();
    let other = want.join("some-other-folder-that-does-not-match");
    let long_prompt = "a".repeat(120);
    let listed = json!({
        "sessions": [
            {
                "sessionId": TEST_SESSION_ID,
                "workspaceRoot": want.display().to_string(),
                "title": "Fix bug",
                "lastActivityAt": "2026-10-13T18:00:00Z"
            },
            {
                "sessionId": STORED_SESSION_ID,
                "workspaceRoot": want.display().to_string(),
                "firstUserPrompt": long_prompt,
                "lastActivityAt": "2026-10-12T12:00:00Z"
            },
            {
                "sessionId": MISSING_SESSION_ID,
                "workspaceRoot": other.display().to_string(),
                "title": "Wrong folder"
            }
        ],
        "nextCursor": "page-2"
    });
    let config = FakeConfig {
        listed_sessions: Some(listed),
        ..FakeConfig::default()
    };
    with_agent_config(config, async |cx, _| {
        let init = initialize(&cx).await;
        assert!(init.agent_capabilities.session_capabilities.list.is_some());
        let resp = cx
            .send_request(ListSessionsRequest::new().cwd(std::env::temp_dir()))
            .block_task()
            .await?;
        assert_eq!(resp.next_cursor.as_deref(), Some("page-2"));
        assert_eq!(resp.sessions.len(), 2);
        assert_eq!(resp.sessions[0].session_id.0.as_ref(), TEST_SESSION_ID);
        assert_eq!(resp.sessions[0].title.as_deref(), Some("Fix bug"));
        assert_eq!(
            resp.sessions[0].updated_at.as_deref(),
            Some("2026-10-13T18:00:00Z")
        );
        assert_eq!(resp.sessions[1].session_id.0.as_ref(), STORED_SESSION_ID);
        assert_eq!(resp.sessions[1].title.as_deref().map(str::len), Some(80));
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn a_wake_turn_ends_with_a_turn_marker() {
    let seen = with_agent(async |cx, seen| {
        let session = open(&cx).await;
        let reply = cx
            .send_request(prompt(&session, "wake"))
            .block_task()
            .await?;
        assert_eq!(reply.stop_reason, StopReason::EndTurn);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            let found = seen.updates.lock().unwrap().iter().any(|u| {
                matches!(
                    u,
                    SessionUpdate::UsageUpdate(usage)
                    if usage.meta.as_ref().and_then(|m| m.get(bridge::TURN_META_KEY)).is_some()
                )
            });
            if found {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for _muse/turn"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(())
    })
    .await;
    let marker = seen
        .updates
        .lock()
        .unwrap()
        .iter()
        .find_map(|u| match u {
            SessionUpdate::UsageUpdate(usage) => usage
                .meta
                .as_ref()
                .and_then(|m| m.get(bridge::TURN_META_KEY))
                .map(|turn| (usage.cost.clone(), turn.clone())),
            _ => None,
        })
        .expect("wake turn marker");
    assert!(marker.0.is_none(), "wake turn update must never set cost");
    assert_eq!(marker.1["schema"], 1);
    assert_eq!(marker.1["turnId"], "wake-1");
    assert_eq!(marker.1["terminal"], "completed");
    assert_eq!(marker.1["prompted"], false);
    assert!(
        seen.texts()
            .contains(&("agent".to_string(), "background note".to_string())),
        "non-finalAnswer messagePhase text must still be shown"
    );
}

#[tokio::test]
async fn a_host_that_dies_makes_the_adapter_exit_nonzero() {
    let (client_io, agent_io) = tokio::io::duplex(1 << 16);
    let (bridge_io, host_io) = tokio::io::duplex(1 << 16);
    let (bridge_read, bridge_write) = tokio::io::split(bridge_io);
    let (msp, events) = Msp::connect(bridge_read, bridge_write);
    let (agent_read, agent_write) = tokio::io::split(agent_io);
    let serve = tokio::spawn(bridge::serve(
        ByteStreams::new(agent_write.compat_write(), agent_read.compat()),
        msp,
        events,
    ));
    let _client_keepalive = client_io;
    drop(host_io);
    let err = tokio::time::timeout(Duration::from_secs(2), serve)
        .await
        .expect("bridge exits when host dies")
        .expect("serve task did not panic")
        .expect_err("host exit must return an error");
    assert_eq!(err.message, bridge::HOST_EXITED);

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("muse-acp-dead-host-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let fake = dir.join("dead-muse.sh");
        std::fs::write(
            &fake,
            "#!/bin/sh
exit 42
",
        )
        .unwrap();
        let mut perms = std::fs::metadata(&fake).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&fake, perms).unwrap();

        let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_muse-acp"))
            .arg("--muse")
            .arg(&fake)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .expect("muse-acp spawns");
        let _stdin = child.stdin.take();
        let output = tokio::time::timeout(Duration::from_secs(5), child.wait_with_output())
            .await
            .expect("adapter exits promptly when host dies")
            .expect("wait succeeds");
        let _ = std::fs::remove_file(&fake);
        let _ = std::fs::remove_dir(&dir);
        assert!(
            !output.status.success(),
            "adapter must exit non-zero when host dies"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("muse-acp: muse serve exited"),
            "stderr should report host exit, got: {stderr}"
        );
    }
}

#[tokio::test]
async fn invalid_directories_are_refused() {
    let seen = with_agent(async |cx, _| {
        initialize(&cx).await;
        let rel = cx
            .send_request(NewSessionRequest::new("relative/path"))
            .block_task()
            .await
            .expect_err("relative cwd must be refused");
        assert_eq!(rel.code, ErrorCode::InvalidParams);

        let missing = std::env::temp_dir().join("muse-acp-does-not-exist-99999999");
        let bad_cwd = cx
            .send_request(NewSessionRequest::new(&missing))
            .block_task()
            .await
            .expect_err("non-existent cwd must be refused");
        assert_eq!(bad_cwd.code, ErrorCode::InvalidParams);

        let bad_extra = cx
            .send_request(
                NewSessionRequest::new(std::env::temp_dir()).additional_directories(vec![missing]),
            )
            .block_task()
            .await
            .expect_err("non-existent additional directory must be refused");
        assert_eq!(bad_extra.code, ErrorCode::InvalidParams);
        Ok(())
    })
    .await;
    assert!(
        seen.asked("session/start").is_empty(),
        "invalid directories must never reach Muse"
    );
}

#[tokio::test]
async fn ephemeral_host_reports_allow_all_and_refuses_tightening() {
    let config = FakeConfig {
        ephemeral: true,
        ..FakeConfig::default()
    };
    let seen = with_agent_config(config, async |cx, _| {
        initialize(&cx).await;
        let session = cx
            .send_request(NewSessionRequest::new(std::env::temp_dir()))
            .block_task()
            .await?;
        assert_eq!(
            session.modes.as_ref().unwrap().current_mode_id.0.as_ref(),
            "allowAll",
            "ephemeral host with :unrestricted must report allowAll, never a stricter mode"
        );
        let err = cx
            .send_request(SetSessionModeRequest::new(
                session.session_id.clone(),
                "onRequest",
            ))
            .block_task()
            .await
            .expect_err("tightening on an ephemeral host must be refused");
        assert_eq!(err.code, ErrorCode::InvalidParams);
        let msg = format!("{} {:?}", err.message, err.data);
        assert!(
            msg.to_lowercase().contains("ephemeral"),
            "refusal should explain why, got: {msg}"
        );
        // Staying in allowAll is still allowed.
        cx.send_request(SetSessionModeRequest::new(session.session_id, "allowAll"))
            .block_task()
            .await?;
        Ok(())
    })
    .await;
    assert!(seen.asked("session/setPermissionProfile").is_empty());
}

#[tokio::test]
async fn permission_profile_changed_retightens_or_reports_true_mode() {
    // Case 1: profile widens to :unrestricted while mode is onRequest -> adapter re-tightens to :ask-me.
    let seen = with_agent(async |cx, _| {
        let session = open(&cx).await;
        let answer = cx
            .send_request(prompt(&session, "widen-profile"))
            .block_task()
            .await?;
        assert_eq!(answer.stop_reason, StopReason::EndTurn);
        tokio::time::sleep(Duration::from_millis(50)).await;
        Ok(())
    })
    .await;
    let prof_sets = seen.asked("session/setPermissionProfile");
    assert_eq!(prof_sets.len(), 1, "must re-tighten after profile widened");
    assert_eq!(prof_sets[0]["profileId"], ":ask-me");
    let mode_updates: Vec<_> = seen
        .updates
        .lock()
        .unwrap()
        .iter()
        .filter_map(|u| match u {
            SessionUpdate::CurrentModeUpdate(m) => Some(m.current_mode_id.0.to_string()),
            _ => None,
        })
        .collect();
    assert!(
        mode_updates.is_empty(),
        "re-tightening succeeded so mode should not fall back to allowAll: {mode_updates:?}"
    );

    // Case 2: re-tightening fails -> client is notified of true mode allowAll.
    let config = FakeConfig {
        set_profile_error: Some((
            -32603,
            "policyDenied".to_string(),
            "locked by policy".to_string(),
        )),
        ..FakeConfig::default()
    };
    let seen = with_agent_config(config, async |cx, _| {
        let session = open(&cx).await;
        cx.send_request(prompt(&session, "widen-profile"))
            .block_task()
            .await?;
        tokio::time::sleep(Duration::from_millis(100)).await;
        Ok(())
    })
    .await;
    let mode_updates: Vec<_> = seen
        .updates
        .lock()
        .unwrap()
        .iter()
        .filter_map(|u| match u {
            SessionUpdate::CurrentModeUpdate(m) => Some(m.current_mode_id.0.to_string()),
            _ => None,
        })
        .collect();
    assert!(
        mode_updates.iter().any(|m| m == "allowAll"),
        "failed re-tighten must notify client of allowAll, got {mode_updates:?}"
    );
}

#[tokio::test]
async fn tightening_away_from_allow_all_fails_without_changing_mode_or_approval() {
    // Case 1: host declines experimentalApi -> tightening from allowAll must fail.
    let config = FakeConfig {
        experimental_api: false,
        ..FakeConfig::default()
    };
    let seen = with_agent_config(config, async |cx, _| {
        let session = open(&cx).await;
        cx.send_request(SetSessionModeRequest::new(session.clone(), "allowAll"))
            .block_task()
            .await?;
        let err = cx
            .send_request(SetSessionModeRequest::new(session, "onRequest"))
            .block_task()
            .await
            .expect_err("tightening without experimentalApi must fail");
        assert_eq!(err.code, ErrorCode::InternalError);
        Ok(())
    })
    .await;
    assert_eq!(
        seen.asked("session/setApprovalMode").len(),
        1,
        "setApprovalMode must not be sent when tightening fails"
    );

    // Case 2: setPermissionProfile returns methodNotFound -> tightening must fail before setApprovalMode.
    let config = FakeConfig {
        set_profile_error: Some((
            -32601,
            "methodNotFound".to_string(),
            "not found".to_string(),
        )),
        ..FakeConfig::default()
    };
    let seen = with_agent_config(config, async |cx, _| {
        let session = open(&cx).await;
        cx.send_request(SetSessionModeRequest::new(session.clone(), "allowAll"))
            .block_task()
            .await?;
        let err = cx
            .send_request(SetSessionModeRequest::new(session, "promptUnmatched"))
            .block_task()
            .await
            .expect_err("methodNotFound on setPermissionProfile must fail tightening");
        assert_eq!(err.code, ErrorCode::InternalError);
        Ok(())
    })
    .await;
    let approval_calls = seen.asked("session/setApprovalMode");
    assert_eq!(
        approval_calls.len(),
        1,
        "only the allowAll call should have reached setApprovalMode; tightening must set profile first"
    );
    assert_eq!(approval_calls[0]["mode"], "allowAll");
}

#[tokio::test(start_paused = true)]
async fn cancel_targets_queued_prompt_not_running_wake_turn() {
    // B1: When a wake turn is running and a prompt is queued behind it,
    // cancel must aim at the prompt's own waiter (never the wake turn) and
    // end the prompt within 10s even if Muse ignores the interrupt.
    let config = FakeConfig {
        ignore_interrupt: true,
        ..FakeConfig::default()
    };
    let seen = with_agent_config(config, async |cx, seen| {
        let session = open(&cx).await;
        cx.send_request(prompt(&session, "start-wake"))
            .block_task()
            .await?;
        let waiting = cx.send_request(prompt(&session, "queued-behind-wake"));
        for _ in 0..200 {
            if seen.asked("turn/start").len() >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cx.send_notification(CancelNotification::new(session))?;
        let answer = waiting.block_task().await?;
        assert_eq!(answer.stop_reason, StopReason::Cancelled);
        Ok(())
    })
    .await;
    let queued_cmd = seen.asked("turn/start")[1]["commandId"].clone();
    let interrupts = seen.asked("turn/interrupt");
    assert_eq!(interrupts.len(), 1);
    assert_eq!(interrupts[0]["turnId"], queued_cmd);
    assert_ne!(interrupts[0]["turnId"], "wake-1");
}

#[tokio::test]
async fn cancel_before_turn_start_ack_skips_retry_or_interrupts_on_ack() {
    // B2 part 1: cancel during idle-session resume must skip the retried turn/start.
    let config = FakeConfig {
        slow_resume: true,
        ..FakeConfig::default()
    };
    let seen = with_agent_config(config, async |cx, seen| {
        let session = open(&cx).await;
        let waiting = cx.send_request(prompt(&session, "after a nap"));
        for _ in 0..200 {
            if !seen.asked("session/resume").is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cx.send_notification(CancelNotification::new(session))?;
        let answer = waiting.block_task().await?;
        assert_eq!(answer.stop_reason, StopReason::Cancelled);
        Ok(())
    })
    .await;
    assert_eq!(
        seen.asked("turn/start").len(),
        1,
        "must not send a retried turn/start after cancel during resume"
    );

    // B2 part 2: cancel while turn/start is in flight must interrupt the returned turnId at once.
    let config = FakeConfig {
        slow_turn_start: true,
        ..FakeConfig::default()
    };
    let seen = with_agent_config(config, async |cx, seen| {
        let session = open(&cx).await;
        let waiting = cx.send_request(prompt(&session, "wait"));
        for _ in 0..200 {
            if !seen.asked("turn/start").is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cx.send_notification(CancelNotification::new(session))?;
        let answer = waiting.block_task().await?;
        assert_eq!(answer.stop_reason, StopReason::Cancelled);
        Ok(())
    })
    .await;
    assert!(
        seen.asked("turn/interrupt")
            .iter()
            .any(|p| p["turnId"] == "late-ack-turn"),
        "expected turn/interrupt for late-ack-turn, got {:?}",
        seen.asked("turn/interrupt")
    );
}

#[tokio::test]
async fn slow_handler_does_not_block_cancel() {
    // B3: a hung set_mode request must not block a cancel notification on the dispatch loop.
    let config = FakeConfig {
        hang_set_approval_mode: true,
        ..FakeConfig::default()
    };
    with_agent_config(config, async |cx, seen| {
        let session = open(&cx).await;
        let waiting = cx.send_request(prompt(&session, "wait"));
        seen.until_said("working").await;

        // Fire a set_mode that hangs forever (15s timeout) without awaiting it.
        let _hung = cx.send_request(SetSessionModeRequest::new(session.clone(), "allowAll"));
        for _ in 0..200 {
            if !seen.asked("session/setApprovalMode").is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // Cancel must still go through immediately while set_mode is blocked.
        cx.send_notification(CancelNotification::new(session))?;
        let answer = tokio::time::timeout(Duration::from_secs(2), waiting.block_task())
            .await
            .expect("cancel must not wait behind a slow handler")?;
        assert_eq!(answer.stop_reason, StopReason::Cancelled);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn cancel_immediately_after_prompt_is_never_lost() {
    // B4: PromptRequest followed immediately by CancelNotification on the next frame.
    with_agent(async |cx, _| {
        let session = open(&cx).await;
        let waiting = cx.send_request(prompt(&session, "wait"));
        cx.send_notification(CancelNotification::new(session))?;
        let answer = tokio::time::timeout(Duration::from_secs(2), waiting.block_task())
            .await
            .expect("immediate cancel must not be lost")?;
        assert_eq!(answer.stop_reason, StopReason::Cancelled);
        Ok(())
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn timed_out_turn_start_admitted_late_is_interrupted_and_suppressed() {
    // B5: If turn/start times out and Muse admits the turn late, the adapter
    // interrupts it and suppresses both its output and any wake-turn marker.
    let seen = with_agent(async |cx, _| {
        let session = open(&cx).await;
        let err = cx
            .send_request(prompt(&session, "late-admit"))
            .block_task()
            .await
            .expect_err("unanswered turn/start must time out");
        assert!(
            err.message.contains("turn/start") && err.message.contains("30s"),
            "unexpected error: {}",
            err.message
        );
        // Allow the spawned interrupt and late turn notifications to drain.
        tokio::time::sleep(Duration::from_millis(50)).await;
        Ok(())
    })
    .await;
    assert!(
        seen.texts().is_empty(),
        "late-admitted turn must not stream text: {:?}",
        seen.texts()
    );
    let wake_markers = seen
        .updates
        .lock()
        .unwrap()
        .iter()
        .filter(|u| matches!(u, SessionUpdate::UsageUpdate(u) if u.meta.as_ref().is_some_and(|m| m.contains_key(bridge::TURN_META_KEY))))
        .count();
    assert_eq!(
        wake_markers, 0,
        "late-admitted turn must not emit a wake-turn marker"
    );
    let interrupts = seen.asked("turn/interrupt");
    assert!(
        interrupts.iter().any(|p| p["turnId"] == "late-turn"),
        "must interrupt late-admitted turnId, got: {interrupts:?}"
    );
}

#[tokio::test]
async fn approval_reissued_right_after_session_resume_is_presented_and_decided() {
    // C1: approvals sent right after session/resume (while adopt awaits model/list)
    // must reach the client and be decided rather than silently dropped.
    let config = FakeConfig {
        reissue_approval_on_resume: true,
        ..FakeConfig::default()
    };
    let seen = with_agent_config(config, async |cx, seen| {
        initialize(&cx).await;
        cx.send_request(ResumeSessionRequest::new(
            STORED_SESSION_ID,
            std::env::temp_dir(),
        ))
        .block_task()
        .await?;
        for _ in 0..100 {
            if !seen.asked("approval/decide").is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(())
    })
    .await;
    assert_eq!(seen.permissions.lock().unwrap().len(), 1);
    let decisions = seen.asked("approval/decide");
    assert_eq!(decisions.len(), 1);
    assert_eq!(decisions[0]["approvalId"], "ap-resume");
    assert_eq!(decisions[0]["choiceId"], "allow-once");
}

#[tokio::test]
async fn workspace_roots_survive_rejected_and_failed_first_prompts() {
    // C2: roots_pending must stay set until turn/start actually succeeds.
    let seen = with_agent(async |cx, _| {
        initialize(&cx).await;
        cx.send_request(ResumeSessionRequest::new(
            STORED_SESSION_ID,
            std::env::temp_dir(),
        ))
        .block_task()
        .await?;

        // 1. Prompt rejected locally by image validation.
        let big = "A".repeat(5 * 1024 * 1024 + 1);
        let _ = cx
            .send_request(PromptRequest::new(
                STORED_SESSION_ID,
                vec![ContentBlock::Image(ImageContent::new(big, "image/png"))],
            ))
            .block_task()
            .await
            .expect_err("oversized image must fail");

        // 2. Prompt whose turn/start fails on Muse.
        let _ = cx
            .send_request(prompt(STORED_SESSION_ID, "fail-start"))
            .block_task()
            .await
            .expect_err("fail-start must fail");

        // 3. Succeeding prompt must still carry workspaceRoots.
        let answer = cx
            .send_request(prompt(STORED_SESSION_ID, "hello"))
            .block_task()
            .await?;
        assert_eq!(answer.stop_reason, StopReason::EndTurn);

        // 4. Subsequent prompt after success no longer re-sends workspaceRoots.
        let answer = cx
            .send_request(prompt(STORED_SESSION_ID, "hello"))
            .block_task()
            .await?;
        assert_eq!(answer.stop_reason, StopReason::EndTurn);
        Ok(())
    })
    .await;
    let starts = seen.asked("turn/start");
    assert_eq!(starts.len(), 3);
    assert!(starts[0].get("workspaceRoots").is_some());
    assert!(
        starts[1].get("workspaceRoots").is_some(),
        "succeeding turn/start after failed first prompt must still carry workspaceRoots"
    );
    assert!(
        starts[2].get("workspaceRoots").is_none(),
        "turn/start after a successful turn should no longer re-send workspaceRoots"
    );
}

#[tokio::test]
async fn load_replays_snapshot_history_under_auto_mode() {
    // C3: history: "auto" may return a ViewSnapshot with items under /history/snapshot/state/items.
    let config = FakeConfig {
        snapshot_history: true,
        ..FakeConfig::default()
    };
    let seen = with_agent_config(config, async |cx, _| {
        initialize(&cx).await;
        cx.send_request(LoadSessionRequest::new(
            STORED_SESSION_ID,
            std::env::temp_dir(),
        ))
        .block_task()
        .await?;
        Ok(())
    })
    .await;
    assert_eq!(seen.asked("session/resume")[0]["history"], "auto");
    assert_eq!(
        seen.texts(),
        vec![
            ("user".to_string(), "earlier question".to_string()),
            ("agent".to_string(), "earlier answer".to_string()),
        ]
    );
}

#[tokio::test]
async fn set_mode_and_set_config_reject_unknown_session_before_muse() {
    // C5: client session_id must be validated locally before calling Muse.
    let seen = with_agent(async |cx, _| {
        initialize(&cx).await;
        let err = cx
            .send_request(SetSessionModeRequest::new(MISSING_SESSION_ID, "allowAll"))
            .block_task()
            .await
            .expect_err("unknown session on set_mode must fail");
        assert_eq!(err.code, ErrorCode::InvalidParams);

        let err = cx
            .send_request(SetSessionConfigOptionRequest::new(
                MISSING_SESSION_ID,
                "reasoning_effort",
                "high",
            ))
            .block_task()
            .await
            .expect_err("unknown session on effort must fail");
        assert_eq!(err.code, ErrorCode::InvalidParams);

        let err = cx
            .send_request(SetSessionConfigOptionRequest::new(
                MISSING_SESSION_ID,
                "model",
                "wonder",
            ))
            .block_task()
            .await
            .expect_err("unknown session on model must fail");
        assert_eq!(err.code, ErrorCode::InvalidParams);
        Ok(())
    })
    .await;
    assert!(seen.asked("session/setApprovalMode").is_empty());
    assert!(seen.asked("session/setReasoningEffort").is_empty());
    assert!(seen.asked("session/setModel").is_empty());
}

#[tokio::test]
async fn load_or_resume_while_prompt_is_running_is_refused_without_killing_prompt() {
    // C8: a second session/load or session/resume while a prompt is in flight
    // must be refused cleanly, leaving the running prompt intact.
    with_agent(async |cx, seen| {
        let session = open(&cx).await;
        let waiting = cx.send_request(prompt(&session, "wait"));
        seen.until_said("working").await;

        let load_err = cx
            .send_request(LoadSessionRequest::new(
                session.clone(),
                std::env::temp_dir(),
            ))
            .block_task()
            .await
            .expect_err("session/load while prompt is running must be refused");
        assert_eq!(load_err.code, ErrorCode::InvalidParams);

        let resume_err = cx
            .send_request(ResumeSessionRequest::new(
                session.clone(),
                std::env::temp_dir(),
            ))
            .block_task()
            .await
            .expect_err("session/resume while prompt is running must be refused");
        assert_eq!(resume_err.code, ErrorCode::InvalidParams);

        // The original prompt must still finish cleanly instead of "muse serve has exited".
        cx.send_notification(CancelNotification::new(session))?;
        let answer = waiting.block_task().await?;
        assert_eq!(answer.stop_reason, StopReason::Cancelled);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn rekey_handles_server_assigned_turn_id_for_streaming_usage_and_cancel() {
    // E3: when Muse answers turn/start with turnId != commandId, streaming,
    // token usage, completion, and cancel must all follow the server turnId.
    let config = FakeConfig {
        distinct_turn_id: true,
        ..FakeConfig::default()
    };
    let seen = with_agent_config(config, async |cx, seen| {
        let session = open(&cx).await;
        let answer = cx
            .send_request(prompt(&session, "hello"))
            .block_task()
            .await?;
        assert_eq!(answer.stop_reason, StopReason::EndTurn);
        let usage = answer.usage.expect("usage must survive rekey");
        assert_eq!(usage.input_tokens, 12);
        assert_eq!(usage.output_tokens, 3);

        // Now start a running turn with turnId != commandId and cancel it.
        let waiting = cx.send_request(prompt(&session, "wait"));
        seen.until_said("working").await;
        cx.send_notification(CancelNotification::new(session))?;
        let cancelled = waiting.block_task().await?;
        assert_eq!(cancelled.stop_reason, StopReason::Cancelled);
        Ok(())
    })
    .await;
    let starts = seen.asked("turn/start");
    assert_eq!(starts.len(), 2);
    assert_ne!(starts[1]["commandId"], "srv-turn-2");
    let interrupts = seen.asked("turn/interrupt");
    assert_eq!(interrupts.len(), 1);
    assert_eq!(
        interrupts[0]["turnId"], "srv-turn-2",
        "cancel must interrupt the rekeyed server turnId, not commandId"
    );
}

/// A Muse host with just enough behaviour for the tests above.
async fn fake_muse(
    io: DuplexStream,
    asked: Arc<Mutex<Vec<(String, Value)>>>,
    replies: Arc<Mutex<Vec<Value>>>,
    config: FakeConfig,
) {
    let (read, mut write) = tokio::io::split(io);
    let mut lines = BufReader::new(read).lines();
    let mut running: Option<String> = None;
    let mut unloaded = false;
    let mut late_admit_cmd: Option<(String, String)> = None;
    let mut turn_seq: u64 = 0;
    while let Ok(Some(line)) = lines.next_line().await {
        let message: Value = serde_json::from_str(&line).unwrap();
        let Some(method) = message["method"].as_str() else {
            replies.lock().unwrap().push(message);
            continue;
        };
        let params = message["params"].clone();
        asked
            .lock()
            .unwrap()
            .push((method.to_string(), params.clone()));
        let id = message["id"].clone();
        let session = params["sessionId"]
            .as_str()
            .unwrap_or(TEST_SESSION_ID)
            .to_string();
        match method {
            "initialize" => {
                let name = params["clientInfo"]["name"].as_str().unwrap();
                assert!(
                    name.chars()
                        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_'),
                    "muse serve refuses a clientInfo.name like {name:?}"
                );
                assert_eq!(params["capabilities"]["experimentalApi"], true);
                answer(
                    &mut write,
                    &id,
                    json!({
                        "serverInfo": {"name": "muse", "version": config.muse_version},
                        "schema": {
                            "version": config.schema_version,
                            "fingerprint": bridge::TESTED_FINGERPRINT,
                            "experimentalFingerprint": bridge::TESTED_EXPERIMENTAL_FINGERPRINT,
                            "compatibilityEpoch": config.compatibility_epoch,
                        },
                        "grantedCapabilities": ["sessionMcp"],
                        "experimentalApi": config.experimental_api,
                        "sessionDurability": if config.ephemeral { "ephemeral" } else { "durable" },
                    }),
                )
                .await
            }
            "session/start" => {
                if config.silent_session_start {
                    continue;
                }
                let mut sess = session_object(TEST_SESSION_ID);
                if config.omit_session_id {
                    sess.as_object_mut().unwrap().remove("sessionId");
                }
                if config.null_model_id {
                    sess["modelId"] = Value::Null;
                }
                if config.ephemeral {
                    if params.get("permissionProfile").is_some() {
                        let error = json!({
                            "code": -32602,
                            "message": "ephemeral host cannot take permissionProfile",
                            "data": {"kind": "permission_profile_ephemeral_fixed"}
                        });
                        line_out(
                            &mut write,
                            json!({"jsonrpc": "2.0", "id": id, "error": error}),
                        )
                        .await;
                        continue;
                    }
                    sess["permissionState"] = json!({
                        "profileId": ":unrestricted",
                        "reviewerAttached": false,
                        "reviewerAuthority": "none",
                        "axes": {"filesystem": "workspaceWrite", "network": "disabled", "approval": "allowAll", "reviewer": "none"}
                    });
                } else if let Some(profile) =
                    params.get("permissionProfile").and_then(Value::as_str)
                {
                    let axis = if profile == ":unrestricted" {
                        "allowAll"
                    } else {
                        "onRequest"
                    };
                    sess["permissionState"] = json!({
                        "profileId": profile,
                        "reviewerAttached": false,
                        "reviewerAuthority": "none",
                        "axes": {"filesystem": "workspaceWrite", "network": "disabled", "approval": axis, "reviewer": "none"}
                    });
                }
                answer(&mut write, &id, json!({"session": sess, "viewCursor": ""})).await
            }
            "session/resume" => {
                if config.slow_resume {
                    tokio::time::sleep(Duration::from_millis(80)).await;
                }
                if session == MISSING_SESSION_ID {
                    let error = json!({
                        "code": -32020,
                        "message": "session not found",
                        "data": {"kind": "sessionNotFound"}
                    });
                    line_out(
                        &mut write,
                        json!({"jsonrpc": "2.0", "id": id, "error": error}),
                    )
                    .await;
                    continue;
                }
                let items = json!([
                    {"itemId": "u-1", "kind": "userMessage", "status": "completed", "text": "earlier question"},
                    {"itemId": "m-1", "kind": "agentMessage", "status": "completed", "text": "earlier answer"},
                    {"itemId": "r-1", "kind": "reminderChild", "status": "completed"}
                ]);
                let history = if config.snapshot_history {
                    json!({
                        "mode": "snapshot",
                        "items": null,
                        "snapshot": {
                            "schemaVersion": 1,
                            "viewCursor": "1",
                            "state": { "items": items }
                        }
                    })
                } else {
                    json!({"mode": "inline", "snapshot": null, "items": items})
                };
                let result = json!({"session": session_object(&session), "history": history, "pendingRequests": [], "viewCursor": ""});
                answer(&mut write, &id, result).await;
                if config.reissue_approval_on_resume {
                    let approval = json!({"jsonrpc": "2.0", "id": 905, "method": "approval/request", "params": {
                        "sessionId": session, "approvalId": "ap-resume", "itemId": "t-r", "toolName": "shell", "turnId": "t-resumed",
                        "subject": {"kind": "shell", "command": "echo resumed"},
                        "currentRequirementId": {"approvalId": "ap-resume", "sourceIndex": 0},
                        "availableChoices": [
                            {"choiceId": "allow-once", "label": "Allow once", "decision": "approved", "scope": "once"},
                            {"choiceId": "deny", "label": "Deny", "decision": "denied", "scope": "once"}
                        ]
                    }});
                    line_out(&mut write, approval).await;
                }
            }
            "session/list" => {
                let body = config
                    .listed_sessions
                    .clone()
                    .unwrap_or_else(|| json!({"sessions": [], "nextCursor": null}));
                answer(&mut write, &id, body).await;
            }
            "account/read" => {
                if let Some(account) = &config.account {
                    let body = account.lock().unwrap().clone();
                    answer(&mut write, &id, body).await;
                } else {
                    let error = json!({"code": -32601, "message": "method not found"});
                    line_out(
                        &mut write,
                        json!({"jsonrpc": "2.0", "id": id, "error": error}),
                    )
                    .await;
                }
            }
            "model/list" => {
                if config.reissue_approval_on_resume {
                    tokio::time::sleep(Duration::from_millis(40)).await;
                }
                if config
                    .empty_models
                    .load(std::sync::atomic::Ordering::Relaxed)
                {
                    answer(&mut write, &id, json!({"providerId": "meta", "profileId": null, "source": "providerCatalog", "models": []})).await;
                    continue;
                }
                let models = json!({"providerId": "meta", "profileId": null, "source": "providerCatalog", "models": [
                    {"modelId": "wonder", "displayLabel": "Wonder", "providerId": "meta", "isActive": true, "isDefault": true,
                     "variants": ["low", "high", "max"], "defaultReasoningEffort": "high"},
                    {"modelId": "spark", "displayLabel": "Spark", "providerId": "meta", "isActive": false, "isDefault": false,
                     "variants": ["low", "max"], "defaultReasoningEffort": "max"}
                ]});
                answer(&mut write, &id, models).await
            }
            "turn/start" if params["input"][0]["text"] == "after a nap" && !unloaded => {
                // Muse unloaded the idle session; the conversation is on disk.
                unloaded = true;
                let error = json!({"code": -32010, "message": "session is not loaded", "data": {"kind": "sessionNotLoaded"}});
                line_out(
                    &mut write,
                    json!({"jsonrpc": "2.0", "id": id, "error": error}),
                )
                .await;
            }
            "turn/start" => {
                let cmd = params["commandId"].as_str().unwrap().to_string();
                let prompt_text = params["input"][0]["text"].as_str().unwrap_or_default();
                if prompt_text == "fail-start" {
                    let error = json!({"code": -32603, "message": "temporary start failure", "data": {"kind": "internal"}});
                    line_out(
                        &mut write,
                        json!({"jsonrpc": "2.0", "id": id, "error": error}),
                    )
                    .await;
                    continue;
                }
                if prompt_text == "late-admit" {
                    // Never answer turn/start so it times out; emit late turn/started once interrupted.
                    late_admit_cmd = Some((session.clone(), cmd));
                    continue;
                }
                if config.slow_turn_start {
                    tokio::time::sleep(Duration::from_millis(80)).await;
                }
                let turn = if config.slow_turn_start {
                    "late-ack-turn".to_string()
                } else if config.distinct_turn_id {
                    turn_seq += 1;
                    format!("srv-turn-{turn_seq}")
                } else {
                    cmd.clone()
                };
                let accepted = json!({"commandId": cmd, "status": "accepted", "turnId": turn, "startedNewTurn": true, "disposition": "started"});
                answer(&mut write, &id, accepted).await;
                if prompt_text == "early-cancel"
                    || prompt_text == "early-steer"
                    || prompt_text == "queued-behind-wake"
                {
                    running = Some(turn);
                    continue;
                }
                notify(
                    &mut write,
                    "turn/started",
                    json!({"sessionId": session, "turnId": turn}),
                )
                .await;
                match prompt_text {
                    "hello" => {
                        item(&mut write, &session, "item/started", json!({"itemId": "r-1", "kind": "reasoning", "status": "inProgress", "summary": []})).await;
                        delta(&mut write, &session, "r-1", "summary.0", "Greeting.").await;
                        item(&mut write, &session, "item/completed", json!({"itemId": "r-1", "kind": "reasoning", "status": "completed", "summary": ["Greeting."]})).await;
                        item(&mut write, &session, "item/started", json!({"itemId": "m-1", "kind": "agentMessage", "status": "inProgress", "text": ""})).await;
                        delta(&mut write, &session, "m-1", "text", "echo: ").await;
                        let usage = json!({"sessionId": session, "turnId": turn, "usage": {"inputTokens": 12, "outputTokens": 3, "cachedTokens": 0, "reasoningTokens": 0}});
                        notify(&mut write, "session/tokenUsage", usage).await;
                        item(&mut write, &session, "item/completed", json!({"itemId": "m-1", "kind": "agentMessage", "status": "completed", "text": "echo: hello"})).await;
                        complete(
                            &mut write,
                            &session,
                            &turn,
                            json!({"terminal": "completed"}),
                        )
                        .await;
                    }
                    "tool" => {
                        let call = json!({"itemId": "t-1", "kind": "toolCall", "status": "inProgress", "tool": "shell", "args": "{\"command\":\"ls -1\"}"});
                        item(&mut write, &session, "item/started", call).await;
                        let approval = json!({"jsonrpc": "2.0", "id": 900, "method": "approval/request", "params": {
                            "sessionId": session, "approvalId": "ap-1", "itemId": "t-1", "toolName": "shell", "turnId": turn,
                            "subject": {"kind": "shell", "command": "ls -1"},
                            "currentRequirementId": {"approvalId": "ap-1", "sourceIndex": 0},
                            "availableChoices": [
                                {"choiceId": "allow-once", "label": "Allow once", "decision": "approved", "scope": "once"},
                                {"choiceId": "deny", "label": "Deny", "decision": "denied", "scope": "once"}
                            ]
                        }});
                        line_out(&mut write, approval).await;
                        running = Some(turn);
                    }
                    "wait" => {
                        item(&mut write, &session, "item/completed", json!({"itemId": "m-w", "kind": "agentMessage", "status": "completed", "text": "working"})).await;
                        running = Some(turn);
                    }
                    "after a nap" => {
                        item(&mut write, &session, "item/completed", json!({"itemId": "m-n", "kind": "agentMessage", "status": "completed", "text": "awake"})).await;
                        complete(
                            &mut write,
                            &session,
                            &turn,
                            json!({"terminal": "completed"}),
                        )
                        .await;
                    }
                    "login" => {
                        let error = json!({"kind": "authRequired", "message": "Run `muse login`.", "retryable": false});
                        complete(
                            &mut write,
                            &session,
                            &turn,
                            json!({"terminal": "failed", "error": error}),
                        )
                        .await;
                    }
                    "widen-profile" => {
                        notify(
                            &mut write,
                            "session/permissionProfileChanged",
                            json!({
                                "sessionId": session,
                                "profileId": ":unrestricted",
                                "source": "livePicker",
                                "commandId": null,
                                "clientName": null,
                                "sourceRange": {"from": 1, "to": 1},
                                "viewCursor": "2"
                            }),
                        )
                        .await;
                        complete(
                            &mut write,
                            &session,
                            &turn,
                            json!({"terminal": "completed"}),
                        )
                        .await;
                    }
                    "start-wake" => {
                        complete(
                            &mut write,
                            &session,
                            &turn,
                            json!({"terminal": "completed"}),
                        )
                        .await;
                        notify(
                            &mut write,
                            "turn/started",
                            json!({"sessionId": session, "turnId": "wake-1", "commandId": "wake-1"}),
                        )
                        .await;
                    }
                    "wake" => {
                        complete(
                            &mut write,
                            &session,
                            &turn,
                            json!({"terminal": "completed"}),
                        )
                        .await;
                        notify(
                            &mut write,
                            "turn/started",
                            json!({"sessionId": session, "turnId": "wake-1"}),
                        )
                        .await;
                        item(
                            &mut write,
                            &session,
                            "item/completed",
                            json!({
                                "itemId": "m-wake",
                                "kind": "agentMessage",
                                "status": "completed",
                                "messagePhase": "commentary",
                                "text": "background note"
                            }),
                        )
                        .await;
                        complete(
                            &mut write,
                            &session,
                            "wake-1",
                            json!({"terminal": "completed"}),
                        )
                        .await;
                    }
                    "login-text" => {
                        let error = json!({"kind": "providerError", "message": "Not logged in. Run `muse login` first."});
                        complete(
                            &mut write,
                            &session,
                            &turn,
                            json!({"terminal": "failed", "error": error}),
                        )
                        .await;
                    }
                    "quota" => {
                        let message = "API error 429: Subscription quota exhausted. Your usage window resets at 2026-10-13T19:32:31Z. (rate_limit_error)";
                        let error =
                            json!({"kind": "modelError", "message": message, "retryable": true});
                        complete(
                            &mut write,
                            &session,
                            &turn,
                            json!({"terminal": "failed", "error": error}),
                        )
                        .await;
                    }
                    "non-utf8" => {
                        item(&mut write, &session, "item/started", json!({"itemId": "m-u", "kind": "agentMessage", "status": "inProgress", "text": ""})).await;
                        let mut raw = format!(
                            "{{\"jsonrpc\":\"2.0\",\"method\":\"item/delta\",\"params\":{{\"sessionId\":\"{session}\",\"itemId\":\"m-u\",\"field\":\"text\",\"delta\":\"ok "
                        )
                        .into_bytes();
                        raw.push(0xff);
                        raw.extend_from_slice(b" end\"}}\n");
                        write.write_all(&raw).await.unwrap();
                        complete(
                            &mut write,
                            &session,
                            &turn,
                            json!({"terminal": "completed"}),
                        )
                        .await;
                    }
                    "user-input" => {
                        let req = json!({
                            "jsonrpc": "2.0",
                            "id": 902,
                            "method": "userInput/request",
                            "params": {
                                "sessionId": session,
                                "userInputId": "ui-1",
                                "turnId": turn,
                                "itemId": "t-ui",
                                "toolCallId": "tc-ui",
                                "toolName": "ask_user",
                                "questions": [],
                                "viewCursor": ""
                            }
                        });
                        line_out(&mut write, req).await;
                        running = Some(turn);
                    }
                    "unknown-request" => {
                        let req = json!({
                            "jsonrpc": "2.0",
                            "id": 901,
                            "method": "future/unknownRequest",
                            "params": {"sessionId": session}
                        });
                        line_out(&mut write, req).await;
                        complete(
                            &mut write,
                            &session,
                            &turn,
                            json!({"terminal": "completed"}),
                        )
                        .await;
                    }
                    "plan" => {
                        notify(
                            &mut write,
                            "session/contextUsage",
                            json!({"sessionId": session, "windowTokens": 1_007_997, "usedTokens": 42, "pressure": "normal"}),
                        )
                        .await;
                        notify(
                            &mut write,
                            "usage/changed",
                            json!({
                                "observedAtMs": 1_791_000_000_000_i64,
                                "tier": "pro",
                                "window": {"usedPercent": 12, "resetsAtMs": 1_791_018_000_000_i64, "windowDurationMins": 300},
                                "weekly": {"usedPercent": 3, "resetsAtMs": 1_791_600_000_000_i64}
                            }),
                        )
                        .await;
                        complete(
                            &mut write,
                            &session,
                            &turn,
                            json!({"terminal": "completed"}),
                        )
                        .await;
                    }
                    other => panic!("no scenario for {other:?}"),
                }
            }
            "approval/decide" => {
                answer(
                    &mut write,
                    &id,
                    json!({"commandId": params["commandId"], "status": "accepted"}),
                )
                .await;
                let Some(turn) = running.take() else {
                    continue;
                };
                let status = if params["choiceId"] == "allow-once" {
                    "completed"
                } else {
                    "rejected"
                };
                let call = json!({"itemId": "t-1", "kind": "toolCall", "status": status, "tool": "shell", "visibleOutput": "a.txt\nb.txt"});
                item(&mut write, &session, "item/completed", call).await;
                complete(
                    &mut write,
                    &session,
                    &turn,
                    json!({"terminal": "completed"}),
                )
                .await;
            }
            "turn/interrupt" => {
                answer(
                    &mut write,
                    &id,
                    json!({"commandId": params["commandId"], "status": "accepted"}),
                )
                .await;
                if let Some((late_session, late_cmd)) = late_admit_cmd.take() {
                    notify(
                        &mut write,
                        "turn/started",
                        json!({"sessionId": late_session, "commandId": late_cmd, "turnId": "late-turn"}),
                    )
                    .await;
                    item(
                        &mut write,
                        &late_session,
                        "item/completed",
                        json!({"itemId": "m-late", "turnId": "late-turn", "kind": "agentMessage", "status": "completed", "text": "should not stream"}),
                    )
                    .await;
                    complete(
                        &mut write,
                        &late_session,
                        "late-turn",
                        json!({"terminal": "completed"}),
                    )
                    .await;
                    continue;
                }
                if config.ignore_interrupt {
                    continue;
                }
                let requested = params["turnId"].as_str().unwrap_or_default();
                if running.as_deref() == Some(requested)
                    && let Some(turn) = running.take()
                {
                    complete(
                        &mut write,
                        &session,
                        &turn,
                        json!({"terminal": "cancelled"}),
                    )
                    .await;
                }
            }
            "userInput/cancel" => {
                answer(
                    &mut write,
                    &id,
                    json!({"commandId": params["commandId"], "status": "accepted"}),
                )
                .await;
                if let Some(turn) = running.take() {
                    complete(
                        &mut write,
                        &session,
                        &turn,
                        json!({"terminal": "completed"}),
                    )
                    .await;
                }
            }
            "turn/steer" => {
                let turn = running.take().unwrap();
                answer(
                    &mut write,
                    &id,
                    json!({"commandId": params["commandId"], "status": "accepted", "turnId": turn}),
                )
                .await;
                let said = format!("steered: {}", params["input"][0]["text"].as_str().unwrap());
                item(&mut write, &session, "item/completed", json!({"itemId": "m-s", "kind": "agentMessage", "status": "completed", "text": said})).await;
                complete(
                    &mut write,
                    &session,
                    &turn,
                    json!({"terminal": "completed"}),
                )
                .await;
            }
            "session/setApprovalMode" => {
                if config.hang_set_approval_mode {
                    continue;
                }
                answer(
                    &mut write,
                    &id,
                    json!({"commandId": params["commandId"], "status": "accepted"}),
                )
                .await
            }
            "session/setPermissionProfile" => {
                if let Some((code, kind, msg)) = &config.set_profile_error {
                    let error = json!({
                        "code": code,
                        "message": msg,
                        "data": {"kind": kind}
                    });
                    line_out(
                        &mut write,
                        json!({"jsonrpc": "2.0", "id": id, "error": error}),
                    )
                    .await;
                    continue;
                }
                let profile = params["profileId"].as_str().unwrap_or(":ask-me");
                let axis = if profile == ":unrestricted" {
                    "allowAll"
                } else {
                    "onRequest"
                };
                answer(
                    &mut write,
                    &id,
                    json!({
                        "commandId": params["commandId"],
                        "status": "accepted",
                        "applyOutcome": "applied",
                        "permissionState": {
                            "profileId": profile,
                            "reviewerAttached": false,
                            "reviewerAuthority": "none",
                            "axes": {"filesystem": "workspaceWrite", "network": "disabled", "approval": axis, "reviewer": "none"}
                        }
                    }),
                )
                .await
            }
            "session/setModel" => {
                let model_id = params["model"]["modelId"]
                    .as_str()
                    .unwrap_or("wonder")
                    .to_string();
                notify(
                    &mut write,
                    "session/modelChanged",
                    json!({"sessionId": session, "modelId": model_id}),
                )
                .await;
                answer(
                    &mut write,
                    &id,
                    json!({"commandId": params["commandId"], "status": "accepted"}),
                )
                .await
            }
            "session/setReasoningEffort" => {
                let tier = params["reasoningEffort"].as_str().unwrap_or_default();
                let valid = [
                    "none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra",
                ];
                if !valid.contains(&tier) {
                    let error = json!({
                        "code": -32602,
                        "message": format!("unknown variant `{tier}`, expected one of `none`, `minimal`, `low`, `medium`, `high`, `xhigh`, `max`, `ultra`"),
                        "data": {"kind": "invalidParams"}
                    });
                    line_out(
                        &mut write,
                        json!({"jsonrpc": "2.0", "id": id, "error": error}),
                    )
                    .await;
                } else {
                    notify(
                        &mut write,
                        "session/reasoningEffortChanged",
                        json!({"sessionId": session, "reasoningEffort": tier, "source": "user"}),
                    )
                    .await;
                    answer(
                        &mut write,
                        &id,
                        json!({"commandId": params["commandId"], "status": "accepted"}),
                    )
                    .await;
                }
            }
            "usage/read" => {
                answer(&mut write, &id, json!({})).await;
            }
            "initialized" => {}
            other => panic!("the fake host has no answer for {other}"),
        }
    }
}

fn session_object(id: &str) -> Value {
    json!({
        "sessionId": id, "path": "", "status": "idle", "activeTurnId": null,
        "createdAt": "2026-10-13T00:00:00Z", "updatedAt": "2026-10-13T00:00:00Z",
        "workspaceRoot": "/tmp", "providerId": "meta", "modelId": "wonder", "turnCount": 0,
        "forkedFrom": null, "sideFrom": null,
        "approvalMode": {"mode": "onRequest", "source": "startup", "lastCommandId": null}
    })
}

async fn line_out(write: &mut (impl AsyncWrite + Unpin), message: Value) {
    write
        .write_all(format!("{message}\n").as_bytes())
        .await
        .unwrap();
}

async fn answer(write: &mut (impl AsyncWrite + Unpin), id: &Value, result: Value) {
    line_out(write, json!({"jsonrpc": "2.0", "id": id, "result": result})).await;
}

async fn notify(write: &mut (impl AsyncWrite + Unpin), method: &str, params: Value) {
    line_out(
        write,
        json!({"jsonrpc": "2.0", "method": method, "params": params, "emittedAtMs": 0}),
    )
    .await;
}

async fn item(write: &mut (impl AsyncWrite + Unpin), session: &str, method: &str, item: Value) {
    notify(write, method, json!({"sessionId": session, "item": item})).await;
}

async fn delta(
    write: &mut (impl AsyncWrite + Unpin),
    session: &str,
    item: &str,
    field: &str,
    text: &str,
) {
    notify(
        write,
        "item/delta",
        json!({"sessionId": session, "itemId": item, "field": field, "delta": text}),
    )
    .await;
}

async fn complete(
    write: &mut (impl AsyncWrite + Unpin),
    session: &str,
    turn: &str,
    mut how: Value,
) {
    how["sessionId"] = json!(session);
    how["turnId"] = json!(turn);
    notify(write, "turn/completed", how).await;
}

/// Runs `body` as an ACP client against `bridge::serve_with_options` and a
/// caller-supplied MSP host coroutine.
async fn with_custom_host<H, HFut, F>(options: bridge::BridgeOptions, host: H, body: F) -> Seen
where
    H: FnOnce(DuplexStream, Seen) -> HFut + Send + 'static,
    HFut: std::future::Future<Output = ()> + Send + 'static,
    F: AsyncFnOnce(
        ConnectionTo<agent_client_protocol::Agent>,
        Seen,
    ) -> Result<(), agent_client_protocol::Error>,
{
    let seen = Seen::default();
    let (client_io, agent_io) = tokio::io::duplex(1 << 16);
    let (bridge_io, host_io) = tokio::io::duplex(1 << 16);

    tokio::spawn(host(host_io, seen.clone()));
    let (bridge_read, bridge_write) = tokio::io::split(bridge_io);
    let (msp, events) = Msp::connect(bridge_read, bridge_write);
    let (agent_read, agent_write) = tokio::io::split(agent_io);
    tokio::spawn(bridge::serve_with_options(
        ByteStreams::new(agent_write.compat_write(), agent_read.compat()),
        msp,
        events,
        options,
    ));

    let (client_read, client_write) = tokio::io::split(client_io);
    let updates = seen.updates.clone();
    let permissions = seen.permissions.clone();
    let body_seen = seen.clone();
    let run = Client
        .v1()
        .on_receive_notification(
            move |notification: SessionNotification, _cx| {
                let updates = updates.clone();
                async move {
                    updates.lock().unwrap().push(notification.update);
                    Ok(())
                }
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .on_receive_request(
            move |request: RequestPermissionRequest,
                  responder: Responder<RequestPermissionResponse>,
                  _cx| {
                let permissions = permissions.clone();
                async move {
                    let allow = request
                        .options
                        .iter()
                        .find(|option| option.kind == PermissionOptionKind::AllowOnce)
                        .map(|option| option.option_id.clone());
                    permissions.lock().unwrap().push(request);
                    let outcome = match allow {
                        Some(option) => RequestPermissionOutcome::Selected(
                            SelectedPermissionOutcome::new(option),
                        ),
                        None => RequestPermissionOutcome::Cancelled,
                    };
                    responder.respond(RequestPermissionResponse::new(outcome))
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .connect_with(
            ByteStreams::new(client_write.compat_write(), client_read.compat()),
            async move |cx| body(cx, body_seen).await,
        );
    tokio::time::timeout(Duration::from_secs(120), run)
        .await
        .expect("the conversation finished in time")
        .expect("the conversation succeeded");
    seen
}

/// Answers standard handshake/setup requests (`initialize`, `initialized`,
/// `session/start`, `model/list`, `account/read`, `usage/read`) for custom-host tests.
async fn answer_standard_setup(
    write: &mut (impl AsyncWrite + Unpin),
    method: &str,
    id: &Value,
    params: &Value,
) -> bool {
    match method {
        "initialize" => {
            answer(
                write,
                id,
                json!({
                    "serverInfo": {"name": "muse", "version": bridge::TESTED_MUSE},
                    "schema": {
                        "version": 1,
                        "fingerprint": bridge::TESTED_FINGERPRINT,
                        "experimentalFingerprint": bridge::TESTED_EXPERIMENTAL_FINGERPRINT,
                        "compatibilityEpoch": 0,
                    },
                    "grantedCapabilities": ["sessionMcp"],
                    "experimentalApi": true,
                    "ephemeral": false
                }),
            )
            .await;
            true
        }
        "initialized" => true,
        "session/start" => {
            let mut s = session_object(TEST_SESSION_ID);
            if let Some(profile) = params.get("permissionProfile").and_then(Value::as_str) {
                let axis = if profile == ":unrestricted" {
                    "allowAll"
                } else {
                    "onRequest"
                };
                s["permissionState"] = json!({
                    "profileId": profile,
                    "reviewerAttached": false,
                    "reviewerAuthority": "none",
                    "axes": {"filesystem": "workspaceWrite", "network": "disabled", "approval": axis, "reviewer": "none"}
                });
            }
            answer(
                write,
                id,
                json!({"commandId": params["commandId"], "status": "accepted", "session": s}),
            )
            .await;
            true
        }
        "model/list" => {
            answer(
                write,
                id,
                json!({"providerId": "meta", "profileId": null, "source": "providerCatalog", "models": [
                    {"modelId": "wonder", "displayLabel": "Wonder", "providerId": "meta", "isActive": true, "isDefault": true,
                     "variants": ["low", "high", "max"], "defaultReasoningEffort": "high"}
                ]}),
            )
            .await;
            true
        }
        "account/read" => {
            answer(write, id, json!({"state": "loggedIn", "label": "test"})).await;
            true
        }
        "usage/read" => {
            answer(write, id, json!({})).await;
            true
        }
        _ => false,
    }
}

#[tokio::test]
async fn set_config_delivers_config_option_update_before_response() {
    // Round 2 item 1: Muse emits session/reasoningEffortChanged before answering
    // session/setReasoningEffort. The adapter must flush ConfigOptionUpdate to ACP
    // BEFORE SetSessionConfigOptionResponse so clients closing or reading right
    // after the response never miss it.
    with_custom_host(
        bridge::BridgeOptions::default(),
        |io, seen| async move {
            let (read, mut write) = tokio::io::split(io);
            let mut lines = BufReader::new(read).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let msg: Value = serde_json::from_str(&line).unwrap();
                let Some(method) = msg["method"].as_str() else {
                    continue;
                };
                let id = msg["id"].clone();
                let params = msg["params"].clone();
                seen.host.lock().unwrap().push((method.to_string(), params.clone()));
                if answer_standard_setup(&mut write, method, &id, &params).await {
                    continue;
                }
                if method == "session/setReasoningEffort" {
                    let tier = params["reasoningEffort"].as_str().unwrap();
                    // Flood several notifications right ahead of the effort change so
                    // route() has real queued work before SetSessionConfigOptionResponse.
                    for i in 0..8 {
                        notify(
                            &mut write,
                            "session/contextUsage",
                            json!({"sessionId": TEST_SESSION_ID, "usedTokens": i, "windowTokens": 1000}),
                        )
                        .await;
                    }
                    notify(
                        &mut write,
                        "session/reasoningEffortChanged",
                        json!({"sessionId": TEST_SESSION_ID, "reasoningEffort": tier, "source": "user"}),
                    )
                    .await;
                    answer(
                        &mut write,
                        &id,
                        json!({"commandId": params["commandId"], "status": "accepted"}),
                    )
                    .await;
                }
            }
        },
        async |cx, seen| {
            let session = open(&cx).await;
            let resp = cx
                .send_request(SetSessionConfigOptionRequest::new(
                    session, "effort", "high",
                ))
                .block_task()
                .await?;
            let effort = resp
                .config_options
                .iter()
                .find(|o| o.id.0.as_ref() == "effort")
                .expect("response carries effort config option");
            let SessionConfigKind::Select(sel) = &effort.kind else {
                panic!("expected select");
            };
            assert_eq!(sel.current_value.0.as_ref(), "high");

            // ConfigOptionUpdate must already have been written ahead of the response;
            // wait a tiny yield for client-side notification task scheduling, then assert.
            for _ in 0..20 {
                let saw_update = seen.updates.lock().unwrap().iter().any(|u| {
                    matches!(u, SessionUpdate::ConfigOptionUpdate(cfg) if cfg.config_options.iter().any(|o| {
                        o.id.0.as_ref() == "effort"
                            && matches!(&o.kind, SessionConfigKind::Select(s) if s.current_value.0.as_ref() == "high")
                    }))
                });
                if saw_update {
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            panic!("ConfigOptionUpdate for effort=high was not delivered before/with response");
        },
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn cancel_during_unanswered_turn_start_finishes_in_10s_and_interrupts_late_ack() {
    // Round 2 item 2a: cancelling while turn/start is unanswered (> 10s) must finish
    // Cancelled at 10s (not wait 30s or return a timeout error), and a late turn/start
    // ack after 20s must still be interrupted with the server-assigned turnId.
    let (start1_seen_tx, start1_seen_rx) = tokio::sync::oneshot::channel::<()>();
    let (start2_seen_tx, start2_seen_rx) = tokio::sync::oneshot::channel::<()>();
    let start1_seen_tx = Arc::new(Mutex::new(Some(start1_seen_tx)));
    let start2_seen_tx = Arc::new(Mutex::new(Some(start2_seen_tx)));

    let seen = with_custom_host(
        bridge::BridgeOptions::default(),
        move |io, seen| async move {
            let (read, write) = tokio::io::split(io);
            let write = Arc::new(tokio::sync::Mutex::new(write));
            let mut lines = BufReader::new(read).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let msg: Value = serde_json::from_str(&line).unwrap();
                let Some(method) = msg["method"].as_str() else {
                    continue;
                };
                let id = msg["id"].clone();
                let params = msg["params"].clone();
                seen.host
                    .lock()
                    .unwrap()
                    .push((method.to_string(), params.clone()));
                {
                    let mut w = write.lock().await;
                    if answer_standard_setup(&mut *w, method, &id, &params).await {
                        continue;
                    }
                }
                match method {
                    "turn/start" => {
                        let text = params["input"][0]["text"].as_str().unwrap_or_default();
                        let cmd = params["commandId"].as_str().unwrap().to_string();
                        if text == "slow-20s-ack" {
                            if let Some(tx) = start1_seen_tx.lock().unwrap().take() {
                                let _ = tx.send(());
                            }
                            let write_bg = write.clone();
                            tokio::spawn(async move {
                                tokio::time::sleep(Duration::from_secs(20)).await;
                                let mut w = write_bg.lock().await;
                                answer(
                                    &mut *w,
                                    &id,
                                    json!({
                                        "commandId": cmd,
                                        "status": "accepted",
                                        "turnId": "late-after-cancel",
                                        "startedNewTurn": true,
                                        "disposition": "started"
                                    }),
                                )
                                .await;
                            });
                        } else if text == "never-answered"
                            && let Some(tx) = start2_seen_tx.lock().unwrap().take()
                        {
                            // Intentionally never answer turn/start (> 30s timeout).
                            let _ = tx.send(());
                        }
                    }
                    "turn/interrupt" => {
                        let mut w = write.lock().await;
                        answer(
                            &mut *w,
                            &id,
                            json!({"commandId": params["commandId"], "status": "accepted"}),
                        )
                        .await;
                    }
                    _ => {}
                }
            }
        },
        async |cx, seen| {
            let session = open(&cx).await;

            // Case 1: turn/start takes 20s to answer; cancel right after it hits Muse.
            let t0 = tokio::time::Instant::now();
            let p1 = cx.send_request(prompt(&session, "slow-20s-ack"));
            start1_seen_rx.await.unwrap();
            cx.send_notification(CancelNotification::new(session.clone()))?;
            let r1 = p1.block_task().await?;
            assert_eq!(r1.stop_reason, StopReason::Cancelled);
            let elapsed1 = t0.elapsed();
            assert!(
                elapsed1 <= Duration::from_secs(11),
                "cancel during hung turn/start must finish within 10s, took {elapsed1:?}"
            );

            // Advance past the 20s delayed ack so the background task receives it and interrupts.
            tokio::time::sleep(Duration::from_secs(12)).await;
            assert!(
                seen.asked("turn/interrupt")
                    .iter()
                    .any(|p| p["turnId"] == "late-after-cancel"),
                "late turn/start ack must be interrupted with its server turnId; got {:?}",
                seen.asked("turn/interrupt")
            );

            // Case 2: turn/start is NEVER answered (past 30s); cancel still returns Cancelled in 10s.
            let t1 = tokio::time::Instant::now();
            let p2 = cx.send_request(prompt(&session, "never-answered"));
            start2_seen_rx.await.unwrap();
            cx.send_notification(CancelNotification::new(session))?;
            let r2 = p2.block_task().await?;
            assert_eq!(r2.stop_reason, StopReason::Cancelled);
            let elapsed2 = t1.elapsed();
            assert!(
                elapsed2 <= Duration::from_secs(11),
                "cancel during unanswered turn/start must finish within 10s, took {elapsed2:?}"
            );
            Ok(())
        },
    )
    .await;
    assert!(seen.asked("turn/interrupt").len() >= 2);
}

#[tokio::test(start_paused = true)]
async fn cancel_during_slow_idle_resume_finishes_within_10s() {
    // Round 2 item 2b: cancelling during idle-unload session/resume (delayed 25s)
    // must return Cancelled immediately without waiting for session/resume or sending
    // a second turn/start.
    let (resume_seen_tx, resume_seen_rx) = tokio::sync::oneshot::channel::<()>();
    let resume_seen_tx = Arc::new(Mutex::new(Some(resume_seen_tx)));

    let seen = with_custom_host(
        bridge::BridgeOptions::default(),
        move |io, seen| async move {
            let (read, write) = tokio::io::split(io);
            let write = Arc::new(tokio::sync::Mutex::new(write));
            let mut lines = BufReader::new(read).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let msg: Value = serde_json::from_str(&line).unwrap();
                let Some(method) = msg["method"].as_str() else {
                    continue;
                };
                let id = msg["id"].clone();
                let params = msg["params"].clone();
                seen.host
                    .lock()
                    .unwrap()
                    .push((method.to_string(), params.clone()));
                {
                    let mut w = write.lock().await;
                    if answer_standard_setup(&mut *w, method, &id, &params).await {
                        continue;
                    }
                }
                match method {
                    "turn/start" => {
                        let mut w = write.lock().await;
                        line_out(
                            &mut *w,
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "error": {
                                    "code": -32010,
                                    "message": "session is not loaded",
                                    "data": {"kind": "sessionNotLoaded"}
                                }
                            }),
                        )
                        .await;
                    }
                    "session/resume" => {
                        if let Some(tx) = resume_seen_tx.lock().unwrap().take() {
                            let _ = tx.send(());
                        }
                        let write_bg = write.clone();
                        tokio::spawn(async move {
                            tokio::time::sleep(Duration::from_secs(25)).await;
                            let mut w = write_bg.lock().await;
                            answer(
                                &mut *w,
                                &id,
                                json!({
                                    "commandId": params["commandId"],
                                    "status": "accepted",
                                    "session": session_object(TEST_SESSION_ID),
                                    "history": {"items": []},
                                    "pendingRequests": []
                                }),
                            )
                            .await;
                        });
                    }
                    _ => {}
                }
            }
        },
        async |cx, _seen| {
            let session = open(&cx).await;
            let t0 = tokio::time::Instant::now();
            let waiting = cx.send_request(prompt(&session, "after idle"));
            resume_seen_rx.await.unwrap();
            cx.send_notification(CancelNotification::new(session))?;
            let resp = waiting.block_task().await?;
            assert_eq!(resp.stop_reason, StopReason::Cancelled);
            let elapsed = t0.elapsed();
            assert!(
                elapsed <= Duration::from_secs(1),
                "cancel during slow idle resume must finish immediately, took {elapsed:?}"
            );
            // Let the delayed resume finish and ensure no second turn/start goes out.
            tokio::time::sleep(Duration::from_secs(26)).await;
            Ok(())
        },
    )
    .await;
    assert_eq!(seen.asked("turn/start").len(), 1);
    assert_eq!(seen.asked("session/resume").len(), 1);
}

#[tokio::test]
async fn fast_turn_completing_before_turn_start_ack_sends_no_interrupt_and_handles_rekey() {
    // Round 2 item 3: fast turns that emit turn/completed BEFORE turn/start's reply
    // must (a) never send a stray turn/interrupt or leak abandoned ids when turnId == commandId,
    // and (b) never hang when turnId != commandId (both with and without turn/started).
    let seen = with_custom_host(
        bridge::BridgeOptions::default(),
        |io, seen| async move {
            let (read, mut write) = tokio::io::split(io);
            let mut lines = BufReader::new(read).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let msg: Value = serde_json::from_str(&line).unwrap();
                let Some(method) = msg["method"].as_str() else {
                    continue;
                };
                let id = msg["id"].clone();
                let params = msg["params"].clone();
                seen.host.lock().unwrap().push((method.to_string(), params.clone()));
                if answer_standard_setup(&mut write, method, &id, &params).await {
                    continue;
                }
                if method == "turn/start" {
                    let cmd = params["commandId"].as_str().unwrap().to_string();
                    let text = params["input"][0]["text"].as_str().unwrap_or_default();
                    match text {
                        "fast-same-id" => {
                            notify(
                                &mut write,
                                "turn/started",
                                json!({"sessionId": TEST_SESSION_ID, "turnId": cmd, "commandId": cmd}),
                            )
                            .await;
                            complete(&mut write, TEST_SESSION_ID, &cmd, json!({"terminal": "completed"})).await;
                            tokio::time::sleep(Duration::from_millis(20)).await;
                            answer(
                                &mut write,
                                &id,
                                json!({"commandId": cmd, "status": "accepted", "turnId": cmd, "startedNewTurn": true, "disposition": "started"}),
                            )
                            .await;
                        }
                        "fast-rekey-with-started" => {
                            let turn = "srv-fast-1";
                            notify(
                                &mut write,
                                "turn/started",
                                json!({"sessionId": TEST_SESSION_ID, "turnId": turn, "commandId": cmd}),
                            )
                            .await;
                            notify(
                                &mut write,
                                "session/tokenUsage",
                                json!({"sessionId": TEST_SESSION_ID, "turnId": turn, "usage": {"inputTokens": 7, "outputTokens": 2, "cachedTokens": 0, "reasoningTokens": 0}}),
                            )
                            .await;
                            complete(&mut write, TEST_SESSION_ID, turn, json!({"terminal": "completed"})).await;
                            tokio::time::sleep(Duration::from_millis(20)).await;
                            answer(
                                &mut write,
                                &id,
                                json!({"commandId": cmd, "status": "accepted", "turnId": turn, "startedNewTurn": true, "disposition": "started"}),
                            )
                            .await;
                        }
                        "fast-rekey-no-started" => {
                            let turn = "srv-fast-2";
                            notify(
                                &mut write,
                                "session/tokenUsage",
                                json!({"sessionId": TEST_SESSION_ID, "turnId": turn, "usage": {"inputTokens": 9, "outputTokens": 4, "cachedTokens": 0, "reasoningTokens": 0}}),
                            )
                            .await;
                            complete(&mut write, TEST_SESSION_ID, turn, json!({"terminal": "completed"})).await;
                            tokio::time::sleep(Duration::from_millis(20)).await;
                            answer(
                                &mut write,
                                &id,
                                json!({"commandId": cmd, "status": "accepted", "turnId": turn, "startedNewTurn": true, "disposition": "started"}),
                            )
                            .await;
                        }
                        _ => {}
                    }
                }
            }
        },
        async |cx, _seen| {
            let session = open(&cx).await;
            let r1 = cx
                .send_request(prompt(&session, "fast-same-id"))
                .block_task()
                .await?;
            assert_eq!(r1.stop_reason, StopReason::EndTurn);

            let r2 = cx
                .send_request(prompt(&session, "fast-rekey-with-started"))
                .block_task()
                .await?;
            assert_eq!(r2.stop_reason, StopReason::EndTurn);
            assert_eq!(r2.usage.as_ref().unwrap().input_tokens, 7);

            let r3 = cx
                .send_request(prompt(&session, "fast-rekey-no-started"))
                .block_task()
                .await?;
            assert_eq!(r3.stop_reason, StopReason::EndTurn);
            assert_eq!(r3.usage.as_ref().unwrap().input_tokens, 9);
            // Give any stray spawned interrupt task a chance to fire before checking.
            tokio::time::sleep(Duration::from_millis(40)).await;
            Ok(())
        },
    )
    .await;
    assert!(
        seen.asked("turn/interrupt").is_empty(),
        "fast completed turns must never trigger a stray turn/interrupt: {:?}",
        seen.asked("turn/interrupt")
    );
}

#[tokio::test]
async fn per_session_fifo_orders_set_mode_before_prompt_and_serializes_mode_switches() {
    // Round 2 item 4: (a) set_mode followed immediately by prompt must deliver
    // session/setApprovalMode before turn/start; (b) two quick set_mode calls with
    // --disable-sandbox must never interleave and must leave the host on :ask-me.
    let seen = with_custom_host(
        bridge::BridgeOptions {
            disable_sandbox: true,
        },
        |io, seen| async move {
            let (read, write) = tokio::io::split(io);
            let write = Arc::new(tokio::sync::Mutex::new(write));
            let mut lines = BufReader::new(read).lines();
            let mut first_profile_delayed = false;
            while let Ok(Some(line)) = lines.next_line().await {
                let msg: Value = serde_json::from_str(&line).unwrap();
                let Some(method) = msg["method"].as_str() else {
                    continue;
                };
                let id = msg["id"].clone();
                let params = msg["params"].clone();
                seen.host.lock().unwrap().push((method.to_string(), params.clone()));
                {
                    let mut w = write.lock().await;
                    if answer_standard_setup(&mut *w, method, &id, &params).await {
                        continue;
                    }
                }
                match method {
                    "session/setApprovalMode" => {
                        let write_bg = write.clone();
                        tokio::spawn(async move {
                            tokio::time::sleep(Duration::from_millis(30)).await;
                            let mut w = write_bg.lock().await;
                            answer(
                                &mut *w,
                                &id,
                                json!({"commandId": params["commandId"], "status": "accepted"}),
                            )
                            .await;
                        });
                    }
                    "session/setPermissionProfile" => {
                        let profile = params["profileId"].as_str().unwrap_or(":ask-me").to_string();
                        let axis = if profile == ":unrestricted" {
                            "allowAll"
                        } else {
                            "onRequest"
                        };
                        let delay = if !first_profile_delayed && profile == ":unrestricted" {
                            first_profile_delayed = true;
                            Duration::from_millis(50)
                        } else {
                            Duration::from_millis(5)
                        };
                        let write_bg = write.clone();
                        tokio::spawn(async move {
                            tokio::time::sleep(delay).await;
                            let mut w = write_bg.lock().await;
                            notify(
                                &mut *w,
                                "session/permissionProfileChanged",
                                json!({"sessionId": TEST_SESSION_ID, "profileId": profile}),
                            )
                            .await;
                            answer(
                                &mut *w,
                                &id,
                                json!({
                                    "commandId": params["commandId"],
                                    "status": "accepted",
                                    "permissionState": {
                                        "profileId": profile,
                                        "axes": {"approval": axis}
                                    }
                                }),
                            )
                            .await;
                        });
                    }
                    "turn/start" => {
                        let cmd = params["commandId"].as_str().unwrap().to_string();
                        let mut w = write.lock().await;
                        answer(
                            &mut *w,
                            &id,
                            json!({"commandId": cmd, "status": "accepted", "turnId": cmd, "startedNewTurn": true, "disposition": "started"}),
                        )
                        .await;
                        complete(&mut *w, TEST_SESSION_ID, &cmd, json!({"terminal": "completed"})).await;
                    }
                    _ => {}
                }
            }
        },
        async |cx, _seen| {
            let session = open(&cx).await;
            // Fire two quick set_mode calls (allowAll then onRequest) plus a prompt back-to-back.
            let m1 = cx.send_request(SetSessionModeRequest::new(session.clone(), "allowAll"));
            let m2 = cx.send_request(SetSessionModeRequest::new(session.clone(), "onRequest"));
            let p1 = cx.send_request(prompt(&session, "after tighten"));
            let r1 = m1.block_task().await?;
            let r2 = m2.block_task().await?;
            let rp = p1.block_task().await?;
            assert_eq!(rp.stop_reason, StopReason::EndTurn);
            assert_eq!(r1.meta.as_ref().unwrap()["muse"]["permissionProfile"], ":unrestricted");
            assert_eq!(r2.meta.as_ref().unwrap()["muse"]["permissionProfile"], ":ask-me");
            Ok(())
        },
    )
    .await;

    let methods: Vec<String> = seen
        .host
        .lock()
        .unwrap()
        .iter()
        .filter(|(m, _)| {
            matches!(
                m.as_str(),
                "session/setApprovalMode" | "session/setPermissionProfile" | "turn/start"
            )
        })
        .map(|(m, p)| {
            let detail = p
                .get("mode")
                .or_else(|| p.get("profileId"))
                .and_then(Value::as_str)
                .unwrap_or("");
            format!("{m}:{detail}")
        })
        .collect();
    assert_eq!(
        methods,
        vec![
            "session/setApprovalMode:allowAll",
            "session/setPermissionProfile::unrestricted",
            "session/setPermissionProfile::ask-me",
            "session/setApprovalMode:onRequest",
            "turn/start:",
        ],
        "FIFO per-session order must prevent interleaving and place turn/start last"
    );
}

#[tokio::test]
async fn loosening_to_allow_all_with_disable_sandbox_does_not_snap_back() {
    // Round 2 item 5: when loosening to Allow all with --disable-sandbox,
    // session/permissionProfileChanged(":unrestricted") lands before the reply to
    // session/setPermissionProfile and must NOT snap back to :ask-me.
    let seen = with_custom_host(
        bridge::BridgeOptions {
            disable_sandbox: true,
        },
        |io, seen| async move {
            let (read, mut write) = tokio::io::split(io);
            let mut lines = BufReader::new(read).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let msg: Value = serde_json::from_str(&line).unwrap();
                let Some(method) = msg["method"].as_str() else {
                    continue;
                };
                let id = msg["id"].clone();
                let params = msg["params"].clone();
                seen.host
                    .lock()
                    .unwrap()
                    .push((method.to_string(), params.clone()));
                if answer_standard_setup(&mut write, method, &id, &params).await {
                    continue;
                }
                match method {
                    "session/setApprovalMode" => {
                        notify(
                            &mut write,
                            "session/approvalModeChanged",
                            json!({"sessionId": TEST_SESSION_ID, "mode": params["mode"]}),
                        )
                        .await;
                        answer(
                            &mut write,
                            &id,
                            json!({"commandId": params["commandId"], "status": "accepted"}),
                        )
                        .await;
                    }
                    "session/setPermissionProfile" => {
                        let profile = params["profileId"].as_str().unwrap();
                        let axis = if profile == ":unrestricted" {
                            "allowAll"
                        } else {
                            "onRequest"
                        };
                        // Real Muse emits permissionProfileChanged BEFORE the RPC reply.
                        notify(
                            &mut write,
                            "session/permissionProfileChanged",
                            json!({"sessionId": TEST_SESSION_ID, "profileId": profile}),
                        )
                        .await;
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        answer(
                            &mut write,
                            &id,
                            json!({
                                "commandId": params["commandId"],
                                "status": "accepted",
                                "permissionState": {
                                    "profileId": profile,
                                    "axes": {"approval": axis}
                                }
                            }),
                        )
                        .await;
                    }
                    _ => {}
                }
            }
        },
        async |cx, _seen| {
            let session = open(&cx).await;
            let resp = cx
                .send_request(SetSessionModeRequest::new(session, "allowAll"))
                .block_task()
                .await?;
            let meta = resp.meta.expect("set_mode response carries posture _meta");
            assert_eq!(meta["muse"]["permissionProfile"], ":unrestricted");
            assert_eq!(meta["muse"]["approvalAxis"], "allowAll");
            tokio::time::sleep(Duration::from_millis(30)).await;
            Ok(())
        },
    )
    .await;
    let profiles: Vec<String> = seen
        .asked("session/setPermissionProfile")
        .into_iter()
        .map(|p| p["profileId"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        profiles,
        vec![":unrestricted"],
        "loosening to Allow all must stick and never snap back to :ask-me"
    );
}

#[tokio::test]
async fn permission_profile_changed_reads_real_axes_for_custom_and_null_profiles() {
    // Round 2 item 6:
    // (a) Moving from :unrestricted (allowAll axis) to custom "managed-safe" (whose
    //     real axis from session/read is onRequest) must clear the stale allowAll axis,
    //     allow subsequent mode=onRequest without rewriting it to allowAll, and NOT force :ask-me.
    // (b) Moving to custom "custom-yolo" or profileId: null whose real axis is allowAll
    //     while under onRequest must read axes via session/read and re-tighten to :ask-me.
    let seen = with_custom_host(
        bridge::BridgeOptions {
            disable_sandbox: true,
        },
        |io, seen| async move {
            let (read, mut write) = tokio::io::split(io);
            let mut lines = BufReader::new(read).lines();
            let mut read_count = 0usize;
            while let Ok(Some(line)) = lines.next_line().await {
                let msg: Value = serde_json::from_str(&line).unwrap();
                let Some(method) = msg["method"].as_str() else {
                    continue;
                };
                let id = msg["id"].clone();
                let params = msg["params"].clone();
                seen.host.lock().unwrap().push((method.to_string(), params.clone()));
                if answer_standard_setup(&mut write, method, &id, &params).await {
                    continue;
                }
                match method {
                    "turn/start" => {
                        let cmd = params["commandId"].as_str().unwrap().to_string();
                        let text = params["input"][0]["text"].as_str().unwrap_or_default();
                        answer(
                            &mut write,
                            &id,
                            json!({"commandId": cmd, "status": "accepted", "turnId": cmd, "startedNewTurn": true, "disposition": "started"}),
                        )
                        .await;
                        match text {
                            "trigger-managed-safe" => {
                                notify(
                                    &mut write,
                                    "session/permissionProfileChanged",
                                    json!({"sessionId": TEST_SESSION_ID, "profileId": "managed-safe"}),
                                )
                                .await;
                            }
                            "trigger-mode-on-request" => {
                                notify(
                                    &mut write,
                                    "session/approvalModeChanged",
                                    json!({"sessionId": TEST_SESSION_ID, "mode": "onRequest"}),
                                )
                                .await;
                            }
                            "trigger-custom-yolo" => {
                                notify(
                                    &mut write,
                                    "session/permissionProfileChanged",
                                    json!({"sessionId": TEST_SESSION_ID, "profileId": "custom-yolo"}),
                                )
                                .await;
                            }
                            "trigger-null-yolo" => {
                                notify(
                                    &mut write,
                                    "session/permissionProfileChanged",
                                    json!({"sessionId": TEST_SESSION_ID, "profileId": null}),
                                )
                                .await;
                            }
                            _ => {}
                        }
                        complete(&mut write, TEST_SESSION_ID, &cmd, json!({"terminal": "completed"})).await;
                    }
                    "session/setApprovalMode" => {
                        answer(
                            &mut write,
                            &id,
                            json!({"commandId": params["commandId"], "status": "accepted"}),
                        )
                        .await;
                    }
                    "session/read" => {
                        assert_eq!(params["excludeItems"], true);
                        read_count += 1;
                        let (profile, axis) = match read_count {
                            1 => (json!("managed-safe"), "onRequest"),
                            2 => (json!("custom-yolo"), "allowAll"),
                            _ => (Value::Null, "allowAll"),
                        };
                        let mut s = session_object(TEST_SESSION_ID);
                        s["permissionState"] = json!({
                            "profileId": profile,
                            "axes": {"approval": axis}
                        });
                        answer(&mut write, &id, json!({"session": s})).await;
                    }
                    "session/setPermissionProfile" => {
                        let profile = params["profileId"].as_str().unwrap();
                        let axis = if profile == ":unrestricted" {
                            "allowAll"
                        } else {
                            "onRequest"
                        };
                        answer(
                            &mut write,
                            &id,
                            json!({
                                "commandId": params["commandId"],
                                "status": "accepted",
                                "permissionState": {
                                    "profileId": profile,
                                    "axes": {"approval": axis}
                                }
                            }),
                        )
                        .await;
                    }
                    _ => {}
                }
            }
        },
        async |cx, seen| {
            let session = open(&cx).await;
            // Seed a real allowAll axis via :unrestricted first.
            cx.send_request(SetSessionModeRequest::new(session.clone(), "allowAll"))
                .block_task()
                .await?;
            assert_eq!(seen.asked("session/setPermissionProfile").len(), 1);

            // Case (a): move from :unrestricted to custom "managed-safe" (real axis: onRequest).
            cx.send_request(prompt(&session, "trigger-managed-safe"))
                .block_task()
                .await?;
            for _ in 0..50 {
                if !seen.asked("session/read").is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
            // Now host reports approvalMode=onRequest: must NOT be clobbered to allowAll by stale axis!
            cx.send_request(prompt(&session, "trigger-mode-on-request"))
                .block_task()
                .await?;
            for _ in 0..50 {
                let saw_on_req = seen.updates.lock().unwrap().iter().any(|u| {
                    matches!(u, SessionUpdate::CurrentModeUpdate(m) if m.current_mode_id.0.as_ref() == "onRequest")
                });
                if saw_on_req {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(
                seen.updates.lock().unwrap().iter().any(|u| {
                    matches!(u, SessionUpdate::CurrentModeUpdate(m) if m.current_mode_id.0.as_ref() == "onRequest")
                }),
                "stale allowAll axis must not override onRequest after moving to managed-safe"
            );
            assert_eq!(
                seen.asked("session/setPermissionProfile").len(),
                1,
                "managed-safe with onRequest axis must not be overwritten with :ask-me"
            );

            // Case (b): trigger custom-yolo (real axis allowAll) under onRequest -> re-tightens to :ask-me.
            cx.send_request(prompt(&session, "trigger-custom-yolo"))
                .block_task()
                .await?;
            for _ in 0..50 {
                if seen.asked("session/setPermissionProfile").len() >= 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(seen.asked("session/setPermissionProfile").len(), 2);
            assert_eq!(seen.asked("session/setPermissionProfile")[1]["profileId"], ":ask-me");

            // Case (c): trigger profileId: null (real axis allowAll) under onRequest -> re-tightens to :ask-me.
            cx.send_request(prompt(&session, "trigger-null-yolo"))
                .block_task()
                .await?;
            for _ in 0..50 {
                if seen.asked("session/setPermissionProfile").len() >= 3 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(seen.asked("session/setPermissionProfile").len(), 3);
            assert_eq!(seen.asked("session/setPermissionProfile")[2]["profileId"], ":ask-me");
            Ok(())
        },
    )
    .await;
    assert_eq!(seen.asked("session/read").len(), 3);
}

#[tokio::test]
async fn session_closed_does_not_turn_uncancelled_prompts_into_cancelled() {
    // Round 2 item 7a: session/closed fails submitted prompts with an error (not Cancelled),
    // and leaves unsubmitted prompts queued behind a gate free to auto-resume on sessionNotLoaded.
    let seen = with_custom_host(
        bridge::BridgeOptions::default(),
        |io, seen| async move {
            let (read, write) = tokio::io::split(io);
            let write = Arc::new(tokio::sync::Mutex::new(write));
            let mut lines = BufReader::new(read).lines();
            let mut closed_once = false;
            while let Ok(Some(line)) = lines.next_line().await {
                let msg: Value = serde_json::from_str(&line).unwrap();
                let Some(method) = msg["method"].as_str() else {
                    continue;
                };
                let id = msg["id"].clone();
                let params = msg["params"].clone();
                seen.host.lock().unwrap().push((method.to_string(), params.clone()));
                {
                    let mut w = write.lock().await;
                    if answer_standard_setup(&mut *w, method, &id, &params).await {
                        continue;
                    }
                }
                match method {
                    "session/setApprovalMode" => {
                        // While set_mode holds the per-session gate, emit session/closed so
                        // the queued prompt behind it is unsubmitted when session/closed lands.
                        let write_bg = write.clone();
                        tokio::spawn(async move {
                            tokio::time::sleep(Duration::from_millis(25)).await;
                            {
                                let mut w = write_bg.lock().await;
                                notify(
                                    &mut *w,
                                    "session/closed",
                                    json!({"sessionId": TEST_SESSION_ID}),
                                )
                                .await;
                            }
                            tokio::time::sleep(Duration::from_millis(25)).await;
                            let mut w = write_bg.lock().await;
                            answer(
                                &mut *w,
                                &id,
                                json!({"commandId": params["commandId"], "status": "accepted"}),
                            )
                            .await;
                        });
                    }
                    "session/resume" => {
                        let mut w = write.lock().await;
                        answer(
                            &mut *w,
                            &id,
                            json!({
                                "commandId": params["commandId"],
                                "status": "accepted",
                                "session": session_object(TEST_SESSION_ID),
                                "history": {"items": []},
                                "pendingRequests": []
                            }),
                        )
                        .await;
                    }
                    "turn/start" => {
                        let text = params["input"][0]["text"].as_str().unwrap_or_default();
                        let cmd = params["commandId"].as_str().unwrap().to_string();
                        let mut w = write.lock().await;
                        if text == "queued-during-close" && !closed_once {
                            closed_once = true;
                            line_out(
                                &mut *w,
                                json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "error": {
                                        "code": -32010,
                                        "message": "session is not loaded",
                                        "data": {"kind": "sessionNotLoaded"}
                                    }
                                }),
                            )
                            .await;
                        } else if text == "submitted-then-closed" {
                            answer(
                                &mut *w,
                                &id,
                                json!({"commandId": cmd, "status": "accepted", "turnId": cmd, "startedNewTurn": true, "disposition": "started"}),
                            )
                            .await;
                            notify(
                                &mut *w,
                                "session/closed",
                                json!({"sessionId": TEST_SESSION_ID}),
                            )
                            .await;
                        } else {
                            answer(
                                &mut *w,
                                &id,
                                json!({"commandId": cmd, "status": "accepted", "turnId": cmd, "startedNewTurn": true, "disposition": "started"}),
                            )
                            .await;
                            complete(&mut *w, TEST_SESSION_ID, &cmd, json!({"terminal": "completed"})).await;
                        }
                    }
                    _ => {}
                }
            }
        },
        async |cx, _seen| {
            let session = open(&cx).await;
            // Part 1: unsubmitted prompt queued behind set_mode while session/closed arrives.
            let m = cx.send_request(SetSessionModeRequest::new(session.clone(), "promptUnmatched"));
            let p = cx.send_request(prompt(&session, "queued-during-close"));
            m.block_task().await?;
            let resp = p.block_task().await?;
            assert_eq!(
                resp.stop_reason,
                StopReason::EndTurn,
                "unsubmitted prompt must auto-resume after session/closed instead of returning Cancelled"
            );

            // Part 2: submitted prompt interrupted by session/closed returns an error, not Cancelled.
            let err = cx
                .send_request(prompt(&session, "submitted-then-closed"))
                .block_task()
                .await
                .expect_err("submitted prompt must fail when session closes");
            assert!(
                err.message.contains("closed"),
                "expected session closed error, got: {err:?}"
            );
            Ok(())
        },
    )
    .await;
    assert_eq!(seen.asked("session/resume").len(), 1);
}

#[tokio::test]
async fn overlapping_resume_placeholder_cleanup_keeps_good_session_and_rejects_placeholder_prompts()
{
    // Round 2 item 7b: overlapping session/resume calls for one id must not let a
    // failing first call delete the second call's adopted session, and a prompt aimed
    // at an in-flight placeholder must fail with unknown_session rather than keeping
    // the placeholder alive.
    let (r1_arrived_tx, r1_arrived_rx) = tokio::sync::oneshot::channel::<()>();
    let (release_r1_tx, release_r1_rx) = tokio::sync::oneshot::channel::<()>();
    let r1_arrived_tx = Arc::new(Mutex::new(Some(r1_arrived_tx)));
    let release_r1_rx = Arc::new(tokio::sync::Mutex::new(Some(release_r1_rx)));

    with_custom_host(
        bridge::BridgeOptions::default(),
        move |io, seen| async move {
            let (read, write) = tokio::io::split(io);
            let write = Arc::new(tokio::sync::Mutex::new(write));
            let mut lines = BufReader::new(read).lines();
            let mut resume_calls = 0usize;
            while let Ok(Some(line)) = lines.next_line().await {
                let msg: Value = serde_json::from_str(&line).unwrap();
                let Some(method) = msg["method"].as_str() else {
                    continue;
                };
                let id = msg["id"].clone();
                let params = msg["params"].clone();
                seen.host.lock().unwrap().push((method.to_string(), params.clone()));
                {
                    let mut w = write.lock().await;
                    if answer_standard_setup(&mut *w, method, &id, &params).await {
                        continue;
                    }
                }
                match method {
                    "session/resume" => {
                        resume_calls += 1;
                        if resume_calls == 1 {
                            if let Some(tx) = r1_arrived_tx.lock().unwrap().take() {
                                let _ = tx.send(());
                            }
                            let write_bg = write.clone();
                            let release_bg = release_r1_rx.clone();
                            tokio::spawn(async move {
                                if let Some(rx) = release_bg.lock().await.take() {
                                    let _ = rx.await;
                                }
                                let mut w = write_bg.lock().await;
                                line_out(
                                    &mut *w,
                                    json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "error": {"code": -32603, "message": "first resume failed", "data": {"kind": "internal"}}
                                    }),
                                )
                                .await;
                            });
                        } else {
                            let mut w = write.lock().await;
                            answer(
                                &mut *w,
                                &id,
                                json!({
                                    "commandId": params["commandId"],
                                    "status": "accepted",
                                    "session": session_object(STORED_SESSION_ID),
                                    "history": {"items": []},
                                    "pendingRequests": []
                                }),
                            )
                            .await;
                        }
                    }
                    "turn/start" => {
                        let cmd = params["commandId"].as_str().unwrap().to_string();
                        let sid = params["sessionId"].as_str().unwrap().to_string();
                        let mut w = write.lock().await;
                        answer(
                            &mut *w,
                            &id,
                            json!({"commandId": cmd, "status": "accepted", "turnId": cmd, "startedNewTurn": true, "disposition": "started"}),
                        )
                        .await;
                        complete(&mut *w, &sid, &cmd, json!({"terminal": "completed"})).await;
                    }
                    _ => {}
                }
            }
        },
        async |cx, _seen| {
            initialize(&cx).await;
            let r1 = cx.send_request(ResumeSessionRequest::new(
                STORED_SESSION_ID,
                std::env::temp_dir(),
            ));
            r1_arrived_rx.await.unwrap();

            // A prompt sent while only the placeholder exists must be rejected as unknown session.
            let placeholder_err = cx
                .send_request(prompt(STORED_SESSION_ID, "too early"))
                .block_task()
                .await
                .expect_err("prompt against an unadopted placeholder must fail");
            assert_eq!(placeholder_err.code, ErrorCode::InvalidParams);

            // Second overlapping resume succeeds and adopts the session.
            cx.send_request(ResumeSessionRequest::new(
                STORED_SESSION_ID,
                std::env::temp_dir(),
            ))
            .block_task()
            .await?;

            // Now let the first resume fail; it must NOT delete the adopted session!
            let _ = release_r1_tx.send(());
            assert!(r1.block_task().await.is_err());

            // The adopted session must still work.
            let resp = cx
                .send_request(prompt(STORED_SESSION_ID, "still alive"))
                .block_task()
                .await?;
            assert_eq!(resp.stop_reason, StopReason::EndTurn);
            Ok(())
        },
    )
    .await;
}

#[tokio::test]
async fn backgrounded_tool_completing_after_turn_completed_emits_update_not_reannounce() {
    // Round 2 item 7c: a backgrounded tool call that stays inProgress past
    // turn/completed must emit ToolCallUpdate (not a second ToolCall) when its
    // late item/completed arrives.
    let (emit_late_tx, emit_late_rx) = tokio::sync::oneshot::channel::<()>();
    let emit_late_rx = Arc::new(tokio::sync::Mutex::new(Some(emit_late_rx)));

    let seen = with_custom_host(
        bridge::BridgeOptions::default(),
        move |io, seen| async move {
            let (read, write) = tokio::io::split(io);
            let write = Arc::new(tokio::sync::Mutex::new(write));
            let mut lines = BufReader::new(read).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let msg: Value = serde_json::from_str(&line).unwrap();
                let Some(method) = msg["method"].as_str() else {
                    continue;
                };
                let id = msg["id"].clone();
                let params = msg["params"].clone();
                seen.host.lock().unwrap().push((method.to_string(), params.clone()));
                {
                    let mut w = write.lock().await;
                    if answer_standard_setup(&mut *w, method, &id, &params).await {
                        continue;
                    }
                }
                if method == "turn/start" {
                    let cmd = params["commandId"].as_str().unwrap().to_string();
                    {
                        let mut w = write.lock().await;
                        answer(
                            &mut *w,
                            &id,
                            json!({"commandId": cmd, "status": "accepted", "turnId": cmd, "startedNewTurn": true, "disposition": "started"}),
                        )
                        .await;
                        notify(
                            &mut *w,
                            "turn/started",
                            json!({"sessionId": TEST_SESSION_ID, "turnId": cmd}),
                        )
                        .await;
                        item(
                            &mut *w,
                            TEST_SESSION_ID,
                            "item/started",
                            json!({
                                "itemId": "bg-tool-1",
                                "turnId": cmd,
                                "kind": "toolCall",
                                "status": "inProgress",
                                "tool": "shell",
                                "args": "{\"command\":\"sleep 1\"}",
                                "background": true,
                                "backgroundStatus": "running"
                            }),
                        )
                        .await;
                        complete(&mut *w, TEST_SESSION_ID, &cmd, json!({"terminal": "completed"})).await;
                    }
                    let write_bg = write.clone();
                    let rx_bg = emit_late_rx.clone();
                    tokio::spawn(async move {
                        if let Some(rx) = rx_bg.lock().await.take() {
                            let _ = rx.await;
                        }
                        let mut w = write_bg.lock().await;
                        item(
                            &mut *w,
                            TEST_SESSION_ID,
                            "item/completed",
                            json!({
                                "itemId": "bg-tool-1",
                                "turnId": cmd,
                                "kind": "toolCall",
                                "status": "completed",
                                "tool": "shell",
                                "args": "{\"command\":\"sleep 1\"}",
                                "output": "bg done",
                                "background": true,
                                "backgroundStatus": "completed"
                            }),
                        )
                        .await;
                    });
                }
            }
        },
        async |cx, seen| {
            let session = open(&cx).await;
            let resp = cx
                .send_request(prompt(&session, "run bg"))
                .block_task()
                .await?;
            assert_eq!(resp.stop_reason, StopReason::EndTurn);

            // Now emit the late background completion after turn/completed has pruned the turn.
            let _ = emit_late_tx.send(());
            for _ in 0..50 {
                let has_update = seen.updates.lock().unwrap().iter().any(|u| {
                    matches!(u, SessionUpdate::ToolCallUpdate(upd) if upd.tool_call_id.0.as_ref() == "bg-tool-1" && upd.fields.status == Some(ToolCallStatus::Completed))
                });
                if has_update {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Ok(())
        },
    )
    .await;

    let updates = seen.updates.lock().unwrap();
    let announcements = updates
        .iter()
        .filter(|u| matches!(u, SessionUpdate::ToolCall(tc) if tc.tool_call_id.0.as_ref() == "bg-tool-1"))
        .count();
    let completions = updates
        .iter()
        .filter(|u| matches!(u, SessionUpdate::ToolCallUpdate(upd) if upd.tool_call_id.0.as_ref() == "bg-tool-1" && upd.fields.status == Some(ToolCallStatus::Completed)))
        .count();
    assert_eq!(
        announcements, 1,
        "backgrounded tool must be announced once, not re-announced after turn/completed"
    );
    assert_eq!(
        completions, 1,
        "late background completion must arrive as ToolCallUpdate"
    );
}
