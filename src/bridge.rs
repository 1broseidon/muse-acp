//! The ACP agent: one ACP connection in front of one `muse serve` host.
//!
//! ACP asks and waits; MSP acknowledges and then streams. A `session/prompt`
//! is therefore answered only when Muse's `turn/completed` for that turn
//! arrives on the event stream, and everything Muse says in between is
//! translated into `session/update`s as it comes. An ACP session id is the
//! MSP session id, so a client's saved checkpoint reopens the same Muse
//! conversation with `session/load` or `session/resume`.

use crate::msp::{Event, Msp, RpcError, command_id};
use crate::translate::{self, DEFAULT_EFFORT, EFFORT_CONFIG, MODEL_CONFIG, Model, Transcript};
use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::v1::schema::{
    AgentCapabilities, AuthMethod, AuthMethodTerminal, AuthenticateRequest, AuthenticateResponse,
    CancelNotification, ConfigOptionUpdate, ContentBlock, CurrentModeUpdate, Implementation,
    InitializeRequest, InitializeResponse, ListSessionsRequest, ListSessionsResponse,
    LoadSessionRequest, LoadSessionResponse, McpCapabilities, McpServer, NewSessionRequest,
    NewSessionResponse, PromptCapabilities, PromptRequest, PromptResponse,
    RequestPermissionOutcome, RequestPermissionRequest, ResumeSessionRequest,
    ResumeSessionResponse, SessionAdditionalDirectoriesCapabilities, SessionCapabilities,
    SessionConfigOption, SessionInfo, SessionListCapabilities, SessionModeState,
    SessionNotification, SessionResumeCapabilities, SessionUpdate, SetSessionConfigOptionRequest,
    SetSessionConfigOptionResponse, SetSessionModeRequest, SetSessionModeResponse, StopReason,
    Usage, UsageUpdate,
};
use agent_client_protocol::v1::{ConnectionTo, Responder};
use agent_client_protocol::{Agent, Client, ConnectTo, Error, JsonRpcRequest, JsonRpcResponse};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

/// The auth method id a client runs as `muse-acp login`.
pub const LOGIN_METHOD: &str = "muse-login";
/// `_meta` key and extension method name for Muse plan usage.
pub const PLAN_USAGE_METHOD: &str = "_muse/planUsage";
/// `_meta` key emitted on `usage_update` when an unprompted (wake) turn completes.
pub const TURN_META_KEY: &str = "_muse/turn";
/// Error message returned by [`serve_with_options`] when `muse serve` exits on its own.
pub const HOST_EXITED: &str = "muse serve exited";
/// Minimum Muse Code version supported by this adapter.
pub const MIN_MUSE: &str = "1.4.25";
/// Muse Code version this adapter was tested against.
pub const TESTED_MUSE: &str = "1.4.25";
/// Stable MSP schema fingerprint from `TESTED_MUSE`.
pub const TESTED_FINGERPRINT: &str =
    "sha256:6bf518067b065a503ea7d4f081a44fc056b532cf4b362a1894024863b25fb2aa";
/// Experimental MSP schema fingerprint from `TESTED_MUSE`.
pub const TESTED_EXPERIMENTAL_FINGERPRINT: &str =
    "sha256:47a1c9ffd261dc7b0ca216aff5864e1b5bd33a52a7d9c4bc1897e4e3f3d98753";

/// Notifications we expect from `muse serve` that require no ACP action.
const IGNORED_NOTIFICATIONS: &[&str] = &[
    "session/started",
    "session/statusChanged",
    "turn/foregroundCompleted",
    "session/branchChanged",
    "approval/requested",
    "approval/reviewing",
    "userInput/requested",
    "userInput/settled",
    "session/listChanged",
    "account/changed",
];

const TIMEOUT_INITIALIZE: Duration = Duration::from_secs(30);
const TIMEOUT_SESSION_OPEN: Duration = Duration::from_secs(60);
const TIMEOUT_QUERY: Duration = Duration::from_secs(10);
const TIMEOUT_SETTING: Duration = Duration::from_secs(15);
const TIMEOUT_TURN_SUBMIT: Duration = Duration::from_secs(30);
const TIMEOUT_CONTROL: Duration = Duration::from_secs(10);
const TIMEOUT_CANCEL_CONFIRM: Duration = Duration::from_secs(10);

/// Launch-time options that affect bridge policy.
#[derive(Debug, Clone, Default)]
pub struct BridgeOptions {
    /// True when the caller explicitly passed `--disable-sandbox` to `muse serve`.
    pub disable_sandbox: bool,
}

/// Runs the agent until the client hangs up or the host exits.
pub async fn serve(
    transport: impl ConnectTo<Agent> + 'static,
    msp: Msp,
    events: mpsc::UnboundedReceiver<Event>,
) -> Result<(), Error> {
    serve_with_options(transport, msp, events, BridgeOptions::default()).await
}

/// Runs the agent with explicit [`BridgeOptions`].
pub async fn serve_with_options(
    transport: impl ConnectTo<Agent> + 'static,
    msp: Msp,
    events: mpsc::UnboundedReceiver<Event>,
    options: BridgeOptions,
) -> Result<(), Error> {
    let bridge = Arc::new(Bridge {
        msp,
        options,
        granted: Mutex::default(),
        host: Mutex::default(),
        warned: Mutex::default(),
        last_plan: Mutex::default(),
        next_placeholder: AtomicU64::new(0),
        sessions: Mutex::default(),
    });
    let router = bridge.clone();
    Agent
        .v1()
        .name("muse-acp")
        .on_receive_request(
            {
                let bridge = bridge.clone();
                move |request: InitializeRequest, responder: Responder<InitializeResponse>, _cx| {
                    let bridge = bridge.clone();
                    async move { responder.respond_with_result(bridge.initialize(request).await) }
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let bridge = bridge.clone();
                move |request: AuthenticateRequest,
                      responder: Responder<AuthenticateResponse>,
                      cx: ConnectionTo<Client>| {
                    let bridge = bridge.clone();
                    async move {
                        cx.spawn(async move {
                            responder.respond_with_result(bridge.authenticate(request).await)
                        })
                    }
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let bridge = bridge.clone();
                move |request: NewSessionRequest,
                      responder: Responder<NewSessionResponse>,
                      cx: ConnectionTo<Client>| {
                    let bridge = bridge.clone();
                    async move {
                        cx.spawn(async move {
                            responder.respond_with_result(bridge.new_session(request).await)
                        })
                    }
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let bridge = bridge.clone();
                move |request: LoadSessionRequest,
                      responder: Responder<LoadSessionResponse>,
                      cx: ConnectionTo<Client>| {
                    let bridge = bridge.clone();
                    async move {
                        let replay_cx = cx.clone();
                        cx.spawn(async move {
                            responder
                                .respond_with_result(bridge.load_session(request, &replay_cx).await)
                        })
                    }
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let bridge = bridge.clone();
                move |request: ResumeSessionRequest,
                      responder: Responder<ResumeSessionResponse>,
                      cx: ConnectionTo<Client>| {
                    let bridge = bridge.clone();
                    async move {
                        cx.spawn(async move {
                            responder.respond_with_result(bridge.resume_session(request).await)
                        })
                    }
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let bridge = bridge.clone();
                move |request: ListSessionsRequest,
                      responder: Responder<ListSessionsResponse>,
                      cx: ConnectionTo<Client>| {
                    let bridge = bridge.clone();
                    async move {
                        cx.spawn(async move {
                            responder.respond_with_result(bridge.list_sessions(request).await)
                        })
                    }
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let bridge = bridge.clone();
                move |request: PromptRequest,
                      responder: Responder<PromptResponse>,
                      cx: ConnectionTo<Client>| {
                    let bridge = bridge.clone();
                    // Register the waiter synchronously before spawning so a cancel
                    // on the very next wire frame can never race ahead of it.
                    let prepared = bridge.begin_prompt(request);
                    async move {
                        match prepared {
                            Ok(prepared) => cx.spawn(async move {
                                responder.respond_with_result(bridge.run_prompt(prepared).await)
                            }),
                            Err(error) => responder.respond_with_result(Err(error)),
                        }
                    }
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let bridge = bridge.clone();
                move |request: SteerRequest,
                      responder: Responder<SteerResponse>,
                      cx: ConnectionTo<Client>| {
                    let bridge = bridge.clone();
                    async move {
                        cx.spawn(async move {
                            responder.respond_with_result(bridge.steer(request).await)
                        })
                    }
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let bridge = bridge.clone();
                move |request: PlanUsageRequest,
                      responder: Responder<PlanUsageResponse>,
                      cx: ConnectionTo<Client>| {
                    let bridge = bridge.clone();
                    async move {
                        cx.spawn(async move {
                            responder.respond_with_result(bridge.plan_usage(request).await)
                        })
                    }
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let bridge = bridge.clone();
                move |request: SetSessionModeRequest,
                      responder: Responder<SetSessionModeResponse>,
                      cx: ConnectionTo<Client>| {
                    let bridge = bridge.clone();
                    let ticket = bridge.enqueue_session(&request.session_id.0);
                    async move {
                        match ticket {
                            Ok(ticket) => cx.spawn(async move {
                                responder
                                    .respond_with_result(bridge.set_mode(request, ticket).await)
                            }),
                            Err(error) => responder.respond_with_result(Err(error)),
                        }
                    }
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            {
                let bridge = bridge.clone();
                move |request: SetSessionConfigOptionRequest,
                      responder: Responder<SetSessionConfigOptionResponse>,
                      cx: ConnectionTo<Client>| {
                    let bridge = bridge.clone();
                    let ticket = bridge.enqueue_session(&request.session_id.0);
                    async move {
                        match ticket {
                            Ok(ticket) => cx.spawn(async move {
                                responder
                                    .respond_with_result(bridge.set_config(request, ticket).await)
                            }),
                            Err(error) => responder.respond_with_result(Err(error)),
                        }
                    }
                }
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_notification(
            {
                let bridge = bridge.clone();
                move |notification: CancelNotification, _cx| {
                    let bridge = bridge.clone();
                    // Resolve targets synchronously and spawn interrupt RPCs so
                    // cancel never blocks the dispatch loop.
                    bridge.cancel(&notification.session_id.0);
                    async { Ok(()) }
                }
            },
            agent_client_protocol::on_receive_notification!(),
        )
        .connect_with(transport, async move |cx: ConnectionTo<Client>| {
            let mut host_exited = false;
            tokio::select! {
                () = cx.incoming_closed() => {}
                () = router.route(cx.clone(), events) => {
                    host_exited = true;
                }
            }
            if host_exited {
                return Err(Error::new(-32603, HOST_EXITED));
            }
            Ok(())
        })
        .await
}

/// The steering extension's request: a line for the turn already running.
/// `_meta.steering.idleBehavior` is accepted and ignored, because this agent
/// only ever answers an idle session with `promptRequired`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcRequest)]
#[request(method = "_session/steering", response = SteerResponse)]
#[serde(rename_all = "camelCase")]
struct SteerRequest {
    session_id: String,
    prompt: Vec<ContentBlock>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcResponse)]
struct SteerResponse {
    outcome: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

#[derive(Clone, Default)]
#[allow(dead_code)]
struct HostInfo {
    version: String,
    schema_version: u64,
    fingerprint: String,
    experimental_fingerprint: String,
    experimental_api: bool,
    ephemeral: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonRpcRequest)]
#[request(method = "_muse/planUsage", response = PlanUsageResponse)]
#[serde(rename_all = "camelCase")]
struct PlanUsageRequest {
    #[serde(default)]
    session_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonRpcResponse)]
#[serde(rename_all = "camelCase")]
struct PlanUsageResponse {
    plan_usage: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

struct Bridge {
    msp: Msp,
    options: BridgeOptions,
    /// The MSP capabilities the host granted at `initialize`.
    granted: Mutex<Vec<String>>,
    /// Host metadata negotiated at `initialize`.
    host: Mutex<HostInfo>,
    /// Keys of one-time warnings already written to stderr.
    warned: Mutex<HashSet<String>>,
    /// Most recent mapped `_muse/planUsage` reading observed from `usage/changed` or `usage/read`.
    last_plan: Mutex<Option<Value>>,
    next_placeholder: AtomicU64,
    sessions: Mutex<HashMap<String, Session>>,
}

/// Per-session FIFO serializer so mode/config changes and prompt submissions
/// reach Muse in the exact order ACP delivered them.
#[derive(Default)]
struct GateState {
    next_id: u64,
    held: Option<u64>,
    queue: VecDeque<(u64, oneshot::Sender<()>)>,
}

struct GateTicket {
    state: Arc<Mutex<GateState>>,
    id: u64,
    ready: Option<oneshot::Receiver<()>>,
}

impl GateTicket {
    fn enqueue(state: &Arc<Mutex<GateState>>) -> Self {
        let mut guard = lock(state);
        let id = guard.next_id;
        guard.next_id = id.wrapping_add(1);
        if guard.held.is_none() {
            guard.held = Some(id);
            Self {
                state: state.clone(),
                id,
                ready: None,
            }
        } else {
            let (tx, rx) = oneshot::channel();
            guard.queue.push_back((id, tx));
            Self {
                state: state.clone(),
                id,
                ready: Some(rx),
            }
        }
    }

    async fn wait_turn(&mut self) {
        if let Some(rx) = &mut self.ready {
            let _ = rx.await;
            self.ready = None;
        }
    }
}

impl Drop for GateTicket {
    fn drop(&mut self) {
        let mut guard = lock(&self.state);
        if guard.held == Some(self.id) {
            guard.held = None;
            while let Some((next_id, tx)) = guard.queue.pop_front() {
                if tx.send(()).is_ok() {
                    guard.held = Some(next_id);
                    break;
                }
            }
        } else {
            // Cancelled while still queued: remove without letting later tickets bypass the holder.
            guard.queue.retain(|(queued_id, _)| *queued_id != self.id);
        }
    }
}

/// What a session was opened with, kept so Muse can be handed it again when
/// the session has to be reopened.
#[derive(Clone, Default)]
struct Opening {
    cwd: PathBuf,
    /// The workspace roots: the session's directory, then its extra folders.
    roots: Vec<String>,
    /// MSP's `config` for the session: the client's MCP servers.
    config: Option<Value>,
}

#[derive(Default)]
struct Session {
    /// Non-None only while a `load`/`resume`/`new` placeholder is still being opened.
    placeholder: Option<u64>,
    gate: Arc<Mutex<GateState>>,
    opening: Opening,
    /// Whether the next turn must carry the workspace roots. A resumed
    /// session cannot be given them any earlier: `session/resume` takes none.
    roots_pending: bool,
    mode: String,
    permission_profile: Option<String>,
    approval_axis: Option<String>,
    model: Option<String>,
    effort: Option<String>,
    catalog: Vec<Model>,
    /// Last reported `(usedTokens, windowTokens)` from `session/contextUsage`.
    context: Option<(u64, u64)>,
    transcript: Transcript,
    /// The turn Muse is running, from `turn/started` to `turn/completed`.
    running: Option<String>,
    /// Prompts waiting on their turn, by turn id.
    waiting: HashMap<String, Waiter>,
    next_waiter_order: u64,
    /// Turns whose stop timed out; late item notifications for them are dropped.
    abandoned: HashSet<String>,
    unprompted: HashSet<String>,
    /// Completions and token usage observed before an unacknowledged `turn/start`
    /// revealed its server-assigned `turnId`.
    early_completed: HashMap<String, Ended>,
    early_usage: HashMap<String, Usage>,
    /// Maps seen item ids to the turn id that produced them, for dropping late deltas.
    item_turns: HashMap<String, String>,
    /// Approvals still open, by id, as last presented; and the stages already
    /// put to the client, so a re-issued request is not asked twice.
    approvals: HashMap<String, Value>,
    asked: HashSet<(String, i64)>,
}

impl Session {
    /// Drops per-turn tracking state once `turn/completed` arrives (C6),
    /// keeping open/backgrounded tool calls until their late `item/completed`.
    fn finish_turn(&mut self, turn: &str) -> bool {
        if self.running.as_deref() == Some(turn) {
            self.running = None;
        }
        let was_abandoned = self.abandoned.remove(turn);
        let finished_items: Vec<String> = self
            .item_turns
            .iter()
            .filter(|(item_id, item_turn)| {
                item_turn.as_str() == turn && !self.transcript.is_open_tool(item_id)
            })
            .map(|(item_id, _)| item_id.clone())
            .collect();
        for item_id in finished_items {
            self.item_turns.remove(&item_id);
            self.transcript.forget(&item_id);
        }
        was_abandoned
    }

    fn resolve_approval(&mut self, approval: &str) {
        self.approvals.remove(approval);
        self.asked.retain(|(id, _)| id != approval);
    }

    fn clear_on_close(&mut self) {
        self.running = None;
        self.transcript.clear();
        self.item_turns.clear();
        self.abandoned.clear();
        self.unprompted.clear();
        self.early_completed.clear();
        self.early_usage.clear();
        self.approvals.clear();
        self.asked.clear();
    }

    fn has_unacked_waiter(&self) -> bool {
        self.waiting
            .values()
            .any(|waiter| waiter.submitted && !waiter.acked)
    }

    fn oldest_waiter_turn(&self) -> Option<String> {
        self.waiting
            .iter()
            .min_by_key(|(_, waiter)| waiter.order)
            .map(|(turn, _)| turn.clone())
    }

    fn current_model(&self) -> Option<&Model> {
        self.model
            .as_deref()
            .and_then(|id| self.catalog.iter().find(|entry| entry.id == id))
            .or_else(|| self.catalog.iter().find(|entry| entry.active))
            .or_else(|| self.catalog.iter().find(|entry| entry.default))
            .or_else(|| self.catalog.first())
    }
}

fn reconcile_effort(session: &mut Session) {
    let Some(effort) = session.effort.as_deref() else {
        return;
    };
    if effort == DEFAULT_EFFORT {
        return;
    }
    let supported = session
        .current_model()
        .is_some_and(|model| model.efforts.iter().any(|tier| tier == effort));
    if !supported {
        session.effort = None;
    }
}

struct Waiter {
    done: oneshot::Sender<Ended>,
    usage: Option<Usage>,
    order: u64,
    submitted: bool,
    acked: bool,
    cancelled: bool,
}

struct PreparedPrompt {
    session_id: String,
    command: String,
    prompt: Vec<ContentBlock>,
    ended: oneshot::Receiver<Ended>,
    ticket: GateTicket,
}

struct AdoptedSession {
    id: String,
    modes: SessionModeState,
    options: Vec<SessionConfigOption>,
    meta: Option<serde_json::Map<String, Value>>,
}

fn posture_is_allow_all(permission_profile: Option<&str>, approval_axis: Option<&str>) -> bool {
    approval_axis == Some("allowAll")
        || (approval_axis.is_none() && permission_profile == Some(":unrestricted"))
}

fn posture_meta(
    permission_profile: Option<&str>,
    approval_axis: Option<&str>,
) -> Option<serde_json::Map<String, Value>> {
    if permission_profile.is_none() && approval_axis.is_none() {
        return None;
    }
    let mut muse = serde_json::Map::new();
    if let Some(profile) = permission_profile {
        muse.insert("permissionProfile".to_string(), json!(profile));
    }
    if let Some(axis) = approval_axis {
        muse.insert("approvalAxis".to_string(), json!(axis));
    }
    let mut meta = serde_json::Map::new();
    meta.insert("muse".to_string(), Value::Object(muse));
    Some(meta)
}

/// How a turn ended, as the prompt waiting on it needs to know.
enum Ended {
    Completed(Option<Usage>),
    Cancelled,
    Failed { kind: String, message: String },
}

impl Bridge {
    fn host_version(&self) -> String {
        let v = lock(&self.host).version.clone();
        if v.is_empty() {
            "unknown".to_string()
        } else {
            v
        }
    }

    fn warn_once(&self, key: &str, message: impl AsRef<str>) {
        if lock(&self.warned).insert(key.to_string()) {
            crate::log_line(&format!("muse-acp: {}", message.as_ref()));
        }
    }

    fn shape_drift(&self, method: &str, field: &str) -> Error {
        Error::internal_error().data(json!(format!(
            "muse serve {} answered {method} without {field}; this muse-acp may be too old for it",
            self.host_version()
        )))
    }

    async fn initialize(&self, request: InitializeRequest) -> Result<InitializeResponse, Error> {
        let client = json!({
            // MSP wants a machine identifier here: lowercase, digits, underscores.
            "clientInfo": {"name": "muse_acp", "version": env!("CARGO_PKG_VERSION")},
            // An ACP client has no dialog for Muse's own questions; declining
            // them makes Muse settle without asking rather than wait forever.
            // `experimentalApi` is needed for subscription usage and account checks.
            "capabilities": {
                "requestedCapabilities": ["sessionMcp"],
                "userInputDialogs": false,
                "experimentalApi": true,
            },
        });
        let host = self
            .msp
            .request_within("initialize", client, TIMEOUT_INITIALIZE)
            .await
            .map_err(refused)?;
        let muse_version = host
            .pointer("/serverInfo/version")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_string();
        let schema_version = host.pointer("/schema/version").and_then(Value::as_u64);
        match schema_version {
            Some(1) => {}
            Some(other) => {
                let message = format!(
                    "Muse Code {muse_version} speaks MSP schema {other}; this muse-acp speaks 1. Update muse-acp."
                );
                crate::log_line(&format!("muse-acp: {message}"));
                return Err(Error::new(-32603, message));
            }
            None => {
                let message = format!(
                    "Muse Code {muse_version} answered initialize without schema.version; this muse-acp may be too old for it."
                );
                crate::log_line(&format!("muse-acp: {message}"));
                return Err(Error::new(-32603, message));
            }
        }
        if let Some(epoch) = host
            .pointer("/schema/compatibilityEpoch")
            .and_then(Value::as_u64)
            && epoch != 0
        {
            let message = format!(
                "Muse Code {muse_version} speaks MSP schema 1 (compatibility epoch {epoch}); this muse-acp speaks epoch 0. Update muse-acp."
            );
            crate::log_line(&format!("muse-acp: {message}"));
            return Err(Error::new(-32603, message));
        }
        if let (Some(actual), Some(minimum)) =
            (parse_version(&muse_version), parse_version(MIN_MUSE))
            && actual < minimum
        {
            let message = format!(
                "Muse Code {muse_version} is older than {MIN_MUSE}. Run `muse` once to update it."
            );
            crate::log_line(&format!("muse-acp: {message}"));
            return Err(Error::new(-32603, message));
        }

        let experimental_api = host
            .get("experimentalApi")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if !experimental_api {
            self.warn_once(
                "experimentalApi:false",
                format!(
                    "muse serve {muse_version} declined experimentalApi; plan usage and account checks are disabled"
                ),
            );
        }
        let fingerprint = host
            .pointer("/schema/fingerprint")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let experimental_fingerprint = host
            .pointer("/schema/experimentalFingerprint")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let ephemeral = host.get("sessionDurability").and_then(Value::as_str) == Some("ephemeral");
        let fp_mismatch = !fingerprint.is_empty() && fingerprint != TESTED_FINGERPRINT;
        let exp_fp_mismatch = experimental_api
            && !experimental_fingerprint.is_empty()
            && experimental_fingerprint != TESTED_EXPERIMENTAL_FINGERPRINT;
        if muse_version != TESTED_MUSE || fp_mismatch || exp_fp_mismatch {
            let shown_fp = if fingerprint.is_empty() {
                "unknown"
            } else {
                &fingerprint
            };
            self.warn_once(
                "host:version_mismatch",
                format!(
                    "running on Muse {muse_version} (schema {shown_fp}); tested on {TESTED_MUSE}"
                ),
            );
        }

        *lock(&self.host) = HostInfo {
            version: muse_version.clone(),
            schema_version: 1,
            fingerprint,
            experimental_fingerprint,
            experimental_api,
            ephemeral,
        };
        self.msp.notify("initialized", None);
        *lock(&self.granted) = host
            .get("grantedCapabilities")
            .and_then(Value::as_array)
            .map(|names| {
                names
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();

        let login = AuthMethodTerminal::new(LOGIN_METHOD, "Log in with Meta")
            .description(
                "Runs `muse login`: approve the code it shows in your browser.".to_string(),
            )
            .args(vec!["login".to_string()])
            .env(HashMap::from([(
                crate::LOGIN_ENV.to_string(),
                "1".to_string(),
            )]));
        let mut meta = serde_json::Map::new();
        meta.insert("steering".to_string(), json!({"supported": true}));
        let mut agent_meta = serde_json::Map::new();
        agent_meta.insert(
            "muse".to_string(),
            json!({"version": muse_version, "schema": 1}),
        );
        let version = request.protocol_version.min(ProtocolVersion::V1);
        Ok(
            InitializeResponse::new(version)
                .agent_capabilities(
                    AgentCapabilities::new()
                        .load_session(true)
                        .prompt_capabilities(
                            PromptCapabilities::new().image(true).embedded_context(true),
                        )
                        .mcp_capabilities(McpCapabilities::new().http(true))
                        .session_capabilities(
                            SessionCapabilities::new()
                                .list(SessionListCapabilities::new())
                                .resume(SessionResumeCapabilities::new())
                                .additional_directories(
                                    SessionAdditionalDirectoriesCapabilities::new(),
                                ),
                        ),
                )
                .auth_methods(vec![AuthMethod::Terminal(login)])
                .agent_info(
                    Implementation::new("muse-acp", env!("CARGO_PKG_VERSION"))
                        .title("Muse Code".to_string())
                        .meta(agent_meta),
                )
                .meta(meta),
        )
    }

    async fn authenticate(
        &self,
        request: AuthenticateRequest,
    ) -> Result<AuthenticateResponse, Error> {
        if request.method_id.0.as_ref() != LOGIN_METHOD {
            return Err(Error::invalid_params().data(json!(format!(
                "unknown authentication method `{}`",
                request.method_id.0
            ))));
        }
        if lock(&self.host).experimental_api
            && let Some(account) = self.read_account().await
            && account.is_logged_out()
        {
            return Err(auth_required_error());
        }
        Ok(AuthenticateResponse::new())
    }

    async fn read_account(&self) -> Option<AccountStatus> {
        let result = self
            .msp
            .request_within("account/read", json!({}), TIMEOUT_QUERY)
            .await
            .ok()?;
        let state = result.get("state").and_then(Value::as_str)?.to_string();
        let credential_required = result.get("credentialRequired").and_then(Value::as_bool);
        let label = result
            .get("label")
            .and_then(Value::as_str)
            .map(str::to_string);
        Some(AccountStatus {
            state,
            credential_required,
            label,
        })
    }

    /// Permission profile to pass to MSP on durable hosts. Ephemeral hosts
    /// (`--no-session-log`) refuse any `permissionProfile` (`permission_profile_ephemeral_fixed`).
    fn desired_permission_profile(&self, mode: Option<&str>) -> Option<&'static str> {
        if lock(&self.host).ephemeral {
            return None;
        }
        match mode {
            Some("allowAll") if self.options.disable_sandbox => Some(":unrestricted"),
            Some("allowAll") => None,
            _ => Some(":ask-me"),
        }
    }

    async fn new_session(&self, request: NewSessionRequest) -> Result<NewSessionResponse, Error> {
        let opening = self.opening(
            request.cwd,
            &request.additional_directories,
            &request.mcp_servers,
        )?;
        let mut params = json!({"commandId": command_id(), "workspaceRoots": opening.roots});
        if let Some(config) = &opening.config {
            params["config"] = config.clone();
        }
        if let Some(profile) = self.desired_permission_profile(None) {
            params["permissionProfile"] = json!(profile);
        }
        let started = self
            .msp
            .request_within("session/start", params, TIMEOUT_SESSION_OPEN)
            .await
            .map_err(refused)?;
        let session = started.get("session").unwrap_or(&Value::Null);
        let adopted = self.adopt(session, "session/start", opening, false).await?;
        let mut resp = NewSessionResponse::new(adopted.id)
            .modes(adopted.modes)
            .config_options(adopted.options);
        if let Some(meta) = adopted.meta {
            resp = resp.meta(meta);
        }
        Ok(resp)
    }

    /// Reopens a stored conversation and replays it to the client before
    /// answering, as `session/load` promises.
    async fn load_session(
        &self,
        request: LoadSessionRequest,
        cx: &ConnectionTo<Client>,
    ) -> Result<LoadSessionResponse, Error> {
        let session_id = request.session_id.0.to_string();
        validate_session_id(&session_id)?;
        let opening = self.opening(
            request.cwd,
            &request.additional_directories,
            &request.mcp_servers,
        )?;
        let placeholder = self.begin_reopen(&session_id, opening.clone())?;
        let resumed = match self
            .resume(&session_id, opening.config.clone(), true, None)
            .await
        {
            Ok(resumed) => resumed,
            Err(error) => {
                if let Some(token) = placeholder {
                    self.remove_placeholder(&session_id, token);
                }
                return Err(error);
            }
        };
        let items = resumed
            .pointer("/history/items")
            .and_then(Value::as_array)
            .or_else(|| {
                resumed
                    .pointer("/history/snapshot/state/items")
                    .and_then(Value::as_array)
            });
        for item in items.map(Vec::as_slice).unwrap_or_default() {
            for update in translate::replay(item) {
                send(cx, &session_id, update);
            }
        }
        let session = resumed.get("session").unwrap_or(&Value::Null);
        let adopted = match self.adopt(session, "session/resume", opening, true).await {
            Ok(adopted) => adopted,
            Err(error) => {
                if let Some(token) = placeholder {
                    self.remove_placeholder(&session_id, token);
                }
                return Err(error);
            }
        };
        let mut resp = LoadSessionResponse::new()
            .modes(adopted.modes)
            .config_options(adopted.options);
        if let Some(meta) = adopted.meta {
            resp = resp.meta(meta);
        }
        Ok(resp)
    }

    /// Reopens a stored conversation without replaying it: the client keeps
    /// its own transcript.
    async fn resume_session(
        &self,
        request: ResumeSessionRequest,
    ) -> Result<ResumeSessionResponse, Error> {
        let session_id = request.session_id.0.to_string();
        validate_session_id(&session_id)?;
        let opening = self.opening(
            request.cwd,
            &request.additional_directories,
            &request.mcp_servers,
        )?;
        let placeholder = self.begin_reopen(&session_id, opening.clone())?;
        let resumed = match self
            .resume(&session_id, opening.config.clone(), false, None)
            .await
        {
            Ok(resumed) => resumed,
            Err(error) => {
                if let Some(token) = placeholder {
                    self.remove_placeholder(&session_id, token);
                }
                return Err(error);
            }
        };
        let session = resumed.get("session").unwrap_or(&Value::Null);
        let adopted = match self.adopt(session, "session/resume", opening, true).await {
            Ok(adopted) => adopted,
            Err(error) => {
                if let Some(token) = placeholder {
                    self.remove_placeholder(&session_id, token);
                }
                return Err(error);
            }
        };
        let mut resp = ResumeSessionResponse::new()
            .modes(adopted.modes)
            .config_options(adopted.options);
        if let Some(meta) = adopted.meta {
            resp = resp.meta(meta);
        }
        Ok(resp)
    }

    /// Guards against clobbering an in-flight prompt (C8) and pre-registers an
    /// unloaded session before `session/resume` so re-issued approvals are never
    /// dropped (C1). Returns a placeholder token only if inserted here.
    fn begin_reopen(&self, session_id: &str, opening: Opening) -> Result<Option<u64>, Error> {
        let mut sessions = lock(&self.sessions);
        if let Some(existing) = sessions.get(session_id) {
            if !existing.waiting.is_empty() {
                return Err(Error::invalid_params().data(json!(format!(
                    "session {session_id} already has a prompt running"
                ))));
            }
            return Ok(None);
        }
        let token = self.next_placeholder.fetch_add(1, Ordering::Relaxed) + 1;
        sessions.insert(
            session_id.to_string(),
            Session {
                placeholder: Some(token),
                opening,
                roots_pending: true,
                ..Session::default()
            },
        );
        Ok(Some(token))
    }

    fn remove_placeholder(&self, session_id: &str, token: u64) {
        let mut sessions = lock(&self.sessions);
        if sessions
            .get(session_id)
            .is_some_and(|session| session.placeholder == Some(token))
        {
            sessions.remove(session_id);
        }
    }

    async fn resume(
        &self,
        session_id: &str,
        config: Option<Value>,
        with_history: bool,
        mode: Option<&str>,
    ) -> Result<Value, Error> {
        let mut params = json!({
            "commandId": command_id(),
            "sessionId": session_id,
            "excludeItems": !with_history,
        });
        if with_history {
            // `auto` lets Muse step down from inline to snapshot/none before overflowing the frame bound.
            params["history"] = json!("auto");
        }
        if let Some(config) = config {
            params["config"] = config;
        }
        if let Some(profile) = self.desired_permission_profile(mode) {
            params["permissionProfile"] = json!(profile);
        }
        self.msp
            .request_within("session/resume", params, TIMEOUT_SESSION_OPEN)
            .await
            .map_err(|error| {
                if matches!(error.kind(), Some("sessionNotFound" | "notFound"))
                    || error.code == -32020
                {
                    Error::new(-32002, format!("Muse has no session {session_id}"))
                } else {
                    refused(error)
                }
            })
    }

    async fn list_sessions(
        &self,
        request: ListSessionsRequest,
    ) -> Result<ListSessionsResponse, Error> {
        let filter_cwd = match request.cwd.as_deref() {
            Some(path) => Some(validate_directory(path)?),
            None => None,
        };
        let mut params = json!({});
        if let Some(cursor) = request.cursor {
            params["cursor"] = json!(cursor);
        }
        if let Some(cwd) = &filter_cwd {
            params["workspaceRoot"] = json!(cwd.display().to_string());
        }
        let result = self
            .msp
            .request_within("session/list", params, TIMEOUT_QUERY)
            .await
            .map_err(refused)?;
        let mut sessions = Vec::new();
        for entry in result
            .get("sessions")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or_default()
        {
            let Some(session_id) = entry.get("sessionId").and_then(Value::as_str) else {
                continue;
            };
            let Some(root_str) = entry
                .get("workspaceRoot")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            let root = PathBuf::from(root_str);
            if let Some(expected) = &filter_cwd {
                let actual = std::fs::canonicalize(&root)
                    .map(strip_verbatim_prefix)
                    .unwrap_or_else(|_| root.clone());
                if &actual != expected {
                    continue;
                }
            }
            let title = ["title", "name"]
                .into_iter()
                .find_map(|key| {
                    entry
                        .get(key)
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                })
                .or_else(|| {
                    entry
                        .get("firstUserPrompt")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(|prompt| truncate_chars(prompt, 80))
                });
            let updated_at = entry
                .get("lastActivityAt")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let mut info = SessionInfo::new(session_id.to_string(), root);
            if let Some(title) = title {
                info = info.title(title);
            }
            if let Some(updated_at) = updated_at {
                info = info.updated_at(updated_at);
            }
            sessions.push(info);
        }
        let next_cursor = result
            .get("nextCursor")
            .and_then(Value::as_str)
            .map(str::to_string);
        let mut resp = ListSessionsResponse::new(sessions);
        if let Some(cursor) = next_cursor {
            resp = resp.next_cursor(cursor);
        }
        Ok(resp)
    }

    /// Records a session Muse just opened and answers with its pickers.
    async fn adopt(
        &self,
        session: &Value,
        source_method: &str,
        opening: Opening,
        roots_pending: bool,
    ) -> Result<AdoptedSession, Error> {
        let id = session
            .get("sessionId")
            .and_then(Value::as_str)
            .ok_or_else(|| self.shape_drift(source_method, "session.sessionId"))?
            .to_string();
        let permission_profile = session
            .pointer("/permissionState/profileId")
            .and_then(Value::as_str)
            .map(str::to_string);
        let approval_axis = session
            .pointer("/permissionState/axes/approval")
            .and_then(Value::as_str)
            .map(str::to_string);
        let mut mode = session
            .pointer("/approvalMode/mode")
            .and_then(Value::as_str)
            .unwrap_or("onRequest")
            .to_string();
        // Never report a stricter approval mode than the host's effective posture.
        if posture_is_allow_all(permission_profile.as_deref(), approval_axis.as_deref()) {
            mode = "allowAll".to_string();
        }
        let meta = posture_meta(permission_profile.as_deref(), approval_axis.as_deref());
        let model = session
            .get("modelId")
            .and_then(Value::as_str)
            .map(str::to_string);
        let running = session
            .get("activeTurnId")
            .and_then(Value::as_str)
            .map(str::to_string);

        // Register/update the session BEFORE awaiting model/list and account/read
        // so approvals Muse re-issues right after session/resume are never dropped (C1),
        // and preserve any live waiters/approvals if the session already existed (C8).
        let inserted_token = {
            let mut sessions = lock(&self.sessions);
            if let Some(existing) = sessions.get_mut(&id) {
                existing.opening = opening;
                existing.roots_pending = roots_pending;
                existing.mode = mode.clone();
                existing.permission_profile = permission_profile;
                existing.approval_axis = approval_axis;
                existing.model = model.clone();
                if existing.running.is_none() {
                    existing.running = running;
                }
                None
            } else {
                let token = self.next_placeholder.fetch_add(1, Ordering::Relaxed) + 1;
                sessions.insert(
                    id.clone(),
                    Session {
                        placeholder: Some(token),
                        opening,
                        roots_pending,
                        mode: mode.clone(),
                        permission_profile,
                        approval_axis,
                        model: model.clone(),
                        catalog: Vec::new(),
                        running,
                        ..Session::default()
                    },
                );
                Some(token)
            }
        };

        // The pickers are a convenience; a host that cannot list its models
        // still runs the conversation on its default.
        let (catalog, model_list_ok) = match self
            .msp
            .request_within("model/list", json!({"sessionId": id}), TIMEOUT_QUERY)
            .await
        {
            Ok(list) => (translate::models(&list), true),
            Err(error) => {
                crate::log_line(&format!("muse-acp: model/list failed: {error}"));
                (Vec::new(), false)
            }
        };
        let provider = session.get("providerId").and_then(Value::as_str);
        if lock(&self.host).experimental_api
            && provider != Some("echo")
            && let Some(account) = self.read_account().await
        {
            if account.is_logged_out() {
                if let Some(token) = inserted_token {
                    self.remove_placeholder(&id, token);
                }
                return Err(auth_required_error());
            }
            if model_list_ok && catalog.is_empty() {
                if let Some(token) = inserted_token {
                    self.remove_placeholder(&id, token);
                }
                return Err(Error::new(
                    -32603,
                    no_plan_message(account.label.as_deref()),
                ));
            }
        }
        let modes = translate::modes(&mode);
        let options = translate::config_options(&catalog, model.as_deref(), None);
        if let Some(stored) = lock(&self.sessions).get_mut(&id) {
            stored.placeholder = None;
            stored.catalog = catalog;
        }
        Ok(AdoptedSession {
            id,
            modes,
            options,
            meta,
        })
    }

    /// A session's directory, folders and MCP servers, as MSP takes them.
    fn opening(
        &self,
        cwd: PathBuf,
        additional: &[PathBuf],
        servers: &[McpServer],
    ) -> Result<Opening, Error> {
        let canonical_cwd = validate_directory(&cwd)?;
        let mut roots = vec![canonical_cwd.display().to_string()];
        for dir in additional {
            roots.push(validate_directory(dir)?.display().to_string());
        }
        let config = if servers.is_empty() {
            None
        } else if !lock(&self.granted).iter().any(|name| name == "sessionMcp") {
            crate::log_line(
                "muse-acp: this muse serve does not take MCP servers per session; ignoring them",
            );
            None
        } else {
            let servers: serde_json::Map<String, Value> =
                servers.iter().filter_map(translate::mcp_server).collect();
            Some(json!({"mcpServers": servers}))
        };
        Ok(Opening {
            cwd: canonical_cwd,
            roots,
            config,
        })
    }

    /// Takes a per-session FIFO ticket synchronously in the dispatch callback.
    fn enqueue_session(&self, session_id: &str) -> Result<GateTicket, Error> {
        let sessions = lock(&self.sessions);
        let session = sessions
            .get(session_id)
            .filter(|s| s.placeholder.is_none())
            .ok_or_else(|| unknown_session(session_id))?;
        Ok(GateTicket::enqueue(&session.gate))
    }

    /// Validates a prompt and registers its waiter synchronously before the
    /// prompt task is spawned so a cancel on the next frame is never lost.
    fn begin_prompt(&self, request: PromptRequest) -> Result<PreparedPrompt, Error> {
        let session_id = request.session_id.0.to_string();
        if let Err(message) = translate::validate_images(&request.prompt) {
            return Err(Error::invalid_params().data(json!(message)));
        }
        let mut sessions = lock(&self.sessions);
        let session = sessions
            .get_mut(&session_id)
            .filter(|s| s.placeholder.is_none())
            .ok_or_else(|| unknown_session(&session_id))?;
        let ticket = GateTicket::enqueue(&session.gate);
        let command = command_id();
        let (done, ended) = oneshot::channel();
        let order = session.next_waiter_order;
        session.next_waiter_order = order.wrapping_add(1);
        session.waiting.insert(
            command.clone(),
            Waiter {
                done,
                usage: None,
                order,
                submitted: false,
                acked: false,
                cancelled: false,
            },
        );
        Ok(PreparedPrompt {
            session_id,
            command,
            prompt: request.prompt,
            ended,
            ticket,
        })
    }

    async fn run_prompt(
        self: &Arc<Self>,
        prepared: PreparedPrompt,
    ) -> Result<PromptResponse, Error> {
        let PreparedPrompt {
            session_id,
            mut command,
            prompt,
            mut ended,
            mut ticket,
        } = prepared;
        // Wait for any earlier per-session mode/config changes or prompt submits
        // while staying immediately cancellable.
        tokio::select! {
            () = ticket.wait_turn() => {}
            ended_res = &mut ended => {
                drop(ticket);
                return self.finish_ended(&session_id, ended_res).await;
            }
        }
        let snapshot = {
            let sessions = lock(&self.sessions);
            sessions.get(&session_id).map(|session| {
                (
                    session.opening.clone(),
                    session.roots_pending,
                    session.mode.clone(),
                )
            })
        };
        let Some((opening, roots_pending, mut mode)) = snapshot else {
            drop(ticket);
            return self.finish_ended(&session_id, ended.await).await;
        };
        if !self.mark_submitted(&session_id, &command) {
            drop(ticket);
            return self.finish_ended(&session_id, ended.await).await;
        }
        let input = translate::turn_input(&prompt, &opening.cwd);
        let mut params = json!({
            "commandId": command,
            "sessionId": session_id,
            "input": input,
            "ifBusy": "queue",
        });
        if roots_pending {
            params["workspaceRoots"] = json!(opening.roots);
        }
        let mut started = {
            let bridge = self.clone();
            let req_params = params.clone();
            let mut start_fut = Box::pin(async move {
                bridge
                    .msp
                    .request_within("turn/start", req_params, TIMEOUT_TURN_SUBMIT)
                    .await
            });
            tokio::select! {
                res = &mut start_fut => res,
                ended_res = &mut ended => {
                    drop(ticket);
                    self.spawn_detached_turn_start(
                        session_id.clone(),
                        command.clone(),
                        matches!(ended_res, Ok(Ended::Cancelled)),
                        start_fut,
                    );
                    return self.finish_ended(&session_id, ended_res).await;
                }
            }
        };
        // Muse unloads a session that sits idle; the conversation is still on
        // disk, so it is reopened with what it was opened with and the turn
        // asked for again. The new command id keeps any record Muse kept of
        // the refused one from answering for it.
        if matches!(&started, Err(error) if error.kind() == Some("sessionNotLoaded")) {
            let retry = command_id();
            if !self.prepare_resume_retry(&session_id, &command, &retry) {
                drop(ticket);
                return self.finish_ended(&session_id, ended.await).await;
            }
            command = retry;
            params["commandId"] = json!(command);
            params["workspaceRoots"] = json!(opening.roots);
            if let Some(current_mode) = lock(&self.sessions)
                .get(&session_id)
                .map(|s| s.mode.clone())
            {
                mode = current_mode;
            }
            let resume_res = {
                let mut resume_fut =
                    Box::pin(self.resume(&session_id, opening.config, false, Some(&mode)));
                tokio::select! {
                    res = &mut resume_fut => res,
                    ended_res = &mut ended => {
                        drop(ticket);
                        return self.finish_ended(&session_id, ended_res).await;
                    }
                }
            };
            if let Err(error) = resume_res {
                let was_cancelled = self.forget_waiter(&session_id, &command);
                drop(ticket);
                if was_cancelled {
                    return Ok(PromptResponse::new(StopReason::Cancelled));
                }
                return Err(error);
            }
            if !self.mark_submitted(&session_id, &command) {
                drop(ticket);
                return self.finish_ended(&session_id, ended.await).await;
            }
            let bridge = self.clone();
            let mut start_fut = Box::pin(async move {
                bridge
                    .msp
                    .request_within("turn/start", params, TIMEOUT_TURN_SUBMIT)
                    .await
            });
            started = tokio::select! {
                res = &mut start_fut => res,
                ended_res = &mut ended => {
                    drop(ticket);
                    self.spawn_detached_turn_start(
                        session_id.clone(),
                        command.clone(),
                        matches!(ended_res, Ok(Ended::Cancelled)),
                        start_fut,
                    );
                    return self.finish_ended(&session_id, ended_res).await;
                }
            };
        }
        // Release the per-session gate once turn submission has settled so
        // subsequent settings or queued prompts are not blocked by turn execution.
        drop(ticket);
        match started {
            Ok(result) => {
                let turn = match result.get("turnId").and_then(Value::as_str) {
                    Some(turn) => turn.to_string(),
                    None => {
                        self.warn_once(
                            "missing:turn/start.turnId",
                            format!(
                                "muse serve {} answered turn/start without turnId; falling back to commandId",
                                self.host_version()
                            ),
                        );
                        command.clone()
                    }
                };
                let cancelled_in_flight = {
                    let mut sessions = lock(&self.sessions);
                    if let Some(session) = sessions.get_mut(&session_id) {
                        session.roots_pending = false;
                        if turn != command
                            && let Some(waiter) = session.waiting.remove(&command)
                        {
                            session.unprompted.remove(&turn);
                            session.waiting.insert(turn.clone(), waiter);
                        }
                        if let Some(early_usage) = session.early_usage.remove(&turn)
                            && let Some(waiter) = session.waiting.get_mut(&turn)
                            && waiter.usage.is_none()
                        {
                            waiter.usage = Some(early_usage);
                        }
                        if let Some(early_end) = session.early_completed.remove(&turn) {
                            session.unprompted.remove(&turn);
                            if let Some(waiter) = session.waiting.remove(&turn) {
                                let _ = waiter.done.send(early_end);
                            }
                            false
                        } else if let Some(waiter) = session.waiting.get_mut(&turn) {
                            waiter.acked = true;
                            waiter.cancelled
                        } else if session.abandoned.contains(&command)
                            || session.abandoned.contains(&turn)
                        {
                            // Already abandoned by the 10s cancel timer while turn/start was in flight.
                            session.abandoned.insert(turn.clone());
                            true
                        } else {
                            // Fast turn already completed before turn/start's ack was handled.
                            false
                        }
                    } else {
                        false
                    }
                };
                if cancelled_in_flight {
                    let bridge = self.clone();
                    let sid = session_id.clone();
                    let turn_to_stop = turn.clone();
                    tokio::spawn(async move {
                        bridge.interrupt_turn(&sid, &turn_to_stop).await;
                    });
                }
            }
            Err(error) => {
                let timed_out = error.kind() == Some("timeout");
                let was_cancelled = {
                    let mut sessions = lock(&self.sessions);
                    if let Some(session) = sessions.get_mut(&session_id) {
                        let removed = session.waiting.remove(&command);
                        let cancelled = removed.as_ref().is_some_and(|w| w.cancelled)
                            || (removed.is_none() && session.abandoned.contains(&command));
                        if timed_out {
                            session.abandoned.insert(command.clone());
                        }
                        cancelled
                    } else {
                        false
                    }
                };
                if timed_out {
                    let bridge = self.clone();
                    let sid = session_id.clone();
                    let cmd = command.clone();
                    tokio::spawn(async move {
                        bridge.interrupt_turn(&sid, &cmd).await;
                    });
                }
                if was_cancelled {
                    return Ok(PromptResponse::new(StopReason::Cancelled));
                }
                return Err(refused(error));
            }
        }
        self.finish_ended(&session_id, ended.await).await
    }

    fn spawn_detached_turn_start<F>(
        self: &Arc<Self>,
        session_id: String,
        command: String,
        cancelled: bool,
        start_fut: F,
    ) where
        F: std::future::Future<Output = Result<Value, RpcError>> + Send + 'static,
    {
        let bridge = self.clone();
        tokio::spawn(async move {
            match start_fut.await {
                Ok(result) => {
                    let turn = result
                        .get("turnId")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                        .unwrap_or_else(|| command.clone());
                    let should_interrupt = {
                        let mut sessions = lock(&bridge.sessions);
                        if let Some(session) = sessions.get_mut(&session_id) {
                            session.roots_pending = false;
                            if cancelled
                                || session.abandoned.contains(&command)
                                || session.abandoned.contains(&turn)
                            {
                                session.abandoned.insert(turn.clone());
                                true
                            } else {
                                false
                            }
                        } else {
                            cancelled
                        }
                    };
                    if should_interrupt {
                        bridge.interrupt_turn(&session_id, &turn).await;
                    }
                }
                Err(error) if error.kind() == Some("timeout") && cancelled => {
                    if let Some(session) = lock(&bridge.sessions).get_mut(&session_id) {
                        session.abandoned.insert(command.clone());
                    }
                    bridge.interrupt_turn(&session_id, &command).await;
                }
                Err(_) => {}
            }
        });
    }

    async fn finish_ended(
        &self,
        session_id: &str,
        ended_res: Result<Ended, oneshot::error::RecvError>,
    ) -> Result<PromptResponse, Error> {
        match ended_res {
            Ok(Ended::Completed(usage)) => {
                Ok(PromptResponse::new(StopReason::EndTurn).usage(usage))
            }
            Ok(Ended::Cancelled) => Ok(PromptResponse::new(StopReason::Cancelled)),
            Ok(Ended::Failed { kind, .. }) if kind == "stepLimit" => {
                Ok(PromptResponse::new(StopReason::MaxTurnRequests))
            }
            Ok(Ended::Failed { kind, message }) if is_auth_failure(&kind, &message) => {
                if lock(&self.host).experimental_api
                    && let Some(account) = self.read_account().await
                    && account.state != "loggedOut"
                    && let Ok(list) = self
                        .msp
                        .request_within(
                            "model/list",
                            json!({"sessionId": session_id}),
                            TIMEOUT_QUERY,
                        )
                        .await
                    && translate::models(&list).is_empty()
                {
                    return Err(Error::new(
                        -32603,
                        no_plan_message(account.label.as_deref()),
                    ));
                }
                Err(Error::auth_required().data(json!(message)))
            }
            Ok(Ended::Failed { message, .. }) => Err(Error::new(-32603, message)),
            Err(_) => Err(Error::new(-32603, "muse serve has exited")),
        }
    }

    fn mark_submitted(&self, session_id: &str, command: &str) -> bool {
        let mut sessions = lock(&self.sessions);
        let Some(session) = sessions.get_mut(session_id) else {
            return false;
        };
        let Some(waiter) = session.waiting.get_mut(command) else {
            return false;
        };
        if waiter.cancelled {
            let waiter = session.waiting.remove(command).unwrap();
            let _ = waiter.done.send(Ended::Cancelled);
            return false;
        }
        waiter.submitted = true;
        true
    }

    fn prepare_resume_retry(&self, session_id: &str, from: &str, to: &str) -> bool {
        let mut sessions = lock(&self.sessions);
        let Some(session) = sessions.get_mut(session_id) else {
            return false;
        };
        let Some(mut waiter) = session.waiting.remove(from) else {
            return false;
        };
        if waiter.cancelled {
            let _ = waiter.done.send(Ended::Cancelled);
            return false;
        }
        waiter.submitted = false;
        waiter.acked = false;
        session.unprompted.remove(to);
        session.waiting.insert(to.to_string(), waiter);
        true
    }

    fn forget_waiter(&self, session_id: &str, turn: &str) -> bool {
        if let Some(session) = lock(&self.sessions).get_mut(session_id) {
            return session
                .waiting
                .remove(turn)
                .is_none_or(|waiter| waiter.cancelled);
        }
        false
    }

    /// Puts a line into the turn Muse is running. MSP names the turn it means
    /// (`expectedTurnId`), so a line meant for one turn can never land in the
    /// next; a turn that ended first leaves the line for a prompt of its own.
    async fn steer(&self, request: SteerRequest) -> Result<SteerResponse, Error> {
        if let Err(message) = translate::validate_images(&request.prompt) {
            return Err(Error::invalid_params().data(json!(message)));
        }
        let (target_turn, cwd) = {
            let sessions = lock(&self.sessions);
            let session = sessions
                .get(&request.session_id)
                .filter(|s| s.placeholder.is_none())
                .ok_or_else(|| unknown_session(&request.session_id))?;
            let turn = session
                .running
                .clone()
                .or_else(|| session.oldest_waiter_turn());
            (turn, session.opening.cwd.clone())
        };
        let prompt_required = SteerResponse {
            outcome: "promptRequired".to_string(),
            reason: Some("noRunningTurn".to_string()),
        };
        let Some(turn) = target_turn else {
            return Ok(prompt_required);
        };
        let params = json!({
            "commandId": command_id(),
            "sessionId": request.session_id,
            "expectedTurnId": turn,
            "input": translate::turn_input(&request.prompt, &cwd),
        });
        match self
            .msp
            .request_within("turn/steer", params, TIMEOUT_TURN_SUBMIT)
            .await
        {
            Ok(_) => Ok(SteerResponse {
                outcome: "injected".to_string(),
                reason: None,
            }),
            Err(_) => Ok(prompt_required),
        }
    }

    async fn plan_usage(&self, _request: PlanUsageRequest) -> Result<PlanUsageResponse, Error> {
        if !lock(&self.host).experimental_api {
            return Ok(PlanUsageResponse {
                plan_usage: None,
                reason: Some("unsupported".to_string()),
            });
        }
        if let Some(plan) = lock(&self.last_plan).clone() {
            return Ok(PlanUsageResponse {
                plan_usage: Some(plan),
                reason: None,
            });
        }
        match self
            .msp
            .request_within("usage/read", json!({}), TIMEOUT_QUERY)
            .await
        {
            Ok(result) => {
                let mapped = result.get("usage").and_then(translate::plan_usage);
                if let Some(plan) = mapped {
                    *lock(&self.last_plan) = Some(plan.clone());
                    Ok(PlanUsageResponse {
                        plan_usage: Some(plan),
                        reason: None,
                    })
                } else {
                    Ok(PlanUsageResponse {
                        plan_usage: None,
                        reason: Some("notObservedYet".to_string()),
                    })
                }
            }
            Err(_) => Ok(PlanUsageResponse {
                plan_usage: None,
                reason: Some("notObservedYet".to_string()),
            }),
        }
    }

    fn cancel(self: &Arc<Self>, session_id: &str) {
        let mut to_interrupt: Vec<(String, u64)> = Vec::new();
        {
            let mut sessions = lock(&self.sessions);
            let Some(session) = sessions.get_mut(session_id) else {
                return;
            };
            let unsubmitted: Vec<String> = session
                .waiting
                .iter()
                .filter(|(_, waiter)| !waiter.submitted)
                .map(|(turn, _)| turn.clone())
                .collect();
            for turn in unsubmitted {
                if let Some(waiter) = session.waiting.remove(&turn) {
                    let _ = waiter.done.send(Ended::Cancelled);
                }
            }
            for (turn, waiter) in session.waiting.iter_mut() {
                waiter.cancelled = true;
                to_interrupt.push((turn.clone(), waiter.order));
            }
        }
        for (turn, waiter_order) in to_interrupt {
            let bridge = self.clone();
            let sid = session_id.to_string();
            tokio::spawn(async move {
                tokio::time::sleep(TIMEOUT_CANCEL_CONFIRM).await;
                let mut sessions = lock(&bridge.sessions);
                let Some(session) = sessions.get_mut(&sid) else {
                    return;
                };
                // Look up by stable waiter order so rekeying commandId -> turnId
                // never orphans the fallback timer.
                let current_turn = session
                    .waiting
                    .iter()
                    .find(|(_, waiter)| waiter.order == waiter_order)
                    .map(|(key, _)| key.clone());
                if let Some(turn_id) = current_turn
                    && let Some(waiter) = session.waiting.remove(&turn_id)
                {
                    if session.running.as_deref() == Some(turn_id.as_str()) {
                        session.running = None;
                    }
                    session.abandoned.insert(turn_id.clone());
                    let _ = waiter.done.send(Ended::Cancelled);
                    crate::log_line(&format!(
                        "muse-acp: muse serve did not confirm the stop of {turn_id} within {}s",
                        TIMEOUT_CANCEL_CONFIRM.as_secs()
                    ));
                }
            });
            let bridge = self.clone();
            let sid = session_id.to_string();
            tokio::spawn(async move {
                bridge.interrupt_turn(&sid, &turn).await;
            });
        }
    }

    async fn interrupt_turn(&self, session_id: &str, turn: &str) {
        let params = json!({
            "commandId": command_id(),
            "sessionId": session_id,
            "turnId": turn,
        });
        if let Err(error) = self
            .msp
            .request_within("turn/interrupt", params, TIMEOUT_CONTROL)
            .await
        {
            crate::log_line(&format!("muse-acp: turn/interrupt failed: {error}"));
        }
    }

    async fn set_mode(
        &self,
        request: SetSessionModeRequest,
        mut ticket: GateTicket,
    ) -> Result<SetSessionModeResponse, Error> {
        ticket.wait_turn().await;
        let session_id = request.session_id.0.to_string();
        let mode = request.mode_id.0.to_string();
        let (current_mode, current_profile, current_axis) = {
            let sessions = lock(&self.sessions);
            let session = sessions
                .get(&session_id)
                .filter(|s| s.placeholder.is_none())
                .ok_or_else(|| unknown_session(&session_id))?;
            (
                session.mode.clone(),
                session.permission_profile.clone(),
                session.approval_axis.clone(),
            )
        };
        let (ephemeral, experimental_api) = {
            let host = lock(&self.host);
            (host.ephemeral, host.experimental_api)
        };
        let wants_strict = mode != "allowAll";
        if ephemeral && wants_strict {
            return Err(Error::invalid_params().data(json!(
                "This muse serve host is ephemeral (--no-session-log), so permissions are locked to Allow all and cannot be tightened."
            )));
        }
        let currently_allow_all = current_mode == "allowAll"
            || posture_is_allow_all(current_profile.as_deref(), current_axis.as_deref());
        let target_profile = self.desired_permission_profile(Some(&mode));
        let needs_profile_tighten = wants_strict
            && (currently_allow_all
                || (target_profile.is_some() && current_profile.as_deref() != target_profile));

        // When tightening, apply the stricter permission profile first so a
        // failure or timeout never leaves the host permissive while claiming otherwise.
        if needs_profile_tighten {
            let profile = target_profile.unwrap_or(":ask-me");
            if !experimental_api {
                if currently_allow_all {
                    return Err(Error::new(
                        -32603,
                        "muse serve declined experimentalApi, so permissions cannot be tightened away from Allow all",
                    ));
                }
            } else {
                let profile_params = json!({
                    "commandId": command_id(),
                    "sessionId": session_id,
                    "profileId": profile,
                });
                let result = self
                    .msp
                    .request_within(
                        "session/setPermissionProfile",
                        profile_params,
                        TIMEOUT_SETTING,
                    )
                    .await
                    .map_err(refused)?;
                self.msp.flush_events().await;
                let new_profile = result
                    .pointer("/permissionState/profileId")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .or_else(|| Some(profile.to_string()));
                let new_axis = result
                    .pointer("/permissionState/axes/approval")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                if posture_is_allow_all(new_profile.as_deref(), new_axis.as_deref()) {
                    return Err(Error::new(
                        -32603,
                        "muse serve kept Allow all posture after session/setPermissionProfile",
                    ));
                }
                if let Some(session) = lock(&self.sessions).get_mut(&session_id) {
                    session.permission_profile = new_profile;
                    session.approval_axis = new_axis;
                }
            }
        }

        let params = json!({"commandId": command_id(), "sessionId": session_id, "mode": mode});
        self.msp
            .request_within("session/setApprovalMode", params, TIMEOUT_SETTING)
            .await
            .map_err(refused)?;
        // Record the new mode immediately after setApprovalMode succeeds so a
        // profile-changed notice emitted during the loosen switch below does
        // not see the old strict mode and snap the profile back to :ask-me.
        if let Some(session) = lock(&self.sessions).get_mut(&session_id) {
            session.mode = mode.clone();
        }
        self.msp.flush_events().await;

        // Loosening to Allow all with --disable-sandbox also switches the profile.
        if !wants_strict
            && let Some(profile) = target_profile
            && current_profile.as_deref() != Some(profile)
            && experimental_api
        {
            let profile_params = json!({
                "commandId": command_id(),
                "sessionId": session_id,
                "profileId": profile,
            });
            match self
                .msp
                .request_within(
                    "session/setPermissionProfile",
                    profile_params,
                    TIMEOUT_SETTING,
                )
                .await
            {
                Ok(result) => {
                    self.msp.flush_events().await;
                    if let Some(session) = lock(&self.sessions).get_mut(&session_id) {
                        session.permission_profile = result
                            .pointer("/permissionState/profileId")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                            .or_else(|| Some(profile.to_string()));
                        session.approval_axis = result
                            .pointer("/permissionState/axes/approval")
                            .and_then(Value::as_str)
                            .map(str::to_string);
                    }
                }
                Err(error) if error.kind() == Some("methodNotFound") || error.code == -32601 => {
                    self.warn_once(
                        "missing:session/setPermissionProfile",
                        format!(
                            "muse serve {} does not support session/setPermissionProfile; posture will apply on next resume",
                            self.host_version()
                        ),
                    );
                }
                Err(error) => return Err(refused(error)),
            }
        }

        let meta = lock(&self.sessions).get(&session_id).and_then(|session| {
            posture_meta(
                session.permission_profile.as_deref(),
                session.approval_axis.as_deref(),
            )
        });
        let mut resp = SetSessionModeResponse::new();
        if let Some(meta) = meta {
            resp = resp.meta(meta);
        }
        Ok(resp)
    }

    async fn set_config(
        &self,
        request: SetSessionConfigOptionRequest,
        mut ticket: GateTicket,
    ) -> Result<SetSessionConfigOptionResponse, Error> {
        ticket.wait_turn().await;
        let session_id = request.session_id.0.to_string();
        if lock(&self.sessions)
            .get(&session_id)
            .is_none_or(|s| s.placeholder.is_some())
        {
            return Err(unknown_session(&session_id));
        }
        let value = request
            .value
            .as_value_id()
            .map(|value| value.0.to_string())
            .ok_or_else(|| Error::invalid_params().data(json!("expected a choice")))?;
        match request.config_id.0.as_ref() {
            MODEL_CONFIG => {
                let model = lock(&self.sessions)
                    .get(&session_id)
                    .and_then(|session| {
                        session
                            .catalog
                            .iter()
                            .find(|model| model.id == value)
                            .cloned()
                    })
                    .ok_or_else(|| {
                        Error::invalid_params().data(json!(format!("unknown model {value}")))
                    })?;
                let params = json!({
                    "commandId": command_id(),
                    "sessionId": session_id,
                    "model": translate::model_selection(&model),
                });
                self.msp
                    .request_within("session/setModel", params, TIMEOUT_SETTING)
                    .await
                    .map_err(refused)?;
                // Drain earlier host notifications (session/modelChanged) so
                // ConfigOptionUpdate reaches the client before the response.
                self.msp.flush_events().await;
                if let Some(session) = lock(&self.sessions).get_mut(&session_id) {
                    session.model = Some(value);
                    reconcile_effort(session);
                }
            }
            EFFORT_CONFIG => {
                let wire_tier = if value == DEFAULT_EFFORT {
                    // MSP 1.4.25 `session/setReasoningEffort` requires a concrete tier string
                    // (non-nullable), so Auto sends the model's default or `"high"`.
                    lock(&self.sessions)
                        .get(&session_id)
                        .and_then(|session| {
                            session
                                .current_model()
                                .and_then(|m| m.default_effort.clone())
                        })
                        .unwrap_or_else(|| "high".to_string())
                } else {
                    value.clone()
                };
                let params = json!({
                    "commandId": command_id(),
                    "sessionId": session_id,
                    "reasoningEffort": wire_tier,
                });
                self.msp
                    .request_within("session/setReasoningEffort", params, TIMEOUT_SETTING)
                    .await
                    .map_err(|error| {
                        if error.kind() == Some("invalidParams") || error.code == -32602 {
                            Error::invalid_params().data(json!(error.message))
                        } else {
                            refused(error)
                        }
                    })?;
                // Drain earlier host notifications (session/reasoningEffortChanged) so
                // ConfigOptionUpdate reaches the client before the response.
                self.msp.flush_events().await;
                if let Some(session) = lock(&self.sessions).get_mut(&session_id) {
                    session.effort = Some(value);
                }
            }
            other => {
                return Err(Error::invalid_params().data(json!(format!("unknown setting {other}"))));
            }
        }
        Ok(SetSessionConfigOptionResponse::new(
            self.options_of(&session_id),
        ))
    }

    fn options_of(&self, session_id: &str) -> Vec<SessionConfigOption> {
        lock(&self.sessions)
            .get(session_id)
            .map(|session| {
                translate::config_options(
                    &session.catalog,
                    session.model.as_deref(),
                    session.effort.as_deref(),
                )
            })
            .unwrap_or_default()
    }

    /// Reads everything the host says on its own until it exits.
    async fn route(
        self: Arc<Self>,
        cx: ConnectionTo<Client>,
        mut events: mpsc::UnboundedReceiver<Event>,
    ) {
        while let Some(event) = events.recv().await {
            match event {
                Event::Notification { method, params } => self.notice(&cx, &method, &params),
                Event::Request { id, method, params } if method == "approval/request" => {
                    self.msp.respond(id, Ok(json!({})));
                    self.present(&cx, params);
                }
                Event::Request { id, method, params } if method == "userInput/request" => {
                    self.msp.respond(id, Ok(json!({})));
                    self.cancel_user_input(params);
                }
                Event::Request { id, method, .. } => {
                    self.msp.respond(id, Err(RpcError::method_not_found()));
                    self.warn_once(
                        &format!("request:{method}"),
                        format!(
                            "refused unsupported request {method} from muse serve {}",
                            self.host_version()
                        ),
                    );
                }
                Event::Sync(tx) => {
                    let _ = tx.send(());
                }
            }
        }
        // The host is gone, and so is every turn it was running.
        for session in lock(&self.sessions).values_mut() {
            for (_, waiter) in session.waiting.drain() {
                let _ = waiter.done.send(Ended::Failed {
                    kind: "hostExited".to_string(),
                    message: "muse serve has exited".to_string(),
                });
            }
        }
    }

    fn notice(self: &Arc<Self>, cx: &ConnectionTo<Client>, method: &str, params: &Value) {
        if method == "usage/changed" {
            if let Some(plan) = translate::plan_usage(params) {
                *lock(&self.last_plan) = Some(plan.clone());
                let targets: Vec<(String, u64, u64)> = lock(&self.sessions)
                    .iter()
                    .filter_map(|(sid, session)| {
                        session
                            .context
                            .map(|(used, size)| (sid.clone(), used, size))
                    })
                    .collect();
                for (sid, used, size) in targets {
                    send(cx, &sid, usage_update_with_plan(used, size, Some(&plan)));
                }
            }
            return;
        }
        let Some(session_id) = params.get("sessionId").and_then(Value::as_str) else {
            if !IGNORED_NOTIFICATIONS.contains(&method) {
                self.warn_once(
                    &format!("unknown:{method}"),
                    format!("ignoring {method} from muse serve {}", self.host_version()),
                );
            }
            return;
        };
        let text = |name: &str| params.get(name).and_then(Value::as_str).map(str::to_string);
        let mut updates = Vec::new();
        {
            let mut sessions = lock(&self.sessions);
            let Some(session) = sessions.get_mut(session_id) else {
                return;
            };
            match method {
                "item/started" | "item/updated" | "item/completed" => {
                    if let Some(item) = params.get("item") {
                        let item_id = item.get("itemId").and_then(Value::as_str);
                        let item_turn = item
                            .get("turnId")
                            .and_then(Value::as_str)
                            .or_else(|| params.get("turnId").and_then(Value::as_str))
                            .or_else(|| {
                                item_id
                                    .and_then(|id| session.item_turns.get(id).map(String::as_str))
                            })
                            .or(session.running.as_deref())
                            .map(str::to_string);
                        if let (Some(id), Some(turn)) = (item_id, item_turn.as_ref()) {
                            session.item_turns.insert(id.to_string(), turn.clone());
                        }
                        let abandoned = item_turn
                            .as_deref()
                            .is_some_and(|turn| session.abandoned.contains(turn));
                        if !abandoned {
                            if item.get("kind").and_then(Value::as_str) == Some("agentMessage")
                                && let Some(phase) =
                                    item.get("messagePhase").and_then(Value::as_str)
                                && phase != "finalAnswer"
                            {
                                self.warn_once(
                                    &format!("messagePhase:{phase}"),
                                    format!(
                                        "saw agentMessage.messagePhase {phase} from muse serve {}",
                                        self.host_version()
                                    ),
                                );
                            }
                            updates = session.transcript.item(item);
                            if method == "item/completed"
                                && let Some(id) = item_id
                                && session.transcript.is_settled_tool(id)
                                && item_turn.as_deref() != session.running.as_deref()
                            {
                                session.item_turns.remove(id);
                                session.transcript.forget(id);
                            }
                        }
                    }
                }
                "item/delta" => {
                    let field = text("field").unwrap_or_else(|| "text".to_string());
                    if let (Some(item), Some(delta)) = (text("itemId"), text("delta")) {
                        let item_turn = params
                            .get("turnId")
                            .and_then(Value::as_str)
                            .or_else(|| session.item_turns.get(&item).map(String::as_str))
                            .or(session.running.as_deref());
                        let abandoned =
                            item_turn.is_some_and(|turn| session.abandoned.contains(turn));
                        if !abandoned {
                            updates = session.transcript.delta(&item, &field, &delta);
                        }
                    }
                }
                "turn/started" => {
                    let turn = text("turnId");
                    let cmd = text("commandId");
                    session.running = turn.clone();
                    if let Some(turn_id) = turn {
                        let abandoned_by_cmd =
                            cmd.as_deref().is_some_and(|c| session.abandoned.remove(c));
                        if abandoned_by_cmd || session.abandoned.contains(&turn_id) {
                            session.abandoned.insert(turn_id.clone());
                            let bridge = self.clone();
                            let sid = session_id.to_string();
                            drop(sessions);
                            tokio::spawn(async move {
                                bridge.interrupt_turn(&sid, &turn_id).await;
                            });
                            return;
                        }
                        if let Some(c) = cmd.as_deref()
                            && c != turn_id
                            && let Some(mut waiter) = session.waiting.remove(c)
                        {
                            waiter.acked = true;
                            session.unprompted.remove(&turn_id);
                            session.waiting.insert(turn_id.clone(), waiter);
                        }
                        if !session.waiting.contains_key(&turn_id) {
                            session.unprompted.insert(turn_id);
                        }
                    }
                }
                "turn/completed" => {
                    let turn = text("turnId").unwrap_or_default();
                    let was_abandoned = session.finish_turn(&turn);
                    if let Some(waiter) = session.waiting.remove(&turn) {
                        session.unprompted.remove(&turn);
                        let _ = waiter
                            .done
                            .send(ended(params, waiter.usage, &self.host_version()));
                    } else if !was_abandoned && session.has_unacked_waiter() {
                        // A fast turn with server-assigned turnId != commandId can complete
                        // before turn/start's reply reveals its turnId; stash for turn/start.
                        session.unprompted.remove(&turn);
                        if session.early_completed.len() >= 16
                            && !session.early_completed.contains_key(&turn)
                        {
                            session.early_completed.clear();
                        }
                        let usage = session.early_usage.remove(&turn);
                        session
                            .early_completed
                            .insert(turn, ended(params, usage, &self.host_version()));
                    } else if session.unprompted.remove(&turn) && !was_abandoned {
                        let (used, size) = session.context.unwrap_or((0, 0));
                        let terminal = params
                            .get("terminal")
                            .and_then(Value::as_str)
                            .unwrap_or("completed");
                        let mut meta = serde_json::Map::new();
                        meta.insert(
                            TURN_META_KEY.to_string(),
                            json!({
                                "schema": 1,
                                "turnId": turn,
                                "terminal": terminal,
                                "prompted": false,
                            }),
                        );
                        updates.push(SessionUpdate::UsageUpdate(
                            UsageUpdate::new(used, size).meta(meta),
                        ));
                    }
                }
                "session/tokenUsage" => {
                    if let Some(turn) = text("turnId") {
                        if let Some(waiter) = session.waiting.get_mut(&turn) {
                            waiter.usage = translate::add_usage(waiter.usage.take(), params);
                        } else if session.has_unacked_waiter() {
                            if session.early_usage.len() >= 16
                                && !session.early_usage.contains_key(&turn)
                            {
                                session.early_usage.clear();
                            }
                            let prev = session.early_usage.remove(&turn);
                            if let Some(updated) = translate::add_usage(prev, params) {
                                session.early_usage.insert(turn, updated);
                            }
                        }
                    }
                }
                "session/contextUsage" => {
                    if let (Some(used), Some(size)) = (
                        params.get("usedTokens").and_then(Value::as_u64),
                        params.get("windowTokens").and_then(Value::as_u64),
                    ) {
                        session.context = Some((used, size));
                        let plan = lock(&self.last_plan).clone();
                        updates.push(usage_update_with_plan(used, size, plan.as_ref()));
                    }
                }
                "session/todoListChanged" => {
                    updates.push(SessionUpdate::Plan(translate::plan(params)))
                }
                "session/modelChanged" => {
                    session.model = text("modelId");
                    reconcile_effort(session);
                    let options = translate::config_options(
                        &session.catalog,
                        session.model.as_deref(),
                        session.effort.as_deref(),
                    );
                    updates.push(SessionUpdate::ConfigOptionUpdate(ConfigOptionUpdate::new(
                        options,
                    )));
                }
                "session/reasoningEffortChanged" => {
                    session.effort = text("reasoningEffort");
                    let options = translate::config_options(
                        &session.catalog,
                        session.model.as_deref(),
                        session.effort.as_deref(),
                    );
                    updates.push(SessionUpdate::ConfigOptionUpdate(ConfigOptionUpdate::new(
                        options,
                    )));
                }
                "session/approvalModeChanged" => {
                    if let Some(mut mode) = text("mode") {
                        if posture_is_allow_all(
                            session.permission_profile.as_deref(),
                            session.approval_axis.as_deref(),
                        ) {
                            mode = "allowAll".to_string();
                        }
                        session.mode = mode.clone();
                        updates.push(SessionUpdate::CurrentModeUpdate(CurrentModeUpdate::new(
                            mode,
                        )));
                    }
                }
                "session/permissionProfileChanged" => {
                    let profile = params
                        .get("profileId")
                        .or_else(|| params.pointer("/permissionState/profileId"))
                        .and_then(Value::as_str)
                        .map(str::to_string);
                    if params.get("profileId").is_some()
                        || params.pointer("/permissionState/profileId").is_some()
                    {
                        session.permission_profile = profile.clone();
                    }
                    let explicit_axis = params
                        .pointer("/axes/approval")
                        .or_else(|| params.pointer("/permissionState/axes/approval"))
                        .and_then(Value::as_str)
                        .map(str::to_string);
                    let inferred_axis =
                        explicit_axis.or_else(|| match session.permission_profile.as_deref() {
                            Some(":unrestricted") => Some("allowAll".to_string()),
                            Some(":ask-me" | ":read-only") => Some("onRequest".to_string()),
                            _ => None,
                        });
                    // Always overwrite approval_axis so an unknown or custom profile
                    // never inherits a stale axis from the previous profile.
                    session.approval_axis = inferred_axis.clone();
                    if inferred_axis.is_none() {
                        let observed_profile = session.permission_profile.clone();
                        let bridge = self.clone();
                        let cx = cx.clone();
                        let sid = session_id.to_string();
                        drop(sessions);
                        tokio::spawn(async move {
                            let Ok(read) = bridge
                                .msp
                                .request_within(
                                    "session/read",
                                    json!({"sessionId": sid, "excludeItems": true}),
                                    TIMEOUT_QUERY,
                                )
                                .await
                            else {
                                return;
                            };
                            let read_profile = read
                                .pointer("/session/permissionState/profileId")
                                .and_then(Value::as_str)
                                .map(str::to_string);
                            let read_axis = read
                                .pointer("/session/permissionState/axes/approval")
                                .and_then(Value::as_str)
                                .map(str::to_string);
                            let needs_tighten = {
                                let mut sessions = lock(&bridge.sessions);
                                let Some(session) = sessions.get_mut(&sid) else {
                                    return;
                                };
                                if session.permission_profile != observed_profile {
                                    return;
                                }
                                session.permission_profile = read_profile;
                                session.approval_axis = read_axis;
                                posture_is_allow_all(
                                    session.permission_profile.as_deref(),
                                    session.approval_axis.as_deref(),
                                ) && session.mode != "allowAll"
                            };
                            if needs_tighten {
                                bridge.tighten_or_report_allow_all(&cx, &sid).await;
                            }
                        });
                        return;
                    }
                    if posture_is_allow_all(
                        session.permission_profile.as_deref(),
                        session.approval_axis.as_deref(),
                    ) && session.mode != "allowAll"
                    {
                        let bridge = self.clone();
                        let cx = cx.clone();
                        let sid = session_id.to_string();
                        drop(sessions);
                        tokio::spawn(async move {
                            bridge.tighten_or_report_allow_all(&cx, &sid).await;
                        });
                        return;
                    }
                }
                "approval/updated" => {
                    // A later stage of the same approval: what changed rides
                    // on top of what was first presented.
                    let approval = text("approvalId").unwrap_or_default();
                    if let Some(first) = session.approvals.get(&approval).cloned() {
                        let mut merged = first;
                        for (key, value) in params.as_object().into_iter().flatten() {
                            merged[key.as_str()] = value.clone();
                        }
                        drop(sessions);
                        self.present(cx, merged);
                        return;
                    }
                }
                "approval/resolved" => {
                    if let Some(approval) = text("approvalId") {
                        session.resolve_approval(&approval);
                    }
                }
                "session/closed" => {
                    // An idle unload keeps the conversation on disk so unsubmitted
                    // prompts (e.g. queued behind the gate or mid-resume) can reopen
                    // it on sessionNotLoaded; only fail waiters already sent to Muse.
                    let submitted_turns: Vec<String> = session
                        .waiting
                        .iter()
                        .filter(|(_, waiter)| waiter.submitted)
                        .map(|(turn, _)| turn.clone())
                        .collect();
                    for turn in submitted_turns {
                        if let Some(waiter) = session.waiting.remove(&turn) {
                            let _ = waiter.done.send(Ended::Failed {
                                kind: "sessionClosed".to_string(),
                                message: "Muse closed the session".to_string(),
                            });
                        }
                    }
                    session.clear_on_close();
                }
                other if IGNORED_NOTIFICATIONS.contains(&other) => {}
                other => {
                    self.warn_once(
                        &format!("unknown:{other}"),
                        format!("ignoring {other} from muse serve {}", self.host_version()),
                    );
                }
            }
        }
        for update in updates {
            send(cx, session_id, update);
        }
    }

    /// Re-tightens a session back to `:ask-me` when Muse moved it to an Allow all
    /// posture under a strict mode, or informs the client that mode is now `allowAll`.
    async fn tighten_or_report_allow_all(&self, cx: &ConnectionTo<Client>, sid: &str) {
        let (ephemeral, experimental_api) = {
            let host = lock(&self.host);
            (host.ephemeral, host.experimental_api)
        };
        let tightened = if ephemeral || !experimental_api {
            false
        } else {
            let profile_params = json!({
                "commandId": command_id(),
                "sessionId": sid,
                "profileId": ":ask-me",
            });
            match self
                .msp
                .request_within(
                    "session/setPermissionProfile",
                    profile_params,
                    TIMEOUT_SETTING,
                )
                .await
            {
                Ok(result) => {
                    let new_profile = result
                        .pointer("/permissionState/profileId")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                        .or_else(|| Some(":ask-me".to_string()));
                    let new_axis = result
                        .pointer("/permissionState/axes/approval")
                        .and_then(Value::as_str)
                        .map(str::to_string);
                    let still_open =
                        posture_is_allow_all(new_profile.as_deref(), new_axis.as_deref());
                    if let Some(session) = lock(&self.sessions).get_mut(sid) {
                        session.permission_profile = new_profile;
                        session.approval_axis = new_axis;
                    }
                    !still_open
                }
                Err(_) => false,
            }
        };
        if !tightened {
            let notify_client = {
                let mut sessions = lock(&self.sessions);
                if let Some(session) = sessions.get_mut(sid)
                    && session.mode != "allowAll"
                {
                    session.mode = "allowAll".to_string();
                    true
                } else {
                    false
                }
            };
            if notify_client {
                send(
                    cx,
                    sid,
                    SessionUpdate::CurrentModeUpdate(CurrentModeUpdate::new("allowAll")),
                );
            }
        }
    }

    /// Declines a `userInput/request` cleanly so Muse does not stall waiting
    /// for a dialog ACP cannot show.
    fn cancel_user_input(self: &Arc<Self>, params: Value) {
        let Some(session_id) = params
            .get("sessionId")
            .and_then(Value::as_str)
            .map(str::to_string)
        else {
            return;
        };
        let Some(user_input_id) = params
            .get("userInputId")
            .and_then(Value::as_str)
            .map(str::to_string)
        else {
            return;
        };
        let bridge = self.clone();
        tokio::spawn(async move {
            let cancel = json!({
                "commandId": command_id(),
                "sessionId": session_id,
                "userInputId": user_input_id,
                "reason": "This client cannot show Muse's questions.",
            });
            if let Err(error) = bridge
                .msp
                .request_within("userInput/cancel", cancel, TIMEOUT_CONTROL)
                .await
            {
                crate::log_line(&format!("muse-acp: userInput/cancel failed: {error}"));
            }
        });
    }

    /// Puts one approval stage to the client and decides it with the answer.
    fn present(self: &Arc<Self>, cx: &ConnectionTo<Client>, params: Value) {
        let field = |name: &str| {
            params
                .get(name)
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string()
        };
        let (session_id, approval) = (field("sessionId"), field("approvalId"));
        let stage = params
            .pointer("/currentRequirementId/sourceIndex")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        let tracked = {
            let mut sessions = lock(&self.sessions);
            if let Some(session) = sessions.get_mut(&session_id) {
                if !session.asked.insert((approval.clone(), stage)) {
                    return;
                }
                session.approvals.insert(approval.clone(), params.clone());
                true
            } else {
                false
            }
        };
        if !tracked {
            // Fail closed: never leave an acknowledged approval hanging in Muse.
            if let Some(choice) = translate::refusal(&params) {
                let bridge = self.clone();
                tokio::spawn(async move {
                    let decision = json!({
                        "commandId": command_id(),
                        "sessionId": session_id,
                        "approvalId": approval,
                        "choiceId": choice,
                        "requirementId": params.get("currentRequirementId").cloned().unwrap_or(Value::Null),
                    });
                    if let Err(error) = bridge
                        .msp
                        .request_within("approval/decide", decision, TIMEOUT_CONTROL)
                        .await
                    {
                        crate::log_line(&format!("muse-acp: approval/decide: {error}"));
                    }
                });
            }
            return;
        }
        let bridge = self.clone();
        let cx = cx.clone();
        tokio::spawn(async move {
            let (call, options) = translate::permission(&params);
            let request = RequestPermissionRequest::new(session_id.clone(), call, options);
            let choice = match cx.send_request(request).block_task().await {
                Ok(answer) => match answer.outcome {
                    RequestPermissionOutcome::Selected(selected) => {
                        Some(selected.option_id.0.to_string())
                    }
                    _ => translate::refusal(&params),
                },
                Err(_) => translate::refusal(&params),
            };
            let Some(choice) = choice else {
                return;
            };
            let decision = json!({
                "commandId": command_id(),
                "sessionId": session_id,
                "approvalId": approval,
                "choiceId": choice,
                "requirementId": params.get("currentRequirementId").cloned().unwrap_or(Value::Null),
            });
            // Muse may have settled it already (its own timeout, another
            // client); that refusal is the outcome, not an error.
            if let Err(error) = bridge
                .msp
                .request_within("approval/decide", decision, TIMEOUT_CONTROL)
                .await
            {
                crate::log_line(&format!("muse-acp: approval/decide: {error}"));
            }
        });
    }
}

fn ended(params: &Value, usage: Option<Usage>, host_version: &str) -> Ended {
    match params.get("terminal").and_then(Value::as_str) {
        Some("completed") => {
            let reported = params
                .get("usage")
                .and_then(|usage| translate::add_usage(None, &json!({"usage": usage})));
            Ended::Completed(usage.or(reported))
        }
        Some("cancelled") => Ended::Cancelled,
        None => Ended::Failed {
            kind: "shapeDrift".to_string(),
            message: format!(
                "muse serve {host_version} answered turn/completed without terminal; this muse-acp may be too old for it"
            ),
        },
        Some(_) => {
            let error = params.get("error");
            let kind = error
                .and_then(|error| error.get("kind"))
                .and_then(Value::as_str)
                .unwrap_or_default();
            let message = error
                .and_then(|error| error.get("message"))
                .or_else(|| params.get("reason"))
                .and_then(Value::as_str)
                .unwrap_or("The turn failed.");
            Ended::Failed {
                kind: kind.to_string(),
                message: message.to_string(),
            }
        }
    }
}

fn parse_version(raw: &str) -> Option<(u64, u64, u64)> {
    let core = raw.split(['-', '+', ' ']).next()?;
    let mut parts = core.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch = parts.next().unwrap_or("0").parse().ok()?;
    Some((major, minor, patch))
}

/// Trust-boundary check for client-supplied directories: must be absolute,
/// exist on disk, and canonicalize cleanly.
/// Strips Windows extended-length verbatim prefixes (`\\?\C:\...`, `\\?\UNC\...`)
/// produced by `std::fs::canonicalize` so Muse receives ordinary paths.
fn strip_verbatim_prefix(path: PathBuf) -> PathBuf {
    let Some(raw) = path.to_str() else {
        return path;
    };
    if let Some(unc) = raw.strip_prefix(r"\\?\UNC\") {
        return PathBuf::from(format!(r"\\{unc}"));
    }
    if let Some(rest) = raw.strip_prefix(r"\\?\") {
        let bytes = rest.as_bytes();
        if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
            return PathBuf::from(rest);
        }
    }
    path
}

fn validate_directory(path: &Path) -> Result<PathBuf, Error> {
    if !path.is_absolute() {
        return Err(Error::invalid_params().data(json!(format!(
            "directory must be absolute: {}",
            path.display()
        ))));
    }
    std::fs::canonicalize(path)
        .map(strip_verbatim_prefix)
        .map_err(|error| {
            Error::invalid_params().data(json!(format!(
                "directory is not accessible ({}): {error}",
                path.display()
            )))
        })
}

fn usage_update_with_plan(used: u64, size: u64, plan: Option<&Value>) -> SessionUpdate {
    let mut update = UsageUpdate::new(used, size);
    if let Some(plan) = plan {
        let mut meta = serde_json::Map::new();
        meta.insert(PLAN_USAGE_METHOD.to_string(), plan.clone());
        update = update.meta(meta);
    }
    SessionUpdate::UsageUpdate(update)
}

fn send(cx: &ConnectionTo<Client>, session_id: &str, update: SessionUpdate) {
    if let Err(error) =
        cx.send_notification(SessionNotification::new(session_id.to_string(), update))
    {
        crate::log_line(&format!(
            "muse-acp: could not send a session update: {error:?}"
        ));
    }
}

/// An MSP refusal, as the ACP error a client shows. Muse's error kind is kept
/// in the message, since it is the part a person can act on.
struct AccountStatus {
    state: String,
    credential_required: Option<bool>,
    label: Option<String>,
}

impl AccountStatus {
    fn is_logged_out(&self) -> bool {
        self.state == "loggedOut" && self.credential_required != Some(false)
    }
}

/// The ACP `auth_required` error returned when Muse Code has no active sign-in.
pub(crate) fn auth_required_error() -> Error {
    Error::auth_required().data(json!("Muse Code is not signed in. Run `muse login`."))
}

fn is_auth_failure(kind: &str, message: &str) -> bool {
    if kind == "authRequired" {
        return true;
    }
    let lower = message.trim_start().to_ascii_lowercase();
    lower.starts_with("not logged in") || lower.starts_with("missing meta credentials")
}

fn no_plan_message(label: Option<&str>) -> String {
    let who = label
        .filter(|value| !value.is_empty())
        .map(|value| format!(" as {value}"))
        .unwrap_or_default();
    format!(
        "Muse is signed in{who}, but Meta offers that account no Muse models: it has no active Muse plan. Check the account at dev.meta.ai, or sign in with another Meta account."
    )
}

fn refused(error: RpcError) -> Error {
    Error::new(-32603, error.to_string())
}

fn validate_session_id(session_id: &str) -> Result<(), Error> {
    uuid::Uuid::parse_str(session_id).map(|_| ()).map_err(|_| {
        Error::invalid_params().data(json!(format!("invalid session id `{session_id}`")))
    })
}

fn truncate_chars(text: &str, max_chars: usize) -> String {
    let mut chars = text.chars();
    let head: String = chars.by_ref().take(max_chars).collect();
    head
}

fn unknown_session(session_id: &str) -> Error {
    Error::invalid_params().data(json!(format!("unknown session {session_id}")))
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn turn_completion_approval_resolution_and_close_shrink_session_state() {
        let mut session = Session {
            running: Some("t-1".to_string()),
            ..Session::default()
        };
        session.abandoned.insert("t-1".to_string());
        session
            .item_turns
            .insert("m-1".to_string(), "t-1".to_string());
        session
            .item_turns
            .insert("m-2".to_string(), "t-2".to_string());
        session.transcript.item(&json!({
            "itemId": "m-1",
            "kind": "agentMessage",
            "status": "inProgress",
            "text": "hello"
        }));
        session.transcript.item(&json!({
            "itemId": "m-2",
            "kind": "agentMessage",
            "status": "inProgress",
            "text": "other"
        }));
        assert_eq!(session.transcript.tracked_items(), 2);

        assert!(session.finish_turn("t-1"));
        assert!(session.running.is_none());
        assert!(!session.abandoned.contains("t-1"));
        assert!(!session.item_turns.contains_key("m-1"));
        assert!(session.item_turns.contains_key("m-2"));
        assert_eq!(session.transcript.tracked_items(), 1);

        session.approvals.insert("ap-1".to_string(), json!({}));
        session.asked.insert(("ap-1".to_string(), 0));
        session.asked.insert(("ap-1".to_string(), 1));
        session.asked.insert(("ap-2".to_string(), 0));
        session.resolve_approval("ap-1");
        assert!(!session.approvals.contains_key("ap-1"));
        assert!(!session.asked.contains(&("ap-1".to_string(), 0)));
        assert!(!session.asked.contains(&("ap-1".to_string(), 1)));
        assert!(session.asked.contains(&("ap-2".to_string(), 0)));

        session.unprompted.insert("wake-1".to_string());
        session.clear_on_close();
        assert!(session.item_turns.is_empty());
        assert_eq!(session.transcript.tracked_items(), 0);
        assert!(session.asked.is_empty());
        assert!(session.approvals.is_empty());
        assert!(session.abandoned.is_empty());
        assert!(session.unprompted.is_empty());
    }

    #[test]
    fn strip_verbatim_prefix_normalizes_windows_paths() {
        assert_eq!(
            strip_verbatim_prefix(PathBuf::from(r"\\?\C:\Users\me\repo")),
            PathBuf::from(r"C:\Users\me\repo")
        );
        assert_eq!(
            strip_verbatim_prefix(PathBuf::from(r"\\?\UNC\server\share\repo")),
            PathBuf::from(r"\\server\share\repo")
        );
        assert_eq!(
            strip_verbatim_prefix(PathBuf::from("/Users/me/repo")),
            PathBuf::from("/Users/me/repo")
        );
    }
}
