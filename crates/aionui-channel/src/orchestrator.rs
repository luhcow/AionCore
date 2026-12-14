use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use aionui_api_types::ChatFileRef;
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use tokio::sync::{mpsc, watch};
use tracing::{debug, error, info, warn};

use crate::action::{ActionExecutor, MessageResult};
use crate::message_service::{ChannelMessageService, SendResult};
use crate::session::SessionManager;
use crate::stream_relay::{ChannelSender, ChannelStreamRelay, RelayConfig, throttle_ms_for_platform};
use crate::types::{ActionBehavior, OutgoingMessageType, UnifiedIncomingMessage, UnifiedOutgoingMessage};

#[derive(Debug)]
struct ActiveRelayEntry {
    id: u64,
    cancel_tx: watch::Sender<bool>,
}

/// Shared registry of active [`ChannelStreamRelay`] tasks keyed by `conversation_id`.
///
/// Each active relay owns a monotonically increasing `id` and a cancellation handle
/// so routing switches (`/home`, `/return`, handoff) can immediately detach a stale
/// specialist relay without risking removal of a newer relay spawned for the same
/// conversation.
#[derive(Clone, Debug, Default)]
pub struct ActiveRelayRegistry {
    relays: Arc<DashMap<String, ActiveRelayEntry>>,
    next_id: Arc<AtomicU64>,
}

impl ActiveRelayRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn try_acquire(&self, conversation_id: &str) -> Option<(ActiveRelayGuard, watch::Receiver<bool>)> {
        match self.relays.entry(conversation_id.to_owned()) {
            Entry::Occupied(_) => None,
            Entry::Vacant(slot) => {
                let id = self.next_id.fetch_add(1, Ordering::Relaxed) + 1;
                let (cancel_tx, cancel_rx) = watch::channel(false);
                slot.insert(ActiveRelayEntry { id, cancel_tx });
                Some((
                    ActiveRelayGuard {
                        relays: Arc::clone(&self.relays),
                        conversation_id: conversation_id.to_owned(),
                        id,
                    },
                    cancel_rx,
                ))
            }
        }
    }

    /// Cancels and removes the active stream relay for `conversation_id`, if any.
    ///
    /// Returns `true` if an active relay was present and signalled to cancel.
    pub fn detach(&self, conversation_id: &str) -> bool {
        if let Some((_, entry)) = self.relays.remove(conversation_id) {
            let _ = entry.cancel_tx.send(true);
            debug!(
                conversation_id = %conversation_id,
                relay_id = entry.id,
                "detached active ChannelStreamRelay"
            );
            true
        } else {
            false
        }
    }

    /// Returns `true` if `conversation_id` currently has an active stream relay.
    pub fn contains(&self, conversation_id: &str) -> bool {
        self.relays.contains_key(conversation_id)
    }
}

/// RAII guard that removes a `conversation_id` from `active_relays` on drop
/// only when the map still holds this guard's relay ID (ensuring panics and
/// early returns always clean up without ever removing a newer relay).
#[derive(Debug)]
pub(crate) struct ActiveRelayGuard {
    relays: Arc<DashMap<String, ActiveRelayEntry>>,
    conversation_id: String,
    id: u64,
}

impl Drop for ActiveRelayGuard {
    fn drop(&mut self) {
        self.relays
            .remove_if(&self.conversation_id, |_, entry| entry.id == self.id);
    }
}

/// Decides whether a stream relay should be spawned for a dispatched message,
/// returning an RAII guard and cancellation receiver when a new relay should start.
///
/// Even when `delivered_midturn` is `true`, a relay is still attached if no relay
/// is currently active for `conversation_id` (for instance, when the turn was
/// started by a scheduled cron task, WebUI, or `session send-message`).
fn claim_relay_slot(
    conversation_id: &str,
    active_relays: &ActiveRelayRegistry,
) -> Option<(ActiveRelayGuard, watch::Receiver<bool>)> {
    active_relays.try_acquire(conversation_id)
}

/// Orchestrates the full channel message lifecycle.
///
/// Consumes incoming IM messages from `message_rx` and tool confirmation
/// callbacks from `confirm_rx`, driving the pipeline:
/// 1. ActionExecutor routing (auth → action/AI dispatch)
/// 2. For Dispatched: send_to_agent + spawn ChannelStreamRelay
/// 3. For Action / ActionAndDetach: detach stale relay (if any) + reply via plugin
/// 4. Forward tool confirmations to the agent
pub struct ChannelOrchestrator {
    action_executor: Arc<ActionExecutor>,
    message_service: Arc<ChannelMessageService>,
    session_manager: Arc<SessionManager>,
    sender: Arc<dyn ChannelSender>,
    /// Tracks `conversation_id`s that currently have an active `ChannelStreamRelay`.
    active_relays: ActiveRelayRegistry,
}

impl ChannelOrchestrator {
    pub fn new(
        action_executor: Arc<ActionExecutor>,
        message_service: Arc<ChannelMessageService>,
        session_manager: Arc<SessionManager>,
        sender: Arc<dyn ChannelSender>,
    ) -> Self {
        Self {
            action_executor,
            message_service,
            session_manager,
            sender,
            active_relays: ActiveRelayRegistry::new(),
        }
    }

    /// Returns a cloneable handle to the active stream relay registry.
    pub fn active_relays(&self) -> ActiveRelayRegistry {
        self.active_relays.clone()
    }

    /// Cancels and detaches any active stream relay for `conversation_id`.
    pub fn detach_conversation_relay(&self, conversation_id: &str) -> bool {
        self.active_relays.detach(conversation_id)
    }

    /// Start the message loop. Runs until both channels close.
    pub async fn run(
        self,
        mut message_rx: mpsc::Receiver<UnifiedIncomingMessage>,
        mut confirm_rx: mpsc::Receiver<(String, String)>,
    ) {
        info!("ChannelOrchestrator started");

        loop {
            tokio::select! {
                Some(msg) = message_rx.recv() => {
                    self.handle_message(msg).await;
                }
                Some((call_id, value)) = confirm_rx.recv() => {
                    handle_confirm(&call_id, &value);
                }
                else => break,
            }
        }

        info!("ChannelOrchestrator stopped (channels closed)");
    }

    async fn handle_message(&self, msg: UnifiedIncomingMessage) {
        let platform = msg.platform;
        let chat_id = msg.chat_id.clone();
        let plugin_id = platform.to_string();
        let text = msg.content.text.clone();
        let files: Vec<ChatFileRef> = msg
            .content
            .attachments
            .as_ref()
            .map(|atts| {
                atts.iter()
                    .filter_map(|att| {
                        att.url
                            .as_deref()
                            .map(str::trim)
                            .filter(|p| !p.is_empty())
                            .map(|path| ChatFileRef::Local { path: path.to_owned() })
                    })
                    .collect()
            })
            .unwrap_or_default();
        let message_owner_user_id = msg
            .owner_user_id
            .clone()
            .or_else(|| self.action_executor.owner_user_id().map(ToOwned::to_owned));

        let executor = Arc::clone(&self.action_executor);
        let msg_svc = Arc::clone(&self.message_service);
        let session_mgr = Arc::clone(&self.session_manager);
        let sender = Arc::clone(&self.sender);
        let active_relays = self.active_relays.clone();

        tokio::spawn(async move {
            match executor.handle_incoming_message(&msg).await {
                Ok(MessageResult::Action(response)) => {
                    if let Some(owner_user_id) = message_owner_user_id.as_deref() {
                        send_action_response(&sender, owner_user_id, &plugin_id, &chat_id, &response).await;
                    } else {
                        warn!("dropping channel action response without owner user");
                    }
                }
                Ok(MessageResult::ActionAndDetach {
                    response,
                    detach_conversation_id,
                }) => {
                    active_relays.detach(&detach_conversation_id);
                    if let Some(owner_user_id) = message_owner_user_id.as_deref() {
                        send_action_response(&sender, owner_user_id, &plugin_id, &chat_id, &response).await;
                    } else {
                        warn!("dropping channel action response without owner user");
                    }
                }
                Ok(MessageResult::Dispatched {
                    owner_user_id,
                    session_id,
                    conversation_id,
                }) => {
                    handle_dispatched(
                        &msg_svc,
                        &session_mgr,
                        &sender,
                        &active_relays,
                        &owner_user_id,
                        &session_id,
                        conversation_id.as_deref(),
                        &text,
                        files,
                        platform,
                        &plugin_id,
                        &chat_id,
                    )
                    .await;
                }
                Ok(MessageResult::AlreadyProcessing) => {
                    info!(chat_id = %chat_id, "message ignored: already processing");
                }
                Err(e) => {
                    error!(error = %e, "failed to handle incoming message");
                }
            }
        });
    }
}

async fn send_action_response(
    sender: &Arc<dyn ChannelSender>,
    owner_user_id: &str,
    plugin_id: &str,
    chat_id: &str,
    response: &crate::types::ActionResponse,
) {
    if let Some(text) = &response.text {
        let outgoing = UnifiedOutgoingMessage {
            message_type: OutgoingMessageType::Text,
            text: Some(text.clone()),
            parse_mode: response.parse_mode,
            buttons: response.buttons.clone(),
            keyboard: response.keyboard.clone(),
            image_url: None,
            file_url: None,
            file_name: None,
            media_actions: None,
            reply_to_message_id: None,
            silent: None,
        };

        match response.behavior {
            ActionBehavior::Edit => {
                if let Some(ref edit_id) = response.edit_message_id {
                    let _ = sender
                        .edit_message(owner_user_id, plugin_id, chat_id, edit_id, outgoing)
                        .await;
                }
            }
            _ => {
                let _ = sender.send_message(owner_user_id, plugin_id, chat_id, outgoing).await;
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_dispatched(
    msg_svc: &Arc<ChannelMessageService>,
    session_mgr: &Arc<SessionManager>,
    sender: &Arc<dyn ChannelSender>,
    active_relays: &ActiveRelayRegistry,
    owner_user_id: &str,
    session_id: &str,
    conversation_id: Option<&str>,
    text: &str,
    files: Vec<ChatFileRef>,
    platform: crate::types::PluginType,
    plugin_id: &str,
    chat_id: &str,
) {
    let session = match session_mgr.get_session_by_id(owner_user_id, session_id).await {
        Ok(Some(s)) => s,
        Ok(None) => {
            warn!(session_id = %session_id, "session not found after dispatch");
            return;
        }
        Err(e) => {
            error!(error = %e, "failed to get session");
            return;
        }
    };

    let send_result = match msg_svc
        .send_to_agent_with_files(owner_user_id, &session, text, files, platform)
        .await
    {
        Ok(r) => r,
        Err(e) => {
            error!(error = %e, "failed to send to agent");
            let err_msg = UnifiedOutgoingMessage {
                message_type: OutgoingMessageType::Text,
                text: Some(format!("\u{274c} Failed to process: {e}")),
                parse_mode: None,
                buttons: None,
                keyboard: None,
                image_url: None,
                file_url: None,
                file_name: None,
                media_actions: None,
                reply_to_message_id: None,
                silent: None,
            };
            let _ = sender.send_message(owner_user_id, plugin_id, chat_id, err_msg).await;
            return;
        }
    };

    // Bind conversation to session if newly created
    if conversation_id.is_none()
        && let Err(e) = session_mgr
            .bind_conversation(owner_user_id, session_id, &send_result.conversation_id)
            .await
    {
        warn!(error = %e, "failed to bind conversation to session");
    }

    // Spawn stream relay if we got a subscription and no relay is already active
    // for this conversation. When `delivered_midturn` is true (e.g. a turn was
    // started by cron, WebUI, or `session send-message`), we still attach a relay
    // if none exists yet, while deduplicating if a relay is already active.
    spawn_stream_relay_if_unattached(
        send_result,
        session_mgr,
        sender,
        active_relays,
        owner_user_id,
        session_id,
        platform,
        plugin_id,
        chat_id,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
async fn spawn_stream_relay_if_unattached(
    send_result: SendResult,
    session_mgr: &Arc<SessionManager>,
    sender: &Arc<dyn ChannelSender>,
    active_relays: &ActiveRelayRegistry,
    owner_user_id: &str,
    session_id: &str,
    platform: crate::types::PluginType,
    plugin_id: &str,
    chat_id: &str,
) -> Option<tokio::task::JoinHandle<()>> {
    if let Some(rx) = send_result.stream_rx {
        // Guard against in-flight routing switches: if `/home`, `/return`, an
        // HTTP handoff/return, or `session.new` changed the session's active
        // conversation while `send_to_agent_with_files` was in flight, do not
        // attach a stale relay for the old conversation.
        match session_mgr.get_session_by_id(owner_user_id, session_id).await {
            Ok(Some(latest)) => {
                if latest.conversation_id.as_deref() != Some(send_result.conversation_id.as_str()) {
                    debug!(
                        session_id = %session_id,
                        target_conversation_id = %send_result.conversation_id,
                        current_conversation_id = ?latest.conversation_id,
                        "skipping ChannelStreamRelay spawn: session routed away while dispatch was in flight"
                    );
                    return None;
                }
            }
            Ok(None) => {
                debug!(
                    session_id = %session_id,
                    conversation_id = %send_result.conversation_id,
                    "skipping ChannelStreamRelay spawn: session no longer exists"
                );
                return None;
            }
            Err(e) => {
                warn!(
                    session_id = %session_id,
                    conversation_id = %send_result.conversation_id,
                    error = %e,
                    "failed to re-check session binding before spawning ChannelStreamRelay; proceeding"
                );
            }
        }

        let Some((guard, cancel_rx)) = claim_relay_slot(&send_result.conversation_id, active_relays) else {
            debug!(
                conversation_id = %send_result.conversation_id,
                delivered_midturn = send_result.delivered_midturn,
                "skipping duplicate ChannelStreamRelay spawn: relay already active"
            );
            return None;
        };

        if send_result.delivered_midturn {
            info!(
                conversation_id = %send_result.conversation_id,
                "attaching ChannelStreamRelay for mid-turn delivery without an active relay"
            );
        }

        let relay_config = RelayConfig {
            owner_user_id: owner_user_id.to_owned(),
            platform,
            plugin_id: plugin_id.to_owned(),
            chat_id: chat_id.to_owned(),
            throttle_ms: throttle_ms_for_platform(platform),
        };
        let relay = ChannelStreamRelay::new(relay_config, Arc::clone(sender));
        let relay_session_mgr = Arc::clone(session_mgr);
        let relay_owner = owner_user_id.to_owned();
        let relay_session_id = session_id.to_owned();
        let relay_conv_id = send_result.conversation_id.clone();
        let cancel_rx_check = cancel_rx.clone();
        Some(tokio::spawn(async move {
            let _guard = guard;
            relay.run_with_cancel(rx, cancel_rx).await;
            if !*cancel_rx_check.borrow()
                && let Err(e) = relay_session_mgr
                    .touch_activity_if_bound(&relay_owner, &relay_session_id, &relay_conv_id)
                    .await
            {
                debug!(
                    session_id = %relay_session_id,
                    conversation_id = %relay_conv_id,
                    error = %e,
                    "failed to refresh session activity after relay completion"
                );
            }
        }))
    } else {
        warn!(
            conversation_id = %send_result.conversation_id,
            "no agent task for stream subscription"
        );
        None
    }
}

/// Forward a tool confirmation callback to the active agent.
fn handle_confirm(call_id: &str, value: &str) {
    // Channel conversations use yoloMode which auto-approves everything,
    // so this path is rarely hit. When needed, we can add a
    // call_id→conversation_id lookup via IWorkerTaskManager.
    info!(call_id = %call_id, value = %value, "forwarding tool confirmation");
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    use aionui_ai_agent::AgentStreamEvent;
    use aionui_ai_agent::protocol::events::{FinishEventData, TextEventData, ToolCallEventData, ToolCallStatus};
    use tokio::sync::broadcast;

    use crate::channel_settings::ChannelSettingsService;
    use crate::pairing::PairingService;
    use crate::stream_relay::MessageRecorder;
    use crate::types::{MessageContentType, PluginType, UnifiedIncomingMessage, UnifiedMessageContent, UnifiedUser};

    #[test]
    fn relay_guard_deduplicates_and_releases_on_drop() {
        let active = ActiveRelayRegistry::new();
        let g1 = claim_relay_slot("conv-1", &active);
        assert!(g1.is_some());
        assert!(active.contains("conv-1"));

        // Second claim for same conversation must be rejected while active.
        let g2 = claim_relay_slot("conv-1", &active);
        assert!(g2.is_none());

        // Different conversation can still acquire its own relay.
        let g3 = claim_relay_slot("conv-2", &active);
        assert!(g3.is_some());

        drop(g1);
        assert!(!active.contains("conv-1"));
        assert!(active.contains("conv-2"));

        // Can re-acquire after previous relay finishes.
        let g4 = claim_relay_slot("conv-1", &active);
        assert!(g4.is_some());
    }

    #[test]
    fn detach_cancels_active_relay_and_old_guard_never_removes_newer_relay() {
        let active = ActiveRelayRegistry::new();
        let (guard1, cancel_rx1) = claim_relay_slot("conv-spec", &active).unwrap();
        assert!(!*cancel_rx1.borrow());
        assert!(active.contains("conv-spec"));

        // Detach cancels relay 1 and removes its slot immediately.
        assert!(active.detach("conv-spec"));
        assert!(*cancel_rx1.borrow());
        assert!(!active.contains("conv-spec"));
        // Detaching again when none active is a no-op returning false.
        assert!(!active.detach("conv-spec"));

        // A new relay 2 can acquire the same conversation_id before relay 1 drops its guard.
        let (guard2, cancel_rx2) = claim_relay_slot("conv-spec", &active).unwrap();
        assert!(!*cancel_rx2.borrow());
        assert!(active.contains("conv-spec"));

        // Dropping relay 1's old guard MUST NOT remove relay 2's active entry!
        drop(guard1);
        assert!(active.contains("conv-spec"));
        assert!(!*cancel_rx2.borrow());

        // Dropping relay 2's guard cleans up relay 2's entry cleanly.
        drop(guard2);
        assert!(!active.contains("conv-spec"));
    }

    #[test]
    fn relay_guard_cleans_up_on_panic() {
        let active = ActiveRelayRegistry::new();
        let active_clone = active.clone();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let (_guard, _rx) = claim_relay_slot("conv-panic", &active_clone).unwrap();
            assert!(active_clone.contains("conv-panic"));
            panic!("simulated relay panic");
        }));
        assert!(result.is_err());
        assert!(!active.contains("conv-panic"));
    }

    async fn wait_until<F>(mut predicate: F, what: &str)
    where
        F: FnMut() -> bool,
    {
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while !predicate() {
            assert!(std::time::Instant::now() < deadline, "timed out waiting for {what}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn seed_owner_and_conversations(pool: &aionui_db::SqlitePool, username: &str, conv_ids: &[&str]) -> String {
        let user_repo = aionui_db::SqliteUserRepository::new(pool.clone());
        let owner = aionui_db::IUserRepository::create_user(&user_repo, username, "h")
            .await
            .unwrap();
        let conv_repo = aionui_db::SqliteConversationRepository::new(pool.clone());
        for cid in conv_ids {
            aionui_db::IConversationRepository::create(
                &conv_repo,
                &aionui_db::models::ConversationRow {
                    id: (*cid).to_owned(),
                    user_id: owner.id.clone(),
                    name: (*cid).to_owned(),
                    r#type: "acp".to_owned(),
                    extra: "{}".to_owned(),
                    model: None,
                    status: Some("finished".to_owned()),
                    source: None,
                    channel_chat_id: None,
                    pinned: false,
                    pinned_at: None,
                    created_at: 1,
                    updated_at: 1,
                    project_id: None,
                    folder_id: None,
                    name_source: None,
                },
            )
            .await
            .unwrap();
        }
        owner.id
    }

    #[tokio::test]
    async fn delivered_midturn_attaches_relay_when_none_active_and_deduplicates_when_active() {
        let db = aionui_db::init_database_memory().await.unwrap();
        let pool = db.pool().clone();
        let owner_id = seed_owner_and_conversations(&pool, "u_midturn", &["conv-cron-turn"]).await;
        let repo: Arc<dyn aionui_db::IChannelRepository> = Arc::new(aionui_db::SqliteChannelRepository::new(pool));
        repo.create_user(
            &owner_id,
            &aionui_db::models::AssistantUserRow {
                id: "au_mid".into(),
                owner_user_id: owner_id.clone(),
                platform_user_id: "wx_mid".into(),
                platform_type: "weixin".into(),
                display_name: None,
                authorized_at: 100,
                last_active: None,
                session_id: None,
            },
        )
        .await
        .unwrap();
        repo.get_or_create_session(
            &owner_id,
            "au_mid",
            "chat-1",
            &aionui_db::models::AssistantSessionRow {
                id: "sess-1".into(),
                user_id: "au_mid".into(),
                agent_type: "acp".into(),
                conversation_id: Some("conv-cron-turn".into()),
                workspace: None,
                chat_id: Some("chat-1".into()),
                created_at: 100,
                last_activity: 100,
                home_conversation_id: Some("conv-cron-turn".into()),
                idle_return_secs: None,
                handoff_updated_at: None,
            },
        )
        .await
        .unwrap();

        let session_mgr = Arc::new(SessionManager::new(repo));
        let recorder = Arc::new(MessageRecorder::new());
        let sender: Arc<dyn ChannelSender> = recorder.clone();
        let active_relays = ActiveRelayRegistry::new();

        let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(32);

        // 1. Mid-turn delivery with NO active relay (e.g., turn started by cron or
        //    `session send-message`) MUST attach a ChannelStreamRelay so the user
        //    receives the agent's reply on WeChat.
        let handle = spawn_stream_relay_if_unattached(
            SendResult {
                conversation_id: "conv-cron-turn".into(),
                stream_rx: Some(event_tx.subscribe()),
                delivered_midturn: true,
            },
            &session_mgr,
            &sender,
            &active_relays,
            &owner_id,
            "sess-1",
            PluginType::Weixin,
            "weixin",
            "chat-1",
        )
        .await;
        assert!(
            handle.is_some(),
            "mid-turn delivery without active relay must spawn relay"
        );
        assert!(active_relays.contains("conv-cron-turn"));

        // 2. A second mid-turn delivery while that relay IS active MUST skip spawning a duplicate.
        let duplicate = spawn_stream_relay_if_unattached(
            SendResult {
                conversation_id: "conv-cron-turn".into(),
                stream_rx: Some(event_tx.subscribe()),
                delivered_midturn: true,
            },
            &session_mgr,
            &sender,
            &active_relays,
            &owner_id,
            "sess-1",
            PluginType::Weixin,
            "weixin",
            "chat-1",
        )
        .await;
        assert!(
            duplicate.is_none(),
            "mid-turn delivery with an already active relay must not spawn a duplicate"
        );

        // 3. Emit reply + Finish and verify the attached relay delivers it once and cleans up.
        event_tx
            .send(AgentStreamEvent::Text(TextEventData {
                content: "Mid-turn reply delivered!".into(),
            }))
            .unwrap();
        event_tx
            .send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
            .unwrap();

        tokio::time::timeout(Duration::from_secs(2), handle.unwrap())
            .await
            .expect("relay should complete promptly")
            .unwrap();

        assert!(!active_relays.contains("conv-cron-turn"));
        let sends = recorder.take_sends();
        assert_eq!(sends.len(), 1);
        assert_eq!(sends[0].text.as_deref(), Some("Mid-turn reply delivered!"));
    }

    #[tokio::test]
    async fn spawn_stream_relay_skips_when_session_routed_away_in_flight() {
        let db = aionui_db::init_database_memory().await.unwrap();
        let pool = db.pool().clone();
        let owner_id = seed_owner_and_conversations(&pool, "u_race", &["conv_home", "conv_spec"]).await;
        let repo: Arc<dyn aionui_db::IChannelRepository> = Arc::new(aionui_db::SqliteChannelRepository::new(pool));
        repo.create_user(
            &owner_id,
            &aionui_db::models::AssistantUserRow {
                id: "au_race".into(),
                owner_user_id: owner_id.clone(),
                platform_user_id: "wx_race".into(),
                platform_type: "weixin".into(),
                display_name: None,
                authorized_at: 100,
                last_active: None,
                session_id: None,
            },
        )
        .await
        .unwrap();
        // Session has ALREADY switched back to `conv_home` (e.g. via `/home` or HTTP return)
        // before an in-flight dispatch to `conv_spec` finishes `send_to_agent_with_files`.
        repo.get_or_create_session(
            &owner_id,
            "au_race",
            "chat-race",
            &aionui_db::models::AssistantSessionRow {
                id: "sess-race".into(),
                user_id: "au_race".into(),
                agent_type: "acp".into(),
                conversation_id: Some("conv_home".into()),
                workspace: None,
                chat_id: Some("chat-race".into()),
                created_at: 100,
                last_activity: 100,
                home_conversation_id: Some("conv_home".into()),
                idle_return_secs: None,
                handoff_updated_at: Some(150),
            },
        )
        .await
        .unwrap();

        let session_mgr = Arc::new(SessionManager::new(repo));
        let recorder = Arc::new(MessageRecorder::new());
        let sender: Arc<dyn ChannelSender> = recorder.clone();
        let active_relays = ActiveRelayRegistry::new();
        let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(16);

        let handle = spawn_stream_relay_if_unattached(
            SendResult {
                conversation_id: "conv_spec".into(),
                stream_rx: Some(event_tx.subscribe()),
                delivered_midturn: false,
            },
            &session_mgr,
            &sender,
            &active_relays,
            &owner_id,
            "sess-race",
            PluginType::Weixin,
            "weixin",
            "chat-race",
        )
        .await;

        assert!(
            handle.is_none(),
            "stale relay for old specialist conversation must not be spawned after session routed home"
        );
        assert!(!active_relays.contains("conv_spec"));
        assert!(recorder.take_typing().is_empty());
        assert!(recorder.take_sends().is_empty());
    }

    #[tokio::test]
    async fn slash_home_and_return_detach_active_specialist_weixin_relay() {
        let db = aionui_db::init_database_memory().await.unwrap();
        let pool = db.pool().clone();
        let owner_id = seed_owner_and_conversations(&pool, "u_detach", &["conv_home", "conv_spec"]).await;
        let owner_id = owner_id.as_str();
        let repo: Arc<dyn aionui_db::IChannelRepository> =
            Arc::new(aionui_db::SqliteChannelRepository::new(pool.clone()));
        let pref_repo: Arc<dyn aionui_db::IClientPreferenceRepository> =
            Arc::new(aionui_db::SqliteClientPreferenceRepository::new(pool));
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(16));
        repo.create_user(
            owner_id,
            &aionui_db::models::AssistantUserRow {
                id: "au_wx_1".into(),
                owner_user_id: owner_id.into(),
                platform_user_id: "wx_user_1".into(),
                platform_type: "weixin".into(),
                display_name: Some("Alice".into()),
                authorized_at: 100,
                last_active: None,
                session_id: None,
            },
        )
        .await
        .unwrap();
        repo.get_or_create_session(
            owner_id,
            "au_wx_1",
            "chat_wx_1",
            &aionui_db::models::AssistantSessionRow {
                id: "sess_wx_1".into(),
                user_id: "au_wx_1".into(),
                agent_type: "acp".into(),
                conversation_id: Some("conv_spec".into()),
                workspace: None,
                chat_id: Some("chat_wx_1".into()),
                created_at: 100,
                last_activity: 100,
                home_conversation_id: Some("conv_home".into()),
                idle_return_secs: Some(600),
                handoff_updated_at: Some(100),
            },
        )
        .await
        .unwrap();

        let pairing = Arc::new(PairingService::new(repo.clone(), bus));
        let session_mgr = Arc::new(SessionManager::new(repo.clone()));
        let settings = Arc::new(ChannelSettingsService::new(pref_repo));
        let executor = Arc::new(ActionExecutor::new(
            pairing,
            Arc::clone(&session_mgr),
            settings,
            Some(owner_id.to_owned()),
        ));

        let recorder = Arc::new(MessageRecorder::new());
        let sender: Arc<dyn ChannelSender> = recorder.clone();
        let active_relays = ActiveRelayRegistry::new();

        // Start a live specialist WeChat relay registered under `conv_spec`.
        let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(32);
        let (guard, cancel_rx) = active_relays.try_acquire("conv_spec").unwrap();
        let relay = ChannelStreamRelay::new(
            RelayConfig {
                owner_user_id: owner_id.to_owned(),
                platform: PluginType::Weixin,
                plugin_id: "weixin".into(),
                chat_id: "chat_wx_1".into(),
                throttle_ms: 500,
            },
            Arc::clone(&sender),
        );
        let rx = event_tx.subscribe();
        let relay_handle = tokio::spawn(async move {
            let _guard = guard;
            relay.run_with_cancel(rx, cancel_rx).await;
        });

        // Specialist buffers partial text (not yet idle-flushed) while typing is active.
        event_tx
            .send(AgentStreamEvent::Text(TextEventData {
                content: "Specialist partial text that must not leak".into(),
            }))
            .unwrap();
        wait_until(|| recorder.typing_len() >= 1, "initial WeChat send_typing(true)").await;
        assert_eq!(recorder.take_typing(), vec![true]);
        assert!(recorder.take_sends().is_empty());

        // User sends `/home` on WeChat -> ActionExecutor returns ActionAndDetach,
        // and orchestrator logic immediately detaches `conv_spec` and replies.
        let escape_msg = UnifiedIncomingMessage {
            owner_user_id: Some(owner_id.to_owned()),
            id: "msg-home".into(),
            platform: PluginType::Weixin,
            chat_id: "chat_wx_1".into(),
            user: UnifiedUser {
                id: "wx_user_1".into(),
                username: None,
                display_name: "Alice".into(),
                avatar_url: None,
            },
            content: UnifiedMessageContent {
                content_type: MessageContentType::Text,
                text: "/home".into(),
                attachments: None,
            },
            timestamp: 200,
            reply_to_message_id: None,
            action: None,
            raw: None,
        };

        match executor.handle_incoming_message(&escape_msg).await.unwrap() {
            MessageResult::ActionAndDetach {
                response,
                detach_conversation_id,
            } => {
                assert_eq!(detach_conversation_id, "conv_spec");
                assert!(active_relays.detach(&detach_conversation_id));
                send_action_response(&sender, owner_id, "weixin", "chat_wx_1", &response).await;
            }
            other => panic!("expected ActionAndDetach for /home, got {other:?}"),
        }

        // Old specialist relay must exit immediately and send `send_typing(false)`.
        tokio::time::timeout(Duration::from_secs(2), relay_handle)
            .await
            .expect("detached specialist relay must exit promptly")
            .unwrap();
        assert!(!active_relays.contains("conv_spec"));

        // Subsequent specialist events MUST be ignored (no stray messages or typing).
        let _ = event_tx.send(AgentStreamEvent::Text(TextEventData {
            content: "Stray text after /home".into(),
        }));
        let _ = event_tx.send(AgentStreamEvent::ToolCall(ToolCallEventData {
            call_id: "c1".into(),
            name: "bash".into(),
            args: serde_json::Value::Null,
            status: ToolCallStatus::Running,
            description: None,
            parent_call_id: None,
            input: None,
            output: None,
        }));
        let _ = event_tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }));
        tokio::task::yield_now().await;

        assert_eq!(recorder.take_typing(), vec![false]);
        let sends = recorder.take_sends();
        assert_eq!(sends.len(), 1, "only the /home confirmation should be sent: {sends:?}");
        assert!(
            sends[0]
                .text
                .as_deref()
                .unwrap()
                .contains("Returned to home conversation")
        );
    }
}
