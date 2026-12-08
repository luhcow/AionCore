use std::sync::Arc;

use aionui_api_types::ChatFileRef;
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

use crate::action::{ActionExecutor, MessageResult};
use crate::message_service::ChannelMessageService;
use crate::session::SessionManager;
use crate::stream_relay::{ChannelSender, ChannelStreamRelay, RelayConfig, throttle_ms_for_platform};
use crate::types::{ActionBehavior, OutgoingMessageType, UnifiedIncomingMessage, UnifiedOutgoingMessage};

/// Orchestrates the full channel message lifecycle.
///
/// Consumes incoming IM messages from `message_rx` and tool confirmation
/// callbacks from `confirm_rx`, driving the pipeline:
/// 1. ActionExecutor routing (auth → action/AI dispatch)
/// 2. For Dispatched: send_to_agent + spawn ChannelStreamRelay
/// 3. For Action: reply via plugin
/// 4. Forward tool confirmations to the agent
pub struct ChannelOrchestrator {
    action_executor: Arc<ActionExecutor>,
    message_service: Arc<ChannelMessageService>,
    session_manager: Arc<SessionManager>,
    sender: Arc<dyn ChannelSender>,
    /// Tracks `conversation_id`s that currently have an active `ChannelStreamRelay`.
    active_relays: Arc<DashMap<String, ()>>,
}

/// RAII guard that removes a `conversation_id` from `active_relays` on drop
/// (ensuring panics and early returns always clean up).
#[derive(Debug)]
struct ActiveRelayGuard {
    active_relays: Arc<DashMap<String, ()>>,
    conversation_id: String,
}

impl Drop for ActiveRelayGuard {
    fn drop(&mut self) {
        self.active_relays.remove(&self.conversation_id);
    }
}

fn try_acquire_relay_guard(
    active_relays: &Arc<DashMap<String, ()>>,
    conversation_id: &str,
) -> Option<ActiveRelayGuard> {
    match active_relays.entry(conversation_id.to_owned()) {
        Entry::Occupied(_) => None,
        Entry::Vacant(slot) => {
            slot.insert(());
            Some(ActiveRelayGuard {
                active_relays: Arc::clone(active_relays),
                conversation_id: conversation_id.to_owned(),
            })
        }
    }
}

/// Decides whether a stream relay should be spawned for a dispatched message,
/// returning an RAII guard when a new relay should start.
fn claim_relay_slot(
    delivered_midturn: bool,
    conversation_id: &str,
    active_relays: &Arc<DashMap<String, ()>>,
) -> Option<ActiveRelayGuard> {
    if delivered_midturn {
        return None;
    }
    try_acquire_relay_guard(active_relays, conversation_id)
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
            active_relays: Arc::new(DashMap::new()),
        }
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
        let active_relays = Arc::clone(&self.active_relays);

        tokio::spawn(async move {
            match executor.handle_incoming_message(&msg).await {
                Ok(MessageResult::Action(response)) => {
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
    active_relays: &Arc<DashMap<String, ()>>,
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

    // Spawn stream relay if we got a subscription, unless this message was
    // delivered mid-turn or another relay is already active for the conversation.
    if send_result.delivered_midturn {
        debug!(
            conversation_id = %send_result.conversation_id,
            "skipping duplicate ChannelStreamRelay spawn: delivered mid-turn"
        );
        return;
    }

    if let Some(rx) = send_result.stream_rx {
        let Some(guard) = claim_relay_slot(
            send_result.delivered_midturn,
            &send_result.conversation_id,
            active_relays,
        ) else {
            debug!(
                conversation_id = %send_result.conversation_id,
                "skipping duplicate ChannelStreamRelay spawn: relay already active"
            );
            return;
        };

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
        tokio::spawn(async move {
            let _guard = guard;
            relay.run(rx).await;
            if let Err(e) = relay_session_mgr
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
        });
    } else {
        warn!(
            conversation_id = %send_result.conversation_id,
            "no agent task for stream subscription"
        );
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

    #[test]
    fn relay_guard_deduplicates_and_releases_on_drop() {
        let active = Arc::new(DashMap::new());
        let g1 = claim_relay_slot(false, "conv-1", &active);
        assert!(g1.is_some());
        assert!(active.contains_key("conv-1"));

        // Second claim for same conversation must be rejected while active.
        let g2 = claim_relay_slot(false, "conv-1", &active);
        assert!(g2.is_none());

        // Different conversation can still acquire its own relay.
        let g3 = claim_relay_slot(false, "conv-2", &active);
        assert!(g3.is_some());

        drop(g1);
        assert!(!active.contains_key("conv-1"));
        assert!(active.contains_key("conv-2"));

        // Can re-acquire after previous relay finishes.
        let g4 = claim_relay_slot(false, "conv-1", &active);
        assert!(g4.is_some());
    }

    #[test]
    fn delivered_midturn_never_claims_relay_slot() {
        let active = Arc::new(DashMap::new());
        assert!(claim_relay_slot(true, "conv-1", &active).is_none());
        assert!(!active.contains_key("conv-1"));
    }

    #[test]
    fn relay_guard_cleans_up_on_panic() {
        let active = Arc::new(DashMap::new());
        let active_clone = Arc::clone(&active);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = claim_relay_slot(false, "conv-panic", &active_clone).unwrap();
            assert!(active_clone.contains_key("conv-panic"));
            panic!("simulated relay panic");
        }));
        assert!(result.is_err());
        assert!(!active.contains_key("conv-panic"));
    }
}
