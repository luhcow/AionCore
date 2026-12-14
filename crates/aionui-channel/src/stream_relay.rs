use std::sync::Arc;
use std::time::{Duration, Instant};

use aionui_ai_agent::AgentStreamEvent;
use async_trait::async_trait;
use tokio::sync::{broadcast, watch};
use tracing::{debug, error, info, warn};

use crate::error::ChannelError;
use crate::formatter::format_text_for_platform;
use crate::message_service::{ChannelMessageService, StreamAction};
use crate::types::{OutgoingMessageType, PluginType, UnifiedOutgoingMessage};

/// Default debounce delay before `run_weixin` auto-flushes buffered text and
/// pauses the WeChat typing indicator while waiting idle.
pub const DEFAULT_WEIXIN_TEXT_IDLE_FLUSH_DELAY: Duration = Duration::from_millis(2500);

/// Default periodic refresh interval for the WeChat typing indicator while
/// the agent is actively streaming or running tools.
pub const DEFAULT_WEIXIN_TYPING_INTERVAL: Duration = Duration::from_secs(5);

/// Configuration for a stream relay session.
#[derive(Debug, Clone)]
pub struct RelayConfig {
    pub owner_user_id: String,
    pub platform: PluginType,
    pub plugin_id: String,
    pub chat_id: String,
    pub throttle_ms: u64,
}

/// Per-platform minimum interval between streaming `edit_message` calls.
///
/// Slack's `chat.update` is rate-limited more aggressively than the other
/// editable platforms, so it uses a larger interval; Telegram/Lark/DingTalk
/// keep the original 500 ms cadence.
pub fn throttle_ms_for_platform(platform: PluginType) -> u64 {
    match platform {
        PluginType::Slack => 1200,
        PluginType::Discord => 1000,
        _ => 500,
    }
}

/// Abstraction for sending/editing messages through a channel plugin.
///
/// Decouples ChannelStreamRelay from ChannelManager for testability.
#[async_trait]
pub trait ChannelSender: Send + Sync {
    async fn send_message(
        &self,
        owner_user_id: &str,
        plugin_id: &str,
        chat_id: &str,
        message: UnifiedOutgoingMessage,
    ) -> Result<String, ChannelError>;

    async fn edit_message(
        &self,
        owner_user_id: &str,
        plugin_id: &str,
        chat_id: &str,
        message_id: &str,
        message: UnifiedOutgoingMessage,
    ) -> Result<(), ChannelError>;

    /// Best-effort typing indicator notification (`true` = start, `false` = stop).
    async fn send_typing(
        &self,
        _owner_user_id: &str,
        _plugin_id: &str,
        _chat_id: &str,
        _is_typing: bool,
    ) -> Result<(), ChannelError> {
        Ok(())
    }
}

/// Lifecycle state of the WeChat typing indicator within a single relay turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WeixinTypingState {
    /// Typing indicator is currently shown; periodic keep-alive refresh is enabled.
    Active,
    /// Typing indicator was explicitly stopped after an idle text auto-flush;
    /// will resume on the next text/thinking/tool event.
    PausedIdle,
    /// Typing indicator failed or timed out; do not hammer `send_typing` on every delta.
    Disabled,
}

/// Relays agent stream events to an IM platform.
///
/// Responsibilities:
/// - Send "Thinking..." placeholder on start (editable platforms) or manage typing indicator (WeChat)
/// - Accumulate text, throttled editMessage every N ms (or idle/tool-call flush on WeChat)
/// - Send final message with action buttons on Finish
/// - Send error message on Error
/// - Stop immediately without flushing when cancelled/detached
pub struct ChannelStreamRelay {
    config: RelayConfig,
    sender: Arc<dyn ChannelSender>,
    weixin_text_idle_flush_delay: Duration,
    weixin_typing_interval: Duration,
}

impl ChannelStreamRelay {
    pub fn new(config: RelayConfig, sender: Arc<dyn ChannelSender>) -> Self {
        Self {
            config,
            sender,
            weixin_text_idle_flush_delay: DEFAULT_WEIXIN_TEXT_IDLE_FLUSH_DELAY,
            weixin_typing_interval: DEFAULT_WEIXIN_TYPING_INTERVAL,
        }
    }

    /// Overrides the idle debounce delay before `run_weixin` auto-flushes
    /// buffered text and pauses the typing indicator.
    pub fn with_weixin_text_idle_flush_delay(mut self, delay: Duration) -> Self {
        self.weixin_text_idle_flush_delay = delay;
        self
    }

    /// Overrides the periodic typing-indicator refresh interval for `run_weixin`.
    pub fn with_weixin_typing_interval(mut self, interval: Duration) -> Self {
        self.weixin_typing_interval = interval;
        self
    }

    /// Run the relay loop until the agent stream ends.
    pub async fn run(self, rx: broadcast::Receiver<AgentStreamEvent>) {
        self.run_inner(rx, None).await;
    }

    /// Run the relay loop until the agent stream ends or `cancel_rx` becomes `true`.
    ///
    /// When cancelled (e.g. user ran `/home` or `/return` to leave a specialist),
    /// buffered text is discarded without sending and any active WeChat typing
    /// indicator is stopped immediately.
    pub async fn run_with_cancel(self, rx: broadcast::Receiver<AgentStreamEvent>, cancel_rx: watch::Receiver<bool>) {
        self.run_inner(rx, Some(cancel_rx)).await;
    }

    async fn run_inner(self, rx: broadcast::Receiver<AgentStreamEvent>, cancel_rx: Option<watch::Receiver<bool>>) {
        if is_weixin_platform(self.config.platform) {
            self.run_weixin(rx, cancel_rx).await;
        } else {
            self.run_editable(rx, cancel_rx).await;
        }
    }

    async fn send_weixin_typing(&self, typing_timeout: Duration, is_typing: bool) -> bool {
        tokio::time::timeout(
            typing_timeout,
            self.sender.send_typing(
                &self.config.owner_user_id,
                &self.config.plugin_id,
                &self.config.chat_id,
                is_typing,
            ),
        )
        .await
        .map(|r| r.is_ok())
        .unwrap_or(false)
    }

    /// WeChat-specific relay: no edit support; accumulates text and flushes on
    /// tool call, text-idle timeout, finish, or stream close.
    async fn run_weixin(
        self,
        mut rx: broadcast::Receiver<AgentStreamEvent>,
        mut cancel_rx: Option<watch::Receiver<bool>>,
    ) {
        if is_cancelled(&cancel_rx) {
            return;
        }

        let mut text_buffer = String::new();
        let mut has_content = false;
        let mut total_sent_len = 0usize;

        let typing_timeout = Duration::from_secs(2);
        let mut typing_state = if self.send_weixin_typing(typing_timeout, true).await {
            WeixinTypingState::Active
        } else {
            WeixinTypingState::Disabled
        };

        let mut typing_interval = tokio::time::interval(self.weixin_typing_interval);
        typing_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Consume the immediate zero-delay first tick so repeats occur on cadence.
        typing_interval.tick().await;

        let idle_flush_sleep = tokio::time::sleep(self.weixin_text_idle_flush_delay);
        tokio::pin!(idle_flush_sleep);
        let mut idle_flush_armed = false;

        loop {
            tokio::select! {
                biased;
                _ = wait_cancelled(&mut cancel_rx) => {
                    info!(
                        plugin_id = %self.config.plugin_id,
                        chat_id = %self.config.chat_id,
                        discarded_buffer_len = text_buffer.len(),
                        "channel stream relay cancelled/detached (weixin)"
                    );
                    break;
                }
                recv_res = rx.recv() => match recv_res {
                    Ok(event) => match ChannelMessageService::process_stream_event(&event) {
                        Some(StreamAction::AppendText(chunk)) => {
                            if !chunk.is_empty() && typing_state == WeixinTypingState::PausedIdle {
                                typing_state = if self.send_weixin_typing(typing_timeout, true).await {
                                    typing_interval.reset();
                                    WeixinTypingState::Active
                                } else {
                                    WeixinTypingState::Disabled
                                };
                            }
                            text_buffer.push_str(&chunk);
                            if !text_buffer.trim().is_empty() {
                                has_content = true;
                                idle_flush_sleep
                                    .as_mut()
                                    .reset(tokio::time::Instant::now() + self.weixin_text_idle_flush_delay);
                                idle_flush_armed = true;
                            }
                        }
                        Some(StreamAction::Thinking(_)) if typing_state == WeixinTypingState::PausedIdle => {
                            typing_state = if self.send_weixin_typing(typing_timeout, true).await {
                                typing_interval.reset();
                                WeixinTypingState::Active
                            } else {
                                WeixinTypingState::Disabled
                            };
                        }
                        Some(StreamAction::Thinking(_)) => {}
                        Some(StreamAction::ToolCall { .. }) => {
                            if !text_buffer.trim().is_empty() {
                                let formatted = format_text_for_platform(&text_buffer, self.config.platform);
                                let flush_msg = ChannelMessageService::build_streaming_message(&formatted);
                                let _ = self
                                    .sender
                                    .send_message(
                                        &self.config.owner_user_id,
                                        &self.config.plugin_id,
                                        &self.config.chat_id,
                                        flush_msg,
                                    )
                                    .await;
                                total_sent_len += text_buffer.len();
                                text_buffer.clear();
                                has_content = true;
                            }
                            idle_flush_armed = false;
                            if typing_state == WeixinTypingState::PausedIdle {
                                typing_state = if self.send_weixin_typing(typing_timeout, true).await {
                                    typing_interval.reset();
                                    WeixinTypingState::Active
                                } else {
                                    WeixinTypingState::Disabled
                                };
                            }
                        }
                        Some(StreamAction::Finish) => {
                            if !text_buffer.trim().is_empty() {
                                let formatted = format_text_for_platform(&text_buffer, self.config.platform);
                                let final_msg = ChannelMessageService::build_final_message(&formatted);
                                let _ = self
                                    .sender
                                    .send_message(
                                        &self.config.owner_user_id,
                                        &self.config.plugin_id,
                                        &self.config.chat_id,
                                        final_msg,
                                    )
                                    .await;
                                total_sent_len += text_buffer.len();
                                text_buffer.clear();
                                has_content = true;
                            }
                            info!(
                                plugin_id = %self.config.plugin_id,
                                chat_id = %self.config.chat_id,
                                text_len = total_sent_len,
                                has_content,
                                "channel stream relay finished (weixin)"
                            );
                            break;
                        }
                        Some(StreamAction::Error(msg)) => {
                            let error_msg = UnifiedOutgoingMessage {
                                message_type: OutgoingMessageType::Text,
                                text: Some(format!("\u{274c} {msg}")),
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
                            let _ = self
                                .sender
                                .send_message(
                                    &self.config.owner_user_id,
                                    &self.config.plugin_id,
                                    &self.config.chat_id,
                                    error_msg,
                                )
                                .await;
                            break;
                        }
                        None => {}
                    },
                    Err(broadcast::error::RecvError::Closed) => {
                        if !text_buffer.trim().is_empty() {
                            let formatted = format_text_for_platform(&text_buffer, self.config.platform);
                            let final_msg = ChannelMessageService::build_final_message(&formatted);
                            let _ = self
                                .sender
                                .send_message(
                                    &self.config.owner_user_id,
                                    &self.config.plugin_id,
                                    &self.config.chat_id,
                                    final_msg,
                                )
                                .await;
                            total_sent_len += text_buffer.len();
                            text_buffer.clear();
                            has_content = true;
                        }
                        debug!(
                            plugin_id = %self.config.plugin_id,
                            chat_id = %self.config.chat_id,
                            text_len = total_sent_len,
                            has_content,
                            "channel stream relay closed (weixin)"
                        );
                        break;
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        warn!(lagged = n, "channel stream relay lagged (weixin)");
                    }
                },
                _ = &mut idle_flush_sleep, if idle_flush_armed => {
                    idle_flush_armed = false;
                    if !text_buffer.trim().is_empty() {
                        let formatted = format_text_for_platform(&text_buffer, self.config.platform);
                        let flush_msg = ChannelMessageService::build_streaming_message(&formatted);
                        let _ = self
                            .sender
                            .send_message(
                                &self.config.owner_user_id,
                                &self.config.plugin_id,
                                &self.config.chat_id,
                                flush_msg,
                            )
                            .await;
                        total_sent_len += text_buffer.len();
                        text_buffer.clear();
                        has_content = true;
                        if typing_state == WeixinTypingState::Active {
                            let _ = self.send_weixin_typing(typing_timeout, false).await;
                            typing_state = WeixinTypingState::PausedIdle;
                        }
                    }
                }
                _ = typing_interval.tick(), if typing_state == WeixinTypingState::Active => {
                    if !self.send_weixin_typing(typing_timeout, true).await {
                        typing_state = WeixinTypingState::Disabled;
                    }
                }
            }
        }

        if typing_state == WeixinTypingState::Active {
            let _ = self.send_weixin_typing(typing_timeout, false).await;
        }

        debug!(
            plugin_id = %self.config.plugin_id,
            chat_id = %self.config.chat_id,
            "channel stream relay exited (weixin)"
        );
    }

    /// Standard relay for platforms that support edit (Telegram, Lark, DingTalk).
    async fn run_editable(
        self,
        mut rx: broadcast::Receiver<AgentStreamEvent>,
        mut cancel_rx: Option<watch::Receiver<bool>>,
    ) {
        if is_cancelled(&cancel_rx) {
            return;
        }

        let throttle = Duration::from_millis(self.config.throttle_ms);

        let thinking_msg = ChannelMessageService::build_thinking_message();
        let thinking_msg_id = match self
            .sender
            .send_message(
                &self.config.owner_user_id,
                &self.config.plugin_id,
                &self.config.chat_id,
                thinking_msg,
            )
            .await
        {
            Ok(id) => id,
            Err(e) => {
                error!(error = %e, "failed to send thinking message");
                return;
            }
        };

        let mut text_buffer = String::new();
        let mut last_edit = Instant::now() - throttle;
        let mut has_content = false;

        loop {
            tokio::select! {
                biased;
                _ = wait_cancelled(&mut cancel_rx) => {
                    info!(
                        plugin_id = %self.config.plugin_id,
                        chat_id = %self.config.chat_id,
                        "channel stream relay cancelled/detached"
                    );
                    break;
                }
                recv_res = rx.recv() => match recv_res {
                    Ok(event) => match ChannelMessageService::process_stream_event(&event) {
                        Some(StreamAction::AppendText(chunk)) => {
                            text_buffer.push_str(&chunk);
                            has_content = true;
                            if last_edit.elapsed() >= throttle {
                                let formatted = format_text_for_platform(&text_buffer, self.config.platform);
                                let msg = ChannelMessageService::build_streaming_message(&formatted);
                                let _ = self
                                    .sender
                                    .edit_message(
                                        &self.config.owner_user_id,
                                        &self.config.plugin_id,
                                        &self.config.chat_id,
                                        &thinking_msg_id,
                                        msg,
                                    )
                                    .await;
                                last_edit = Instant::now();
                            }
                        }
                        Some(StreamAction::Thinking(_)) => {}
                        Some(StreamAction::ToolCall { name, .. }) => {
                            let msg = ChannelMessageService::build_streaming_message(&format!("\u{23f3} {name}..."));
                            let _ = self
                                .sender
                                .edit_message(
                                    &self.config.owner_user_id,
                                    &self.config.plugin_id,
                                    &self.config.chat_id,
                                    &thinking_msg_id,
                                    msg,
                                )
                                .await;
                        }
                        Some(StreamAction::Finish) => {
                            self.send_final_edit(&text_buffer, has_content, &thinking_msg_id).await;
                            info!(
                                plugin_id = %self.config.plugin_id,
                                chat_id = %self.config.chat_id,
                                text_len = text_buffer.len(),
                                "channel stream relay finished"
                            );
                            break;
                        }
                        Some(StreamAction::Error(msg)) => {
                            let error_msg = UnifiedOutgoingMessage {
                                message_type: OutgoingMessageType::Text,
                                text: Some(format!("\u{274c} {msg}")),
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
                            let _ = self
                                .sender
                                .edit_message(
                                    &self.config.owner_user_id,
                                    &self.config.plugin_id,
                                    &self.config.chat_id,
                                    &thinking_msg_id,
                                    error_msg,
                                )
                                .await;
                            break;
                        }
                        None => {}
                    },
                    Err(broadcast::error::RecvError::Closed) => {
                        warn!("channel stream relay: broadcast closed without terminal event");
                        self.send_final_edit(&text_buffer, has_content, &thinking_msg_id).await;
                        break;
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        warn!(lagged = n, "channel stream relay lagged");
                    }
                }
            }
        }

        debug!(
            plugin_id = %self.config.plugin_id,
            chat_id = %self.config.chat_id,
            "channel stream relay exited"
        );
    }

    async fn send_final_edit(&self, text_buffer: &str, has_content: bool, msg_id: &str) {
        if has_content {
            let formatted = format_text_for_platform(text_buffer, self.config.platform);
            let final_msg = ChannelMessageService::build_final_message(&formatted);
            let _ = self
                .sender
                .edit_message(
                    &self.config.owner_user_id,
                    &self.config.plugin_id,
                    &self.config.chat_id,
                    msg_id,
                    final_msg,
                )
                .await;
        }
    }
}

fn is_cancelled(cancel_rx: &Option<watch::Receiver<bool>>) -> bool {
    cancel_rx.as_ref().is_some_and(|rx| *rx.borrow())
}

async fn wait_cancelled(cancel_rx: &mut Option<watch::Receiver<bool>>) {
    let Some(rx) = cancel_rx.as_mut() else {
        std::future::pending::<()>().await;
        return;
    };
    loop {
        if *rx.borrow_and_update() {
            return;
        }
        if rx.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// WeChat / WeCom channels cannot edit messages in place — each reply must be
/// a new send. The relay uses this predicate to flush pending assistant text
/// before rendering silent/non-text events (tool calls etc.) to avoid either
/// overwriting it with a tool-status indicator or deferring it until Finish.
fn is_weixin_platform(platform: PluginType) -> bool {
    matches!(platform, PluginType::Weixin)
}

// ── Test helpers (pub so integration tests can use them) ─────────

/// Records send/edit/typing calls for test assertions.
pub struct MessageRecorder {
    sends: std::sync::Mutex<Vec<UnifiedOutgoingMessage>>,
    edits: std::sync::Mutex<Vec<UnifiedOutgoingMessage>>,
    typing: std::sync::Mutex<Vec<bool>>,
}

impl MessageRecorder {
    pub fn new() -> Self {
        Self {
            sends: std::sync::Mutex::new(Vec::new()),
            edits: std::sync::Mutex::new(Vec::new()),
            typing: std::sync::Mutex::new(Vec::new()),
        }
    }

    pub fn take_sends(&self) -> Vec<UnifiedOutgoingMessage> {
        std::mem::take(&mut self.sends.lock().unwrap())
    }

    pub fn take_edits(&self) -> Vec<UnifiedOutgoingMessage> {
        std::mem::take(&mut self.edits.lock().unwrap())
    }

    pub fn take_typing(&self) -> Vec<bool> {
        std::mem::take(&mut self.typing.lock().unwrap())
    }
}

impl Default for MessageRecorder {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl ChannelSender for MessageRecorder {
    async fn send_message(
        &self,
        _owner_user_id: &str,
        _plugin_id: &str,
        _chat_id: &str,
        message: UnifiedOutgoingMessage,
    ) -> Result<String, ChannelError> {
        self.sends.lock().unwrap().push(message);
        Ok("msg-1".into())
    }

    async fn edit_message(
        &self,
        _owner_user_id: &str,
        _plugin_id: &str,
        _chat_id: &str,
        _message_id: &str,
        message: UnifiedOutgoingMessage,
    ) -> Result<(), ChannelError> {
        self.edits.lock().unwrap().push(message);
        Ok(())
    }

    async fn send_typing(
        &self,
        _owner_user_id: &str,
        _plugin_id: &str,
        _chat_id: &str,
        is_typing: bool,
    ) -> Result<(), ChannelError> {
        self.typing.lock().unwrap().push(is_typing);
        Ok(())
    }
}
