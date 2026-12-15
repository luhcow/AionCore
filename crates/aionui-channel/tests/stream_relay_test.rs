use std::sync::Arc;
use std::time::Duration;

use aionui_ai_agent::AgentStreamEvent;
use aionui_ai_agent::protocol::events::{
    ErrorEventData, FinishEventData, TextEventData, ThinkingEventData, ToolCallEventData, ToolCallStatus,
};
use aionui_channel::stream_relay::{ChannelStreamRelay, MessageRecorder, RelayConfig, throttle_ms_for_platform};
use aionui_channel::types::PluginType;
use tokio::sync::{broadcast, watch};

// ── RelayConfig construction ─────────────────────────────────────

#[test]
fn slack_uses_larger_throttle_than_others() {
    // Slack's chat.update is rate-limited harder, so it gets a wider interval;
    // the other editable platforms must stay at the original 500 ms.
    assert_eq!(throttle_ms_for_platform(PluginType::Slack), 1200);
    assert_eq!(throttle_ms_for_platform(PluginType::Discord), 1000);
    assert_eq!(throttle_ms_for_platform(PluginType::Telegram), 500);
    assert_eq!(throttle_ms_for_platform(PluginType::Lark), 500);
    assert_eq!(throttle_ms_for_platform(PluginType::Dingtalk), 500);
    assert_eq!(throttle_ms_for_platform(PluginType::Weixin), 500);
}

#[test]
fn relay_config_fields() {
    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Telegram,
        plugin_id: "telegram".into(),
        chat_id: "123".into(),
        throttle_ms: 500,
    };
    assert_eq!(config.throttle_ms, 500);
    assert_eq!(config.plugin_id, "telegram");
}

// ── Full relay run with mock ChannelSender ───────────────────────

#[tokio::test]
async fn relay_sends_thinking_then_final_message() {
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let recorder = Arc::new(MessageRecorder::new());

    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Telegram,
        plugin_id: "telegram".into(),
        chat_id: "chat_1".into(),
        throttle_ms: 10,
    };
    let relay = ChannelStreamRelay::new(config, recorder.clone());

    let rx = event_tx.subscribe();

    event_tx
        .send(AgentStreamEvent::Text(TextEventData {
            content: "Hello".into(),
        }))
        .unwrap();
    event_tx
        .send(AgentStreamEvent::Text(TextEventData {
            content: " World".into(),
        }))
        .unwrap();
    event_tx
        .send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    relay.run(rx).await;

    let sends = recorder.take_sends();
    assert!(!sends.is_empty());
    assert!(sends[0].text.as_deref().unwrap().contains("Thinking"));

    let edits = recorder.take_edits();
    let last = edits.last().unwrap();
    assert!(last.text.as_deref().unwrap().contains("Hello World"));
    assert!(last.buttons.is_some());
}

#[tokio::test]
async fn relay_handles_error_event() {
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let recorder = Arc::new(MessageRecorder::new());

    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Telegram,
        plugin_id: "telegram".into(),
        chat_id: "chat_1".into(),
        throttle_ms: 10,
    };
    let relay = ChannelStreamRelay::new(config, recorder.clone());
    let rx = event_tx.subscribe();

    event_tx
        .send(AgentStreamEvent::Error(ErrorEventData::legacy("timeout", None)))
        .unwrap();

    relay.run(rx).await;

    let edits = recorder.take_edits();
    let last = edits.last().unwrap();
    assert!(last.text.as_deref().unwrap().contains("timeout"));
}

#[tokio::test]
async fn weixin_flushes_pending_text_before_tool_call() {
    // Port of AionUi TS fix `406a62665` to the backend relay layer. On
    // WeChat, in-place editing is not supported, so a tool-status update
    // would otherwise overwrite any assistant text the user hasn't yet
    // seen. The relay should flush buffered text as an independent
    // send_message before rendering the tool-call indicator, matching the
    // TS WeixinPlugin.sendTextNow draft-flush behaviour.
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let recorder = Arc::new(MessageRecorder::new());

    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Weixin,
        plugin_id: "weixin".into(),
        chat_id: "chat_1".into(),
        throttle_ms: 10_000, // large throttle so the mid-stream edit doesn't fire
    };
    let relay = ChannelStreamRelay::new(config, recorder.clone());
    let rx = event_tx.subscribe();

    event_tx
        .send(AgentStreamEvent::Text(TextEventData {
            content: "Here is the plan:".into(),
        }))
        .unwrap();
    event_tx
        .send(AgentStreamEvent::ToolCall(ToolCallEventData {
            call_id: "call-1".into(),
            name: "read_file".into(),
            args: serde_json::Value::Null,
            status: ToolCallStatus::Running,
            description: None,
            parent_call_id: None,
            input: None,
            output: None,
        }))
        .unwrap();
    event_tx
        .send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    relay.run(rx).await;

    let sends = recorder.take_sends();
    // WeChat relay does NOT send a "Thinking..." placeholder. The first
    // send_message should be the flushed assistant text triggered by the
    // ToolCall event.
    assert!(!sends.is_empty(), "expected flush send_message, got {:?}", sends);
    let flushed = &sends[0];
    assert!(
        flushed.text.as_deref().unwrap().contains("Here is the plan"),
        "expected flushed text, got {:?}",
        flushed.text
    );
}

#[tokio::test]
async fn telegram_does_not_flush_text_before_tool_call() {
    // Non-WeChat platforms support edit_message, so the TS flush rule does
    // not apply — the relay should continue to edit the placeholder in
    // place without issuing a new send_message for the buffered text.
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let recorder = Arc::new(MessageRecorder::new());

    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Telegram,
        plugin_id: "telegram".into(),
        chat_id: "chat_1".into(),
        throttle_ms: 10_000,
    };
    let relay = ChannelStreamRelay::new(config, recorder.clone());
    let rx = event_tx.subscribe();

    event_tx
        .send(AgentStreamEvent::Text(TextEventData {
            content: "Here is the plan:".into(),
        }))
        .unwrap();
    event_tx
        .send(AgentStreamEvent::ToolCall(ToolCallEventData {
            call_id: "call-1".into(),
            name: "read_file".into(),
            args: serde_json::Value::Null,
            status: ToolCallStatus::Running,
            description: None,
            parent_call_id: None,
            input: None,
            output: None,
        }))
        .unwrap();
    event_tx
        .send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    relay.run(rx).await;

    let sends = recorder.take_sends();
    // Only the "Thinking..." placeholder is sent — no flush on non-WeChat.
    assert_eq!(sends.len(), 1, "unexpected extra sends: {:?}", sends);
}

#[tokio::test]
async fn weixin_skips_flush_when_buffer_is_empty() {
    // Tool call before any assistant text should not trigger a blank flush.
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let recorder = Arc::new(MessageRecorder::new());

    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Weixin,
        plugin_id: "weixin".into(),
        chat_id: "chat_1".into(),
        throttle_ms: 10_000,
    };
    let relay = ChannelStreamRelay::new(config, recorder.clone());
    let rx = event_tx.subscribe();

    event_tx
        .send(AgentStreamEvent::ToolCall(ToolCallEventData {
            call_id: "call-1".into(),
            name: "read_file".into(),
            args: serde_json::Value::Null,
            status: ToolCallStatus::Running,
            description: None,
            parent_call_id: None,
            input: None,
            output: None,
        }))
        .unwrap();
    event_tx
        .send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    relay.run(rx).await;

    let sends = recorder.take_sends();
    // WeChat relay does NOT send Thinking placeholder, and with no buffered
    // text there should be zero sends (no flush needed).
    assert_eq!(sends.len(), 0, "no sends expected for empty buffer: {:?}", sends);
}

#[tokio::test]
async fn relay_handles_channel_closed() {
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let recorder = Arc::new(MessageRecorder::new());

    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Telegram,
        plugin_id: "telegram".into(),
        chat_id: "chat_1".into(),
        throttle_ms: 10,
    };
    let relay = ChannelStreamRelay::new(config, recorder.clone());
    let rx = event_tx.subscribe();

    event_tx
        .send(AgentStreamEvent::Text(TextEventData {
            content: "partial".into(),
        }))
        .unwrap();
    drop(event_tx);

    relay.run(rx).await;

    let edits = recorder.take_edits();
    assert!(!edits.is_empty());
    assert!(edits.last().unwrap().text.as_deref().unwrap().contains("partial"));
}

async fn yield_tasks() {
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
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

#[tokio::test(start_paused = true)]
async fn weixin_idle_flush_debounces_pauses_typing_resumes_and_does_not_duplicate() {
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let recorder = Arc::new(MessageRecorder::new());

    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Weixin,
        plugin_id: "weixin".into(),
        chat_id: "chat_idle".into(),
        throttle_ms: 500,
    };
    let relay = ChannelStreamRelay::new(config, recorder.clone())
        .with_weixin_text_idle_flush_delay(Duration::from_millis(2500))
        .with_weixin_typing_interval(Duration::from_secs(5));
    let rx = event_tx.subscribe();

    let handle = tokio::spawn(async move {
        relay.run(rx).await;
    });

    // Let the relay start and send initial send_typing(true).
    yield_tasks().await;
    assert_eq!(recorder.take_typing(), vec![true]);

    // Send two chunks 1500ms apart (< 2500ms debounce) -> timer resets, neither flushes early.
    event_tx
        .send(AgentStreamEvent::Text(TextEventData {
            content: "Working on it".into(),
        }))
        .unwrap();
    yield_tasks().await;
    tokio::time::advance(Duration::from_millis(1500)).await;
    yield_tasks().await;
    assert!(recorder.take_sends().is_empty(), "should not flush before debounce");

    event_tx
        .send(AgentStreamEvent::Text(TextEventData {
            content: ", please wait...".into(),
        }))
        .unwrap();
    yield_tasks().await;

    // 1500ms after second chunk (3000ms after first) -> debounce was reset so still buffered.
    tokio::time::advance(Duration::from_millis(1500)).await;
    yield_tasks().await;
    assert!(
        recorder.take_sends().is_empty(),
        "debounce timer must reset on new text delta"
    );

    // Advance remaining 1000ms -> buffered text flushes as a single message and typing pauses.
    tokio::time::advance(Duration::from_millis(1000)).await;
    yield_tasks().await;
    let flushed = recorder.take_sends();
    assert_eq!(flushed.len(), 1);
    assert_eq!(flushed[0].text.as_deref(), Some("Working on it, please wait..."));

    let typing_until_pause = recorder.take_typing();
    assert_eq!(
        typing_until_pause,
        vec![false],
        "idle flush must send send_typing(false), got: {typing_until_pause:?}"
    );

    // Stay idle for 15s (3x typing_interval) -> periodic typing refresh MUST remain paused.
    tokio::time::advance(Duration::from_secs(15)).await;
    yield_tasks().await;
    assert!(
        recorder.take_typing().is_empty(),
        "periodic typing must stay paused while idle"
    );

    // Next Thinking event resumes typing indicator.
    event_tx
        .send(AgentStreamEvent::Thinking(ThinkingEventData {
            content: "checking subagent result".into(),
            subject: None,
            duration: None,
            status: None,
        }))
        .unwrap();
    yield_tasks().await;
    assert_eq!(
        recorder.take_typing(),
        vec![true],
        "Thinking event must resume typing indicator"
    );

    // New text + Finish sends ONLY the new text (no duplicate of earlier idle-flushed text).
    event_tx
        .send(AgentStreamEvent::Text(TextEventData {
            content: "All done!".into(),
        }))
        .unwrap();
    event_tx
        .send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("relay should finish")
        .unwrap();

    let final_sends = recorder.take_sends();
    assert_eq!(final_sends.len(), 1);
    assert_eq!(final_sends[0].text.as_deref(), Some("All done!"));
    assert_eq!(recorder.take_typing(), vec![false]);
}

#[tokio::test(start_paused = true)]
async fn weixin_finish_after_idle_flush_does_not_double_send() {
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let recorder = Arc::new(MessageRecorder::new());

    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Weixin,
        plugin_id: "weixin".into(),
        chat_id: "chat_no_dup".into(),
        throttle_ms: 500,
    };
    let relay = ChannelStreamRelay::new(config, recorder.clone())
        .with_weixin_text_idle_flush_delay(Duration::from_millis(2500))
        .with_weixin_typing_interval(Duration::from_secs(5));
    let rx = event_tx.subscribe();

    let handle = tokio::spawn(async move {
        relay.run(rx).await;
    });

    event_tx
        .send(AgentStreamEvent::Text(TextEventData {
            content: "Single reply".into(),
        }))
        .unwrap();
    yield_tasks().await;
    tokio::time::advance(Duration::from_millis(2500)).await;
    yield_tasks().await;

    let flushed = recorder.take_sends();
    assert_eq!(flushed.len(), 1);
    assert_eq!(flushed[0].text.as_deref(), Some("Single reply"));
    assert_eq!(recorder.take_typing(), vec![true, false]);

    // Finish arrives with no new text -> must NOT duplicate text or re-send typing(false).
    event_tx
        .send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("relay should exit on Finish")
        .unwrap();

    assert!(recorder.take_sends().is_empty());
    assert!(recorder.take_typing().is_empty());
}

#[tokio::test(start_paused = true)]
async fn weixin_whitespace_after_idle_flush_and_empty_delta_handling() {
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let recorder = Arc::new(MessageRecorder::new());

    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Weixin,
        plugin_id: "weixin".into(),
        chat_id: "chat_ws".into(),
        throttle_ms: 500,
    };
    let relay = ChannelStreamRelay::new(config, recorder.clone())
        .with_weixin_text_idle_flush_delay(Duration::from_millis(2500))
        .with_weixin_typing_interval(Duration::from_secs(5));
    let rx = event_tx.subscribe();

    let handle = tokio::spawn(async move {
        relay.run(rx).await;
    });
    yield_tasks().await;
    assert_eq!(recorder.take_typing(), vec![true]);

    // 1. Send real text, advance 2000ms, send an empty chunk `""`, then advance 500ms:
    //    the empty chunk MUST NOT postpone the 2500ms idle flush timer.
    event_tx
        .send(AgentStreamEvent::Text(TextEventData {
            content: "First part".into(),
        }))
        .unwrap();
    yield_tasks().await;
    tokio::time::advance(Duration::from_millis(2000)).await;
    yield_tasks().await;

    event_tx
        .send(AgentStreamEvent::Text(TextEventData { content: "".into() }))
        .unwrap();
    yield_tasks().await;

    tokio::time::advance(Duration::from_millis(500)).await;
    yield_tasks().await;
    let flushed = recorder.take_sends();
    assert_eq!(flushed.len(), 1, "empty delta must not postpone idle flush");
    assert_eq!(flushed[0].text.as_deref(), Some("First part"));
    assert_eq!(recorder.take_typing(), vec![false]);

    // 2. While paused idle, send a trailing whitespace-only chunk `"\n"`:
    //    MUST NOT wake typing back to Active, arm periodic typing, or send an empty message.
    event_tx
        .send(AgentStreamEvent::Text(TextEventData { content: "\n".into() }))
        .unwrap();
    yield_tasks().await;
    tokio::time::advance(Duration::from_secs(12)).await;
    yield_tasks().await;
    assert!(
        recorder.take_typing().is_empty(),
        "whitespace-only chunk after idle flush must not re-enable typing"
    );
    assert!(
        recorder.take_sends().is_empty(),
        "whitespace-only chunk must not trigger a message send"
    );

    // 3. Finish cleanly -> no empty message and no redundant typing(false).
    event_tx
        .send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("relay should finish cleanly")
        .unwrap();
    assert!(recorder.take_sends().is_empty());
    assert!(recorder.take_typing().is_empty());
}

#[tokio::test(start_paused = true)]
async fn weixin_cancel_stops_typing_and_suppresses_buffered_and_future_events() {
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let recorder = Arc::new(MessageRecorder::new());

    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Weixin,
        plugin_id: "weixin".into(),
        chat_id: "chat_cancel".into(),
        throttle_ms: 500,
    };
    let relay =
        ChannelStreamRelay::new(config, recorder.clone()).with_weixin_text_idle_flush_delay(Duration::from_secs(10));
    let rx = event_tx.subscribe();

    let handle = tokio::spawn(async move {
        relay.run_with_cancel(rx, cancel_rx).await;
    });

    event_tx
        .send(AgentStreamEvent::Text(TextEventData {
            content: "Buffered specialist draft".into(),
        }))
        .unwrap();
    yield_tasks().await;
    assert_eq!(recorder.take_typing(), vec![true]);
    assert!(recorder.take_sends().is_empty());

    // Detach / cancel the relay.
    cancel_tx.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("cancelled weixin relay should exit immediately")
        .unwrap();

    // Subsequent events from the specialist must have no effect.
    let _ = event_tx.send(AgentStreamEvent::Text(TextEventData {
        content: "Late stray text".into(),
    }));
    let _ = event_tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }));

    assert!(
        recorder.take_sends().is_empty(),
        "cancelled relay must discard buffered text without flushing"
    );
    assert_eq!(
        recorder.take_typing(),
        vec![false],
        "cancelled relay must stop WeChat typing indicator"
    );
}

#[tokio::test]
async fn editable_cancel_exits_without_flushing_final_edit() {
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let recorder = Arc::new(MessageRecorder::new());

    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Telegram,
        plugin_id: "telegram".into(),
        chat_id: "chat_tg_cancel".into(),
        throttle_ms: 60_000,
    };
    let relay = ChannelStreamRelay::new(config, recorder.clone());
    let rx = event_tx.subscribe();

    let handle = tokio::spawn(async move {
        relay.run_with_cancel(rx, cancel_rx).await;
    });

    wait_until(|| recorder.sends_len() >= 1, "Thinking placeholder send").await;
    let sends = recorder.take_sends();
    assert_eq!(sends.len(), 1);

    // First delta edits immediately (last_edit starts at now - throttle); second is buffered.
    event_tx
        .send(AgentStreamEvent::Text(TextEventData {
            content: "chunk 1".into(),
        }))
        .unwrap();
    event_tx
        .send(AgentStreamEvent::Text(TextEventData {
            content: " chunk 2".into(),
        }))
        .unwrap();
    wait_until(|| recorder.edits_len() >= 1, "first throttled edit").await;
    let _ = recorder.take_edits();

    cancel_tx.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("cancelled editable relay should exit immediately")
        .unwrap();

    assert!(
        recorder.take_edits().is_empty(),
        "cancelled editable relay must not send final edit"
    );
}
