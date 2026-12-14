---
name: channel-handoff
description: Dynamically hand off an active IM channel session to a specialist conversation, inspect handoff status, or return control to home.
---

# Channel Handoff Routing Skill

Use `"$AIONUI_HELPER_BIN" channel {handoff,return,status}` to dynamically switch
an active single-user IM channel (e.g. WeChat, Telegram) between a home/router
conversation and specialist conversations (News Bot, Code Bot, Ops Bot, etc.).

## Rules

1. Never pass, inline, export, echo, or set any `AIONUI_...` environment variable.
2. Only hand off to conversations owned by the current user (`session list` provides valid conversation IDs).
3. Idle auto-return defaults to `259200` seconds (3 days) when `--idle-return-secs` is omitted (or pass an explicit `--idle-return-secs`, e.g. `259200` for 3 days, or `0` to disable) so the channel automatically returns to the home conversation on the next inbound message after an idle period (active mid-turn specialists are never preempted).
4. After calling `channel handoff`, read `platform` (and `chat_id` when disambiguating multiple chats) from the response, immediately dispatch the initial task to the specialist via `"$AIONUI_HELPER_BIN" session send-message`, and instruct the specialist to send its first-turn reply with `"$AIONUI_HELPER_BIN" channel send --to current --platform <platform>` (omitting `--platform` defaults to `weixin`, which fails or misroutes on Telegram/Lark/DingTalk/Discord/Slack). Subsequent user messages in the channel will stream directly to the specialist 1:1.
5. Remind the user that they can send `/home` or `/return` at any time to immediately return to the home assistant.
6. Avoid handoff loops: a specialist should call `channel return` to hand control back to home rather than recursively calling `channel handoff` back to home or bouncing between specialists unless the user explicitly asks to switch specialists.
7. If any CLI command fails, report the error from stdout/stderr in normal prose and never claim the handoff or return succeeded.

## Router / Home Bot: Handing Off to a Specialist

1. Find the specialist conversation ID:

```bash
"$AIONUI_HELPER_BIN" session list
```

2. Hand off the active channel session:

```bash
"$AIONUI_HELPER_BIN" channel handoff --to conv_019f… --idle-return-secs 259200
```

3. Forward the user's request to the specialist, passing the `platform` (and `chat_id` if needed) returned by `channel handoff` so its first response goes to the right channel:

```bash
"$AIONUI_HELPER_BIN" session send-message <<'JSON'
{
  "to": "conv_019f…",
  "message": "The user's channel session (platform=<platform>) has been handed off to you. Please handle this request and send your initial reply via `\"$AIONUI_HELPER_BIN\" channel send --to current --platform <platform> --text \"...\"`. When the task is complete or the user asks to go back, call `\"$AIONUI_HELPER_BIN\" channel return`.\n\nUser request: <paste request>"
}
JSON
```

## Specialist Bot: Returning Control to Home

When your specialist task is finished or the user asks to switch back to the main/home assistant, call:

```bash
"$AIONUI_HELPER_BIN" channel return
```

Then confirm to the user that control has been returned to the home assistant.

## Inspecting Current Handoff Status

```bash
"$AIONUI_HELPER_BIN" channel status
```

Returns `session_id`, `platform`, `chat_id`, `conversation_id`, `home_conversation_id`, `idle_return_secs`, `handoff_updated_at`, and `is_handed_off`.

## Stdin JSON Alternative

```bash
"$AIONUI_HELPER_BIN" channel handoff <<'JSON'
{
  "to": "conv_019f…",
  "idle_return_secs": 259200
}
JSON
```

## Exact Schema

```bash
"$AIONUI_HELPER_BIN" channel capabilities
```
