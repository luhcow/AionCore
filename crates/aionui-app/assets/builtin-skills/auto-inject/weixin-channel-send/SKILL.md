---
name: weixin-channel-send
description: Send images, files, or cross-member WeChat messages via the bundled channel CLI.
---

# WeChat Channel Send Skill

Use `"$AIONUI_HELPER_BIN" channel send` to deliver images, files, or cross-member
WeChat messages.

## Rules

1. Never pass, inline, export, echo, or set any `AIONUI_...` environment variable.
2. NEVER include `file://` links or raw local file paths as download links in WeChat prose replies. To deliver an image or file to WeChat, always call `"$AIONUI_HELPER_BIN" channel send`.
3. When sending an image or file AND also answering the user in your normal turn reply, omit redundant verbose `text` in `channel send` so the user does not receive duplicate messages.
4. Target `--to current` (default) for the current user, or `--to <username>` when sending to another team/workspace member (requires high-trust collaboration enabled on the server).
5. On `WEIXIN_CONTEXT_TOKEN_EXPIRED`, stop retrying and tell the user to send any message in WeChat first to activate or refresh the conversation context.
6. If the CLI fails, report the error from stdout/stderr in normal prose and never claim the message or file was delivered.

## Examples

Send an image to the current user (let your turn reply carry the explanation):

```bash
"$AIONUI_HELPER_BIN" channel send --to current --image /abs/path/to/chart.png
```

Send a file to another user:

```bash
"$AIONUI_HELPER_BIN" channel send --to bob --file /abs/path/to/report.pdf --text "Report ready."
```

Stdin JSON alternative:

```bash
"$AIONUI_HELPER_BIN" channel send <<'JSON'
{
  "platform": "weixin",
  "to": "current",
  "image_path": "/abs/path/to/chart.png"
}
JSON
```

## Exact schema

```bash
"$AIONUI_HELPER_BIN" channel capabilities
```
