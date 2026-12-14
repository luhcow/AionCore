//! Self-describing contract for `aioncore channel`.
//!
//! Static data touching no runtime state so `aioncore channel capabilities`
//! works without runtime environment variables.

use serde_json::{Value, json};

pub(crate) fn data() -> Value {
    let runtime_env = json!([
        "AIONUI_BASE_URL",
        "AIONUI_USER_ID",
        "AIONUI_CONVERSATION_ID",
        "AIONUI_RUNTIME_TOKEN"
    ]);
    json!({
        "schema_version": 1,
        "contract": "agent-facing-channel-cli",
        "stability": "stable",
        "entrypoint": "aioncore channel capabilities",
        "purpose": "Send outbound messages/media and manage dynamic channel handoff routing (handoff, return, status) on an enabled IM channel (e.g. WeChat, Telegram).",
        "commands": {
            "capabilities": { "runtime_env_required": [] },
            "send": {
                "runtime_env_required": runtime_env,
                "input_modes": ["cli_flags", "stdin_json"],
                "flags": {
                    "--to": "Target user: \"current\" (default) or \"<username>\"",
                    "--platform": "Channel platform (default: \"weixin\")",
                    "--chat-id": "Explicit channel chat_id override (optional)",
                    "--text": "Text message body",
                    "--image": "Local image file path (<= 20MB)",
                    "--file": "Local file path (<= 20MB)"
                },
                "stdin_json_schema": {
                    "type": "object",
                    "properties": {
                        "platform": { "type": "string", "default": "weixin" },
                        "to": { "type": "string", "description": "\"current\" or \"<username>\"" },
                        "chat_id": { "type": "string" },
                        "text": { "type": "string" },
                        "image_path": { "type": "string" },
                        "file_path": { "type": "string" }
                    }
                }
            },
            "handoff": {
                "runtime_env_required": runtime_env,
                "input_modes": ["cli_flags", "stdin_json"],
                "description": "Switch the active channel session's bound conversation to another conversation owned by the current user while preserving home_conversation_id.",
                "flags": {
                    "--to": "Target conversation ID (required via flag or stdin JSON)",
                    "--idle-return-secs": "Optional idle auto-return threshold in seconds (defaults to 259200 = 3 days when omitted; pass 0 to disable auto-return)",
                    "--platform": "Optional channel platform filter (e.g. \"weixin\", \"telegram\")",
                    "--chat-id": "Optional explicit channel chat_id filter"
                },
                "stdin_json_schema": {
                    "type": "object",
                    "required": ["to"],
                    "properties": {
                        "to": { "type": "string", "description": "Target conversation ID (alias: conversation_id)" },
                        "idle_return_secs": { "type": "integer", "minimum": 0, "default": 259200 },
                        "platform": { "type": "string" },
                        "chat_id": { "type": "string" }
                    }
                }
            },
            "return": {
                "runtime_env_required": runtime_env,
                "input_modes": ["cli_flags", "stdin_json"],
                "description": "Immediately restore a handed-off channel session back to its home_conversation_id.",
                "flags": {
                    "--platform": "Optional channel platform filter",
                    "--chat-id": "Optional explicit channel chat_id filter"
                },
                "stdin_json_schema": {
                    "type": "object",
                    "properties": {
                        "platform": { "type": "string" },
                        "chat_id": { "type": "string" }
                    }
                }
            },
            "status": {
                "runtime_env_required": runtime_env,
                "input_modes": ["cli_flags", "stdin_json"],
                "description": "Inspect the current bound conversation_id, home_conversation_id, idle_return_secs, handoff_updated_at, and is_handed_off state.",
                "flags": {
                    "--platform": "Optional channel platform filter",
                    "--chat-id": "Optional explicit channel chat_id filter"
                },
                "stdin_json_schema": {
                    "type": "object",
                    "properties": {
                        "platform": { "type": "string" },
                        "chat_id": { "type": "string" }
                    }
                }
            }
        },
        "output_envelope": {
            "success": "boolean",
            "data": "send: { success, platform, chat_id, message_id? } | handoff/return/status: { session_id, platform?, chat_id?, conversation_id, home_conversation_id, idle_return_secs, handoff_updated_at, is_handed_off }",
            "error": "object when success=false: { code, message }",
            "meta": { "schema_version": 1, "command": "string" }
        },
        "errors": [
            "WEIXIN_CONTEXT_TOKEN_EXPIRED",
            "CROSS_ACCOUNT_REFERENCE",
            "FORBIDDEN",
            "NOT_FOUND",
            "BAD_REQUEST",
            "RATE_LIMITED",
            "UNAUTHORIZED",
            "CHANNEL_CLI_SCHEMA_VALIDATION_FAILED",
            "CHANNEL_CLI_TRANSPORT_UNAVAILABLE"
        ]
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capabilities_declares_no_runtime_env_for_itself() {
        assert_eq!(data()["commands"]["capabilities"]["runtime_env_required"], json!([]));
    }

    #[test]
    fn capabilities_documents_send_handoff_return_status_and_error_codes() {
        let data = data();
        assert_eq!(data["contract"], "agent-facing-channel-cli");
        assert!(data["commands"]["send"].is_object());
        assert!(data["commands"]["handoff"].is_object());
        assert!(data["commands"]["return"].is_object());
        assert!(data["commands"]["status"].is_object());
        let errors = data["errors"].as_array().unwrap();
        assert!(errors.contains(&json!("WEIXIN_CONTEXT_TOKEN_EXPIRED")));
        assert!(errors.contains(&json!("CROSS_ACCOUNT_REFERENCE")));
    }
}
