//! Self-describing contract for `aioncore channel`.
//!
//! Static data touching no runtime state so `aioncore channel capabilities`
//! works without runtime environment variables.

use serde_json::{Value, json};

pub(crate) fn data() -> Value {
    json!({
        "schema_version": 1,
        "contract": "agent-facing-channel-cli",
        "stability": "stable",
        "entrypoint": "aioncore channel capabilities",
        "purpose": "Send outbound text messages, images, or files through an enabled IM channel (e.g. WeChat) for the current user or another team/user under high-trust collab.",
        "commands": {
            "capabilities": { "runtime_env_required": [] },
            "send": {
                "runtime_env_required": [
                    "AIONUI_BASE_URL",
                    "AIONUI_USER_ID",
                    "AIONUI_CONVERSATION_ID",
                    "AIONUI_RUNTIME_TOKEN"
                ],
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
            }
        },
        "output_envelope": {
            "success": "boolean",
            "data": "object when success=true: { success, platform, chat_id, message_id? }",
            "error": "object when success=false: { code, message }",
            "meta": { "schema_version": 1, "command": "string" }
        },
        "errors": [
            "WEIXIN_CONTEXT_TOKEN_EXPIRED",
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
    fn capabilities_documents_send_command_and_weixin_error_code() {
        let data = data();
        assert_eq!(data["contract"], "agent-facing-channel-cli");
        assert!(data["commands"]["send"].is_object());
        let errors = data["errors"].as_array().unwrap();
        assert!(errors.contains(&json!("WEIXIN_CONTEXT_TOKEN_EXPIRED")));
    }
}
