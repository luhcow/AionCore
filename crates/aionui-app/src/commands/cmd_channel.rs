//! `aioncore channel` — the agent-facing outbound channel CLI.
//!
//! Calls `POST /api/runtime/channel/send` using the three runtime auth headers
//! (`x-aionui-user-id`, `x-aionui-conversation-id`, `x-aionui-runtime-token`) and
//! accepts either CLI flags (`--to`, `--platform`, `--chat-id`, `--text`,
//! `--image`, `--file`) or a stdin JSON object.

use std::ffi::OsString;
use std::io::{self, IsTerminal, Read, Write};
use std::process::ExitCode;

use aionui_api_types::ChannelSendRequest;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::cli::{ChannelArgs, ChannelCommand, ChannelSendArgs};
use crate::commands::channel_capabilities;

const ENV_BASE_URL: &str = "AIONUI_BASE_URL";
const ENV_USER_ID: &str = "AIONUI_USER_ID";
const ENV_CONVERSATION_ID: &str = "AIONUI_CONVERSATION_ID";
const ENV_RUNTIME_TOKEN: &str = "AIONUI_RUNTIME_TOKEN";
const DEFAULT_PLATFORM: &str = "weixin";

pub(crate) async fn run_channel(args: ChannelArgs) -> ExitCode {
    match run_channel_inner(args).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(code) => code,
    }
}

async fn run_channel_inner(args: ChannelArgs) -> Result<(), ExitCode> {
    match args.command {
        ChannelCommand::Capabilities => print_envelope_success("channel capabilities", channel_capabilities::data()),
        ChannelCommand::Send(send_args) => send(send_args).await,
        ChannelCommand::Unknown(path) => Err(unknown_command("channel", path, "unknown channel command")),
    }
}

async fn send(args: ChannelSendArgs) -> Result<(), ExitCode> {
    let command = "channel send";
    let stdin_raw = maybe_read_stdin(command, &args)?;
    let request = build_send_request(command, args, stdin_raw.as_deref())?;
    let env = runtime_env(command)?;
    let url = format!("{}/api/runtime/channel/send", env.base_url.trim_end_matches('/'));
    let response = reqwest::Client::new()
        .post(url)
        .headers(env.headers(command)?)
        .json(&request)
        .send()
        .await
        .map_err(|error| {
            print_failure(
                command,
                "CHANNEL_CLI_HTTP_BRIDGE_FAILED",
                "CHANNEL_CLI_TRANSPORT_UNAVAILABLE",
                error.to_string(),
            )
        })?;

    handle_http_response(command, response).await
}

fn maybe_read_stdin(command: &str, args: &ChannelSendArgs) -> Result<Option<String>, ExitCode> {
    let has_content_flag = args.text.is_some() || args.image.is_some() || args.file.is_some();
    if has_content_flag || io::stdin().is_terminal() {
        return Ok(None);
    }
    let mut input = String::new();
    io::stdin().read_to_string(&mut input).map_err(|error| {
        print_failure(
            command,
            "CHANNEL_CLI_STDIN_READ_FAILED",
            "CHANNEL_CLI_SCHEMA_VALIDATION_FAILED",
            error.to_string(),
        )
    })?;
    if input.trim().is_empty() {
        Ok(None)
    } else {
        Ok(Some(input))
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct StdinChannelSendInput {
    #[serde(default)]
    platform: Option<String>,
    #[serde(default)]
    to: Option<String>,
    #[serde(default)]
    chat_id: Option<String>,
    #[serde(default)]
    text: Option<String>,
    #[serde(default, alias = "image")]
    image_path: Option<String>,
    #[serde(default, alias = "file")]
    file_path: Option<String>,
}

fn non_empty_opt(value: Option<String>) -> Option<String> {
    value.map(|v| v.trim().to_owned()).filter(|v| !v.is_empty())
}

fn build_send_request(
    command: &str,
    args: ChannelSendArgs,
    stdin_raw: Option<&str>,
) -> Result<ChannelSendRequest, ExitCode> {
    let stdin_input = match stdin_raw {
        Some(raw) if !raw.trim().is_empty() => serde_json::from_str::<StdinChannelSendInput>(raw).map_err(|error| {
            print_failure(
                command,
                "CHANNEL_CLI_STDIN_JSON_INVALID",
                "CHANNEL_CLI_SCHEMA_VALIDATION_FAILED",
                format!("invalid stdin JSON: {error}"),
            )
        })?,
        _ => StdinChannelSendInput::default(),
    };

    let platform = non_empty_opt(args.platform)
        .or_else(|| non_empty_opt(stdin_input.platform))
        .unwrap_or_else(|| DEFAULT_PLATFORM.to_owned());
    let to = non_empty_opt(args.to).or_else(|| non_empty_opt(stdin_input.to));
    let chat_id = non_empty_opt(args.chat_id).or_else(|| non_empty_opt(stdin_input.chat_id));
    let text = args
        .text
        .filter(|t| !t.trim().is_empty())
        .or_else(|| stdin_input.text.filter(|t| !t.trim().is_empty()));
    let image_path = non_empty_opt(args.image).or_else(|| non_empty_opt(stdin_input.image_path));
    let file_path = non_empty_opt(args.file).or_else(|| non_empty_opt(stdin_input.file_path));

    if text.is_none() && image_path.is_none() && file_path.is_none() {
        return Err(print_failure(
            command,
            "CHANNEL_CLI_SCHEMA_VALIDATION_FAILED",
            "CHANNEL_CLI_SCHEMA_VALIDATION_FAILED",
            "At least one of --text, --image, or --file (or equivalent stdin JSON field) must be provided".to_owned(),
        ));
    }

    Ok(ChannelSendRequest {
        platform,
        to,
        chat_id,
        text,
        image_path,
        file_path,
    })
}

async fn handle_http_response(command: &str, response: reqwest::Response) -> Result<(), ExitCode> {
    let status = response.status();
    let text = response.text().await.map_err(|error| {
        print_failure(
            command,
            "CHANNEL_CLI_HTTP_RESPONSE_FAILED",
            "CHANNEL_CLI_TRANSPORT_UNAVAILABLE",
            error.to_string(),
        )
    })?;

    let parsed: Option<Value> = serde_json::from_str(&text).ok();
    if !status.is_success() {
        let code = parsed
            .as_ref()
            .and_then(|v| v.get("code"))
            .and_then(Value::as_str)
            .unwrap_or("HTTP_STATUS_ERROR")
            .to_owned();
        let message = parsed
            .as_ref()
            .and_then(|v| v.get("error"))
            .and_then(Value::as_str)
            .unwrap_or_else(|| {
                status
                    .canonical_reason()
                    .unwrap_or("runtime bridge returned non-success status")
            })
            .to_owned();
        eprintln!(
            "CHANNEL_CLI_HTTP_STATUS_ERROR command=\"{command}\" status={} code={code}",
            status.as_u16()
        );
        let _ = print_json(&json!({
            "success": false,
            "error": {
                "code": code,
                "message": message,
            },
            "meta": {
                "schema_version": 1,
                "command": command,
            }
        }));
        return Err(ExitCode::from(3));
    }

    let data = parsed
        .as_ref()
        .and_then(|v| v.get("data").cloned())
        .or(parsed)
        .unwrap_or_else(|| json!({ "raw": text }));
    print_envelope_success(command, data)
}

struct RuntimeEnv {
    base_url: String,
    user_id: String,
    conversation_id: String,
    runtime_token: String,
}

impl RuntimeEnv {
    fn headers(&self, command: &str) -> Result<reqwest::header::HeaderMap, ExitCode> {
        let mut headers = reqwest::header::HeaderMap::new();
        for (name, value) in [
            ("x-aionui-user-id", &self.user_id),
            ("x-aionui-conversation-id", &self.conversation_id),
            ("x-aionui-runtime-token", &self.runtime_token),
        ] {
            let parsed = value.parse().map_err(|_| {
                // Only log the header name; never include token values in stderr or stdout.
                print_failure(
                    command,
                    "CHANNEL_CLI_HEADER_INVALID",
                    "CHANNEL_CLI_TRANSPORT_UNAVAILABLE",
                    format!("environment variable for {name} is not a valid header value"),
                )
            })?;
            headers.insert(name, parsed);
        }
        Ok(headers)
    }
}

fn runtime_env(command: &str) -> Result<RuntimeEnv, ExitCode> {
    Ok(RuntimeEnv {
        base_url: required_env(command, ENV_BASE_URL)?,
        user_id: required_env(command, ENV_USER_ID)?,
        conversation_id: required_env(command, ENV_CONVERSATION_ID)?,
        runtime_token: required_env(command, ENV_RUNTIME_TOKEN)?,
    })
}

fn required_env(command: &str, name: &'static str) -> Result<String, ExitCode> {
    std::env::var(name)
        .ok()
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
        .ok_or_else(|| {
            print_failure(
                command,
                "CHANNEL_CLI_ENV_MISSING",
                "CHANNEL_CLI_TRANSPORT_UNAVAILABLE",
                format!("missing required environment variable: {name}"),
            )
        })
}

fn unknown_command(prefix: &str, path: Vec<OsString>, message: &'static str) -> ExitCode {
    let suffix = path
        .into_iter()
        .map(|part| part.to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join(" ");
    let command = if suffix.is_empty() {
        prefix.to_owned()
    } else {
        format!("{prefix} {suffix}")
    };
    print_failure(
        &command,
        "CHANNEL_CLI_UNKNOWN_COMMAND",
        "CHANNEL_CLI_SCHEMA_VALIDATION_FAILED",
        message.to_owned(),
    )
}

fn print_envelope_success(command: &str, data: Value) -> Result<(), ExitCode> {
    print_json(&json!({
        "success": true,
        "data": data,
        "meta": {
            "schema_version": 1,
            "command": command,
        }
    }))
}

fn print_failure(command: &str, stderr_code: &'static str, error_code: &'static str, message: String) -> ExitCode {
    eprintln!("{stderr_code} command=\"{command}\": {message}");
    let _ = print_json(&json!({
        "success": false,
        "error": {
            "code": error_code,
            "message": message,
        },
        "meta": {
            "schema_version": 1,
            "command": command,
        }
    }));
    ExitCode::from(2)
}

fn print_json<T: serde::Serialize>(value: &T) -> Result<(), ExitCode> {
    let rendered = serde_json::to_string_pretty(value).map_err(|_| ExitCode::from(1))?;
    let mut stdout = io::stdout();
    stdout
        .write_all(rendered.as_bytes())
        .and_then(|_| stdout.write_all(b"\n"))
        .map_err(|_| ExitCode::from(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn empty_send_args() -> ChannelSendArgs {
        ChannelSendArgs {
            to: None,
            platform: None,
            chat_id: None,
            text: None,
            image: None,
            file: None,
        }
    }

    #[test]
    fn build_send_request_supports_cli_flags_with_default_weixin_platform() {
        let mut args = empty_send_args();
        args.to = Some("bob".into());
        args.image = Some("/tmp/chart.png".into());

        let req = build_send_request("channel send", args, None).unwrap();
        assert_eq!(req.platform, "weixin");
        assert_eq!(req.to.as_deref(), Some("bob"));
        assert_eq!(req.image_path.as_deref(), Some("/tmp/chart.png"));
        assert!(req.text.is_none());
        assert!(req.file_path.is_none());
    }

    #[test]
    fn build_send_request_supports_stdin_json_and_aliases() {
        let raw = r#"{"platform":"weixin","to":"current","file":"/tmp/report.pdf","text":"see attached"}"#;
        let req = build_send_request("channel send", empty_send_args(), Some(raw)).unwrap();
        assert_eq!(req.platform, "weixin");
        assert_eq!(req.to.as_deref(), Some("current"));
        assert_eq!(req.file_path.as_deref(), Some("/tmp/report.pdf"));
        assert_eq!(req.text.as_deref(), Some("see attached"));
    }

    #[test]
    fn build_send_request_merges_flags_over_stdin_json() {
        let mut args = empty_send_args();
        args.to = Some("alice".into());
        let raw = r#"{"to":"bob","text":"hi"}"#;
        let req = build_send_request("channel send", args, Some(raw)).unwrap();
        assert_eq!(req.platform, "weixin");
        assert_eq!(req.to.as_deref(), Some("alice"));
        assert_eq!(req.text.as_deref(), Some("hi"));
    }

    #[test]
    fn build_send_request_rejects_empty_content() {
        let err = build_send_request("channel send", empty_send_args(), Some(r#"{"to":"current"}"#));
        assert!(err.is_err());
    }

    #[test]
    fn malformed_runtime_header_fails_without_panicking() {
        let env = RuntimeEnv {
            base_url: "http://127.0.0.1:1".into(),
            user_id: "u1".into(),
            conversation_id: "c1".into(),
            runtime_token: "bad\nsecret".into(),
        };
        assert!(env.headers("channel send").is_err());
    }
}
