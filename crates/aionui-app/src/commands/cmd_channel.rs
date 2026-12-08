//! `aioncore channel` — the agent-facing channel CLI.
//!
//! Calls `/api/runtime/channel/{send,handoff,return,status}` using the three
//! runtime auth headers (`x-aionui-user-id`, `x-aionui-conversation-id`,
//! `x-aionui-runtime-token`) and accepts either CLI flags or a stdin JSON object.

use std::ffi::OsString;
use std::io::{self, IsTerminal, Read, Write};
use std::process::ExitCode;

use aionui_api_types::{ChannelHandoffRequest, ChannelReturnRequest, ChannelSendRequest, ChannelStatusQuery};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::cli::{ChannelArgs, ChannelCommand, ChannelHandoffArgs, ChannelSendArgs, ChannelSessionTargetArgs};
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
        ChannelCommand::Handoff(handoff_args) => handoff(handoff_args).await,
        ChannelCommand::Return(target_args) => return_home(target_args).await,
        ChannelCommand::Status(target_args) => status(target_args).await,
        ChannelCommand::Unknown(path) => Err(unknown_command("channel", path, "unknown channel command")),
    }
}

async fn send(args: ChannelSendArgs) -> Result<(), ExitCode> {
    let command = "channel send";
    let has_content_flag = args.text.is_some() || args.image.is_some() || args.file.is_some();
    let stdin_raw = maybe_read_stdin_unless(command, has_content_flag)?;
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

async fn handoff(args: ChannelHandoffArgs) -> Result<(), ExitCode> {
    let command = "channel handoff";
    let stdin_raw = maybe_read_stdin_unless(command, args.to.is_some())?;
    let request = build_handoff_request(command, args, stdin_raw.as_deref())?;
    let env = runtime_env(command)?;
    let url = format!("{}/api/runtime/channel/handoff", env.base_url.trim_end_matches('/'));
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

async fn return_home(args: ChannelSessionTargetArgs) -> Result<(), ExitCode> {
    let command = "channel return";
    let has_flag = args.platform.is_some() || args.chat_id.is_some();
    let stdin_raw = maybe_read_stdin_unless(command, has_flag)?;
    let request = build_return_request(command, args, stdin_raw.as_deref())?;
    let env = runtime_env(command)?;
    let url = format!("{}/api/runtime/channel/return", env.base_url.trim_end_matches('/'));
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

async fn status(args: ChannelSessionTargetArgs) -> Result<(), ExitCode> {
    let command = "channel status";
    let has_flag = args.platform.is_some() || args.chat_id.is_some();
    let stdin_raw = maybe_read_stdin_unless(command, has_flag)?;
    let query = build_status_query(command, args, stdin_raw.as_deref())?;
    let env = runtime_env(command)?;
    let url = format!("{}/api/runtime/channel/status", env.base_url.trim_end_matches('/'));
    let mut query_pairs: Vec<(&str, String)> = Vec::new();
    if let Some(platform) = query.platform {
        query_pairs.push(("platform", platform));
    }
    if let Some(chat_id) = query.chat_id {
        query_pairs.push(("chat_id", chat_id));
    }
    let response = reqwest::Client::new()
        .get(url)
        .headers(env.headers(command)?)
        .query(&query_pairs)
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

fn maybe_read_stdin_unless(command: &str, skip_stdin: bool) -> Result<Option<String>, ExitCode> {
    if skip_stdin || io::stdin().is_terminal() {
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

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct StdinChannelHandoffInput {
    #[serde(default, alias = "conversation_id")]
    to: Option<String>,
    #[serde(default)]
    idle_return_secs: Option<i64>,
    #[serde(default)]
    platform: Option<String>,
    #[serde(default)]
    chat_id: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct StdinChannelSessionTargetInput {
    #[serde(default)]
    platform: Option<String>,
    #[serde(default)]
    chat_id: Option<String>,
}

fn non_empty_opt(value: Option<String>) -> Option<String> {
    value.map(|v| v.trim().to_owned()).filter(|v| !v.is_empty())
}

fn build_handoff_request(
    command: &str,
    args: ChannelHandoffArgs,
    stdin_raw: Option<&str>,
) -> Result<ChannelHandoffRequest, ExitCode> {
    let stdin_input = match stdin_raw {
        Some(raw) if !raw.trim().is_empty() => {
            serde_json::from_str::<StdinChannelHandoffInput>(raw).map_err(|error| {
                print_failure(
                    command,
                    "CHANNEL_CLI_STDIN_JSON_INVALID",
                    "CHANNEL_CLI_SCHEMA_VALIDATION_FAILED",
                    format!("invalid stdin JSON: {error}"),
                )
            })?
        }
        _ => StdinChannelHandoffInput::default(),
    };

    let to = non_empty_opt(args.to)
        .or_else(|| non_empty_opt(stdin_input.to))
        .ok_or_else(|| {
            print_failure(
                command,
                "CHANNEL_CLI_SCHEMA_VALIDATION_FAILED",
                "CHANNEL_CLI_SCHEMA_VALIDATION_FAILED",
                "Target conversation_id must be provided via --to <conversation_id> or stdin JSON `to`".to_owned(),
            )
        })?;
    let idle_return_secs = args.idle_return_secs.or(stdin_input.idle_return_secs);
    if let Some(secs) = idle_return_secs
        && secs < 0
    {
        return Err(print_failure(
            command,
            "CHANNEL_CLI_SCHEMA_VALIDATION_FAILED",
            "CHANNEL_CLI_SCHEMA_VALIDATION_FAILED",
            "idle_return_secs must be non-negative".to_owned(),
        ));
    }
    let platform = non_empty_opt(args.platform).or_else(|| non_empty_opt(stdin_input.platform));
    let chat_id = non_empty_opt(args.chat_id).or_else(|| non_empty_opt(stdin_input.chat_id));

    Ok(ChannelHandoffRequest {
        to,
        idle_return_secs,
        platform,
        chat_id,
    })
}

fn build_return_request(
    command: &str,
    args: ChannelSessionTargetArgs,
    stdin_raw: Option<&str>,
) -> Result<ChannelReturnRequest, ExitCode> {
    let stdin_input = match stdin_raw {
        Some(raw) if !raw.trim().is_empty() => {
            serde_json::from_str::<StdinChannelSessionTargetInput>(raw).map_err(|error| {
                print_failure(
                    command,
                    "CHANNEL_CLI_STDIN_JSON_INVALID",
                    "CHANNEL_CLI_SCHEMA_VALIDATION_FAILED",
                    format!("invalid stdin JSON: {error}"),
                )
            })?
        }
        _ => StdinChannelSessionTargetInput::default(),
    };

    Ok(ChannelReturnRequest {
        platform: non_empty_opt(args.platform).or_else(|| non_empty_opt(stdin_input.platform)),
        chat_id: non_empty_opt(args.chat_id).or_else(|| non_empty_opt(stdin_input.chat_id)),
    })
}

fn build_status_query(
    command: &str,
    args: ChannelSessionTargetArgs,
    stdin_raw: Option<&str>,
) -> Result<ChannelStatusQuery, ExitCode> {
    let req = build_return_request(command, args, stdin_raw)?;
    Ok(ChannelStatusQuery {
        platform: req.platform,
        chat_id: req.chat_id,
    })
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

    fn empty_handoff_args() -> ChannelHandoffArgs {
        ChannelHandoffArgs {
            to: None,
            idle_return_secs: None,
            platform: None,
            chat_id: None,
        }
    }

    #[test]
    fn build_handoff_request_supports_cli_flags_and_stdin_json() {
        let mut args = empty_handoff_args();
        args.to = Some("conv_spec".into());
        args.idle_return_secs = Some(1800);
        let req = build_handoff_request("channel handoff", args, None).unwrap();
        assert_eq!(req.to, "conv_spec");
        assert_eq!(req.idle_return_secs, Some(1800));
        assert!(req.platform.is_none());

        let stdin_req = build_handoff_request(
            "channel handoff",
            empty_handoff_args(),
            Some(r#"{"conversation_id":"conv_2","idle_return_secs":600,"platform":"weixin"}"#),
        )
        .unwrap();
        assert_eq!(stdin_req.to, "conv_2");
        assert_eq!(stdin_req.idle_return_secs, Some(600));
        assert_eq!(stdin_req.platform.as_deref(), Some("weixin"));

        // CLI flag overrides stdin JSON.
        let mut override_args = empty_handoff_args();
        override_args.to = Some("conv_override".into());
        let merged = build_handoff_request(
            "channel handoff",
            override_args,
            Some(r#"{"to":"conv_old","idle_return_secs":300}"#),
        )
        .unwrap();
        assert_eq!(merged.to, "conv_override");
        assert_eq!(merged.idle_return_secs, Some(300));
    }

    #[test]
    fn build_handoff_request_rejects_missing_to_and_negative_idle_secs() {
        assert!(build_handoff_request("channel handoff", empty_handoff_args(), None).is_err());
        assert!(build_handoff_request("channel handoff", empty_handoff_args(), Some(r#"{"to":"  "}"#)).is_err());

        let mut neg = empty_handoff_args();
        neg.to = Some("conv_spec".into());
        neg.idle_return_secs = Some(-10);
        assert!(build_handoff_request("channel handoff", neg, None).is_err());
    }

    #[test]
    fn build_return_and_status_requests_accept_empty_or_filtered_input() {
        let ret_empty = build_return_request("channel return", ChannelSessionTargetArgs::default(), None).unwrap();
        assert!(ret_empty.platform.is_none());
        assert!(ret_empty.chat_id.is_none());

        let ret_stdin = build_return_request(
            "channel return",
            ChannelSessionTargetArgs::default(),
            Some(r#"{"platform":"weixin","chat_id":"wx_1"}"#),
        )
        .unwrap();
        assert_eq!(ret_stdin.platform.as_deref(), Some("weixin"));
        assert_eq!(ret_stdin.chat_id.as_deref(), Some("wx_1"));

        let status_flags = build_status_query(
            "channel status",
            ChannelSessionTargetArgs {
                platform: Some("telegram".into()),
                chat_id: None,
            },
            Some(r#"{"platform":"weixin","chat_id":"tg_1"}"#),
        )
        .unwrap();
        assert_eq!(status_flags.platform.as_deref(), Some("telegram"));
        assert_eq!(status_flags.chat_id.as_deref(), Some("tg_1"));
    }
}
