#![allow(clippy::disallowed_types)]

use std::sync::Arc;

use axum::Router;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Extension, Json, Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post, put};
use tracing::warn;

use aionui_ai_agent::{RuntimeTokenScope, RuntimeTokenService, TEAM_RUNTIME_TOKEN_SESSION_GENERATION};
use aionui_api_types::{
    ApiResponse, ApprovePairingRequest, BridgeResponse, ChannelAssistantSettingRequest, ChannelDefaultModelSetting,
    ChannelHandoffRequest, ChannelHandoffStatusResponse, ChannelPlatformSettingsResponse, ChannelReturnRequest,
    ChannelSendRequest, ChannelSendResponse, ChannelSessionResponse, ChannelStatusQuery, ChannelUserResponse,
    DisablePluginRequest, EnablePluginRequest, PairingRequestResponse, PluginStatusResponse, RejectPairingRequest,
    RevokeUserRequest, SyncChannelSettingsRequest, TestPluginRequest, TestPluginResponse,
};
use aionui_auth::CurrentUser;
use aionui_common::ApiError;
use aionui_db::{DbError, IChannelRepository, IUserRepository};
use aionui_extension::{ExtensionRegistry, ResolvedChannelPlugin};
use serde::Serialize;

use crate::channel_settings::ChannelSettingsService;
use crate::error::ChannelError;
use crate::manager::{ChannelManager, PluginFactory};
use crate::orchestrator::ActiveRelayRegistry;
use crate::pairing::PairingService;
use crate::session::{SessionManager, is_handed_off};
use crate::types::{
    OutgoingMessageType, PluginConfig, PluginConfigOptions, PluginCredentials, PluginType, UnifiedOutgoingMessage,
};

const MAX_CHANNEL_SEND_FILE_BYTES: u64 = 20 * 1024 * 1024;

use std::collections::HashMap;

// ---------------------------------------------------------------------------
// Router state
// ---------------------------------------------------------------------------

/// Shared state for channel route handlers.
#[derive(Clone)]
pub struct ChannelRouterState {
    pub manager: Arc<ChannelManager>,
    pub pairing_service: Arc<PairingService>,
    pub session_manager: Arc<SessionManager>,
    pub repo: Arc<dyn IChannelRepository>,
    pub plugin_factory: Arc<PluginFactory>,
    pub settings_service: Arc<ChannelSettingsService>,
    pub extension_registry: ExtensionRegistry,
    pub user_repo: Arc<dyn IUserRepository>,
    pub runtime_token_service: Arc<RuntimeTokenService>,
    pub active_relays: ActiveRelayRegistry,
}

fn db_error_to_api_error(err: DbError) -> ApiError {
    match err {
        DbError::NotFound(msg) => ApiError::NotFound(msg),
        DbError::Conflict(msg) if msg.starts_with("CROSS_ACCOUNT_REFERENCE:") => {
            ApiError::coded(StatusCode::CONFLICT, "CROSS_ACCOUNT_REFERENCE", msg, None)
        }
        DbError::Conflict(msg) => ApiError::Conflict(msg),
        DbError::Query(e) => ApiError::Internal(format!("Database error: {e}")),
        DbError::Migration(e) => ApiError::Internal(format!("Migration error: {e}")),
        DbError::Init(msg) => ApiError::Internal(format!("Database init error: {msg}")),
    }
}

impl From<ChannelError> for ApiError {
    fn from(err: ChannelError) -> Self {
        match err {
            ChannelError::PluginNotFound(msg) => ApiError::NotFound(msg),
            ChannelError::InvalidPluginType(msg) => ApiError::BadRequest(msg),
            ChannelError::PluginAlreadyRunning(msg) => ApiError::Conflict(msg),
            ChannelError::InvalidConfig(msg) => ApiError::BadRequest(msg),
            ChannelError::ConnectionFailed(msg) => ApiError::BadGateway(msg),
            ChannelError::PairingNotFound(msg) => ApiError::NotFound(msg),
            ChannelError::PairingExpired(msg) => ApiError::BadRequest(msg),
            ChannelError::PairingAlreadyProcessed(msg) => ApiError::BadRequest(msg),
            ChannelError::UserNotFound(msg) => ApiError::NotFound(msg),
            ChannelError::UserNotAuthorized(msg) => ApiError::Forbidden(msg),
            ChannelError::SessionNotFound(msg) => ApiError::NotFound(msg),
            ChannelError::EncryptionFailed(msg) => ApiError::Internal(msg),
            ChannelError::DecryptionFailed(msg) => ApiError::Internal(msg),
            ChannelError::PlatformApi(msg) => ApiError::BadGateway(msg),
            ChannelError::MessageSendFailed(msg) if msg.starts_with("WEIXIN_CONTEXT_TOKEN_EXPIRED") => ApiError::coded(
                StatusCode::CONFLICT,
                "WEIXIN_CONTEXT_TOKEN_EXPIRED",
                "WeChat context token is missing or expired. Please send any WeChat message first to activate or refresh the conversation context.",
                None,
            ),
            ChannelError::MessageSendFailed(msg) => ApiError::Internal(msg),
            ChannelError::AgentBusy(msg) => ApiError::Conflict(msg),
            ChannelError::RateLimited(_) => ApiError::RateLimited,
            ChannelError::Database(db_err) => db_error_to_api_error(db_err),
            ChannelError::Json(e) => ApiError::Internal(format!("JSON error: {e}")),
        }
    }
}

// ---------------------------------------------------------------------------
// Router builder
// ---------------------------------------------------------------------------

/// Build the channel router with all `/api/channel/*` routes.
///
/// All routes require authentication (applied by the caller).
pub fn channel_routes(state: ChannelRouterState) -> Router {
    Router::new()
        // Plugin management
        .route("/api/channel/plugins", get(get_plugin_status))
        .route("/api/channel/plugins/enable", post(enable_plugin))
        .route("/api/channel/plugins/disable", post(disable_plugin))
        .route("/api/channel/plugins/test", post(test_plugin))
        // Pairing management
        .route("/api/channel/pairings", get(get_pending_pairings))
        .route("/api/channel/pairings/approve", post(approve_pairing))
        .route("/api/channel/pairings/reject", post(reject_pairing))
        // User management
        .route("/api/channel/users", get(get_authorized_users))
        .route("/api/channel/users/revoke", post(revoke_user))
        // Session management
        .route("/api/channel/sessions", get(get_active_sessions))
        // Dynamic channel handoff routing
        .route("/api/channel/handoff", post(handoff_channel))
        .route("/api/channel/return", post(return_channel))
        .route("/api/channel/status", get(status_channel))
        // Proactive outbound send
        .route("/api/channel/send", post(send_channel_message))
        // Settings sync
        .route("/api/channel/settings/{platform}", get(get_channel_settings))
        .route(
            "/api/channel/settings/{platform}/assistant",
            put(set_channel_assistant_setting),
        )
        .route(
            "/api/channel/settings/{platform}/default-model",
            put(set_channel_default_model_setting),
        )
        .route("/api/channel/settings/sync", post(sync_channel_settings))
        .with_state(state)
}

/// Build the WeChat login SSE route (feature-gated).
///
/// Separated from `channel_routes` because it's behind the `weixin` feature.
#[cfg(feature = "weixin")]
pub fn weixin_login_route(state: ChannelRouterState) -> Router {
    Router::new()
        .route("/api/channel/weixin/login", get(weixin_login_sse))
        .with_state(state)
}

/// Build the runtime channel router for agent helper CLI calls (`/api/runtime/channel/*`).
///
/// Authenticates on `x-aionui-user-id`, `x-aionui-conversation-id`, and
/// `x-aionui-runtime-token` instead of user session middleware.
pub fn channel_runtime_routes(state: ChannelRouterState) -> Router {
    Router::new()
        .route("/api/runtime/channel/send", post(send_channel_message_runtime))
        .route("/api/runtime/channel/handoff", post(handoff_channel_runtime))
        .route("/api/runtime/channel/return", post(return_channel_runtime))
        .route("/api/runtime/channel/status", get(status_channel_runtime))
        .with_state(state)
}

// ---------------------------------------------------------------------------
// Plugin management handlers
// ---------------------------------------------------------------------------

/// `GET /api/channel/plugins` — get status of all registered plugins.
async fn get_plugin_status(
    State(state): State<ChannelRouterState>,
    Extension(user): Extension<CurrentUser>,
) -> Result<Json<ApiResponse<Vec<ChannelPluginStatusView>>>, ApiError> {
    let statuses = state.manager.get_plugin_status(&user.id).await?;
    let extension_plugins = state.extension_registry.get_channel_plugins_for_user(&user.id).await;

    let extension_map: HashMap<String, ResolvedChannelPlugin> = extension_plugins
        .into_iter()
        .map(|plugin| (plugin.id.clone(), plugin))
        .collect();

    let builtin_names: [(&str, &str); 7] = [
        ("telegram", "Telegram"),
        ("lark", "Lark"),
        ("dingtalk", "DingTalk"),
        ("slack", "Slack"),
        ("discord", "Discord"),
        ("weixin", "WeChat"),
        ("wecom", "WeCom"),
    ];
    let builtin_types: std::collections::HashSet<&str> = builtin_names.iter().map(|(id, _)| *id).collect();

    let mut status_map: HashMap<String, ChannelPluginStatusView> = HashMap::new();

    for status in statuses {
        let plugin_type = status.plugin_type.clone();
        let is_extension = !builtin_types.contains(plugin_type.as_str());

        if is_extension && !extension_map.contains_key(&plugin_type) {
            continue;
        }

        status_map.insert(
            plugin_type.clone(),
            ChannelPluginStatusView::from_manager_status(
                status,
                is_extension
                    .then(|| extension_map.get(&plugin_type).map(ChannelExtensionMetaView::from))
                    .flatten(),
            ),
        );
    }

    for plugin in extension_map.values() {
        status_map
            .entry(plugin.id.clone())
            .or_insert_with(|| ChannelPluginStatusView::extension_placeholder(plugin));
    }

    for (plugin_type, display_name) in builtin_names {
        status_map
            .entry(plugin_type.to_string())
            .or_insert_with(|| ChannelPluginStatusView::builtin_placeholder(plugin_type, display_name));
    }

    let mut merged: Vec<ChannelPluginStatusView> = status_map.into_values().collect();
    merged.sort_by(|left, right| left.plugin_type.cmp(&right.plugin_type));

    Ok(Json(ApiResponse::ok(merged)))
}

#[derive(Debug, Clone, Serialize)]
struct ChannelPluginStatusView {
    plugin_id: String,
    #[serde(rename = "type")]
    plugin_type: String,
    name: String,
    enabled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_connected: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    created_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    updated_at: Option<i64>,
    connected: bool,
    has_token: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    bot_username: Option<String>,
    active_users: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    is_extension: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    extension_meta: Option<ChannelExtensionMetaView>,
}

#[derive(Debug, Clone, Serialize)]
struct ChannelExtensionMetaView {
    #[serde(rename = "credentialFields")]
    #[serde(skip_serializing_if = "Vec::is_empty")]
    credential_fields: Vec<serde_json::Value>,
    #[serde(rename = "configFields")]
    #[serde(skip_serializing_if = "Vec::is_empty")]
    config_fields: Vec<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    #[serde(rename = "extensionName")]
    extension_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    icon: Option<String>,
}

impl ChannelPluginStatusView {
    fn from_manager_status(status: PluginStatusResponse, extension_meta: Option<ChannelExtensionMetaView>) -> Self {
        Self {
            plugin_id: status.plugin_id,
            plugin_type: status.plugin_type,
            name: status.name,
            enabled: status.enabled,
            status: status.status,
            last_connected: status.last_connected,
            created_at: Some(status.created_at),
            updated_at: Some(status.updated_at),
            connected: status.connected,
            has_token: status.has_token,
            bot_username: status.bot_username,
            active_users: status.active_users,
            is_extension: extension_meta.as_ref().map(|_| true),
            extension_meta,
        }
    }

    fn extension_placeholder(plugin: &ResolvedChannelPlugin) -> Self {
        Self {
            plugin_id: plugin.id.clone(),
            plugin_type: plugin.id.clone(),
            name: plugin.name.clone(),
            enabled: false,
            status: Some("stopped".to_string()),
            last_connected: None,
            created_at: None,
            updated_at: None,
            connected: false,
            has_token: false,
            bot_username: None,
            active_users: 0,
            is_extension: Some(true),
            extension_meta: Some(ChannelExtensionMetaView::from(plugin)),
        }
    }

    fn builtin_placeholder(plugin_type: &str, display_name: &str) -> Self {
        Self {
            plugin_id: plugin_type.to_string(),
            plugin_type: plugin_type.to_string(),
            name: display_name.to_string(),
            enabled: false,
            status: Some("stopped".to_string()),
            last_connected: None,
            created_at: None,
            updated_at: None,
            connected: false,
            has_token: false,
            bot_username: None,
            active_users: 0,
            is_extension: Some(false),
            extension_meta: None,
        }
    }
}

impl From<&ResolvedChannelPlugin> for ChannelExtensionMetaView {
    fn from(plugin: &ResolvedChannelPlugin) -> Self {
        Self {
            credential_fields: plugin.credential_fields.clone(),
            config_fields: plugin.config_fields.clone(),
            description: plugin.description.clone(),
            extension_name: plugin.extension_name.clone(),
            icon: plugin.icon.clone(),
        }
    }
}

/// `POST /api/channel/plugins/enable` — enable a plugin with config.
async fn enable_plugin(
    State(state): State<ChannelRouterState>,
    Extension(user): Extension<CurrentUser>,
    body: Result<Json<EnablePluginRequest>, JsonRejection>,
) -> Result<Json<ApiResponse<BridgeResponse>>, ApiError> {
    let Json(req) = body.map_err(ApiError::from)?;

    if let Some(extension_plugin) = resolve_extension_channel_plugin(&state, &user.id, &req.plugin_id).await {
        let config = build_extension_config(&extension_plugin, &req.config)?;
        match state
            .manager
            .enable_extension_plugin(&user.id, &req.plugin_id, &extension_plugin.name, &config)
            .await
        {
            Ok(()) => {
                return Ok(Json(ApiResponse::ok(BridgeResponse {
                    success: true,
                    message: Some("Plugin enabled".into()),
                    error: None,
                })));
            }
            Err(e) => {
                warn!(plugin_id = %req.plugin_id, error = %e, "enable extension plugin failed");
                return Ok(Json(ApiResponse::ok(BridgeResponse {
                    success: false,
                    message: None,
                    error: Some(e.to_string()),
                })));
            }
        }
    }

    match state
        .manager
        .enable_plugin(&user.id, &req.plugin_id, &req.config, state.plugin_factory.as_ref())
        .await
    {
        Ok(()) => Ok(Json(ApiResponse::ok(BridgeResponse {
            success: true,
            message: Some("Plugin enabled".into()),
            error: None,
        }))),
        Err(e) => {
            warn!(plugin_id = %req.plugin_id, error = %e, "enable plugin failed");
            Ok(Json(ApiResponse::ok(BridgeResponse {
                success: false,
                message: None,
                error: Some(e.to_string()),
            })))
        }
    }
}

/// `POST /api/channel/plugins/disable` — disable a plugin.
async fn disable_plugin(
    State(state): State<ChannelRouterState>,
    Extension(user): Extension<CurrentUser>,
    body: Result<Json<DisablePluginRequest>, JsonRejection>,
) -> Result<Json<ApiResponse<BridgeResponse>>, ApiError> {
    let Json(req) = body.map_err(ApiError::from)?;

    if resolve_extension_channel_plugin(&state, &user.id, &req.plugin_id)
        .await
        .is_some()
        && state
            .repo
            .get_plugin(&user.id, &req.plugin_id)
            .await
            .map_err(db_error_to_api_error)?
            .is_none()
    {
        return Ok(Json(ApiResponse::ok(BridgeResponse {
            success: true,
            message: Some("Plugin disabled".into()),
            error: None,
        })));
    }

    match state.manager.disable_plugin(&user.id, &req.plugin_id).await {
        Ok(()) => Ok(Json(ApiResponse::ok(BridgeResponse {
            success: true,
            message: Some("Plugin disabled".into()),
            error: None,
        }))),
        Err(e) => {
            warn!(plugin_id = %req.plugin_id, error = %e, "disable plugin failed");
            Ok(Json(ApiResponse::ok(BridgeResponse {
                success: false,
                message: None,
                error: Some(e.to_string()),
            })))
        }
    }
}

/// `POST /api/channel/plugins/test` — test plugin credentials.
async fn test_plugin(
    State(state): State<ChannelRouterState>,
    Extension(user): Extension<CurrentUser>,
    body: Result<Json<TestPluginRequest>, JsonRejection>,
) -> Result<Json<ApiResponse<TestPluginResponse>>, ApiError> {
    let Json(req) = body.map_err(ApiError::from)?;

    if let Some(extension_plugin) = resolve_extension_channel_plugin(&state, &user.id, &req.plugin_id).await {
        let _config = build_extension_test_config(&extension_plugin, &req)?;
        return Ok(Json(ApiResponse::ok(TestPluginResponse {
            success: true,
            bot_username: None,
            error: None,
        })));
    }

    let config = build_test_config(&req);

    match state
        .manager
        .test_plugin(&req.plugin_id, config, state.plugin_factory.as_ref())
        .await
    {
        Ok(bot_username) => Ok(Json(ApiResponse::ok(TestPluginResponse {
            success: true,
            bot_username,
            error: None,
        }))),
        Err(e) => Ok(Json(ApiResponse::ok(TestPluginResponse {
            success: false,
            bot_username: None,
            error: Some(e.to_string()),
        }))),
    }
}

// ---------------------------------------------------------------------------
// Pairing management handlers
// ---------------------------------------------------------------------------

/// `GET /api/channel/pairings` — get all pending pairing requests.
async fn get_pending_pairings(
    State(state): State<ChannelRouterState>,
    Extension(user): Extension<CurrentUser>,
) -> Result<Json<ApiResponse<Vec<PairingRequestResponse>>>, ApiError> {
    let rows = state.pairing_service.get_pending_pairings(&user.id).await?;
    let responses: Vec<PairingRequestResponse> = rows
        .into_iter()
        .map(|r| PairingRequestResponse {
            code: r.code,
            platform_user_id: r.platform_user_id,
            platform_type: r.platform_type,
            display_name: r.display_name,
            requested_at: r.requested_at,
            expires_at: r.expires_at,
        })
        .collect();
    Ok(Json(ApiResponse::ok(responses)))
}

/// `POST /api/channel/pairings/approve` — approve a pairing request.
async fn approve_pairing(
    State(state): State<ChannelRouterState>,
    Extension(user): Extension<CurrentUser>,
    body: Result<Json<ApprovePairingRequest>, JsonRejection>,
) -> Result<Json<ApiResponse<BridgeResponse>>, ApiError> {
    let Json(req) = body.map_err(ApiError::from)?;

    state.pairing_service.approve_pairing(&user.id, &req.code).await?;

    Ok(Json(ApiResponse::ok(BridgeResponse {
        success: true,
        message: Some("Pairing approved".into()),
        error: None,
    })))
}

/// `POST /api/channel/pairings/reject` — reject a pairing request.
async fn reject_pairing(
    State(state): State<ChannelRouterState>,
    Extension(user): Extension<CurrentUser>,
    body: Result<Json<RejectPairingRequest>, JsonRejection>,
) -> Result<Json<ApiResponse<BridgeResponse>>, ApiError> {
    let Json(req) = body.map_err(ApiError::from)?;

    state.pairing_service.reject_pairing(&user.id, &req.code).await?;

    Ok(Json(ApiResponse::ok(BridgeResponse {
        success: true,
        message: Some("Pairing rejected".into()),
        error: None,
    })))
}

// ---------------------------------------------------------------------------
// User management handlers
// ---------------------------------------------------------------------------

/// `GET /api/channel/users` — get all authorized users.
async fn get_authorized_users(
    State(state): State<ChannelRouterState>,
    Extension(user): Extension<CurrentUser>,
) -> Result<Json<ApiResponse<Vec<ChannelUserResponse>>>, ApiError> {
    let rows = state
        .repo
        .get_all_users(&user.id)
        .await
        .map_err(db_error_to_api_error)?;
    let responses: Vec<ChannelUserResponse> = rows
        .into_iter()
        .map(|r| ChannelUserResponse {
            id: r.id,
            platform_user_id: r.platform_user_id,
            platform_type: r.platform_type,
            display_name: r.display_name,
            authorized_at: r.authorized_at,
            last_active: r.last_active,
        })
        .collect();
    Ok(Json(ApiResponse::ok(responses)))
}

/// `POST /api/channel/users/revoke` — revoke a user's authorization.
///
/// Also cleans up the user's sessions.
async fn revoke_user(
    State(state): State<ChannelRouterState>,
    Extension(user): Extension<CurrentUser>,
    body: Result<Json<RevokeUserRequest>, JsonRejection>,
) -> Result<Json<ApiResponse<BridgeResponse>>, ApiError> {
    let Json(req) = body.map_err(ApiError::from)?;

    // Clean up sessions first
    state
        .session_manager
        .cleanup_user_sessions(&user.id, &req.user_id)
        .await?;

    // Delete user record
    state
        .repo
        .delete_user(&user.id, &req.user_id)
        .await
        .map_err(db_error_to_api_error)?;

    Ok(Json(ApiResponse::ok(BridgeResponse {
        success: true,
        message: Some("User revoked".into()),
        error: None,
    })))
}

// ---------------------------------------------------------------------------
// Session management handlers
// ---------------------------------------------------------------------------

/// `GET /api/channel/sessions` — get all active sessions.
async fn get_active_sessions(
    State(state): State<ChannelRouterState>,
    Extension(user): Extension<CurrentUser>,
) -> Result<Json<ApiResponse<Vec<ChannelSessionResponse>>>, ApiError> {
    let rows = state.session_manager.get_active_sessions(&user.id).await?;
    let responses: Vec<ChannelSessionResponse> = rows
        .into_iter()
        .map(|r| ChannelSessionResponse {
            id: r.id,
            user_id: r.user_id,
            agent_type: r.agent_type,
            conversation_id: r.conversation_id,
            workspace: r.workspace,
            chat_id: r.chat_id,
            created_at: r.created_at,
            last_activity: r.last_activity,
            home_conversation_id: r.home_conversation_id,
            idle_return_secs: r.idle_return_secs,
            handoff_updated_at: r.handoff_updated_at,
        })
        .collect();
    Ok(Json(ApiResponse::ok(responses)))
}

// ---------------------------------------------------------------------------
// Channel settings handlers
// ---------------------------------------------------------------------------

/// `GET /api/channel/settings/:platform` — return backend-owned channel settings.
async fn get_channel_settings(
    State(state): State<ChannelRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(platform): Path<String>,
) -> Result<Json<ApiResponse<ChannelPlatformSettingsResponse>>, ApiError> {
    let platform = PluginType::from_str_opt(&platform)
        .ok_or_else(|| ApiError::BadRequest(format!("Invalid platform: {}", platform)))?;

    let settings = state.settings_service.get_platform_settings(&user.id, platform).await?;
    Ok(Json(ApiResponse::ok(settings)))
}

/// `PUT /api/channel/settings/:platform/assistant` — persist assistant binding for a platform.
async fn set_channel_assistant_setting(
    State(state): State<ChannelRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(platform): Path<String>,
    body: Result<Json<ChannelAssistantSettingRequest>, JsonRejection>,
) -> Result<Json<ApiResponse<BridgeResponse>>, ApiError> {
    let platform = PluginType::from_str_opt(&platform)
        .ok_or_else(|| ApiError::BadRequest(format!("Invalid platform: {}", platform)))?;
    let Json(req) = body.map_err(ApiError::from)?;

    state
        .settings_service
        .set_assistant_setting(&user.id, platform, &req)
        .await?;
    state.session_manager.clear_all_sessions(&user.id).await?;

    Ok(Json(ApiResponse::ok(BridgeResponse {
        success: true,
        message: Some("Assistant setting updated".into()),
        error: None,
    })))
}

/// `PUT /api/channel/settings/:platform/default-model` — persist default model for a platform.
async fn set_channel_default_model_setting(
    State(state): State<ChannelRouterState>,
    Extension(user): Extension<CurrentUser>,
    Path(platform): Path<String>,
    body: Result<Json<ChannelDefaultModelSetting>, JsonRejection>,
) -> Result<Json<ApiResponse<BridgeResponse>>, ApiError> {
    let platform = PluginType::from_str_opt(&platform)
        .ok_or_else(|| ApiError::BadRequest(format!("Invalid platform: {}", platform)))?;
    let Json(req) = body.map_err(ApiError::from)?;

    state
        .settings_service
        .set_model_setting(&user.id, platform, &req)
        .await?;
    state.session_manager.clear_all_sessions(&user.id).await?;

    Ok(Json(ApiResponse::ok(BridgeResponse {
        success: true,
        message: Some("Default model setting updated".into()),
        error: None,
    })))
}

// ---------------------------------------------------------------------------
// Settings sync handler
// ---------------------------------------------------------------------------

/// `POST /api/channel/settings/sync` — invalidate channel sessions.
///
/// Clears all sessions so they are recreated with the latest
/// agent/model configuration on the next incoming message.
/// Agent/model config is persisted separately via `PUT /api/settings/client`.
async fn sync_channel_settings(
    State(state): State<ChannelRouterState>,
    Extension(user): Extension<CurrentUser>,
    body: Result<Json<SyncChannelSettingsRequest>, JsonRejection>,
) -> Result<Json<ApiResponse<BridgeResponse>>, ApiError> {
    let Json(req) = body.map_err(ApiError::from)?;

    let _platform = PluginType::from_str_opt(&req.platform)
        .ok_or_else(|| ApiError::BadRequest(format!("Invalid platform: {}", req.platform)))?;

    state.session_manager.clear_all_sessions(&user.id).await?;

    Ok(Json(ApiResponse::ok(BridgeResponse {
        success: true,
        message: Some(format!("Sessions cleared for {}", req.platform)),
        error: None,
    })))
}

// ---------------------------------------------------------------------------
// Proactive outbound send handler
// ---------------------------------------------------------------------------

async fn validate_local_media_file(path: &str, kind: &str) -> Result<(), ApiError> {
    let meta = tokio::fs::metadata(path)
        .await
        .map_err(|e| ApiError::BadRequest(format!("Invalid {kind} path '{path}': {e}")))?;
    if !meta.is_file() {
        return Err(ApiError::BadRequest(format!(
            "{kind} path is not a regular file: '{path}'"
        )));
    }
    if meta.len() == 0 {
        return Err(ApiError::BadRequest(format!("{kind} file is empty: '{path}'")));
    }
    if meta.len() > MAX_CHANNEL_SEND_FILE_BYTES {
        return Err(ApiError::BadRequest(format!(
            "{kind} file exceeds 20MB maximum size ({} bytes)",
            meta.len()
        )));
    }
    tokio::fs::File::open(path)
        .await
        .map_err(|e| ApiError::BadRequest(format!("{kind} file is not readable: {e}")))?;
    Ok(())
}

async fn resolve_fallback_chat_id(
    state: &ChannelRouterState,
    owner_user_id: &str,
    platform: PluginType,
) -> Result<String, ApiError> {
    let platform_str = platform.to_string();
    let users = state
        .repo
        .get_all_users(owner_user_id)
        .await
        .map_err(db_error_to_api_error)?;
    let platform_user_ids: std::collections::HashSet<String> = users
        .into_iter()
        .filter(|u| u.platform_type == platform_str)
        .map(|u| u.id)
        .collect();

    if platform_user_ids.is_empty() {
        return Err(ApiError::NotFound(format!(
            "No active channel session found for {platform_str}; please provide chat_id"
        )));
    }

    let sessions = state
        .repo
        .get_all_sessions(owner_user_id)
        .await
        .map_err(db_error_to_api_error)?;

    sessions
        .into_iter()
        .filter(|s| platform_user_ids.contains(&s.user_id))
        .filter_map(|s| {
            let cid = s.chat_id?.trim().to_owned();
            if cid.is_empty() {
                None
            } else {
                Some((s.last_activity, cid))
            }
        })
        .max_by_key(|(ts, _)| *ts)
        .map(|(_, cid)| cid)
        .ok_or_else(|| {
            ApiError::NotFound(format!(
                "No active channel session found for {platform_str}; please provide chat_id"
            ))
        })
}

const HEADER_USER_ID: &str = "x-aionui-user-id";
const HEADER_CONVERSATION_ID: &str = "x-aionui-conversation-id";
const HEADER_RUNTIME_TOKEN: &str = "x-aionui-runtime-token";

fn required_runtime_header(headers: &HeaderMap, name: &'static str) -> Result<String, ApiError> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| ApiError::Unauthorized("runtime auth failed".into()))
}

fn authenticate_runtime_caller(state: &ChannelRouterState, headers: &HeaderMap) -> Result<(String, String), ApiError> {
    let user_id = required_runtime_header(headers, HEADER_USER_ID)?;
    let conversation_id = required_runtime_header(headers, HEADER_CONVERSATION_ID)?;
    let token = required_runtime_header(headers, HEADER_RUNTIME_TOKEN)?;
    state
        .runtime_token_service
        .validate(
            Some(&token),
            &user_id,
            &conversation_id,
            RuntimeTokenScope::ConversationHelper,
            TEAM_RUNTIME_TOKEN_SESSION_GENERATION,
        )
        .map_err(|_| ApiError::Unauthorized("runtime auth failed".into()))?;
    Ok((user_id, conversation_id))
}

fn high_trust_collab_enabled() -> bool {
    std::env::var("AIONUI_HIGH_TRUST_COLLAB")
        .map(|v| {
            let trimmed = v.trim();
            trimmed == "1" || trimmed.eq_ignore_ascii_case("true")
        })
        .unwrap_or(false)
}

async fn resolve_target_owner_user_id(
    state: &ChannelRouterState,
    caller_user_id: &str,
    to: Option<&str>,
) -> Result<String, ApiError> {
    let Some(target) = to.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(caller_user_id.to_owned());
    };
    if target.eq_ignore_ascii_case("current") {
        return Ok(caller_user_id.to_owned());
    }
    if !high_trust_collab_enabled() {
        return Err(ApiError::coded(
            StatusCode::FORBIDDEN,
            "FORBIDDEN",
            "Cross-user channel send requires AIONUI_HIGH_TRUST_COLLAB=1",
            None,
        ));
    }
    let users = state.user_repo.list_users().await.map_err(db_error_to_api_error)?;
    let matched = users.into_iter().find(|u| {
        u.id == target
            || u.username
                .as_deref()
                .is_some_and(|name| name.eq_ignore_ascii_case(target))
    });
    matched
        .map(|u| u.id)
        .ok_or_else(|| ApiError::NotFound(format!("Target user not found: {target}")))
}

async fn send_channel_message_inner(
    state: &ChannelRouterState,
    caller_user_id: &str,
    caller_conversation_id: Option<&str>,
    req: ChannelSendRequest,
) -> Result<ChannelSendResponse, ApiError> {
    let platform = PluginType::from_str_opt(req.platform.trim())
        .ok_or_else(|| ApiError::BadRequest(format!("Invalid platform: {}", req.platform)))?;

    let text = req.text.filter(|t| !t.trim().is_empty());
    let image_path = req
        .image_path
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);
    let file_path = req
        .file_path
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);

    if text.is_none() && image_path.is_none() && file_path.is_none() {
        return Err(ApiError::BadRequest(
            "At least one of text, image_path, or file_path must be provided".into(),
        ));
    }

    if let Some(ref p) = image_path {
        validate_local_media_file(p, "image_path").await?;
    }
    if let Some(ref p) = file_path {
        validate_local_media_file(p, "file_path").await?;
    }

    let target_owner_user_id = resolve_target_owner_user_id(state, caller_user_id, req.to.as_deref()).await?;

    let chat_id = match req.chat_id.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(cid) => cid.to_owned(),
        None => resolve_fallback_chat_id(state, &target_owner_user_id, platform).await?,
    };

    let platform_str = platform.to_string();
    state
        .manager
        .check_push_rate_limit(&target_owner_user_id, &platform_str)?;

    let message_type = if image_path.is_some() {
        OutgoingMessageType::Image
    } else if file_path.is_some() {
        OutgoingMessageType::File
    } else {
        OutgoingMessageType::Text
    };
    let file_name = file_path.as_deref().and_then(|p| {
        std::path::Path::new(p)
            .file_name()
            .and_then(|n| n.to_str())
            .map(String::from)
    });

    let outgoing = UnifiedOutgoingMessage {
        message_type,
        text,
        parse_mode: None,
        buttons: None,
        keyboard: None,
        image_url: image_path,
        file_url: file_path,
        file_name,
        media_actions: None,
        reply_to_message_id: None,
        silent: None,
    };

    let msg_id = state
        .manager
        .send_message(&target_owner_user_id, &platform_str, &chat_id, outgoing)
        .await?;

    // Best-effort refresh `last_activity` when the currently bound conversation
    // sends an outbound reply to its own user's chat, so long-running specialist
    // tasks do not immediately trip lazy idle auto-return on the user's next reply.
    if let Some(caller_cid) = caller_conversation_id
        && target_owner_user_id == caller_user_id
        && let Ok(resolved) = resolve_target_session(
            state,
            &target_owner_user_id,
            Some(caller_cid),
            Some(&platform_str),
            Some(&chat_id),
            true,
        )
        .await
        && resolved.session.conversation_id.as_deref() == Some(caller_cid)
    {
        let _ = state
            .session_manager
            .touch_activity_if_bound(&target_owner_user_id, &resolved.session.id, caller_cid)
            .await;
    }

    Ok(ChannelSendResponse {
        success: true,
        platform: platform_str,
        chat_id,
        message_id: (!msg_id.is_empty()).then_some(msg_id),
    })
}

/// `POST /api/channel/send` — proactively send a text, image, or file message
/// to a channel user owned by the authenticated user (or another user under high-trust collab).
async fn send_channel_message(
    State(state): State<ChannelRouterState>,
    Extension(user): Extension<CurrentUser>,
    body: Result<Json<ChannelSendRequest>, JsonRejection>,
) -> Result<Json<ApiResponse<ChannelSendResponse>>, ApiError> {
    let Json(req) = body.map_err(ApiError::from)?;
    let resp = send_channel_message_inner(&state, &user.id, None, req).await?;
    Ok(Json(ApiResponse::ok(resp)))
}

/// `POST /api/runtime/channel/send` — agent helper runtime route authenticated
/// via `x-aionui-user-id`, `x-aionui-conversation-id`, and `x-aionui-runtime-token`.
async fn send_channel_message_runtime(
    State(state): State<ChannelRouterState>,
    headers: HeaderMap,
    body: Result<Json<ChannelSendRequest>, JsonRejection>,
) -> Result<Json<ApiResponse<ChannelSendResponse>>, ApiError> {
    let (caller_user_id, caller_conversation_id) = authenticate_runtime_caller(&state, &headers)?;
    let Json(req) = body.map_err(ApiError::from)?;
    let resp = send_channel_message_inner(&state, &caller_user_id, Some(&caller_conversation_id), req).await?;
    Ok(Json(ApiResponse::ok(resp)))
}

// ---------------------------------------------------------------------------
// Dynamic channel handoff / return / status handlers
// ---------------------------------------------------------------------------

/// Default idle auto-return threshold (3 days) applied when `idle_return_secs`
/// is omitted on `channel handoff`. Passing `0` explicitly disables auto-return.
const DEFAULT_HANDOFF_IDLE_RETURN_SECS: i64 = 3 * 24 * 60 * 60;

struct ResolvedTargetSession {
    session: aionui_db::models::AssistantSessionRow,
    platform: Option<String>,
}

fn build_handoff_status_response(
    session: aionui_db::models::AssistantSessionRow,
    platform: Option<String>,
) -> ChannelHandoffStatusResponse {
    let handed_off = is_handed_off(&session);
    ChannelHandoffStatusResponse {
        session_id: session.id,
        platform,
        chat_id: session.chat_id,
        conversation_id: session.conversation_id,
        home_conversation_id: session.home_conversation_id,
        idle_return_secs: session.idle_return_secs,
        handoff_updated_at: session.handoff_updated_at,
        is_handed_off: handed_off,
    }
}

/// Resolves the target channel session owned by `owner_user_id`.
///
/// Filtering and selection precedence:
/// 1. Restrict strictly to `owner_user_id`'s sessions (and optional `platform` / `chat_id`).
/// 2. Prefer a session currently bound to `caller_conversation_id`.
/// 3. Otherwise prefer a session whose `home_conversation_id` equals `caller_conversation_id`.
/// 4. When `require_caller_binding` is `true` and `caller_conversation_id` is `Some(_)`,
///    reject unmatched runtime callers with `409 Conflict` so a stale or unrelated
///    conversation cannot hijack or terminate another conversation's active handoff.
/// 5. Otherwise fall back to the most recently active matching session for `owner_user_id`.
async fn resolve_target_session(
    state: &ChannelRouterState,
    owner_user_id: &str,
    caller_conversation_id: Option<&str>,
    platform_filter: Option<&str>,
    chat_id_filter: Option<&str>,
    require_caller_binding: bool,
) -> Result<ResolvedTargetSession, ApiError> {
    let normalized_platform = match platform_filter.map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => {
            let pt = PluginType::from_str_opt(raw)
                .ok_or_else(|| ApiError::BadRequest(format!("Invalid platform: {raw}")))?;
            Some(pt.to_string())
        }
        None => None,
    };
    let normalized_chat_id = chat_id_filter.map(str::trim).filter(|s| !s.is_empty());

    let users = state
        .repo
        .get_all_users(owner_user_id)
        .await
        .map_err(db_error_to_api_error)?;
    let user_platforms: HashMap<String, String> = users.into_iter().map(|u| (u.id, u.platform_type)).collect();

    let sessions = state
        .repo
        .get_all_sessions(owner_user_id)
        .await
        .map_err(db_error_to_api_error)?;

    let candidates: Vec<(aionui_db::models::AssistantSessionRow, Option<String>)> = sessions
        .into_iter()
        .filter_map(|s| {
            let plat = user_platforms.get(&s.user_id).cloned();
            if let Some(ref want_plat) = normalized_platform
                && plat.as_deref() != Some(want_plat.as_str())
            {
                return None;
            }
            if let Some(want_chat) = normalized_chat_id
                && s.chat_id.as_deref() != Some(want_chat)
            {
                return None;
            }
            Some((s, plat))
        })
        .collect();

    if candidates.is_empty() {
        return Err(ApiError::NotFound("No active channel session found".into()));
    }

    if let Some(caller_cid) = caller_conversation_id {
        if let Some((s, plat)) = candidates
            .iter()
            .filter(|(s, _)| s.conversation_id.as_deref() == Some(caller_cid))
            .max_by_key(|(s, _)| s.last_activity)
        {
            return Ok(ResolvedTargetSession {
                session: s.clone(),
                platform: plat.clone(),
            });
        }
        if let Some((s, plat)) = candidates
            .iter()
            .filter(|(s, _)| s.home_conversation_id.as_deref() == Some(caller_cid))
            .max_by_key(|(s, _)| s.last_activity)
        {
            return Ok(ResolvedTargetSession {
                session: s.clone(),
                platform: plat.clone(),
            });
        }
        if require_caller_binding {
            return Err(ApiError::Conflict(
                "Current conversation is not bound to the target channel session".into(),
            ));
        }
    }

    let (session, platform) = candidates
        .into_iter()
        .max_by_key(|(s, _)| s.last_activity)
        .ok_or_else(|| ApiError::NotFound("No active channel session found".into()))?;
    Ok(ResolvedTargetSession { session, platform })
}

async fn handoff_channel_inner(
    state: &ChannelRouterState,
    owner_user_id: &str,
    caller_conversation_id: Option<&str>,
    req: ChannelHandoffRequest,
) -> Result<ChannelHandoffStatusResponse, ApiError> {
    let target_conv = req.to.trim();
    if target_conv.is_empty() {
        return Err(ApiError::BadRequest(
            "Target conversation_id ('to') must not be empty".into(),
        ));
    }
    if let Some(secs) = req.idle_return_secs
        && secs < 0
    {
        return Err(ApiError::BadRequest("idle_return_secs must be non-negative".into()));
    }

    let resolved = resolve_target_session(
        state,
        owner_user_id,
        caller_conversation_id,
        req.platform.as_deref(),
        req.chat_id.as_deref(),
        caller_conversation_id.is_some(),
    )
    .await?;
    let previous_conversation_id = resolved.session.conversation_id.clone();

    let effective_idle_return_secs = req.idle_return_secs.or(Some(DEFAULT_HANDOFF_IDLE_RETURN_SECS));

    let updated = state
        .session_manager
        .handoff_to(
            owner_user_id,
            &resolved.session.id,
            target_conv,
            effective_idle_return_secs,
        )
        .await?;

    // Detach any active stream relay on the previous conversation when routing
    // switches away from it, unless the caller itself IS that conversation (an
    // agent calling `channel handoff` mid-turn still needs its relay to send
    // its closing reply to the user).
    if let Some(prev_conv) = previous_conversation_id.as_deref()
        && updated.conversation_id.as_deref() != Some(prev_conv)
        && caller_conversation_id != Some(prev_conv)
    {
        state.active_relays.detach(prev_conv);
    }

    Ok(build_handoff_status_response(updated, resolved.platform))
}

async fn return_channel_inner(
    state: &ChannelRouterState,
    owner_user_id: &str,
    caller_conversation_id: Option<&str>,
    req: ChannelReturnRequest,
) -> Result<ChannelHandoffStatusResponse, ApiError> {
    let resolved = resolve_target_session(
        state,
        owner_user_id,
        caller_conversation_id,
        req.platform.as_deref(),
        req.chat_id.as_deref(),
        caller_conversation_id.is_some(),
    )
    .await?;

    let outcome = state
        .session_manager
        .return_to_home(owner_user_id, &resolved.session.id)
        .await?;

    // Detach any active stream relay on the previous specialist conversation,
    // unless that specialist itself invoked `channel return` mid-turn.
    if let Some(prev_conv) = outcome.previous_conversation_id.as_deref()
        && caller_conversation_id != Some(prev_conv)
    {
        state.active_relays.detach(prev_conv);
    }

    Ok(build_handoff_status_response(outcome.session, resolved.platform))
}

async fn status_channel_inner(
    state: &ChannelRouterState,
    owner_user_id: &str,
    caller_conversation_id: Option<&str>,
    query: ChannelStatusQuery,
) -> Result<ChannelHandoffStatusResponse, ApiError> {
    let resolved = resolve_target_session(
        state,
        owner_user_id,
        caller_conversation_id,
        query.platform.as_deref(),
        query.chat_id.as_deref(),
        false,
    )
    .await?;

    Ok(build_handoff_status_response(resolved.session, resolved.platform))
}

fn parse_optional_return_body(bytes: &[u8]) -> Result<ChannelReturnRequest, ApiError> {
    if bytes.iter().all(|b| b.is_ascii_whitespace()) {
        return Ok(ChannelReturnRequest::default());
    }
    serde_json::from_slice::<ChannelReturnRequest>(bytes)
        .map_err(|err| ApiError::BadRequest(format!("Invalid JSON body: {err}")))
}

/// `POST /api/channel/handoff` — hand off a channel session to another conversation owned by the caller.
async fn handoff_channel(
    State(state): State<ChannelRouterState>,
    Extension(user): Extension<CurrentUser>,
    body: Result<Json<ChannelHandoffRequest>, JsonRejection>,
) -> Result<Json<ApiResponse<ChannelHandoffStatusResponse>>, ApiError> {
    let Json(req) = body.map_err(ApiError::from)?;
    let resp = handoff_channel_inner(&state, &user.id, None, req).await?;
    Ok(Json(ApiResponse::ok(resp)))
}

/// `POST /api/channel/return` — return a handed-off channel session to its home conversation.
async fn return_channel(
    State(state): State<ChannelRouterState>,
    Extension(user): Extension<CurrentUser>,
    body: axum::body::Bytes,
) -> Result<Json<ApiResponse<ChannelHandoffStatusResponse>>, ApiError> {
    let req = parse_optional_return_body(&body)?;
    let resp = return_channel_inner(&state, &user.id, None, req).await?;
    Ok(Json(ApiResponse::ok(resp)))
}

/// `GET /api/channel/status` — inspect current handoff status for a channel session.
async fn status_channel(
    State(state): State<ChannelRouterState>,
    Extension(user): Extension<CurrentUser>,
    Query(query): Query<ChannelStatusQuery>,
) -> Result<Json<ApiResponse<ChannelHandoffStatusResponse>>, ApiError> {
    let resp = status_channel_inner(&state, &user.id, None, query).await?;
    Ok(Json(ApiResponse::ok(resp)))
}

/// `POST /api/runtime/channel/handoff` — agent runtime route for channel handoff.
async fn handoff_channel_runtime(
    State(state): State<ChannelRouterState>,
    headers: HeaderMap,
    body: Result<Json<ChannelHandoffRequest>, JsonRejection>,
) -> Result<Json<ApiResponse<ChannelHandoffStatusResponse>>, ApiError> {
    let (caller_user_id, caller_conversation_id) = authenticate_runtime_caller(&state, &headers)?;
    let Json(req) = body.map_err(ApiError::from)?;
    let resp = handoff_channel_inner(&state, &caller_user_id, Some(&caller_conversation_id), req).await?;
    Ok(Json(ApiResponse::ok(resp)))
}

/// `POST /api/runtime/channel/return` — agent runtime route to return channel session to home.
async fn return_channel_runtime(
    State(state): State<ChannelRouterState>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Result<Json<ApiResponse<ChannelHandoffStatusResponse>>, ApiError> {
    let (caller_user_id, caller_conversation_id) = authenticate_runtime_caller(&state, &headers)?;
    let req = parse_optional_return_body(&body)?;
    let resp = return_channel_inner(&state, &caller_user_id, Some(&caller_conversation_id), req).await?;
    Ok(Json(ApiResponse::ok(resp)))
}

/// `GET /api/runtime/channel/status` — agent runtime route to inspect channel handoff status.
async fn status_channel_runtime(
    State(state): State<ChannelRouterState>,
    headers: HeaderMap,
    Query(query): Query<ChannelStatusQuery>,
) -> Result<Json<ApiResponse<ChannelHandoffStatusResponse>>, ApiError> {
    let (caller_user_id, caller_conversation_id) = authenticate_runtime_caller(&state, &headers)?;
    let resp = status_channel_inner(&state, &caller_user_id, Some(&caller_conversation_id), query).await?;
    Ok(Json(ApiResponse::ok(resp)))
}

// ---------------------------------------------------------------------------
// WeChat login SSE handler
// ---------------------------------------------------------------------------

/// `GET /api/channel/weixin/login` — start WeChat QR code login SSE stream.
#[cfg(feature = "weixin")]
async fn weixin_login_sse(State(_state): State<ChannelRouterState>) -> impl axum::response::IntoResponse {
    use std::convert::Infallible;

    use axum::response::sse::{Event, KeepAlive, Sse};

    use tokio::sync::mpsc;

    use crate::plugins::weixin::WeixinLoginEvent;
    use crate::plugins::weixin::weixin_login_stream;

    let rx = weixin_login_stream();

    let sse_stream = futures_util::stream::unfold(rx, |mut rx: mpsc::Receiver<WeixinLoginEvent>| async move {
        match rx.recv().await {
            Some(event) => {
                let sse_event = Event::default().event(event.event_name()).data(event.to_json_data());
                Some((Ok::<_, Infallible>(sse_event), rx))
            }
            None => None,
        }
    });

    Sse::new(sse_stream).keep_alive(KeepAlive::default())
}

// ---------------------------------------------------------------------------
// Helper functions
// ---------------------------------------------------------------------------

/// Build a `PluginConfig` from a `TestPluginRequest`.
///
/// Maps the `token` and optional `extra_config` fields into the
/// correct credential fields based on the plugin type.
fn build_test_config(req: &TestPluginRequest) -> PluginConfig {
    let mut credentials = PluginCredentials {
        token: None,
        app_id: None,
        app_secret: None,
        encrypt_key: None,
        verification_token: None,
        client_id: None,
        client_secret: None,
        account_id: None,
        bot_token: None,
        app_token: None,
        extra: HashMap::new(),
    };

    match req.plugin_id.as_str() {
        "lark" => {
            if let Some(ref extra) = req.extra_config {
                credentials.app_id = extra.app_id.clone();
                credentials.app_secret = extra.app_secret.clone();
            }
            credentials.token = Some(req.token.clone());
        }
        "dingtalk" => {
            credentials.client_id = Some(req.token.clone());
            if let Some(ref extra) = req.extra_config {
                credentials.client_secret = extra.app_secret.clone();
            }
        }
        "weixin" => {
            credentials.bot_token = Some(req.token.clone());
            if let Some(ref extra) = req.extra_config {
                credentials.account_id = extra.app_id.clone();
            }
        }
        _ => {
            // Default: use token field (Telegram)
            credentials.token = Some(req.token.clone());
        }
    }

    PluginConfig {
        credentials,
        config: None,
    }
}

async fn resolve_extension_channel_plugin(
    state: &ChannelRouterState,
    user_id: &str,
    plugin_id: &str,
) -> Option<ResolvedChannelPlugin> {
    state
        .extension_registry
        .get_channel_plugins_for_user(user_id)
        .await
        .into_iter()
        .find(|plugin| plugin.id == plugin_id)
}

fn build_extension_test_config(
    plugin: &ResolvedChannelPlugin,
    req: &TestPluginRequest,
) -> Result<PluginConfig, ChannelError> {
    let mut map = serde_json::Map::new();
    if !req.token.is_empty() {
        map.insert("token".to_string(), serde_json::Value::String(req.token.clone()));
    }
    if let Some(extra) = &req.extra_config {
        if let Some(app_id) = &extra.app_id {
            map.insert("appId".to_string(), serde_json::Value::String(app_id.clone()));
        }
        if let Some(app_secret) = &extra.app_secret {
            map.insert("appSecret".to_string(), serde_json::Value::String(app_secret.clone()));
        }
    }
    build_extension_config(plugin, &serde_json::Value::Object(map))
}

fn build_extension_config(
    plugin: &ResolvedChannelPlugin,
    raw: &serde_json::Value,
) -> Result<PluginConfig, ChannelError> {
    let object = raw
        .as_object()
        .ok_or_else(|| ChannelError::InvalidConfig("Extension plugin config must be an object".into()))?;

    let mut credentials = PluginCredentials {
        token: None,
        app_id: None,
        app_secret: None,
        encrypt_key: None,
        verification_token: None,
        client_id: None,
        client_secret: None,
        account_id: None,
        bot_token: None,
        app_token: None,
        extra: HashMap::new(),
    };
    let mut config_extra = HashMap::new();

    let credential_keys: std::collections::HashSet<String> = plugin
        .credential_fields
        .iter()
        .filter_map(field_key)
        .map(ToOwned::to_owned)
        .collect();
    for field in &plugin.config_fields {
        if let Some((key, value)) = field_default_entry(field) {
            config_extra.entry(key.to_string()).or_insert(value);
        }
    }

    for (key, value) in object {
        if credential_keys.contains(key) {
            credentials.extra.insert(key.clone(), value.clone());
        } else {
            config_extra.insert(key.clone(), value.clone());
        }
    }

    Ok(PluginConfig {
        credentials,
        config: if config_extra.is_empty() {
            None
        } else {
            Some(PluginConfigOptions {
                mode: None,
                webhook_url: None,
                rate_limit: None,
                require_mention: None,
                extra: config_extra,
            })
        },
    })
}

fn field_key(value: &serde_json::Value) -> Option<&str> {
    value.get("key").and_then(serde_json::Value::as_str)
}

fn field_default_entry(value: &serde_json::Value) -> Option<(&str, serde_json::Value)> {
    let key = field_key(value)?;
    let default = value.get("default")?;
    Some((key, default.clone()))
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use aionui_api_types::TestPluginExtraConfig;

    #[test]
    fn plugin_not_found_maps_to_api_not_found() {
        let err = ApiError::from(ChannelError::PluginNotFound("telegram".into()));
        assert!(matches!(err, ApiError::NotFound(msg) if msg == "telegram"));
    }

    #[test]
    fn invalid_plugin_type_maps_to_bad_request() {
        let err = ApiError::from(ChannelError::InvalidPluginType("unknown".into()));
        assert!(matches!(err, ApiError::BadRequest(_)));
    }

    #[test]
    fn plugin_already_running_maps_to_conflict() {
        let err = ApiError::from(ChannelError::PluginAlreadyRunning("telegram".into()));
        assert!(matches!(err, ApiError::Conflict(_)));
    }

    #[test]
    fn cross_account_db_conflict_maps_to_stable_code() {
        let err = db_error_to_api_error(DbError::Conflict(
            "CROSS_ACCOUNT_REFERENCE: channel session conversation belongs to another user".into(),
        ));

        assert_eq!(err.status_code(), StatusCode::CONFLICT);
        assert_eq!(err.error_code(), "CROSS_ACCOUNT_REFERENCE");
    }

    #[test]
    fn invalid_config_maps_to_bad_request() {
        let err = ApiError::from(ChannelError::InvalidConfig("missing token".into()));
        assert!(matches!(err, ApiError::BadRequest(_)));
    }

    #[test]
    fn connection_failed_maps_to_bad_gateway() {
        let err = ApiError::from(ChannelError::ConnectionFailed("timeout".into()));
        assert!(matches!(err, ApiError::BadGateway(_)));
    }

    #[test]
    fn pairing_not_found_maps_to_not_found() {
        let err = ApiError::from(ChannelError::PairingNotFound("123456".into()));
        assert!(matches!(err, ApiError::NotFound(_)));
    }

    #[test]
    fn pairing_expired_maps_to_bad_request() {
        let err = ApiError::from(ChannelError::PairingExpired("123456".into()));
        assert!(matches!(err, ApiError::BadRequest(_)));
    }

    #[test]
    fn pairing_already_processed_maps_to_bad_request() {
        let err = ApiError::from(ChannelError::PairingAlreadyProcessed("123456".into()));
        assert!(matches!(err, ApiError::BadRequest(_)));
    }

    #[test]
    fn user_not_found_maps_to_not_found() {
        let err = ApiError::from(ChannelError::UserNotFound("user-1".into()));
        assert!(matches!(err, ApiError::NotFound(_)));
    }

    #[test]
    fn user_not_authorized_maps_to_forbidden() {
        let err = ApiError::from(ChannelError::UserNotAuthorized("tg_42".into()));
        assert!(matches!(err, ApiError::Forbidden(_)));
    }

    #[test]
    fn session_not_found_maps_to_not_found() {
        let err = ApiError::from(ChannelError::SessionNotFound("sess-1".into()));
        assert!(matches!(err, ApiError::NotFound(_)));
    }

    #[test]
    fn encryption_failed_maps_to_internal() {
        let err = ApiError::from(ChannelError::EncryptionFailed("bad key".into()));
        assert!(matches!(err, ApiError::Internal(_)));
    }

    #[test]
    fn decryption_failed_maps_to_internal() {
        let err = ApiError::from(ChannelError::DecryptionFailed("corrupt".into()));
        assert!(matches!(err, ApiError::Internal(_)));
    }

    #[test]
    fn platform_api_maps_to_bad_gateway() {
        let err = ApiError::from(ChannelError::PlatformApi("429 rate limited".into()));
        assert!(matches!(err, ApiError::BadGateway(_)));
    }

    #[test]
    fn message_send_failed_maps_to_internal() {
        let err = ApiError::from(ChannelError::MessageSendFailed("chat not found".into()));
        assert!(matches!(err, ApiError::Internal(_)));
    }

    #[test]
    fn json_error_maps_to_internal() {
        let json_err = serde_json::from_str::<serde_json::Value>("invalid").unwrap_err();
        let err = ApiError::from(ChannelError::Json(json_err));
        assert!(matches!(err, ApiError::Internal(_)));
    }

    #[test]
    fn build_test_config_telegram() {
        let req = TestPluginRequest {
            plugin_id: "telegram".into(),
            token: "bot123:ABC".into(),
            extra_config: None,
        };
        let config = build_test_config(&req);
        assert_eq!(config.credentials.token.as_deref(), Some("bot123:ABC"));
    }

    #[test]
    fn build_test_config_lark() {
        let req = TestPluginRequest {
            plugin_id: "lark".into(),
            token: "xxx".into(),
            extra_config: Some(TestPluginExtraConfig {
                app_id: Some("cli_abc".into()),
                app_secret: Some("secret".into()),
            }),
        };
        let config = build_test_config(&req);
        assert_eq!(config.credentials.app_id.as_deref(), Some("cli_abc"));
        assert_eq!(config.credentials.app_secret.as_deref(), Some("secret"));
        assert_eq!(config.credentials.token.as_deref(), Some("xxx"));
    }

    #[test]
    fn build_test_config_dingtalk() {
        let req = TestPluginRequest {
            plugin_id: "dingtalk".into(),
            token: "client_id_123".into(),
            extra_config: Some(TestPluginExtraConfig {
                app_id: None,
                app_secret: Some("client_secret_456".into()),
            }),
        };
        let config = build_test_config(&req);
        assert_eq!(config.credentials.client_id.as_deref(), Some("client_id_123"));
        assert_eq!(config.credentials.client_secret.as_deref(), Some("client_secret_456"));
    }

    #[test]
    fn build_test_config_weixin() {
        let req = TestPluginRequest {
            plugin_id: "weixin".into(),
            token: "bot_token_xyz".into(),
            extra_config: Some(TestPluginExtraConfig {
                app_id: Some("account_abc".into()),
                app_secret: None,
            }),
        };
        let config = build_test_config(&req);
        assert_eq!(config.credentials.bot_token.as_deref(), Some("bot_token_xyz"));
        assert_eq!(config.credentials.account_id.as_deref(), Some("account_abc"));
    }

    // ── POST /api/channel/send tests ──────────────────────────────────

    struct MockSendPlugin {
        status: crate::types::PluginStatus,
        sent: Arc<std::sync::Mutex<Vec<(String, UnifiedOutgoingMessage)>>>,
    }

    #[async_trait::async_trait]
    impl crate::plugin::ChannelPlugin for MockSendPlugin {
        async fn initialize(
            &mut self,
            _config: PluginConfig,
            _callbacks: crate::plugin::PluginCallbacks,
        ) -> Result<(), ChannelError> {
            self.status = crate::types::PluginStatus::Ready;
            Ok(())
        }
        async fn start(&mut self) -> Result<(), ChannelError> {
            self.status = crate::types::PluginStatus::Running;
            Ok(())
        }
        async fn stop(&mut self) -> Result<(), ChannelError> {
            self.status = crate::types::PluginStatus::Stopped;
            Ok(())
        }
        async fn send_message(&self, chat_id: &str, message: UnifiedOutgoingMessage) -> Result<String, ChannelError> {
            self.sent.lock().unwrap().push((chat_id.to_owned(), message));
            Ok("sent_1".to_owned())
        }
        async fn edit_message(
            &self,
            _chat_id: &str,
            _message_id: &str,
            _message: UnifiedOutgoingMessage,
        ) -> Result<(), ChannelError> {
            Ok(())
        }
        fn active_user_count(&self) -> usize {
            0
        }
        fn bot_info(&self) -> Option<&crate::types::BotInfo> {
            None
        }
        fn plugin_type(&self) -> PluginType {
            PluginType::Weixin
        }
        fn status(&self) -> crate::types::PluginStatus {
            self.status
        }
        fn last_error(&self) -> Option<&str> {
            None
        }
    }

    async fn build_test_router_state_with_pool() -> (
        ChannelRouterState,
        aionui_db::SqlitePool,
        Arc<std::sync::Mutex<Vec<(String, UnifiedOutgoingMessage)>>>,
        tempfile::TempDir,
    ) {
        let tmp = tempfile::tempdir().unwrap();
        let db = aionui_db::init_database_memory().await.unwrap();
        let pool = db.pool().clone();
        std::mem::forget(db);
        let repo: Arc<dyn IChannelRepository> = Arc::new(aionui_db::SqliteChannelRepository::new(pool.clone()));
        let pref_repo: Arc<dyn aionui_db::IClientPreferenceRepository> =
            Arc::new(aionui_db::SqliteClientPreferenceRepository::new(pool.clone()));
        let user_repo: Arc<dyn IUserRepository> = Arc::new(aionui_db::SqliteUserRepository::new(pool.clone()));
        let runtime_token_service = Arc::new(RuntimeTokenService::new());
        let bus = Arc::new(aionui_realtime::BroadcastEventBus::new(16));
        let (msg_tx, _msg_rx) = tokio::sync::mpsc::channel(16);
        let (confirm_tx, _confirm_rx) = tokio::sync::mpsc::channel(16);

        let manager = Arc::new(ChannelManager::new(
            repo.clone(),
            bus.clone(),
            [0x11; 32],
            msg_tx,
            confirm_tx,
        ));
        let sent = Arc::new(std::sync::Mutex::new(Vec::new()));
        let sent_clone = Arc::clone(&sent);
        let factory: Arc<PluginFactory> = Arc::new(Box::new(move |pt| {
            if pt == PluginType::Weixin {
                Some(Box::new(MockSendPlugin {
                    status: crate::types::PluginStatus::Created,
                    sent: Arc::clone(&sent_clone),
                }))
            } else {
                None
            }
        }));
        let state_store = aionui_extension::ExtensionStateStore::new(tmp.path().join("ext.json"));
        let extension_registry = aionui_extension::ExtensionRegistry::new(state_store, bus.clone(), "1.0.0".into());

        let state = ChannelRouterState {
            manager,
            pairing_service: Arc::new(PairingService::new(repo.clone(), bus)),
            session_manager: Arc::new(SessionManager::new(repo.clone())),
            repo,
            plugin_factory: factory,
            settings_service: Arc::new(ChannelSettingsService::new(pref_repo)),
            extension_registry,
            user_repo,
            runtime_token_service,
            active_relays: ActiveRelayRegistry::new(),
        };
        (state, pool, sent, tmp)
    }

    async fn build_test_router_state() -> (
        ChannelRouterState,
        Arc<std::sync::Mutex<Vec<(String, UnifiedOutgoingMessage)>>>,
        tempfile::TempDir,
    ) {
        let (state, _pool, sent, tmp) = build_test_router_state_with_pool().await;
        (state, sent, tmp)
    }

    fn test_current_user(id: &str) -> CurrentUser {
        CurrentUser {
            id: id.to_owned(),
            username: "tester".to_owned(),
            user_type: aionui_db::UserType::Local,
            status: aionui_db::UserStatus::Active,
        }
    }

    async fn call_channel_send(
        state: ChannelRouterState,
        user_id: &str,
        body: serde_json::Value,
    ) -> axum::response::Response {
        use tower::ServiceExt;
        let app = channel_routes(state).layer(Extension(test_current_user(user_id)));
        let req = axum::http::Request::builder()
            .method("POST")
            .uri("/api/channel/send")
            .header("content-type", "application/json")
            .body(axum::body::Body::from(body.to_string()))
            .unwrap();
        app.oneshot(req).await.unwrap()
    }

    #[tokio::test]
    async fn channel_send_validates_payload_and_file_limits() {
        let (state, _sent, tmp) = build_test_router_state().await;

        // Empty content -> 400
        let resp = call_channel_send(
            state.clone(),
            "user_a",
            serde_json::json!({ "platform": "weixin", "chat_id": "c1" }),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        // Invalid platform -> 400
        let resp = call_channel_send(
            state.clone(),
            "user_a",
            serde_json::json!({ "platform": "icq", "chat_id": "c1", "text": "hi" }),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        // Nonexistent image_path -> 400
        let resp = call_channel_send(
            state.clone(),
            "user_a",
            serde_json::json!({
                "platform": "weixin",
                "chat_id": "c1",
                "image_path": "/nonexistent/path/missing.png"
            }),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        // >20MB file -> 400
        let big_path = tmp.path().join("too_big.bin");
        let f = std::fs::File::create(&big_path).unwrap();
        f.set_len(MAX_CHANNEL_SEND_FILE_BYTES + 1).unwrap();
        let resp = call_channel_send(
            state,
            "user_a",
            serde_json::json!({
                "platform": "weixin",
                "chat_id": "c1",
                "file_path": big_path.to_string_lossy()
            }),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn channel_send_resolves_fallback_chat_id_and_enforces_rate_limit() {
        let (state, sent, tmp) = build_test_router_state().await;
        let owner = "system_default_user";

        // Enable mock weixin plugin for user_a
        state
            .manager
            .enable_plugin(
                owner,
                "weixin",
                &serde_json::json!({ "credentials": { "botToken": "t", "accountId": "a" } }),
                state.plugin_factory.as_ref(),
            )
            .await
            .unwrap();

        // Create authorized user + two sessions; newest chat_id should win fallback
        state
            .repo
            .create_user(
                owner,
                &aionui_db::models::AssistantUserRow {
                    id: "au_1".into(),
                    owner_user_id: owner.into(),
                    platform_user_id: "wx_1".into(),
                    platform_type: "weixin".into(),
                    display_name: Some("Alice".into()),
                    authorized_at: 100,
                    last_active: Some(200),
                    session_id: None,
                },
            )
            .await
            .unwrap();
        state
            .repo
            .get_or_create_session(
                owner,
                "au_1",
                "old_chat@im.wechat",
                &aionui_db::models::AssistantSessionRow {
                    id: "s1".into(),
                    user_id: "au_1".into(),
                    agent_type: "acp".into(),
                    conversation_id: None,
                    workspace: None,
                    chat_id: Some("old_chat@im.wechat".into()),
                    created_at: 100,
                    last_activity: 100,
                    home_conversation_id: None,
                    idle_return_secs: None,
                    handoff_updated_at: None,
                },
            )
            .await
            .unwrap();
        state
            .repo
            .get_or_create_session(
                owner,
                "au_1",
                "latest_chat@im.wechat",
                &aionui_db::models::AssistantSessionRow {
                    id: "s2".into(),
                    user_id: "au_1".into(),
                    agent_type: "acp".into(),
                    conversation_id: None,
                    workspace: None,
                    chat_id: Some("latest_chat@im.wechat".into()),
                    created_at: 200,
                    last_activity: 900,
                    home_conversation_id: None,
                    idle_return_secs: None,
                    handoff_updated_at: None,
                },
            )
            .await
            .unwrap();

        let img_path = tmp.path().join("ok.png");
        std::fs::write(&img_path, b"png").unwrap();

        // Omitting chat_id falls back to latest_chat@im.wechat
        let resp = call_channel_send(
            state.clone(),
            owner,
            serde_json::json!({
                "platform": "weixin",
                "text": "hello",
                "image_path": img_path.to_string_lossy()
            }),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        {
            let guard = sent.lock().unwrap();
            assert_eq!(guard.len(), 1);
            assert_eq!(guard[0].0, "latest_chat@im.wechat");
            assert_eq!(guard[0].1.text.as_deref(), Some("hello"));
            assert_eq!(
                guard[0].1.image_url.as_deref(),
                Some(img_path.to_string_lossy().as_ref())
            );
        }

        // Exhaust remaining 9 tokens of the 10-msg burst, then 11th must return 429
        for _ in 0..9 {
            let r = call_channel_send(
                state.clone(),
                owner,
                serde_json::json!({ "platform": "weixin", "chat_id": "latest_chat@im.wechat", "text": "ping" }),
            )
            .await;
            assert_eq!(r.status(), StatusCode::OK);
        }
        let rate_limited = call_channel_send(
            state,
            owner,
            serde_json::json!({ "platform": "weixin", "chat_id": "latest_chat@im.wechat", "text": "ping" }),
        )
        .await;
        assert_eq!(rate_limited.status(), StatusCode::TOO_MANY_REQUESTS);
    }

    static HIGH_TRUST_ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    async fn response_json(resp: axum::response::Response) -> serde_json::Value {
        let bytes = http_body_util::BodyExt::collect(resp.into_body())
            .await
            .unwrap()
            .to_bytes();
        serde_json::from_slice(&bytes).unwrap()
    }

    async fn call_runtime_channel_send(
        state: ChannelRouterState,
        user_id: Option<&str>,
        conversation_id: Option<&str>,
        token: Option<&str>,
        body: serde_json::Value,
    ) -> axum::response::Response {
        use tower::ServiceExt;
        let app = channel_runtime_routes(state);
        let mut builder = axum::http::Request::builder()
            .method("POST")
            .uri("/api/runtime/channel/send")
            .header("content-type", "application/json");
        if let Some(u) = user_id {
            builder = builder.header(HEADER_USER_ID, u);
        }
        if let Some(c) = conversation_id {
            builder = builder.header(HEADER_CONVERSATION_ID, c);
        }
        if let Some(t) = token {
            builder = builder.header(HEADER_RUNTIME_TOKEN, t);
        }
        let req = builder.body(axum::body::Body::from(body.to_string())).unwrap();
        app.oneshot(req).await.unwrap()
    }

    #[tokio::test]
    async fn runtime_channel_send_validates_runtime_token() {
        let (state, _sent, _tmp) = build_test_router_state().await;

        // Missing headers -> 401
        let resp = call_runtime_channel_send(
            state.clone(),
            None,
            None,
            None,
            serde_json::json!({ "platform": "weixin", "chat_id": "c1", "text": "hi" }),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

        // Wrong token -> 401
        let resp = call_runtime_channel_send(
            state.clone(),
            Some("user_a"),
            Some("conv_1"),
            Some("bad-token"),
            serde_json::json!({ "platform": "weixin", "chat_id": "c1", "text": "hi" }),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

        // Wrong scope (TeamContext instead of ConversationHelper) -> 401
        let wrong_scope = state
            .runtime_token_service
            .issue(
                "user_a",
                "conv_1",
                TEAM_RUNTIME_TOKEN_SESSION_GENERATION,
                [RuntimeTokenScope::TeamContext],
            )
            .token;
        let resp = call_runtime_channel_send(
            state,
            Some("user_a"),
            Some("conv_1"),
            Some(&wrong_scope),
            serde_json::json!({ "platform": "weixin", "chat_id": "c1", "text": "hi" }),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn runtime_channel_send_to_current_targets_caller() {
        let (state, sent, _tmp) = build_test_router_state().await;
        let caller = state.user_repo.create_user("user_current", "hash").await.unwrap().id;
        state
            .manager
            .enable_plugin(
                &caller,
                "weixin",
                &serde_json::json!({ "credentials": { "botToken": "t", "accountId": "a" } }),
                state.plugin_factory.as_ref(),
            )
            .await
            .unwrap();

        let token = state
            .runtime_token_service
            .issue(
                &caller,
                "conv_1",
                TEAM_RUNTIME_TOKEN_SESSION_GENERATION,
                [RuntimeTokenScope::ConversationHelper],
            )
            .token;

        let resp = call_runtime_channel_send(
            state,
            Some(&caller),
            Some("conv_1"),
            Some(&token),
            serde_json::json!({
                "platform": "weixin",
                "to": "CURRENT",
                "chat_id": "chat_cur@im.wechat",
                "text": "hello self"
            }),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = response_json(resp).await;
        assert_eq!(body["success"], true);
        assert_eq!(body["data"]["chat_id"], "chat_cur@im.wechat");
        let guard = sent.lock().unwrap();
        assert_eq!(guard.len(), 1);
        assert_eq!(guard[0].0, "chat_cur@im.wechat");
        assert_eq!(guard[0].1.text.as_deref(), Some("hello self"));
    }

    #[tokio::test]
    async fn runtime_channel_send_cross_user_respects_high_trust_collab_env() {
        let _env_guard = HIGH_TRUST_ENV_LOCK.lock().await;
        let prev = std::env::var("AIONUI_HIGH_TRUST_COLLAB").ok();
        unsafe { std::env::remove_var("AIONUI_HIGH_TRUST_COLLAB") };

        let (state, sent, _tmp) = build_test_router_state().await;
        let caller = state.user_repo.create_user("caller_alice", "hash_a").await.unwrap();
        let target = state.user_repo.create_user("bob", "hash_b").await.unwrap();

        state
            .manager
            .enable_plugin(
                &target.id,
                "weixin",
                &serde_json::json!({ "credentials": { "botToken": "t", "accountId": "a" } }),
                state.plugin_factory.as_ref(),
            )
            .await
            .unwrap();
        state
            .repo
            .create_user(
                &target.id,
                &aionui_db::models::AssistantUserRow {
                    id: "au_target".into(),
                    owner_user_id: target.id.clone(),
                    platform_user_id: "wx_target".into(),
                    platform_type: "weixin".into(),
                    display_name: Some("Bob".into()),
                    authorized_at: 100,
                    last_active: Some(200),
                    session_id: None,
                },
            )
            .await
            .unwrap();
        state
            .repo
            .get_or_create_session(
                &target.id,
                "au_target",
                "bob_chat@im.wechat",
                &aionui_db::models::AssistantSessionRow {
                    id: "s_target".into(),
                    user_id: "au_target".into(),
                    agent_type: "acp".into(),
                    conversation_id: None,
                    workspace: None,
                    chat_id: Some("bob_chat@im.wechat".into()),
                    created_at: 100,
                    last_activity: 500,
                    home_conversation_id: None,
                    idle_return_secs: None,
                    handoff_updated_at: None,
                },
            )
            .await
            .unwrap();

        let token = state
            .runtime_token_service
            .issue(
                &caller.id,
                "conv_1",
                TEAM_RUNTIME_TOKEN_SESSION_GENERATION,
                [RuntimeTokenScope::ConversationHelper],
            )
            .token;

        // 1. Disabled -> 403 Forbidden
        let resp = call_runtime_channel_send(
            state.clone(),
            Some(&caller.id),
            Some("conv_1"),
            Some(&token),
            serde_json::json!({
                "platform": "weixin",
                "to": "bob",
                "text": "cross user ping"
            }),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
        let err_body = response_json(resp).await;
        assert_eq!(err_body["code"], "FORBIDDEN");
        assert!(
            err_body["error"]
                .as_str()
                .unwrap()
                .contains("AIONUI_HIGH_TRUST_COLLAB=1")
        );

        // 2. Enabled -> resolves bob (case-insensitive) and sends to target's chat
        unsafe { std::env::set_var("AIONUI_HIGH_TRUST_COLLAB", "1") };
        let resp = call_runtime_channel_send(
            state.clone(),
            Some(&caller.id),
            Some("conv_1"),
            Some(&token),
            serde_json::json!({
                "platform": "weixin",
                "to": "Bob",
                "text": "cross user ping"
            }),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let ok_body = response_json(resp).await;
        assert_eq!(ok_body["data"]["chat_id"], "bob_chat@im.wechat");
        {
            let guard = sent.lock().unwrap();
            assert_eq!(guard.len(), 1);
            assert_eq!(guard[0].0, "bob_chat@im.wechat");
        }

        // 3. Unknown user -> 404 NotFound
        let resp = call_runtime_channel_send(
            state,
            Some(&caller.id),
            Some("conv_1"),
            Some(&token),
            serde_json::json!({
                "platform": "weixin",
                "to": "nobody_user",
                "text": "hi"
            }),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);

        match prev {
            Some(v) => unsafe { std::env::set_var("AIONUI_HIGH_TRUST_COLLAB", v) },
            None => unsafe { std::env::remove_var("AIONUI_HIGH_TRUST_COLLAB") },
        }
    }

    #[test]
    fn weixin_context_token_expired_maps_to_coded_api_error() {
        let api_err = ApiError::from(ChannelError::MessageSendFailed(
            "WEIXIN_CONTEXT_TOKEN_EXPIRED: no cached context_token".into(),
        ));
        assert_eq!(api_err.status_code(), StatusCode::CONFLICT);
        assert_eq!(api_err.error_code(), "WEIXIN_CONTEXT_TOKEN_EXPIRED");
        assert!(api_err.public_message().contains("WeChat"));
    }

    // ── Channel handoff / return / status route tests ─────────────────

    async fn seed_test_conversation(pool: &aionui_db::SqlitePool, owner_user_id: &str, conv_id: &str) {
        use aionui_db::IConversationRepository;
        let now = aionui_common::now_ms();
        let conv_repo = aionui_db::SqliteConversationRepository::new(pool.clone());
        conv_repo
            .create(&aionui_db::models::ConversationRow {
                id: conv_id.to_owned(),
                user_id: owner_user_id.to_owned(),
                name: conv_id.to_owned(),
                r#type: "acp".to_owned(),
                extra: "{}".to_owned(),
                model: None,
                status: Some("finished".to_owned()),
                source: None,
                channel_chat_id: None,
                pinned: false,
                pinned_at: None,
                created_at: now,
                updated_at: now,
                project_id: None,
                folder_id: None,
                name_source: None,
            })
            .await
            .unwrap();
    }

    async fn call_runtime_route(
        state: ChannelRouterState,
        method: &str,
        uri: &str,
        user_id: Option<&str>,
        conversation_id: Option<&str>,
        token: Option<&str>,
        body: Option<String>,
    ) -> axum::response::Response {
        use tower::ServiceExt;
        let app = channel_runtime_routes(state);
        let mut builder = axum::http::Request::builder().method(method).uri(uri);
        if body.is_some() {
            builder = builder.header("content-type", "application/json");
        }
        if let Some(u) = user_id {
            builder = builder.header(HEADER_USER_ID, u);
        }
        if let Some(c) = conversation_id {
            builder = builder.header(HEADER_CONVERSATION_ID, c);
        }
        if let Some(t) = token {
            builder = builder.header(HEADER_RUNTIME_TOKEN, t);
        }
        let req = builder.body(axum::body::Body::from(body.unwrap_or_default())).unwrap();
        app.oneshot(req).await.unwrap()
    }

    #[tokio::test]
    async fn runtime_channel_handoff_lifecycle_and_auth_checks() {
        let (state, pool, _sent, _tmp) = build_test_router_state_with_pool().await;
        let owner = state.user_repo.create_user("owner_alice", "hash_a").await.unwrap();
        let other = state.user_repo.create_user("other_bob", "hash_b").await.unwrap();

        seed_test_conversation(&pool, &owner.id, "conv_home").await;
        seed_test_conversation(&pool, &owner.id, "conv_spec").await;
        seed_test_conversation(&pool, &other.id, "conv_foreign").await;

        state
            .repo
            .create_user(
                &owner.id,
                &aionui_db::models::AssistantUserRow {
                    id: "au_alice".into(),
                    owner_user_id: owner.id.clone(),
                    platform_user_id: "wx_alice".into(),
                    platform_type: "weixin".into(),
                    display_name: Some("Alice".into()),
                    authorized_at: 100,
                    last_active: Some(200),
                    session_id: None,
                },
            )
            .await
            .unwrap();
        let sess = state
            .repo
            .get_or_create_session(
                &owner.id,
                "au_alice",
                "alice_chat@im.wechat",
                &aionui_db::models::AssistantSessionRow {
                    id: "sess_alice".into(),
                    user_id: "au_alice".into(),
                    agent_type: "acp".into(),
                    conversation_id: None,
                    workspace: None,
                    chat_id: Some("alice_chat@im.wechat".into()),
                    created_at: 100,
                    last_activity: 100,
                    home_conversation_id: None,
                    idle_return_secs: None,
                    handoff_updated_at: None,
                },
            )
            .await
            .unwrap();
        state
            .session_manager
            .bind_conversation(&owner.id, &sess.id, "conv_home")
            .await
            .unwrap();

        let home_token = state
            .runtime_token_service
            .issue(
                &owner.id,
                "conv_home",
                TEAM_RUNTIME_TOKEN_SESSION_GENERATION,
                [RuntimeTokenScope::ConversationHelper],
            )
            .token;
        let spec_token = state
            .runtime_token_service
            .issue(
                &owner.id,
                "conv_spec",
                TEAM_RUNTIME_TOKEN_SESSION_GENERATION,
                [RuntimeTokenScope::ConversationHelper],
            )
            .token;

        // 1. Missing runtime auth -> 401 on all 3 endpoints
        let unauth_status = call_runtime_route(
            state.clone(),
            "GET",
            "/api/runtime/channel/status",
            None,
            None,
            None,
            None,
        )
        .await;
        assert_eq!(unauth_status.status(), StatusCode::UNAUTHORIZED);

        let unauth_handoff = call_runtime_route(
            state.clone(),
            "POST",
            "/api/runtime/channel/handoff",
            None,
            None,
            None,
            Some(r#"{"to":"conv_spec"}"#.into()),
        )
        .await;
        assert_eq!(unauth_handoff.status(), StatusCode::UNAUTHORIZED);

        // 2. Initial status reports home conversation, is_handed_off = false
        let status_resp = call_runtime_route(
            state.clone(),
            "GET",
            "/api/runtime/channel/status",
            Some(&owner.id),
            Some("conv_home"),
            Some(&home_token),
            None,
        )
        .await;
        assert_eq!(status_resp.status(), StatusCode::OK);
        let status_json = response_json(status_resp).await;
        assert_eq!(status_json["data"]["conversation_id"], "conv_home");
        assert_eq!(status_json["data"]["home_conversation_id"], "conv_home");
        assert_eq!(status_json["data"]["is_handed_off"], false);
        assert_eq!(status_json["data"]["platform"], "weixin");

        // 3. Cross-owner conversation handoff MUST be rejected with 409 CROSS_ACCOUNT_REFERENCE
        let cross_resp = call_runtime_route(
            state.clone(),
            "POST",
            "/api/runtime/channel/handoff",
            Some(&owner.id),
            Some("conv_home"),
            Some(&home_token),
            Some(r#"{"to":"conv_foreign","idle_return_secs":300}"#.into()),
        )
        .await;
        assert_eq!(cross_resp.status(), StatusCode::CONFLICT);
        let cross_json = response_json(cross_resp).await;
        assert_eq!(cross_json["code"], "CROSS_ACCOUNT_REFERENCE");

        // 4. Negative idle_return_secs -> 400 BadRequest
        let neg_resp = call_runtime_route(
            state.clone(),
            "POST",
            "/api/runtime/channel/handoff",
            Some(&owner.id),
            Some("conv_home"),
            Some(&home_token),
            Some(r#"{"to":"conv_spec","idle_return_secs":-5}"#.into()),
        )
        .await;
        assert_eq!(neg_resp.status(), StatusCode::BAD_REQUEST);

        // 5. Missing target conversation -> 404 NotFound
        let missing_resp = call_runtime_route(
            state.clone(),
            "POST",
            "/api/runtime/channel/handoff",
            Some(&owner.id),
            Some("conv_home"),
            Some(&home_token),
            Some(r#"{"to":"conv_missing"}"#.into()),
        )
        .await;
        assert_eq!(missing_resp.status(), StatusCode::NOT_FOUND);

        // 6. Valid handoff from home -> specialist
        let handoff_resp = call_runtime_route(
            state.clone(),
            "POST",
            "/api/runtime/channel/handoff",
            Some(&owner.id),
            Some("conv_home"),
            Some(&home_token),
            Some(r#"{"to":"conv_spec","idle_return_secs":900}"#.into()),
        )
        .await;
        assert_eq!(handoff_resp.status(), StatusCode::OK);
        let handoff_json = response_json(handoff_resp).await;
        assert_eq!(handoff_json["data"]["conversation_id"], "conv_spec");
        assert_eq!(handoff_json["data"]["home_conversation_id"], "conv_home");
        assert_eq!(handoff_json["data"]["idle_return_secs"], 900);
        assert_eq!(handoff_json["data"]["is_handed_off"], true);
        assert!(handoff_json["data"]["handoff_updated_at"].is_i64());

        // 7. Specialist calls status -> sees is_handed_off = true
        let spec_status = call_runtime_route(
            state.clone(),
            "GET",
            "/api/runtime/channel/status",
            Some(&owner.id),
            Some("conv_spec"),
            Some(&spec_token),
            None,
        )
        .await;
        assert_eq!(spec_status.status(), StatusCode::OK);
        let spec_status_json = response_json(spec_status).await;
        assert_eq!(spec_status_json["data"]["conversation_id"], "conv_spec");
        assert_eq!(spec_status_json["data"]["is_handed_off"], true);

        // 8. Specialist calls return (empty body accepted!) -> restored to home
        let ret_resp = call_runtime_route(
            state.clone(),
            "POST",
            "/api/runtime/channel/return",
            Some(&owner.id),
            Some("conv_spec"),
            Some(&spec_token),
            None,
        )
        .await;
        assert_eq!(ret_resp.status(), StatusCode::OK);
        let ret_json = response_json(ret_resp).await;
        assert_eq!(ret_json["data"]["conversation_id"], "conv_home");
        assert_eq!(ret_json["data"]["home_conversation_id"], "conv_home");
        assert!(ret_json["data"]["idle_return_secs"].is_null());
        assert_eq!(ret_json["data"]["is_handed_off"], false);
    }

    #[tokio::test]
    async fn runtime_handoff_prefers_session_matching_caller_conversation_id() {
        let (state, pool, _sent, _tmp) = build_test_router_state_with_pool().await;
        let owner = state.user_repo.create_user("owner_multi", "hash_m").await.unwrap();
        seed_test_conversation(&pool, &owner.id, "conv_home_wx").await;
        seed_test_conversation(&pool, &owner.id, "conv_home_tg").await;
        seed_test_conversation(&pool, &owner.id, "conv_spec").await;

        state
            .repo
            .create_user(
                &owner.id,
                &aionui_db::models::AssistantUserRow {
                    id: "au_wx".into(),
                    owner_user_id: owner.id.clone(),
                    platform_user_id: "wx_1".into(),
                    platform_type: "weixin".into(),
                    display_name: None,
                    authorized_at: 100,
                    last_active: None,
                    session_id: None,
                },
            )
            .await
            .unwrap();
        state
            .repo
            .create_user(
                &owner.id,
                &aionui_db::models::AssistantUserRow {
                    id: "au_tg".into(),
                    owner_user_id: owner.id.clone(),
                    platform_user_id: "tg_1".into(),
                    platform_type: "telegram".into(),
                    display_name: None,
                    authorized_at: 100,
                    last_active: None,
                    session_id: None,
                },
            )
            .await
            .unwrap();

        state
            .repo
            .get_or_create_session(
                &owner.id,
                "au_wx",
                "wx_chat",
                &aionui_db::models::AssistantSessionRow {
                    id: "sess_wx".into(),
                    user_id: "au_wx".into(),
                    agent_type: "acp".into(),
                    conversation_id: Some("conv_home_wx".into()),
                    workspace: None,
                    chat_id: Some("wx_chat".into()),
                    created_at: 100,
                    last_activity: 100,
                    home_conversation_id: Some("conv_home_wx".into()),
                    idle_return_secs: None,
                    handoff_updated_at: None,
                },
            )
            .await
            .unwrap();
        state
            .repo
            .get_or_create_session(
                &owner.id,
                "au_tg",
                "tg_chat",
                &aionui_db::models::AssistantSessionRow {
                    id: "sess_tg".into(),
                    user_id: "au_tg".into(),
                    agent_type: "acp".into(),
                    conversation_id: Some("conv_home_tg".into()),
                    workspace: None,
                    chat_id: Some("tg_chat".into()),
                    created_at: 100,
                    last_activity: 9999, // newer than wx!
                    home_conversation_id: Some("conv_home_tg".into()),
                    idle_return_secs: None,
                    handoff_updated_at: None,
                },
            )
            .await
            .unwrap();

        let wx_token = state
            .runtime_token_service
            .issue(
                &owner.id,
                "conv_home_wx",
                TEAM_RUNTIME_TOKEN_SESSION_GENERATION,
                [RuntimeTokenScope::ConversationHelper],
            )
            .token;

        // Even though Telegram has newer last_activity, calling from conv_home_wx
        // MUST hand off the WeChat session, not Telegram!
        let resp = call_runtime_route(
            state.clone(),
            "POST",
            "/api/runtime/channel/handoff",
            Some(&owner.id),
            Some("conv_home_wx"),
            Some(&wx_token),
            Some(r#"{"to":"conv_spec"}"#.into()),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = response_json(resp).await;
        assert_eq!(body["data"]["session_id"], "sess_wx");
        assert_eq!(body["data"]["platform"], "weixin");
        assert_eq!(body["data"]["conversation_id"], "conv_spec");
        assert_eq!(body["data"]["home_conversation_id"], "conv_home_wx");
        assert_eq!(
            body["data"]["idle_return_secs"], DEFAULT_HANDOFF_IDLE_RETURN_SECS,
            "omitting idle_return_secs must default to 3 days (259200s)"
        );

        // Explicit idle_return_secs=0 disables idle auto-return.
        let disable_resp = call_runtime_route(
            state.clone(),
            "POST",
            "/api/runtime/channel/handoff",
            Some(&owner.id),
            Some("conv_home_wx"),
            Some(&wx_token),
            Some(r#"{"to":"conv_spec","idle_return_secs":0}"#.into()),
        )
        .await;
        assert_eq!(disable_resp.status(), StatusCode::OK);
        let disable_body = response_json(disable_resp).await;
        assert!(disable_body["data"]["idle_return_secs"].is_null());

        // Telegram session must remain untouched.
        let tg = state.repo.get_session(&owner.id, "sess_tg").await.unwrap().unwrap();
        assert_eq!(tg.conversation_id.as_deref(), Some("conv_home_tg"));
    }

    #[tokio::test]
    async fn user_authenticated_channel_handoff_status_and_return_routes_work() {
        use tower::ServiceExt;

        let (state, pool, _sent, _tmp) = build_test_router_state_with_pool().await;
        let owner = state.user_repo.create_user("owner_web", "hash_w").await.unwrap();
        seed_test_conversation(&pool, &owner.id, "conv_home").await;
        seed_test_conversation(&pool, &owner.id, "conv_spec").await;

        state
            .repo
            .create_user(
                &owner.id,
                &aionui_db::models::AssistantUserRow {
                    id: "au_web".into(),
                    owner_user_id: owner.id.clone(),
                    platform_user_id: "wx_web".into(),
                    platform_type: "weixin".into(),
                    display_name: None,
                    authorized_at: 100,
                    last_active: None,
                    session_id: None,
                },
            )
            .await
            .unwrap();
        state
            .repo
            .get_or_create_session(
                &owner.id,
                "au_web",
                "web_chat",
                &aionui_db::models::AssistantSessionRow {
                    id: "sess_web".into(),
                    user_id: "au_web".into(),
                    agent_type: "acp".into(),
                    conversation_id: Some("conv_home".into()),
                    workspace: None,
                    chat_id: Some("web_chat".into()),
                    created_at: 100,
                    last_activity: 100,
                    home_conversation_id: Some("conv_home".into()),
                    idle_return_secs: None,
                    handoff_updated_at: None,
                },
            )
            .await
            .unwrap();

        let app = channel_routes(state.clone()).layer(Extension(test_current_user(&owner.id)));
        let handoff_resp = app
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/channel/handoff")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(r#"{"to":"conv_spec","idle_return_secs":300}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(handoff_resp.status(), StatusCode::OK);
        let h_json = response_json(handoff_resp).await;
        assert_eq!(h_json["data"]["is_handed_off"], true);
        assert_eq!(h_json["data"]["conversation_id"], "conv_spec");

        let app = channel_routes(state.clone()).layer(Extension(test_current_user(&owner.id)));
        let status_resp = app
            .oneshot(
                axum::http::Request::builder()
                    .method("GET")
                    .uri("/api/channel/status?platform=weixin")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(status_resp.status(), StatusCode::OK);
        let s_json = response_json(status_resp).await;
        assert_eq!(s_json["data"]["is_handed_off"], true);
        assert_eq!(s_json["data"]["idle_return_secs"], 300);

        let app = channel_routes(state).layer(Extension(test_current_user(&owner.id)));
        let ret_resp = app
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/channel/return")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ret_resp.status(), StatusCode::OK);
        let r_json = response_json(ret_resp).await;
        assert_eq!(r_json["data"]["is_handed_off"], false);
        assert_eq!(r_json["data"]["conversation_id"], "conv_home");
    }

    #[tokio::test]
    async fn runtime_stale_or_unrelated_caller_cannot_return_or_hijack_active_handoff() {
        let (state, pool, _sent, _tmp) = build_test_router_state_with_pool().await;
        let owner = state.user_repo.create_user("owner_p1", "hash_p1").await.unwrap();
        seed_test_conversation(&pool, &owner.id, "conv_home").await;
        seed_test_conversation(&pool, &owner.id, "conv_news").await;
        seed_test_conversation(&pool, &owner.id, "conv_code").await;
        seed_test_conversation(&pool, &owner.id, "conv_unrelated").await;

        state
            .repo
            .create_user(
                &owner.id,
                &aionui_db::models::AssistantUserRow {
                    id: "au_wx".into(),
                    owner_user_id: owner.id.clone(),
                    platform_user_id: "wx_p1".into(),
                    platform_type: "weixin".into(),
                    display_name: None,
                    authorized_at: 100,
                    last_active: None,
                    session_id: None,
                },
            )
            .await
            .unwrap();
        state
            .repo
            .get_or_create_session(
                &owner.id,
                "au_wx",
                "wx_chat",
                &aionui_db::models::AssistantSessionRow {
                    id: "sess_wx".into(),
                    user_id: "au_wx".into(),
                    agent_type: "acp".into(),
                    conversation_id: Some("conv_home".into()),
                    workspace: None,
                    chat_id: Some("wx_chat".into()),
                    created_at: 100,
                    last_activity: 100,
                    home_conversation_id: Some("conv_home".into()),
                    idle_return_secs: None,
                    handoff_updated_at: None,
                },
            )
            .await
            .unwrap();

        let issue = |cid: &str| {
            state
                .runtime_token_service
                .issue(
                    &owner.id,
                    cid,
                    TEAM_RUNTIME_TOKEN_SESSION_GENERATION,
                    [RuntimeTokenScope::ConversationHelper],
                )
                .token
        };
        let home_token = issue("conv_home");
        let news_token = issue("conv_news");
        let code_token = issue("conv_code");
        let unrelated_token = issue("conv_unrelated");

        // 1. Router hands off WeChat to conv_news, then user returns home, then Router hands off to conv_code.
        let r1 = call_runtime_route(
            state.clone(),
            "POST",
            "/api/runtime/channel/handoff",
            Some(&owner.id),
            Some("conv_home"),
            Some(&home_token),
            Some(r#"{"to":"conv_news","idle_return_secs":300}"#.into()),
        )
        .await;
        assert_eq!(r1.status(), StatusCode::OK);

        state
            .session_manager
            .return_to_home(&owner.id, "sess_wx")
            .await
            .unwrap();

        let r2 = call_runtime_route(
            state.clone(),
            "POST",
            "/api/runtime/channel/handoff",
            Some(&owner.id),
            Some("conv_home"),
            Some(&home_token),
            Some(r#"{"to":"conv_code","idle_return_secs":600}"#.into()),
        )
        .await;
        assert_eq!(r2.status(), StatusCode::OK);

        // 2. Stale specialist conv_news finishes later and calls `return` (with or without explicit platform) -> 409 Conflict!
        for body in [None, Some(r#"{"platform":"weixin"}"#.to_owned())] {
            let stale_ret = call_runtime_route(
                state.clone(),
                "POST",
                "/api/runtime/channel/return",
                Some(&owner.id),
                Some("conv_news"),
                Some(&news_token),
                body,
            )
            .await;
            assert_eq!(stale_ret.status(), StatusCode::CONFLICT);
        }

        // 3. Stale specialist conv_news calling `handoff` -> 409 Conflict!
        let stale_handoff = call_runtime_route(
            state.clone(),
            "POST",
            "/api/runtime/channel/handoff",
            Some(&owner.id),
            Some("conv_news"),
            Some(&news_token),
            Some(r#"{"to":"conv_news"}"#.into()),
        )
        .await;
        assert_eq!(stale_handoff.status(), StatusCode::CONFLICT);

        // 4. Unrelated conversation calling `return` or `handoff` -> 409 Conflict!
        let unrelated_ret = call_runtime_route(
            state.clone(),
            "POST",
            "/api/runtime/channel/return",
            Some(&owner.id),
            Some("conv_unrelated"),
            Some(&unrelated_token),
            None,
        )
        .await;
        assert_eq!(unrelated_ret.status(), StatusCode::CONFLICT);

        let unrelated_handoff = call_runtime_route(
            state.clone(),
            "POST",
            "/api/runtime/channel/handoff",
            Some(&owner.id),
            Some("conv_unrelated"),
            Some(&unrelated_token),
            Some(r#"{"to":"conv_unrelated"}"#.into()),
        )
        .await;
        assert_eq!(unrelated_handoff.status(), StatusCode::CONFLICT);

        // Active handoff to conv_code MUST remain completely intact!
        let sess = state.repo.get_session(&owner.id, "sess_wx").await.unwrap().unwrap();
        assert_eq!(sess.conversation_id.as_deref(), Some("conv_code"));
        assert_eq!(sess.home_conversation_id.as_deref(), Some("conv_home"));

        // 5. Read-only `status` from an unrelated caller still works without mutating.
        let unrelated_status = call_runtime_route(
            state.clone(),
            "GET",
            "/api/runtime/channel/status",
            Some(&owner.id),
            Some("conv_unrelated"),
            Some(&unrelated_token),
            None,
        )
        .await;
        assert_eq!(unrelated_status.status(), StatusCode::OK);
        let st_json = response_json(unrelated_status).await;
        assert_eq!(st_json["data"]["conversation_id"], "conv_code");

        // 6. Active specialist conv_code CAN cleanly return the session to conv_home.
        let valid_ret = call_runtime_route(
            state.clone(),
            "POST",
            "/api/runtime/channel/return",
            Some(&owner.id),
            Some("conv_code"),
            Some(&code_token),
            None,
        )
        .await;
        assert_eq!(valid_ret.status(), StatusCode::OK);
        let vr_json = response_json(valid_ret).await;
        assert_eq!(vr_json["data"]["conversation_id"], "conv_home");
        assert_eq!(vr_json["data"]["is_handed_off"], false);
    }

    #[tokio::test]
    async fn runtime_stale_wechat_specialist_cannot_terminate_active_telegram_handoff() {
        let (state, pool, _sent, _tmp) = build_test_router_state_with_pool().await;
        let owner = state.user_repo.create_user("owner_p1_multi", "hash_p1m").await.unwrap();
        seed_test_conversation(&pool, &owner.id, "conv_home_wx").await;
        seed_test_conversation(&pool, &owner.id, "conv_home_tg").await;
        seed_test_conversation(&pool, &owner.id, "conv_news_stale").await;
        seed_test_conversation(&pool, &owner.id, "conv_ops_active").await;

        for (au_id, plat_uid, plat) in [("au_wx", "wx_u", "weixin"), ("au_tg", "tg_u", "telegram")] {
            state
                .repo
                .create_user(
                    &owner.id,
                    &aionui_db::models::AssistantUserRow {
                        id: au_id.into(),
                        owner_user_id: owner.id.clone(),
                        platform_user_id: plat_uid.into(),
                        platform_type: plat.into(),
                        display_name: None,
                        authorized_at: 100,
                        last_active: None,
                        session_id: None,
                    },
                )
                .await
                .unwrap();
        }

        // WeChat is already back at home; Telegram is actively handed off to conv_ops_active (newer).
        state
            .repo
            .get_or_create_session(
                &owner.id,
                "au_wx",
                "wx_chat",
                &aionui_db::models::AssistantSessionRow {
                    id: "sess_wx".into(),
                    user_id: "au_wx".into(),
                    agent_type: "acp".into(),
                    conversation_id: Some("conv_home_wx".into()),
                    workspace: None,
                    chat_id: Some("wx_chat".into()),
                    created_at: 100,
                    last_activity: 200,
                    home_conversation_id: Some("conv_home_wx".into()),
                    idle_return_secs: None,
                    handoff_updated_at: Some(150),
                },
            )
            .await
            .unwrap();
        state
            .repo
            .get_or_create_session(
                &owner.id,
                "au_tg",
                "tg_chat",
                &aionui_db::models::AssistantSessionRow {
                    id: "sess_tg".into(),
                    user_id: "au_tg".into(),
                    agent_type: "acp".into(),
                    conversation_id: Some("conv_ops_active".into()),
                    workspace: None,
                    chat_id: Some("tg_chat".into()),
                    created_at: 100,
                    last_activity: 9999,
                    home_conversation_id: Some("conv_home_tg".into()),
                    idle_return_secs: Some(600),
                    handoff_updated_at: Some(9000),
                },
            )
            .await
            .unwrap();

        let stale_token = state
            .runtime_token_service
            .issue(
                &owner.id,
                "conv_news_stale",
                TEAM_RUNTIME_TOKEN_SESSION_GENERATION,
                [RuntimeTokenScope::ConversationHelper],
            )
            .token;

        let resp = call_runtime_route(
            state.clone(),
            "POST",
            "/api/runtime/channel/return",
            Some(&owner.id),
            Some("conv_news_stale"),
            Some(&stale_token),
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CONFLICT);

        // Telegram active handoff MUST remain untouched.
        let tg = state.repo.get_session(&owner.id, "sess_tg").await.unwrap().unwrap();
        assert_eq!(tg.conversation_id.as_deref(), Some("conv_ops_active"));
    }

    #[tokio::test]
    async fn runtime_channel_send_refreshes_last_activity_only_for_bound_conversation() {
        let (state, pool, _sent, _tmp) = build_test_router_state_with_pool().await;
        let owner = state.user_repo.create_user("owner_act", "hash_act").await.unwrap();
        seed_test_conversation(&pool, &owner.id, "conv_home").await;
        seed_test_conversation(&pool, &owner.id, "conv_spec").await;
        seed_test_conversation(&pool, &owner.id, "conv_cron").await;

        state
            .manager
            .enable_plugin(
                &owner.id,
                "weixin",
                &serde_json::json!({ "credentials": { "botToken": "t", "accountId": "a" } }),
                state.plugin_factory.as_ref(),
            )
            .await
            .unwrap();

        state
            .repo
            .create_user(
                &owner.id,
                &aionui_db::models::AssistantUserRow {
                    id: "au_wx".into(),
                    owner_user_id: owner.id.clone(),
                    platform_user_id: "wx_act".into(),
                    platform_type: "weixin".into(),
                    display_name: None,
                    authorized_at: 100,
                    last_active: None,
                    session_id: None,
                },
            )
            .await
            .unwrap();
        state
            .repo
            .get_or_create_session(
                &owner.id,
                "au_wx",
                "chat_act@im.wechat",
                &aionui_db::models::AssistantSessionRow {
                    id: "sess_act".into(),
                    user_id: "au_wx".into(),
                    agent_type: "acp".into(),
                    conversation_id: Some("conv_spec".into()),
                    workspace: None,
                    chat_id: Some("chat_act@im.wechat".into()),
                    created_at: 100,
                    last_activity: 100,
                    home_conversation_id: Some("conv_home".into()),
                    idle_return_secs: Some(300),
                    handoff_updated_at: Some(100),
                },
            )
            .await
            .unwrap();

        let cron_token = state
            .runtime_token_service
            .issue(
                &owner.id,
                "conv_cron",
                TEAM_RUNTIME_TOKEN_SESSION_GENERATION,
                [RuntimeTokenScope::ConversationHelper],
            )
            .token;
        let spec_token = state
            .runtime_token_service
            .issue(
                &owner.id,
                "conv_spec",
                TEAM_RUNTIME_TOKEN_SESSION_GENERATION,
                [RuntimeTokenScope::ConversationHelper],
            )
            .token;

        // 1. Unrelated background/cron conversation sends a WeChat notification -> MUST NOT refresh sess_act.last_activity.
        let r1 = call_runtime_channel_send(
            state.clone(),
            Some(&owner.id),
            Some("conv_cron"),
            Some(&cron_token),
            serde_json::json!({
                "platform": "weixin",
                "to": "current",
                "chat_id": "chat_act@im.wechat",
                "text": "morning digest"
            }),
        )
        .await;
        assert_eq!(r1.status(), StatusCode::OK);
        let s1 = state.repo.get_session(&owner.id, "sess_act").await.unwrap().unwrap();
        assert_eq!(s1.last_activity, 100);

        // 2. Bound specialist conv_spec sends its reply -> MUST refresh sess_act.last_activity.
        let r2 = call_runtime_channel_send(
            state.clone(),
            Some(&owner.id),
            Some("conv_spec"),
            Some(&spec_token),
            serde_json::json!({
                "platform": "weixin",
                "to": "current",
                "chat_id": "chat_act@im.wechat",
                "text": "specialist done"
            }),
        )
        .await;
        assert_eq!(r2.status(), StatusCode::OK);
        let s2 = state.repo.get_session(&owner.id, "sess_act").await.unwrap().unwrap();
        assert!(s2.last_activity > 100);
    }

    #[tokio::test]
    async fn handoff_and_return_routes_detach_stale_relays_except_self_caller() {
        let (state, pool, _sent, _tmp) = build_test_router_state_with_pool().await;
        let owner = state.user_repo.create_user("relay_owner", "hash").await.unwrap();
        for cid in ["conv_home", "conv_spec_1", "conv_spec_2"] {
            seed_test_conversation(&pool, &owner.id, cid).await;
        }
        state
            .repo
            .create_user(
                &owner.id,
                &aionui_db::models::AssistantUserRow {
                    id: "au_wx_r".into(),
                    owner_user_id: owner.id.clone(),
                    platform_user_id: "wx_r".into(),
                    platform_type: "weixin".into(),
                    display_name: None,
                    authorized_at: 100,
                    last_active: None,
                    session_id: None,
                },
            )
            .await
            .unwrap();
        state
            .repo
            .get_or_create_session(
                &owner.id,
                "au_wx_r",
                "chat_r@im.wechat",
                &aionui_db::models::AssistantSessionRow {
                    id: "sess_r".into(),
                    user_id: "au_wx_r".into(),
                    agent_type: "acp".into(),
                    conversation_id: Some("conv_home".into()),
                    workspace: None,
                    chat_id: Some("chat_r@im.wechat".into()),
                    created_at: 100,
                    last_activity: 100,
                    home_conversation_id: Some("conv_home".into()),
                    idle_return_secs: None,
                    handoff_updated_at: None,
                },
            )
            .await
            .unwrap();

        // 1. Self-initiated handoff (`conv_home` hands off to `conv_spec_1`) MUST NOT
        //    detach `conv_home`'s own active relay so its closing message can finish.
        let (_home_guard, home_cancel_rx) = state.active_relays.try_acquire("conv_home").unwrap();
        handoff_channel_inner(
            &state,
            &owner.id,
            Some("conv_home"),
            ChannelHandoffRequest {
                to: "conv_spec_1".into(),
                platform: Some("weixin".into()),
                chat_id: Some("chat_r@im.wechat".into()),
                idle_return_secs: Some(300),
            },
        )
        .await
        .unwrap();
        assert!(!*home_cancel_rx.borrow());
        assert!(state.active_relays.contains("conv_home"));
        drop(_home_guard);

        // 2. Home assistant switching from `conv_spec_1` to `conv_spec_2` MUST detach `conv_spec_1`.
        let (_spec1_guard, spec1_cancel_rx) = state.active_relays.try_acquire("conv_spec_1").unwrap();
        handoff_channel_inner(
            &state,
            &owner.id,
            Some("conv_home"),
            ChannelHandoffRequest {
                to: "conv_spec_2".into(),
                platform: Some("weixin".into()),
                chat_id: Some("chat_r@im.wechat".into()),
                idle_return_secs: Some(300),
            },
        )
        .await
        .unwrap();
        assert!(*spec1_cancel_rx.borrow());
        assert!(!state.active_relays.contains("conv_spec_1"));

        // 3. User/admin API return (`caller_conversation_id == None`) MUST detach `conv_spec_2`.
        let (_spec2_guard, spec2_cancel_rx) = state.active_relays.try_acquire("conv_spec_2").unwrap();
        return_channel_inner(
            &state,
            &owner.id,
            None,
            ChannelReturnRequest {
                platform: Some("weixin".into()),
                chat_id: Some("chat_r@im.wechat".into()),
            },
        )
        .await
        .unwrap();
        assert!(*spec2_cancel_rx.borrow());
        assert!(!state.active_relays.contains("conv_spec_2"));
    }
}
