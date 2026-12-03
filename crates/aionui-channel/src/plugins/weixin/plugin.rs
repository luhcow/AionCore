use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use dashmap::DashMap;
use reqwest::Client;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::constants::{WEIXIN_MAX_BACKOFF, WEIXIN_POLL_TIMEOUT};
use crate::error::ChannelError;
use crate::plugin::{ChannelPlugin, PluginCallbacks};
use crate::types::{
    BotInfo, MessageContentType, PluginConfig, PluginStatus, PluginType, UnifiedAttachment, UnifiedIncomingMessage,
    UnifiedMessageContent, UnifiedOutgoingMessage, UnifiedUser,
};

use super::api::WeixinApi;
use super::cdn::{
    DEFAULT_CDN_BASE_URL, MAX_WEIXIN_MEDIA_BYTES, aes_ecb_padded_size, build_cdn_client, build_cdn_upload_url,
    detect_image_mime, download_and_decrypt_cdn, download_plain_cdn, format_aes_key_for_api, image_ext_for_mime,
    is_weixin_cdn_host, md5_hex, upload_buffer_to_cdn,
};
use super::types::{
    GetUploadUrlRequest, ITEM_TYPE_FILE, ITEM_TYPE_IMAGE, ITEM_TYPE_TEXT, ITEM_TYPE_VOICE, SendCdnMedia,
    TYPING_STATUS_START, TYPING_STATUS_STOP, UPLOAD_MEDIA_FILE, UPLOAD_MEDIA_IMAGE, WeixinRawItem, WeixinRawMessage,
};

/// Default base URL for the iLink Bot API.
const DEFAULT_BASE_URL: &str = "https://ilinkai.weixin.qq.com";
const TYPING_TICKET_TTL: Duration = Duration::from_secs(10 * 60);
const DEFAULT_MEDIA_PROMPT: &str = "请查看我发送的图片/文件";
const MEDIA_FAILED_FALLBACK: &str = "[收到媒体消息：CDN 下载或解密失败，请稍后重试或改用文字说明。]";
const MAX_OUTBOUND_MEDIA_BYTES: u64 = 20 * 1024 * 1024;

pub(crate) const CONFIG_EXTRA_DATA_DIR: &str = "_aion_data_dir";
pub(crate) const CONFIG_EXTRA_OWNER_USER_ID: &str = "_aion_owner_user_id";

#[derive(Debug, Clone)]
struct TypingTicketEntry {
    ticket: String,
    fetched_at: Instant,
}

/// Atomic file persistence for WeChat `context_tokens.json` and `sync_buf.txt`
/// scoped per `(owner_user_id, account_id)`.
#[derive(Debug)]
struct WeixinStateStore {
    state_dir: Option<PathBuf>,
    tokens_lock: std::sync::Mutex<()>,
    sync_buf_lock: std::sync::Mutex<()>,
}

impl WeixinStateStore {
    fn new(state_dir: Option<PathBuf>) -> Self {
        Self {
            state_dir,
            tokens_lock: std::sync::Mutex::new(()),
            sync_buf_lock: std::sync::Mutex::new(()),
        }
    }

    fn context_tokens_path(&self) -> Option<PathBuf> {
        self.state_dir.as_ref().map(|d| d.join("context_tokens.json"))
    }

    fn sync_buf_path(&self) -> Option<PathBuf> {
        self.state_dir.as_ref().map(|d| d.join("sync_buf.txt"))
    }

    fn load_context_tokens(&self, target: &DashMap<String, String>) {
        let Some(path) = self.context_tokens_path() else {
            return;
        };
        let Ok(bytes) = std::fs::read(&path) else {
            return;
        };
        match serde_json::from_slice::<HashMap<String, String>>(&bytes) {
            Ok(map) => {
                for (peer, tok) in map {
                    if !peer.is_empty() && !tok.is_empty() {
                        target.insert(peer, tok);
                    }
                }
            }
            Err(e) => {
                warn!(path = %path.display(), error = %e, "weixin: failed to parse context_tokens.json");
            }
        }
    }

    fn persist_context_tokens(&self, source: &DashMap<String, String>) {
        let Some(path) = self.context_tokens_path() else {
            return;
        };
        let _guard = self.tokens_lock.lock().unwrap_or_else(|e| e.into_inner());
        let snapshot: HashMap<String, String> = source
            .iter()
            .map(|entry| (entry.key().clone(), entry.value().clone()))
            .collect();
        match serde_json::to_vec_pretty(&snapshot) {
            Ok(bytes) => {
                if let Err(e) = atomic_write_private(&path, &bytes) {
                    warn!(path = %path.display(), error = %e, "weixin: failed to persist context_tokens.json");
                }
            }
            Err(e) => {
                warn!(error = %e, "weixin: failed to serialize context_tokens");
            }
        }
    }

    fn load_sync_buf(&self) -> String {
        let Some(path) = self.sync_buf_path() else {
            return String::new();
        };
        std::fs::read_to_string(&path).unwrap_or_default()
    }

    fn persist_sync_buf(&self, buf: &str) {
        let Some(path) = self.sync_buf_path() else {
            return;
        };
        let _guard = self.sync_buf_lock.lock().unwrap_or_else(|e| e.into_inner());
        if let Err(e) = atomic_write_private(&path, buf.as_bytes()) {
            warn!(path = %path.display(), error = %e, "weixin: failed to persist sync_buf.txt");
        }
    }
}

pub(crate) fn sanitize_path_segment(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return "default".to_owned();
    }
    let sanitized: String = trimmed
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if sanitized.is_empty() {
        "default".to_owned()
    } else {
        sanitized
    }
}

/// Atomically writes `data` to `path` with `0600` permissions (temp file in the same
/// directory + sync + rename).
pub(crate) fn atomic_write_private(path: &Path, data: &[u8]) -> std::io::Result<()> {
    use std::io::Write;

    let parent = path
        .parent()
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "target path has no parent directory"))?;
    std::fs::create_dir_all(parent)?;

    let mut rand_bytes = [0u8; 8];
    let _ = getrandom::getrandom(&mut rand_bytes);
    let rand_hex: String = rand_bytes.iter().map(|b| format!("{b:02x}")).collect();
    let file_name = path.file_name().and_then(|n| n.to_str()).unwrap_or("state");
    let tmp_path = parent.join(format!(".{file_name}.{}.{rand_hex}.tmp", std::process::id()));

    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }

    let write_res = (|| -> std::io::Result<()> {
        let mut file = opts.open(&tmp_path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = file.set_permissions(std::fs::Permissions::from_mode(0o600));
        }
        file.write_all(data)?;
        file.sync_all()?;
        Ok(())
    })();

    if let Err(e) = write_res {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(e);
    }

    if let Err(e) = std::fs::rename(&tmp_path, path) {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(e);
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    }

    Ok(())
}

/// WeChat (iLink Bot) platform plugin.
///
/// Connects via long-polling (buffer-based `getupdates`), handles text, voice,
/// image, and file messages via iLink CDN AES-128-ECB encryption, persists
/// `context_tokens` and `sync_buf`, and supports typing indicators.
/// Does not support editing messages (WeChat limitation); `edit_message` sends
/// a new reply instead.
pub struct WeixinPlugin {
    status: PluginStatus,
    bot_info: Option<BotInfo>,
    last_error: Option<String>,
    api: Option<Arc<WeixinApi>>,
    http_client: Option<Client>,
    cdn_client: Option<Client>,
    cdn_base_url: String,
    state_dir_override: Option<PathBuf>,
    media_dir_override: Option<PathBuf>,
    poll_handle: Option<JoinHandle<()>>,
    shutdown_tx: Option<watch::Sender<bool>>,
    context_tokens: Arc<DashMap<String, String>>,
    typing_tickets: Arc<DashMap<String, TypingTicketEntry>>,
}

impl Default for WeixinPlugin {
    fn default() -> Self {
        Self {
            status: PluginStatus::Created,
            bot_info: None,
            last_error: None,
            api: None,
            http_client: None,
            cdn_client: None,
            cdn_base_url: DEFAULT_CDN_BASE_URL.to_owned(),
            state_dir_override: None,
            media_dir_override: None,
            poll_handle: None,
            shutdown_tx: None,
            context_tokens: Arc::new(DashMap::new()),
            typing_tickets: Arc::new(DashMap::new()),
        }
    }
}

impl WeixinPlugin {
    pub fn new() -> Self {
        Self::default()
    }

    /// Override the state persistence directory (mainly for tests).
    pub fn with_state_dir(mut self, dir: PathBuf) -> Self {
        self.state_dir_override = Some(dir);
        self
    }

    /// Override the inbound media download directory (mainly for tests).
    pub fn with_media_dir(mut self, dir: PathBuf) -> Self {
        self.media_dir_override = Some(dir);
        self
    }

    /// Reads a cached `context_token` for `peer_id`, if any.
    pub fn get_context_token(&self, peer_id: &str) -> Option<String> {
        self.context_tokens.get(peer_id).map(|v| v.clone())
    }

    async fn upload_local_media(
        &self,
        api: &WeixinApi,
        to_user_id: &str,
        local_path: &str,
        media_type: i32,
    ) -> Result<(SendCdnMedia, usize, usize), ChannelError> {
        let meta = tokio::fs::metadata(local_path)
            .await
            .map_err(|e| ChannelError::InvalidConfig(format!("Cannot access media file '{local_path}': {e}")))?;
        if !meta.is_file() {
            return Err(ChannelError::InvalidConfig(format!(
                "Media path is not a regular file: '{local_path}'"
            )));
        }
        if meta.len() == 0 {
            return Err(ChannelError::InvalidConfig(format!(
                "Media file is empty: '{local_path}'"
            )));
        }
        if meta.len() > MAX_OUTBOUND_MEDIA_BYTES {
            return Err(ChannelError::InvalidConfig(format!(
                "Media file exceeds 20MB limit ({} bytes): '{local_path}'",
                meta.len()
            )));
        }

        let plaintext = tokio::fs::read(local_path)
            .await
            .map_err(|e| ChannelError::MessageSendFailed(format!("Failed to read media file '{local_path}': {e}")))?;

        let raw_size = plaintext.len();
        let cipher_size = aes_ecb_padded_size(raw_size);

        let mut aes_key = [0u8; 16];
        getrandom::getrandom(&mut aes_key).map_err(|e| ChannelError::EncryptionFailed(format!("RNG failure: {e}")))?;
        let mut filekey_bytes = [0u8; 16];
        getrandom::getrandom(&mut filekey_bytes)
            .map_err(|e| ChannelError::EncryptionFailed(format!("RNG failure: {e}")))?;
        let filekey = hex::encode(filekey_bytes);

        let req = GetUploadUrlRequest {
            filekey: filekey.clone(),
            media_type,
            to_user_id: to_user_id.to_owned(),
            rawsize: raw_size,
            rawfilemd5: md5_hex(&plaintext),
            filesize: cipher_size,
            no_need_thumb: true,
            aeskey: hex::encode(aes_key),
            base_info: serde_json::json!({}),
        };

        let resp = api.get_upload_url(&req).await?;

        let cdn_client = self
            .cdn_client
            .as_ref()
            .ok_or_else(|| ChannelError::PlatformApi("CDN client not initialized".into()))?;
        let api_client = self.http_client.as_ref().unwrap_or(cdn_client);

        let (upload_url, upload_client) =
            if let Some(full_url) = resp.upload_full_url.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                let client = if is_weixin_cdn_host(full_url) {
                    cdn_client
                } else {
                    api_client
                };
                (full_url.to_owned(), client)
            } else if let Some(upload_param) = resp.upload_param.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                let url = build_cdn_upload_url(&self.cdn_base_url, upload_param, &filekey)?;
                (url, cdn_client)
            } else {
                return Err(ChannelError::PlatformApi(
                    "getuploadurl response missing both upload_full_url and upload_param".into(),
                ));
            };

        let download_param = upload_buffer_to_cdn(upload_client, &upload_url, &plaintext, &aes_key).await?;

        Ok((
            SendCdnMedia {
                encrypt_query_param: download_param,
                aes_key: format_aes_key_for_api(&aes_key),
                encrypt_type: 1,
            },
            cipher_size,
            raw_size,
        ))
    }

    async fn get_or_fetch_typing_ticket(
        &self,
        api: &WeixinApi,
        peer_id: &str,
        fetch_if_missing: bool,
    ) -> Option<String> {
        if let Some(entry) = self.typing_tickets.get(peer_id)
            && entry.fetched_at.elapsed() < TYPING_TICKET_TTL
        {
            return Some(entry.ticket.clone());
        }

        if !fetch_if_missing {
            return None;
        }

        let context_token = self.context_tokens.get(peer_id).map(|v| v.clone());
        match api.get_config(peer_id, context_token.as_deref()).await {
            Ok(resp) => {
                let ticket = resp.typing_ticket.unwrap_or_default().trim().to_owned();
                if ticket.is_empty() {
                    return None;
                }
                self.typing_tickets.insert(
                    peer_id.to_owned(),
                    TypingTicketEntry {
                        ticket: ticket.clone(),
                        fetched_at: Instant::now(),
                    },
                );
                Some(ticket)
            }
            Err(e) => {
                debug!(peer_id, error = %e, "weixin: getconfig for typing ticket failed");
                None
            }
        }
    }

    async fn send_message_with_token(
        &self,
        api: &WeixinApi,
        chat_id: &str,
        message: &UnifiedOutgoingMessage,
        context_token: &str,
    ) -> Result<String, ChannelError> {
        if let Some(ref image_path) = message.image_url
            && !image_path.trim().is_empty()
        {
            let (media, cipher_size, _raw_size) = self
                .upload_local_media(api, chat_id, image_path.trim(), UPLOAD_MEDIA_IMAGE)
                .await?;
            api.send_image_message(chat_id, media, cipher_size, Some(context_token))
                .await?;
        }

        if let Some(ref file_path) = message.file_url
            && !file_path.trim().is_empty()
        {
            let trimmed_path = file_path.trim();
            let file_name = message
                .file_name
                .as_deref()
                .map(str::trim)
                .filter(|n| !n.is_empty())
                .map(String::from)
                .unwrap_or_else(|| {
                    Path::new(trimmed_path)
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("file.bin")
                        .to_owned()
                });
            let (media, _cipher_size, raw_size) = self
                .upload_local_media(api, chat_id, trimmed_path, UPLOAD_MEDIA_FILE)
                .await?;
            api.send_file_message(chat_id, media, file_name, raw_size, Some(context_token))
                .await?;
        }

        let text = message.text.as_deref().unwrap_or("");
        let has_media = message.image_url.as_deref().is_some_and(|s| !s.trim().is_empty())
            || message.file_url.as_deref().is_some_and(|s| !s.trim().is_empty());

        if !text.is_empty() || !has_media {
            api.send_message(chat_id, text, Some(context_token)).await?;
        }

        Ok(String::new())
    }
}

#[async_trait::async_trait]
impl ChannelPlugin for WeixinPlugin {
    async fn initialize(&mut self, config: PluginConfig, callbacks: PluginCallbacks) -> Result<(), ChannelError> {
        self.status = PluginStatus::Initializing;

        let bot_token = config
            .credentials
            .bot_token
            .as_deref()
            .filter(|t| !t.is_empty())
            .ok_or_else(|| {
                self.status = PluginStatus::Error;
                self.last_error = Some("Missing WeChat bot_token".into());
                ChannelError::InvalidConfig("Missing WeChat bot_token".into())
            })?;

        let account_id = config
            .credentials
            .account_id
            .as_deref()
            .filter(|a| !a.is_empty())
            .ok_or_else(|| {
                self.status = PluginStatus::Error;
                self.last_error = Some("Missing WeChat account_id".into());
                ChannelError::InvalidConfig("Missing WeChat account_id".into())
            })?;

        let base_url = config
            .credentials
            .extra
            .get("baseUrl")
            .and_then(|v| v.as_str())
            .unwrap_or(DEFAULT_BASE_URL);

        let cdn_base_url = config
            .credentials
            .extra
            .get("cdnBaseUrl")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(DEFAULT_CDN_BASE_URL)
            .trim_end_matches('/')
            .to_owned();
        self.cdn_base_url = cdn_base_url.clone();

        let owner_user_id = config
            .config
            .as_ref()
            .and_then(|c| c.extra.get(CONFIG_EXTRA_OWNER_USER_ID))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("default");
        let data_dir = config
            .config
            .as_ref()
            .and_then(|c| c.extra.get(CONFIG_EXTRA_DATA_DIR))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(PathBuf::from);

        let safe_owner = sanitize_path_segment(owner_user_id);
        let safe_account = sanitize_path_segment(account_id);

        let state_dir = self.state_dir_override.clone().or_else(|| {
            data_dir.as_ref().map(|d| {
                d.join("channel-state")
                    .join("weixin")
                    .join(&safe_owner)
                    .join(&safe_account)
            })
        });

        let media_dir = self.media_dir_override.clone().unwrap_or_else(|| {
            data_dir
                .as_ref()
                .map(|d| d.join("channel-media").join(&safe_owner))
                .unwrap_or_else(|| std::env::temp_dir().join("aionui-channel-media").join(&safe_owner))
        });

        let state_store = Arc::new(WeixinStateStore::new(state_dir));
        self.context_tokens.clear();
        state_store.load_context_tokens(&self.context_tokens);
        let initial_sync_buf = state_store.load_sync_buf();

        let http_client = Client::builder()
            .timeout(Duration::from_secs(WEIXIN_POLL_TIMEOUT.as_secs() + 10))
            .build()
            .map_err(|e| {
                self.status = PluginStatus::Error;
                self.last_error = Some(format!("HTTP client init failed: {e}"));
                ChannelError::ConnectionFailed(format!("HTTP client init failed: {e}"))
            })?;

        let cdn_client = build_cdn_client().inspect_err(|e| {
            self.status = PluginStatus::Error;
            self.last_error = Some(e.to_string());
        })?;

        let api = Arc::new(WeixinApi::new(http_client.clone(), base_url, bot_token));

        self.bot_info = Some(BotInfo {
            id: account_id.to_string(),
            username: None,
            display_name: format!("WeChat Bot ({account_id})"),
        });

        info!(
            account_id,
            restored_tokens = self.context_tokens.len(),
            has_sync_buf = !initial_sync_buf.is_empty(),
            "WeChat bot initialized"
        );

        self.api = Some(api);
        self.http_client = Some(http_client);
        self.cdn_client = Some(cdn_client.clone());

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        self.shutdown_tx = Some(shutdown_tx);

        let api_clone = Arc::clone(self.api.as_ref().expect("api just set"));
        let context_tokens = Arc::clone(&self.context_tokens);
        let typing_tickets = Arc::clone(&self.typing_tickets);
        self.poll_handle = Some(tokio::spawn(poll_loop(
            api_clone,
            cdn_client,
            cdn_base_url,
            media_dir,
            callbacks.message_tx,
            shutdown_rx,
            context_tokens,
            typing_tickets,
            state_store,
            initial_sync_buf,
        )));

        self.status = PluginStatus::Ready;
        Ok(())
    }

    async fn start(&mut self) -> Result<(), ChannelError> {
        self.status = PluginStatus::Starting;
        self.status = PluginStatus::Running;
        info!("WeChat plugin started");
        Ok(())
    }

    async fn stop(&mut self) -> Result<(), ChannelError> {
        self.status = PluginStatus::Stopping;

        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(true);
        }

        if let Some(handle) = self.poll_handle.take() {
            let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
        }

        self.api = None;
        self.http_client = None;
        self.cdn_client = None;
        self.context_tokens.clear();
        self.typing_tickets.clear();
        self.status = PluginStatus::Stopped;
        info!("WeChat plugin stopped");
        Ok(())
    }

    async fn send_message(&self, chat_id: &str, message: UnifiedOutgoingMessage) -> Result<String, ChannelError> {
        let api = self
            .api
            .as_ref()
            .ok_or_else(|| ChannelError::PlatformApi("Plugin not initialized".into()))?;

        let context_token = self
            .context_tokens
            .get(chat_id)
            .map(|v| v.clone())
            .filter(|t| !t.trim().is_empty())
            .ok_or_else(|| {
                ChannelError::MessageSendFailed(format!(
                    "WEIXIN_CONTEXT_TOKEN_EXPIRED: no cached context_token for chat '{chat_id}'"
                ))
            })?;

        let res = self
            .send_message_with_token(api, chat_id, &message, &context_token)
            .await;
        if let Err(ChannelError::MessageSendFailed(ref msg)) = res
            && msg.starts_with("WEIXIN_CONTEXT_TOKEN_EXPIRED")
        {
            self.context_tokens.remove(chat_id);
        }
        res
    }

    /// WeChat does not support editing messages.
    async fn edit_message(
        &self,
        chat_id: &str,
        _message_id: &str,
        message: UnifiedOutgoingMessage,
    ) -> Result<(), ChannelError> {
        let _ = self.send_message(chat_id, message).await?;
        Ok(())
    }

    async fn send_typing(&self, chat_id: &str, is_typing: bool) -> Result<(), ChannelError> {
        let Some(api) = self.api.as_ref() else {
            return Ok(());
        };
        let Some(ticket) = self.get_or_fetch_typing_ticket(api, chat_id, is_typing).await else {
            return Ok(());
        };
        let status = if is_typing {
            TYPING_STATUS_START
        } else {
            TYPING_STATUS_STOP
        };
        api.send_typing(chat_id, &ticket, status).await
    }

    fn active_user_count(&self) -> usize {
        0
    }

    fn bot_info(&self) -> Option<&BotInfo> {
        self.bot_info.as_ref()
    }

    fn plugin_type(&self) -> PluginType {
        PluginType::Weixin
    }

    fn status(&self) -> PluginStatus {
        self.status
    }

    fn last_error(&self) -> Option<&str> {
        self.last_error.as_deref()
    }
}

// ---------------------------------------------------------------------------
// Long-polling loop (buffer-based protocol)
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
async fn poll_loop(
    api: Arc<WeixinApi>,
    cdn_client: Client,
    cdn_base_url: String,
    media_dir: PathBuf,
    message_tx: tokio::sync::mpsc::Sender<UnifiedIncomingMessage>,
    mut shutdown_rx: watch::Receiver<bool>,
    context_tokens: Arc<DashMap<String, String>>,
    typing_tickets: Arc<DashMap<String, TypingTicketEntry>>,
    state_store: Arc<WeixinStateStore>,
    initial_buf: String,
) {
    let mut buf = initial_buf;
    let mut consecutive_failures: u32 = 0;

    loop {
        if *shutdown_rx.borrow() {
            debug!("WeChat poll loop received shutdown signal");
            break;
        }

        // Reduce each round to success or a failure reason. On success we also
        // advance the buffer and dispatch messages; on API error / transport
        // error we only record the reason.
        let outcome: Result<(), String> = match api.get_updates(&buf).await {
            Ok(resp) => {
                let is_api_error = resp.ret.unwrap_or(0) != 0 || resp.errcode.unwrap_or(0) != 0;
                if is_api_error {
                    Err(format!(
                        "getupdates API error ret={:?} errcode={:?}",
                        resp.ret, resp.errcode
                    ))
                } else {
                    for msg in resp.msgs.unwrap_or_default() {
                        handle_message(
                            &msg,
                            &message_tx,
                            &context_tokens,
                            &typing_tickets,
                            &api,
                            &cdn_client,
                            &cdn_base_url,
                            &media_dir,
                            &state_store,
                        )
                        .await;
                    }
                    if let Some(new_buf) = resp.get_updates_buf
                        && !new_buf.is_empty()
                        && new_buf != buf
                    {
                        buf = new_buf;
                        state_store.persist_sync_buf(&buf);
                    }
                    Ok(())
                }
            }
            Err(e) => Err(e.to_string()),
        };

        match outcome {
            Ok(()) => {
                if poll_log_action(consecutive_failures, true) == PollLogAction::Recovered {
                    info!(consecutive_failures, "WeChat poll recovered");
                }
                consecutive_failures = 0;
            }
            Err(reason) => {
                let action = poll_log_action(consecutive_failures, false);
                consecutive_failures += 1;
                let delay = backoff_delay(consecutive_failures);
                match action {
                    PollLogAction::StartedFailing => {
                        warn!(error = %reason, "WeChat poll started failing");
                    }
                    PollLogAction::StillFailing => {
                        debug!(
                            error = %reason,
                            consecutive_failures,
                            next_backoff_secs = delay.as_secs(),
                            "WeChat poll still failing"
                        );
                    }
                    // Silent / Recovered are not reachable on the failure branch.
                    _ => {}
                }
                tokio::select! {
                    _ = tokio::time::sleep(delay) => {}
                    _ = shutdown_rx.changed() => {
                        debug!("WeChat poll loop shutdown during backoff");
                        break;
                    }
                }
            }
        }
    }

    debug!("WeChat poll loop exited");
}

/// Exponential backoff delay for WeChat poll failures: `2^n` seconds,
/// capped at `WEIXIN_MAX_BACKOFF` (10 minutes). `saturating_pow` guards
/// against overflow on long failure streaks.
fn backoff_delay(consecutive_failures: u32) -> Duration {
    let secs = 2u64
        .saturating_pow(consecutive_failures)
        .min(WEIXIN_MAX_BACKOFF.as_secs());
    Duration::from_secs(secs)
}

/// What to log for a single WeChat poll outcome, decided from the failure
/// streak *before* this outcome is applied. Keeps the log-level policy in
/// one pure, testable place; the loop performs the actual logging.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PollLogAction {
    /// Success while healthy — log nothing.
    Silent,
    /// First failure after a healthy streak (0 -> 1) — log once at warn.
    StartedFailing,
    /// Repeated failure while already failing — log at debug only.
    StillFailing,
    /// First success after one or more failures — log once at info.
    Recovered,
}

fn poll_log_action(prev_failures: u32, succeeded: bool) -> PollLogAction {
    match (succeeded, prev_failures) {
        (true, 0) => PollLogAction::Silent,
        (true, _) => PollLogAction::Recovered,
        (false, 0) => PollLogAction::StartedFailing,
        (false, _) => PollLogAction::StillFailing,
    }
}

// ---------------------------------------------------------------------------
// Message handling
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
async fn handle_message(
    msg: &WeixinRawMessage,
    message_tx: &tokio::sync::mpsc::Sender<UnifiedIncomingMessage>,
    context_tokens: &DashMap<String, String>,
    typing_tickets: &Arc<DashMap<String, TypingTicketEntry>>,
    api: &Arc<WeixinApi>,
    cdn_client: &Client,
    cdn_base_url: &str,
    media_dir: &Path,
    state_store: &WeixinStateStore,
) {
    let from_user_id = match &msg.from_user_id {
        Some(id) if !id.is_empty() => id.clone(),
        _ => return,
    };

    // Store and persist context_token for reply / proactive push use
    if let Some(ctx) = &msg.context_token {
        let trimmed = ctx.trim();
        if !trimmed.is_empty() {
            let changed = context_tokens
                .get(&from_user_id)
                .map(|prev| prev.as_str() != trimmed)
                .unwrap_or(true);
            if changed {
                context_tokens.insert(from_user_id.clone(), trimmed.to_owned());
                state_store.persist_context_tokens(context_tokens);
            }
            refresh_typing_ticket_bg(
                Arc::clone(api),
                Arc::clone(typing_tickets),
                from_user_id.clone(),
                trimmed.to_owned(),
            );
        }
    }

    let items = msg.item_list.as_deref().unwrap_or_default();
    let (mut content_type, mut text, has_media) = extract_content(items);

    let msg_id_for_file = msg
        .msg_id
        .as_deref()
        .map(sanitize_path_segment)
        .filter(|s| s != "default")
        .unwrap_or_else(|| format!("{}", chrono_now()));

    let attachments = collect_inbound_media(items, cdn_client, cdn_base_url, media_dir, &msg_id_for_file).await;

    if text.trim().is_empty() {
        if !attachments.is_empty() {
            text = DEFAULT_MEDIA_PROMPT.to_owned();
            content_type = MessageContentType::Photo;
        } else if has_media {
            text = MEDIA_FAILED_FALLBACK.to_owned();
            content_type = MessageContentType::Text;
        } else {
            return;
        }
    }

    let display_name = if from_user_id.len() > 6 {
        from_user_id[from_user_id.len() - 6..].to_string()
    } else {
        from_user_id.clone()
    };

    let unified = UnifiedIncomingMessage {
        owner_user_id: None,
        id: msg.msg_id.clone().unwrap_or_default(),
        platform: PluginType::Weixin,
        chat_id: from_user_id.clone(),
        user: UnifiedUser {
            id: from_user_id,
            username: None,
            display_name,
            avatar_url: None,
        },
        content: UnifiedMessageContent {
            content_type,
            text,
            attachments: (!attachments.is_empty()).then_some(attachments),
        },
        timestamp: chrono_now(),
        reply_to_message_id: None,
        action: None,
        raw: None,
    };

    let _ = message_tx.send(unified).await;
}

fn refresh_typing_ticket_bg(
    api: Arc<WeixinApi>,
    typing_tickets: Arc<DashMap<String, TypingTicketEntry>>,
    peer_id: String,
    context_token: String,
) {
    if let Some(entry) = typing_tickets.get(&peer_id)
        && entry.fetched_at.elapsed() < TYPING_TICKET_TTL
    {
        return;
    }
    tokio::spawn(async move {
        if let Ok(Ok(resp)) =
            tokio::time::timeout(Duration::from_secs(10), api.get_config(&peer_id, Some(&context_token))).await
            && let Some(ticket) = resp.typing_ticket
        {
            let ticket = ticket.trim().to_owned();
            if !ticket.is_empty() {
                typing_tickets.insert(
                    peer_id,
                    TypingTicketEntry {
                        ticket,
                        fetched_at: Instant::now(),
                    },
                );
            }
        }
    });
}

async fn collect_inbound_media(
    items: &[WeixinRawItem],
    cdn_client: &Client,
    cdn_base_url: &str,
    media_dir: &Path,
    msg_id: &str,
) -> Vec<UnifiedAttachment> {
    let mut attachments = Vec::new();
    let mut seen_enc = HashSet::new();

    for (idx, item) in items.iter().enumerate() {
        match item.item_type {
            Some(ITEM_TYPE_IMAGE) => {
                let Some(ref img) = item.image_item else {
                    continue;
                };
                let Some(ref media) = img.media else {
                    continue;
                };
                let enc_param = media.encrypt_query_param.as_deref().unwrap_or("").trim();
                if enc_param.is_empty() || !seen_enc.insert(enc_param.to_owned()) {
                    continue;
                }

                let key_str = img
                    .aeskey
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .or_else(|| media.aes_key.as_deref().map(str::trim).filter(|s| !s.is_empty()));

                let bytes_res = if let Some(key) = key_str {
                    download_and_decrypt_cdn(cdn_client, cdn_base_url, enc_param, key, MAX_WEIXIN_MEDIA_BYTES).await
                } else {
                    download_plain_cdn(cdn_client, cdn_base_url, enc_param, MAX_WEIXIN_MEDIA_BYTES).await
                };

                let bytes = match bytes_res {
                    Ok(b) => b,
                    Err(e) => {
                        warn!(idx, error = %e, "weixin: inbound image CDN download/decrypt failed");
                        continue;
                    }
                };

                let mime = detect_image_mime(&bytes);
                let ext = image_ext_for_mime(mime);
                let file_name = format!("{msg_id}_{idx}.{ext}");
                let dest = media_dir.join(&file_name);
                if let Err(e) = save_media_file(&dest, &bytes).await {
                    warn!(path = %dest.display(), error = %e, "weixin: failed to save inbound image");
                    continue;
                }

                attachments.push(UnifiedAttachment {
                    file_id: None,
                    file_name: Some(file_name),
                    mime_type: Some(mime.to_owned()),
                    file_size: Some(bytes.len() as u64),
                    url: Some(dest.to_string_lossy().into_owned()),
                });
            }
            Some(ITEM_TYPE_FILE) => {
                let Some(ref file_item) = item.file_item else {
                    continue;
                };
                let Some(ref media) = file_item.media else {
                    continue;
                };
                let enc_param = media.encrypt_query_param.as_deref().unwrap_or("").trim();
                let key_str = media.aes_key.as_deref().unwrap_or("").trim();
                if enc_param.is_empty() || key_str.is_empty() || !seen_enc.insert(enc_param.to_owned()) {
                    continue;
                }

                let bytes = match download_and_decrypt_cdn(
                    cdn_client,
                    cdn_base_url,
                    enc_param,
                    key_str,
                    MAX_WEIXIN_MEDIA_BYTES,
                )
                .await
                {
                    Ok(b) => b,
                    Err(e) => {
                        warn!(idx, error = %e, "weixin: inbound file CDN download/decrypt failed");
                        continue;
                    }
                };

                let orig_name = file_item
                    .file_name
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("attachment.bin");
                let ext = Path::new(orig_name)
                    .extension()
                    .and_then(|e| e.to_str())
                    .map(sanitize_path_segment)
                    .filter(|e| !e.is_empty() && e != "default")
                    .unwrap_or_else(|| "bin".to_owned());
                let saved_name = format!("{msg_id}_{idx}.{ext}");
                let dest = media_dir.join(&saved_name);
                if let Err(e) = save_media_file(&dest, &bytes).await {
                    warn!(path = %dest.display(), error = %e, "weixin: failed to save inbound file");
                    continue;
                }

                let mime = mime_guess::from_path(orig_name)
                    .first_or_octet_stream()
                    .essence_str()
                    .to_owned();

                attachments.push(UnifiedAttachment {
                    file_id: None,
                    file_name: Some(orig_name.to_owned()),
                    mime_type: Some(mime),
                    file_size: Some(bytes.len() as u64),
                    url: Some(dest.to_string_lossy().into_owned()),
                });
            }
            _ => {}
        }
    }

    attachments
}

async fn save_media_file(dest: &Path, bytes: &[u8]) -> std::io::Result<()> {
    if let Some(parent) = dest.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }
    tokio::fs::write(dest, bytes).await
}

/// Extract text content from item_list.
///
/// Returns (content_type, combined_text, has_media_items).
fn extract_content(items: &[WeixinRawItem]) -> (MessageContentType, String, bool) {
    let mut text_parts: Vec<&str> = Vec::new();
    let mut has_media = false;

    for item in items {
        match item.item_type {
            Some(ITEM_TYPE_TEXT) => {
                if let Some(ref ti) = item.text_item
                    && let Some(ref t) = ti.text
                {
                    let trimmed = t.trim();
                    if !trimmed.is_empty() {
                        text_parts.push(trimmed);
                    }
                }
            }
            Some(ITEM_TYPE_VOICE) => {
                if let Some(ref vi) = item.voice_item
                    && let Some(ref t) = vi.text
                {
                    let trimmed = t.trim();
                    if !trimmed.is_empty() {
                        text_parts.push(trimmed);
                    }
                }
            }
            Some(ITEM_TYPE_IMAGE) | Some(ITEM_TYPE_FILE) => {
                has_media = true;
            }
            _ => {}
        }
    }

    let text = text_parts.join("\n\n");

    let content_type = if text.starts_with('/') {
        MessageContentType::Command
    } else {
        MessageContentType::Text
    };

    (content_type, text, has_media)
}

fn chrono_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::super::cdn;
    use super::*;
    use crate::types::{PluginConfigOptions, PluginCredentials};
    use wiremock::matchers::{method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    // -- backoff_delay ---------------------------------------------------------

    #[test]
    fn backoff_delay_exponential_curve() {
        assert_eq!(backoff_delay(1), Duration::from_secs(2));
        assert_eq!(backoff_delay(2), Duration::from_secs(4));
        assert_eq!(backoff_delay(3), Duration::from_secs(8));
        assert_eq!(backoff_delay(4), Duration::from_secs(16));
        assert_eq!(backoff_delay(5), Duration::from_secs(32));
        assert_eq!(backoff_delay(9), Duration::from_secs(512));
    }

    #[test]
    fn backoff_delay_caps_at_ten_minutes() {
        assert_eq!(backoff_delay(10), Duration::from_secs(600));
        assert_eq!(backoff_delay(20), Duration::from_secs(600));
        // Must not overflow on large counts.
        assert_eq!(backoff_delay(u32::MAX), Duration::from_secs(600));
    }

    // -- poll_log_action -------------------------------------------------------

    #[test]
    fn log_action_silent_when_healthy_success() {
        assert_eq!(poll_log_action(0, true), PollLogAction::Silent);
    }

    #[test]
    fn log_action_started_failing_on_first_failure() {
        assert_eq!(poll_log_action(0, false), PollLogAction::StartedFailing);
    }

    #[test]
    fn log_action_still_failing_on_repeat_failure() {
        assert_eq!(poll_log_action(1, false), PollLogAction::StillFailing);
        assert_eq!(poll_log_action(9, false), PollLogAction::StillFailing);
    }

    #[test]
    fn log_action_recovered_after_failures() {
        assert_eq!(poll_log_action(1, true), PollLogAction::Recovered);
        assert_eq!(poll_log_action(5, true), PollLogAction::Recovered);
    }

    // -- extract_content -------------------------------------------------------

    #[test]
    fn extract_text_only() {
        let items = vec![make_text_item("Hello world")];
        let (ct, text, has_media) = extract_content(&items);
        assert_eq!(ct, MessageContentType::Text);
        assert_eq!(text, "Hello world");
        assert!(!has_media);
    }

    #[test]
    fn extract_command() {
        let items = vec![make_text_item("/start")];
        let (ct, text, _) = extract_content(&items);
        assert_eq!(ct, MessageContentType::Command);
        assert_eq!(text, "/start");
    }

    #[test]
    fn extract_voice_text() {
        let items = vec![WeixinRawItem {
            item_type: Some(ITEM_TYPE_VOICE),
            voice_item: Some(super::super::types::VoiceItem {
                text: Some("transcribed text".into()),
                ..Default::default()
            }),
            ..Default::default()
        }];
        let (ct, text, _) = extract_content(&items);
        assert_eq!(ct, MessageContentType::Text);
        assert_eq!(text, "transcribed text");
    }

    #[test]
    fn extract_mixed_text_and_voice() {
        let items = vec![
            make_text_item("Hello"),
            WeixinRawItem {
                item_type: Some(ITEM_TYPE_VOICE),
                voice_item: Some(super::super::types::VoiceItem {
                    text: Some("voice part".into()),
                    ..Default::default()
                }),
                ..Default::default()
            },
        ];
        let (_, text, _) = extract_content(&items);
        assert_eq!(text, "Hello\n\nvoice part");
    }

    #[test]
    fn extract_media_items_detected() {
        let items = vec![WeixinRawItem {
            item_type: Some(2),
            image_item: Some(super::super::types::MediaItemData {
                media: Some(super::super::types::MediaEncryptInfo {
                    encrypt_query_param: Some("enc".into()),
                    aes_key: Some("key".into()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        }];
        let (_, text, has_media) = extract_content(&items);
        assert!(text.is_empty());
        assert!(has_media);
    }

    #[test]
    fn extract_empty_items() {
        let items: Vec<WeixinRawItem> = vec![];
        let (_, text, has_media) = extract_content(&items);
        assert!(text.is_empty());
        assert!(!has_media);
    }

    // -- WeixinPlugin constructor -----------------------------------------------

    #[test]
    fn new_plugin_initial_state() {
        let plugin = WeixinPlugin::new();
        assert_eq!(plugin.status(), PluginStatus::Created);
        assert!(plugin.bot_info().is_none());
        assert!(plugin.last_error().is_none());
        assert_eq!(plugin.plugin_type(), PluginType::Weixin);
        assert_eq!(plugin.active_user_count(), 0);
    }

    // -- initialize validation --------------------------------------------------

    #[tokio::test]
    async fn initialize_missing_bot_token_fails() {
        let mut plugin = WeixinPlugin::new();
        let config = make_config(None, Some("acc_1"));
        let callbacks = make_callbacks();
        let result = plugin.initialize(config, callbacks).await;
        assert!(result.is_err());
        assert_eq!(plugin.status(), PluginStatus::Error);
        assert_eq!(plugin.last_error(), Some("Missing WeChat bot_token"));
    }

    #[tokio::test]
    async fn initialize_missing_account_id_fails() {
        let mut plugin = WeixinPlugin::new();
        let config = make_config(Some("tok_1"), None);
        let callbacks = make_callbacks();
        let result = plugin.initialize(config, callbacks).await;
        assert!(result.is_err());
        assert_eq!(plugin.status(), PluginStatus::Error);
        assert_eq!(plugin.last_error(), Some("Missing WeChat account_id"));
    }

    #[tokio::test]
    async fn initialize_empty_bot_token_fails() {
        let mut plugin = WeixinPlugin::new();
        let config = make_config(Some(""), Some("acc_1"));
        let callbacks = make_callbacks();
        let result = plugin.initialize(config, callbacks).await;
        assert!(result.is_err());
        assert_eq!(plugin.status(), PluginStatus::Error);
    }

    // -- State persistence (context_tokens.json & sync_buf.txt) ----------------

    #[test]
    fn state_store_persists_tokens_and_sync_buf_with_0600_perms() {
        let tmp = tempfile::tempdir().unwrap();
        let store = WeixinStateStore::new(Some(tmp.path().to_path_buf()));

        let tokens = DashMap::new();
        tokens.insert("peer_a@im.wechat".to_owned(), "ctx_1".to_owned());
        tokens.insert("peer_b@im.wechat".to_owned(), "ctx_2".to_owned());
        store.persist_context_tokens(&tokens);
        store.persist_sync_buf("cursor_xyz_123");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let t_mode = std::fs::metadata(tmp.path().join("context_tokens.json"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            let s_mode = std::fs::metadata(tmp.path().join("sync_buf.txt"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(t_mode, 0o600);
            assert_eq!(s_mode, 0o600);
        }

        let reloaded = DashMap::new();
        store.load_context_tokens(&reloaded);
        assert_eq!(
            reloaded.get("peer_a@im.wechat").as_deref().map(String::as_str),
            Some("ctx_1")
        );
        assert_eq!(
            reloaded.get("peer_b@im.wechat").as_deref().map(String::as_str),
            Some("ctx_2")
        );
        assert_eq!(store.load_sync_buf(), "cursor_xyz_123");
    }

    #[tokio::test]
    async fn plugin_initialize_loads_persisted_context_tokens_after_restart() {
        let tmp = tempfile::tempdir().unwrap();
        let state_dir = tmp
            .path()
            .join("channel-state")
            .join("weixin")
            .join("owner_1")
            .join("acc_1");
        let store = WeixinStateStore::new(Some(state_dir));
        let tokens = DashMap::new();
        tokens.insert("wx_peer@im.wechat".to_owned(), "saved_ctx_tok".to_owned());
        store.persist_context_tokens(&tokens);
        store.persist_sync_buf("saved_buf_9");

        let mut cfg = make_config(Some("tok_1"), Some("acc_1"));
        let mut extra = HashMap::new();
        extra.insert(
            CONFIG_EXTRA_DATA_DIR.to_owned(),
            serde_json::Value::String(tmp.path().to_string_lossy().into_owned()),
        );
        extra.insert(
            CONFIG_EXTRA_OWNER_USER_ID.to_owned(),
            serde_json::Value::String("owner_1".to_owned()),
        );
        cfg.config = Some(PluginConfigOptions {
            mode: None,
            webhook_url: None,
            rate_limit: None,
            require_mention: None,
            extra,
        });

        let mut plugin = WeixinPlugin::new();
        plugin.initialize(cfg, make_callbacks()).await.unwrap();
        assert_eq!(
            plugin.get_context_token("wx_peer@im.wechat").as_deref(),
            Some("saved_ctx_tok")
        );
        plugin.stop().await.unwrap();
    }

    // -- Inbound & Outbound Media + Typing -------------------------------------

    #[tokio::test]
    async fn inbound_image_without_text_downloads_saves_and_sets_default_prompt() {
        let server = MockServer::start().await;
        let tmp = tempfile::tempdir().unwrap();
        let key: [u8; 16] = [0x22; 16];
        let png_bytes = b"\x89PNG\r\n\x1a\nfake_png_payload";
        let encrypted = cdn::encrypt_aes128_ecb_pkcs7(png_bytes, &key).unwrap();

        Mock::given(method("GET"))
            .and(path("/c2c/download"))
            .and(query_param("encrypted_query_param", "enc_img_1"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(encrypted))
            .mount(&server)
            .await;

        let raw_msg = WeixinRawMessage {
            from_user_id: Some("peer_1@im.wechat".into()),
            context_token: Some("ctx_99".into()),
            msg_id: Some("msg_42".into()),
            item_list: Some(vec![WeixinRawItem {
                item_type: Some(ITEM_TYPE_IMAGE),
                image_item: Some(super::super::types::MediaItemData {
                    media: Some(super::super::types::MediaEncryptInfo {
                        encrypt_query_param: Some("enc_img_1".into()),
                        aes_key: None,
                        encrypt_type: Some(1),
                    }),
                    aeskey: Some(hex::encode(key)),
                    ..Default::default()
                }),
                ..Default::default()
            }]),
        };

        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let context_tokens = DashMap::new();
        let typing_tickets = Arc::new(DashMap::new());
        let api = Arc::new(WeixinApi::new(Client::new(), &server.uri(), "tok_1"));
        let cdn_client = build_cdn_client().unwrap();
        let state_store = WeixinStateStore::new(Some(tmp.path().join("state")));
        let media_dir = tmp.path().join("media");

        handle_message(
            &raw_msg,
            &tx,
            &context_tokens,
            &typing_tickets,
            &api,
            &cdn_client,
            &format!("{}/c2c", server.uri()),
            &media_dir,
            &state_store,
        )
        .await;

        let incoming = rx.recv().await.unwrap();
        assert_eq!(incoming.content.text, DEFAULT_MEDIA_PROMPT);
        let atts = incoming.content.attachments.unwrap();
        assert_eq!(atts.len(), 1);
        assert_eq!(atts[0].mime_type.as_deref(), Some("image/png"));
        let saved_path = PathBuf::from(atts[0].url.as_ref().unwrap());
        assert!(saved_path.ends_with("msg_42_0.png"));
        assert_eq!(std::fs::read(&saved_path).unwrap(), png_bytes);
        assert_eq!(
            context_tokens.get("peer_1@im.wechat").as_deref().map(String::as_str),
            Some("ctx_99")
        );
    }

    #[tokio::test]
    async fn outbound_image_supports_upload_full_url_and_upload_param_fallback() {
        for use_full_url in [true, false] {
            let server = MockServer::start().await;
            let tmp = tempfile::tempdir().unwrap();
            let img_path = tmp.path().join("chart.png");
            std::fs::write(&img_path, b"\x89PNG\r\n\x1a\noutbound_bytes").unwrap();

            let upload_resp = if use_full_url {
                serde_json::json!({
                    "ret": 0,
                    "upload_full_url": format!("{}/custom-upload", server.uri())
                })
            } else {
                serde_json::json!({
                    "ret": 0,
                    "upload_param": "up_param_123"
                })
            };

            Mock::given(method("POST"))
                .and(path("/ilink/bot/getuploadurl"))
                .respond_with(ResponseTemplate::new(200).set_body_json(upload_resp))
                .mount(&server)
                .await;

            let expected_upload_path = if use_full_url { "/custom-upload" } else { "/c2c/upload" };
            Mock::given(method("POST"))
                .and(path(expected_upload_path))
                .respond_with(ResponseTemplate::new(200).insert_header("x-encrypted-param", "dl_param_out"))
                .mount(&server)
                .await;

            Mock::given(method("POST"))
                .and(path("/ilink/bot/sendmessage"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ret": 0})))
                .mount(&server)
                .await;

            let mut cfg = make_config(Some("tok_1"), Some("acc_1"));
            cfg.credentials
                .extra
                .insert("baseUrl".into(), serde_json::Value::String(server.uri()));
            cfg.credentials.extra.insert(
                "cdnBaseUrl".into(),
                serde_json::Value::String(format!("{}/c2c", server.uri())),
            );

            let mut plugin = WeixinPlugin::new();
            plugin.initialize(cfg, make_callbacks()).await.unwrap();
            plugin.start().await.unwrap();
            plugin
                .context_tokens
                .insert("peer_1@im.wechat".into(), "ctx_test".into());

            let msg = UnifiedOutgoingMessage {
                message_type: crate::types::OutgoingMessageType::Image,
                text: None,
                parse_mode: None,
                buttons: None,
                keyboard: None,
                image_url: Some(img_path.to_string_lossy().into_owned()),
                file_url: None,
                file_name: None,
                media_actions: None,
                reply_to_message_id: None,
                silent: None,
            };

            plugin.send_message("peer_1@im.wechat", msg).await.unwrap();
            plugin.stop().await.unwrap();
        }
    }

    #[tokio::test]
    async fn send_message_without_context_token_returns_explicit_expired_error() {
        let server = MockServer::start().await;
        let mut cfg = make_config(Some("tok_1"), Some("acc_1"));
        cfg.credentials
            .extra
            .insert("baseUrl".into(), serde_json::Value::String(server.uri()));

        let mut plugin = WeixinPlugin::new();
        plugin.initialize(cfg, make_callbacks()).await.unwrap();
        plugin.start().await.unwrap();

        let msg = UnifiedOutgoingMessage {
            message_type: crate::types::OutgoingMessageType::Text,
            text: Some("hello".into()),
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

        let err = plugin.send_message("peer_missing@im.wechat", msg).await.unwrap_err();
        assert!(
            matches!(err, ChannelError::MessageSendFailed(ref m) if m.starts_with("WEIXIN_CONTEXT_TOKEN_EXPIRED:")),
            "unexpected error: {err:?}"
        );
        plugin.stop().await.unwrap();
    }

    #[tokio::test]
    async fn send_message_ret_minus_two_returns_expired_error_and_evicts_cached_token() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/ilink/bot/sendmessage"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "ret": -2,
                "errcode": -2,
                "errmsg": "context token expired"
            })))
            .mount(&server)
            .await;

        let mut cfg = make_config(Some("tok_1"), Some("acc_1"));
        cfg.credentials
            .extra
            .insert("baseUrl".into(), serde_json::Value::String(server.uri()));

        let mut plugin = WeixinPlugin::new();
        plugin.initialize(cfg, make_callbacks()).await.unwrap();
        plugin.start().await.unwrap();
        plugin
            .context_tokens
            .insert("peer_1@im.wechat".into(), "ctx_stale".into());

        let msg = UnifiedOutgoingMessage {
            message_type: crate::types::OutgoingMessageType::Text,
            text: Some("hello".into()),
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

        let err = plugin.send_message("peer_1@im.wechat", msg).await.unwrap_err();
        assert!(
            matches!(err, ChannelError::MessageSendFailed(ref m) if m.starts_with("WEIXIN_CONTEXT_TOKEN_EXPIRED:")),
            "unexpected error: {err:?}"
        );
        assert!(plugin.get_context_token("peer_1@im.wechat").is_none());
        plugin.stop().await.unwrap();
    }

    #[tokio::test]
    async fn typing_indicator_fetches_config_and_sends_start_stop() {
        let server = MockServer::start().await;

        Mock::given(method("POST"))
            .and(path("/ilink/bot/getconfig"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "ret": 0,
                "typing_ticket": "ticket_xyz"
            })))
            .expect(1)
            .mount(&server)
            .await;

        Mock::given(method("POST"))
            .and(path("/ilink/bot/sendtyping"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"ret": 0})))
            .expect(2)
            .mount(&server)
            .await;

        let mut cfg = make_config(Some("tok_1"), Some("acc_1"));
        cfg.credentials
            .extra
            .insert("baseUrl".into(), serde_json::Value::String(server.uri()));

        let mut plugin = WeixinPlugin::new();
        plugin.initialize(cfg, make_callbacks()).await.unwrap();
        plugin.start().await.unwrap();

        plugin.send_typing("peer_1@im.wechat", true).await.unwrap();
        plugin.send_typing("peer_1@im.wechat", false).await.unwrap();
        plugin.stop().await.unwrap();
    }

    // -- Test helpers -----------------------------------------------------------

    fn make_text_item(text: &str) -> WeixinRawItem {
        WeixinRawItem {
            item_type: Some(ITEM_TYPE_TEXT),
            text_item: Some(super::super::types::TextItem {
                text: Some(text.into()),
            }),
            ..Default::default()
        }
    }

    fn make_config(bot_token: Option<&str>, account_id: Option<&str>) -> PluginConfig {
        PluginConfig {
            credentials: PluginCredentials {
                token: None,
                app_id: None,
                app_secret: None,
                encrypt_key: None,
                verification_token: None,
                client_id: None,
                client_secret: None,
                account_id: account_id.map(String::from),
                bot_token: bot_token.map(String::from),
                app_token: None,
                extra: HashMap::new(),
            },
            config: None,
        }
    }

    fn make_callbacks() -> PluginCallbacks {
        let (message_tx, _) = tokio::sync::mpsc::channel(16);
        let (confirm_tx, _) = tokio::sync::mpsc::channel(16);
        PluginCallbacks { message_tx, confirm_tx }
    }
}
