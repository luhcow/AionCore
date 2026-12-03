use std::time::Duration;

use base64::Engine;
use reqwest::Client;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tracing::{debug, warn};
use uuid::Uuid;

use crate::constants::{WEIXIN_API_TIMEOUT, WEIXIN_POLL_TIMEOUT};
use crate::error::ChannelError;

use super::types::{
    GetConfigRequest, GetConfigResponse, GetUpdatesRequest, GetUpdatesResponse, GetUploadUrlRequest,
    GetUploadUrlResponse, ILinkResponse, ITEM_TYPE_FILE, ITEM_TYPE_IMAGE, ITEM_TYPE_TEXT, QrCodeData, QrCodeStatusData,
    SendCdnMedia, SendFileItem, SendImageItem, SendMessageItem, SendMessageMsg, SendMessageRequest,
    SendMessageResponse, SendTextItem, SendTypingRequest,
};

/// HTTP client for the WeChat iLink Bot API.
pub(crate) struct WeixinApi {
    client: Client,
    base_url: String,
    bot_token: String,
    wechat_uin: String,
}

impl WeixinApi {
    pub fn new(client: Client, base_url: &str, bot_token: &str) -> Self {
        let base = base_url.trim_end_matches('/');

        let mut uin_bytes = [0u8; 4];
        getrandom::getrandom(&mut uin_bytes).expect("RNG failure");
        let wechat_uin = base64::engine::general_purpose::STANDARD.encode(uin_bytes);

        Self {
            client,
            base_url: base.to_string(),
            bot_token: bot_token.to_string(),
            wechat_uin,
        }
    }

    #[cfg(test)]
    pub fn bot_token(&self) -> &str {
        &self.bot_token
    }

    #[cfg(test)]
    pub fn wechat_uin(&self) -> &str {
        &self.wechat_uin
    }

    // -----------------------------------------------------------------------
    // Internal helpers
    // -----------------------------------------------------------------------

    async fn authenticated_post<T: DeserializeOwned>(
        &self,
        endpoint: &str,
        body: &impl Serialize,
        timeout: Duration,
    ) -> Result<T, ChannelError> {
        let url = format!("{}/{}", self.base_url, endpoint);

        let resp = self
            .client
            .post(&url)
            .header("Content-Type", "application/json")
            .header("AuthorizationType", "ilink_bot_token")
            .header("Authorization", format!("Bearer {}", self.bot_token))
            .header("X-WECHAT-UIN", &self.wechat_uin)
            .timeout(timeout)
            .json(body)
            .send()
            .await
            .map_err(|e| ChannelError::PlatformApi(format!("{endpoint} request failed: {e}")))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(ChannelError::PlatformApi(format!("{endpoint} HTTP {status}: {text}")));
        }

        resp.json()
            .await
            .map_err(|e| ChannelError::PlatformApi(format!("{endpoint} parse failed: {e}")))
    }

    async fn ilink_get<T: DeserializeOwned>(&self, endpoint: &str, query: &[(&str, &str)]) -> Result<T, ChannelError> {
        let url = format!("{}/{}", self.base_url, endpoint);

        let resp = self
            .client
            .get(&url)
            .header("iLink-App-ClientVersion", "1")
            .query(query)
            .send()
            .await
            .map_err(|e| ChannelError::PlatformApi(format!("{endpoint} request failed: {e}")))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(ChannelError::PlatformApi(format!("{endpoint} HTTP {status}: {text}")));
        }

        resp.json()
            .await
            .map_err(|e| ChannelError::PlatformApi(format!("{endpoint} parse failed: {e}")))
    }

    // -----------------------------------------------------------------------
    // QR code login
    // -----------------------------------------------------------------------

    /// Fetch a QR code for bot login.
    ///
    /// `GET /ilink/bot/get_bot_qrcode?bot_type=3`
    pub async fn get_bot_qrcode(&self) -> Result<QrCodeData, ChannelError> {
        debug!("Fetching WeChat QR code");

        // Try direct response first, then wrapped
        let result: Result<QrCodeData, _> = self.ilink_get("ilink/bot/get_bot_qrcode", &[("bot_type", "3")]).await;

        match result {
            Ok(data) if data.qrcode.is_some() => Ok(data),
            _ => {
                let wrapped: ILinkResponse<QrCodeData> =
                    self.ilink_get("ilink/bot/get_bot_qrcode", &[("bot_type", "3")]).await?;
                wrapped
                    .data
                    .ok_or_else(|| ChannelError::PlatformApi("get_bot_qrcode returned no data".into()))
            }
        }
    }

    /// Check the status of a QR code scan.
    ///
    /// `GET /ilink/bot/get_qrcode_status?qrcode=<ticket>`
    pub async fn get_qrcode_status(&self, qrcode: &str) -> Result<QrCodeStatusData, ChannelError> {
        // Try direct response first, then wrapped
        let result: Result<QrCodeStatusData, _> = self
            .ilink_get("ilink/bot/get_qrcode_status", &[("qrcode", qrcode)])
            .await;

        match result {
            Ok(data) if data.status.is_some() => Ok(data),
            _ => {
                let wrapped: ILinkResponse<QrCodeStatusData> = self
                    .ilink_get("ilink/bot/get_qrcode_status", &[("qrcode", qrcode)])
                    .await?;
                wrapped
                    .data
                    .ok_or_else(|| ChannelError::PlatformApi("get_qrcode_status returned no data".into()))
            }
        }
    }

    // -----------------------------------------------------------------------
    // Long-polling
    // -----------------------------------------------------------------------

    /// Long-poll for new updates using buffer-based protocol.
    ///
    /// `POST /ilink/bot/getupdates`
    pub async fn get_updates(&self, buf: &str) -> Result<GetUpdatesResponse, ChannelError> {
        let body = GetUpdatesRequest {
            get_updates_buf: buf.to_string(),
            base_info: serde_json::json!({}),
        };

        let timeout = WEIXIN_POLL_TIMEOUT + Duration::from_secs(10);

        self.authenticated_post("ilink/bot/getupdates", &body, timeout).await
    }

    // -----------------------------------------------------------------------
    // Send message
    // -----------------------------------------------------------------------

    /// Send a list of message items via `POST /ilink/bot/sendmessage`.
    pub async fn send_items(
        &self,
        to_user_id: &str,
        item_list: Vec<SendMessageItem>,
        context_token: Option<&str>,
    ) -> Result<(), ChannelError> {
        let context_token = context_token.map(str::trim).filter(|t| !t.is_empty()).ok_or_else(|| {
            ChannelError::MessageSendFailed(format!(
                "WEIXIN_CONTEXT_TOKEN_EXPIRED: missing context_token for user '{to_user_id}'"
            ))
        })?;

        debug!(to_user_id, items = item_list.len(), "Sending WeChat message");

        let body = SendMessageRequest {
            msg: SendMessageMsg {
                to_user_id: to_user_id.to_string(),
                client_id: Uuid::new_v4().to_string(),
                message_type: 2,
                message_state: 2,
                item_list,
                context_token: Some(context_token.to_owned()),
            },
            base_info: serde_json::json!({}),
        };

        let resp: SendMessageResponse = self
            .authenticated_post("ilink/bot/sendmessage", &body, WEIXIN_API_TIMEOUT)
            .await
            .map_err(|e| {
                warn!(to_user_id, error = %e, "sendmessage failed");
                ChannelError::MessageSendFailed(format!("sendmessage failed: {e}"))
            })?;

        let ret = resp.ret.unwrap_or(0);
        let errcode = resp.errcode.unwrap_or(0);
        if ret != 0 || errcode != 0 {
            let errmsg = resp.errmsg.unwrap_or_default();
            if ret == -2 || errcode == -2 {
                return Err(ChannelError::MessageSendFailed(format!(
                    "WEIXIN_CONTEXT_TOKEN_EXPIRED: sendmessage API error ret={ret} errcode={errcode}: {errmsg}"
                )));
            }
            return Err(ChannelError::MessageSendFailed(format!(
                "sendmessage API error ret={ret} errcode={errcode}: {errmsg}"
            )));
        }

        Ok(())
    }

    /// Send a text message.
    ///
    /// `POST /ilink/bot/sendmessage`
    pub async fn send_message(
        &self,
        to_user_id: &str,
        text: &str,
        context_token: Option<&str>,
    ) -> Result<(), ChannelError> {
        let item = SendMessageItem {
            item_type: ITEM_TYPE_TEXT,
            text_item: Some(SendTextItem { text: text.to_string() }),
            ..Default::default()
        };
        self.send_items(to_user_id, vec![item], context_token).await
    }

    /// Request a CDN upload URL / parameter via `POST /ilink/bot/getuploadurl`.
    pub async fn get_upload_url(&self, req: &GetUploadUrlRequest) -> Result<GetUploadUrlResponse, ChannelError> {
        let resp: GetUploadUrlResponse = self
            .authenticated_post("ilink/bot/getuploadurl", req, WEIXIN_API_TIMEOUT)
            .await?;

        let ret = resp.ret.unwrap_or(0);
        let errcode = resp.errcode.unwrap_or(0);
        if ret != 0 || errcode != 0 {
            let errmsg = resp.errmsg.unwrap_or_default();
            return Err(ChannelError::PlatformApi(format!(
                "getuploadurl API error ret={ret} errcode={errcode}: {errmsg}"
            )));
        }

        Ok(resp)
    }

    /// Send an encrypted CDN image item via `POST /ilink/bot/sendmessage`.
    pub async fn send_image_message(
        &self,
        to_user_id: &str,
        media: SendCdnMedia,
        mid_size: usize,
        context_token: Option<&str>,
    ) -> Result<(), ChannelError> {
        let item = SendMessageItem {
            item_type: ITEM_TYPE_IMAGE,
            image_item: Some(SendImageItem { media, mid_size }),
            ..Default::default()
        };
        self.send_items(to_user_id, vec![item], context_token).await
    }

    /// Send an encrypted CDN file item via `POST /ilink/bot/sendmessage`.
    pub async fn send_file_message(
        &self,
        to_user_id: &str,
        media: SendCdnMedia,
        file_name: String,
        raw_size: usize,
        context_token: Option<&str>,
    ) -> Result<(), ChannelError> {
        let item = SendMessageItem {
            item_type: ITEM_TYPE_FILE,
            file_item: Some(SendFileItem {
                media,
                file_name,
                len: raw_size.to_string(),
            }),
            ..Default::default()
        };
        self.send_items(to_user_id, vec![item], context_token).await
    }

    // -----------------------------------------------------------------------
    // Typing indicator
    // -----------------------------------------------------------------------

    /// Fetch bot configuration (including `typing_ticket`) via `POST /ilink/bot/getconfig`.
    pub async fn get_config(
        &self,
        ilink_user_id: &str,
        context_token: Option<&str>,
    ) -> Result<GetConfigResponse, ChannelError> {
        let body = GetConfigRequest {
            ilink_user_id: ilink_user_id.to_string(),
            context_token: context_token.map(String::from),
            base_info: serde_json::json!({}),
        };

        let resp: GetConfigResponse = self
            .authenticated_post("ilink/bot/getconfig", &body, WEIXIN_API_TIMEOUT)
            .await?;

        let ret = resp.ret.unwrap_or(0);
        let errcode = resp.errcode.unwrap_or(0);
        if ret != 0 || errcode != 0 {
            let errmsg = resp.errmsg.unwrap_or_default();
            return Err(ChannelError::PlatformApi(format!(
                "getconfig API error ret={ret} errcode={errcode}: {errmsg}"
            )));
        }

        Ok(resp)
    }

    /// Send typing status (`status = 1` start, `status = 2` stop) via `POST /ilink/bot/sendtyping`.
    pub async fn send_typing(&self, ilink_user_id: &str, typing_ticket: &str, status: i32) -> Result<(), ChannelError> {
        let body = SendTypingRequest {
            ilink_user_id: ilink_user_id.to_string(),
            typing_ticket: typing_ticket.to_string(),
            status,
            base_info: serde_json::json!({}),
        };

        let resp: SendMessageResponse = self
            .authenticated_post("ilink/bot/sendtyping", &body, WEIXIN_API_TIMEOUT)
            .await?;

        let ret = resp.ret.unwrap_or(0);
        let errcode = resp.errcode.unwrap_or(0);
        if ret != 0 || errcode != 0 {
            let errmsg = resp.errmsg.unwrap_or_default();
            return Err(ChannelError::PlatformApi(format!(
                "sendtyping API error ret={ret} errcode={errcode}: {errmsg}"
            )));
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn api_stores_credentials() {
        let client = Client::new();
        let api = WeixinApi::new(client, "https://ilinkai.weixin.qq.com/", "tok_abc");
        assert_eq!(api.base_url, "https://ilinkai.weixin.qq.com");
        assert_eq!(api.bot_token(), "tok_abc");
    }

    #[test]
    fn api_normalizes_trailing_slash() {
        let client = Client::new();
        let api = WeixinApi::new(client, "https://ilinkai.weixin.qq.com///", "tok");
        assert!(api.base_url.ends_with("com"));
    }

    #[test]
    fn api_generates_wechat_uin() {
        let client = Client::new();
        let api = WeixinApi::new(client, "https://example.com", "tok");
        // base64 of 4 bytes should be 8 chars (with padding)
        assert_eq!(api.wechat_uin().len(), 8);
        // Should be valid base64
        let decoded = base64::engine::general_purpose::STANDARD.decode(api.wechat_uin());
        assert!(decoded.is_ok());
        assert_eq!(decoded.unwrap().len(), 4);
    }

    #[test]
    fn api_generates_different_uin_each_time() {
        let client1 = Client::new();
        let api1 = WeixinApi::new(client1, "https://example.com", "tok");
        let client2 = Client::new();
        let api2 = WeixinApi::new(client2, "https://example.com", "tok");
        // Extremely unlikely to collide (2^32 space)
        assert_ne!(api1.wechat_uin(), api2.wechat_uin());
    }

    #[tokio::test]
    async fn send_message_rejects_missing_context_token() {
        let api = WeixinApi::new(Client::new(), "https://example.com", "tok");
        let err = api.send_message("peer@im.wechat", "hi", None).await.unwrap_err();
        assert!(
            matches!(err, ChannelError::MessageSendFailed(ref m) if m.starts_with("WEIXIN_CONTEXT_TOKEN_EXPIRED:")),
            "unexpected error: {err:?}"
        );
    }

    #[tokio::test]
    async fn send_message_maps_ret_minus_two_to_context_token_expired() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .and(wiremock::matchers::path("/ilink/bot/sendmessage"))
            .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "ret": -2,
                "errmsg": "expired"
            })))
            .mount(&server)
            .await;

        let api = WeixinApi::new(Client::new(), &server.uri(), "tok");
        let err = api
            .send_message("peer@im.wechat", "hi", Some("ctx_old"))
            .await
            .unwrap_err();
        assert!(
            matches!(err, ChannelError::MessageSendFailed(ref m) if m.starts_with("WEIXIN_CONTEXT_TOKEN_EXPIRED:")),
            "unexpected error: {err:?}"
        );
    }
}
