use std::time::Duration;

use aes::Aes128;
use base64::Engine;
use cipher::generic_array::GenericArray;
use cipher::{BlockDecrypt, BlockEncrypt, KeyInit};
use futures_util::StreamExt;
use md5::{Digest, Md5};
use reqwest::{Client, Url};
use tracing::warn;

use crate::error::ChannelError;

pub(crate) const DEFAULT_CDN_BASE_URL: &str = "https://novac2c.cdn.weixin.qq.com/c2c";
pub(crate) const MAX_WEIXIN_MEDIA_BYTES: usize = 25 * 1024 * 1024;
const AES_BLOCK_SIZE: usize = 16;
const CDN_UPLOAD_MAX_RETRIES: usize = 3;

/// Build a dedicated reqwest client for WeChat CDN transfers that explicitly
/// bypasses system proxy environment variables (`HTTPS_PROXY` etc.).
pub(crate) fn build_cdn_client() -> Result<Client, ChannelError> {
    Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(60))
        .build()
        .map_err(|e| ChannelError::ConnectionFailed(format!("CDN HTTP client init failed: {e}")))
}

/// Returns ciphertext byte length for AES-128-ECB with PKCS#7 padding.
pub(crate) fn aes_ecb_padded_size(plaintext_len: usize) -> usize {
    ((plaintext_len + AES_BLOCK_SIZE) / AES_BLOCK_SIZE) * AES_BLOCK_SIZE
}

fn pkcs7_pad(data: &[u8]) -> Vec<u8> {
    let pad_len = AES_BLOCK_SIZE - (data.len() % AES_BLOCK_SIZE);
    let mut out = Vec::with_capacity(data.len() + pad_len);
    out.extend_from_slice(data);
    out.resize(data.len() + pad_len, pad_len as u8);
    out
}

fn pkcs7_unpad(data: &[u8]) -> Result<Vec<u8>, ChannelError> {
    if data.is_empty() || !data.len().is_multiple_of(AES_BLOCK_SIZE) {
        return Err(ChannelError::DecryptionFailed(format!(
            "invalid padded length {}",
            data.len()
        )));
    }
    let pad_len = data[data.len() - 1] as usize;
    if pad_len == 0 || pad_len > AES_BLOCK_SIZE || pad_len > data.len() {
        return Err(ChannelError::DecryptionFailed("invalid PKCS#7 padding".into()));
    }
    if data[data.len() - pad_len..].iter().any(|&b| b as usize != pad_len) {
        return Err(ChannelError::DecryptionFailed("invalid PKCS#7 padding".into()));
    }
    Ok(data[..data.len() - pad_len].to_vec())
}

/// Encrypts `plaintext` with AES-128-ECB and PKCS#7 padding.
pub(crate) fn encrypt_aes128_ecb_pkcs7(plaintext: &[u8], key16: &[u8]) -> Result<Vec<u8>, ChannelError> {
    if key16.len() != AES_BLOCK_SIZE {
        return Err(ChannelError::EncryptionFailed(format!(
            "AES-128 key must be 16 bytes, got {}",
            key16.len()
        )));
    }
    let cipher = Aes128::new_from_slice(key16)
        .map_err(|e| ChannelError::EncryptionFailed(format!("invalid AES-128 key: {e}")))?;
    let mut buf = pkcs7_pad(plaintext);
    for chunk in buf.chunks_exact_mut(AES_BLOCK_SIZE) {
        let block = GenericArray::from_mut_slice(chunk);
        cipher.encrypt_block(block);
    }
    Ok(buf)
}

/// Decrypts `ciphertext` with AES-128-ECB and removes PKCS#7 padding.
pub(crate) fn decrypt_aes128_ecb_pkcs7(ciphertext: &[u8], key16: &[u8]) -> Result<Vec<u8>, ChannelError> {
    if key16.len() != AES_BLOCK_SIZE {
        return Err(ChannelError::DecryptionFailed(format!(
            "AES-128 key must be 16 bytes, got {}",
            key16.len()
        )));
    }
    if ciphertext.is_empty() || !ciphertext.len().is_multiple_of(AES_BLOCK_SIZE) {
        return Err(ChannelError::DecryptionFailed(format!(
            "ciphertext length {} not aligned to AES block size",
            ciphertext.len()
        )));
    }
    let cipher = Aes128::new_from_slice(key16)
        .map_err(|e| ChannelError::DecryptionFailed(format!("invalid AES-128 key: {e}")))?;
    let mut buf = ciphertext.to_vec();
    for chunk in buf.chunks_exact_mut(AES_BLOCK_SIZE) {
        let block = GenericArray::from_mut_slice(chunk);
        cipher.decrypt_block(block);
    }
    pkcs7_unpad(&buf)
}

/// Parses a WeChat iLink AES key in any of the 3 formats observed in the wild:
/// 1. Raw 32-char hex string (`image_item.aeskey`)
/// 2. `base64(16 raw bytes)` (`media.aes_key`)
/// 3. `base64(32-char hex ASCII)` (`media.aes_key`)
pub(crate) fn parse_aes_key(b64_or_hex: &str) -> Result<[u8; 16], ChannelError> {
    let trimmed = b64_or_hex.trim();
    if trimmed.is_empty() {
        return Err(ChannelError::DecryptionFailed("empty aes_key".into()));
    }

    if trimmed.len() == 32 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        let raw =
            hex::decode(trimmed).map_err(|e| ChannelError::DecryptionFailed(format!("invalid hex aes_key: {e}")))?;
        let arr: [u8; 16] = raw
            .try_into()
            .map_err(|_| ChannelError::DecryptionFailed("hex aes_key must decode to 16 bytes".into()))?;
        return Ok(arr);
    }

    let decoded = base64::engine::general_purpose::STANDARD
        .decode(trimmed)
        .map_err(|e| ChannelError::DecryptionFailed(format!("aes_key base64 decode failed: {e}")))?;

    if decoded.len() == 16 {
        let arr: [u8; 16] = decoded
            .try_into()
            .map_err(|_| ChannelError::DecryptionFailed("aes_key must be 16 bytes".into()))?;
        return Ok(arr);
    }

    if decoded.len() == 32 && decoded.iter().all(|b| b.is_ascii_hexdigit()) {
        let s = std::str::from_utf8(&decoded)
            .map_err(|e| ChannelError::DecryptionFailed(format!("aes_key utf8 error: {e}")))?;
        let raw = hex::decode(s)
            .map_err(|e| ChannelError::DecryptionFailed(format!("aes_key hex inside base64 failed: {e}")))?;
        let arr: [u8; 16] = raw
            .try_into()
            .map_err(|_| ChannelError::DecryptionFailed("hex aes_key must decode to 16 bytes".into()))?;
        return Ok(arr);
    }

    Err(ChannelError::DecryptionFailed(format!(
        "aes_key must be 32-char hex, base64(16 bytes), or base64(32-char hex); got {} decoded bytes",
        decoded.len()
    )))
}

/// Encodes a 16-byte AES key as `base64(hex_string)` for `ilink/bot/sendmessage`.
pub(crate) fn format_aes_key_for_api(key16: &[u8; 16]) -> String {
    let hex_str = hex::encode(key16);
    base64::engine::general_purpose::STANDARD.encode(hex_str.as_bytes())
}

pub(crate) fn md5_hex(bytes: &[u8]) -> String {
    hex::encode(Md5::digest(bytes))
}

pub(crate) fn build_cdn_download_url(cdn_base: &str, enc_param: &str) -> Result<String, ChannelError> {
    let base = format!("{}/download", cdn_base.trim_end_matches('/'));
    let mut url =
        Url::parse(&base).map_err(|e| ChannelError::InvalidConfig(format!("invalid CDN base URL {base}: {e}")))?;
    url.query_pairs_mut().append_pair("encrypted_query_param", enc_param);
    Ok(url.into())
}

pub(crate) fn build_cdn_upload_url(cdn_base: &str, upload_param: &str, filekey: &str) -> Result<String, ChannelError> {
    let base = format!("{}/upload", cdn_base.trim_end_matches('/'));
    let mut url =
        Url::parse(&base).map_err(|e| ChannelError::InvalidConfig(format!("invalid CDN base URL {base}: {e}")))?;
    url.query_pairs_mut()
        .append_pair("encrypted_query_param", upload_param)
        .append_pair("filekey", filekey);
    Ok(url.into())
}

pub(crate) fn is_weixin_cdn_host(raw_url: &str) -> bool {
    let Ok(url) = Url::parse(raw_url) else {
        return false;
    };
    let Some(host) = url.host_str() else {
        return false;
    };
    let host = host.to_ascii_lowercase();
    host.ends_with(".weixin.qq.com") || host.ends_with(".wechat.com")
}

async fn fetch_cdn_bytes(client: &Client, full_url: &str, max_bytes: usize) -> Result<Vec<u8>, ChannelError> {
    let resp = client
        .get(full_url)
        .send()
        .await
        .map_err(|e| ChannelError::PlatformApi(format!("CDN download failed: {e}")))?;

    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        return Err(ChannelError::PlatformApi(format!("CDN download HTTP {status}: {body}")));
    }

    if let Some(len) = resp.content_length()
        && len as usize > max_bytes
    {
        return Err(ChannelError::PlatformApi(format!(
            "CDN body content-length {len} exceeds max {max_bytes} bytes"
        )));
    }

    let mut out = Vec::new();
    let mut stream = resp.bytes_stream();
    while let Some(chunk_res) = stream.next().await {
        let chunk = chunk_res.map_err(|e| ChannelError::PlatformApi(format!("CDN read failed: {e}")))?;
        if out.len().saturating_add(chunk.len()) > max_bytes {
            return Err(ChannelError::PlatformApi(format!(
                "CDN body exceeds max {max_bytes} bytes"
            )));
        }
        out.extend_from_slice(&chunk);
    }

    Ok(out)
}

/// Downloads encrypted media from WeChat CDN and decrypts it with AES-128-ECB + PKCS#7.
pub(crate) async fn download_and_decrypt_cdn(
    client: &Client,
    cdn_base: &str,
    enc_param: &str,
    key_str: &str,
    max_bytes: usize,
) -> Result<Vec<u8>, ChannelError> {
    let key16 = parse_aes_key(key_str)?;
    let url = build_cdn_download_url(cdn_base, enc_param)?;
    let enc = fetch_cdn_bytes(client, &url, max_bytes).await?;
    decrypt_aes128_ecb_pkcs7(&enc, &key16)
}

/// Downloads unencrypted media from WeChat CDN (fallback when no `aes_key` is present).
pub(crate) async fn download_plain_cdn(
    client: &Client,
    cdn_base: &str,
    enc_param: &str,
    max_bytes: usize,
) -> Result<Vec<u8>, ChannelError> {
    let url = build_cdn_download_url(cdn_base, enc_param)?;
    fetch_cdn_bytes(client, &url, max_bytes).await
}

/// Encrypts `plaintext` with AES-128-ECB + PKCS#7 and uploads it to `upload_url`,
/// retrying up to 3 times on 5xx / network errors / missing `x-encrypted-param`.
/// 4xx responses fail immediately without retrying.
pub(crate) async fn upload_buffer_to_cdn(
    client: &Client,
    upload_url: &str,
    plaintext: &[u8],
    key16: &[u8; 16],
) -> Result<String, ChannelError> {
    let ciphertext = encrypt_aes128_ecb_pkcs7(plaintext, key16)?;
    let mut last_err: Option<ChannelError> = None;

    for attempt in 1..=CDN_UPLOAD_MAX_RETRIES {
        let resp = match client
            .post(upload_url)
            .header("Content-Type", "application/octet-stream")
            .body(ciphertext.clone())
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                warn!(attempt, error = %e, "weixin: CDN upload request failed");
                last_err = Some(ChannelError::PlatformApi(format!("CDN upload request failed: {e}")));
                continue;
            }
        };

        let status = resp.status();
        let err_header = resp
            .headers()
            .get("x-error-message")
            .and_then(|v| v.to_str().ok())
            .map(String::from);
        let encrypted_param = resp
            .headers()
            .get("x-encrypted-param")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());

        if status.is_client_error() {
            let msg = err_header.unwrap_or_else(|| status.to_string());
            return Err(ChannelError::PlatformApi(format!(
                "CDN upload client error {status}: {msg}"
            )));
        }

        if !status.is_success() {
            let msg = err_header.unwrap_or_else(|| format!("status {status}"));
            warn!(attempt, status = %status, error = %msg, "weixin: CDN upload server error");
            last_err = Some(ChannelError::PlatformApi(format!("CDN upload server error: {msg}")));
            continue;
        }

        if let Some(dl_param) = encrypted_param {
            return Ok(dl_param);
        }

        warn!(attempt, "weixin: CDN upload response missing x-encrypted-param");
        last_err = Some(ChannelError::PlatformApi(
            "CDN upload response missing x-encrypted-param".into(),
        ));
    }

    Err(last_err.unwrap_or_else(|| {
        ChannelError::PlatformApi(format!("CDN upload failed after {CDN_UPLOAD_MAX_RETRIES} attempts"))
    }))
}

/// Detects common image MIME types from magic bytes; defaults to `"image/jpeg"`.
pub(crate) fn detect_image_mime(bytes: &[u8]) -> &'static str {
    if bytes.len() >= 3 && bytes[0] == 0xFF && bytes[1] == 0xD8 && bytes[2] == 0xFF {
        return "image/jpeg";
    }
    if bytes.len() >= 8 && &bytes[0..8] == b"\x89PNG\r\n\x1a\n" {
        return "image/png";
    }
    if bytes.len() >= 6 && (&bytes[0..6] == b"GIF87a" || &bytes[0..6] == b"GIF89a") {
        return "image/gif";
    }
    if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        return "image/webp";
    }
    "image/jpeg"
}

pub(crate) fn image_ext_for_mime(mime: &str) -> &'static str {
    match mime {
        "image/png" => "png",
        "image/gif" => "gif",
        "image/webp" => "webp",
        _ => "jpg",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{header, method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[test]
    fn aes128_ecb_pkcs7_roundtrip_various_lengths() {
        let key: [u8; 16] = [
            0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f,
        ];
        // Empty, sub-block, exact block boundary (16), multi-block
        for len in [0usize, 1, 15, 16, 17, 31, 32, 100] {
            let plain: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
            let enc = encrypt_aes128_ecb_pkcs7(&plain, &key).unwrap();
            assert_eq!(enc.len(), aes_ecb_padded_size(len));
            assert_eq!(enc.len() % 16, 0);
            let dec = decrypt_aes128_ecb_pkcs7(&enc, &key).unwrap();
            assert_eq!(dec, plain, "roundtrip failed for len={len}");
        }
    }

    #[test]
    fn aes_ecb_rejects_bad_padding_and_bad_key() {
        let key = [0x11u8; 16];
        assert!(encrypt_aes128_ecb_pkcs7(b"hi", &[0u8; 15]).is_err());
        assert!(decrypt_aes128_ecb_pkcs7(&[0u8; 15], &key).is_err());
        let mut enc = encrypt_aes128_ecb_pkcs7(b"hello world", &key).unwrap();
        let last = enc.len() - 1;
        enc[last] ^= 0xff;
        assert!(decrypt_aes128_ecb_pkcs7(&enc, &key).is_err());
    }

    #[test]
    fn parse_aes_key_all_three_formats() {
        let raw_key: [u8; 16] = [
            0xde, 0xad, 0xbe, 0xef, 0xca, 0xfe, 0xba, 0xbe, 0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0,
        ];
        let hex_str = hex::encode(raw_key);
        let b64_raw = base64::engine::general_purpose::STANDARD.encode(raw_key);
        let b64_hex = base64::engine::general_purpose::STANDARD.encode(hex_str.as_bytes());

        assert_eq!(parse_aes_key(&hex_str).unwrap(), raw_key);
        assert_eq!(parse_aes_key(&b64_raw).unwrap(), raw_key);
        assert_eq!(parse_aes_key(&b64_hex).unwrap(), raw_key);
        assert_eq!(parse_aes_key(&format!("  {b64_hex}  ")).unwrap(), raw_key);

        assert!(parse_aes_key("").is_err());
        assert!(parse_aes_key("not-valid-key").is_err());
    }

    #[test]
    fn format_aes_key_for_api_encodes_base64_hex() {
        let raw_key: [u8; 16] = [0xab; 16];
        let encoded = format_aes_key_for_api(&raw_key);
        let decoded_ascii = base64::engine::general_purpose::STANDARD.decode(&encoded).unwrap();
        assert_eq!(
            std::str::from_utf8(&decoded_ascii).unwrap(),
            "abababababababababababababababab"
        );
        assert_eq!(parse_aes_key(&encoded).unwrap(), raw_key);
    }

    #[test]
    fn detect_image_mime_all_formats() {
        assert_eq!(detect_image_mime(&[0xff, 0xd8, 0xff, 0xe0]), "image/jpeg");
        assert_eq!(detect_image_mime(b"\x89PNG\r\n\x1a\nxxxx"), "image/png");
        assert_eq!(detect_image_mime(b"GIF87a..."), "image/gif");
        assert_eq!(detect_image_mime(b"GIF89a..."), "image/gif");
        assert_eq!(detect_image_mime(b"RIFF1234WEBP"), "image/webp");
        assert_eq!(detect_image_mime(b"unknown bytes"), "image/jpeg");

        assert_eq!(image_ext_for_mime("image/png"), "png");
        assert_eq!(image_ext_for_mime("image/gif"), "gif");
        assert_eq!(image_ext_for_mime("image/webp"), "webp");
        assert_eq!(image_ext_for_mime("image/jpeg"), "jpg");
    }

    #[test]
    fn cdn_url_builders_and_host_detection() {
        let dl = build_cdn_download_url("https://novac2c.cdn.weixin.qq.com/c2c/", "a+b=c").unwrap();
        assert_eq!(
            dl,
            "https://novac2c.cdn.weixin.qq.com/c2c/download?encrypted_query_param=a%2Bb%3Dc"
        );
        let ul = build_cdn_upload_url("https://novac2c.cdn.weixin.qq.com/c2c", "up1", "fk1").unwrap();
        assert_eq!(
            ul,
            "https://novac2c.cdn.weixin.qq.com/c2c/upload?encrypted_query_param=up1&filekey=fk1"
        );
        assert!(is_weixin_cdn_host("https://novac2c.cdn.weixin.qq.com/c2c/upload"));
        assert!(is_weixin_cdn_host("https://foo.wechat.com/upload"));
        assert!(!is_weixin_cdn_host("https://example.com/upload"));
    }

    #[tokio::test]
    async fn download_and_decrypt_cdn_roundtrip_and_size_cap() {
        let server = MockServer::start().await;
        let key: [u8; 16] = [0x55; 16];
        let plain = b"\x89PNG\r\n\x1a\nhello-image-payload";
        let encrypted = encrypt_aes128_ecb_pkcs7(plain, &key).unwrap();
        let key_b64_hex = format_aes_key_for_api(&key);

        Mock::given(method("GET"))
            .and(path("/c2c/download"))
            .and(query_param("encrypted_query_param", "enc_1"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(encrypted.clone()))
            .mount(&server)
            .await;

        let client = build_cdn_client().unwrap();
        let cdn_base = format!("{}/c2c", server.uri());
        let decrypted = download_and_decrypt_cdn(&client, &cdn_base, "enc_1", &key_b64_hex, MAX_WEIXIN_MEDIA_BYTES)
            .await
            .unwrap();
        assert_eq!(decrypted, plain);

        // Enforce max_bytes cap
        let too_big = download_and_decrypt_cdn(&client, &cdn_base, "enc_1", &key_b64_hex, 8).await;
        assert!(too_big.is_err());
    }

    #[tokio::test]
    async fn upload_buffer_retries_5xx_then_succeeds_and_reads_encrypted_param() {
        let server = MockServer::start().await;
        let key: [u8; 16] = [0x33; 16];
        let plain = b"upload-payload-data";

        Mock::given(method("POST"))
            .and(path("/upload"))
            .and(header("content-type", "application/octet-stream"))
            .respond_with(ResponseTemplate::new(502))
            .up_to_n_times(2)
            .mount(&server)
            .await;

        Mock::given(method("POST"))
            .and(path("/upload"))
            .and(header("content-type", "application/octet-stream"))
            .respond_with(ResponseTemplate::new(200).insert_header("x-encrypted-param", "dl_param_ok"))
            .mount(&server)
            .await;

        let client = build_cdn_client().unwrap();
        let upload_url = format!("{}/upload", server.uri());
        let dl = upload_buffer_to_cdn(&client, &upload_url, plain, &key).await.unwrap();
        assert_eq!(dl, "dl_param_ok");
    }

    #[tokio::test]
    async fn upload_buffer_fails_immediately_on_4xx() {
        let server = MockServer::start().await;
        let key: [u8; 16] = [0x44; 16];

        Mock::given(method("POST"))
            .and(path("/upload"))
            .respond_with(ResponseTemplate::new(400).insert_header("x-error-message", "bad param"))
            .expect(1)
            .mount(&server)
            .await;

        let client = build_cdn_client().unwrap();
        let upload_url = format!("{}/upload", server.uri());
        let err = upload_buffer_to_cdn(&client, &upload_url, b"abc", &key)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("400"));
    }
}
