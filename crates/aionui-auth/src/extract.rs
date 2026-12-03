use std::net::{IpAddr, SocketAddr};

use axum::extract::ConnectInfo;
use axum::http::{HeaderMap, Request, header};

use aionui_common::constants::COOKIE_NAME;

fn parse_ip_header(value: Option<&str>) -> Option<IpAddr> {
    value?.trim().parse::<IpAddr>().ok()
}

fn trust_proxy_headers_enabled() -> bool {
    std::env::var("AIONUI_TRUST_PROXY")
        .ok()
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
}

/// Extract the client IP address from request extensions / headers.
///
/// When `ConnectInfo<SocketAddr>` is attached (all live `axum::serve`
/// connections), forwarded headers (`X-Forwarded-For` / `X-Real-IP`) are only
/// trusted from loopback peers (such as the local `aionui-static-proxy`, which
/// strips and overwrites them) or when `AIONUI_TRUST_PROXY=true`. Direct
/// non-loopback peers cannot spoof their IP for rate-limit bypass.
pub fn extract_client_ip<B>(request: &Request<B>) -> String {
    if let Some(ConnectInfo(addr)) = request.extensions().get::<ConnectInfo<SocketAddr>>() {
        let peer_ip = addr.ip();
        if (peer_ip.is_loopback() || trust_proxy_headers_enabled())
            && let Some(forwarded_ip) = extract_valid_ip_from_headers(request.headers())
        {
            return forwarded_ip.to_string();
        }
        return peer_ip.to_string();
    }
    extract_client_ip_from_headers(request.headers())
}

fn extract_valid_ip_from_headers(headers: &HeaderMap) -> Option<IpAddr> {
    if let Some(forwarded) = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok())
        && let Some(ip) = parse_ip_header(forwarded.split(',').next())
    {
        return Some(ip);
    }

    if let Some(ip) = parse_ip_header(headers.get("x-real-ip").and_then(|v| v.to_str().ok())) {
        return Some(ip);
    }

    None
}

/// Extract client IP from a `HeaderMap` directly.
pub fn extract_client_ip_from_headers(headers: &HeaderMap) -> String {
    extract_valid_ip_from_headers(headers)
        .map(|ip| ip.to_string())
        .unwrap_or_else(|| "unknown".to_owned())
}

/// Extract bearer token from HTTP request headers.
///
/// Priority: `Authorization: Bearer <token>` > `aionui-session` cookie.
pub fn extract_token_from_headers(headers: &HeaderMap) -> Option<String> {
    if let Some(token) = extract_bearer_token(headers) {
        return Some(token);
    }
    extract_cookie_value(headers, COOKIE_NAME)
}

/// Extract bearer token from WebSocket upgrade request headers.
///
/// Priority: `Authorization` > `Cookie` > `Sec-WebSocket-Protocol` (first value).
pub fn extract_token_from_ws_headers(headers: &HeaderMap) -> Option<String> {
    if let Some(token) = extract_bearer_token(headers) {
        return Some(token);
    }

    if let Some(token) = extract_cookie_value(headers, COOKIE_NAME) {
        return Some(token);
    }

    // Sec-WebSocket-Protocol: <token>, ...
    headers
        .get("sec-websocket-protocol")
        .and_then(|v| v.to_str().ok())
        .and_then(|protocols| {
            let first = protocols.split(',').next()?.trim();
            if first.is_empty() { None } else { Some(first.to_owned()) }
        })
}

/// Extract a named cookie value from the `Cookie` header.
pub fn extract_cookie_value(headers: &HeaderMap, name: &str) -> Option<String> {
    let cookie_header = headers.get(header::COOKIE)?.to_str().ok()?;
    for part in cookie_header.split(';') {
        let Some((key, value)) = part.trim().split_once('=') else {
            continue;
        };
        if key.trim() == name {
            let v = value.trim();
            if !v.is_empty() {
                return Some(v.to_owned());
            }
        }
    }
    None
}

/// Extract the bearer token from the `Authorization` header.
fn extract_bearer_token(headers: &HeaderMap) -> Option<String> {
    let auth = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let token = auth.strip_prefix("Bearer ")?;
    if token.is_empty() { None } else { Some(token.to_owned()) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    fn headers_with(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for &(name, value) in pairs {
            map.insert(
                axum::http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                HeaderValue::from_str(value).unwrap(),
            );
        }
        map
    }

    // --- extract_client_ip ---

    #[test]
    fn ip_from_x_forwarded_for() {
        let headers = headers_with(&[("x-forwarded-for", "1.2.3.4, 5.6.7.8")]);
        assert_eq!(extract_client_ip_from_headers(&headers), "1.2.3.4");
    }

    #[test]
    fn ip_from_x_real_ip() {
        let headers = headers_with(&[("x-real-ip", "10.0.0.1")]);
        assert_eq!(extract_client_ip_from_headers(&headers), "10.0.0.1");
    }

    #[test]
    fn ip_forwarded_for_takes_priority() {
        let headers = headers_with(&[("x-forwarded-for", "1.2.3.4"), ("x-real-ip", "10.0.0.1")]);
        assert_eq!(extract_client_ip_from_headers(&headers), "1.2.3.4");
    }

    #[test]
    fn ip_fallback_to_unknown() {
        let headers = HeaderMap::new();
        assert_eq!(extract_client_ip_from_headers(&headers), "unknown");
    }

    #[test]
    fn ip_rejects_malformed_forwarded_for_and_falls_back_to_real_ip() {
        let headers = headers_with(&[("x-forwarded-for", "not-an-ip"), ("x-real-ip", "10.0.0.1")]);
        assert_eq!(extract_client_ip_from_headers(&headers), "10.0.0.1");
    }

    #[test]
    fn direct_non_loopback_peer_cannot_spoof_forwarded_for() {
        let mut req = Request::builder()
            .uri("/login")
            .header("x-forwarded-for", "203.0.113.99")
            .header("x-real-ip", "203.0.113.88")
            .body(())
            .unwrap();
        req.extensions_mut()
            .insert(ConnectInfo(SocketAddr::from(([198, 51, 100, 10], 54321))));
        assert_eq!(extract_client_ip(&req), "198.51.100.10");
    }

    #[test]
    fn loopback_proxy_peer_honors_valid_forwarded_for() {
        let mut req = Request::builder()
            .uri("/login")
            .header("x-forwarded-for", "198.51.100.42")
            .body(())
            .unwrap();
        req.extensions_mut()
            .insert(ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 54321))));
        assert_eq!(extract_client_ip(&req), "198.51.100.42");
    }

    // --- extract_token_from_headers ---

    #[test]
    fn token_from_authorization_header() {
        let headers = headers_with(&[("authorization", "Bearer my_jwt_token")]);
        assert_eq!(extract_token_from_headers(&headers), Some("my_jwt_token".into()));
    }

    #[test]
    fn token_from_cookie() {
        let headers = headers_with(&[("cookie", "aionui-session=cookie_token; other=val")]);
        assert_eq!(extract_token_from_headers(&headers), Some("cookie_token".into()));
    }

    #[test]
    fn token_header_takes_priority_over_cookie() {
        let headers = headers_with(&[
            ("authorization", "Bearer header_token"),
            ("cookie", "aionui-session=cookie_token"),
        ]);
        assert_eq!(extract_token_from_headers(&headers), Some("header_token".into()));
    }

    #[test]
    fn token_none_when_missing() {
        let headers = HeaderMap::new();
        assert_eq!(extract_token_from_headers(&headers), None);
    }

    #[test]
    fn token_none_for_empty_bearer() {
        let headers = headers_with(&[("authorization", "Bearer ")]);
        assert_eq!(extract_token_from_headers(&headers), None);
    }

    #[test]
    fn token_none_for_non_bearer_auth() {
        let headers = headers_with(&[("authorization", "Basic dXNlcjpwYXNz")]);
        assert_eq!(extract_token_from_headers(&headers), None);
    }

    // --- extract_token_from_ws_headers ---

    #[test]
    fn ws_token_from_authorization() {
        let headers = headers_with(&[("authorization", "Bearer ws_token")]);
        assert_eq!(extract_token_from_ws_headers(&headers), Some("ws_token".into()));
    }

    #[test]
    fn ws_token_from_cookie() {
        let headers = headers_with(&[("cookie", "aionui-session=ws_cookie")]);
        assert_eq!(extract_token_from_ws_headers(&headers), Some("ws_cookie".into()));
    }

    #[test]
    fn ws_token_from_sec_websocket_protocol() {
        let headers = headers_with(&[("sec-websocket-protocol", "my_ws_token, graphql-ws")]);
        assert_eq!(extract_token_from_ws_headers(&headers), Some("my_ws_token".into()));
    }

    #[test]
    fn ws_token_priority_order() {
        let headers = headers_with(&[
            ("authorization", "Bearer auth_token"),
            ("cookie", "aionui-session=cookie_token"),
            ("sec-websocket-protocol", "proto_token"),
        ]);
        assert_eq!(extract_token_from_ws_headers(&headers), Some("auth_token".into()));
    }

    #[test]
    fn ws_token_fallback_through_sources() {
        // Only cookie and protocol, no authorization
        let headers = headers_with(&[
            ("cookie", "aionui-session=cookie_token"),
            ("sec-websocket-protocol", "proto_token"),
        ]);
        assert_eq!(extract_token_from_ws_headers(&headers), Some("cookie_token".into()));
    }

    // --- extract_cookie_value ---

    #[test]
    fn cookie_value_extracted() {
        let headers = headers_with(&[("cookie", "a=1; target=hello; b=2")]);
        assert_eq!(extract_cookie_value(&headers, "target"), Some("hello".into()));
    }

    #[test]
    fn cookie_value_not_found() {
        let headers = headers_with(&[("cookie", "a=1; b=2")]);
        assert_eq!(extract_cookie_value(&headers, "missing"), None);
    }

    #[test]
    fn cookie_value_no_cookie_header() {
        let headers = HeaderMap::new();
        assert_eq!(extract_cookie_value(&headers, "any"), None);
    }

    #[test]
    fn cookie_value_skips_malformed_entries() {
        // Entry without '=' should be skipped, not abort the entire search
        let headers = headers_with(&[("cookie", "malformed; target=found; also_bad")]);
        assert_eq!(extract_cookie_value(&headers, "target"), Some("found".into()));
    }

    #[test]
    fn cookie_value_all_malformed_returns_none() {
        let headers = headers_with(&[("cookie", "no_equals; also_none")]);
        assert_eq!(extract_cookie_value(&headers, "target"), None);
    }

    #[test]
    fn cookie_value_malformed_before_target() {
        // Malformed entry appears before the target cookie
        let headers = headers_with(&[("cookie", "bad_entry; aionui-session=tok123")]);
        assert_eq!(extract_cookie_value(&headers, "aionui-session"), Some("tok123".into()));
    }

    #[test]
    fn token_from_cookie_with_malformed_entries() {
        // End-to-end: extract_token_from_headers should still find the
        // session cookie even when other entries lack '='
        let headers = headers_with(&[("cookie", "garbage; aionui-session=abc; nope")]);
        assert_eq!(extract_token_from_headers(&headers), Some("abc".into()));
    }
}
