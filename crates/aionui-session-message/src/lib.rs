#![warn(clippy::disallowed_types)]

//! Cross-session message delivery.
//!
//! Delivery delegates to `ConversationService::send_message` — the human send
//! path — so "cross-session delivery ≡ a human pressing send" is a structural
//! guarantee rather than two code paths kept in sync by hand.

pub mod drainer;
pub mod error;
pub mod hook;
pub mod queue;
pub mod rate_limit;
pub mod routes;
pub mod service;
pub mod state;
pub mod targets;

pub use error::SessionMessageError;
pub use hook::QueueClearingCancelHook;
pub use routes::{session_message_routes, session_message_user_routes};
pub use service::{SessionMessageDeps, SessionMessageService};
pub use state::SessionMessageRouterState;
pub use targets::MentionableTargets;

/// Parse the `AIONUI_HIGH_TRUST_COLLAB` toggle value (`"1"` or `"true"`, case-insensitive).
pub fn parse_high_trust_collab(value: Option<&str>) -> bool {
    value.is_some_and(|v| {
        let trimmed = v.trim();
        trimmed == "1" || trimmed.eq_ignore_ascii_case("true")
    })
}

/// Returns `true` when `AIONUI_HIGH_TRUST_COLLAB` is set to `"1"` or `"true"` (case-insensitive).
pub fn is_high_trust_collab() -> bool {
    parse_high_trust_collab(std::env::var("AIONUI_HIGH_TRUST_COLLAB").ok().as_deref())
}

#[cfg(test)]
mod tests {
    use super::parse_high_trust_collab;

    #[test]
    fn high_trust_collab_parses_truthy_values() {
        assert!(parse_high_trust_collab(Some("1")));
        assert!(parse_high_trust_collab(Some("true")));
        assert!(parse_high_trust_collab(Some("TRUE")));
        assert!(parse_high_trust_collab(Some(" True ")));
        assert!(!parse_high_trust_collab(Some("0")));
        assert!(!parse_high_trust_collab(Some("false")));
        assert!(!parse_high_trust_collab(Some("")));
        assert!(!parse_high_trust_collab(None));
    }
}
