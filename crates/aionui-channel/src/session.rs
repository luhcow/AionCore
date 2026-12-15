use std::sync::Arc;

use aionui_common::{TimestampMs, generate_id, now_ms};
use aionui_db::models::AssistantSessionRow;
use aionui_db::{IChannelRepository, UpdateSessionHandoffParams};
use tracing::{debug, info};

use crate::error::ChannelError;

/// Result of returning a channel session to its home conversation.
#[derive(Debug, Clone)]
pub struct ReturnToHomeResult {
    pub session: AssistantSessionRow,
    /// `true` if the session was actively handed off to another conversation
    /// before this return call.
    pub was_handed_off: bool,
    /// The specialist conversation ID the session was routed to prior to
    /// returning home (present when `was_handed_off` is `true` and the session
    /// had a bound conversation).
    pub previous_conversation_id: Option<String>,
}

/// Returns `true` when the session is currently routed to a conversation
/// different from its recorded `home_conversation_id`, or when a previously
/// handed-off home conversation was deleted (`ON DELETE SET NULL`) leaving the
/// session bound to a specialist conversation.
pub fn is_handed_off(session: &AssistantSessionRow) -> bool {
    match (
        session.conversation_id.as_deref(),
        session.home_conversation_id.as_deref(),
    ) {
        (Some(current), Some(home)) => current != home,
        (Some(_), None) => session.handoff_updated_at.is_some(),
        _ => false,
    }
}

/// Manages per-chat session isolation for channel users.
///
/// Each (user_id, chat_id) pair maps to exactly one session. This ensures
/// that the same user chatting in different groups/DMs gets independent
/// conversation contexts, while repeated messages in the same chat reuse
/// the existing session.
pub struct SessionManager {
    repo: Arc<dyn IChannelRepository>,
}

impl SessionManager {
    pub fn new(repo: Arc<dyn IChannelRepository>) -> Self {
        Self { repo }
    }

    /// Finds an existing session for the user+chat pair, or creates one.
    ///
    /// - If found: updates `last_activity` and returns the existing session.
    /// - If not found: creates a new session with the given `agent_type`.
    ///
    /// The `workspace` parameter is optional and may be set later by
    /// the `ChannelManager` when it knows the active workspace path.
    pub async fn get_or_create_session(
        &self,
        owner_user_id: &str,
        user_id: &str,
        chat_id: &str,
        agent_type: &str,
        workspace: Option<&str>,
    ) -> Result<AssistantSessionRow, ChannelError> {
        let now = now_ms();
        let new_row = AssistantSessionRow {
            id: generate_id(),
            user_id: user_id.to_owned(),
            agent_type: agent_type.to_owned(),
            conversation_id: None,
            workspace: workspace.map(String::from),
            chat_id: Some(chat_id.to_owned()),
            created_at: now,
            last_activity: now,
            home_conversation_id: None,
            idle_return_secs: None,
            handoff_updated_at: None,
        };

        let session = self
            .repo
            .get_or_create_session(owner_user_id, user_id, chat_id, &new_row)
            .await?;

        debug!(
            session_id = %session.id,
            user_id = %user_id,
            chat_id = %chat_id,
            "session resolved"
        );

        Ok(session)
    }

    /// Returns all active sessions.
    pub async fn get_active_sessions(&self, owner_user_id: &str) -> Result<Vec<AssistantSessionRow>, ChannelError> {
        let sessions = self.repo.get_all_sessions(owner_user_id).await?;
        Ok(sessions)
    }

    /// Deletes the existing session for a user+chat pair and creates a
    /// fresh one. Returns the newly created session.
    ///
    /// Used by `session.new` to give the user a clean slate in a chat.
    pub async fn reset_session(
        &self,
        owner_user_id: &str,
        user_id: &str,
        chat_id: &str,
        agent_type: &str,
        workspace: Option<&str>,
    ) -> Result<AssistantSessionRow, ChannelError> {
        // Delete old session if it exists
        self.repo
            .delete_session_by_user_chat(owner_user_id, user_id, chat_id)
            .await?;

        // Create a fresh session
        let now = now_ms();
        let new_row = AssistantSessionRow {
            id: generate_id(),
            user_id: user_id.to_owned(),
            agent_type: agent_type.to_owned(),
            conversation_id: None,
            workspace: workspace.map(String::from),
            chat_id: Some(chat_id.to_owned()),
            created_at: now,
            last_activity: now,
            home_conversation_id: None,
            idle_return_secs: None,
            handoff_updated_at: None,
        };

        let session = self
            .repo
            .get_or_create_session(owner_user_id, user_id, chat_id, &new_row)
            .await?;

        info!(
            session_id = %session.id,
            user_id = %user_id,
            chat_id = %chat_id,
            "session reset"
        );

        Ok(session)
    }

    /// Updates the agent_type for an existing session.
    pub async fn update_agent_type(
        &self,
        owner_user_id: &str,
        session_id: &str,
        agent_type: &str,
    ) -> Result<(), ChannelError> {
        self.repo
            .update_session_agent_type(owner_user_id, session_id, agent_type)
            .await?;

        debug!(
            session_id = %session_id,
            agent_type = %agent_type,
            "session agent_type updated"
        );
        Ok(())
    }

    /// Removes all sessions belonging to a user.
    ///
    /// Called when a user is revoked to clean up their session state.
    pub async fn cleanup_user_sessions(&self, owner_user_id: &str, user_id: &str) -> Result<(), ChannelError> {
        self.repo.delete_sessions_by_user(owner_user_id, user_id).await?;
        info!(user_id = %user_id, "cleaned up user sessions");
        Ok(())
    }

    /// Removes all sessions across all users.
    ///
    /// Called after settings sync to force sessions to be recreated
    /// with updated agent/model configuration.
    pub async fn clear_all_sessions(&self, owner_user_id: &str) -> Result<(), ChannelError> {
        let sessions = self.repo.get_all_sessions(owner_user_id).await?;
        let mut cleared_users = std::collections::HashSet::new();
        for session in &sessions {
            if cleared_users.insert(session.user_id.clone()) {
                self.repo
                    .delete_sessions_by_user(owner_user_id, &session.user_id)
                    .await?;
            }
        }
        info!(count = sessions.len(), "cleared all channel sessions");
        Ok(())
    }

    /// Looks up a session by its unique ID.
    pub async fn get_session_by_id(
        &self,
        owner_user_id: &str,
        session_id: &str,
    ) -> Result<Option<AssistantSessionRow>, ChannelError> {
        Ok(self.repo.get_session(owner_user_id, session_id).await?)
    }

    /// Looks up an existing session for `(user_id, chat_id)` without updating `last_activity`.
    pub async fn get_session_by_user_chat(
        &self,
        owner_user_id: &str,
        user_id: &str,
        chat_id: &str,
    ) -> Result<Option<AssistantSessionRow>, ChannelError> {
        Ok(self
            .repo
            .get_session_by_user_chat(owner_user_id, user_id, chat_id)
            .await?)
    }

    /// Persists the conversation binding for a session.
    ///
    /// Called after a new conversation is created for this session,
    /// linking the session to its backing conversation in the database
    /// (and recording `home_conversation_id` on initial bind).
    pub async fn bind_conversation(
        &self,
        owner_user_id: &str,
        session_id: &str,
        conversation_id: &str,
    ) -> Result<(), ChannelError> {
        self.repo
            .update_session_conversation(owner_user_id, session_id, conversation_id)
            .await?;

        debug!(
            session_id = %session_id,
            conversation_id = %conversation_id,
            "session bound to conversation"
        );
        Ok(())
    }

    /// Hands off a channel session to `target_conversation_id` while preserving
    /// its `home_conversation_id` and configuring an optional idle auto-return timeout.
    pub async fn handoff_to(
        &self,
        owner_user_id: &str,
        session_id: &str,
        target_conversation_id: &str,
        idle_return_secs: Option<i64>,
    ) -> Result<AssistantSessionRow, ChannelError> {
        self.handoff_to_at(
            owner_user_id,
            session_id,
            target_conversation_id,
            idle_return_secs,
            now_ms(),
        )
        .await
    }

    /// Deterministic timestamp variant of [`Self::handoff_to`].
    pub async fn handoff_to_at(
        &self,
        owner_user_id: &str,
        session_id: &str,
        target_conversation_id: &str,
        idle_return_secs: Option<i64>,
        now: TimestampMs,
    ) -> Result<AssistantSessionRow, ChannelError> {
        let existing = self
            .repo
            .get_session(owner_user_id, session_id)
            .await?
            .ok_or_else(|| ChannelError::SessionNotFound(session_id.to_owned()))?;

        let effective_home = existing
            .home_conversation_id
            .as_deref()
            .or(existing.conversation_id.as_deref());
        let normalized_idle = if effective_home == Some(target_conversation_id) {
            None
        } else {
            idle_return_secs.filter(|&secs| secs > 0)
        };

        let updated = self
            .repo
            .update_session_handoff(
                owner_user_id,
                session_id,
                &UpdateSessionHandoffParams {
                    conversation_id: Some(target_conversation_id.to_owned()),
                    home_conversation_id: None,
                    backfill_home_from_current: true,
                    idle_return_secs: normalized_idle,
                    handoff_updated_at: Some(now),
                    last_activity: now,
                },
            )
            .await?;

        info!(
            session_id = %updated.id,
            conversation_id = ?updated.conversation_id,
            home_conversation_id = ?updated.home_conversation_id,
            idle_return_secs = ?updated.idle_return_secs,
            "channel session handed off"
        );
        Ok(updated)
    }

    /// Immediately restores a channel session back to its `home_conversation_id`.
    ///
    /// Safe for legacy sessions where `home_conversation_id` is `NULL` (backfills
    /// from `conversation_id` if never handed off, or clears `conversation_id` if
    /// the recorded home conversation was deleted).
    pub async fn return_to_home(
        &self,
        owner_user_id: &str,
        session_id: &str,
    ) -> Result<ReturnToHomeResult, ChannelError> {
        self.return_to_home_at(owner_user_id, session_id, now_ms()).await
    }

    /// Deterministic timestamp variant of [`Self::return_to_home`].
    pub async fn return_to_home_at(
        &self,
        owner_user_id: &str,
        session_id: &str,
        now: TimestampMs,
    ) -> Result<ReturnToHomeResult, ChannelError> {
        let existing = self
            .repo
            .get_session(owner_user_id, session_id)
            .await?
            .ok_or_else(|| ChannelError::SessionNotFound(session_id.to_owned()))?;

        if let Some(home_id) = existing.home_conversation_id.clone() {
            let was_handed_off = existing.conversation_id.as_deref() != Some(home_id.as_str());
            let previous_conversation_id = if was_handed_off {
                existing.conversation_id.clone()
            } else {
                None
            };
            let updated = self
                .repo
                .update_session_handoff(
                    owner_user_id,
                    session_id,
                    &UpdateSessionHandoffParams {
                        conversation_id: Some(home_id.clone()),
                        home_conversation_id: Some(home_id),
                        backfill_home_from_current: false,
                        idle_return_secs: None,
                        handoff_updated_at: Some(now),
                        last_activity: now,
                    },
                )
                .await?;
            info!(
                session_id = %updated.id,
                home_conversation_id = ?updated.home_conversation_id,
                was_handed_off,
                previous_conversation_id = ?previous_conversation_id,
                "channel session returned to home conversation"
            );
            return Ok(ReturnToHomeResult {
                session: updated,
                was_handed_off,
                previous_conversation_id,
            });
        }

        // Home conversation was previously recorded via handoff, then deleted
        // (ON DELETE SET NULL). Clear the active specialist binding so the next
        // message creates a fresh home conversation.
        if existing.handoff_updated_at.is_some() {
            let was_handed_off = existing.conversation_id.is_some();
            let previous_conversation_id = existing.conversation_id.clone();
            let updated = self
                .repo
                .update_session_handoff(
                    owner_user_id,
                    session_id,
                    &UpdateSessionHandoffParams {
                        conversation_id: None,
                        home_conversation_id: None,
                        backfill_home_from_current: false,
                        idle_return_secs: None,
                        handoff_updated_at: Some(now),
                        last_activity: now,
                    },
                )
                .await?;
            info!(
                session_id = %updated.id,
                was_handed_off,
                previous_conversation_id = ?previous_conversation_id,
                "channel session cleared after home conversation deletion"
            );
            return Ok(ReturnToHomeResult {
                session: updated,
                was_handed_off,
                previous_conversation_id,
            });
        }

        // Legacy session that has never been handed off: backfill home_conversation_id
        // from conversation_id when present.
        if let Some(current_id) = existing.conversation_id.clone() {
            let updated = self
                .repo
                .update_session_handoff(
                    owner_user_id,
                    session_id,
                    &UpdateSessionHandoffParams {
                        conversation_id: Some(current_id.clone()),
                        home_conversation_id: Some(current_id),
                        backfill_home_from_current: false,
                        idle_return_secs: None,
                        handoff_updated_at: existing.handoff_updated_at,
                        last_activity: now,
                    },
                )
                .await?;
            return Ok(ReturnToHomeResult {
                session: updated,
                was_handed_off: false,
                previous_conversation_id: None,
            });
        }

        Ok(ReturnToHomeResult {
            session: existing,
            was_handed_off: false,
            previous_conversation_id: None,
        })
    }

    /// Resolves (or creates) a session for an inbound user message, performing the
    /// lazy idle auto-return check **before** updating `last_activity`.
    ///
    /// Auto-returns to `home_conversation_id` when all of the following hold:
    /// 1. `conversation_id != home_conversation_id`
    /// 2. `idle_return_secs > 0` and `(now - prev_last_activity) > idle_return_secs * 1000`
    /// 3. `!is_claimed(conversation_id)` (never preempts a specialist mid-turn)
    #[allow(clippy::too_many_arguments)]
    pub async fn resolve_session_for_inbound_message<F>(
        &self,
        owner_user_id: &str,
        user_id: &str,
        chat_id: &str,
        agent_type: &str,
        workspace: Option<&str>,
        now: TimestampMs,
        is_claimed: F,
    ) -> Result<AssistantSessionRow, ChannelError>
    where
        F: Fn(&str) -> bool,
    {
        let Some(existing) = self
            .repo
            .get_session_by_user_chat(owner_user_id, user_id, chat_id)
            .await?
        else {
            return self
                .get_or_create_session(owner_user_id, user_id, chat_id, agent_type, workspace)
                .await;
        };

        let prev_last_activity = existing.last_activity;
        let should_idle_return = match (existing.conversation_id.as_deref(), existing.idle_return_secs) {
            (Some(current_conv), Some(idle_secs)) if is_handed_off(&existing) && idle_secs > 0 => {
                let threshold_ms = idle_secs.saturating_mul(1000);
                let idle_ms = now.saturating_sub(prev_last_activity);
                if idle_ms > threshold_ms {
                    if is_claimed(current_conv) {
                        debug!(
                            session_id = %existing.id,
                            conversation_id = %current_conv,
                            idle_ms,
                            threshold_ms,
                            "skipping lazy idle auto-return: target conversation is currently claimed"
                        );
                        false
                    } else {
                        info!(
                            session_id = %existing.id,
                            from_conversation_id = %current_conv,
                            home_conversation_id = ?existing.home_conversation_id,
                            idle_ms,
                            threshold_ms,
                            "lazy idle auto-return triggered before routing inbound message"
                        );
                        true
                    }
                } else {
                    false
                }
            }
            _ => false,
        };

        if should_idle_return {
            let outcome = self.return_to_home_at(owner_user_id, &existing.id, now).await?;
            return Ok(outcome.session);
        }

        self.repo
            .update_session_activity(owner_user_id, &existing.id, now)
            .await?;
        Ok(AssistantSessionRow {
            last_activity: now,
            ..existing
        })
    }

    /// Best-effort updates `last_activity` if the session is still bound to
    /// `expected_conversation_id`.
    ///
    /// Used after an outbound specialist turn finishes (via stream relay or
    /// `channel send`) so that an immediate user follow-up after a long-running
    /// specialist task does not spuriously trip lazy idle auto-return.
    pub async fn touch_activity_if_bound(
        &self,
        owner_user_id: &str,
        session_id: &str,
        expected_conversation_id: &str,
    ) -> Result<bool, ChannelError> {
        self.touch_activity_if_bound_at(owner_user_id, session_id, expected_conversation_id, now_ms())
            .await
    }

    /// Deterministic timestamp variant of [`Self::touch_activity_if_bound`].
    pub async fn touch_activity_if_bound_at(
        &self,
        owner_user_id: &str,
        session_id: &str,
        expected_conversation_id: &str,
        now: TimestampMs,
    ) -> Result<bool, ChannelError> {
        let Some(existing) = self.repo.get_session(owner_user_id, session_id).await? else {
            return Ok(false);
        };
        if existing.conversation_id.as_deref() != Some(expected_conversation_id) {
            return Ok(false);
        }
        self.repo
            .update_session_activity(owner_user_id, session_id, now)
            .await?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aionui_common::TimestampMs;
    use aionui_db::models::{AssistantSessionRow, AssistantUserRow, ChannelPluginRow, PairingCodeRow};
    use aionui_db::{DbError, IChannelRepository, UpdatePluginStatusParams};
    use std::sync::Mutex;

    // ── Mock IChannelRepository ────────────────────────────────────────
    const OWNER_ID: &str = "owner-test";

    struct MockRepo {
        sessions: Mutex<Vec<AssistantSessionRow>>,
    }

    impl MockRepo {
        fn new() -> Self {
            Self {
                sessions: Mutex::new(Vec::new()),
            }
        }

        fn get_sessions(&self) -> Vec<AssistantSessionRow> {
            self.sessions.lock().unwrap().clone()
        }
    }

    #[async_trait::async_trait]
    impl IChannelRepository for MockRepo {
        // -- Plugin CRUD (unused stubs) --
        async fn get_all_plugins(&self, _owner_user_id: &str) -> Result<Vec<ChannelPluginRow>, DbError> {
            Ok(vec![])
        }
        async fn get_plugin(&self, _owner_user_id: &str, _id: &str) -> Result<Option<ChannelPluginRow>, DbError> {
            Ok(None)
        }
        async fn upsert_plugin(&self, _owner_user_id: &str, _row: &ChannelPluginRow) -> Result<(), DbError> {
            Ok(())
        }
        async fn update_plugin_status(
            &self,
            _owner_user_id: &str,
            _id: &str,
            _params: &UpdatePluginStatusParams,
        ) -> Result<(), DbError> {
            Ok(())
        }
        async fn delete_plugin(&self, _owner_user_id: &str, _id: &str) -> Result<(), DbError> {
            Ok(())
        }

        // -- User CRUD (unused stubs) --
        async fn get_all_users(&self, _owner_user_id: &str) -> Result<Vec<AssistantUserRow>, DbError> {
            Ok(vec![])
        }
        async fn get_user_by_platform(
            &self,
            _owner_user_id: &str,
            _platform_user_id: &str,
            _platform_type: &str,
        ) -> Result<Option<AssistantUserRow>, DbError> {
            Ok(None)
        }
        async fn create_user(&self, _owner_user_id: &str, _row: &AssistantUserRow) -> Result<(), DbError> {
            Ok(())
        }
        async fn update_user_last_active(
            &self,
            _owner_user_id: &str,
            _id: &str,
            _last_active: TimestampMs,
        ) -> Result<(), DbError> {
            Ok(())
        }
        async fn delete_user(&self, _owner_user_id: &str, _id: &str) -> Result<(), DbError> {
            Ok(())
        }

        // -- Session CRUD --
        async fn get_all_sessions(&self, _owner_user_id: &str) -> Result<Vec<AssistantSessionRow>, DbError> {
            Ok(self.sessions.lock().unwrap().clone())
        }

        async fn get_session(&self, _owner_user_id: &str, id: &str) -> Result<Option<AssistantSessionRow>, DbError> {
            let sessions = self.sessions.lock().unwrap();
            Ok(sessions.iter().find(|s| s.id == id).cloned())
        }

        async fn get_session_by_user_chat(
            &self,
            _owner_user_id: &str,
            user_id: &str,
            chat_id: &str,
        ) -> Result<Option<AssistantSessionRow>, DbError> {
            let sessions = self.sessions.lock().unwrap();
            Ok(sessions
                .iter()
                .find(|s| s.user_id == user_id && s.chat_id.as_deref() == Some(chat_id))
                .cloned())
        }

        async fn get_or_create_session(
            &self,
            _owner_user_id: &str,
            user_id: &str,
            chat_id: &str,
            new_row: &AssistantSessionRow,
        ) -> Result<AssistantSessionRow, DbError> {
            let mut sessions = self.sessions.lock().unwrap();
            // Look for existing session by user_id + chat_id
            if let Some(existing) = sessions
                .iter_mut()
                .find(|s| s.user_id == user_id && s.chat_id.as_deref() == Some(chat_id))
            {
                existing.last_activity = new_row.last_activity;
                return Ok(existing.clone());
            }
            // Create new
            sessions.push(new_row.clone());
            Ok(new_row.clone())
        }

        async fn update_session_activity(
            &self,
            _owner_user_id: &str,
            id: &str,
            last_activity: TimestampMs,
        ) -> Result<(), DbError> {
            let mut sessions = self.sessions.lock().unwrap();
            if let Some(s) = sessions.iter_mut().find(|s| s.id == id) {
                s.last_activity = last_activity;
                Ok(())
            } else {
                Err(DbError::NotFound(id.into()))
            }
        }

        async fn update_session_conversation(
            &self,
            _owner_user_id: &str,
            id: &str,
            conversation_id: &str,
        ) -> Result<(), DbError> {
            let mut sessions = self.sessions.lock().unwrap();
            if let Some(s) = sessions.iter_mut().find(|s| s.id == id) {
                s.conversation_id = Some(conversation_id.to_owned());
                if s.home_conversation_id.is_none() {
                    s.home_conversation_id = Some(conversation_id.to_owned());
                }
                s.last_activity = aionui_common::now_ms();
                Ok(())
            } else {
                Err(DbError::NotFound(id.into()))
            }
        }

        async fn update_session_handoff(
            &self,
            _owner_user_id: &str,
            id: &str,
            params: &UpdateSessionHandoffParams,
        ) -> Result<AssistantSessionRow, DbError> {
            let mut sessions = self.sessions.lock().unwrap();
            if let Some(s) = sessions.iter_mut().find(|s| s.id == id) {
                if params.backfill_home_from_current {
                    s.home_conversation_id = params
                        .home_conversation_id
                        .clone()
                        .or_else(|| s.home_conversation_id.clone())
                        .or_else(|| s.conversation_id.clone());
                } else {
                    s.home_conversation_id = params.home_conversation_id.clone();
                }
                s.conversation_id = params.conversation_id.clone();
                s.idle_return_secs = params.idle_return_secs;
                s.handoff_updated_at = params.handoff_updated_at;
                s.last_activity = params.last_activity;
                Ok(s.clone())
            } else {
                Err(DbError::NotFound(id.into()))
            }
        }

        async fn update_session_agent_type(
            &self,
            _owner_user_id: &str,
            id: &str,
            agent_type: &str,
        ) -> Result<(), DbError> {
            let mut sessions = self.sessions.lock().unwrap();
            if let Some(s) = sessions.iter_mut().find(|s| s.id == id) {
                s.agent_type = agent_type.to_owned();
                s.last_activity = aionui_common::now_ms();
                Ok(())
            } else {
                Err(DbError::NotFound(id.into()))
            }
        }

        async fn delete_sessions_by_user(&self, _owner_user_id: &str, user_id: &str) -> Result<(), DbError> {
            let mut sessions = self.sessions.lock().unwrap();
            sessions.retain(|s| s.user_id != user_id);
            Ok(())
        }

        async fn delete_session_by_user_chat(
            &self,
            _owner_user_id: &str,
            user_id: &str,
            chat_id: &str,
        ) -> Result<(), DbError> {
            let mut sessions = self.sessions.lock().unwrap();
            sessions.retain(|s| !(s.user_id == user_id && s.chat_id.as_deref() == Some(chat_id)));
            Ok(())
        }

        // -- Pairing codes (unused stubs) --
        async fn create_pairing(&self, _owner_user_id: &str, _row: &PairingCodeRow) -> Result<(), DbError> {
            Ok(())
        }
        async fn get_pending_pairings(&self, _owner_user_id: &str) -> Result<Vec<PairingCodeRow>, DbError> {
            Ok(vec![])
        }
        async fn get_pairing_by_code(
            &self,
            _owner_user_id: &str,
            _code: &str,
        ) -> Result<Option<PairingCodeRow>, DbError> {
            Ok(None)
        }
        async fn update_pairing_status(&self, _owner_user_id: &str, _code: &str, _status: &str) -> Result<(), DbError> {
            Ok(())
        }
        async fn cleanup_expired_pairings(&self, _owner_user_id: &str, _now: TimestampMs) -> Result<u64, DbError> {
            Ok(0)
        }
    }

    fn make_manager() -> (SessionManager, Arc<MockRepo>) {
        let repo = Arc::new(MockRepo::new());
        let mgr = SessionManager::new(repo.clone());
        (mgr, repo)
    }

    // ── get_or_create_session ──────────────────────────────────────────

    #[tokio::test]
    async fn creates_new_session() {
        let (mgr, repo) = make_manager();
        let session = mgr
            .get_or_create_session(OWNER_ID, "user1", "chat1", "gemini", None)
            .await
            .unwrap();

        assert_eq!(session.user_id, "user1");
        assert_eq!(session.chat_id.as_deref(), Some("chat1"));
        assert_eq!(session.agent_type, "gemini");
        assert!(session.conversation_id.is_none());

        let all = repo.get_sessions();
        assert_eq!(all.len(), 1);
    }

    #[tokio::test]
    async fn reuses_existing_session_for_same_user_chat() {
        let (mgr, repo) = make_manager();

        let s1 = mgr
            .get_or_create_session(OWNER_ID, "user1", "chat1", "gemini", None)
            .await
            .unwrap();
        let s2 = mgr
            .get_or_create_session(OWNER_ID, "user1", "chat1", "gemini", None)
            .await
            .unwrap();

        assert_eq!(s1.id, s2.id);
        assert_eq!(repo.get_sessions().len(), 1);
    }

    #[tokio::test]
    async fn different_chats_get_different_sessions() {
        let (mgr, repo) = make_manager();

        let s1 = mgr
            .get_or_create_session(OWNER_ID, "user1", "chatA", "acp", None)
            .await
            .unwrap();
        let s2 = mgr
            .get_or_create_session(OWNER_ID, "user1", "chatB", "acp", None)
            .await
            .unwrap();

        assert_ne!(s1.id, s2.id);
        assert_eq!(repo.get_sessions().len(), 2);
    }

    #[tokio::test]
    async fn different_users_same_chat_get_different_sessions() {
        let (mgr, repo) = make_manager();

        let s1 = mgr
            .get_or_create_session(OWNER_ID, "user1", "chat1", "gemini", None)
            .await
            .unwrap();
        let s2 = mgr
            .get_or_create_session(OWNER_ID, "user2", "chat1", "gemini", None)
            .await
            .unwrap();

        assert_ne!(s1.id, s2.id);
        assert_eq!(repo.get_sessions().len(), 2);
    }

    #[tokio::test]
    async fn session_with_workspace() {
        let (mgr, _repo) = make_manager();
        let session = mgr
            .get_or_create_session(OWNER_ID, "u1", "c1", "acp", Some("/workspace"))
            .await
            .unwrap();

        assert_eq!(session.workspace.as_deref(), Some("/workspace"));
    }

    // ── get_active_sessions ────────────────────────────────────────────

    #[tokio::test]
    async fn get_active_sessions_empty() {
        let (mgr, _repo) = make_manager();
        let sessions = mgr.get_active_sessions(OWNER_ID).await.unwrap();
        assert!(sessions.is_empty());
    }

    #[tokio::test]
    async fn get_active_sessions_returns_all() {
        let (mgr, _repo) = make_manager();
        mgr.get_or_create_session(OWNER_ID, "u1", "c1", "gemini", None)
            .await
            .unwrap();
        mgr.get_or_create_session(OWNER_ID, "u2", "c2", "acp", None)
            .await
            .unwrap();

        let sessions = mgr.get_active_sessions(OWNER_ID).await.unwrap();
        assert_eq!(sessions.len(), 2);
    }

    // ── cleanup_user_sessions ──────────────────────────────────────────

    #[tokio::test]
    async fn cleanup_removes_user_sessions() {
        let (mgr, repo) = make_manager();
        mgr.get_or_create_session(OWNER_ID, "u1", "c1", "gemini", None)
            .await
            .unwrap();
        mgr.get_or_create_session(OWNER_ID, "u1", "c2", "gemini", None)
            .await
            .unwrap();
        mgr.get_or_create_session(OWNER_ID, "u2", "c1", "acp", None)
            .await
            .unwrap();

        mgr.cleanup_user_sessions(OWNER_ID, "u1").await.unwrap();

        let sessions = repo.get_sessions();
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].user_id, "u2");
    }

    #[tokio::test]
    async fn cleanup_noop_for_unknown_user() {
        let (mgr, repo) = make_manager();
        mgr.get_or_create_session(OWNER_ID, "u1", "c1", "gemini", None)
            .await
            .unwrap();

        mgr.cleanup_user_sessions(OWNER_ID, "u999").await.unwrap();

        assert_eq!(repo.get_sessions().len(), 1);
    }

    // ── bind_conversation ──────────────────────────────────────────────

    #[tokio::test]
    async fn bind_conversation_persists_conversation_id() {
        let (mgr, repo) = make_manager();
        let session = mgr
            .get_or_create_session(OWNER_ID, "u1", "c1", "acp", None)
            .await
            .unwrap();
        assert!(session.conversation_id.is_none());

        mgr.bind_conversation(OWNER_ID, &session.id, "conv_123").await.unwrap();

        let updated = repo.get_sessions().into_iter().find(|s| s.id == session.id).unwrap();
        assert_eq!(updated.conversation_id.as_deref(), Some("conv_123"));
    }

    #[tokio::test]
    async fn bind_conversation_not_found() {
        let (mgr, _repo) = make_manager();
        let err = mgr.bind_conversation(OWNER_ID, "nonexistent", "conv_123").await;
        assert!(err.is_err());
    }

    // ── reset_session ─────────────────────────────────────────────────

    #[tokio::test]
    async fn reset_session_creates_fresh_session() {
        let (mgr, repo) = make_manager();
        let s1 = mgr
            .get_or_create_session(OWNER_ID, "u1", "c1", "gemini", None)
            .await
            .unwrap();

        let s2 = mgr.reset_session(OWNER_ID, "u1", "c1", "gemini", None).await.unwrap();

        // New session should have a different ID
        assert_ne!(s1.id, s2.id);
        assert_eq!(s2.user_id, "u1");
        assert_eq!(s2.chat_id.as_deref(), Some("c1"));
        assert!(s2.conversation_id.is_none());

        // Only 1 session should exist (old one deleted)
        assert_eq!(repo.get_sessions().len(), 1);
    }

    #[tokio::test]
    async fn reset_session_noop_when_no_existing() {
        let (mgr, repo) = make_manager();
        let session = mgr.reset_session(OWNER_ID, "u1", "c1", "acp", None).await.unwrap();

        assert_eq!(session.user_id, "u1");
        assert_eq!(repo.get_sessions().len(), 1);
    }

    // ── update_agent_type ─────────────────────────────────────────────

    #[tokio::test]
    async fn update_agent_type_persists() {
        let (mgr, repo) = make_manager();
        let session = mgr
            .get_or_create_session(OWNER_ID, "u1", "c1", "gemini", None)
            .await
            .unwrap();
        assert_eq!(session.agent_type, "gemini");

        mgr.update_agent_type(OWNER_ID, &session.id, "acp").await.unwrap();

        let updated = repo.get_sessions().into_iter().find(|s| s.id == session.id).unwrap();
        assert_eq!(updated.agent_type, "acp");
    }

    #[tokio::test]
    async fn update_agent_type_not_found() {
        let (mgr, _repo) = make_manager();
        let err = mgr.update_agent_type(OWNER_ID, "nonexistent", "acp").await;
        assert!(err.is_err());
    }

    // ── handoff / return / lazy idle auto-return ─────────────────────

    #[tokio::test]
    async fn bind_conversation_sets_home_conversation_id_once() {
        let (mgr, repo) = make_manager();
        let session = mgr
            .get_or_create_session(OWNER_ID, "u1", "c1", "acp", None)
            .await
            .unwrap();

        mgr.bind_conversation(OWNER_ID, &session.id, "conv_home").await.unwrap();
        let first = repo.get_sessions().into_iter().find(|s| s.id == session.id).unwrap();
        assert_eq!(first.conversation_id.as_deref(), Some("conv_home"));
        assert_eq!(first.home_conversation_id.as_deref(), Some("conv_home"));
        assert!(!is_handed_off(&first));

        mgr.bind_conversation(OWNER_ID, &session.id, "conv_other")
            .await
            .unwrap();
        let second = repo.get_sessions().into_iter().find(|s| s.id == session.id).unwrap();
        assert_eq!(second.conversation_id.as_deref(), Some("conv_other"));
        assert_eq!(second.home_conversation_id.as_deref(), Some("conv_home"));
        assert!(is_handed_off(&second));
    }

    #[tokio::test]
    async fn handoff_and_return_lifecycle() {
        let (mgr, _repo) = make_manager();
        let session = mgr
            .get_or_create_session(OWNER_ID, "u1", "c1", "acp", None)
            .await
            .unwrap();
        mgr.bind_conversation(OWNER_ID, &session.id, "conv_home").await.unwrap();

        let t1 = 1_700_000_000_000_i64;
        let handed = mgr
            .handoff_to_at(OWNER_ID, &session.id, "conv_spec", Some(300), t1)
            .await
            .unwrap();
        assert_eq!(handed.conversation_id.as_deref(), Some("conv_spec"));
        assert_eq!(handed.home_conversation_id.as_deref(), Some("conv_home"));
        assert_eq!(handed.idle_return_secs, Some(300));
        assert_eq!(handed.handoff_updated_at, Some(t1));
        assert!(is_handed_off(&handed));

        let t2 = t1 + 5_000;
        let ret = mgr.return_to_home_at(OWNER_ID, &session.id, t2).await.unwrap();
        assert!(ret.was_handed_off);
        assert_eq!(ret.previous_conversation_id.as_deref(), Some("conv_spec"));
        assert_eq!(ret.session.conversation_id.as_deref(), Some("conv_home"));
        assert_eq!(ret.session.home_conversation_id.as_deref(), Some("conv_home"));
        assert_eq!(ret.session.idle_return_secs, None);
        assert_eq!(ret.session.handoff_updated_at, Some(t2));
        assert!(!is_handed_off(&ret.session));

        // Returning again when already at home is idempotent and reports was_handed_off = false.
        let ret2 = mgr.return_to_home_at(OWNER_ID, &session.id, t2 + 1000).await.unwrap();
        assert!(!ret2.was_handed_off);
        assert_eq!(ret2.previous_conversation_id, None);
        assert_eq!(ret2.session.conversation_id.as_deref(), Some("conv_home"));
    }

    #[tokio::test]
    async fn lazy_idle_auto_return_triggers_only_when_expired_and_unclaimed() {
        let (mgr, _repo) = make_manager();
        let session = mgr
            .get_or_create_session(OWNER_ID, "u1", "c1", "acp", None)
            .await
            .unwrap();
        mgr.bind_conversation(OWNER_ID, &session.id, "conv_home").await.unwrap();

        let t0 = 1_700_000_000_000_i64;
        mgr.handoff_to_at(OWNER_ID, &session.id, "conv_spec", Some(60), t0)
            .await
            .unwrap();

        // Exact boundary (60_000ms == 60 * 1000) does NOT auto-return (strict `>`).
        let at_boundary = mgr
            .resolve_session_for_inbound_message(OWNER_ID, "u1", "c1", "acp", None, t0 + 60_000, |_| false)
            .await
            .unwrap();
        assert_eq!(at_boundary.conversation_id.as_deref(), Some("conv_spec"));
        assert_eq!(at_boundary.last_activity, t0 + 60_000);

        // Past idle timeout (60_001ms after last_activity) BUT target is claimed -> does NOT preempt!
        let while_claimed = mgr
            .resolve_session_for_inbound_message(OWNER_ID, "u1", "c1", "acp", None, t0 + 60_000 + 60_001, |cid| {
                cid == "conv_spec"
            })
            .await
            .unwrap();
        assert_eq!(while_claimed.conversation_id.as_deref(), Some("conv_spec"));
        assert_eq!(while_claimed.last_activity, t0 + 120_001);

        // Past idle timeout and unclaimed -> auto-returns to home!
        let auto_returned = mgr
            .resolve_session_for_inbound_message(OWNER_ID, "u1", "c1", "acp", None, t0 + 120_001 + 60_001, |_| false)
            .await
            .unwrap();
        assert_eq!(auto_returned.conversation_id.as_deref(), Some("conv_home"));
        assert_eq!(auto_returned.home_conversation_id.as_deref(), Some("conv_home"));
        assert_eq!(auto_returned.idle_return_secs, None);
        assert_eq!(auto_returned.handoff_updated_at, Some(t0 + 180_002));
        assert!(!is_handed_off(&auto_returned));
    }

    #[tokio::test]
    async fn lazy_idle_auto_return_disabled_when_idle_return_secs_is_none() {
        let (mgr, _repo) = make_manager();
        let session = mgr
            .get_or_create_session(OWNER_ID, "u1", "c1", "acp", None)
            .await
            .unwrap();
        mgr.bind_conversation(OWNER_ID, &session.id, "conv_home").await.unwrap();

        let t0 = 1_700_000_000_000_i64;
        mgr.handoff_to_at(OWNER_ID, &session.id, "conv_spec", None, t0)
            .await
            .unwrap();

        let later = mgr
            .resolve_session_for_inbound_message(OWNER_ID, "u1", "c1", "acp", None, t0 + 86_400_000, |_| false)
            .await
            .unwrap();
        assert_eq!(later.conversation_id.as_deref(), Some("conv_spec"));
    }

    #[tokio::test]
    async fn legacy_session_without_home_conversation_id_handled_gracefully() {
        let (mgr, repo) = make_manager();
        let t0 = 1_700_000_000_000_i64;
        repo.sessions.lock().unwrap().push(AssistantSessionRow {
            id: "legacy-1".into(),
            user_id: "u1".into(),
            agent_type: "acp".into(),
            conversation_id: Some("conv_legacy".into()),
            workspace: None,
            chat_id: Some("c1".into()),
            created_at: t0,
            last_activity: t0,
            home_conversation_id: None,
            idle_return_secs: None,
            handoff_updated_at: None,
        });

        // Normal inbound message works cleanly without disturbing legacy binding.
        let resolved = mgr
            .resolve_session_for_inbound_message(OWNER_ID, "u1", "c1", "acp", None, t0 + 10_000, |_| false)
            .await
            .unwrap();
        assert_eq!(resolved.conversation_id.as_deref(), Some("conv_legacy"));

        // Handing off a legacy session backfills home_conversation_id from the prior conversation_id.
        let handed = mgr
            .handoff_to_at(OWNER_ID, "legacy-1", "conv_spec", Some(120), t0 + 20_000)
            .await
            .unwrap();
        assert_eq!(handed.home_conversation_id.as_deref(), Some("conv_legacy"));
        assert_eq!(handed.conversation_id.as_deref(), Some("conv_spec"));
    }

    #[tokio::test]
    async fn deleted_home_session_reports_handed_off_and_supports_lazy_idle_return() {
        let (mgr, repo) = make_manager();
        let t0 = 1_700_000_000_000_i64;
        // Simulate home_conversation_id cleared by ON DELETE SET NULL after handoff.
        repo.sessions.lock().unwrap().push(AssistantSessionRow {
            id: "deleted-home-1".into(),
            user_id: "u1".into(),
            agent_type: "acp".into(),
            conversation_id: Some("conv_spec".into()),
            workspace: None,
            chat_id: Some("c1".into()),
            created_at: t0,
            last_activity: t0,
            home_conversation_id: None,
            idle_return_secs: Some(60),
            handoff_updated_at: Some(t0),
        });

        let row = repo.sessions.lock().unwrap()[0].clone();
        assert!(is_handed_off(&row));

        // Direct return_to_home_at also reports previous_conversation_id = Some("conv_spec").
        let ret = mgr
            .return_to_home_at(OWNER_ID, "deleted-home-1", t0 + 10_000)
            .await
            .unwrap();
        assert!(ret.was_handed_off);
        assert_eq!(ret.previous_conversation_id.as_deref(), Some("conv_spec"));
        assert_eq!(ret.session.conversation_id, None);
        assert!(!is_handed_off(&ret.session));

        // Re-seed deleted-home handed-off state to verify lazy idle auto-return too.
        {
            let mut sessions = repo.sessions.lock().unwrap();
            sessions[0].conversation_id = Some("conv_spec".into());
            sessions[0].idle_return_secs = Some(60);
            sessions[0].last_activity = t0;
            sessions[0].handoff_updated_at = Some(t0);
        }

        // After idle timeout with no active turn claim, lazy auto-return clears conversation_id
        // so the next inbound message creates a fresh home conversation.
        let resolved = mgr
            .resolve_session_for_inbound_message(OWNER_ID, "u1", "c1", "acp", None, t0 + 60_001, |_| false)
            .await
            .unwrap();
        assert_eq!(resolved.conversation_id, None);
        assert_eq!(resolved.home_conversation_id, None);
        assert_eq!(resolved.idle_return_secs, None);
        assert!(!is_handed_off(&resolved));
    }

    #[tokio::test]
    async fn touch_activity_if_bound_prevents_spurious_idle_return_after_long_specialist_turn() {
        let (mgr, _repo) = make_manager();
        let session = mgr
            .get_or_create_session(OWNER_ID, "u1", "c1", "acp", None)
            .await
            .unwrap();
        mgr.bind_conversation(OWNER_ID, &session.id, "conv_home").await.unwrap();

        let t0 = 1_700_000_000_000_i64;
        mgr.handoff_to_at(OWNER_ID, &session.id, "conv_spec", Some(300), t0)
            .await
            .unwrap();

        // Specialist works for 6 minutes (> 300s idle_return_secs) and finishes replying at t0 + 360s.
        let touched = mgr
            .touch_activity_if_bound_at(OWNER_ID, &session.id, "conv_spec", t0 + 360_000)
            .await
            .unwrap();
        assert!(touched);

        // User follows up 10 seconds later -> must STAY on conv_spec!
        let follow_up = mgr
            .resolve_session_for_inbound_message(OWNER_ID, "u1", "c1", "acp", None, t0 + 370_000, |_| false)
            .await
            .unwrap();
        assert_eq!(follow_up.conversation_id.as_deref(), Some("conv_spec"));

        // Touching for an unrelated/stale conversation must be a no-op.
        let ignored = mgr
            .touch_activity_if_bound_at(OWNER_ID, &session.id, "conv_stale", t0 + 999_000)
            .await
            .unwrap();
        assert!(!ignored);
        let stored = mgr.get_session_by_id(OWNER_ID, &session.id).await.unwrap().unwrap();
        assert_eq!(stored.last_activity, t0 + 370_000);
    }
}
