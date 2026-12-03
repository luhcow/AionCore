//! The single service implementation behind BOTH mentionable routes.
//!
//! `GET /api/session-messages/mentionable` (user auth, for the `@@` picker) and
//! `GET /api/runtime/session-messages/targets` (runtime token, for the agent's
//! `session list`) differ ONLY in their auth channel. Filtering and ranking
//! live here so the two cannot drift.

use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use aionui_api_types::{SessionMentionTarget, SessionMentionableQuery, SessionMentionableResponse};
use aionui_common::TimestampMs;
use aionui_conversation::session_mentions::team_id_from_extra_str;
use aionui_db::models::User;
use aionui_db::{IConversationRepository, IUserRepository, MentionableCandidatesParams, UserStatus};
use aionui_project::ProjectService;
use tracing::warn;

use crate::error::SessionMessageError;

/// Hard cap on a single page, so a caller cannot ask for the whole table.
const MAX_LIMIT: u32 = 50;
const DEFAULT_LIMIT: u32 = 20;
/// Rows read beyond the requested page size per round trip, so a few
/// hard-filtered rows inside the window do not cost a second query.
const SCAN_SLACK: u32 = 10;
/// Round-trip ceiling for one request. Without it, a user whose highest-ranked
/// conversations are all team-owned would walk the entire table in one call.
const MAX_SCANS: usize = 5;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TargetCandidate {
    pub id: String,
    pub name: String,
    pub project_id: Option<String>,
    pub modified_at: TimestampMs,
}

/// Read a page cursor.
///
/// The cursor is an offset into the ranked order rather than a row id: the
/// ranking keys (search tier, same-project) are request-scoped, so no single
/// row id identifies a stable resume point.
///
/// Unparsable input restarts from the top instead of failing the request. A
/// picker that returns nothing is worse than one that repeats its first page,
/// and the only ways to get here are a client bug or a cursor minted by a build
/// that handed back conversation ids.
fn parse_cursor(cursor: Option<&str>) -> u32 {
    let Some(raw) = cursor.map(str::trim).filter(|value| !value.is_empty()) else {
        return 0;
    };
    raw.parse().unwrap_or_else(|_| {
        warn!(
            cursor = raw,
            "mentionable list: unparsable cursor, restarting from the first page"
        );
        0
    })
}

#[derive(Debug, Clone)]
struct CrossUserCandidate {
    id: String,
    name: String,
    project_id: Option<String>,
    modified_at: TimestampMs,
    owner_user_id: String,
    owner_label: Option<String>,
}

fn user_display_label(user: &User) -> String {
    user.username
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .or_else(|| user.email.as_deref().map(str::trim).filter(|value| !value.is_empty()))
        .unwrap_or(user.id.as_str())
        .to_owned()
}

pub struct MentionableTargets {
    conversation_repo: Arc<dyn IConversationRepository>,
    project_service: Arc<ProjectService>,
    pub user_repo: Option<Arc<dyn IUserRepository>>,
    high_trust_collab: bool,
}

impl MentionableTargets {
    pub fn new(conversation_repo: Arc<dyn IConversationRepository>, project_service: Arc<ProjectService>) -> Self {
        Self {
            conversation_repo,
            project_service,
            user_repo: None,
            high_trust_collab: crate::is_high_trust_collab(),
        }
    }

    pub fn with_user_repo(mut self, user_repo: Arc<dyn IUserRepository>) -> Self {
        self.user_repo = Some(user_repo);
        self
    }

    pub fn with_high_trust_collab(mut self, enabled: bool) -> Self {
        self.high_trust_collab = enabled;
        self
    }

    /// One ranked page of mentionable conversations.
    ///
    /// Ranking (design §5.3) happens in the DB query, not here: sorting an
    /// already-truncated recency page can only reorder the newest N rows, so a
    /// name match or a same-project conversation outside that window would stay
    /// invisible however highly it ranks. What remains for this layer is the
    /// pair of hard filters whose predicates live in Rust — the caller's own
    /// conversation, and team-owned rows (via the shared
    /// `team_id_from_extra_str`, so this cannot drift from the send boundary's
    /// check). Deleted rows need no filter: conversations are hard-deleted.
    ///
    /// Those filters punch holes in the DB page, so the scan reads past them
    /// (`SCAN_SLACK`, repeated up to `MAX_SCANS` times) and the returned cursor
    /// counts SCANNED rows. A page that would otherwise shrink to a couple of
    /// rows — or to none — still comes back full.
    pub async fn list(
        &self,
        user_id: &str,
        current_conversation_id: &str,
        query: &SessionMentionableQuery,
    ) -> Result<SessionMentionableResponse, SessionMessageError> {
        let limit = query.limit.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT) as usize;
        // A blank search term is "no search term", not "match nothing".
        let name_query = query
            .q
            .as_deref()
            .map(str::trim)
            .filter(|term| !term.is_empty())
            .map(str::to_owned);

        // `project_id` narrows the result set. It is advertised on both outlets
        // (the `@@` picker and `session list`'s descriptor schema), so ignoring
        // it would hand a caller that scoped by project the unscoped list with
        // no way to tell.
        let project_scope = query
            .project_id
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(str::to_owned);

        // Narrowing to one id answers "is this still a legal target?" — the UI
        // asks before mentioning a conversation off an old message, since a `@@`
        // reference is atomic and a stale one fails the whole send. It runs
        // through the same filters as any other page, so the answer is the
        // picker's own.
        let id_scope = query
            .id
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(str::to_owned);

        // The project of the conversation the picker sits in decides the
        // same-project grouping, so it must be known BEFORE the scan — it is a
        // sort key of the query now.
        let current_project_id = self
            .conversation_repo
            .get(user_id, current_conversation_id)
            .await
            .ok()
            .flatten()
            .and_then(|row| row.project_id);

        if self.high_trust_collab
            && let Some(user_repo) = &self.user_repo
        {
            return self
                .list_cross_user(
                    user_id,
                    current_conversation_id,
                    current_project_id,
                    name_query,
                    project_scope,
                    id_scope,
                    limit,
                    parse_cursor(query.cursor.as_deref()),
                    user_repo.as_ref(),
                )
                .await;
        }

        let scan_limit = limit as u32 + SCAN_SLACK;
        let mut offset = parse_cursor(query.cursor.as_deref());
        let mut kept: Vec<TargetCandidate> = Vec::with_capacity(limit);
        let mut exhausted = false;

        for _ in 0..MAX_SCANS {
            let rows = self
                .conversation_repo
                .list_mentionable_candidates(
                    user_id,
                    &MentionableCandidatesParams {
                        project_id: current_project_id.clone(),
                        filter_project_id: project_scope.clone(),
                        id: id_scope.clone(),
                        name_query: name_query.clone(),
                        limit: scan_limit,
                        offset,
                    },
                )
                .await
                .map_err(|error| SessionMessageError::TransportUnavailable {
                    reason: error.to_string(),
                })?;
            let scanned = rows.len() as u32;

            for row in rows {
                // Counts scanned rows, not kept ones, so the next page resumes
                // past the holes the hard filters just punched.
                offset += 1;
                if row.id == current_conversation_id {
                    continue;
                }
                if team_id_from_extra_str(&row.extra).is_some() {
                    continue;
                }
                kept.push(TargetCandidate {
                    id: row.id,
                    name: row.name,
                    project_id: row.project_id,
                    modified_at: row.updated_at,
                });
                if kept.len() == limit {
                    break;
                }
            }

            if kept.len() == limit {
                break;
            }
            // A short read is the only proof the table ran out.
            if scanned < scan_limit {
                exhausted = true;
                break;
            }
        }

        // Anything short of a proven-exhausted scan may have more behind it,
        // whether the page filled or `MAX_SCANS` cut it short.
        let next_cursor = (!exhausted).then(|| offset.to_string());
        let project_names = self.resolve_project_names(user_id, &kept).await;

        Ok(SessionMentionableResponse {
            items: kept
                .into_iter()
                .map(|candidate| SessionMentionTarget {
                    project: candidate
                        .project_id
                        .as_deref()
                        .and_then(|id| project_names.get(id).cloned()),
                    id: candidate.id,
                    name: candidate.name,
                    modified_at: candidate.modified_at,
                })
                .collect(),
            next_cursor,
        })
    }

    /// Project names for the picker's secondary line (spec §5.4). Best effort:
    /// a project that cannot be read yields no name rather than failing the
    /// whole list — the picker degrades to name + time, which is still usable.
    async fn resolve_project_names(&self, user_id: &str, candidates: &[TargetCandidate]) -> HashMap<String, String> {
        let mut names = HashMap::new();
        for project_id in candidates.iter().filter_map(|c| c.project_id.as_deref()) {
            if names.contains_key(project_id) {
                continue;
            }
            match self.project_service.get_project(user_id, project_id).await {
                Ok(detail) => {
                    // `ProjectDetail` carries `name` directly.
                    names.insert(project_id.to_owned(), detail.name);
                }
                Err(error) => {
                    warn!(
                        project_id,
                        error = %error,
                        "mentionable list: project name lookup failed; row degrades to no project label"
                    );
                }
            }
        }
        names
    }

    #[allow(clippy::too_many_arguments)]
    async fn list_cross_user(
        &self,
        caller_user_id: &str,
        current_conversation_id: &str,
        current_project_id: Option<String>,
        name_query: Option<String>,
        project_scope: Option<String>,
        id_scope: Option<String>,
        limit: usize,
        cursor_offset: u32,
        user_repo: &dyn IUserRepository,
    ) -> Result<SessionMentionableResponse, SessionMessageError> {
        let users = user_repo
            .list_users()
            .await
            .map_err(|error| SessionMessageError::TransportUnavailable {
                reason: error.to_string(),
            })?;

        let mut seen_users = HashSet::new();
        let mut active_owners: Vec<(String, Option<String>)> = Vec::new();
        let mut caller_seen = false;
        for user in users {
            if !seen_users.insert(user.id.clone()) {
                continue;
            }
            if user.id == caller_user_id {
                caller_seen = true;
                if user.status == UserStatus::Active {
                    active_owners.push((user.id, None));
                }
            } else if user.status == UserStatus::Active {
                let label = user_display_label(&user);
                active_owners.push((user.id, Some(label)));
            }
        }
        if !caller_seen {
            active_owners.push((caller_user_id.to_owned(), None));
        }

        let offset = cursor_offset as usize;
        let per_user_target = offset.saturating_add(limit).saturating_add(1);
        let scan_limit = (per_user_target as u32).saturating_add(SCAN_SLACK);

        let mut all_candidates: Vec<CrossUserCandidate> = Vec::new();
        let mut any_user_truncated = false;

        for (owner_id, owner_label) in active_owners {
            let mut user_offset = 0u32;
            let mut user_kept: Vec<CrossUserCandidate> = Vec::new();
            let mut user_exhausted = false;
            let sort_project_id = if owner_id == caller_user_id {
                current_project_id.clone()
            } else {
                None
            };

            for _ in 0..MAX_SCANS {
                let rows = self
                    .conversation_repo
                    .list_mentionable_candidates(
                        &owner_id,
                        &MentionableCandidatesParams {
                            project_id: sort_project_id.clone(),
                            filter_project_id: project_scope.clone(),
                            id: id_scope.clone(),
                            name_query: name_query.clone(),
                            limit: scan_limit,
                            offset: user_offset,
                        },
                    )
                    .await
                    .map_err(|error| SessionMessageError::TransportUnavailable {
                        reason: error.to_string(),
                    })?;
                let scanned = rows.len() as u32;

                for row in rows {
                    user_offset += 1;
                    if row.id == current_conversation_id {
                        continue;
                    }
                    if team_id_from_extra_str(&row.extra).is_some() {
                        continue;
                    }
                    user_kept.push(CrossUserCandidate {
                        id: row.id,
                        name: row.name,
                        project_id: row.project_id,
                        modified_at: row.updated_at,
                        owner_user_id: owner_id.clone(),
                        owner_label: owner_label.clone(),
                    });
                    if user_kept.len() == per_user_target {
                        break;
                    }
                }

                if user_kept.len() == per_user_target {
                    break;
                }
                if scanned < scan_limit {
                    user_exhausted = true;
                    break;
                }
            }

            if !user_exhausted {
                any_user_truncated = true;
            }
            all_candidates.extend(user_kept);
        }

        let needle_lower = name_query.as_deref().map(str::to_lowercase);
        all_candidates.sort_by(|a, b| {
            let key = |c: &CrossUserCandidate| {
                let prefix_tier = match needle_lower.as_deref() {
                    Some(q) if c.name.to_lowercase().starts_with(q) => 0u8,
                    Some(_) => 1u8,
                    None => 0u8,
                };
                let same_project_tier = if c.owner_user_id == caller_user_id
                    && current_project_id.is_some()
                    && c.project_id == current_project_id
                {
                    0u8
                } else {
                    1u8
                };
                (prefix_tier, same_project_tier, Reverse(c.modified_at))
            };
            key(a).cmp(&key(b)).then_with(|| b.id.cmp(&a.id))
        });

        let total = all_candidates.len();
        let end = offset.saturating_add(limit).min(total);
        let has_more = any_user_truncated || total > end;
        let page: Vec<CrossUserCandidate> = all_candidates.into_iter().skip(offset).take(limit).collect();
        let next_cursor = (!page.is_empty() && has_more).then(|| end.to_string());

        let project_names = self.resolve_cross_user_project_names(&page).await;

        Ok(SessionMentionableResponse {
            items: page
                .into_iter()
                .map(|candidate| {
                    let project = candidate.project_id.as_deref().and_then(|pid| {
                        project_names
                            .get(&(candidate.owner_user_id.clone(), pid.to_owned()))
                            .cloned()
                    });
                    let name = match candidate.owner_label {
                        Some(owner) => format!("[{owner}] {}", candidate.name),
                        None => candidate.name,
                    };
                    SessionMentionTarget {
                        id: candidate.id,
                        name,
                        project,
                        modified_at: candidate.modified_at,
                    }
                })
                .collect(),
            next_cursor,
        })
    }

    async fn resolve_cross_user_project_names(
        &self,
        candidates: &[CrossUserCandidate],
    ) -> HashMap<(String, String), String> {
        let mut names = HashMap::new();
        for candidate in candidates {
            let Some(project_id) = candidate.project_id.as_deref() else {
                continue;
            };
            let key = (candidate.owner_user_id.clone(), project_id.to_owned());
            if names.contains_key(&key) {
                continue;
            }
            match self
                .project_service
                .get_project(&candidate.owner_user_id, project_id)
                .await
            {
                Ok(detail) => {
                    names.insert(key, detail.name);
                }
                Err(error) => {
                    warn!(
                        user_id = %candidate.owner_user_id,
                        project_id,
                        error = %error,
                        "mentionable list: project name lookup failed; row degrades to no project label"
                    );
                }
            }
        }
        names
    }
}

#[cfg(test)]
#[path = "targets_test.rs"]
mod targets_test;
