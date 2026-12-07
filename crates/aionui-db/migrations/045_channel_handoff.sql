-- Dynamic channel handoff routing (Plan B).
--
-- Extends `assistant_sessions` so a single-user IM channel session (e.g. WeChat /
-- Telegram) can temporarily hand off its active conversation binding to a
-- specialist conversation while remembering its default home conversation,
-- optional idle auto-return threshold, and last handoff state change timestamp.
--
-- Pre-existing bound rows have `home_conversation_id` backfilled from
-- `conversation_id` so existing sessions immediately support handoff/return
-- without recreating the session.

ALTER TABLE assistant_sessions ADD COLUMN home_conversation_id TEXT REFERENCES conversations(id) ON DELETE SET NULL;
ALTER TABLE assistant_sessions ADD COLUMN idle_return_secs INTEGER;
ALTER TABLE assistant_sessions ADD COLUMN handoff_updated_at INTEGER;

UPDATE assistant_sessions
SET home_conversation_id = conversation_id
WHERE home_conversation_id IS NULL AND conversation_id IS NOT NULL;
