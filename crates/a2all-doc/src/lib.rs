use a2all_core::{ActivityEntry, ActivityKind, Error, Message, Result, SessionSettings};
use rusqlite::{params, types::Value as SqlValue, Connection, OptionalExtension, Row};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashSet;
use std::path::Path;
use std::sync::Mutex;

const SESSION_COLUMNS: &str = "id, title, harness_id, pinned, archived, trashed_at, created_at, updated_at, model, temperature, max_tokens, system_prompt, context_budget_tokens, max_steps";

/// A durable session record.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Session {
    pub id: i64,
    pub title: String,
    pub harness_id: String,
    #[serde(default)]
    pub pinned: bool,
    #[serde(default)]
    pub archived: bool,
    #[serde(default)]
    pub trashed_at: Option<String>,
    #[serde(default)]
    pub created_at: String,
    #[serde(default)]
    pub updated_at: String,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub temperature: Option<f32>,
    #[serde(default)]
    pub max_tokens: Option<u32>,
    #[serde(default)]
    pub system_prompt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_budget_tokens: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_steps: Option<u32>,
}

/// A durable message record within a session.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StoredMessage {
    pub session_id: i64,
    pub seq: i64,
    pub role: String,
    pub content: String,
    #[serde(default)]
    pub metadata: Option<Value>,
}

/// Lifecycle filter for listing sessions.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SessionFilter {
    #[default]
    Active,
    Pinned,
    Archived,
    Trash,
    All,
}

/// Search hit returned by [`DocStore::search_sessions`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SessionSearchHit {
    pub session: Session,
    pub snippet: String,
    pub matched_in: String,
}

/// Aggregated usage metrics for a single harness instance.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct HarnessUsage {
    pub harness_id: String,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub total_tokens: u64,
    pub requests: u64,
    pub failed_requests: u64,
}

/// Aggregated usage metrics for a single model identifier.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ModelUsage {
    pub model: String,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub total_tokens: u64,
    pub requests: u64,
}

/// Summary of persisted token usage and latency metrics.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct UsageSummary {
    pub total_input_tokens: u64,
    pub total_output_tokens: u64,
    pub total_tokens: u64,
    pub total_requests: u64,
    pub failed_requests: u64,
    pub avg_latency_ms: f64,
    pub by_harness: Vec<HarnessUsage>,
    pub by_model: Vec<ModelUsage>,
}

/// Row counts across primary store tables.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DbStats {
    pub sessions: usize,
    pub messages: usize,
    pub activities: usize,
}

/// A persisted permission-policy audit record (targets/reasons stored secret-redacted).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PolicyAuditEntry {
    pub id: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub harness_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_name: Option<String>,
    pub action_kind: String,
    pub target: String,
    pub decision: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rule_id: Option<String>,
    pub policy_mode: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_at: Option<String>,
    pub timestamp_ms: u64,
    pub created_at: String,
}

/// Input parameters for inserting a [`PolicyAuditEntry`].
#[derive(Debug, Clone)]
pub struct NewPolicyAuditEntry<'a> {
    pub approval_id: Option<&'a str>,
    pub session_id: Option<i64>,
    pub turn_id: Option<&'a str>,
    pub harness_id: Option<&'a str>,
    pub tool_name: Option<&'a str>,
    pub action_kind: &'a str,
    pub target: &'a str,
    pub decision: &'a str,
    pub reason: Option<&'a str>,
    pub rule_id: Option<&'a str>,
    pub policy_mode: &'a str,
    pub approval_status: Option<&'a str>,
    pub timestamp_ms: u64,
}

/// Rendered export artifact for a session.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExportedSession {
    pub session_id: i64,
    pub format: String,
    pub filename: String,
    pub content: String,
}

/// SQLite-backed durable store for sessions, messages, activities, and usage logs.
pub struct DocStore {
    conn: Mutex<Connection>,
}

impl DocStore {
    /// Open (or create) a store at `path`.
    pub fn open(path: &Path) -> Result<Self> {
        let conn =
            Connection::open(path).map_err(|e| Error::Harness(format!("open sqlite: {e}")))?;
        Self::migrate(&conn).map_err(|e| Error::Harness(format!("migrate: {e}")))?;
        tracing::info!(path = %path.display(), "doc store opened");
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    /// In-memory store for tests.
    pub fn in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()
            .map_err(|e| Error::Harness(format!("open sqlite: {e}")))?;
        Self::migrate(&conn).map_err(|e| Error::Harness(format!("migrate: {e}")))?;
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    fn migrate(conn: &Connection) -> rusqlite::Result<()> {
        conn.execute_batch(
            "PRAGMA foreign_keys = ON;
             CREATE TABLE IF NOT EXISTS sessions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                title TEXT NOT NULL,
                harness_id TEXT NOT NULL,
                created_at TEXT NOT NULL DEFAULT (datetime('now')),
                pinned INTEGER NOT NULL DEFAULT 0,
                archived INTEGER NOT NULL DEFAULT 0,
                trashed_at TEXT,
                updated_at TEXT NOT NULL DEFAULT '',
                system_prompt TEXT,
                model TEXT,
                temperature REAL,
                max_tokens INTEGER,
                context_budget_tokens INTEGER,
                max_steps INTEGER
             );
             CREATE TABLE IF NOT EXISTS messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                session_id INTEGER NOT NULL,
                seq INTEGER NOT NULL,
                role TEXT NOT NULL,
                content TEXT NOT NULL,
                metadata_json TEXT,
                FOREIGN KEY (session_id) REFERENCES sessions(id) ON DELETE CASCADE,
                UNIQUE (session_id, seq)
             );
             CREATE TABLE IF NOT EXISTS activities (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                session_id INTEGER,
                turn_id TEXT NOT NULL,
                kind TEXT NOT NULL,
                title TEXT NOT NULL,
                detail TEXT NOT NULL,
                payload_json TEXT,
                status TEXT NOT NULL,
                created_at TEXT NOT NULL DEFAULT (datetime('now'))
             );
             CREATE TABLE IF NOT EXISTS usage_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                session_id INTEGER,
                harness_id TEXT NOT NULL,
                model TEXT,
                input_tokens INTEGER NOT NULL DEFAULT 0,
                output_tokens INTEGER NOT NULL DEFAULT 0,
                total_tokens INTEGER NOT NULL DEFAULT 0,
                latency_ms INTEGER,
                success INTEGER NOT NULL DEFAULT 1,
                error TEXT,
                created_at TEXT NOT NULL DEFAULT (datetime('now'))
             );
             CREATE TABLE IF NOT EXISTS policy_audit (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                approval_id TEXT,
                session_id INTEGER,
                turn_id TEXT,
                harness_id TEXT,
                tool_name TEXT,
                action_kind TEXT NOT NULL,
                target TEXT NOT NULL,
                decision TEXT NOT NULL,
                reason TEXT,
                rule_id TEXT,
                policy_mode TEXT NOT NULL DEFAULT 'audit_only',
                approval_status TEXT,
                resolved_at TEXT,
                timestamp_ms INTEGER NOT NULL,
                created_at TEXT NOT NULL DEFAULT (datetime('now'))
             );
             CREATE INDEX IF NOT EXISTS idx_activities_session_id ON activities(session_id);
             CREATE INDEX IF NOT EXISTS idx_usage_logs_session_id ON usage_logs(session_id);
             CREATE INDEX IF NOT EXISTS idx_policy_audit_session_id ON policy_audit(session_id);
             CREATE INDEX IF NOT EXISTS idx_policy_audit_approval_id ON policy_audit(approval_id);",
        )?;

        let session_cols = table_columns(conn, "sessions")?;
        for (name, def) in [
            ("pinned", "INTEGER NOT NULL DEFAULT 0"),
            ("archived", "INTEGER NOT NULL DEFAULT 0"),
            ("trashed_at", "TEXT"),
            ("updated_at", "TEXT NOT NULL DEFAULT ''"),
            ("system_prompt", "TEXT"),
            ("model", "TEXT"),
            ("temperature", "REAL"),
            ("max_tokens", "INTEGER"),
            ("context_budget_tokens", "INTEGER"),
            ("max_steps", "INTEGER"),
        ] {
            ensure_column(conn, "sessions", &session_cols, name, def)?;
        }

        let message_cols = table_columns(conn, "messages")?;
        ensure_column(conn, "messages", &message_cols, "metadata_json", "TEXT")?;

        conn.execute(
            "UPDATE sessions SET updated_at = created_at WHERE updated_at = ''",
            [],
        )?;
        Ok(())
    }

    /// Create a new session; returns its id.
    pub fn create_session(&self, title: &str, harness_id: &str) -> Result<i64> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO sessions (title, harness_id, updated_at) VALUES (?1, ?2, datetime('now'))",
            params![title, harness_id],
        )
        .map_err(db_err)?;
        let id = conn.last_insert_rowid();
        tracing::debug!(session_id = id, harness_id, "session created");
        Ok(id)
    }

    /// List all non-trashed sessions, pinned first then ascending by id.
    pub fn list_sessions(&self) -> Result<Vec<Session>> {
        let conn = self.conn.lock().unwrap();
        let sql = format!(
            "SELECT {SESSION_COLUMNS} FROM sessions WHERE trashed_at IS NULL ORDER BY pinned DESC, id ASC"
        );
        let mut stmt = conn.prepare(&sql).map_err(db_err)?;
        let rows = stmt.query_map([], row_to_session).map_err(db_err)?;
        rows.collect::<rusqlite::Result<Vec<_>>>().map_err(db_err)
    }

    /// List sessions matching lifecycle `filter`, optional substring `query`, and optional `harness_id`.
    pub fn list_sessions_filtered(
        &self,
        filter: SessionFilter,
        query: Option<&str>,
        harness_id: Option<&str>,
    ) -> Result<Vec<Session>> {
        let conn = self.conn.lock().unwrap();
        let mut conditions = Vec::new();
        match filter {
            SessionFilter::Active => {
                conditions.push("trashed_at IS NULL");
                conditions.push("archived = 0");
            }
            SessionFilter::Pinned => {
                conditions.push("pinned = 1");
                conditions.push("trashed_at IS NULL");
            }
            SessionFilter::Archived => {
                conditions.push("archived = 1");
                conditions.push("trashed_at IS NULL");
            }
            SessionFilter::Trash => {
                conditions.push("trashed_at IS NOT NULL");
            }
            SessionFilter::All => {}
        }

        let mut bind_values: Vec<SqlValue> = Vec::new();
        if let Some(h) = harness_id.map(str::trim).filter(|s| !s.is_empty()) {
            conditions.push("harness_id = ?");
            bind_values.push(SqlValue::Text(h.to_string()));
        }

        let where_clause = if conditions.is_empty() {
            String::new()
        } else {
            format!("WHERE {}", conditions.join(" AND "))
        };
        let sql = format!(
            "SELECT {SESSION_COLUMNS} FROM sessions {where_clause} ORDER BY pinned DESC, updated_at DESC, id DESC"
        );
        let mut stmt = conn.prepare(&sql).map_err(db_err)?;
        let sessions = stmt
            .query_map(rusqlite::params_from_iter(bind_values), row_to_session)
            .map_err(db_err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(db_err)?;

        let Some(needle) = query.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(sessions);
        };
        let needle_lower = needle.to_lowercase();
        let mut filtered = Vec::new();
        for session in sessions {
            if session.title.to_lowercase().contains(&needle_lower)
                || session_has_message_match(&conn, session.id, &needle_lower)?
            {
                filtered.push(session);
            }
        }
        Ok(filtered)
    }

    /// Get a session by id.
    pub fn get_session(&self, id: i64) -> Result<Option<Session>> {
        let conn = self.conn.lock().unwrap();
        let sql = format!("SELECT {SESSION_COLUMNS} FROM sessions WHERE id = ?1");
        conn.query_row(&sql, params![id], row_to_session)
            .optional()
            .map_err(db_err)
    }

    /// Delete a session and all of its persisted messages.
    pub fn delete_session(&self, id: i64) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        conn.execute("DELETE FROM messages WHERE session_id = ?1", params![id])
            .map_err(db_err)?;
        let deleted = conn
            .execute("DELETE FROM sessions WHERE id = ?1", params![id])
            .map_err(db_err)?;
        tracing::debug!(session_id = id, deleted = (deleted == 1), "session deleted");
        Ok(deleted == 1)
    }

    /// Rename a session and update `updated_at`.
    pub fn rename_session(&self, id: i64, title: &str) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        let updated = conn
            .execute(
                "UPDATE sessions SET title = ?1, updated_at = datetime('now') WHERE id = ?2",
                params![title, id],
            )
            .map_err(db_err)?;
        Ok(updated == 1)
    }

    /// Pin or unpin a session.
    pub fn set_session_pinned(&self, id: i64, pinned: bool) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        let updated = conn
            .execute(
                "UPDATE sessions SET pinned = ?1, updated_at = datetime('now') WHERE id = ?2",
                params![pinned as i64, id],
            )
            .map_err(db_err)?;
        Ok(updated == 1)
    }

    /// Archive or unarchive a session.
    pub fn set_session_archived(&self, id: i64, archived: bool) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        let updated = conn
            .execute(
                "UPDATE sessions SET archived = ?1, updated_at = datetime('now') WHERE id = ?2",
                params![archived as i64, id],
            )
            .map_err(db_err)?;
        Ok(updated == 1)
    }

    /// Soft-delete a session by setting `trashed_at`.
    pub fn trash_session(&self, id: i64) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        let updated = conn
            .execute(
                "UPDATE sessions SET trashed_at = COALESCE(trashed_at, datetime('now')), updated_at = datetime('now') WHERE id = ?1",
                params![id],
            )
            .map_err(db_err)?;
        Ok(updated == 1)
    }

    /// Restore a session from trash or archive (clears `trashed_at` and sets `archived = 0`).
    pub fn restore_session(&self, id: i64) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        let updated = conn
            .execute(
                "UPDATE sessions SET trashed_at = NULL, archived = 0, updated_at = datetime('now') WHERE id = ?1",
                params![id],
            )
            .map_err(db_err)?;
        Ok(updated == 1)
    }

    /// Permanently delete all trashed sessions and their messages; returns count removed.
    pub fn empty_trash(&self) -> Result<usize> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction().map_err(db_err)?;
        tx.execute(
            "DELETE FROM messages WHERE session_id IN (SELECT id FROM sessions WHERE trashed_at IS NOT NULL)",
            [],
        )
        .map_err(db_err)?;
        let deleted = tx
            .execute("DELETE FROM sessions WHERE trashed_at IS NOT NULL", [])
            .map_err(db_err)?;
        tx.commit().map_err(db_err)?;
        Ok(deleted)
    }

    /// Duplicate a session (settings and messages); returns `None` if source does not exist.
    pub fn duplicate_session(&self, id: i64, title_override: Option<&str>) -> Result<Option<i64>> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction().map_err(db_err)?;
        let sql = format!("SELECT {SESSION_COLUMNS} FROM sessions WHERE id = ?1");
        let Some(src) = tx
            .query_row(&sql, params![id], row_to_session)
            .optional()
            .map_err(db_err)?
        else {
            return Ok(None);
        };

        let new_title = title_override
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| format!("{} (copy)", src.title));

        tx.execute(
            "INSERT INTO sessions (title, harness_id, updated_at, system_prompt, model, temperature, max_tokens, context_budget_tokens, max_steps)
             VALUES (?1, ?2, datetime('now'), ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                new_title,
                src.harness_id,
                src.system_prompt,
                src.model,
                src.temperature.map(|v| v as f64),
                src.max_tokens.map(i64::from),
                src.context_budget_tokens.map(i64::from),
                src.max_steps.map(i64::from),
            ],
        )
        .map_err(db_err)?;
        let new_id = tx.last_insert_rowid();

        tx.execute(
            "INSERT INTO messages (session_id, seq, role, content, metadata_json)
             SELECT ?1, seq, role, content, metadata_json
             FROM messages WHERE session_id = ?2 ORDER BY seq",
            params![new_id, id],
        )
        .map_err(db_err)?;

        tx.commit().map_err(db_err)?;
        Ok(Some(new_id))
    }

    /// Replace persisted generation settings on a session.
    pub fn update_session_settings(&self, id: i64, settings: &SessionSettings) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        let updated = conn
            .execute(
                "UPDATE sessions
                 SET model = ?1, temperature = ?2, max_tokens = ?3, system_prompt = ?4, context_budget_tokens = ?5, max_steps = ?6, updated_at = datetime('now')
                 WHERE id = ?7",
                params![
                    settings.model,
                    settings.temperature.map(|v| v as f64),
                    settings.max_tokens.map(i64::from),
                    settings.system_prompt,
                    settings.context_budget_tokens.map(i64::from),
                    settings.max_steps.map(i64::from),
                    id,
                ],
            )
            .map_err(db_err)?;
        Ok(updated == 1)
    }

    /// Append a message to a session without metadata; returns the assigned sequence number.
    pub fn append_message(&self, session_id: i64, msg: &Message) -> Result<i64> {
        self.append_message_with_meta(session_id, msg, None)
    }

    /// Append a message with optional JSON metadata; returns the assigned sequence number.
    pub fn append_message_with_meta(
        &self,
        session_id: i64,
        msg: &Message,
        metadata: Option<&Value>,
    ) -> Result<i64> {
        let meta_json = metadata
            .map(serde_json::to_string)
            .transpose()
            .map_err(Error::Serialization)?;

        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction().map_err(db_err)?;
        let next: i64 = tx
            .query_row(
                "SELECT COALESCE(MAX(seq), 0) + 1 FROM messages WHERE session_id = ?1",
                params![session_id],
                |row| row.get(0),
            )
            .map_err(db_err)?;
        tx.execute(
            "INSERT INTO messages (session_id, seq, role, content, metadata_json) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![session_id, next, msg.role, msg.content, meta_json],
        )
        .map_err(db_err)?;
        tx.execute(
            "UPDATE sessions SET updated_at = datetime('now') WHERE id = ?1",
            params![session_id],
        )
        .map_err(db_err)?;
        tx.commit().map_err(db_err)?;
        Ok(next)
    }

    /// List all messages in a session, in sequence order.
    pub fn list_messages(&self, session_id: i64) -> Result<Vec<StoredMessage>> {
        let conn = self.conn.lock().unwrap();
        list_messages_conn(&conn, session_id)
    }

    /// Delete messages with `seq >= from_seq`; returns the number of removed messages.
    pub fn delete_messages_from_seq(&self, session_id: i64, from_seq: i64) -> Result<usize> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction().map_err(db_err)?;
        let deleted = tx
            .execute(
                "DELETE FROM messages WHERE session_id = ?1 AND seq >= ?2",
                params![session_id, from_seq],
            )
            .map_err(db_err)?;
        if deleted > 0 {
            tx.execute(
                "UPDATE sessions SET updated_at = datetime('now') WHERE id = ?1",
                params![session_id],
            )
            .map_err(db_err)?;
        }
        tx.commit().map_err(db_err)?;
        Ok(deleted)
    }

    /// Delete the trailing message of a session only if its role is `"assistant"`.
    pub fn delete_last_assistant_message(&self, session_id: i64) -> Result<Option<StoredMessage>> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction().map_err(db_err)?;
        let last = tx
            .query_row(
                "SELECT session_id, seq, role, content, metadata_json
                 FROM messages WHERE session_id = ?1 ORDER BY seq DESC LIMIT 1",
                params![session_id],
                row_to_stored_message,
            )
            .optional()
            .map_err(db_err)?;
        let Some(msg) = last else {
            return Ok(None);
        };
        if msg.role != "assistant" {
            return Ok(None);
        }
        tx.execute(
            "DELETE FROM messages WHERE session_id = ?1 AND seq = ?2",
            params![session_id, msg.seq],
        )
        .map_err(db_err)?;
        tx.execute(
            "UPDATE sessions SET updated_at = datetime('now') WHERE id = ?1",
            params![session_id],
        )
        .map_err(db_err)?;
        tx.commit().map_err(db_err)?;
        Ok(Some(msg))
    }

    /// Export a session and its messages as `"markdown"` (or `"md"`) or `"json"`.
    pub fn export_session(&self, session_id: i64, format: &str) -> Result<Option<ExportedSession>> {
        let normalized_format = match format.trim().to_ascii_lowercase().as_str() {
            "markdown" | "md" => "markdown",
            "json" => "json",
            other => {
                return Err(Error::Harness(format!(
                    "unsupported export format: {other}"
                )));
            }
        };

        let conn = self.conn.lock().unwrap();
        let sql = format!("SELECT {SESSION_COLUMNS} FROM sessions WHERE id = ?1");
        let Some(session) = conn
            .query_row(&sql, params![session_id], row_to_session)
            .optional()
            .map_err(db_err)?
        else {
            return Ok(None);
        };
        let messages = list_messages_conn(&conn, session_id)?;
        let slug = slugify_title(&session.title);

        let (filename, content) = if normalized_format == "json" {
            let payload = serde_json::json!({
                "session": session,
                "messages": messages,
            });
            (
                format!("{slug}-{session_id}.json"),
                serde_json::to_string_pretty(&payload)?,
            )
        } else {
            (
                format!("{slug}-{session_id}.md"),
                render_markdown(&session, &messages),
            )
        };

        Ok(Some(ExportedSession {
            session_id,
            format: normalized_format.to_string(),
            filename,
            content,
        }))
    }

    /// Search sessions across titles and message content, returning match snippets.
    pub fn search_sessions(
        &self,
        query: &str,
        include_archived: bool,
        include_trashed: bool,
    ) -> Result<Vec<SessionSearchHit>> {
        let needle = query.trim();
        if needle.is_empty() {
            return Ok(Vec::new());
        }
        let needle_lower = needle.to_lowercase();

        let conn = self.conn.lock().unwrap();
        let mut conditions = Vec::new();
        if !include_archived {
            conditions.push("archived = 0");
        }
        if !include_trashed {
            conditions.push("trashed_at IS NULL");
        }
        let where_clause = if conditions.is_empty() {
            String::new()
        } else {
            format!("WHERE {}", conditions.join(" AND "))
        };
        let sql = format!(
            "SELECT {SESSION_COLUMNS} FROM sessions {where_clause} ORDER BY pinned DESC, updated_at DESC, id DESC"
        );
        let mut stmt = conn.prepare(&sql).map_err(db_err)?;
        let sessions = stmt
            .query_map([], row_to_session)
            .map_err(db_err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(db_err)?;

        let mut hits = Vec::new();
        for session in sessions {
            if session.title.to_lowercase().contains(&needle_lower) {
                let snippet = make_snippet(&session.title, &needle_lower, 120);
                hits.push(SessionSearchHit {
                    session,
                    snippet,
                    matched_in: "title".to_string(),
                });
                continue;
            }
            if let Some(content) = first_matching_message(&conn, session.id, &needle_lower)? {
                let snippet = make_snippet(&content, &needle_lower, 120);
                hits.push(SessionSearchHit {
                    session,
                    snippet,
                    matched_in: "message".to_string(),
                });
            }
        }

        hits.sort_by(|a, b| {
            b.session
                .pinned
                .cmp(&a.session.pinned)
                .then_with(|| (b.matched_in == "title").cmp(&(a.matched_in == "title")))
                .then_with(|| b.session.updated_at.cmp(&a.session.updated_at))
                .then_with(|| b.session.id.cmp(&a.session.id))
        });
        Ok(hits)
    }

    /// Append an activity log record; returns its row id.
    #[allow(clippy::too_many_arguments)]
    pub fn append_activity(
        &self,
        session_id: Option<i64>,
        turn_id: &str,
        kind: ActivityKind,
        title: &str,
        detail: &str,
        payload: Option<&Value>,
        status: &str,
    ) -> Result<i64> {
        let payload_json = payload
            .map(serde_json::to_string)
            .transpose()
            .map_err(Error::Serialization)?;
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO activities (session_id, turn_id, kind, title, detail, payload_json, status)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                session_id,
                turn_id,
                kind.as_str(),
                title,
                detail,
                payload_json,
                status
            ],
        )
        .map_err(db_err)?;
        Ok(conn.last_insert_rowid())
    }

    /// Transition any `'running'` activity rows for `turn_id` to `final_status`.
    pub fn finish_turn_activities(&self, turn_id: &str, final_status: &str) -> Result<usize> {
        let conn = self.conn.lock().unwrap();
        let updated = conn
            .execute(
                "UPDATE activities SET status = ?1 WHERE turn_id = ?2 AND status = 'running'",
                params![final_status, turn_id],
            )
            .map_err(db_err)?;
        Ok(updated)
    }

    /// List activity entries, newest first, optionally filtered by `session_id` and `kind`.
    pub fn list_activities(
        &self,
        session_id: Option<i64>,
        kind: Option<ActivityKind>,
        limit: usize,
    ) -> Result<Vec<ActivityEntry>> {
        let conn = self.conn.lock().unwrap();
        let mut conditions = Vec::new();
        let mut bind_values: Vec<SqlValue> = Vec::new();
        if let Some(sid) = session_id {
            conditions.push("session_id = ?");
            bind_values.push(SqlValue::Integer(sid));
        }
        if let Some(k) = kind {
            conditions.push("kind = ?");
            bind_values.push(SqlValue::Text(k.as_str().to_string()));
        }
        let where_clause = if conditions.is_empty() {
            String::new()
        } else {
            format!("WHERE {}", conditions.join(" AND "))
        };
        bind_values.push(SqlValue::Integer(limit.min(i64::MAX as usize) as i64));

        let sql = format!(
            "SELECT id, session_id, turn_id, kind, title, detail, payload_json, status, created_at
             FROM activities {where_clause} ORDER BY id DESC LIMIT ?"
        );
        let mut stmt = conn.prepare(&sql).map_err(db_err)?;
        let rows = stmt
            .query_map(rusqlite::params_from_iter(bind_values), |row| {
                let kind_str: String = row.get(3)?;
                let kind = kind_str.parse::<ActivityKind>().map_err(|e| {
                    rusqlite::Error::FromSqlConversionFailure(
                        3,
                        rusqlite::types::Type::Text,
                        Box::new(e),
                    )
                })?;
                let payload_raw: Option<String> = row.get(6)?;
                let payload = parse_optional_json(6, payload_raw)?;
                Ok(ActivityEntry {
                    id: row.get(0)?,
                    session_id: row.get(1)?,
                    turn_id: row.get(2)?,
                    kind,
                    title: row.get(4)?,
                    detail: row.get(5)?,
                    payload,
                    status: row.get(7)?,
                    created_at: row.get(8)?,
                })
            })
            .map_err(db_err)?;
        rows.collect::<rusqlite::Result<Vec<_>>>().map_err(db_err)
    }

    /// Persist a secret-redacted permission policy audit record; returns its row id.
    pub fn append_policy_audit(&self, entry: &NewPolicyAuditEntry<'_>) -> Result<i64> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO policy_audit (
                approval_id, session_id, turn_id, harness_id, tool_name, action_kind,
                target, decision, reason, rule_id, policy_mode, approval_status, timestamp_ms
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
            params![
                entry.approval_id,
                entry.session_id,
                entry.turn_id,
                entry.harness_id,
                entry.tool_name,
                entry.action_kind,
                entry.target,
                entry.decision,
                entry.reason,
                entry.rule_id,
                entry.policy_mode,
                entry.approval_status,
                i64::try_from(entry.timestamp_ms).unwrap_or(i64::MAX),
            ],
        )
        .map_err(db_err)?;
        let id = conn.last_insert_rowid();
        tracing::debug!(
            audit_id = id,
            ?entry.session_id,
            action_kind = entry.action_kind,
            decision = entry.decision,
            approval_status = ?entry.approval_status,
            policy_mode = entry.policy_mode,
            "policy audit recorded"
        );
        Ok(id)
    }

    /// Resolve a pending approval record by `approval_id`, returning the updated row if matched.
    pub fn resolve_policy_approval(
        &self,
        approval_id: &str,
        status: &str,
    ) -> Result<Option<PolicyAuditEntry>> {
        let conn = self.conn.lock().unwrap();
        let updated = conn
            .execute(
                "UPDATE policy_audit
                 SET approval_status = ?1, resolved_at = datetime('now')
                 WHERE approval_id = ?2 AND approval_status = 'pending'",
                params![status, approval_id],
            )
            .map_err(db_err)?;
        if updated == 0 {
            return Ok(None);
        }
        conn.query_row(
            "SELECT id, approval_id, session_id, turn_id, harness_id, tool_name, action_kind,
                    target, decision, reason, rule_id, policy_mode, approval_status,
                    resolved_at, timestamp_ms, created_at
             FROM policy_audit WHERE approval_id = ?1 ORDER BY id DESC LIMIT 1",
            params![approval_id],
            row_to_policy_audit,
        )
        .optional()
        .map_err(db_err)
    }

    /// Mark any remaining pending approvals for `turn_id` as `cancelled`.
    pub fn cancel_pending_approvals_for_turn(&self, turn_id: &str) -> Result<usize> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE policy_audit
             SET approval_status = 'cancelled', resolved_at = datetime('now')
             WHERE turn_id = ?1 AND approval_status = 'pending'",
            params![turn_id],
        )
        .map_err(db_err)
    }

    /// List approval entries (`approval_id IS NOT NULL`, newest first).
    pub fn list_approvals(
        &self,
        session_id: Option<i64>,
        pending_only: bool,
        limit: usize,
    ) -> Result<Vec<PolicyAuditEntry>> {
        self.list_policy_audit_inner(session_id, true, pending_only, limit)
    }

    /// List policy audit entries (newest first), optionally filtered by `session_id` and pending status.
    pub fn list_policy_audit(
        &self,
        session_id: Option<i64>,
        pending_only: bool,
        limit: usize,
    ) -> Result<Vec<PolicyAuditEntry>> {
        self.list_policy_audit_inner(session_id, false, pending_only, limit)
    }

    fn list_policy_audit_inner(
        &self,
        session_id: Option<i64>,
        approvals_only: bool,
        pending_only: bool,
        limit: usize,
    ) -> Result<Vec<PolicyAuditEntry>> {
        let conn = self.conn.lock().unwrap();
        let mut conditions = Vec::new();
        let mut bind_values: Vec<SqlValue> = Vec::new();
        if let Some(sid) = session_id {
            conditions.push("session_id = ?");
            bind_values.push(SqlValue::Integer(sid));
        }
        if approvals_only {
            conditions.push("approval_id IS NOT NULL");
        }
        if pending_only {
            conditions.push("approval_status = 'pending'");
        }
        let where_clause = if conditions.is_empty() {
            String::new()
        } else {
            format!("WHERE {}", conditions.join(" AND "))
        };
        bind_values.push(SqlValue::Integer(limit.min(i64::MAX as usize) as i64));
        let sql = format!(
            "SELECT id, approval_id, session_id, turn_id, harness_id, tool_name, action_kind,
                    target, decision, reason, rule_id, policy_mode, approval_status,
                    resolved_at, timestamp_ms, created_at
             FROM policy_audit {where_clause} ORDER BY id DESC LIMIT ?"
        );
        let mut stmt = conn.prepare(&sql).map_err(db_err)?;
        let rows = stmt
            .query_map(rusqlite::params_from_iter(bind_values), row_to_policy_audit)
            .map_err(db_err)?;
        rows.collect::<rusqlite::Result<Vec<_>>>().map_err(db_err)
    }

    /// Record a usage log entry; returns its row id.
    #[allow(clippy::too_many_arguments)]
    pub fn record_usage(
        &self,
        session_id: Option<i64>,
        harness_id: &str,
        model: Option<&str>,
        input_tokens: u64,
        output_tokens: u64,
        total_tokens: u64,
        latency_ms: Option<u64>,
        success: bool,
        error: Option<&str>,
    ) -> Result<i64> {
        tracing::debug!(
            ?session_id,
            harness_id,
            ?model,
            input_tokens,
            output_tokens,
            total_tokens,
            ?latency_ms,
            success,
            "usage recorded"
        );
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO usage_logs (
                session_id, harness_id, model, input_tokens, output_tokens, total_tokens, latency_ms, success, error
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![
                session_id,
                harness_id,
                model,
                u64_to_i64(input_tokens),
                u64_to_i64(output_tokens),
                u64_to_i64(total_tokens),
                latency_ms.map(u64_to_i64),
                success as i64,
                error,
            ],
        )
        .map_err(db_err)?;
        Ok(conn.last_insert_rowid())
    }

    /// Compute aggregate usage metrics across all rows or a single session.
    pub fn usage_summary(&self, session_id: Option<i64>) -> Result<UsageSummary> {
        let conn = self.conn.lock().unwrap();
        let (where_clause, filter_params): (&str, Vec<SqlValue>) = match session_id {
            Some(sid) => ("WHERE session_id = ?", vec![SqlValue::Integer(sid)]),
            None => ("", Vec::new()),
        };

        let totals_sql = format!(
            "SELECT
                COALESCE(SUM(input_tokens), 0),
                COALESCE(SUM(output_tokens), 0),
                COALESCE(SUM(total_tokens), 0),
                COUNT(*),
                COALESCE(SUM(CASE WHEN success = 0 THEN 1 ELSE 0 END), 0),
                COALESCE(AVG(latency_ms), 0.0)
             FROM usage_logs {where_clause}"
        );
        let (
            total_input_tokens,
            total_output_tokens,
            total_tokens,
            total_requests,
            failed_requests,
            avg_latency_ms,
        ) = conn
            .query_row(
                &totals_sql,
                rusqlite::params_from_iter(filter_params.clone()),
                |row| {
                    Ok((
                        i64_to_u64(row.get::<_, i64>(0)?),
                        i64_to_u64(row.get::<_, i64>(1)?),
                        i64_to_u64(row.get::<_, i64>(2)?),
                        i64_to_u64(row.get::<_, i64>(3)?),
                        i64_to_u64(row.get::<_, i64>(4)?),
                        row.get::<_, f64>(5)?,
                    ))
                },
            )
            .map_err(db_err)?;

        let harness_sql = format!(
            "SELECT
                harness_id,
                COALESCE(SUM(input_tokens), 0),
                COALESCE(SUM(output_tokens), 0),
                COALESCE(SUM(total_tokens), 0),
                COUNT(*),
                COALESCE(SUM(CASE WHEN success = 0 THEN 1 ELSE 0 END), 0)
             FROM usage_logs {where_clause}
             GROUP BY harness_id
             ORDER BY SUM(total_tokens) DESC, harness_id ASC"
        );
        let mut harness_stmt = conn.prepare(&harness_sql).map_err(db_err)?;
        let by_harness = harness_stmt
            .query_map(rusqlite::params_from_iter(filter_params.clone()), |row| {
                Ok(HarnessUsage {
                    harness_id: row.get(0)?,
                    input_tokens: i64_to_u64(row.get::<_, i64>(1)?),
                    output_tokens: i64_to_u64(row.get::<_, i64>(2)?),
                    total_tokens: i64_to_u64(row.get::<_, i64>(3)?),
                    requests: i64_to_u64(row.get::<_, i64>(4)?),
                    failed_requests: i64_to_u64(row.get::<_, i64>(5)?),
                })
            })
            .map_err(db_err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(db_err)?;

        let model_sql = format!(
            "SELECT
                COALESCE(NULLIF(model, ''), 'unknown') AS model_key,
                COALESCE(SUM(input_tokens), 0),
                COALESCE(SUM(output_tokens), 0),
                COALESCE(SUM(total_tokens), 0),
                COUNT(*)
             FROM usage_logs {where_clause}
             GROUP BY model_key
             ORDER BY SUM(total_tokens) DESC, model_key ASC"
        );
        let mut model_stmt = conn.prepare(&model_sql).map_err(db_err)?;
        let by_model = model_stmt
            .query_map(rusqlite::params_from_iter(filter_params), |row| {
                Ok(ModelUsage {
                    model: row.get(0)?,
                    input_tokens: i64_to_u64(row.get::<_, i64>(1)?),
                    output_tokens: i64_to_u64(row.get::<_, i64>(2)?),
                    total_tokens: i64_to_u64(row.get::<_, i64>(3)?),
                    requests: i64_to_u64(row.get::<_, i64>(4)?),
                })
            })
            .map_err(db_err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(db_err)?;

        Ok(UsageSummary {
            total_input_tokens,
            total_output_tokens,
            total_tokens,
            total_requests,
            failed_requests,
            avg_latency_ms,
            by_harness,
            by_model,
        })
    }

    /// Return row counts for sessions, messages, and activities.
    pub fn db_stats(&self) -> Result<DbStats> {
        let conn = self.conn.lock().unwrap();
        let sessions: i64 = conn
            .query_row("SELECT COUNT(*) FROM sessions", [], |r| r.get(0))
            .map_err(db_err)?;
        let messages: i64 = conn
            .query_row("SELECT COUNT(*) FROM messages", [], |r| r.get(0))
            .map_err(db_err)?;
        let activities: i64 = conn
            .query_row("SELECT COUNT(*) FROM activities", [], |r| r.get(0))
            .map_err(db_err)?;
        Ok(DbStats {
            sessions: sessions.max(0) as usize,
            messages: messages.max(0) as usize,
            activities: activities.max(0) as usize,
        })
    }
}

fn db_err(e: rusqlite::Error) -> Error {
    Error::Harness(e.to_string())
}

fn u64_to_i64(v: u64) -> i64 {
    v.min(i64::MAX as u64) as i64
}

fn i64_to_u64(v: i64) -> u64 {
    v.max(0) as u64
}

fn table_columns(conn: &Connection, table: &str) -> rusqlite::Result<HashSet<String>> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let rows = stmt.query_map([], |row| row.get::<_, String>(1))?;
    rows.collect()
}

fn ensure_column(
    conn: &Connection,
    table: &str,
    existing: &HashSet<String>,
    column: &str,
    definition: &str,
) -> rusqlite::Result<()> {
    if !existing.contains(column) {
        conn.execute(
            &format!("ALTER TABLE {table} ADD COLUMN {column} {definition}"),
            [],
        )?;
    }
    Ok(())
}

fn row_to_session(row: &Row<'_>) -> rusqlite::Result<Session> {
    let pinned: i64 = row.get(3)?;
    let archived: i64 = row.get(4)?;
    let temperature: Option<f64> = row.get(9)?;
    let max_tokens: Option<i64> = row.get(10)?;
    let context_budget_tokens: Option<i64> = row.get(12)?;
    let max_steps: Option<i64> = row.get(13)?;
    Ok(Session {
        id: row.get(0)?,
        title: row.get(1)?,
        harness_id: row.get(2)?,
        pinned: pinned != 0,
        archived: archived != 0,
        trashed_at: row.get(5)?,
        created_at: row.get(6)?,
        updated_at: row.get(7)?,
        model: row.get(8)?,
        temperature: temperature.map(|v| v as f32),
        max_tokens: max_tokens.and_then(|v| u32::try_from(v).ok()),
        system_prompt: row.get(11)?,
        context_budget_tokens: context_budget_tokens.and_then(|v| u32::try_from(v).ok()),
        max_steps: max_steps.and_then(|v| u32::try_from(v).ok()),
    })
}

fn parse_optional_json(col_idx: usize, raw: Option<String>) -> rusqlite::Result<Option<Value>> {
    match raw {
        Some(s) => serde_json::from_str(&s).map(Some).map_err(|e| {
            rusqlite::Error::FromSqlConversionFailure(
                col_idx,
                rusqlite::types::Type::Text,
                Box::new(e),
            )
        }),
        None => Ok(None),
    }
}

fn row_to_policy_audit(row: &Row<'_>) -> rusqlite::Result<PolicyAuditEntry> {
    let ts: i64 = row.get(14)?;
    Ok(PolicyAuditEntry {
        id: row.get(0)?,
        approval_id: row.get(1)?,
        session_id: row.get(2)?,
        turn_id: row.get(3)?,
        harness_id: row.get(4)?,
        tool_name: row.get(5)?,
        action_kind: row.get(6)?,
        target: row.get(7)?,
        decision: row.get(8)?,
        reason: row.get(9)?,
        rule_id: row.get(10)?,
        policy_mode: row.get(11)?,
        approval_status: row.get(12)?,
        resolved_at: row.get(13)?,
        timestamp_ms: ts.max(0) as u64,
        created_at: row.get(15)?,
    })
}

fn row_to_stored_message(row: &Row<'_>) -> rusqlite::Result<StoredMessage> {
    let meta_raw: Option<String> = row.get(4)?;
    let metadata = parse_optional_json(4, meta_raw)?;
    Ok(StoredMessage {
        session_id: row.get(0)?,
        seq: row.get(1)?,
        role: row.get(2)?,
        content: row.get(3)?,
        metadata,
    })
}

fn list_messages_conn(conn: &Connection, session_id: i64) -> Result<Vec<StoredMessage>> {
    let mut stmt = conn
        .prepare(
            "SELECT session_id, seq, role, content, metadata_json
             FROM messages WHERE session_id = ?1 ORDER BY seq",
        )
        .map_err(db_err)?;
    let rows = stmt
        .query_map(params![session_id], row_to_stored_message)
        .map_err(db_err)?;
    rows.collect::<rusqlite::Result<Vec<_>>>().map_err(db_err)
}

fn session_has_message_match(
    conn: &Connection,
    session_id: i64,
    needle_lower: &str,
) -> Result<bool> {
    Ok(first_matching_message(conn, session_id, needle_lower)?.is_some())
}

fn first_matching_message(
    conn: &Connection,
    session_id: i64,
    needle_lower: &str,
) -> Result<Option<String>> {
    let mut stmt = conn
        .prepare("SELECT content FROM messages WHERE session_id = ?1 ORDER BY seq")
        .map_err(db_err)?;
    let rows = stmt
        .query_map(params![session_id], |row| row.get::<_, String>(0))
        .map_err(db_err)?;
    for row in rows {
        let content = row.map_err(db_err)?;
        if content.to_lowercase().contains(needle_lower) {
            return Ok(Some(content));
        }
    }
    Ok(None)
}

fn make_snippet(text: &str, needle_lower: &str, max_chars: usize) -> String {
    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let chars: Vec<char> = flat.chars().collect();
    if chars.len() <= max_chars {
        return flat;
    }

    let flat_lower = flat.to_lowercase();
    let match_char_idx = flat_lower
        .find(needle_lower)
        .map(|byte_idx| flat_lower[..byte_idx].chars().count())
        .unwrap_or(0);
    let context = max_chars / 2;
    let start = match_char_idx.saturating_sub(context);
    let end = (start + max_chars).min(chars.len());
    let start = end.saturating_sub(max_chars);

    let mut out = String::new();
    if start > 0 {
        out.push_str("...");
    }
    out.extend(&chars[start..end]);
    if end < chars.len() {
        out.push_str("...");
    }
    out
}

fn slugify_title(title: &str) -> String {
    let mut slug = String::new();
    let mut prev_dash = false;
    for ch in title.chars() {
        if ch.is_ascii_alphanumeric() {
            slug.push(ch.to_ascii_lowercase());
            prev_dash = false;
        } else if !prev_dash && !slug.is_empty() {
            slug.push('-');
            prev_dash = true;
        }
    }
    let trimmed = slug.trim_matches('-');
    if trimmed.is_empty() {
        "session".to_string()
    } else {
        trimmed.to_string()
    }
}

fn render_markdown(session: &Session, messages: &[StoredMessage]) -> String {
    let mut out = format!("# {}\n\n", session.title);
    out.push_str(&format!("- Session ID: {}\n", session.id));
    out.push_str(&format!("- Harness: {}\n", session.harness_id));
    if let Some(model) = &session.model {
        out.push_str(&format!("- Model: {model}\n"));
    }
    if !session.created_at.is_empty() {
        out.push_str(&format!("- Created: {}\n", session.created_at));
    }
    if !session.updated_at.is_empty() {
        out.push_str(&format!("- Updated: {}\n", session.updated_at));
    }
    if let Some(prompt) = &session.system_prompt {
        out.push_str("\n## System Prompt\n\n");
        out.push_str(prompt);
        out.push('\n');
    }
    out.push_str("\n## Messages\n");
    for msg in messages {
        out.push_str(&format!(
            "\n### {} (#{})\n\n{}\n",
            msg.role, msg.seq, msg.content
        ));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn session_lifecycle() {
        let store = DocStore::in_memory().expect("open");
        let id = store.create_session("s", "mock").expect("create");
        assert_eq!(id, 1);
        let s = store.get_session(1).expect("get").expect("some");
        assert_eq!(s.title, "s");
        assert_eq!(s.harness_id, "mock");
        assert!(!s.pinned);
        assert!(!s.archived);
        assert!(s.trashed_at.is_none());
        assert!(!s.created_at.is_empty());
        assert!(!s.updated_at.is_empty());
        assert_eq!(store.list_sessions().expect("list").len(), 1);
    }

    #[test]
    fn message_append_and_list() {
        let store = DocStore::in_memory().expect("open");
        let id = store.create_session("s", "mock").expect("create");
        store
            .append_message(
                id,
                &Message {
                    role: "user".into(),
                    content: "hi".into(),
                },
            )
            .expect("append");
        store
            .append_message_with_meta(
                id,
                &Message {
                    role: "assistant".into(),
                    content: "[mock echo] hi".into(),
                },
                Some(&json!({"model": "mock-1", "tokens": 5})),
            )
            .expect("append meta");
        let msgs = store.list_messages(id).expect("list");
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0].seq, 1);
        assert!(msgs[0].metadata.is_none());
        assert_eq!(msgs[1].seq, 2);
        assert_eq!(msgs[1].content, "[mock echo] hi");
        assert_eq!(
            msgs[1].metadata,
            Some(json!({"model": "mock-1", "tokens": 5}))
        );
    }

    #[test]
    fn get_missing_session_is_none() {
        let store = DocStore::in_memory().expect("open");
        assert!(store.get_session(999).expect("get").is_none());
    }

    #[test]
    fn delete_session_removes_messages() {
        let store = DocStore::in_memory().expect("open");
        let id = store.create_session("s", "mock").expect("create");
        store
            .append_message(
                id,
                &Message {
                    role: "user".into(),
                    content: "hi".into(),
                },
            )
            .expect("append");

        assert!(store.delete_session(id).expect("delete"));
        assert!(store.get_session(id).expect("get").is_none());
        assert!(store.list_messages(id).expect("messages").is_empty());
        assert!(!store.delete_session(id).expect("delete again"));
    }

    #[test]
    fn legacy_db_migrates_idempotently() {
        let path = std::env::temp_dir().join(format!(
            "a2all-doc-legacy-{}-{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_file(&path);

        // Seed the original 2-table schema with legacy data.
        {
            let conn = Connection::open(&path).expect("open legacy");
            conn.execute_batch(
                "CREATE TABLE sessions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    title TEXT NOT NULL,
                    harness_id TEXT NOT NULL,
                    created_at TEXT NOT NULL DEFAULT (datetime('now'))
                 );
                 CREATE TABLE messages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    session_id INTEGER NOT NULL,
                    seq INTEGER NOT NULL,
                    role TEXT NOT NULL,
                    content TEXT NOT NULL,
                    FOREIGN KEY (session_id) REFERENCES sessions(id) ON DELETE CASCADE,
                    UNIQUE (session_id, seq)
                 );
                 INSERT INTO sessions (title, harness_id, created_at)
                 VALUES ('Legacy chat', 'mock', '2026-01-01 00:00:00');
                 INSERT INTO messages (session_id, seq, role, content)
                 VALUES (1, 1, 'user', 'hello from legacy');",
            )
            .expect("seed legacy");
        }

        // Open twice to confirm idempotency with zero duplicate-column errors.
        for _ in 0..2 {
            let store = DocStore::open(&path).expect("migrate legacy");
            let s = store.get_session(1).expect("get").expect("present");
            assert_eq!(s.title, "Legacy chat");
            assert_eq!(s.harness_id, "mock");
            assert_eq!(s.created_at, "2026-01-01 00:00:00");
            assert_eq!(s.updated_at, "2026-01-01 00:00:00");
            assert!(!s.pinned);
            assert!(!s.archived);
            assert!(s.trashed_at.is_none());

            let msgs = store.list_messages(1).expect("msgs");
            assert_eq!(msgs.len(), 1);
            assert_eq!(msgs[0].content, "hello from legacy");
            assert!(msgs[0].metadata.is_none());
        }

        let store = DocStore::open(&path).expect("reopen");
        assert!(store.set_session_pinned(1, true).expect("pin"));
        assert!(store
            .update_session_settings(
                1,
                &SessionSettings {
                    model: Some("m1".into()),
                    temperature: Some(0.5),
                    max_tokens: Some(256),
                    system_prompt: Some("sys".into()),
                    context_budget_tokens: Some(2048),
                    max_steps: Some(8),
                }
            )
            .expect("settings"));
        let s = store.get_session(1).expect("get").expect("present");
        assert!(s.pinned);
        assert_eq!(s.model.as_deref(), Some("m1"));
        assert_eq!(s.temperature, Some(0.5));
        assert_eq!(s.max_tokens, Some(256));
        assert_eq!(s.system_prompt.as_deref(), Some("sys"));
        assert_eq!(s.context_budget_tokens, Some(2048));
        assert_eq!(s.max_steps, Some(8));

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn session_management_filters_and_trash() {
        let store = DocStore::in_memory().expect("open");
        let s1 = store.create_session("Alpha", "mock").expect("s1");
        let s2 = store.create_session("Beta", "claude").expect("s2");
        let s3 = store.create_session("Gamma", "mock").expect("s3");

        assert!(store.rename_session(s1, "Alpha Renamed").expect("rename"));
        assert!(store.set_session_pinned(s2, true).expect("pin"));
        assert!(store.set_session_archived(s3, true).expect("archive"));

        // Default list_sessions returns non-trashed, pinned first then id ASC.
        let all_non_trashed = store.list_sessions().expect("list");
        let ids: Vec<i64> = all_non_trashed.iter().map(|s| s.id).collect();
        assert_eq!(ids, vec![s2, s1, s3]);

        // Filtered queries.
        let active = store
            .list_sessions_filtered(SessionFilter::Active, None, None)
            .expect("active");
        assert_eq!(
            active.iter().map(|s| s.id).collect::<Vec<_>>(),
            vec![s2, s1]
        );
        let active_mock = store
            .list_sessions_filtered(SessionFilter::Active, Some("renamed"), Some("mock"))
            .expect("active filtered");
        assert_eq!(active_mock.len(), 1);
        assert_eq!(active_mock[0].title, "Alpha Renamed");

        let pinned = store
            .list_sessions_filtered(SessionFilter::Pinned, None, None)
            .expect("pinned");
        assert_eq!(pinned.iter().map(|s| s.id).collect::<Vec<_>>(), vec![s2]);

        let archived = store
            .list_sessions_filtered(SessionFilter::Archived, None, None)
            .expect("archived");
        assert_eq!(archived.iter().map(|s| s.id).collect::<Vec<_>>(), vec![s3]);

        // Trash & restore (restore clears trashed_at AND sets archived = 0).
        assert!(store.trash_session(s3).expect("trash"));
        let trashed = store
            .list_sessions_filtered(SessionFilter::Trash, None, None)
            .expect("trash list");
        assert_eq!(trashed.iter().map(|s| s.id).collect::<Vec<_>>(), vec![s3]);
        assert!(store.restore_session(s3).expect("restore"));
        let restored = store.get_session(s3).expect("get").expect("some");
        assert!(restored.trashed_at.is_none());
        assert!(!restored.archived);

        // Empty trash removes trashed sessions and their messages.
        assert!(store.trash_session(s1).expect("trash s1"));
        store
            .append_message(
                s1,
                &Message {
                    role: "user".into(),
                    content: "bye".into(),
                },
            )
            .expect("msg");
        assert_eq!(store.empty_trash().expect("empty"), 1);
        assert!(store.get_session(s1).expect("get").is_none());
        assert!(store.list_messages(s1).expect("msgs").is_empty());
        assert_eq!(
            store
                .list_sessions_filtered(SessionFilter::All, None, None)
                .expect("all")
                .len(),
            2
        );
    }

    #[test]
    fn duplicate_and_settings_and_truncate_helpers() {
        let store = DocStore::in_memory().expect("open");
        let s1 = store.create_session("Original", "mock").expect("s1");
        store
            .update_session_settings(
                s1,
                &SessionSettings {
                    model: Some("claude-sonnet".into()),
                    temperature: Some(0.75),
                    max_tokens: Some(1024),
                    system_prompt: Some("Be brief".into()),
                    context_budget_tokens: Some(4096),
                    max_steps: Some(10),
                },
            )
            .expect("settings");
        store
            .append_message(
                s1,
                &Message {
                    role: "user".into(),
                    content: "q1".into(),
                },
            )
            .expect("m1");
        store
            .append_message_with_meta(
                s1,
                &Message {
                    role: "assistant".into(),
                    content: "a1".into(),
                },
                Some(&json!({"finish": "stop"})),
            )
            .expect("m2");

        let dup = store
            .duplicate_session(s1, None)
            .expect("dup")
            .expect("created");
        let dup_s = store.get_session(dup).expect("get").expect("some");
        assert_eq!(dup_s.title, "Original (copy)");
        assert_eq!(dup_s.model.as_deref(), Some("claude-sonnet"));
        assert_eq!(dup_s.system_prompt.as_deref(), Some("Be brief"));
        assert_eq!(dup_s.context_budget_tokens, Some(4096));
        assert_eq!(dup_s.max_steps, Some(10));
        let dup_msgs = store.list_messages(dup).expect("dup msgs");
        assert_eq!(dup_msgs.len(), 2);
        assert_eq!(dup_msgs[1].metadata, Some(json!({"finish": "stop"})));

        let dup_named = store
            .duplicate_session(s1, Some("Custom Name"))
            .expect("dup")
            .expect("created");
        assert_eq!(
            store.get_session(dup_named).unwrap().unwrap().title,
            "Custom Name"
        );
        assert!(store
            .duplicate_session(999, None)
            .expect("missing")
            .is_none());

        // delete_last_assistant_message deletes trailing assistant only.
        let removed = store
            .delete_last_assistant_message(s1)
            .expect("del last")
            .expect("was assistant");
        assert_eq!(removed.content, "a1");
        assert!(store
            .delete_last_assistant_message(s1)
            .expect("del again")
            .is_none());

        // delete_messages_from_seq removes tail cleanly.
        store
            .append_message(
                s1,
                &Message {
                    role: "assistant".into(),
                    content: "a1-v2".into(),
                },
            )
            .expect("m2b");
        store
            .append_message(
                s1,
                &Message {
                    role: "user".into(),
                    content: "q2".into(),
                },
            )
            .expect("m3");
        assert_eq!(store.delete_messages_from_seq(s1, 2).expect("truncate"), 2);
        let remaining = store.list_messages(s1).expect("remaining");
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].content, "q1");
    }

    #[test]
    fn search_export_activities_usage_and_stats() {
        let store = DocStore::in_memory().expect("open");
        let s1 = store
            .create_session("Rust Async Guide", "mock")
            .expect("s1");
        let s2 = store.create_session("Notes", "claude").expect("s2");
        store
            .append_message(
                s1,
                &Message {
                    role: "user".into(),
                    content: "Explain tokio channels and select macros.".into(),
                },
            )
            .expect("m1");
        store
            .append_message(
                s2,
                &Message {
                    role: "assistant".into(),
                    content: "Prefix words before a very specific Rust keyword appears in this long message so snippet generation can center properly around the matching term in the middle.".into(),
                },
            )
            .expect("m2");
        store.set_session_archived(s2, true).expect("archive s2");

        // Search excludes archived by default.
        let hits = store.search_sessions("rust", false, false).expect("search");
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].session.id, s1);
        assert_eq!(hits[0].matched_in, "title");

        let hits_all = store
            .search_sessions("rust", true, false)
            .expect("search all");
        assert_eq!(hits_all.len(), 2);
        assert_eq!(hits_all[0].matched_in, "title");
        assert_eq!(hits_all[1].matched_in, "message");
        assert!(hits_all[1].snippet.to_lowercase().contains("rust"));

        // Export markdown & json.
        let md = store
            .export_session(s1, "markdown")
            .expect("export md")
            .expect("exists");
        assert_eq!(md.filename, format!("rust-async-guide-{s1}.md"));
        assert!(md.content.contains("# Rust Async Guide"));
        assert!(md.content.contains("tokio channels"));

        let js = store
            .export_session(s1, "json")
            .expect("export json")
            .expect("exists");
        assert_eq!(js.filename, format!("rust-async-guide-{s1}.json"));
        let parsed: Value = serde_json::from_str(&js.content).expect("valid json");
        assert_eq!(parsed["session"]["id"], json!(s1));
        assert_eq!(parsed["messages"].as_array().unwrap().len(), 1);
        assert!(store.export_session(s1, "xml").is_err());

        // Activities.
        store
            .append_activity(
                Some(s1),
                "turn-1",
                ActivityKind::ToolCall,
                "Read",
                "Cargo.toml",
                Some(&json!({"path": "Cargo.toml"})),
                "ok",
            )
            .expect("act1");
        store
            .append_activity(
                Some(s1),
                "turn-1",
                ActivityKind::Error,
                "Oops",
                "boom",
                None,
                "failed",
            )
            .expect("act2");
        let acts = store.list_activities(Some(s1), None, 10).expect("acts");
        assert_eq!(acts.len(), 2);
        assert_eq!(acts[0].kind, ActivityKind::Error);
        let tool_acts = store
            .list_activities(Some(s1), Some(ActivityKind::ToolCall), 10)
            .expect("tool acts");
        assert_eq!(tool_acts.len(), 1);
        assert_eq!(tool_acts[0].payload, Some(json!({"path": "Cargo.toml"})));

        // Usage logs & summary.
        store
            .record_usage(
                Some(s1),
                "mock",
                Some("mock-1"),
                100,
                50,
                150,
                Some(200),
                true,
                None,
            )
            .expect("u1");
        store
            .record_usage(
                Some(s1),
                "mock",
                Some("mock-1"),
                20,
                0,
                20,
                Some(400),
                false,
                Some("timeout"),
            )
            .expect("u2");
        store
            .record_usage(Some(s2), "claude", None, 40, 60, 100, Some(300), true, None)
            .expect("u3");

        let global = store.usage_summary(None).expect("global summary");
        assert_eq!(global.total_input_tokens, 160);
        assert_eq!(global.total_output_tokens, 110);
        assert_eq!(global.total_tokens, 270);
        assert_eq!(global.total_requests, 3);
        assert_eq!(global.failed_requests, 1);
        assert!((global.avg_latency_ms - 300.0).abs() < 1e-6);
        assert_eq!(global.by_harness.len(), 2);
        assert_eq!(global.by_harness[0].harness_id, "mock");
        assert_eq!(global.by_harness[0].failed_requests, 1);
        assert_eq!(global.by_model.len(), 2);
        assert_eq!(global.by_model[0].model, "mock-1");
        assert_eq!(global.by_model[1].model, "unknown");

        let scoped = store.usage_summary(Some(s1)).expect("scoped summary");
        assert_eq!(scoped.total_requests, 2);
        assert_eq!(scoped.total_tokens, 170);

        // Stats.
        let stats = store.db_stats().expect("stats");
        assert_eq!(
            stats,
            DbStats {
                sessions: 2,
                messages: 2,
                activities: 2,
            }
        );
    }

    #[test]
    fn policy_audit_append_list_resolve_and_cancel() {
        let store = DocStore::in_memory().expect("open");
        let sid = store.create_session("audit", "mock").expect("session");
        store
            .append_policy_audit(&NewPolicyAuditEntry {
                approval_id: Some("apr-1"),
                session_id: Some(sid),
                turn_id: Some("turn-1"),
                harness_id: Some("mock"),
                tool_name: Some("bash"),
                action_kind: "run_command",
                target: "echo [REDACTED]",
                decision: "ask",
                reason: Some("needs approval"),
                rule_id: Some("builtin:default"),
                policy_mode: "audit_only",
                approval_status: Some("pending"),
                timestamp_ms: 1234,
            })
            .expect("insert 1");
        store
            .append_policy_audit(&NewPolicyAuditEntry {
                approval_id: Some("apr-2"),
                session_id: Some(sid),
                turn_id: Some("turn-2"),
                harness_id: Some("mock"),
                tool_name: Some("write_file"),
                action_kind: "write_file",
                target: "a.rs",
                decision: "ask",
                reason: Some("needs approval"),
                rule_id: Some("builtin:default"),
                policy_mode: "audit_only",
                approval_status: Some("pending"),
                timestamp_ms: 1235,
            })
            .expect("insert 2");

        let pending = store.list_policy_audit(Some(sid), true, 10).unwrap();
        assert_eq!(pending.len(), 2);
        let resolved = store
            .resolve_policy_approval("apr-1", "approved")
            .unwrap()
            .expect("resolved");
        assert_eq!(resolved.approval_status.as_deref(), Some("approved"));
        assert!(resolved.resolved_at.is_some());
        assert!(store
            .resolve_policy_approval("apr-1", "denied")
            .unwrap()
            .is_none());

        let cancelled = store.cancel_pending_approvals_for_turn("turn-2").unwrap();
        assert_eq!(cancelled, 1);
        assert!(store
            .list_policy_audit(Some(sid), true, 10)
            .unwrap()
            .is_empty());
        store
            .append_policy_audit(&NewPolicyAuditEntry {
                approval_id: None,
                session_id: Some(sid),
                turn_id: Some("turn-3"),
                harness_id: Some("mock"),
                tool_name: Some("read_file"),
                action_kind: "read_file",
                target: "README.md",
                decision: "allow",
                reason: None,
                rule_id: Some("default:allow-workspace-read"),
                policy_mode: "audit_only",
                approval_status: None,
                timestamp_ms: 1236,
            })
            .expect("insert allow");
        let approvals_all = store.list_approvals(Some(sid), false, 10).unwrap();
        assert_eq!(approvals_all.len(), 2);
        let all = store.list_policy_audit(Some(sid), false, 10).unwrap();
        assert_eq!(all.len(), 3);
        assert_eq!(
            approvals_all[0].approval_status.as_deref(),
            Some("cancelled")
        );
    }

    #[test]
    fn finish_turn_activities_transitions_only_matching_turn() {
        let store = DocStore::in_memory().expect("store");
        let sid = store.create_session("act", "mock").expect("session");
        store
            .append_activity(
                Some(sid),
                "turn-a",
                ActivityKind::Progress,
                "starting",
                "running turn a",
                None,
                "running",
            )
            .expect("a running");
        store
            .append_activity(
                Some(sid),
                "turn-a",
                ActivityKind::Usage,
                "Token usage",
                "10 tokens",
                None,
                "completed",
            )
            .expect("a completed");
        store
            .append_activity(
                Some(sid),
                "turn-b",
                ActivityKind::Progress,
                "starting",
                "running turn b",
                None,
                "running",
            )
            .expect("b running");

        let updated = store
            .finish_turn_activities("turn-a", "completed")
            .expect("finish a");
        assert_eq!(updated, 1);

        let rows = store.list_activities(Some(sid), None, 10).expect("list");
        let status_for = |turn: &str, kind: ActivityKind| {
            rows.iter()
                .find(|r| r.turn_id == turn && r.kind == kind)
                .map(|r| r.status.as_str())
        };
        assert_eq!(
            status_for("turn-a", ActivityKind::Progress),
            Some("completed")
        );
        assert_eq!(status_for("turn-a", ActivityKind::Usage), Some("completed"));
        assert_eq!(
            status_for("turn-b", ActivityKind::Progress),
            Some("running")
        );
    }
}
