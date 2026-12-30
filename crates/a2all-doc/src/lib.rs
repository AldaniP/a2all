use a2all_core::{Error, Message, Result};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::Mutex;

/// A durable session record.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Session {
    pub id: i64,
    pub title: String,
    pub harness_id: String,
}

/// A durable message record within a session.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StoredMessage {
    pub session_id: i64,
    pub seq: i64,
    pub role: String,
    pub content: String,
}

/// SQLite-backed durable store for sessions and messages.
pub struct DocStore {
    conn: Mutex<Connection>,
}

impl DocStore {
    /// Open (or create) a store at `path`.
    pub fn open(path: &Path) -> Result<Self> {
        let conn =
            Connection::open(path).map_err(|e| Error::Harness(format!("open sqlite: {e}")))?;
        Self::migrate(&conn).map_err(|e| Error::Harness(format!("migrate: {e}")))?;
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
            "CREATE TABLE IF NOT EXISTS sessions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                title TEXT NOT NULL,
                harness_id TEXT NOT NULL,
                created_at TEXT NOT NULL DEFAULT (datetime('now'))
             );
             CREATE TABLE IF NOT EXISTS messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                session_id INTEGER NOT NULL,
                seq INTEGER NOT NULL,
                role TEXT NOT NULL,
                content TEXT NOT NULL,
                FOREIGN KEY (session_id) REFERENCES sessions(id) ON DELETE CASCADE,
                UNIQUE (session_id, seq)
             );",
        )
    }

    /// Create a new session; returns its id.
    pub fn create_session(&self, title: &str, harness_id: &str) -> Result<i64> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO sessions (title, harness_id) VALUES (?1, ?2)",
            params![title, harness_id],
        )
        .map_err(|e| Error::Harness(e.to_string()))?;
        Ok(conn.last_insert_rowid())
    }

    /// List sessions.
    pub fn list_sessions(&self) -> Result<Vec<Session>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT id, title, harness_id FROM sessions ORDER BY id")
            .map_err(|e| Error::Harness(e.to_string()))?;
        let rows = stmt
            .query_map([], |row| {
                Ok(Session {
                    id: row.get(0)?,
                    title: row.get(1)?,
                    harness_id: row.get(2)?,
                })
            })
            .map_err(|e| Error::Harness(e.to_string()))?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(|e| Error::Harness(e.to_string()))
    }

    /// Get a session by id.
    pub fn get_session(&self, id: i64) -> Result<Option<Session>> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT id, title, harness_id FROM sessions WHERE id = ?1",
            params![id],
            |row| {
                Ok(Session {
                    id: row.get(0)?,
                    title: row.get(1)?,
                    harness_id: row.get(2)?,
                })
            },
        )
        .optional()
        .map_err(|e| Error::Harness(e.to_string()))
    }

    /// Delete a session and all of its persisted messages.
    pub fn delete_session(&self, id: i64) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        conn.execute("DELETE FROM messages WHERE session_id = ?1", params![id])
            .map_err(|e| Error::Harness(e.to_string()))?;
        let deleted = conn
            .execute("DELETE FROM sessions WHERE id = ?1", params![id])
            .map_err(|e| Error::Harness(e.to_string()))?;
        Ok(deleted == 1)
    }

    /// Append a message to a session; returns the assigned sequence number.
    pub fn append_message(&self, session_id: i64, msg: &Message) -> Result<i64> {
        let conn = self.conn.lock().unwrap();
        let next: i64 = conn
            .query_row(
                "SELECT COALESCE(MAX(seq), 0) + 1 FROM messages WHERE session_id = ?1",
                params![session_id],
                |row| row.get(0),
            )
            .map_err(|e| Error::Harness(e.to_string()))?;
        conn.execute(
            "INSERT INTO messages (session_id, seq, role, content) VALUES (?1, ?2, ?3, ?4)",
            params![session_id, next, msg.role, msg.content],
        )
        .map_err(|e| Error::Harness(e.to_string()))?;
        Ok(next)
    }

    /// List all messages in a session, in order.
    pub fn list_messages(&self, session_id: i64) -> Result<Vec<StoredMessage>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT session_id, seq, role, content FROM messages WHERE session_id = ?1 ORDER BY seq",
            )
            .map_err(|e| Error::Harness(e.to_string()))?;
        let rows = stmt
            .query_map(params![session_id], |row| {
                Ok(StoredMessage {
                    session_id: row.get(0)?,
                    seq: row.get(1)?,
                    role: row.get(2)?,
                    content: row.get(3)?,
                })
            })
            .map_err(|e| Error::Harness(e.to_string()))?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(|e| Error::Harness(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_lifecycle() {
        let store = DocStore::in_memory().expect("open");
        let id = store.create_session("s", "mock").expect("create");
        assert_eq!(id, 1);
        let s = store.get_session(1).expect("get").expect("some");
        assert_eq!(s.title, "s");
        assert_eq!(s.harness_id, "mock");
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
            .append_message(
                id,
                &Message {
                    role: "assistant".into(),
                    content: "[mock echo] hi".into(),
                },
            )
            .expect("append");
        let msgs = store.list_messages(id).expect("list");
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0].seq, 1);
        assert_eq!(msgs[1].seq, 2);
        assert_eq!(msgs[1].content, "[mock echo] hi");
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
}
