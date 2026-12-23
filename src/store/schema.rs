use rusqlite::{params, Connection};

use crate::core::error::Result;

pub(crate) const SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS memory_events (
    seq_no INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT UNIQUE NOT NULL,
    session_id TEXT NOT NULL,
    scope_uri TEXT NOT NULL,
    author_id TEXT NOT NULL,
    actor_role TEXT NOT NULL DEFAULT 'user',
    content_raw TEXT NOT NULL,
    occurred_at TEXT NOT NULL,
    ingested_at TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    verification_status TEXT NOT NULL,
    consolidated_at TEXT,
    token_estimate INTEGER NOT NULL DEFAULT 0,
    idempotency_key TEXT UNIQUE
);

CREATE INDEX IF NOT EXISTS idx_events_scope_time
    ON memory_events (scope_uri, occurred_at);

CREATE INDEX IF NOT EXISTS idx_events_unconsolidated
    ON memory_events (consolidated_at, seq_no);

CREATE TABLE IF NOT EXISTS memory_items (
    id TEXT PRIMARY KEY,
    item_type TEXT NOT NULL,
    scope_uri TEXT NOT NULL,
    author_id TEXT NOT NULL DEFAULT 'me',
    content TEXT NOT NULL,
    source_event_ids TEXT NOT NULL,
    valid_from TEXT NOT NULL,
    valid_to TEXT,
    status TEXT NOT NULL,
    supersedes_id TEXT,
    confidence REAL NOT NULL,
    reinforcement_count INTEGER NOT NULL DEFAULT 0,
    last_accessed_at TEXT,
    created_at TEXT NOT NULL,
    verification_status TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_items_scope_status
    ON memory_items (scope_uri, status, item_type);

CREATE TABLE IF NOT EXISTS memory_entities (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    entity_type TEXT NOT NULL,
    scope_uri TEXT NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE (name, scope_uri)
);

CREATE TABLE IF NOT EXISTS memory_links (
    id TEXT PRIMARY KEY,
    source_id TEXT NOT NULL,
    target_id TEXT NOT NULL,
    relation TEXT NOT NULL,
    scope_uri TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_links_source ON memory_links (source_id);
CREATE INDEX IF NOT EXISTS idx_links_target ON memory_links (target_id);

CREATE VIRTUAL TABLE IF NOT EXISTS fts_memories USING fts5(
    record_id UNINDEXED,
    record_kind UNINDEXED,
    scope_uri UNINDEXED,
    content,
    tokenize = 'porter unicode61'
);

CREATE VIRTUAL TABLE IF NOT EXISTS fts_chunks USING fts5(
    record_id UNINDEXED,
    chunk_index UNINDEXED,
    record_kind UNINDEXED,
    scope_uri UNINDEXED,
    is_user_chunk UNINDEXED,
    content,
    tokenize = 'porter unicode61'
);

CREATE TABLE IF NOT EXISTS memory_vectors (
    record_id TEXT PRIMARY KEY,
    record_kind TEXT NOT NULL,
    scope_uri TEXT NOT NULL,
    model_name TEXT NOT NULL,
    dims INTEGER NOT NULL,
    vector BLOB NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_vectors_scope ON memory_vectors (scope_uri);

CREATE TABLE IF NOT EXISTS memory_chunk_vectors (
    record_id TEXT NOT NULL,
    chunk_index INTEGER NOT NULL,
    record_kind TEXT NOT NULL,
    scope_uri TEXT NOT NULL,
    model_name TEXT NOT NULL,
    dims INTEGER NOT NULL,
    vector BLOB NOT NULL,
    is_user_chunk INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (record_id, chunk_index)
);

CREATE INDEX IF NOT EXISTS idx_chunk_vectors_scope ON memory_chunk_vectors (scope_uri);

CREATE TABLE IF NOT EXISTS conversation_injections (
    conversation_id TEXT NOT NULL,
    record_id TEXT NOT NULL,
    injected_at TEXT NOT NULL,
    PRIMARY KEY (conversation_id, record_id)
);

CREATE TABLE IF NOT EXISTS transcript_cursors (
    transcript_path TEXT PRIMARY KEY,
    byte_offset INTEGER NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sleep_leases (
    lease_key TEXT PRIMARY KEY,
    owner_pid INTEGER NOT NULL,
    acquired_at TEXT NOT NULL,
    expires_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS author_trust (
    author_id TEXT NOT NULL,
    domain TEXT NOT NULL,
    trust_score REAL NOT NULL DEFAULT 0.5,
    verified_count INTEGER NOT NULL DEFAULT 0,
    failure_count INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (author_id, domain)
);

CREATE TABLE IF NOT EXISTS memory_tombstones (
    record_id TEXT PRIMARY KEY,
    deleted_at TEXT NOT NULL
);
"#;

/// Records that an event or item was deleted here, so `migrate-db` on another
/// machine deletes it too instead of importing it back.
pub(crate) fn add_tombstone(conn: &Connection, record_id: &str) -> Result<()> {
    conn.execute(
        "INSERT OR IGNORE INTO memory_tombstones (record_id, deleted_at) VALUES (?1, ?2)",
        params![record_id, crate::core::domain::now_iso8601()],
    )?;
    Ok(())
}

pub(crate) fn has_column(conn: &Connection, table: &str, column: &str) -> Result<bool> {
    let sql = format!("PRAGMA table_info({table})");
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map([], |row| row.get::<_, String>(1))?;
    for row in rows {
        if row?.eq_ignore_ascii_case(column) {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) fn migrate_schema(conn: &Connection) -> Result<()> {
    if !has_column(conn, "memory_events", "actor_role")? {
        conn.execute(
            "ALTER TABLE memory_events ADD COLUMN actor_role TEXT NOT NULL DEFAULT 'user'",
            params![],
        )?;
        conn.execute(
            "UPDATE memory_events
             SET actor_role = LOWER(author_id)
             WHERE LOWER(author_id) IN ('user', 'assistant', 'tool', 'tool_error', 'system')",
            params![],
        )?;
    }

    if !has_column(conn, "memory_items", "author_id")? {
        conn.execute(
            "ALTER TABLE memory_items ADD COLUMN author_id TEXT NOT NULL DEFAULT 'me'",
            params![],
        )?;
    }

    conn.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_events_author
            ON memory_events (author_id, scope_uri);
         CREATE INDEX IF NOT EXISTS idx_items_author
            ON memory_items (author_id, scope_uri);",
    )?;
    Ok(())
}
