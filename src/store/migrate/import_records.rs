use rusqlite::{params, Connection, OptionalExtension, Transaction};

use crate::core::chunking::{chunk_event_content, format_fts_date_tokens};
use crate::core::domain::{ActorRole, CandidateKind};
use crate::core::error::Result;
use crate::store::schema::has_column;

use super::{rewrite_scope, MigrateDbReport};

struct SourceEventRow {
    id: String,
    session_id: String,
    scope_uri: String,
    author_id: String,
    raw_role: String,
    content_raw: String,
    occurred_at: String,
    ingested_at: String,
    sha256: String,
    verification_status: String,
    consolidated_at: Option<String>,
    token_estimate: i64,
    idempotency_key: Option<String>,
}

struct SourceItemRow {
    id: String,
    item_type: String,
    scope_uri: String,
    author_id: String,
    content: String,
    source_event_ids: String,
    valid_from: String,
    valid_to: Option<String>,
    status: String,
    supersedes_id: Option<String>,
    confidence: f64,
    reinforcement_count: i64,
    last_accessed_at: Option<String>,
    created_at: String,
    verification_status: String,
}

pub(super) fn import_events(
    src: &Connection,
    tx: &Transaction<'_>,
    rewrite_legacy_personal: bool,
    report: &mut MigrateDbReport,
) -> Result<()> {
    let src_has_actor_role = has_column(src, "memory_events", "actor_role")?;
    let event_sql = if src_has_actor_role {
        "SELECT id, session_id, scope_uri, author_id, actor_role, content_raw,
                occurred_at, ingested_at, sha256, verification_status,
                consolidated_at, token_estimate, idempotency_key
         FROM memory_events
         ORDER BY seq_no ASC"
    } else {
        "SELECT id, session_id, scope_uri, author_id, author_id, content_raw,
                occurred_at, ingested_at, sha256, verification_status,
                consolidated_at, token_estimate, idempotency_key
         FROM memory_events
         ORDER BY seq_no ASC"
    };

    let mut stmt = src.prepare(event_sql)?;
    let rows = stmt.query_map([], |row| {
        Ok(SourceEventRow {
            id: row.get(0)?,
            session_id: row.get(1)?,
            scope_uri: row.get(2)?,
            author_id: row.get(3)?,
            raw_role: row.get(4)?,
            content_raw: row.get(5)?,
            occurred_at: row.get(6)?,
            ingested_at: row.get(7)?,
            sha256: row.get(8)?,
            verification_status: row.get(9)?,
            consolidated_at: row.get(10)?,
            token_estimate: row.get(11)?,
            idempotency_key: row.get(12)?,
        })
    })?;

    for row in rows {
        let evt = row?;
        if is_tombstoned(tx, &evt.id)? {
            report.skipped_events += 1;
            continue;
        }
        let scope_uri = rewrite_scope(&evt.scope_uri, rewrite_legacy_personal);
        let exists: Option<i64> = tx
            .query_row(
                "SELECT 1 FROM memory_events
                 WHERE id = ?1
                    OR (idempotency_key IS NOT NULL AND idempotency_key = ?2)
                    OR (scope_uri = ?3 AND sha256 = ?4 AND occurred_at = ?5)
                 LIMIT 1",
                params![
                    evt.id,
                    evt.idempotency_key,
                    scope_uri,
                    evt.sha256,
                    evt.occurred_at
                ],
                |r| r.get(0),
            )
            .optional()?;
        if exists.is_some() {
            // Another machine already consolidated this event: do not consolidate it again here.
            if let Some(consolidated_at) = &evt.consolidated_at {
                tx.execute(
                    "UPDATE memory_events SET consolidated_at = ?2
                     WHERE id = ?1 AND consolidated_at IS NULL",
                    params![evt.id, consolidated_at],
                )?;
            }
            report.skipped_events += 1;
            continue;
        }

        let actor_role = if src_has_actor_role {
            ActorRole::parse(&evt.raw_role)
        } else {
            ActorRole::from_legacy_author(&evt.author_id)
        };

        tx.execute(
            "INSERT INTO memory_events (
                id, session_id, scope_uri, author_id, actor_role, content_raw,
                occurred_at, ingested_at, sha256, verification_status,
                consolidated_at, token_estimate, idempotency_key
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
            params![
                evt.id,
                evt.session_id,
                scope_uri,
                evt.author_id,
                actor_role.as_str(),
                evt.content_raw,
                evt.occurred_at,
                evt.ingested_at,
                evt.sha256,
                evt.verification_status,
                evt.consolidated_at,
                evt.token_estimate,
                evt.idempotency_key,
            ],
        )?;

        let date_tokens = format_fts_date_tokens(&evt.occurred_at);
        let fts_content = if date_tokens.is_empty() {
            evt.content_raw.clone()
        } else {
            format!("{}\n{date_tokens}", evt.content_raw)
        };
        tx.execute(
            "INSERT INTO fts_memories (record_id, record_kind, scope_uri, content)
             VALUES (?1, ?2, ?3, ?4)",
            params![
                evt.id,
                CandidateKind::RawEvent.as_str(),
                scope_uri,
                fts_content
            ],
        )?;

        let is_user_role =
            actor_role == ActorRole::User && !evt.author_id.eq_ignore_ascii_case("session");
        for chunk in chunk_event_content(&evt.content_raw, Some(&evt.occurred_at)) {
            let is_user_chunk = chunk.is_user_digest || is_user_role;
            tx.execute(
                "INSERT INTO fts_chunks (
                    record_id, chunk_index, record_kind, scope_uri, is_user_chunk, content
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    evt.id,
                    chunk.chunk_index as i64,
                    CandidateKind::RawEvent.as_str(),
                    scope_uri,
                    i64::from(is_user_chunk),
                    chunk.fts_text,
                ],
            )?;
        }

        report.imported_events += 1;
    }
    Ok(())
}

pub(super) fn import_items(
    src: &Connection,
    tx: &Transaction<'_>,
    rewrite_legacy_personal: bool,
    report: &mut MigrateDbReport,
) -> Result<()> {
    let src_has_item_author = has_column(src, "memory_items", "author_id")?;
    let item_sql = if src_has_item_author {
        "SELECT id, item_type, scope_uri, author_id, content, source_event_ids,
                valid_from, valid_to, status, supersedes_id, confidence,
                reinforcement_count, last_accessed_at, created_at, verification_status
         FROM memory_items"
    } else {
        "SELECT id, item_type, scope_uri, 'me', content, source_event_ids,
                valid_from, valid_to, status, supersedes_id, confidence,
                reinforcement_count, last_accessed_at, created_at, verification_status
         FROM memory_items"
    };

    let mut stmt = src.prepare(item_sql)?;
    let rows = stmt.query_map([], |row| {
        Ok(SourceItemRow {
            id: row.get(0)?,
            item_type: row.get(1)?,
            scope_uri: row.get(2)?,
            author_id: row.get(3)?,
            content: row.get(4)?,
            source_event_ids: row.get(5)?,
            valid_from: row.get(6)?,
            valid_to: row.get(7)?,
            status: row.get(8)?,
            supersedes_id: row.get(9)?,
            confidence: row.get(10)?,
            reinforcement_count: row.get(11)?,
            last_accessed_at: row.get(12)?,
            created_at: row.get(13)?,
            verification_status: row.get(14)?,
        })
    })?;

    for row in rows {
        let item = row?;
        if is_tombstoned(tx, &item.id)? {
            report.skipped_items += 1;
            continue;
        }
        let exists: Option<i64> = tx
            .query_row(
                "SELECT 1 FROM memory_items WHERE id = ?1 LIMIT 1",
                params![item.id],
                |r| r.get(0),
            )
            .optional()?;
        if exists.is_some() {
            // The other machine retired this item (superseded, archived): retire it here too.
            report.updated_items += tx.execute(
                "UPDATE memory_items SET status = ?2, valid_to = ?3
                 WHERE id = ?1 AND status = 'active' AND ?2 != 'active'",
                params![item.id, item.status, item.valid_to],
            )?;
            report.skipped_items += 1;
            continue;
        }

        let scope_uri = rewrite_scope(&item.scope_uri, rewrite_legacy_personal);
        tx.execute(
            "INSERT INTO memory_items (
                id, item_type, scope_uri, author_id, content, source_event_ids,
                valid_from, valid_to, status, supersedes_id, confidence,
                reinforcement_count, last_accessed_at, created_at, verification_status
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
            params![
                item.id,
                item.item_type,
                scope_uri,
                item.author_id,
                item.content,
                item.source_event_ids,
                item.valid_from,
                item.valid_to,
                item.status,
                item.supersedes_id,
                item.confidence,
                item.reinforcement_count,
                item.last_accessed_at,
                item.created_at,
                item.verification_status,
            ],
        )?;

        tx.execute(
            "INSERT INTO fts_memories (record_id, record_kind, scope_uri, content)
             VALUES (?1, ?2, ?3, ?4)",
            params![
                item.id,
                CandidateKind::CuratedItem.as_str(),
                scope_uri,
                item.content
            ],
        )?;
        report.imported_items += 1;
    }
    Ok(())
}

fn is_tombstoned(tx: &Transaction<'_>, record_id: &str) -> Result<bool> {
    let found: Option<i64> = tx
        .query_row(
            "SELECT 1 FROM memory_tombstones WHERE record_id = ?1 LIMIT 1",
            params![record_id],
            |r| r.get(0),
        )
        .optional()?;
    Ok(found.is_some())
}
