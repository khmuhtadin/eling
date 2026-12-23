mod import_records;
mod import_vectors;

use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::Path;

use crate::core::domain::ScopeUri;
use crate::core::error::Result;
use crate::store::forget::apply_tombstones;
use crate::store::MemoryStore;

use import_records::{import_events, import_items};
use import_vectors::{import_chunk_vectors, import_entities, import_links, import_vectors};

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct MigrateDbReport {
    pub imported_events: usize,
    pub skipped_events: usize,
    pub imported_items: usize,
    pub skipped_items: usize,
    pub imported_entities: usize,
    pub imported_links: usize,
    pub imported_vectors: usize,
    pub updated_items: usize,
    pub applied_tombstones: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScopeSummary {
    pub scope_uri: ScopeUri,
    pub space: Option<String>,
    pub event_count: usize,
    pub item_count: usize,
}

impl MemoryStore {
    pub fn list_scopes(&self) -> Result<Vec<ScopeSummary>> {
        let mut counts: BTreeMap<String, (usize, usize)> = BTreeMap::new();
        {
            let mut stmt = self
                .conn
                .prepare("SELECT scope_uri, COUNT(*) FROM memory_events GROUP BY scope_uri")?;
            let rows = stmt.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
            })?;
            for row in rows {
                let (scope, count) = row?;
                counts.entry(scope).or_default().0 = count.max(0) as usize;
            }
        }
        {
            let mut stmt = self.conn.prepare(
                "SELECT scope_uri, COUNT(*) FROM memory_items WHERE status != 'deleted' GROUP BY scope_uri",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
            })?;
            for row in rows {
                let (scope, count) = row?;
                counts.entry(scope).or_default().1 = count.max(0) as usize;
            }
        }

        let mut summaries = Vec::with_capacity(counts.len());
        for (raw, (event_count, item_count)) in counts {
            if let Ok(scope_uri) = ScopeUri::parse(&raw) {
                let space = scope_uri.space_name().map(ToString::to_string);
                summaries.push(ScopeSummary {
                    scope_uri,
                    space,
                    event_count,
                    item_count,
                });
            }
        }
        Ok(summaries)
    }

    pub fn import_from_db(
        &self,
        source_path: &Path,
        rewrite_legacy_personal: bool,
    ) -> Result<MigrateDbReport> {
        let src = Connection::open_with_flags(source_path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let mut report = MigrateDbReport::default();
        let tx = self.conn.unchecked_transaction()?;

        if table_exists(&src, "memory_tombstones")? {
            let mut stmt = src.prepare("SELECT record_id, deleted_at FROM memory_tombstones")?;
            let rows = stmt.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            for row in rows {
                let (record_id, deleted_at) = row?;
                tx.execute(
                    "INSERT OR IGNORE INTO memory_tombstones (record_id, deleted_at)
                     VALUES (?1, ?2)",
                    params![record_id, deleted_at],
                )?;
            }
            report.applied_tombstones = apply_tombstones(&tx)?;
        }
        if table_exists(&src, "memory_events")? {
            import_events(&src, &tx, rewrite_legacy_personal, &mut report)?;
        }
        if table_exists(&src, "memory_items")? {
            import_items(&src, &tx, rewrite_legacy_personal, &mut report)?;
        }
        if table_exists(&src, "memory_entities")? {
            import_entities(&src, &tx, rewrite_legacy_personal, &mut report)?;
        }
        if table_exists(&src, "memory_links")? {
            import_links(&src, &tx, rewrite_legacy_personal, &mut report)?;
        }
        if table_exists(&src, "memory_vectors")? {
            import_vectors(&src, &tx, rewrite_legacy_personal, &mut report)?;
        }
        if table_exists(&src, "memory_chunk_vectors")? {
            import_chunk_vectors(&src, &tx, rewrite_legacy_personal, &mut report)?;
        }

        tx.commit()?;
        Ok(report)
    }
}

fn table_exists(conn: &Connection, table: &str) -> Result<bool> {
    let found: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1 LIMIT 1",
            params![table],
            |row| row.get(0),
        )
        .optional()?;
    Ok(found.is_some())
}

pub(super) fn rewrite_scope(raw: &str, rewrite_legacy_personal: bool) -> String {
    if !rewrite_legacy_personal {
        return raw.to_string();
    }
    match ScopeUri::parse(raw) {
        Ok(parsed) => parsed.rewrite_legacy_personal().as_str().to_string(),
        Err(_) => raw.to_string(),
    }
}
