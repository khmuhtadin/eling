use rusqlite::{params, Transaction};
use std::collections::HashSet;

use crate::core::domain::{CandidateKind, ForgetReport, ScopeUri};
use crate::core::error::Result;
use crate::store::schema::add_tombstone;
use crate::store::{scope_params, MemoryStore};

impl MemoryStore {
    pub fn forget_matching(&self, query: &str, scope_uri: &ScopeUri) -> Result<ForgetReport> {
        let needle = query.trim();
        if needle.is_empty() {
            return Ok(ForgetReport::default());
        }

        let (exact, pattern) = scope_params(scope_uri);
        let like_needle = format!("%{}%", needle.to_lowercase());

        let mut matched_event_ids: HashSet<String> = HashSet::new();
        let mut matched_item_ids: HashSet<String> = HashSet::new();

        for (record_id, kind, _) in self.search_fts(needle, scope_uri, 200)? {
            match kind {
                CandidateKind::RawEvent => {
                    matched_event_ids.insert(record_id);
                }
                CandidateKind::CuratedItem => {
                    matched_item_ids.insert(record_id);
                }
            }
        }

        self.collect_matching_ids(
            "SELECT id FROM memory_events
             WHERE (scope_uri = ?1 OR scope_uri LIKE ?2 ESCAPE '\\')
               AND LOWER(content_raw) LIKE ?3",
            exact,
            &pattern,
            &like_needle,
            &mut matched_event_ids,
        )?;
        self.collect_matching_ids(
            "SELECT id FROM memory_items
             WHERE (scope_uri = ?1 OR scope_uri LIKE ?2 ESCAPE '\\')
               AND LOWER(content) LIKE ?3",
            exact,
            &pattern,
            &like_needle,
            &mut matched_item_ids,
        )?;

        let mut lineage_items: Vec<(String, Vec<String>)> = Vec::new();
        if !matched_event_ids.is_empty() {
            let mut stmt = self.conn.prepare(
                "SELECT id, source_event_ids FROM memory_items
                 WHERE scope_uri = ?1 OR scope_uri LIKE ?2 ESCAPE '\\'",
            )?;
            let rows = stmt.query_map(params![exact, pattern], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            for row in rows {
                let (item_id, sources_raw) = row?;
                if matched_item_ids.contains(&item_id) {
                    continue;
                }
                let sources: Vec<String> = match serde_json::from_str(&sources_raw) {
                    Ok(parsed) => parsed,
                    Err(err) => {
                        eprintln!(
                            "eling warning: malformed source_event_ids for item {item_id}: {err}"
                        );
                        continue;
                    }
                };
                if sources.iter().any(|s| matched_event_ids.contains(s)) {
                    let remaining: Vec<String> = sources
                        .into_iter()
                        .filter(|s| !matched_event_ids.contains(s))
                        .collect();
                    lineage_items.push((item_id, remaining));
                }
            }
        }

        let mut report = ForgetReport::default();
        let mut affected_entities: HashSet<String> = HashSet::new();
        let tx = self.conn.unchecked_transaction()?;

        for (item_id, remaining_sources) in lineage_items {
            if remaining_sources.is_empty() {
                matched_item_ids.insert(item_id);
            } else {
                let json = serde_json::to_string(&remaining_sources)?;
                tx.execute(
                    "UPDATE memory_items SET source_event_ids = ?1 WHERE id = ?2",
                    params![json, item_id],
                )?;
                report.repaired_items += 1;
            }
        }

        for event_id in &matched_event_ids {
            report.deleted_events +=
                tx.execute("DELETE FROM memory_events WHERE id = ?1", params![event_id])?;
            purge_record_artifacts(&tx, event_id, &mut affected_entities, &mut report)?;
            add_tombstone(&tx, event_id)?;
        }

        for item_id in &matched_item_ids {
            report.deleted_items +=
                tx.execute("DELETE FROM memory_items WHERE id = ?1", params![item_id])?;
            purge_record_artifacts(&tx, item_id, &mut affected_entities, &mut report)?;
            add_tombstone(&tx, item_id)?;
        }

        delete_orphaned_entities(&tx, affected_entities)?;

        tx.commit()?;
        Ok(report)
    }

    fn collect_matching_ids(
        &self,
        sql: &str,
        exact: &str,
        pattern: &str,
        like_needle: &str,
        target: &mut HashSet<String>,
    ) -> Result<()> {
        let mut stmt = self.conn.prepare(sql)?;
        let rows = stmt.query_map(params![exact, pattern, like_needle], |row| {
            row.get::<_, String>(0)
        })?;
        for row in rows {
            target.insert(row?);
        }
        Ok(())
    }
}

fn delete_orphaned_entities(tx: &Transaction<'_>, entity_ids: HashSet<String>) -> Result<()> {
    for entity_id in entity_ids {
        tx.execute(
            "DELETE FROM memory_entities
             WHERE id = ?1
               AND NOT EXISTS (
                   SELECT 1 FROM memory_links
                   WHERE source_id = ?1 OR target_id = ?1
               )",
            params![entity_id],
        )?;
    }
    Ok(())
}

/// Deletes every local event and item that has a tombstone. Returns how many were deleted.
pub(crate) fn apply_tombstones(tx: &Transaction<'_>) -> Result<usize> {
    let ids: Vec<String> = {
        let mut stmt = tx.prepare(
            "SELECT id FROM memory_events WHERE id IN (SELECT record_id FROM memory_tombstones)
             UNION
             SELECT id FROM memory_items WHERE id IN (SELECT record_id FROM memory_tombstones)",
        )?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
        rows.collect::<rusqlite::Result<_>>()?
    };

    let mut report = ForgetReport::default();
    let mut affected_entities: HashSet<String> = HashSet::new();
    for id in &ids {
        tx.execute("DELETE FROM memory_events WHERE id = ?1", params![id])?;
        tx.execute("DELETE FROM memory_items WHERE id = ?1", params![id])?;
        purge_record_artifacts(tx, id, &mut affected_entities, &mut report)?;
    }
    delete_orphaned_entities(tx, affected_entities)?;
    Ok(ids.len())
}

fn purge_record_artifacts(
    tx: &Transaction<'_>,
    record_id: &str,
    affected_entities: &mut HashSet<String>,
    report: &mut ForgetReport,
) -> Result<()> {
    {
        let mut stmt = tx.prepare(
            "SELECT source_id, target_id FROM memory_links
             WHERE source_id = ?1 OR target_id = ?1",
        )?;
        let rows = stmt.query_map(params![record_id], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        for row in rows {
            let (source_id, target_id) = row?;
            if source_id.starts_with("ent_") {
                affected_entities.insert(source_id);
            }
            if target_id.starts_with("ent_") {
                affected_entities.insert(target_id);
            }
        }
    }

    tx.execute(
        "DELETE FROM fts_memories WHERE record_id = ?1",
        params![record_id],
    )?;
    tx.execute(
        "DELETE FROM fts_chunks WHERE record_id = ?1",
        params![record_id],
    )?;
    report.deleted_vectors += tx.execute(
        "DELETE FROM memory_vectors WHERE record_id = ?1",
        params![record_id],
    )?;
    report.deleted_vectors += tx.execute(
        "DELETE FROM memory_chunk_vectors WHERE record_id = ?1",
        params![record_id],
    )?;
    report.deleted_links += tx.execute(
        "DELETE FROM memory_links WHERE source_id = ?1 OR target_id = ?1",
        params![record_id],
    )?;
    tx.execute(
        "DELETE FROM conversation_injections WHERE record_id = ?1",
        params![record_id],
    )?;
    Ok(())
}
