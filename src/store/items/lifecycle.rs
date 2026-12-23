use rusqlite::params;
use uuid::Uuid;

use crate::core::domain::{now_iso8601, ItemStatus, RelationKind, ScopeUri};
use crate::core::error::Result;
use crate::store::MemoryStore;

impl MemoryStore {
    pub fn touch_items(&self, item_ids: &[String]) -> Result<()> {
        if item_ids.is_empty() {
            return Ok(());
        }
        let now = now_iso8601();
        let tx = self.conn.unchecked_transaction()?;
        {
            let mut stmt = tx.prepare(
                "UPDATE memory_items
                 SET reinforcement_count = reinforcement_count + 1,
                     last_accessed_at = ?1
                 WHERE id = ?2",
            )?;
            for id in item_ids {
                stmt.execute(params![now, id])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn repair_stale_descendants(&self, superseded_event_id: &str) -> Result<usize> {
        let mut stale_ids = Vec::new();
        {
            let mut stmt = self
                .conn
                .prepare("SELECT id, source_event_ids FROM memory_items WHERE status = 'active'")?;
            let rows = stmt.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            for row in rows {
                let (item_id, sources_raw) = row?;
                let sources: Vec<String> = match serde_json::from_str(&sources_raw) {
                    Ok(parsed) => parsed,
                    Err(err) => {
                        eprintln!(
                            "eling warning: malformed source_event_ids for item {item_id}: {err}"
                        );
                        continue;
                    }
                };
                if sources.iter().any(|s| s == superseded_event_id) {
                    stale_ids.push(item_id);
                }
            }
        }
        if stale_ids.is_empty() {
            return Ok(0);
        }
        let now = now_iso8601();
        let tx = self.conn.unchecked_transaction()?;
        for id in &stale_ids {
            tx.execute(
                "UPDATE memory_items
                 SET status = ?1, valid_to = COALESCE(valid_to, ?2)
                 WHERE id = ?3",
                params![ItemStatus::Superseded.as_str(), now, id],
            )?;
        }
        tx.commit()?;
        Ok(stale_ids.len())
    }

    pub fn supersede_items(
        &self,
        old_ids: &[String],
        replacement_id: &str,
        scope_uri: &ScopeUri,
        valid_to: &str,
    ) -> Result<usize> {
        if old_ids.is_empty() {
            return Ok(0);
        }
        let created_at = now_iso8601();
        let mut count = 0;
        let tx = self.conn.unchecked_transaction()?;
        for old_id in old_ids {
            count += tx.execute(
                "UPDATE memory_items
                 SET status = ?1, valid_to = COALESCE(valid_to, ?2)
                 WHERE id = ?3 AND status = 'active'",
                params![ItemStatus::Superseded.as_str(), valid_to, old_id],
            )?;
            let link_id = format!("lnk_{}", Uuid::new_v4().simple());
            tx.execute(
                "INSERT INTO memory_links (id, source_id, target_id, relation, scope_uri, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    link_id,
                    replacement_id,
                    old_id,
                    RelationKind::Supersedes.as_str(),
                    scope_uri.as_str(),
                    created_at,
                ],
            )?;
        }
        tx.commit()?;
        Ok(count)
    }

    pub fn decay_stale_items(
        &self,
        stale_before_iso: &str,
        decay_factor: f64,
        archive_threshold: f64,
    ) -> Result<usize> {
        let mut targets: Vec<(String, f64)> = Vec::new();
        {
            let mut stmt = self.conn.prepare(
                "SELECT id, confidence
                 FROM memory_items
                 WHERE status = 'active'
                   AND reinforcement_count = 0
                   AND COALESCE(last_accessed_at, created_at) < ?1
                   AND NOT (
                       verification_status = 'user_confirmed'
                       AND item_type IN ('standing_rule', 'preference')
                   )",
            )?;
            let rows = stmt.query_map(params![stale_before_iso], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, f64>(1)?))
            })?;
            for row in rows {
                targets.push(row?);
            }
        }
        if targets.is_empty() {
            return Ok(0);
        }
        let now = now_iso8601();
        let tx = self.conn.unchecked_transaction()?;
        for (id, conf) in &targets {
            let next_conf = (conf * decay_factor).clamp(0.0, 1.0);
            if next_conf < archive_threshold {
                tx.execute(
                    "UPDATE memory_items
                     SET confidence = ?1, status = ?2, valid_to = COALESCE(valid_to, ?3)
                     WHERE id = ?4",
                    params![next_conf, ItemStatus::Superseded.as_str(), now, id],
                )?;
            } else {
                tx.execute(
                    "UPDATE memory_items SET confidence = ?1 WHERE id = ?2",
                    params![next_conf, id],
                )?;
            }
        }
        tx.commit()?;
        Ok(targets.len())
    }

    pub fn purge_items_by_ids(&self, item_ids: &[String]) -> Result<usize> {
        if item_ids.is_empty() {
            return Ok(0);
        }
        let mut deleted = 0;
        let tx = self.conn.unchecked_transaction()?;
        for id in item_ids {
            deleted += tx.execute("DELETE FROM memory_items WHERE id = ?1", params![id])?;
            crate::store::schema::add_tombstone(&tx, id)?;
            tx.execute("DELETE FROM fts_memories WHERE record_id = ?1", params![id])?;
            tx.execute("DELETE FROM fts_chunks WHERE record_id = ?1", params![id])?;
            tx.execute(
                "DELETE FROM memory_vectors WHERE record_id = ?1",
                params![id],
            )?;
            tx.execute(
                "DELETE FROM memory_chunk_vectors WHERE record_id = ?1",
                params![id],
            )?;
            tx.execute(
                "DELETE FROM memory_links WHERE source_id = ?1 OR target_id = ?1",
                params![id],
            )?;
            tx.execute(
                "DELETE FROM conversation_injections WHERE record_id = ?1",
                params![id],
            )?;
        }
        tx.commit()?;
        Ok(deleted)
    }
}
