//! The stages of this member's own origin that no binding names: what the restart scan abandons (ADR-272, decision 9).
//!
//! A writer that stopped or crashed between a stage's creation and its binding finds the stage here at its next start. Only a stage
//! of its **current** origin (node and epoch) is listed: a stage an earlier epoch of this node made is another origin's, which this
//! member can neither bind nor abandon. A binding known ahead of its position (parked) counts as a binding: between a replay that
//! brought it back and the window that puts it in effect, the stage is bound, not orphaned. The list is a question and changes
//! nothing; the caller asks it again under the writer before it mints an abandon, since a binding can arrive between the two.

use std::collections::HashMap;

use kimmy_core::{CollectionId, Hlc, Stamp};
use redb::ReadableDatabase;

use crate::engine::Engine;
use crate::error::Result;
use crate::walk::WalkScope;

/// A stage this member made under its current origin, alive here, that no binding known here names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnboundStage {
    pub db: String,
    /// The logical name the stage was made for.
    pub logical: String,
    /// The stage's physical name.
    pub physical: String,
    /// The stamp of the stage's creation.
    pub created: Stamp,
}

/// One alive, unbound stage held on this member, with its clamped deadline and
/// measured document count and stored bytes (ADR-272, decision 15).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnboundStageInfo {
    pub db: String,
    /// The logical collection name the stage was made for.
    pub logical: String,
    /// The stage's hidden physical name.
    pub physical: String,
    /// The stamp of the stage's creation (carries the creating node, epoch, and HLC).
    pub created: Stamp,
    /// The clamped deadline after which a later `$out` or drop of `logical` buries the stage.
    pub deadline: Hlc,
    /// Live documents currently stored in the stage.
    pub documents: u64,
    /// Stored bytes held by the stage's rows in `DOCS`.
    pub bytes: u64,
}

/// Per-member summary of alive, unbound stages backing the three operator gauges
/// (`kimmy_out_unbound_stages`, `kimmy_out_oldest_unbound_stage_age_seconds`,
/// `kimmy_out_unbound_stage_bytes`; ADR-272, decision 15).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UnboundStagesSummary {
    /// Count of alive stages on this member that no valid binding known here names.
    pub count: u64,
    /// Age, in whole seconds, of the oldest alive unbound stage since its creation HLC; 0 when none.
    pub oldest_age_secs: u64,
    /// Total stored bytes held across all alive unbound stages on this member; 0 when none.
    pub total_bytes: u64,
}

/// Filter `alive_stage_rows` to stages that have no binding known here (in effect or parked).
/// Optionally restricted to a single `(db, logical)` pair. Returned sorted by `(created, physical)`.
fn alive_unbound_rows_in(
    txn: &redb::ReadTransaction,
    filter: Option<(&str, &str)>,
) -> Result<Vec<(String, crate::register::StageRow)>> {
    let mut timelines: HashMap<
        (String, String),
        (kimmy_core::register_state::Timeline, kimmy_core::register_state::Timeline),
    > = HashMap::new();
    let mut out = Vec::new();
    for stage in crate::register::alive_stage_rows(txn)? {
        let Some(logical) = kimmy_core::swap::logical_of_stage(&stage.physical) else {
            continue;
        };
        if let Some((want_db, want_logical)) = filter
            && (stage.db != want_db || logical != want_logical)
        {
            continue;
        }
        let key = (stage.db.clone(), logical.to_string());
        let (in_effect, parked) = match timelines.entry(key) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(vacant) => {
                let in_effect = crate::register::timeline_read(txn, &stage.db, logical)?;
                let parked = crate::register::parked_read(txn, &stage.db, logical)?;
                vacant.insert((in_effect, parked))
            }
        };
        if in_effect.earliest_binding_of(&stage.physical).is_some()
            || parked.earliest_binding_of(&stage.physical).is_some()
        {
            continue;
        }
        out.push((logical.to_string(), stage));
    }
    out.sort_by(|(_, a), (_, b)| {
        a.meta.created.cmp(&b.meta.created).then_with(|| a.physical.cmp(&b.physical))
    });
    Ok(out)
}

impl Engine {
    /// The stages of this member's current origin that are alive here and that no binding known here names, in effect or parked.
    pub fn unbound_stages_of_this_origin(&self) -> Result<Vec<UnboundStage>> {
        let txn = self.db().begin_read()?;
        let origin = self.origin();
        let mut out = Vec::new();
        // alive here: a buried stage's row outlives its collection
        for stage in crate::register::alive_stage_rows(&txn)? {
            if stage.meta.created.origin() != origin {
                continue;
            }
            let Some(logical) = kimmy_core::swap::logical_of_stage(&stage.physical) else {
                continue;
            };
            let bound = |timeline: kimmy_core::register_state::Timeline| {
                timeline.earliest_binding_of(&stage.physical).is_some()
            };
            if bound(crate::register::timeline_read(&txn, &stage.db, logical)?)
                || bound(crate::register::parked_read(&txn, &stage.db, logical)?)
            {
                continue;
            }
            out.push(UnboundStage {
                db: stage.db.clone(),
                logical: logical.to_string(),
                physical: stage.physical.clone(),
                created: stage.meta.created,
            });
        }
        Ok(out)
    }

    /// Alive stages on this member for `(db, logical)` that have no binding known here (in effect
    /// or parked), ordered by `(created, physical)`, with their clamped deadlines, live document
    /// counts, and stored bytes.
    pub fn unbound_stages_for(
        &self,
        db: &str,
        logical: &str,
        scope: WalkScope,
    ) -> Result<Vec<UnboundStageInfo>> {
        let txn = self.db().begin_read()?;
        let rows = alive_unbound_rows_in(&txn, Some((db, logical)))?;
        let mut out = Vec::with_capacity(rows.len());
        for (logical_name, stage) in rows {
            let id = CollectionId::derive(&stage.db, &stage.physical);
            let (documents, bytes) = self.collection_doc_stats_in(&txn, id, scope)?;
            let deadline = stage.meta.info.effective_deadline(&stage.meta.created);
            out.push(UnboundStageInfo {
                db: stage.db,
                logical: logical_name,
                physical: stage.physical,
                created: stage.meta.created,
                deadline,
                documents,
                bytes,
            });
        }
        Ok(out)
    }

    /// Per-member summary of all alive unbound stages as of `now_ms`.
    ///
    /// At rest (no alive unbound stages), touches zero document rows.
    pub fn unbound_stages_summary_at(
        &self,
        now_ms: u64,
        scope: WalkScope,
    ) -> Result<UnboundStagesSummary> {
        let txn = self.db().begin_read()?;
        let rows = alive_unbound_rows_in(&txn, None)?;
        if rows.is_empty() {
            return Ok(UnboundStagesSummary::default());
        }
        let mut oldest_age_secs = 0u64;
        let mut total_bytes = 0u64;
        for (_, stage) in &rows {
            let age_secs = now_ms.saturating_sub(stage.meta.created.hlc.wall_ms) / 1000;
            oldest_age_secs = oldest_age_secs.max(age_secs);
            let id = CollectionId::derive(&stage.db, &stage.physical);
            let (_, bytes) = self.collection_doc_stats_in(&txn, id, scope)?;
            total_bytes = total_bytes.saturating_add(bytes);
        }
        Ok(UnboundStagesSummary { count: rows.len() as u64, oldest_age_secs, total_bytes })
    }

    /// Per-member summary of all alive unbound stages at the member's current physical clock.
    pub fn unbound_stages_summary(&self, scope: WalkScope) -> Result<UnboundStagesSummary> {
        self.unbound_stages_summary_at(crate::physical_now_ms(), scope)
    }
}
