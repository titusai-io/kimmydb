//! The stages of this member's own origin that no binding names: what the restart scan abandons (ADR-272, decision 9).
//!
//! A writer that stopped or crashed between a stage's creation and its binding finds the stage here at its next start. Only a stage
//! of its **current** origin (node and epoch) is listed: a stage an earlier epoch of this node made is another origin's, which this
//! member can neither bind nor abandon. A binding known ahead of its position (parked) counts as a binding: between a replay that
//! brought it back and the window that puts it in effect, the stage is bound, not orphaned. The list is a question and changes
//! nothing; the caller asks it again under the writer before it mints an abandon, since a binding can arrive between the two.

use kimmy_core::Stamp;
use redb::ReadableDatabase;

use crate::engine::Engine;
use crate::error::Result;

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
}
