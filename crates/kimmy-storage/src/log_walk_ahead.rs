//! Reading the oplog ahead of the walk that verifies the version vector at a first start (ADR-313).
//!
//! The walk reads two tables side by side in the order of their keys, the oplog and its arrival index by stamp. Their
//! leaves lie in the file in the order they were written in, between everything else that was written then, so with a cold
//! file cache nearly every leaf is a seek. The branch pages say where the leaves are ([`crate::leaf_order`]): those of the
//! next stretch, of both tables, are brought into the file cache in one pass over the file, what lies in the short gaps between
//! them with them, and the walk finds them there.
//!
//! What a plan says is advice. The walk reads every row through redb, as it did, and finds the same whatever was read
//! ahead: a plan that is wrong, cut short or not to be had costs time.

use crate::leaf_order::{BEFORE_CLIENTS, MOST, Most, Pace, Pages, bring_in_together, plan};
use crate::tables;

/// How much of the oplog is read ahead at a time. All of it, and what the arrival index has of the same keys, is in the file
/// cache at once, so it has to be small beside the memory of a node, and a longer stretch makes for fewer passes.
const STRETCH: u64 = 256 << 20;

/// After every stamp.
const END: [u8; 64] = [0xff; 64];

/// See the module.
pub(crate) struct Ahead<'f, P> {
    file: &'f P,
    most: Most,
    pace: Pace,
    /// The first key that was not read ahead; `None` when there is no more to read.
    from: Option<Vec<u8>>,
    #[cfg(test)]
    pub(crate) stretches: usize,
}

impl<'f, P: Pages> Ahead<'f, P> {
    pub(crate) fn of(file: &'f P) -> Self {
        Self::by(file, Most { bytes: STRETCH, ..MOST }, BEFORE_CLIENTS)
    }

    pub(crate) fn by(file: &'f P, most: Most, pace: Pace) -> Self {
        Self {
            file,
            most,
            pace,
            from: Some(Vec::new()),
            #[cfg(test)]
            stretches: 0,
        }
    }

    /// The walk is at `key`: if that was not read ahead, read the stretch that begins there.
    pub(crate) fn reach(&mut self, key: &[u8]) {
        if self.from.as_deref().is_none_or(|from| key < from) {
            return;
        }
        let mut go_on = || !crate::open_progress::open_stop_requested();
        self.from = None;
        let Some(rows) = plan::<&'static [u8], &'static [u8]>(
            self.file,
            redb::TableHandle::name(&tables::OPLOG),
            (key, &END),
            self.most,
            &mut go_on,
        ) else {
            return;
        };
        let next = rows.goes_on_from();
        let index = plan::<&'static [u8], u64>(
            self.file,
            redb::TableHandle::name(&tables::OPLOG_ARRIVAL_SEQ),
            (key, next.as_deref().unwrap_or(&END)),
            MOST,
            &mut go_on,
        );
        let both: Vec<_> = [Some(&rows), index.as_ref()].into_iter().flatten().collect();
        bring_in_together(self.file, &both, self.pace, &mut go_on);
        self.from = next;
        #[cfg(test)]
        {
            self.stretches += 1;
        }
    }
}
