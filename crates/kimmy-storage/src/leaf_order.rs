//! Where the leaves of a key range lie in the database file, so that they can be read, and removed,
//! in that order (ADR-307).
//!
//! An index's key order runs through the file again and again: the entries of one value were written
//! over the whole time the collection was filled. With a file cache too small to hold them, every
//! page of a purge in key order is a seek. The branch pages say where the leaves are without any of
//! them being read, so the purger can go through the file once, and remove from each part of it all
//! that it holds ([`Plan`]). What it has read it removes next, so it does not depend on how much the
//! file cache keeps.
//!
//! # What a plan may be wrong about
//!
//! **Everything. A plan is an order and nothing else.** It names key ranges to look at next. Whoever
//! removes them does it through redb's own tables, under the writer, and only within the range of the
//! collection, and ends with what is still in that range (`purge_order.rs`). A plan that is out of
//! date, cut short, or wrong costs time and no row.
//!
//! That is why it can be made from the pages of the file, without redb and without a transaction.
//!
//! # What is read
//!
//! **The tree of the last checkpoint.** The file's header names it. The commits since then are in
//! memory and in the log, and are not seen. The leaves of a dropped collection do not move, so those
//! commits change little of what a plan says about one: the purge's own chunks since the checkpoint.
//!
//! The reads go through [`OrderedFile`](crate::checkpoint_sync::OrderedFile), as redb's do, which
//! answers with what it still holds for the file. So a checkpoint that is not on the disk yet is read
//! whole. One that redb is just writing can be there in part.
//!
//! **Every page above the leaves is checked against the checksum that the page above it names**, and
//! the first one against the header's, whose slot has a checksum of its own. A page that was given
//! out again meanwhile, was written in part, or is damaged does not have it. Every offset and length
//! is checked against the file and against the page before it is used. What does not hold ends the
//! plan where it is, with the leaves that were found until then.
//!
//! An error of the disk is no failure of the storage here: nothing needs what was read. If the page is
//! needed, redb reads it itself, and that read's error counts.
//!
//! # The layout
//!
//! It is that of **redb 5.0** (`btree_base.rs`, `table_tree_base.rs`, `header.rs`), to which
//! `Cargo.toml` pins it. `leaf_order_tests.rs` compares a plan with what redb says of the same tree, so
//! an upgrade that changes the layout fails there. A build that missed it would find no checksum that
//! holds, and purge in key order.

use std::cmp::Ordering;
use std::ops::Bound;

use crate::format::FileLayout;

/// What a plan holds at most, whatever the size of the collection.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Most {
    pub leaves: usize,
    /// The bytes of its keys, but for the last one.
    pub keys: usize,
    /// The bytes of its leaves, but for the last one.
    pub bytes: u64,
}

/// A larger collection takes several plans, and goes through the file once for each: 256 MB of leaves
/// of small documents.
pub(crate) const MOST: Most = Most { leaves: 64 * 1024, keys: 8 << 20, bytes: u64::MAX };

/// How many bytes are read ahead of the purger at a time, and the most that one chunk's leaves have,
/// but for a single longer one. They have to be in the file cache until the purger reads them.
pub(crate) const AHEAD: u64 = 8 << 20;

/// How leaves are read ahead.
#[derive(Clone, Copy)]
pub(crate) struct Pace {
    /// How many reads, and how many bytes, are asked for before one is waited for.
    pub reads: usize,
    pub bytes: u64,
    /// What one read asks for at most. Of a longer one the system may leave out the end: Linux brings in
    /// what the disk's readahead is, 128 KiB as it comes.
    pub one_read: u64,
    /// Leaves that are no farther apart are read in one go, with what lies between them.
    pub gap: u64,
}

/// Beside clients: enough for the disk to put them in order, and few enough that neither a stop nor
/// somebody else's read waits for long.
const BESIDE_CLIENTS: Pace = Pace { reads: 32, bytes: 1 << 20, one_read: 128 << 10, gap: 0 };

/// Before there are any clients. To read 64 KiB takes a disk that seeks no longer than to pass over them, and a longer gap,
/// more bytes or longer reads made a start no faster.
pub(crate) const BEFORE_CLIENTS: Pace =
    Pace { reads: 64, bytes: 8 << 20, one_read: 128 << 10, gap: 64 << 10 };

/// A longer page above the leaves is not read. One has the keys of a few children at least, and a key
/// that long is no reason to hold more memory than a plan does.
const LONGEST_BRANCH: u64 = 4 << 20;

const LEAF: u8 = 1;
const BRANCH: u8 = 2;
/// Deeper than any tree can be.
const MAX_HEIGHT: usize = 32;

/// The database file, as far as this reads it. `None` is any reason not to have the bytes.
pub(crate) trait Pages {
    fn len(&self) -> Option<u64>;
    fn read(&self, offset: u64, out: &mut [u8]) -> Option<()>;
    /// Ask for these bytes to be brought into the file cache, without waiting.
    fn will_need(&self, offset: u64, len: u64);
}

/// A key that a plan can be made for: **its last part is bytes**, which redb encodes as they are and
/// compares as bytes ([`after`]).
pub(crate) trait Planned: redb::Key + 'static {
    /// Whether these bytes are the encoding of one, which redb does not ask before it decodes them.
    fn is_one(bytes: &[u8]) -> bool;
}

/// Of the documents: the collection, and the document's key.
impl Planned for (u64, &'static [u8]) {
    fn is_one(bytes: &[u8]) -> bool {
        bytes.len() >= size_of::<u64>()
    }
}

/// Of the oplog and of its arrival index by stamp: the stamp.
impl Planned for &'static [u8] {
    fn is_one(_: &[u8]) -> bool {
        true
    }
}

/// Of the index entries: the length of the value comes first, then the collection, the index, the
/// value and the document's key.
impl Planned for crate::tables::IndexKey<'static> {
    fn is_one(bytes: &[u8]) -> bool {
        let value = match *bytes {
            [254, a, b, ..] => 3 + usize::from(u16::from_le_bytes([a, b])),
            [255, a, b, c, d, ..] => 5 + u32::from_le_bytes([a, b, c, d]) as usize,
            [254 | 255, ..] | [] => return false,
            [len, ..] => 1 + usize::from(len),
        };
        bytes.len() >= value + size_of::<u64>() + size_of::<u32>()
    }
}

/// The leaves of a key range, in the order they lie in the file.
pub(crate) struct Plan {
    /// The first key of the range, which is in it, and the first one after it.
    from: Vec<u8>,
    to: Vec<u8>,
    /// Leaf `n` in key order holds the keys after `keys[n - 1]` up to and with `keys[n]`.
    keys: Vec<Vec<u8>>,
    leaves: Vec<Leaf>,
    next: usize,
    brought_in: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Leaf {
    at: u64,
    len: u64,
    nth: usize,
}

/// The keys of one leaf, as they are encoded, and how many rows it holds. The lower bound is in it and
/// belongs to this leaf: a search for the last key of the leaf before would read that one, which lies
/// anywhere in the file.
#[derive(Clone, Debug)]
pub(crate) struct Span {
    pub lower: Vec<u8>,
    pub upper: Bound<Vec<u8>>,
    pub rows: usize,
}

impl Plan {
    pub(crate) fn len(&self) -> usize {
        self.leaves.len()
    }

    /// Where the plan after this one begins, if this one does not reach the end of the range.
    pub(crate) fn goes_on_from(&self) -> Option<Vec<u8>> {
        let last = self.keys.last()?;
        (last != &self.to).then(|| after(last))
    }

    /// How long its leaves are together.
    pub(crate) fn bytes(&self) -> u64 {
        self.leaves.iter().map(|leaf| leaf.len).sum()
    }

    /// The next leaves with at most `rows` rows and [`AHEAD`] bytes between them, but one leaf at
    /// least; none is the end of the plan, or `go_on` said no. Their pages are in the file cache, or were a moment ago.
    pub(crate) fn next(
        &mut self,
        file: &impl Pages,
        rows: usize,
        go_on: &mut dyn FnMut() -> bool,
    ) -> Vec<Span> {
        let (mut spans, mut taken, mut bytes) = (Vec::new(), 0, 0);
        while let Some(&leaf) = self.leaves.get(self.next) {
            if taken > 0 && bytes + leaf.len > AHEAD {
                break;
            }
            if self.next == self.brought_in {
                let from = self.brought_in;
                self.brought_in = from + ahead(&self.leaves[from..]);
                bring_in(file, &self.leaves[from..self.brought_in], BESIDE_CLIENTS, go_on);
            }
            if !go_on() {
                break;
            }
            let mut head = [0; 4];
            let holds = match file.read(leaf.at, &mut head) {
                Some(()) if head[0] == LEAF => usize::from(u16::from_le_bytes([head[2], head[3]])),
                // Given out again since. If the range still has rows, they are found at its end.
                _ => 0,
            };
            if taken > 0 && taken + holds > rows {
                break;
            }
            self.next += 1;
            let Some(last) = self.keys.get(leaf.nth).filter(|_| holds > 0) else { continue };
            (taken, bytes) = (taken + holds, bytes + leaf.len);
            spans.push(Span {
                lower: match leaf.nth.checked_sub(1) {
                    Some(before) => after(&self.keys[before]),
                    None => self.from.clone(),
                },
                upper: match last == &self.to {
                    true => Bound::Excluded(last.clone()),
                    false => Bound::Included(last.clone()),
                },
                rows: holds.min(rows),
            });
        }
        spans
    }

    /// Bring all of its leaves into the file cache, for whoever reads them in another order.
    pub(crate) fn bring_in(&self, file: &impl Pages, go_on: &mut dyn FnMut() -> bool) {
        bring_in(file, &self.leaves, BESIDE_CLIENTS, go_on);
    }

    /// Where its leaves lie, how long they are, and which in the order of the keys.
    #[cfg(test)]
    pub(crate) fn lies(&self) -> Vec<(u64, u64, usize)> {
        self.leaves.iter().map(|leaf| (leaf.at, leaf.len, leaf.nth)).collect()
    }

    /// The last key of each leaf, in the order of the keys.
    #[cfg(test)]
    pub(crate) fn keys(&self) -> &[Vec<u8>] {
        &self.keys
    }

    /// Any plan at all.
    #[cfg(test)]
    pub(crate) fn of_anything(
        (from, to): (Vec<u8>, Vec<u8>),
        keys: Vec<Vec<u8>>,
        leaves: Vec<(u64, u64, usize)>,
    ) -> Self {
        let leaves = leaves.into_iter().map(|(at, len, nth)| Leaf { at, len, nth }).collect();
        Self { from, to, keys, leaves, next: 0, brought_in: 0 }
    }
}

/// Bring the leaves of all of `plans` into the file cache in one pass over the file, for whoever reads them side by side.
pub(crate) fn bring_in_together(
    file: &impl Pages,
    plans: &[&Plan],
    pace: Pace,
    go_on: &mut dyn FnMut() -> bool,
) {
    let mut leaves: Vec<Leaf> = plans.iter().flat_map(|plan| &plan.leaves).copied().collect();
    leaves.sort_unstable();
    bring_in(file, &leaves, pace, go_on);
}

/// The first key there can be after `key` ([`Planned`]).
fn after(key: &[u8]) -> Vec<u8> {
    [key, &[0]].concat()
}

/// A page and the checksum that the one above it names.
type Named = (u64, u128);

struct Walk<'a, P> {
    file: &'a P,
    layout: FileLayout,
    compare: fn(&[u8], &[u8]) -> Ordering,
    is_one: fn(&[u8]) -> bool,
    from: &'a [u8],
    to: &'a [u8],
    /// Of the values, if they all have one.
    width: Option<usize>,
    height: usize,
    leaves: Vec<Leaf>,
    keys: Vec<Vec<u8>>,
    /// The bytes of `keys`, and those of `leaves`.
    bytes: usize,
    long: u64,
    most: Most,
    go_on: &'a mut dyn FnMut() -> bool,
}

/// A plan of the leaves of `table` with the keys from `from` to `to`, which is not one of them, or of
/// as many of the first as one plan has. The keys are as `K` encodes them. `None` if the file does not
/// say where even the first one is, or `go_on` said no before that.
///
/// A tree that is one leaf, or none, is a plan without any.
pub(crate) fn plan<K: Planned, V: redb::Value + 'static>(
    file: &impl Pages,
    table: &str,
    (from, to): (&[u8], &[u8]),
    most: Most,
    go_on: &mut dyn FnMut() -> bool,
) -> Option<Plan> {
    crate::hold_meter::not_in_a_hold();
    if !K::is_one(from) || !K::is_one(to) || K::compare(from, to).is_ge() {
        return None;
    }
    let mut header = [0; crate::format::HEADER_LEN];
    file.read(0, &mut header)?;
    let (layout, tables) = crate::format::data_root(&header, file.len()?)?;
    let mut plan = Plan {
        from: from.into(),
        to: to.into(),
        keys: vec![],
        leaves: vec![],
        next: 0,
        brought_in: 0,
    };
    let Some(root) = root_of(file, layout, tables, table)? else { return Some(plan) };
    let mut walk = Walk {
        file,
        layout,
        compare: K::compare,
        is_one: K::is_one,
        from,
        to,
        width: V::fixed_width(),
        height: 0,
        leaves: Vec::new(),
        keys: Vec::new(),
        bytes: 0,
        long: 0,
        most,
        go_on,
    };
    walk.height = walk.height_of(root)?;
    if walk.height > 0 && walk.branch(root, 1, None).is_none() && walk.leaves.is_empty() {
        return None;
    }
    (plan.keys, plan.leaves) = (walk.keys, walk.leaves);
    plan.leaves.sort_unstable();
    Some(plan)
}

/// Bring `leaves`, which are in the file's order, into the file cache.
fn bring_in(file: &impl Pages, leaves: &[Leaf], pace: Pace, go_on: &mut dyn FnMut() -> bool) {
    crate::hold_meter::not_in_a_hold();
    // From where to where the file is read.
    let mut runs: Vec<(u64, u64)> = Vec::new();
    for leaf in leaves {
        // What is longer than all of it is read by whoever needs it.
        let Some(end) = leaf.at.checked_add(leaf.len.min(AHEAD)) else { return };
        match runs.last_mut() {
            Some((_, to)) if leaf.at <= to.saturating_add(pace.gap) => *to = end.max(*to),
            _ => runs.push((leaf.at, end)),
        }
    }
    let mut reads = runs
        .into_iter()
        .flat_map(|(from, to)| {
            let starts = std::iter::successors(Some(from), move |at| at.checked_add(pace.one_read));
            starts.take_while(move |at| *at < to).map(move |at| (at, (to - at).min(pace.one_read)))
        })
        .peekable();
    while reads.peek().is_some() {
        if !go_on() {
            return;
        }
        let (mut last, mut bytes) = (0, 0);
        for _ in 0..pace.reads {
            let Some((at, len)) = reads.next_if(|read| bytes + read.1 <= pace.bytes) else {
                break;
            };
            file.will_need(at, len);
            (last, bytes) = (at, bytes + len);
        }
        // The last of them to be served, more or less, and with it the others.
        if file.read(last, &mut [0; 512]).is_none() {
            return;
        }
    }
}

/// How many of `leaves`, one at least, are [`AHEAD`] bytes long together.
fn ahead(leaves: &[Leaf]) -> usize {
    let mut bytes = 0;
    let fits = leaves.iter().take_while(|leaf| {
        bytes += leaf.len.min(AHEAD);
        bytes <= AHEAD
    });
    fits.count().max(1).min(leaves.len())
}

fn u16_at(page: &[u8], at: usize) -> Option<usize> {
    Some(usize::from(u16::from_le_bytes(page.get(at..at + 2)?.try_into().ok()?)))
}

fn u32_at(page: &[u8], at: usize) -> Option<usize> {
    usize::try_from(u32::from_le_bytes(page.get(at..at + 4)?.try_into().ok()?)).ok()
}

fn u64_at(page: &[u8], at: usize) -> Option<u64> {
    Some(u64::from_le_bytes(page.get(at..at + 8)?.try_into().ok()?))
}

fn u128_at(page: &[u8], at: usize) -> Option<u128> {
    Some(u128::from_le_bytes(page.get(at..at + 16)?.try_into().ok()?))
}

/// The page, if it is a leaf or a branch with keys of a length of their own, and is the one `named`.
/// `width` is that of a leaf's values, if they all have one. Of a leaf that is longer than a branch
/// may be, which nothing here needs, only that it is one.
fn read(
    file: &impl Pages,
    layout: FileLayout,
    named: Named,
    width: Option<usize>,
) -> Option<Vec<u8>> {
    let (at, len) = layout.page(named.0)?;
    if len > LONGEST_BRANCH {
        let mut head = vec![0; 4];
        file.read(at, &mut head)?;
        return (head[0] == LEAF).then_some(head);
    }
    let mut page = vec![0; usize::try_from(len).ok()?];
    file.read(at, &mut page)?;
    let n = u16_at(&page, 2)?.checked_sub(1)?;
    let end = match page[0] {
        // Where the last value ends. The ends of the keys come first, then those of the values.
        LEAF => match width {
            Some(width) => u32_at(&page, 4 + 4 * n)?.checked_add(width * (n + 1))?,
            None => u32_at(&page, 4 + 4 * (n + 1) + 4 * n)?,
        },
        BRANCH => u32_at(&page, 8 + 24 * (n + 2) + 4 * n)?,
        _ => return None,
    };
    holds(page.get(..end)?, named.1).then_some(page)
}

fn holds(page: &[u8], checksum: u128) -> bool {
    #[cfg(test)]
    if ANY_PAGE_HOLDS.get() {
        return true;
    }
    xxhash_rust::xxh3::xxh3_128(page) == checksum
}

#[cfg(test)]
thread_local! {
    /// Has a test read pages that no checksum speaks for, so that all that is left is the check of
    /// every length and offset.
    pub(crate) static ANY_PAGE_HOLDS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// A branch page's children and the keys between them.
struct Branch(Vec<u8>, usize);

impl Branch {
    fn of(page: Vec<u8>) -> Option<Self> {
        let keys = u16_at(&page, 2)?;
        (page[0] == BRANCH).then_some(Self(page, keys))
    }

    fn keys(&self) -> usize {
        self.1
    }

    fn child(&self, i: usize) -> Option<Named> {
        Some((u64_at(&self.0, 8 + 16 * (self.1 + 1) + 8 * i)?, u128_at(&self.0, 8 + 16 * i)?))
    }

    /// The last key that child `i` can hold.
    fn key(&self, i: usize) -> Option<&[u8]> {
        let ends = 8 + 24 * (self.1 + 1);
        let start = if i == 0 { ends + 4 * self.1 } else { u32_at(&self.0, ends + 4 * (i - 1))? };
        self.0.get(start..u32_at(&self.0, ends + 4 * i)?)
    }
}

/// The root of the table `name`, from the tree of tables; `Some(None)` where it has none.
fn root_of(
    file: &impl Pages,
    layout: FileLayout,
    tables: Named,
    name: &str,
) -> Option<Option<Named>> {
    let mut at = tables;
    for _ in 0..MAX_HEIGHT {
        let page = read(file, layout, at, None)?;
        if page[0] == BRANCH {
            let branch = Branch::of(page)?;
            let mut child = 0;
            while child < branch.keys() && branch.key(child)? < name.as_bytes() {
                child += 1;
            }
            at = branch.child(child)?;
            continue;
        }
        let n = u16_at(&page, 2)?;
        let end = |i: usize| u32_at(&page, 4 + 4 * i);
        let first = 4 + 8 * n;
        for i in 0..n {
            let start = if i == 0 { first } else { end(i - 1)? };
            if page.get(start..end(i)?)? == name.as_bytes() {
                // Of an ordinary table's definition: its kind, its length, whether it has a root,
                // the root and its checksum.
                let value = page.get(end(n + i - 1)?..end(n + i)?)?;
                return match value.get(9)? {
                    0 => Some(None),
                    1 => Some(Some((u64_at(value, 10)?, u128_at(value, 18)?))),
                    _ => None,
                };
            }
        }
        return Some(None);
    }
    None
}

impl<P: Pages> Walk<'_, P> {
    fn read(&self, named: Named) -> Option<Vec<u8>> {
        read(self.file, self.layout, named, self.width)
    }

    fn key<'b>(&self, branch: &'b Branch, i: usize) -> Option<&'b [u8]> {
        branch.key(i).filter(|key| (self.is_one)(key))
    }

    /// The child of `branch` that `from` belongs to.
    fn first(&self, branch: &Branch) -> Option<usize> {
        let (mut low, mut high) = (0, branch.keys());
        while low < high {
            let mid = low.midpoint(high);
            match (self.compare)(self.from, self.key(branch, mid)?) {
                Ordering::Greater => low = mid + 1,
                _ => high = mid,
            }
        }
        Some(low)
    }

    /// How many levels of branches lie over the leaves. All of them lie at the same depth, so the way
    /// to the first one says it. That one is read, and is needed first.
    fn height_of(&self, root: Named) -> Option<usize> {
        let mut at = root;
        for height in 0..MAX_HEIGHT {
            let page = self.read(at)?;
            if page[0] == LEAF {
                return Some(height);
            }
            let branch = Branch::of(page)?;
            at = branch.child(self.first(&branch)?)?;
        }
        None
    }

    /// Take the leaves under `named`, which lies at `depth`, whose keys end with `last`: where that
    /// is `None` the table ends, and at or after `to` the range does. `None` ends the plan here.
    fn branch(&mut self, named: Named, depth: usize, last: Option<&[u8]>) -> Option<()> {
        if !(self.go_on)() {
            return None;
        }
        let branch = Branch::of(self.read(named)?)?;
        let start = self.first(&branch)?;
        let mut end = start;
        while end < branch.keys() && (self.compare)(self.key(&branch, end)?, self.to).is_lt() {
            end += 1;
        }
        let children = (start..=end).map(|i| branch.child(i)).collect::<Option<Vec<_>>>()?;
        // The branches over the leaves lie as far apart as the leaves do.
        if depth + 1 == self.height {
            let mut pages = Vec::new();
            for (nth, child) in children.iter().enumerate() {
                let (at, len) = self.layout.page(child.0)?;
                pages.push(Leaf { at, len, nth });
            }
            pages.sort_unstable();
            bring_in(self.file, &pages[..ahead(&pages)], BESIDE_CLIENTS, &mut *self.go_on);
        }
        for (i, child) in (start..=end).zip(children) {
            if self.leaves.len() >= self.most.leaves
                || self.bytes >= self.most.keys
                || self.long >= self.most.bytes
            {
                return None;
            }
            let last = if i < branch.keys() { Some(self.key(&branch, i)?) } else { last };
            if depth < self.height {
                self.branch(child, depth + 1, last)?;
                continue;
            }
            let (at, len) = self.layout.page(child.0)?;
            self.leaves.push(Leaf { at, len, nth: self.keys.len() });
            let last = last.filter(|last| (self.compare)(last, self.to).is_lt());
            let last = last.unwrap_or(self.to).to_vec();
            self.bytes += last.len();
            self.long += len;
            self.keys.push(last);
        }
        Some(())
    }
}
