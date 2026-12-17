//! Which writes a swap made late, from the writes a test made and the register facts it wrote, and nothing else: the oracle that
//! grades the loss records of a swap (ADR-272, decision 8).
//!
//! A test that checks a member's records must not ask the member which writes are late: a product that judged them wrongly would
//! then grade itself. So lateness is computed here from the test's own record of what it wrote, through the one function that says
//! what a set of register facts makes late ([`crate::register_function::fold`] and [`Answer::is_late`]). The model of the swap and
//! the product's tests both call it, so there is one copy of the rule they are graded by.
//!
//! Two sets come out of it:
//! - **required**: the heads. Of each document of each physical, the newest late write that some live member still holds. Every
//!   live member must hold a record of each in effect;
//! - **allowed**: every late write, held or not. No member may hold a record of anything else. A record of a write that no live
//!   member holds any more is legitimate: the write reached a member that has since gone, and was lost to the swap.
//!
//! [`grade`] reads a member's records against both, once the members have converged: the convergence is asserted, not assumed,
//! and an oracle with no head to require is a failure of the test, since it passes any product.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;

use crate::hlc::Stamp;
use crate::register_function::{Answer, FoldFact, fold};

/// A write a test made, as the test recorded it: to which physical it was addressed, which document, under what stamp, and whether
/// some live member still holds its entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OracleWrite<K> {
    /// The physical collection the write was addressed to.
    pub physical: String,
    /// The document, as the test names it.
    pub key: K,
    pub stamp: Stamp,
    /// Whether some live member still holds the write's entry. A write held by none is allowed a record but requires none.
    pub held: bool,
}

/// A late write: the document and the lost write's stamp, the key a record is collapsed by.
pub type LateKey<K> = (K, Stamp);

/// What [`late_writes`] answers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LateWrites<K: Ord> {
    /// Every late write that some live member still holds.
    pub held: BTreeSet<LateKey<K>>,
    /// The heads: of each document of each physical, the newest late write that some live member holds.
    pub required: BTreeSet<LateKey<K>>,
    /// Every late write, held or not.
    pub allowed: BTreeSet<LateKey<K>>,
}

/// The late writes among `writes`, judged by the register `facts` of the logical name `identity` (its identity physical is named
/// like it). A write is late when [`Answer::is_late`] says so of the physical it was addressed to.
pub fn late_writes<K: Ord + Clone>(
    identity: &str,
    facts: &[FoldFact],
    writes: &[OracleWrite<K>],
) -> LateWrites<K> {
    let answer = fold(identity, facts);
    late_writes_of(&answer, writes)
}

/// [`late_writes`], for an [`Answer`] the caller already holds.
pub fn late_writes_of<K: Ord + Clone>(answer: &Answer, writes: &[OracleWrite<K>]) -> LateWrites<K> {
    let mut held = BTreeSet::new();
    let mut allowed = BTreeSet::new();
    let mut newest: BTreeMap<(&str, &K), Stamp> = BTreeMap::new();
    for write in writes.iter().filter(|write| answer.is_late(&write.physical, &write.stamp)) {
        allowed.insert((write.key.clone(), write.stamp));
        if write.held {
            held.insert((write.key.clone(), write.stamp));
            let head = newest.entry((write.physical.as_str(), &write.key)).or_insert(write.stamp);
            if write.stamp > *head {
                *head = write.stamp;
            }
        }
    }
    let required = newest.into_iter().map(|((_, key), stamp)| (key.clone(), stamp)).collect();
    LateWrites { held, required, allowed }
}

/// Why [`grade`] failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OracleFailure<K> {
    /// The oracle requires no head: the run has nothing to grade, and would pass any product.
    NothingRequired,
    /// No member was given to grade.
    NoMember,
    /// The members have not converged (the premise of the grading): member `member` holds another state than member 0.
    NotConverged { member: usize },
    /// Member `member` holds no record of the head `missing`.
    HeadMissing { member: usize, missing: LateKey<K> },
    /// Member `member` holds a record of `record`, which is not a late write.
    NotAllowed { member: usize, record: LateKey<K> },
    /// Member `member` holds other records than member 0: converged members hold the same records.
    RecordsDiffer { member: usize },
}

/// Grade the records each live member holds in effect against `late`. Each member is given with its converged state `S` (whatever
/// the test compares to show the members agree, its served documents or its vectors); every member's must equal the first's before a
/// record is read. Then every required head must be held by every member, no member may hold a record outside the allowed set, and every
/// member must hold the same records as the first: converged members hold one table.
pub fn grade<K: Ord + Clone + Debug, S: PartialEq>(
    late: &LateWrites<K>,
    members: &[(S, BTreeSet<LateKey<K>>)],
) -> Result<(), OracleFailure<K>> {
    if late.required.is_empty() {
        return Err(OracleFailure::NothingRequired);
    }
    let Some((first, _)) = members.first() else { return Err(OracleFailure::NoMember) };
    if let Some(member) = members.iter().position(|(state, _)| state != first) {
        return Err(OracleFailure::NotConverged { member });
    }
    for (member, (_, records)) in members.iter().enumerate() {
        if let Some(missing) = late.required.iter().find(|head| !records.contains(*head)) {
            return Err(OracleFailure::HeadMissing { member, missing: missing.clone() });
        }
        if let Some(record) = records.iter().find(|record| !late.allowed.contains(*record)) {
            return Err(OracleFailure::NotAllowed { member, record: record.clone() });
        }
    }
    let first = &members[0].1;
    if let Some(member) = members.iter().position(|(_, records)| records != first) {
        return Err(OracleFailure::RecordsDiffer { member });
    }
    Ok(())
}

/// The window of one `field` document's loss records (ADR-272, decision 8, `K` of each kind): of the cells that reached it, `(write,
/// place)`, **one cell of each write before a second of any**, `k` in all. A cell's place in its write is its index among the cells of
/// that write that reached the window, in the order of `P` (the whole document first, then the fields by name: a test orders its places
/// so); of the cells of one place the newest write's come first. Judged at entry over cells that only grow, so whatever order the
/// records reached a member in, its table is this set over every record that any member minted. This is the oracle's own spelling of
/// the rule, not a call of the product's.
pub fn window<W: Ord + Clone, P: Ord + Clone>(cells: &[(W, P)], k: usize) -> BTreeSet<(W, P)> {
    let mut writes: BTreeMap<&W, BTreeSet<&P>> = BTreeMap::new();
    for (write, place) in cells {
        writes.entry(write).or_default().insert(place);
    }
    let mut ranked: Vec<(usize, std::cmp::Reverse<&W>, &P)> = Vec::new();
    for (write, places) in &writes {
        for (index, place) in places.iter().enumerate() {
            ranked.push((index, std::cmp::Reverse(*write), *place));
        }
    }
    ranked.sort();
    ranked
        .into_iter()
        .take(k)
        .map(|(_, std::cmp::Reverse(write), place)| (write.clone(), (*place).clone()))
        .collect()
}

/// Whether `cell` is out of a window of `k` over the `others` of its document and itself: the window leaves it out. Such a record is made
/// by no member, so a test requires none of it, and a member that holds one has more than the window allows. A cell given twice is one.
pub fn outranked<W: Ord + Clone, P: Ord + Clone>(
    cell: &(W, P),
    others: &[(W, P)],
    k: usize,
) -> bool {
    let mut all = others.to_vec();
    all.push(cell.clone());
    !window(&all, k).contains(cell)
}
