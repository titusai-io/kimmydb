//! The compact canonical form, `QMS` version 2.
//!
//! This is THE canonical form. The state hash is [`MergeState::compact_hash`] (a digest of
//! [`MergeState::compact_bytes`], the body), the stored form and the wire form are the body behind a
//! header ([`MergeState::encode_compact`]: the 3 bytes `QMS`, ONE format version byte (2) and the body),
//! and nothing outside the tests calls the version 1 encoder of `codec.rs` (a 44-byte stamp for every life
//! and every cell, `u64` lengths, a generation in each cell: 5 to 9 times the size the design assumes;
//! it cannot spell a `Document` inside an array, an absorbed pair or an order state). Version 1 remains as
//! a decode-only legacy path ([`MergeState::decode`]) and, under `cfg(test)` and the `merge-mutants`
//! feature, as an encoder for the tests that pin it. Every map is written in key order. Mutant memory
//! (`Gen::vv`, `MergeState::gens`) is in none of them.
//!
//! # Primitives
//!
//! * a count or length is a LEB128 varint of a `u64`, written in its shortest form;
//! * a counter total is a PAYLOAD: the zigzag of the `i128` as a LEB128 varint of a `u128`, shortest
//!   form, for an `Int64` or an `Int32` amount, the 16 bytes of a canonical word for a `Decimal128` (any other is
//!   `NotCanonicalDecimal`, inventory item 29 of `check_decoded`). Its TYPE is
//!   spelled beside it: in the flag byte of a slot (section 7), and as a leading TYPE BYTE (0 `Int64`,
//!   1 `Int32`, 2 `Decimal128`, any other byte refused) on every total that has no flag byte, a
//!   generation's `seen` entry and the total of a loss record. A typed total is the type byte and
//!   its payload;
//! * a string is a length and its UTF-8 bytes; a [`Path`] is its segment count (at least 1) and
//!   its segments as strings;
//! * an `Int32`, `Int64` and `Date` and the parts of a `Timestamp` are fixed width big-endian, a
//!   `Double` is its IEEE bit pattern (`to_bits`, big-endian);
//! * a value is a tag byte and its payload: 0 `Unset`, 1 `Int64`, 2 `Double`, 3 `String`,
//!   4 `Array` (a count and the values), 5 the explicit map marker (a register value, never in
//!   an array), 6 the implicit map marker (a register value, never in an array), 7 `Int32`, 8 `Decimal128`, 9 `Bool`, 10 `Date`, 11 `ObjectId`, 12 `Binary`,
//!   13 `Timestamp`, 14 `Regex`, 15 `Null`, 16 `Document` (a count, then each field as a name and
//!   a value; legal ONLY inside an array, at any depth, and refused as a register or a lost
//!   value: a document outside an array is a map. The version 1 form has no tag for it);
//! * an HLC is its 10 bytes (`Hlc::to_bytes`); a writer is 34 bytes (node 16, epoch 18) in the
//!   writer table and a varint index into it everywhere else;
//! * a stamp is an HLC and a writer index: 11 bytes for a table of up to 128 writers;
//! * a loss kind is a byte: 0 clash, 1 deleteWon, 2 insertLost, 3 retiredWriter, 4 typeClash,
//!   5 arrayClash.
//!
//! # Body
//!
//! A body is a sequence of sections in a fixed order. A later format adds a section at the end
//! (or a field to an existing section) and raises the version byte; this version accepts exactly
//! these ten:
//!
//! 1. the **writer table**: a count, then every [`WriterId`] the state mentions, in strictly
//!    increasing order;
//! 2. the **life table**: a count, then every stamp the state uses as a life (a key of `lives`,
//!    a member of `dead`, the life of a register or a counter slot, the life in a `seen`
//!    key), as stamps, in strictly increasing order. A life is written as a varint
//!    index into this table everywhere else, which is what makes a cell cheap: its life is one
//!    byte, not 44;
//! 3. `lives`: a count; each is a life index, the count and the full stamps of the deletes its
//!    creator had seen, the field order as a count of paths, and a kind byte (0 insert,
//!    1 upsert);
//! 4. `dead`: a count and life indexes;
//! 5. `deletes`: a count; each a full stamp and a version vector;
//! 6. `regs` (the cells): a count; each a life index, a path, a flags byte, the register
//!    stamp unless it is the life's, the value, and the generation: its stamp
//!    unless it is the register's, and its `seen` totals (each a key and a typed total). There is
//!    no `obs` map: what a base write had counted of a slot is the slot's absorbed pair (section 7). Flags: bits 0 and 1 are the
//!    generation (0 none, 1 started by this register's own stamp, 2 started by another stamp),
//!    bit 2 is `soi`, bit 3 says the register stamp is the life's, and the other bits are 0;
//! 7. `slots`: a count; each a life index, a path, a writer index, a generation byte (0 none,
//!    1 and then its stamp), the stamp, a FLAG BYTE, the total's payload and, when bit 0 of the flag
//!    byte is set, the ABSORBED PAIRS: a count (at least 1), then each pair's life index, stamp, TYPE BYTE
//!    (0 `Int64`, 1 `Int32`, 2 `Decimal128`) and total payload, the pairs in the order of their life index
//!    with no life twice, then, when bit 7 is set, the OPERAND STAMPS: when bit 5 is set the stamp of the slot's latest operand of type `Int64`
//!    or wider (`wide_at`), when bit 6 is set the stamp of its latest `Decimal128` operand
//!    (`decimal_at`), in that order. The flag byte: bit 0
//!    absorbed pairs follow the total; bits 1 and 2 the type of the total (0 `Int64`, 1 `Int32`,
//!    2 `Decimal128`); bits 3 and 4 are 0 (the type of a pair is its own type byte; the old spelling of
//!    a single pair, its type in these bits, is refused as `BadTag`);
//!    bit 7 the operand stamps are SPELLED, and then bit 5 `wide_at` is present and bit 6 `decimal_at`
//!    is present. When bit 7 is clear (bits 5 and 6 are then 0) the stamps are the usual ones of a slot
//!    whose operands were all of its total's width and the latest at its own stamp (`Slot::new`): `None`
//!    and `None` for an `Int32` total, the slot's stamp and `None` for an `Int64` one, the slot's stamp
//!    twice for a `Decimal128` one. That spelling is the only one of that shape: bit 7 with the usual
//!    stamps is refused (`NotCanonical`), so a slot costs no bytes for stamps it holds already. The
//!    operand stamps are the slot's writer's, not above the slot's stamp, `decimal_at` implies `wide_at` at
//!    or above it, and the type they spell (`Decimal128` if `decimal_at`, else `Int64` if `wide_at`, else
//!    `Int32`) is the total's (R1: the type of what a slot gained since a base write absorbed it is the
//!    width of the operands newer than the absorb, `Slot::width_since`). Type 3, a type bit with no pair,
//!    bits 5 or 6 without bit 7 and a mismatch of the stamps with the total's type are refused (`BadTag`,
//!    `SlotWidthsInconsistent`);
//! 8. the **version vector**: a count; each a writer index and an HLC;
//! 9. `losses`: a count; each a kind byte, an "about" byte (0 the whole document, 1 a field and
//!    then its path), a stamp and the lost value. The whole document is its own tag, not the
//!    path `_`, so that it cannot be mistaken for a field named `_` (the version 1 form cannot
//!    tell them apart; see `codec.rs`).
//!    The entries are in the key order of the map, which is by (kind, about, stamp): the kind
//!    as its byte, then the "about" by this rule, then the stamp as (HLC, writer, the writer compared
//!    by its node then its epoch bytes). The rule for "about" is `Ord for LossAt`: the whole document sorts
//!    as the ONE segment `_`, so it comes just before a field literally named `_` (and after a field named
//!    `Z` or `-`, before one named `a`), the segments of a path being compared one by one as strings
//!    by their UTF-8 bytes, a shorter path before a longer one it is a prefix of. An independent writer needs
//!    this rule to put a whole-document entry in its place, though the tag byte (0 or 1) says nothing of it.
//!
//! 10. the **order state** (`ords`, the `FieldOrd` of option A, `ord.rs`): a count, 0 when the
//!     state has none (and only then: a state has one spelling), then each entry keyed `(life index, path)` like a
//!     register (the path as a segment count and the segments, the count 0 being the root of a
//!     replace, `OrdAt::Root`; strictly increasing in the key order of the map). An entry is
//!     ONE floor byte, then its parts:
//!     * the floor byte: 0 no floor; 1 an `$unset` floor `u`; 2 a replace floor `r`; 3 a `u`
//!       floor with the update bit ("the unsetting write also wrote other fields", 0 bytes of
//!       its own). Any other byte is refused. An `r` floor carries no bit and no version vector:
//!       its spelling would be the byte 2 and a bit, which the byte table has no place for, so
//!       "the bit on an `r` floor" is refused as an unknown floor byte;
//!     * for a floor, its stamp; for a `u` floor (1 or 3), then `prev`, the highest HLC the
//!       unsetter had seen, as 10 bytes;
//!     * the per-writer firsts: a count, then each as a writer index (strictly increasing), a
//!       stamp and the position as a varint. The firsts count is a varint after the floor
//!       parts; the floor byte's spare bits are not used for it (one byte for 0 to 127, two for
//!       128 and up);
//!     * a flags byte (bit 0: there is a `last`, bit 1: there is a `lvl`; no other bit), then
//!       the `last` as a stamp and a varint position, then the `lvl` as a stamp.
//!
//! A `seen` key is a life index, a writer index and a generation as in `slots`; its entry is a typed
//! total.
//!
//! # Section 10 always carries its count
//!
//! Section 10 always carries its count, and a count of 0 means no order state; every section has a
//! count, so the body is self-delimiting and any cut of it is refused (`Truncated`), where a section
//! present only when non-empty would have let a cut at the end of the losses pass as the same state
//! without its order state. The version byte is 2 for every state.
//!
//! # Carriers
//!
//! The format detects a cut or an appended byte (`Truncated`, `Trailing`), not a flipped bit inside a
//! section, so what a carrier must add is the integrity check, and the delimiting it already has. Today:
//! a stored record's body "needs no length prefix because it runs to the end of the value"
//! (`docs/storage.md`, the record layout), which the store delimits; a flipped bit that still decodes is
//! NOT detected by a serving node (`docs/operations.md`, "A flipped bit in a page that still decodes":
//! redb verifies its page checksums only in repair, rebuild and `check-store`); the cluster frame is
//! length-prefixed and checked against `MAX_FRAME` before anything is allocated and authenticated with
//! `cluster_secret` (`docs/threat-model.md`, "A frame sized to exhaust memory"; `docs/roadmap.md`, the
//! replication transport). So the carrier delimits and the format is complete under a cut; an integrity
//! check on the compact body (its `compact_hash` next to it) is for Step 2 to add where a bit flip must
//! not pass. No carrier of the compact form exists yet.
//!
//! # Extension points
//!
//! * **Order state** (the `FieldOrd` of option A: floors, per-writer firsts, last, level floor):
//!   section 10, above. Its stamps use the same stamp and writer index primitives. Its hash is pinned by the six goldens
//!   (`the_compact_golden_hashes_with_the_order_state_are_pinned`), and the section's bytes by an
//!   independent Python writer (`tests/data/check_ord_section.py`).
//! * **Counter cell** (frozen): a slot is its stamp and total and, optionally, the highest
//!   `(stamp, total)` of that very slot that any base write on the path had held (the ABSORBED pair;
//!   section 7). A base write folds into the pairs every slot of the path its writer holds in an
//!   alive life, of any generation. The read side counts only what a slot gained since its pair, and
//!   the field is present when the slot moved since the pair's stamp (B1). The pairs are kept on the
//!   slot, one per WRITING life (the life the base write was made in), joined by life with the higher
//!   stamp, and dropped with their writing life and with the life of their slot; the incarnation floor
//!   re-homes a pair whose writing life it removes onto the slot's own life. They replace the
//!   per-register `obs` map. A state that has a pair has no version 1 spelling (`V1CannotHold`).
//!   A decoded pair is refused above its slot (`AbsorbedAboveSlot`), at the slot's own stamp
//!   with another total (`AbsorbedTotalMismatch`), by another writer than its slot's key
//!   (`AbsorbedWriterMismatch`), and of a wider type than its slot (`AbsorbedWiderThanSlot`); a
//!   slot stamped by another writer than its key is refused too (`SlotWriterMismatch`). The provisional `ESCAPE` of the typed counters is
//!   gone: the type has a place of its own in the flag byte and the type byte.
//! * **Map markers and type clashes**: tag 5 (the explicit marker) is in use, with loss kinds 4
//!   and 5 (`typeClash`, `arrayClash`); tag 6 is the implicit marker the Writer leaves at an
//!   ancestor map a leaf write creates. A state without one is byte-identical to before.
//!
//! # Canonicity
//!
//! The bytes do not depend on the architecture, the word size, `std::hash`, hash-map order or
//! float formatting. [`MergeState::decode_compact`] accepts only what
//! [`MergeState::encode_compact`] can write, so `encode_compact(decode_compact(b)) == b` for every
//! accepted `b`: map and set entries are strictly increasing in key order, both tables are exactly
//! the set of writers and lives the sections use (an unused entry is refused), every varint is in
//! its shortest form, a flag byte has no stray bit, and a choice between two spellings (a register
//! stamp written out when it is the life's, a generation stamp written out when it is the
//! register's) takes the short one only.

mod skim;

use std::collections::{BTreeMap, BTreeSet};

pub use self::skim::Extent;
use super::codec::{DecodeError, MAGIC, MAX_VALUE_DEPTH, hash128, put, put_set};
use super::counter::Num;
use super::ord::{Cand, FieldOrd, Firsts, Floor, OrdAt};
use super::state::{Gen, Life, LifeKind, MAX_TOTAL, MergeState, ObsKey, Pair, Reg, Slot, Vv};
use super::types::{
    Epoch, InvalidValue, LossAt, LossKey, LossKind, LossValue, MAX_LOSS_CAP, MStamp, Path, Value,
    WriterId,
};
use crate::hlc::Hlc;
use crate::ids::NodeId;

/// The format version byte of this form for a state that holds **no loss record**, with or without an order state.
const VERSION: u8 = 2;

/// The version byte of a state that **holds loss records**: `MAGIC ‖ 3 ‖ the loss-free hash (16 bytes) ‖ the body`.
///
/// **This is not a revision of the format.** The body is the one version 2 has, and the form is the same; the byte
/// says that records follow and puts the hash of the state *without them* in the header, so that the digest term and
/// the etag of a record (which hash the state without its records) are read from the bytes with no decode, for a
/// state that holds records as for one that does not. A state with no record is written as version 2, byte for byte
/// as it always was, so nothing that pins those bytes or their hash moves. Do not read the 3 as a reason to bump
/// past it: a future change of the form is a new byte beyond it, and a decoder that meets 3 on a state with no
/// record, or 2 on one with records, refuses it.
const VERSION_WITH_RECORDS: u8 = 3;

/// The width of the loss-free hash in the header of version 3.
const HASH_LEN: usize = 16;

/// The type code of a counter amount, in the type byte of a typed total and in the slot flag
/// byte: 0 `Int64`, 1 `Int32`, 2 `Decimal128`. 3 is not a type.
fn num_type(n: &Num) -> u8 {
    match n {
        Num::Int64(_) => 0,
        Num::Int32(_) => 1,
        Num::Decimal128(_) => 2,
    }
}

/// The flag byte of a counter slot (section 7): bit 0 the absorbed pairs follow the total (a count, then
/// each pair's life index, stamp, type byte and payload), bits 1 and 2 the type of the total, bits 3 and 4 are 0
/// (the type of a pair rides in its own type byte), bit 7 the operand stamps are spelled (they are not the usual ones of `Slot::new`), and then
/// bit 5 the stamp of the latest `Int64`-or-wider operand follows and bit 6 the stamp of the latest
/// `Decimal128` operand follows; bits 5 and 6 are 0 when bit 7 is.
const SLOT_ABSORBED: u8 = 1;
const SLOT_STAMPS: u8 = 0x80;
const SLOT_WIDE: u8 = 0x20;
const SLOT_DECIMAL: u8 = 0x40;
const SLOT_TOTAL_TYPE_SHIFT: u8 = 1;
/// Bits 3 and 4 of the slot flag byte: the type of the single absorbed pair of the old spelling. Always 0 now.
const SLOT_ABSORBED_TYPE_BITS: u8 = 0x18;

// ---- writing ---------------------------------------------------------------

/// The two passes of the writer. The first walks the state with `scan` set, records the writers and
/// lives it mentions, and counts the bytes; the second writes the tables and then the same walk
/// with their indexes, into a buffer that has the room. One walk, so the passes cannot disagree.
#[derive(Default)]
struct W {
    out: Vec<u8>,
    scan: bool,
    /// The bytes of the first pass, and the indexes into the tables: how long one is, is not known
    /// before the tables are.
    counted: usize,
    indexes: usize,
    seen_writers: BTreeSet<WriterId>,
    seen_lives: BTreeSet<MStamp>,
    writers: BTreeMap<WriterId, usize>,
    lives: BTreeMap<MStamp, usize>,
    /// HLCs to find again in what is written, and where the second pass wrote each.
    marked: Vec<(Hlc, Vec<usize>)>,
}

impl W {
    fn scanning() -> Self {
        Self { scan: true, ..Self::default() }
    }

    /// Write after `out`, with no table: for what mentions no writer and no life.
    fn after(out: Vec<u8>) -> Self {
        Self { out, ..Self::default() }
    }

    fn raw(&mut self, bytes: &[u8]) {
        if self.scan {
            self.counted += bytes.len();
        } else {
            self.out.extend_from_slice(bytes);
        }
    }
    fn u8(&mut self, v: u8) {
        if self.scan {
            self.counted += 1;
        } else {
            self.out.push(v);
        }
    }
    fn varint(&mut self, mut v: u128) {
        while v >= 0x80 {
            self.u8(v as u8 | 0x80);
            v >>= 7;
        }
        self.u8(v as u8);
    }
    fn len(&mut self, n: usize) {
        self.varint(n as u128);
    }
    fn i64(&mut self, v: i64) {
        self.raw(&v.to_be_bytes());
    }
    /// A typed counter total: the type byte (see [`num_type`]), then the payload.
    fn total(&mut self, n: &Num) {
        self.u8(num_type(n));
        self.num_payload(n);
    }
    /// The payload of a counter total: the zigzag of an integer as a varint, the 16 bytes of a
    /// `Decimal128`. The type is spelled by the caller.
    fn num_payload(&mut self, n: &Num) {
        let zigzag = |w: &mut Self, v: i128| w.varint(((v << 1) ^ (v >> 127)) as u128);
        match n {
            Num::Int64(v) | Num::Int32(v) => zigzag(self, *v),
            Num::Decimal128(b) => self.raw(b),
        }
    }
    fn str(&mut self, s: &str) {
        self.len(s.len());
        self.raw(s.as_bytes());
    }
    fn path(&mut self, p: &Path) {
        let mut rest = p.joined();
        // Most paths are one name, which is not gone through twice.
        let mut end = rest.iter().position(|b| *b == 0);
        self.len(if end.is_none() { 1 } else { p.depth() });
        while let Some(at) = end {
            self.name(&rest[..at]);
            rest = &rest[at + 1..];
            end = rest.iter().position(|b| *b == 0);
        }
        self.name(rest);
    }
    fn name(&mut self, name: &[u8]) {
        self.len(name.len());
        self.raw(name);
    }
    fn path_segs(&mut self, segs: &[&str]) {
        self.len(segs.len());
        for s in segs {
            self.str(s);
        }
    }
    fn hlc(&mut self, h: Hlc) {
        if !self.scan
            && let Some((_, at)) = self.marked.iter_mut().find(|(marked, _)| *marked == h)
        {
            at.push(self.out.len());
        }
        self.raw(&h.to_bytes());
    }
    /// The key of an order entry: a path, or the root as a segment count of 0.
    fn ord_at(&mut self, at: &OrdAt) {
        match at {
            OrdAt::Root => self.len(0),
            OrdAt::Field(p) => self.path(p),
        }
    }
    /// A candidate: a stamp and the position as a varint.
    fn cand(&mut self, (st, pos): &Cand) {
        self.stamp(st);
        self.varint(u128::from(*pos));
    }
    /// An order entry after its key: the floor byte and its parts, the firsts, the flags byte, `last`
    /// and `lvl` (section 10).
    fn field_ord(&mut self, x: &FieldOrd) {
        match &x.floor {
            None => self.u8(0),
            Some(Floor::U { stamp, prev, others }) => {
                self.u8(if *others { 3 } else { 1 });
                self.stamp(stamp);
                self.hlc(*prev);
            }
            Some(Floor::R { stamp }) => {
                self.u8(2);
                self.stamp(stamp);
            }
        }
        self.len(x.firsts.len());
        for (wr, c) in x.firsts.iter() {
            self.wid(wr);
            self.cand(c);
        }
        self.u8(u8::from(x.last.is_some()) | u8::from(x.lvl.is_some()) << 1);
        if let Some(c) = &x.last {
            self.cand(c);
        }
        if let Some(st) = &x.lvl {
            self.stamp(st);
        }
    }
    /// A writer: its index in the table (second pass), or noted (first pass).
    fn wid(&mut self, w: &WriterId) {
        if self.scan {
            self.indexes += 1;
            self.seen_writers.insert(*w);
        } else {
            self.len(self.writers[w]);
        }
    }
    /// A life: its index in the life table (second pass), or noted (first pass).
    fn life(&mut self, l: &MStamp) {
        if self.scan {
            self.indexes += 1;
            self.seen_lives.insert(*l);
            self.seen_writers.insert(l.writer);
        } else {
            self.len(self.lives[l]);
        }
    }
    fn stamp(&mut self, s: &MStamp) {
        self.hlc(s.hlc);
        self.wid(&s.writer);
    }
    fn opt_stamp(&mut self, s: &Option<MStamp>) {
        match s {
            None => self.u8(0),
            Some(s) => {
                self.u8(1);
                self.stamp(s);
            }
        }
    }
    fn value(&mut self, v: &Value) {
        match v {
            Value::Unset => self.u8(0),
            Value::Null => self.u8(15),
            Value::Int64(i) => {
                self.u8(1);
                self.i64(*i);
            }
            Value::Double(d) => {
                self.u8(2);
                self.raw(&d.to_bits().to_be_bytes());
            }
            Value::String(s) => {
                self.u8(3);
                self.str(s);
            }
            // 4 is the array; 5 the explicit map marker; 6 the implicit one.
            Value::Map => self.u8(5),
            Value::ImplicitMap => self.u8(6),
            Value::Array(a) => {
                self.u8(4);
                self.len(a.len());
                for x in a {
                    self.value(x);
                }
            }
            // 16: a document, legal only inside an array: a count, then each field as a name
            // and a value.
            Value::Document(f) => {
                self.u8(16);
                self.len(f.len());
                for (name, x) in f {
                    self.str(name);
                    self.value(x);
                }
            }
            Value::Int32(i) => {
                self.u8(7);
                self.raw(&i.to_be_bytes());
            }
            Value::Decimal128(d) => {
                self.u8(8);
                self.raw(d);
            }
            Value::Bool(b) => {
                self.u8(9);
                self.u8(u8::from(*b));
            }
            Value::Date(ms) => {
                self.u8(10);
                self.i64(*ms);
            }
            Value::ObjectId(o) => {
                self.u8(11);
                self.raw(o);
            }
            Value::Binary { subtype, bytes } => {
                self.u8(12);
                self.u8(*subtype);
                self.len(bytes.len());
                self.raw(bytes);
            }
            Value::Timestamp { time, increment } => {
                self.u8(13);
                self.raw(&time.to_be_bytes());
                self.raw(&increment.to_be_bytes());
            }
            Value::Regex { pattern, options } => {
                self.u8(14);
                self.str(pattern);
                self.str(options);
            }
        }
    }
    fn vv(&mut self, v: &Vv) {
        self.len(v.len());
        for (w, h) in v {
            self.wid(w);
            self.hlc(*h);
        }
    }
    fn obs_key(&mut self, (l, w, g): &ObsKey) {
        self.life(l);
        self.wid(w);
        self.opt_stamp(g);
    }
    fn obs(&mut self, m: &BTreeMap<ObsKey, Num>) {
        self.len(m.len());
        for (k, t) in m {
            self.obs_key(k);
            self.total(t);
        }
    }
    fn loss_key(&mut self, k: &LossKey) {
        self.u8(match k.kind {
            LossKind::Clash => 0,
            LossKind::DeleteWon => 1,
            LossKind::InsertLost => 2,
            LossKind::RetiredWriter => 3,
            LossKind::TypeClash => 4,
            LossKind::ArrayClash => 5,
        });
        match &k.at {
            LossAt::Document => self.u8(0),
            LossAt::Field(p) => {
                self.u8(1);
                self.path(p);
            }
        }
        self.stamp(&k.stamp);
    }
    fn loss_value(&mut self, v: &LossValue) {
        match v {
            LossValue::Value(v) => {
                self.u8(0);
                self.value(v);
            }
            LossValue::Total(t) => {
                self.u8(1);
                self.total(t);
            }
            LossValue::Fields(f) => {
                self.u8(2);
                self.len(f.len());
                for p in f {
                    self.path(p);
                }
            }
            LossValue::CutValue(v) => {
                self.u8(3);
                self.value(v);
            }
            LossValue::CutFields(f) => {
                self.u8(4);
                self.len(f.len());
                for p in f {
                    self.path(p);
                }
            }
        }
    }
}

/// The length of the compact encoding of a loss value (its tag byte included): what the cut of a record counts.
pub(super) fn loss_value_len(v: &LossValue) -> usize {
    let mut w = W::scanning();
    w.loss_value(v);
    w.counted
}

/// The flags byte of a register: see the module documentation.
const FLAG_GEN_OWN: u8 = 1;
const FLAG_GEN_OTHER: u8 = 2;
const FLAG_GEN_MASK: u8 = 3;
const FLAG_SOI: u8 = 4;
const FLAG_STAMP_IS_LIFE: u8 = 8;

impl MergeState {
    /// Sections 3 to 10, with the tables of the pass `w` is in. Without `records` the section of the
    /// loss records is written as that of a state that has none.
    fn write_sections(&self, w: &mut W, records: bool) {
        w.len(self.lives.len());
        for (l, v) in &self.lives {
            w.life(l);
            w.len(v.seen.len());
            for d in &v.seen {
                w.stamp(d);
            }
            w.len(v.order.len());
            for p in &v.order {
                w.path(p);
            }
            w.u8(match v.kind {
                LifeKind::Insert => 0,
                LifeKind::Upsert => 1,
            });
        }
        w.len(self.dead.len());
        for l in &self.dead {
            w.life(l);
        }
        w.len(self.deletes.len());
        for (d, vv) in &self.deletes {
            w.stamp(d);
            w.vv(vv);
        }
        w.len(self.regs.len());
        for ((l, p), r) in &self.regs {
            w.life(l);
            w.path(p);
            let mut flags = if r.soi { FLAG_SOI } else { 0 };
            if r.stamp == *l {
                flags |= FLAG_STAMP_IS_LIFE;
            }
            flags |= match &r.generation {
                None => 0,
                Some(g) if g.stamp == r.stamp => FLAG_GEN_OWN,
                Some(_) => FLAG_GEN_OTHER,
            };
            w.u8(flags);
            if flags & FLAG_STAMP_IS_LIFE == 0 {
                w.stamp(&r.stamp);
            }
            w.value(&r.value);
            if let Some(g) = &r.generation {
                if flags & FLAG_GEN_MASK == FLAG_GEN_OTHER {
                    w.stamp(&g.stamp);
                }
                w.obs(&g.seen);
            }
        }
        w.len(self.slots.len());
        for ((l, p, wr, g), s) in &self.slots {
            w.life(l);
            w.path(p);
            w.wid(wr);
            w.opt_stamp(g);
            w.stamp(&s.stamp);
            let mut flags = num_type(&s.total) << SLOT_TOTAL_TYPE_SHIFT;
            if !s.absorbed.is_empty() {
                flags |= SLOT_ABSORBED;
            }
            // the usual stamps of the total's type cost nothing; any other shape spells its own
            let usual = Slot::new(s.stamp, s.total, None);
            let spelled = s.wide_at != usual.wide_at || s.decimal_at != usual.decimal_at;
            if spelled {
                flags |= SLOT_STAMPS;
                if s.wide_at.is_some() {
                    flags |= SLOT_WIDE;
                }
                if s.decimal_at.is_some() {
                    flags |= SLOT_DECIMAL;
                }
            }
            w.u8(flags);
            w.num_payload(&s.total);
            if !s.absorbed.is_empty() {
                // the pairs, sorted by life (the life table is in life order, so the indexes ascend): a count, then each
                // pair's life index, stamp, type byte and payload
                w.len(s.absorbed.len());
                for pr in &s.absorbed {
                    w.life(&pr.life);
                    w.stamp(&pr.stamp);
                    w.u8(num_type(&pr.total));
                    w.num_payload(&pr.total);
                }
            }
            if spelled {
                if let Some(st) = &s.wide_at {
                    w.stamp(st);
                }
                if let Some(st) = &s.decimal_at {
                    w.stamp(st);
                }
            }
        }
        w.vv(&self.vv);
        w.len(if records { self.losses.len() } else { 0 });
        for (k, v) in self.losses.iter().filter(|_| records) {
            w.loss_key(k);
            w.loss_value(v);
        }
        // section 10: the order state, its count first (0 when there is none)
        w.len(self.ords.len());
        for ((l, at), x) in &self.ords {
            w.life(l);
            w.ord_at(at);
            w.field_ord(x);
        }
    }

    /// The body behind `head`: both tables, then the sections. The places of each HLC of `marked` in what is
    /// given are given with it.
    fn write_compact_body(
        &self,
        head: &[u8],
        records: bool,
        marked: &[Hlc],
    ) -> (Vec<u8>, Vec<Vec<usize>>) {
        let mut scan = W::scanning();
        self.write_sections(&mut scan, records);
        let (writers, lives) = (scan.seen_writers, scan.seen_lives);
        // An index is below the length of its table, so it takes at most what that does.
        let index = varint_len(writers.len().max(lives.len()));
        let tables = 2 * index
            + writers.len() * WriterId::LEN
            + lives.len() * (Hlc::ZERO.to_bytes().len() + index);
        let mut out = Vec::with_capacity(head.len() + tables + scan.counted + scan.indexes * index);
        out.extend_from_slice(head);
        let mut w = W {
            writers: writers.iter().enumerate().map(|(i, x)| (*x, i)).collect(),
            lives: lives.iter().enumerate().map(|(i, x)| (*x, i)).collect(),
            marked: marked.iter().map(|hlc| (*hlc, Vec::new())).collect(),
            ..W::after(out)
        };
        w.len(writers.len());
        for x in &writers {
            w.raw(&x.node.to_bytes());
            w.raw(&x.epoch.0);
        }
        w.len(lives.len());
        for l in &lives {
            w.stamp(l);
        }
        let before = w.out.len();
        self.write_sections(&mut w, records);
        debug_assert!(
            (scan.counted + scan.indexes..=scan.counted + scan.indexes * index)
                .contains(&(w.out.len() - before)),
            "the first pass counts what the second writes"
        );
        (w.out, w.marked.into_iter().map(|(_, at)| at).collect())
    }

    /// The compact body of the state: the model's `canon()` made binary (lives, dead, deletes,
    /// registers, slots, version vector, losses, the order state) behind
    /// its writer and life tables. Mutant memory (`Gen::vv`, `gens`) is not part of it.
    pub fn compact_bytes(&self) -> Vec<u8> {
        self.write_compact_body(&[], true, &[]).0
    }

    /// Every writer the state mentions: the writer table of the compact form.
    pub fn writers(&self) -> BTreeSet<WriterId> {
        let mut scan = W::scanning();
        self.write_sections(&mut scan, true);
        scan.seen_writers
    }

    /// A 128-bit digest of [`MergeState::compact_bytes`], with the mix of `hash128`. This is the state hash.
    pub fn compact_hash(&self) -> [u8; 16] {
        hash128(&self.compact_bytes())
    }

    /// The state hash **without its loss records**: the digest term and the etag of a record hash this, so a loss
    /// record that arrives (it travels by its own entries, and which records a member holds depends on the order
    /// of its joins) neither changes the digest nor makes a client's conditional write fail. It is
    /// [`MergeState::compact_hash`] of the state with its `losses` emptied; a state with none is hashed as it is.
    pub fn loss_free_hash(&self) -> [u8; 16] {
        hash128(&self.write_compact_body(&[], false, &[]).0)
    }

    /// [`MergeState::loss_free_hash`] of an encoded state, read from its bytes **with no decode**: the hash of the
    /// body of a version 2 state, the header's hash for a version 3 one. It does not check the body (a caller that
    /// has not written the bytes itself decodes them, and [`MergeState::decode_compact`] checks the header's hash).
    pub fn loss_free_hash_of(bytes: &[u8]) -> Result<[u8; 16], DecodeError> {
        let mut r = R::new(bytes);
        if r.take(3)? != MAGIC {
            return Err(DecodeError::BadHeader);
        }
        match r.u8()? {
            // No record: the hash of the body is the loss-free hash.
            VERSION => Ok(hash128(&bytes[4..])),
            // Records: the loss-free hash is the header's. `decode_compact` checks it against the body.
            VERSION_WITH_RECORDS => r.arr::<HASH_LEN>(),
            _ => Err(DecodeError::BadHeader),
        }
    }

    /// The whole state in the compact form, for a round trip with
    /// [`MergeState::decode_compact`]: the magic, the format version byte (2 for a state with no loss record; 3 for
    /// one that holds some, followed by the loss-free hash), then [`MergeState::compact_bytes`].
    pub fn encode_compact(&self) -> Vec<u8> {
        self.encode_compact_marking(&[]).0
    }

    /// [`MergeState::encode_compact`], and where in it each HLC of `marked` is written.
    pub(super) fn encode_compact_marking(&self, marked: &[Hlc]) -> (Vec<u8>, Vec<Vec<usize>>) {
        let mut head = Vec::from(MAGIC);
        if self.losses.is_empty() {
            head.push(VERSION);
        } else {
            head.push(VERSION_WITH_RECORDS);
            head.extend_from_slice(&self.loss_free_hash());
        }
        self.write_compact_body(&head, true, marked)
    }

    /// Validate `doc` and collect its borrowed cells for a 1-pass fresh-insert compact encoding,
    /// without allocating a [`MergeState`], [`Path`], or [`Value`].
    ///
    /// Call this before minting a stamp so a refused document never moves the clock (ADR-208),
    /// then call [`PreparedFreshInsert::encode_compact`] with the minted `(writer, hlc)`.
    pub fn prepare_fresh_insert<'a>(
        doc: &'a bson::Document,
    ) -> Result<PreparedFreshInsert<'a>, InvalidValue> {
        let mut prefix: Vec<&'a str> = Vec::with_capacity(8);
        let mut seg_pool: Vec<&'a str> = Vec::with_capacity(doc.len());
        let mut cells: Vec<FreshCell<'a>> = Vec::with_capacity(doc.len());
        walk_fresh_doc(doc, &mut prefix, &mut seg_pool, &mut cells)?;
        let mut sorted: Vec<usize> = (0..cells.len()).collect();
        sorted.sort_unstable_by(|&a, &b| {
            let ca = &cells[a];
            let cb = &cells[b];
            let sa = &seg_pool[ca.seg_start..ca.seg_start + ca.seg_len];
            let sb = &seg_pool[cb.seg_start..cb.seg_start + cb.seg_len];
            sa.cmp(sb)
        });
        Ok(PreparedFreshInsert { seg_pool, cells, sorted })
    }

    /// Direct 1-pass canonical compact encoding for a fresh `MergePolicy::Field` insert
    /// (`prior == None`), returning `(compact_bytes, loss_free_hash)` bit-for-bit identical to
    /// `Writer::insert_stamped` followed by [`MergeState::encode_compact`] and
    /// [`MergeState::loss_free_hash`], without constructing a `MergeState` or `BTreeMap`s.
    pub fn encode_fresh_insert_compact(
        writer: WriterId,
        hlc: Hlc,
        doc: &bson::Document,
    ) -> Result<(Vec<u8>, [u8; 16]), InvalidValue> {
        Ok(Self::prepare_fresh_insert(doc)?.encode_compact(writer, hlc))
    }

    /// Whether `bytes`, a compact state, can be what [`MergeState::encode_fresh_insert_compact`] gives for `writer` and
    /// `hlc`: a look at the header, the one writer and the one life. It says no at once of nearly every state that is
    /// not a fresh insert's (a later write has a later stamp than the life), and yes is only a reason to compare.
    pub fn may_be_a_fresh_insert(bytes: &[u8], writer: &WriterId, hlc: Hlc) -> bool {
        let mut r = R::new(bytes);
        let mut next = |want: &[u8]| r.take(want.len()).is_ok_and(|found| found == want);
        next(&MAGIC)
            && next(&[VERSION, 1])
            && next(&writer.node.to_bytes())
            && next(&writer.epoch.0)
            && next(&[1])
            && next(&hlc.to_bytes())
    }

    /// Build a reusable off-lock compact template for a fresh `MergePolicy::Field` insert
    /// (`prior == None`) by `writer` (ADR-299).
    ///
    /// Serializes the entire canonical `QMS` v2 compact representation off-lock with placeholder
    /// HLC bytes and records their exact byte offsets; on-lock, [`PreparedFreshTemplate::stamp_into`]
    /// patches the 10-byte HLC slices in place and computes `loss_free_hash`.
    pub fn prepare_fresh_template(
        writer: WriterId,
        doc: &bson::Document,
    ) -> Result<PreparedFreshTemplate, InvalidValue> {
        Ok(Self::prepare_fresh_insert(doc)?.build_template(writer))
    }

    /// The state hash of an encoded state (what [`MergeState::compact_hash`] gives for the state
    /// that [`MergeState::decode_compact`] would return), read from the bytes alone: the header
    /// is checked and the body hashed, with no decode. It does not check that the body is
    /// canonical; a caller that has not written the bytes itself decodes them.
    pub fn compact_hash_of(bytes: &[u8]) -> Result<[u8; 16], DecodeError> {
        let mut r = R::new(bytes);
        if r.take(3)? != MAGIC {
            return Err(DecodeError::BadHeader);
        }
        match r.u8()? {
            VERSION => Ok(hash128(&bytes[4..])),
            // The body follows the loss-free hash.
            VERSION_WITH_RECORDS => {
                r.arr::<HASH_LEN>()?;
                Ok(hash128(&bytes[4 + HASH_LEN..]))
            }
            _ => Err(DecodeError::BadHeader),
        }
    }

    /// The body of a loss-record entry ([`crate::OpKind::LossRecord`]): the compact form of a state that holds
    /// this one record and nothing else, so the key, the value and the writer of the loser's stamp are spelled
    /// exactly as a state spells them and every refusal of [`MergeState::decode_compact`] applies to them.
    pub fn encode_loss_record(key: &LossKey, val: &LossValue) -> Vec<u8> {
        let mut state = MergeState::default();
        state.losses.insert(key.clone(), val.clone());
        state.encode_compact()
    }

    /// The inverse of [`MergeState::encode_loss_record`]. Refuses bytes that are not a state, a state that holds
    /// anything but one record, and every state [`MergeState::decode_compact`] refuses.
    pub fn decode_loss_record(bytes: &[u8]) -> Result<(LossKey, LossValue), DecodeError> {
        let state = MergeState::decode_compact(bytes)?;
        let only_losses =
            MergeState { losses: BTreeMap::new(), ..state.clone() } == MergeState::default();
        match (only_losses, state.losses.len()) {
            (true, 1) => Ok(state.losses.into_iter().next().expect("one record")),
            _ => Err(DecodeError::NotCanonical),
        }
    }

    /// The compact form of one lost cell: where it is (the whole document, or a field's path) and the value its record keeps, or none (a
    /// delete keeps nothing). What a swap's loss record of a `field` collection's cell carries, so two members that cut one cell to equal
    /// bytes hold one record.
    pub fn encode_loss_cell(at: &LossAt, value: Option<&LossValue>) -> Vec<u8> {
        let mut w = W::after(Vec::new());
        match at {
            LossAt::Document => w.u8(0),
            LossAt::Field(p) => {
                w.u8(1);
                w.path(p);
            }
        }
        match value {
            None => w.u8(0),
            Some(v) => {
                w.u8(1);
                w.loss_value(v);
            }
        }
        w.out
    }

    /// The inverse of [`MergeState::encode_loss_cell`]: refuses bytes it does not account for.
    pub fn decode_loss_cell(bytes: &[u8]) -> Result<(LossAt, Option<LossValue>), DecodeError> {
        let mut r = R::new(bytes);
        let at = match r.u8()? {
            0 => LossAt::Document,
            1 => LossAt::Field(r.path()?),
            t => return Err(DecodeError::BadTag(t)),
        };
        let value = match r.u8()? {
            0 => None,
            1 => Some(r.loss_value()?),
            t => return Err(DecodeError::BadTag(t)),
        };
        if !r.rest.is_empty() {
            return Err(DecodeError::NotCanonical);
        }
        Ok((at, value))
    }

    /// The inverse of [`MergeState::encode_compact`].
    pub fn decode_compact(bytes: &[u8]) -> Result<MergeState, DecodeError> {
        let mut r = R::new(bytes);
        let version = r.header()?;
        let stored_hash = r.header_hash;
        r.tables()?;
        let mut s = r.lives_and_deletes()?;
        let count = r.len()?;
        let mut regs = InOrder::of(count);
        for _ in 0..count {
            let l = r.life()?;
            let p = r.path()?;
            let flags = r.u8()?;
            if flags & 0xf0 != 0 || flags & FLAG_GEN_MASK == 3 {
                return Err(DecodeError::BadTag(flags));
            }
            let stamp = if flags & FLAG_STAMP_IS_LIFE != 0 {
                l
            } else {
                let st = r.stamp()?;
                if st == l {
                    return Err(DecodeError::NotCanonical);
                }
                st
            };
            let value = r.value()?;
            let generation = match flags & FLAG_GEN_MASK {
                0 => None,
                g => {
                    let gs = if g == FLAG_GEN_OWN {
                        stamp
                    } else {
                        let gs = r.stamp()?;
                        if gs == stamp {
                            return Err(DecodeError::NotCanonical);
                        }
                        gs
                    };
                    Some(Gen { stamp: gs, vv: Vv::new(), seen: r.obs()? })
                }
            };
            let soi = flags & FLAG_SOI != 0;
            regs.put((l, p), Reg { stamp, value, generation, soi })?;
        }
        s.regs = regs.into_map();
        let count = r.len()?;
        let mut slots = InOrder::of(count);
        for _ in 0..count {
            let l = r.life()?;
            let p = r.path()?;
            let wr = r.wid()?;
            let g = r.opt_stamp()?;
            let stamp = r.stamp()?;
            let flags = r.u8()?;
            let ty = (flags >> SLOT_TOTAL_TYPE_SHIFT) & 3;
            // no operand-stamp bit without bit 7, no type 3, and bits 3 and 4 are 0: the type of an absorbed total rides
            // in its pair's own type byte (the old spelling of a single pair, with the type in the flag byte, is refused)
            if (flags & SLOT_STAMPS == 0 && flags & (SLOT_WIDE | SLOT_DECIMAL) != 0)
                || ty == 3
                || flags & SLOT_ABSORBED_TYPE_BITS != 0
            {
                return Err(DecodeError::BadTag(flags));
            }
            let total = r.num_payload(ty)?;
            let mut absorbed = Vec::new();
            if flags & SLOT_ABSORBED != 0 {
                let n = r.len()?;
                if n == 0 {
                    return Err(DecodeError::BadTag(flags));
                }
                for _ in 0..n {
                    let life = r.life()?;
                    let stamp = r.stamp()?;
                    let aty = r.u8()?;
                    if aty > 2 {
                        return Err(DecodeError::BadTag(aty));
                    }
                    absorbed.push(Pair { life, stamp, total: r.num_payload(aty)? });
                }
            }
            let usual = Slot::new(stamp, total, None);
            let (wide_at, decimal_at) = if flags & SLOT_STAMPS == 0 {
                (usual.wide_at, usual.decimal_at)
            } else {
                let wide_at = if flags & SLOT_WIDE != 0 { Some(r.stamp()?) } else { None };
                let decimal_at = if flags & SLOT_DECIMAL != 0 { Some(r.stamp()?) } else { None };
                // the usual stamps have their own spelling (no bit 7)
                if (wide_at, decimal_at) == (usual.wide_at, usual.decimal_at) {
                    return Err(DecodeError::NotCanonical);
                }
                (wide_at, decimal_at)
            };
            slots.put((l, p, wr, g), Slot { stamp, total, absorbed, wide_at, decimal_at })?;
        }
        s.slots = slots.into_map();
        s.vv = r.vv()?;
        s.losses = r.losses()?;
        // section 10: the count (0 when there is no order state), then the entries
        let count = r.len()?;
        let mut ords = InOrder::of(count);
        for _ in 0..count {
            let l = r.life()?;
            let at = r.ord_at()?;
            ords.put((l, at), r.field_ord()?)?;
        }
        s.ords = ords.into_map();
        r.finish()?;
        s.check_decoded()?;
        // The version byte says whether records follow, and the header's hash is what the digest term and the etag
        // are read from: both must be true of the state the body holds (a peer sends states).
        if (version == VERSION_WITH_RECORDS) == s.losses.is_empty() {
            return Err(DecodeError::VersionDisagreesWithRecords);
        }
        if stored_hash.is_some_and(|stored| stored != s.loss_free_hash()) {
            return Err(DecodeError::LossFreeHashMismatch);
        }
        Ok(s)
    }
}

// ---- reading ---------------------------------------------------------------

/// The entries of a map, read in the order of their keys, for the maps that have an entry for each
/// field. A map made of all of them at once has full nodes; filled with one after the other its
/// nodes are little more than half full, and an entry here is some 300 bytes.
struct InOrder<K, V>(Vec<(K, V)>);

impl<K: Ord, V> InOrder<K, V> {
    /// For `count` entries, as the input says: it is not trusted for more than a few.
    fn of(count: usize) -> Self {
        Self(Vec::with_capacity(count.min(64)))
    }

    /// As [`put`] does.
    fn put(&mut self, k: K, v: V) -> Result<(), DecodeError> {
        if self.0.last().is_some_and(|(last, _)| *last >= k) {
            return Err(DecodeError::NotCanonical);
        }
        self.0.push((k, v));
        Ok(())
    }

    fn into_map(self) -> BTreeMap<K, V> {
        self.0.into_iter().collect()
    }
}

struct R<'a> {
    rest: &'a [u8],
    /// The loss-free hash of a version 3 header.
    header_hash: Option<[u8; HASH_LEN]>,
    writers: Vec<WriterId>,
    lives: Vec<MStamp>,
    writer_used: Vec<bool>,
    life_used: Vec<bool>,
    /// The names of the path that is being read.
    joined: String,
}

impl<'a> R<'a> {
    fn new(rest: &'a [u8]) -> Self {
        R {
            rest,
            header_hash: None,
            writers: Vec::new(),
            lives: Vec::new(),
            writer_used: Vec::new(),
            life_used: Vec::new(),
            joined: String::new(),
        }
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8], DecodeError> {
        let (a, b) = self.rest.split_at_checked(n).ok_or(DecodeError::Truncated)?;
        self.rest = b;
        Ok(a)
    }
    fn arr<const N: usize>(&mut self) -> Result<[u8; N], DecodeError> {
        Ok(self.take(N)?.try_into().expect("take returns N bytes"))
    }
    fn u8(&mut self) -> Result<u8, DecodeError> {
        Ok(self.arr::<1>()?[0])
    }
    /// A varint of at most `max` bytes in its shortest form (no trailing zero group).
    fn varint(&mut self, max: usize) -> Result<u128, DecodeError> {
        let mut v: u128 = 0;
        for k in 0..max {
            let b = self.u8()?;
            let bits = u128::from(b & 0x7f);
            // The last group may not overflow the width.
            if k == max - 1 && (b & 0x80 != 0 || bits >> (if max == 10 { 1 } else { 5 }) != 0) {
                return Err(DecodeError::NotCanonical);
            }
            v |= bits << (7 * k);
            if b & 0x80 == 0 {
                if k > 0 && b == 0 {
                    return Err(DecodeError::NotCanonical);
                }
                return Ok(v);
            }
        }
        Err(DecodeError::NotCanonical)
    }
    /// A count or length (a `u64` varint). Each counted item takes at least one byte, so a
    /// length larger than the rest of the input is refused before anything is allocated.
    fn len(&mut self) -> Result<usize, DecodeError> {
        let n = self.varint(10)?;
        if n > self.rest.len() as u128 {
            return Err(DecodeError::Truncated);
        }
        Ok(n as usize)
    }
    fn i64(&mut self) -> Result<i64, DecodeError> {
        Ok(i64::from_be_bytes(self.arr()?))
    }
    /// A zigzag `u128` as an integer total, of magnitude at most [`MAX_TOTAL`] (see there).
    fn zigzag(z: u128) -> Result<i128, DecodeError> {
        let t = ((z >> 1) as i128) ^ -((z & 1) as i128);
        if t.unsigned_abs() > MAX_TOTAL.unsigned_abs() {
            return Err(DecodeError::TotalOutOfRange);
        }
        Ok(t)
    }
    /// A typed counter total, as `W::total` writes it: the type byte, then the payload.
    fn total(&mut self) -> Result<Num, DecodeError> {
        let t = self.u8()?;
        if t > 2 {
            return Err(DecodeError::BadTag(t));
        }
        self.num_payload(t)
    }
    /// The payload of a counter total of the type code `ty` (0, 1 or 2): see `W::num_payload`.
    fn num_payload(&mut self, ty: u8) -> Result<Num, DecodeError> {
        match ty {
            0 => Ok(Num::Int64(Self::zigzag(self.varint(19)?)?)),
            1 => Ok(Num::Int32(Self::zigzag(self.varint(19)?)?)),
            _ => {
                let n = Num::Decimal128(self.arr()?);
                // the bytes `pack_raw` writes: the only decimals a writer's slot, pair, `seen` or loss can hold
                if !n.is_canonical() {
                    return Err(DecodeError::NotCanonicalDecimal);
                }
                Ok(n)
            }
        }
    }
    fn str(&mut self) -> Result<String, DecodeError> {
        let n = self.len()?;
        String::from_utf8(self.take(n)?.to_vec()).map_err(|_| DecodeError::BadString)
    }
    fn path(&mut self) -> Result<Path, DecodeError> {
        let n = self.len()?;
        if n > MAX_VALUE_DEPTH {
            return Err(DecodeError::PathTooDeep);
        }
        self.path_of(n)
    }
    /// The path of the `depth` segments that come next.
    fn path_of(&mut self, depth: usize) -> Result<Path, DecodeError> {
        self.joined.clear();
        for at in 0..depth {
            let n = self.len()?;
            let name = std::str::from_utf8(self.take(n)?).map_err(|_| DecodeError::BadString)?;
            if at > 0 {
                self.joined.push('\0');
            }
            self.joined.push_str(name);
        }
        Path::read(&self.joined, depth).ok_or(DecodeError::BadPath)
    }
    fn hlc(&mut self) -> Result<Hlc, DecodeError> {
        Ok(Hlc::from_bytes(self.arr()?))
    }
    /// The key of an order entry: a path, or the root (a segment count of 0).
    fn ord_at(&mut self) -> Result<OrdAt, DecodeError> {
        // the count is read as a path does; 0 is the root, which a path cannot be
        let n = self.len()?;
        if n == 0 {
            return Ok(OrdAt::Root);
        }
        if n > MAX_VALUE_DEPTH {
            return Err(DecodeError::PathTooDeep);
        }
        self.path_of(n).map(OrdAt::Field)
    }
    /// A candidate: a stamp and a position (a `u64` varint, shortest form).
    fn cand(&mut self) -> Result<Cand, DecodeError> {
        let st = self.stamp()?;
        let pos = u64::try_from(self.varint(10)?).map_err(|_| DecodeError::NotCanonical)?;
        Ok((st, pos))
    }
    /// An order entry after its key (see `W::field_ord`).
    fn field_ord(&mut self) -> Result<FieldOrd, DecodeError> {
        let floor = match self.u8()? {
            0 => None,
            k @ (1 | 3) => {
                let stamp = self.stamp()?;
                Some(Floor::U { stamp, prev: self.hlc()?, others: k == 3 })
            }
            2 => Some(Floor::R { stamp: self.stamp()? }),
            b => return Err(DecodeError::OrdBadFloor(b)),
        };
        let mut firsts = Firsts::default();
        for _ in 0..self.len()? {
            let wr = self.wid()?;
            if !firsts.push(wr, self.cand()?) {
                return Err(DecodeError::NotCanonical);
            }
        }
        let flags = self.u8()?;
        if flags > 3 {
            return Err(DecodeError::BadTag(flags));
        }
        let last = if flags & 1 != 0 { Some(self.cand()?) } else { None };
        let lvl = if flags & 2 != 0 { Some(self.stamp()?) } else { None };
        Ok(FieldOrd { floor, firsts, last, lvl })
    }
    /// The magic, the version byte, which is given, and what version 3 has behind it.
    fn header(&mut self) -> Result<u8, DecodeError> {
        if self.take(3)? != MAGIC {
            return Err(DecodeError::BadHeader);
        }
        let version = self.u8()?;
        match version {
            VERSION => {}
            VERSION_WITH_RECORDS => self.header_hash = Some(self.arr()?),
            _ => return Err(DecodeError::BadHeader),
        }
        Ok(version)
    }
    /// A state of sections 3 to 5: its lives, its dead ones and its deletes.
    fn lives_and_deletes(&mut self) -> Result<MergeState, DecodeError> {
        let mut s = MergeState::default();
        for _ in 0..self.len()? {
            let l = self.life()?;
            let mut seen = BTreeSet::new();
            for _ in 0..self.len()? {
                put_set(&mut seen, self.stamp()?)?;
            }
            let mut order = Vec::new();
            for _ in 0..self.len()? {
                order.push(self.path()?);
            }
            let kind = match self.u8()? {
                0 => LifeKind::Insert,
                1 => LifeKind::Upsert,
                t => return Err(DecodeError::BadTag(t)),
            };
            put(&mut s.lives, l, Life { seen, order, kind })?;
        }
        for _ in 0..self.len()? {
            put_set(&mut s.dead, self.life()?)?;
        }
        for _ in 0..self.len()? {
            let d = self.stamp()?;
            put(&mut s.deletes, d, self.vv()?)?;
        }
        Ok(s)
    }
    /// Section 9.
    fn losses(&mut self) -> Result<BTreeMap<LossKey, LossValue>, DecodeError> {
        let mut m = BTreeMap::new();
        let losses = self.len()?;
        if losses > MAX_LOSS_CAP {
            return Err(DecodeError::TooManyLossRecords);
        }
        for _ in 0..losses {
            let k = self.loss_key()?;
            put(&mut m, k, self.loss_value()?)?;
        }
        Ok(m)
    }
    /// The writer and life tables (sections 1 and 2), each strictly increasing.
    fn tables(&mut self) -> Result<(), DecodeError> {
        for _ in 0..self.len()? {
            let node = NodeId::from_bytes(self.arr()?);
            let w = WriterId { node, epoch: Epoch(self.arr()?) };
            if self.writers.last().is_some_and(|last| *last >= w) {
                return Err(DecodeError::NotCanonical);
            }
            self.writers.push(w);
        }
        self.writer_used = vec![false; self.writers.len()];
        for _ in 0..self.len()? {
            let l = self.stamp()?;
            if self.lives.last().is_some_and(|last| *last >= l) {
                return Err(DecodeError::NotCanonical);
            }
            self.lives.push(l);
        }
        self.life_used = vec![false; self.lives.len()];
        Ok(())
    }
    /// The end of the input; every table entry must have been used.
    fn finish(&self) -> Result<(), DecodeError> {
        if !self.rest.is_empty() {
            return Err(DecodeError::Trailing(self.rest.len()));
        }
        if self.writer_used.iter().chain(&self.life_used).any(|u| !u) {
            return Err(DecodeError::NotCanonical);
        }
        Ok(())
    }
    /// An index into the writer or the life table: a `u64` varint like a count, but NOT a count, so
    /// it is not bounded by what is left of the input (the last writer of a table of 13 is index 12,
    /// and fewer than 12 bytes can follow it).
    fn index(&mut self) -> Result<usize, DecodeError> {
        usize::try_from(self.varint(10)?).map_err(|_| DecodeError::BadIndex)
    }
    fn wid(&mut self) -> Result<WriterId, DecodeError> {
        let i = self.index()?;
        let w = *self.writers.get(i).ok_or(DecodeError::BadIndex)?;
        // Once the tables are read `writer_used` is as long as `writers`; while the life
        // table itself is read it is, so the mark cannot miss.
        self.writer_used[i] = true;
        Ok(w)
    }
    fn life(&mut self) -> Result<MStamp, DecodeError> {
        let i = self.index()?;
        let l = *self.lives.get(i).ok_or(DecodeError::BadIndex)?;
        self.life_used[i] = true;
        Ok(l)
    }
    fn stamp(&mut self) -> Result<MStamp, DecodeError> {
        let hlc = self.hlc()?;
        Ok(MStamp { hlc, writer: self.wid()? })
    }
    fn opt_stamp(&mut self) -> Result<Option<MStamp>, DecodeError> {
        match self.u8()? {
            0 => Ok(None),
            1 => Ok(Some(self.stamp()?)),
            t => Err(DecodeError::BadTag(t)),
        }
    }
    fn value(&mut self) -> Result<Value, DecodeError> {
        self.value_at(0)
    }
    /// A value nested `depth` arrays deep; deeper than [`MAX_VALUE_DEPTH`] is refused, so that
    /// hostile input cannot exhaust the stack.
    fn value_at(&mut self, depth: usize) -> Result<Value, DecodeError> {
        match self.u8()? {
            0 => Ok(Value::Unset),
            15 => Ok(Value::Null),
            1 => Ok(Value::Int64(self.i64()?)),
            2 => Ok(Value::Double(f64::from_bits(u64::from_be_bytes(self.arr()?)))),
            3 => Ok(Value::String(self.str()?)),
            4 => {
                if depth >= MAX_VALUE_DEPTH {
                    return Err(DecodeError::TooDeep);
                }
                let mut a = Vec::new();
                for _ in 0..self.len()? {
                    a.push(self.value_at(depth + 1)?);
                }
                Ok(Value::Array(a))
            }
            // The map marker is a register value, a document an array element: the other way
            // round is refused (the depth is the number of arrays and documents above).
            5 if depth == 0 => Ok(Value::Map),
            6 if depth == 0 => Ok(Value::ImplicitMap),
            16 if depth > 0 => {
                if depth >= MAX_VALUE_DEPTH {
                    return Err(DecodeError::TooDeep);
                }
                let mut f = Vec::new();
                for _ in 0..self.len()? {
                    let name = self.str()?;
                    f.push((name, self.value_at(depth + 1)?));
                }
                Ok(Value::Document(f))
            }
            7 => Ok(Value::Int32(i32::from_be_bytes(self.arr()?))),
            8 => Ok(Value::Decimal128(self.arr()?)),
            9 => match self.u8()? {
                0 => Ok(Value::Bool(false)),
                1 => Ok(Value::Bool(true)),
                t => Err(DecodeError::BadTag(t)),
            },
            10 => Ok(Value::Date(self.i64()?)),
            11 => Ok(Value::ObjectId(self.arr()?)),
            12 => {
                let subtype = self.u8()?;
                let n = self.len()?;
                Ok(Value::Binary { subtype, bytes: self.take(n)?.to_vec() })
            }
            13 => Ok(Value::Timestamp {
                time: u32::from_be_bytes(self.arr()?),
                increment: u32::from_be_bytes(self.arr()?),
            }),
            14 => Ok(Value::Regex { pattern: self.str()?, options: self.str()? }),
            t => Err(DecodeError::BadTag(t)),
        }
    }
    fn vv(&mut self) -> Result<Vv, DecodeError> {
        let mut m = BTreeMap::new();
        for _ in 0..self.len()? {
            let w = self.wid()?;
            put(&mut m, w, self.hlc()?)?;
        }
        Ok(m)
    }
    fn obs_key(&mut self) -> Result<ObsKey, DecodeError> {
        let l = self.life()?;
        let w = self.wid()?;
        Ok((l, w, self.opt_stamp()?))
    }
    fn obs(&mut self) -> Result<BTreeMap<ObsKey, Num>, DecodeError> {
        let mut m = BTreeMap::new();
        for _ in 0..self.len()? {
            let k = self.obs_key()?;
            put(&mut m, k, self.total()?)?;
        }
        Ok(m)
    }
    fn loss_key(&mut self) -> Result<LossKey, DecodeError> {
        let kind = match self.u8()? {
            0 => LossKind::Clash,
            1 => LossKind::DeleteWon,
            2 => LossKind::InsertLost,
            3 => LossKind::RetiredWriter,
            4 => LossKind::TypeClash,
            5 => LossKind::ArrayClash,
            t => return Err(DecodeError::BadTag(t)),
        };
        let at = match self.u8()? {
            0 => LossAt::Document,
            1 => LossAt::Field(self.path()?),
            t => return Err(DecodeError::BadTag(t)),
        };
        Ok(LossKey { kind, at, stamp: self.stamp()? })
    }
    fn loss_value(&mut self) -> Result<LossValue, DecodeError> {
        match self.u8()? {
            0 => Ok(LossValue::Value(self.value()?)),
            1 => Ok(LossValue::Total(self.total()?)),
            2 => {
                let mut f = Vec::new();
                for _ in 0..self.len()? {
                    f.push(self.path()?);
                }
                Ok(LossValue::Fields(f))
            }
            3 => Ok(LossValue::CutValue(self.value()?)),
            4 => {
                let mut f = Vec::new();
                for _ in 0..self.len()? {
                    f.push(self.path()?);
                }
                Ok(LossValue::CutFields(f))
            }
            t => Err(DecodeError::BadTag(t)),
        }
    }
}

// ---- direct 1-pass fresh-insert compact encoder ----------------------------

/// One expanded cell of a fresh insert, borrowing its path segments and BSON value directly from
/// the caller's [`bson::Document`].
struct FreshCell<'a> {
    seg_start: usize,
    seg_len: usize,
    pos: u64,
    /// `None` for a sub-document (`Value::Map`), `Some(b)` for a leaf scalar or array.
    bson: Option<&'a bson::Bson>,
}

/// A validated BSON document prepared for 1-pass fresh-insert compact encoding
/// ([`MergeState::prepare_fresh_insert`]).
pub struct PreparedFreshInsert<'a> {
    seg_pool: Vec<&'a str>,
    cells: Vec<FreshCell<'a>>,
    /// Indices into `cells` sorted in canonical [`Path`] order (for sections 6 and 10).
    sorted: Vec<usize>,
}

/// The bytes that `n` takes as a varint.
const fn varint_len(n: usize) -> usize {
    (usize::BITS - (n | 1).leading_zeros()).div_ceil(7) as usize
}

/// The bytes that a field name takes in a path.
const fn name_len(name: &str) -> usize {
    varint_len(name.len()) + name.len()
}

/// The bytes that the paths of all fields of `doc` encode to, once, in all its documents and in no array.
///
/// No state in which `doc` stands is smaller, because it names each field of it at least once. So a write can be
/// refused for its size by this, before a state is built that may take many times the memory `doc` does.
pub fn paths_len(doc: &bson::Document) -> usize {
    fn walk(doc: &bson::Document, depth: usize, above: usize) -> usize {
        let mut sum = 0usize;
        for (name, value) in doc {
            let path = above + name_len(name);
            sum = sum.saturating_add(varint_len(depth) + path);
            if let bson::Bson::Document(inner) = value {
                sum = sum.saturating_add(walk(inner, depth + 1, path));
            }
        }
        sum
    }
    walk(doc, 1, 0)
}

/// Pre-serialized `QMS` v2 compact byte template for a fresh `MergePolicy::Field` insert
/// (`prior == None`) built off-lock before acquiring the storage writer gate (ADR-299).
///
/// Every byte except the 10-byte HLC slices at `hlc_offsets` is invariant of the minted HLC.
/// Calling [`Self::stamp_into`] patches those slices in place and hashes the body with zero
/// allocations, yielding bytes and hash bit-for-bit identical to
/// [`MergeState::encode_fresh_insert_compact`].
#[derive(Clone, Debug)]
pub struct PreparedFreshTemplate {
    writer: WriterId,
    bytes: Vec<u8>,
    hlc_offsets: Vec<u32>,
}

impl PreparedFreshTemplate {
    /// The writer identity baked into section 1 of this template.
    pub const fn writer(&self) -> WriterId {
        self.writer
    }

    /// Patch every HLC slot in place with `hlc` and compute the canonical `loss_free_hash`.
    pub fn stamp_into(mut self, hlc: Hlc) -> (Vec<u8>, [u8; 16]) {
        let hlc_bytes = hlc.to_bytes();
        for offset in self.hlc_offsets {
            let at = offset as usize;
            self.bytes[at..at + 10].copy_from_slice(&hlc_bytes);
        }
        let hash = hash128(&self.bytes[4..]);
        (self.bytes, hash)
    }
}

impl PreparedFreshInsert<'_> {
    /// The bytes of a state with no cell: the header, the table of one writer and the one of one life, the life, the
    /// version vector and a count of 0 for each of the other sections.
    const FIXED: usize =
        4 + (1 + 16 + size_of::<Epoch>()) + (1 + 10 + 1) + 5 + 2 + 2 + (1 + 1 + 10) + 2;

    /// The bytes that the paths of all cells encode to, once: [`paths_len`] of the document.
    fn paths_len(&self) -> usize {
        self.cells.iter().fold(0, |sum: usize, cell| {
            let names = &self.seg_pool[cell.seg_start..cell.seg_start + cell.seg_len];
            let path: usize = names.iter().map(|name| name_len(name)).sum();
            sum.saturating_add(varint_len(cell.seg_len) + path)
        })
    }

    /// At least what [`Self::encoded_len`] is, from the paths and the number of the cells alone. `body` is the length of
    /// the document's own encoding.
    ///
    /// A cell takes its path three times and at most 46 bytes beside it and its value. A value takes at most what its
    /// element does in the document, whose name is then empty; only a regular expression of over 32 KiB takes a few
    /// bytes more, for two lengths where the document has two ends.
    pub fn encoded_len_at_most(&self, body: usize) -> usize {
        self.paths_len()
            .saturating_mul(3)
            .saturating_add(self.cells.len() * 46)
            .saturating_add(body + body / 1024)
            .saturating_add(Self::FIXED + 3 * 10)
    }

    /// The bytes that [`Self::encode_compact`] gives, counted and not written: for a document whose names repeat they can
    /// be many times what the process holds.
    pub fn encoded_len(&self) -> usize {
        // The values are the document's own, so the scratch is never larger than the largest of them.
        let mut scratch = W::after(Vec::new());
        let mut cells = 0;
        for cell in &self.cells {
            // Section 6: the life, the flags, the value, and the empty `seen` of what is no number.
            cells += 2 + usize::from(!bson_is_numeric(cell.bson));
            match cell.bson {
                None => cells += 1,
                Some(b) => {
                    write_bson_value(&mut scratch, b);
                    cells += scratch.out.len();
                    scratch.out.clear();
                }
            }
            // Section 10: the life, floor, count, writer, stamp and position of the first, then the flags, stamp and
            // position of the last.
            cells += 4 + 10 + 1 + 1 + 10 + 1 + 2 * varint_len(cell.pos as usize);
        }
        // The count of the cells is in sections 3, 6 and 10; `FIXED` holds one byte of each.
        let counts = 3 * (varint_len(self.cells.len()) - 1);
        Self::FIXED + counts + self.paths_len().saturating_mul(3).saturating_add(cells)
    }

    /// Refuse a document of `body` bytes that could not be sent with this state as one, if it is over
    /// [`crate::limits::MAX_SENT_BYTES`] with it. The paths say yes for nearly every one; only near the limit is the state
    /// counted, and it is never built.
    pub fn check_sent(&self, body: usize) -> crate::Result<()> {
        if crate::limits::check_sent(self.encoded_len_at_most(body), body).is_err() {
            crate::limits::check_sent(self.encoded_len(), body)?;
        }
        Ok(())
    }

    fn write_compact_bytes(
        &self,
        writer: WriterId,
        hlc: Hlc,
        mut hlc_offsets: Option<&mut Vec<u32>>,
    ) -> Vec<u8> {
        let mut w = W::after(Vec::with_capacity(64 + self.cells.len() * 48));
        let hlc_bytes = hlc.to_bytes();
        let mut push_hlc = |w: &mut W| {
            if let Some(offsets) = hlc_offsets.as_deref_mut() {
                offsets.push(u32::try_from(w.out.len()).expect("compact state fits in u32"));
            }
            w.out.extend_from_slice(&hlc_bytes);
        };

        // Header: MAGIC || VERSION (2: no loss records)
        w.out.extend_from_slice(&MAGIC);
        w.u8(VERSION);

        // Section 1: writer table (1 writer at index 0)
        w.u8(1);
        w.out.extend_from_slice(&writer.node.to_bytes());
        w.out.extend_from_slice(&writer.epoch.0);

        // Section 2: life table (1 life at index 0: hlc || writer 0)
        w.u8(1);
        push_hlc(&mut w);
        w.u8(0);

        // Section 3: lives (1 insert life: life=0, seen=0, DFS cell paths, kind=Insert(0))
        w.u8(1);
        w.u8(0);
        w.u8(0);
        w.len(self.cells.len());
        for cell in &self.cells {
            w.path_segs(&self.seg_pool[cell.seg_start..cell.seg_start + cell.seg_len]);
        }
        w.u8(0);

        // Section 4: dead (0)
        w.u8(0);
        // Section 5: deletes (0)
        w.u8(0);

        // Section 6: regs (sorted by canonical Path order)
        w.len(self.sorted.len());
        for &idx in &self.sorted {
            let cell = &self.cells[idx];
            w.u8(0); // life index 0
            w.path_segs(&self.seg_pool[cell.seg_start..cell.seg_start + cell.seg_len]);
            let numeric = bson_is_numeric(cell.bson);
            // FLAG_STAMP_IS_LIFE, plus FLAG_GEN_OWN when non-numeric (generation with empty obs).
            w.u8(if numeric { FLAG_STAMP_IS_LIFE } else { FLAG_STAMP_IS_LIFE | FLAG_GEN_OWN });
            match cell.bson {
                None => w.u8(5), // Value::Map
                Some(b) => write_bson_value(&mut w, b),
            }
            if !numeric {
                w.u8(0); // g.seen count = 0
            }
        }

        // Section 7: slots (0)
        w.u8(0);

        // Section 8: version vector (1 entry: writer 0 -> hlc)
        w.u8(1);
        w.u8(0);
        push_hlc(&mut w);

        // Section 9: losses (0)
        w.u8(0);

        // Section 10: order state (sorted by canonical Path order, matching regs)
        w.len(self.sorted.len());
        for &idx in &self.sorted {
            let cell = &self.cells[idx];
            w.u8(0); // life index 0
            w.path_segs(&self.seg_pool[cell.seg_start..cell.seg_start + cell.seg_len]);
            w.u8(0); // floor = None
            w.u8(1); // firsts count = 1
            w.u8(0); // writer index 0
            push_hlc(&mut w);
            w.u8(0); // cand stamp writer 0
            w.varint(u128::from(cell.pos));
            w.u8(1); // flags: last present (bit 0), lvl absent (bit 1)
            push_hlc(&mut w);
            w.u8(0); // last stamp writer 0
            w.varint(u128::from(cell.pos));
        }

        w.out
    }

    /// Build a reusable [`PreparedFreshTemplate`] for `writer` with placeholder HLC slots.
    pub fn build_template(&self, writer: WriterId) -> PreparedFreshTemplate {
        let mut hlc_offsets = Vec::with_capacity(2 + self.sorted.len() * 2);
        let bytes = self.write_compact_bytes(writer, Hlc::ZERO, Some(&mut hlc_offsets));
        PreparedFreshTemplate { writer, bytes, hlc_offsets }
    }

    /// Emit canonical `QMS` v2 compact bytes and their `loss_free_hash` (`hash128` of the body)
    /// for a fresh insert by `writer` at `hlc` (`prior == None`).
    pub fn encode_compact(&self, writer: WriterId, hlc: Hlc) -> (Vec<u8>, [u8; 16]) {
        let out = self.write_compact_bytes(writer, hlc, None);
        let hash = hash128(&out[4..]);
        (out, hash)
    }
}

fn unsupported_bson(b: &bson::Bson) -> Option<&'static str> {
    match b {
        bson::Bson::JavaScriptCode(_) => Some("javascript"),
        bson::Bson::JavaScriptCodeWithScope(_) => Some("javascriptWithScope"),
        bson::Bson::Symbol(_) => Some("symbol"),
        bson::Bson::DbPointer(_) => Some("dbPointer"),
        bson::Bson::MinKey => Some("minKey"),
        bson::Bson::MaxKey => Some("maxKey"),
        bson::Bson::Undefined => Some("undefined"),
        _ => None,
    }
}

fn bson_is_numeric(b: Option<&bson::Bson>) -> bool {
    matches!(b, Some(bson::Bson::Int32(_) | bson::Bson::Int64(_) | bson::Bson::Decimal128(_)))
}

fn check_bson_element(b: &bson::Bson, depth: usize) -> Result<(), InvalidValue> {
    if let Some(name) = unsupported_bson(b) {
        return Err(InvalidValue::UnsupportedType(name));
    }
    match b {
        bson::Bson::Array(items) => {
            if depth >= MAX_VALUE_DEPTH {
                return Err(InvalidValue::TooDeep);
            }
            for x in items {
                check_bson_element(x, depth + 1)?;
            }
            Ok(())
        }
        bson::Bson::Document(d) => {
            if depth >= MAX_VALUE_DEPTH {
                return Err(InvalidValue::TooDeep);
            }
            for (_, x) in d {
                check_bson_element(x, depth + 1)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn walk_fresh_doc<'a>(
    doc: &'a bson::Document,
    prefix: &mut Vec<&'a str>,
    seg_pool: &mut Vec<&'a str>,
    cells: &mut Vec<FreshCell<'a>>,
) -> Result<(), InvalidValue> {
    for (pos, (name, value)) in doc.iter().enumerate() {
        if name.contains('\0') {
            return Err(InvalidValue::BadFieldName);
        }
        if let Some(ty) = unsupported_bson(value) {
            return Err(InvalidValue::UnsupportedType(ty));
        }
        prefix.push(name.as_str());
        let seg_start = seg_pool.len();
        seg_pool.extend_from_slice(prefix);
        let seg_len = prefix.len();
        match value {
            bson::Bson::Document(sub) => {
                if seg_len >= MAX_VALUE_DEPTH {
                    return Err(InvalidValue::TooDeep);
                }
                cells.push(FreshCell { seg_start, seg_len, pos: pos as u64, bson: None });
                walk_fresh_doc(sub, prefix, seg_pool, cells)?;
            }
            bson::Bson::Array(_) => {
                check_bson_element(value, seg_len)?;
                cells.push(FreshCell { seg_start, seg_len, pos: pos as u64, bson: Some(value) });
            }
            _ => {
                cells.push(FreshCell { seg_start, seg_len, pos: pos as u64, bson: Some(value) });
            }
        }
        prefix.pop();
    }
    Ok(())
}

fn write_bson_value(w: &mut W, b: &bson::Bson) {
    match b {
        bson::Bson::Null => w.u8(15),
        bson::Bson::Int64(i) => {
            w.u8(1);
            w.i64(*i);
        }
        bson::Bson::Double(d) => {
            w.u8(2);
            w.out.extend_from_slice(&d.to_bits().to_be_bytes());
        }
        bson::Bson::String(s) => {
            w.u8(3);
            w.str(s);
        }
        bson::Bson::Array(items) => {
            w.u8(4);
            w.len(items.len());
            for x in items {
                write_bson_value(w, x);
            }
        }
        bson::Bson::Document(d) => {
            w.u8(16);
            w.len(d.len());
            for (name, x) in d {
                w.str(name);
                write_bson_value(w, x);
            }
        }
        bson::Bson::Int32(i) => {
            w.u8(7);
            w.out.extend_from_slice(&i.to_be_bytes());
        }
        bson::Bson::Decimal128(d) => {
            w.u8(8);
            w.out.extend_from_slice(&d.bytes());
        }
        bson::Bson::Boolean(v) => {
            w.u8(9);
            w.u8(u8::from(*v));
        }
        bson::Bson::DateTime(d) => {
            w.u8(10);
            w.i64(d.timestamp_millis());
        }
        bson::Bson::ObjectId(o) => {
            w.u8(11);
            w.out.extend_from_slice(&o.bytes());
        }
        bson::Bson::Binary(bin) => {
            w.u8(12);
            w.u8(u8::from(bin.subtype));
            w.len(bin.bytes.len());
            w.out.extend_from_slice(&bin.bytes);
        }
        bson::Bson::Timestamp(t) => {
            w.u8(13);
            w.out.extend_from_slice(&t.time.to_be_bytes());
            w.out.extend_from_slice(&t.increment.to_be_bytes());
        }
        bson::Bson::RegularExpression(r) => {
            w.u8(14);
            w.str(r.pattern.as_str());
            w.str(r.options.as_str());
        }
        _ => unreachable!("unsupported BSON types were rejected during preparation"),
    }
}

#[cfg(test)]
mod fresh_insert_tests {
    use bson::{Bson, Document, doc, oid::ObjectId};

    use super::*;
    use crate::merge_state::bridge::document_to_fields;
    use crate::merge_state::{JoinOptions, Writer};

    fn wid(n: u8, epoch: u64) -> WriterId {
        WriterId { node: NodeId::from_bytes([n; 16]), epoch: Epoch::from_u64(epoch) }
    }

    fn assert_matches_writer(writer: WriterId, hlc: Hlc, doc: &Document) {
        let fields = document_to_fields(doc).expect("valid fields");
        let mut w = Writer::new(writer, JoinOptions::default());
        let st = MStamp { hlc, writer };
        w.insert_stamped(&fields, &mut || st)
            .expect("stamp accepted")
            .expect("fresh insert succeeds");
        let expected_bytes = w.state.encode_compact();
        let expected_hash = w.state.loss_free_hash();

        let (fast_bytes, fast_hash) =
            MergeState::encode_fresh_insert_compact(writer, hlc, doc).expect("fast encode");

        assert_eq!(fast_bytes, expected_bytes, "compact bytes mismatch for {doc:?}");
        let prepared = MergeState::prepare_fresh_insert(doc).expect("prepared");
        assert_eq!(prepared.encoded_len(), fast_bytes.len(), "counted for {doc:?}");
        let body = bson::serialize_to_vec(doc).unwrap().len();
        let at_most = prepared.encoded_len_at_most(body);
        assert!(at_most >= fast_bytes.len(), "{at_most} of {} for {doc:?}", fast_bytes.len());
        assert_eq!(paths_len(doc), prepared.paths_len(), "the paths of {doc:?}");
        assert_eq!(fast_hash, expected_hash, "loss_free_hash mismatch for {doc:?}");
        assert_eq!(
            MergeState::loss_free_hash_of(&fast_bytes).unwrap(),
            fast_hash,
            "loss_free_hash_of mismatch"
        );
        let decoded = MergeState::decode_compact(&fast_bytes).expect("canonical decode");
        assert_eq!(decoded, w.state, "decoded MergeState mismatch for {doc:?}");
    }

    /// Storage keeps the hash of this and not the bytes (ADR-308), and builds the bytes again from the document, for as
    /// long as the row lies there. **A change of either value here is a change of the stored form**: it needs a new record
    /// version in `kimmy_storage::codec`, and the old one keeps this function.
    #[test]
    fn a_fresh_insert_of_a_document_gives_the_same_state_for_good() {
        let writer = WriterId {
            node: NodeId::from_bytes([0xa1; 16]),
            epoch: super::super::types::Epoch(std::array::from_fn(|i| i as u8)),
        };
        let hlc = Hlc::new(1_798_000_000_123, 7);
        let doc = doc! {
            "_id": bson::oid::ObjectId::from_bytes([7; 12]),
            "null": Bson::Null,
            "i32": -7i32,
            "i64": 1i64 << 42,
            "dbl": -0.0f64,
            "nan": f64::from_bits(0x7ff8_0000_0000_0001),
            "dec": Bson::Decimal128("1.50".parse().unwrap()),
            "s": "caf\u{e9} \u{1f980}",
            "b": true,
            "d": bson::DateTime::from_millis(-5),
            "bin": Bson::Binary(bson::Binary {
                subtype: bson::spec::BinarySubtype::Uuid,
                bytes: vec![1; 16],
            }),
            "ts": Bson::Timestamp(bson::Timestamp { time: 9, increment: 2 }),
            "re": Bson::RegularExpression(bson::Regex {
                pattern: "^foo".try_into().unwrap(),
                options: "i".try_into().unwrap(),
            }),
            "empty": {},
            "sub": { "z": 1, "a": { "deep": [1, [2i64, { "k": Bson::Null }], {}] } },
            "": "no name",
            "a.b": "a dot",
        };
        let body = bson::serialize_to_vec(&doc).unwrap();
        let doc: bson::Document = bson::deserialize_from_slice(&body).unwrap();
        let (bytes, hash) = MergeState::encode_fresh_insert_compact(writer, hlc, &doc).unwrap();
        let hex = |bytes: &[u8]| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
        assert_eq!(hex(&hash), "8047ed6bb079db439504756e50f847a0");
        assert_eq!((hex(&bytes[..4]), bytes.len()), ("514d5302".into(), 1190));
        assert!(MergeState::may_be_a_fresh_insert(&bytes, &writer, hlc));
        for (writer, hlc) in [
            (WriterId { node: NodeId::from_bytes([1; 16]), ..writer }, hlc),
            (writer, Hlc::new(1_798_000_000_123, 8)),
        ] {
            assert!(!MergeState::may_be_a_fresh_insert(&bytes, &writer, hlc));
        }
        // Bytes that end before the life's stamp does are a no, and nothing after it is looked at.
        let looked_at = MAGIC.len() + 2 + 16 + writer.epoch.0.len() + 1 + hlc.to_bytes().len();
        for n in 0..bytes.len() {
            let yes = MergeState::may_be_a_fresh_insert(&bytes[..n], &writer, hlc);
            assert_eq!(yes, n >= looked_at, "{n} bytes");
        }
    }

    #[test]
    fn fresh_insert_fast_path_matches_writer_across_all_bson_types_and_shapes() {
        let w = wid(7, 42);
        let hlc = Hlc::new(1_700_000_000_123, 9);

        let docs = vec![
            // Empty document
            doc! {},
            // Single _id only
            doc! { "_id": ObjectId::from_bytes([1; 12]) },
            // Out-of-order keys (z before a before _)
            doc! { "_id": 1i32, "z": "last", "m": 2i64, "a": true, "_": Bson::Null },
            // Every supported BSON type including NaN, -0.0, Decimal128, Binary subtypes, Regex, Timestamp, Date
            doc! {
                "_id": "all-types",
                "null": Bson::Null,
                "i32": -42i32,
                "i64": 1i64 << 50,
                "neg_zero": -0.0f64,
                "nan": f64::NAN,
                "inf": f64::INFINITY,
                "dec": Bson::Decimal128(bson::Decimal128::from_bytes([0x30; 16])),
                "str": "hello 世界 🚀",
                "bool_t": true,
                "bool_f": false,
                "date": Bson::DateTime(bson::DateTime::from_millis(-12345)),
                "oid": ObjectId::from_bytes([0xab; 12]),
                "bin": Bson::Binary(bson::Binary {
                    subtype: bson::spec::BinarySubtype::UserDefined(0x90),
                    bytes: vec![0, 1, 2, 255],
                }),
                "ts": Bson::Timestamp(bson::Timestamp { time: 100, increment: 7 }),
                "re": Bson::RegularExpression(bson::Regex {
                    pattern: "a.*b".try_into().unwrap(),
                    options: "im".try_into().unwrap(),
                }),
                "empty_arr": [],
                "empty_doc": {},
            },
            // Deeply nested documents, empty subdocs, out-of-order sibling keys
            doc! {
                "_id": 2i64,
                "b": {
                    "z": { "inner": 1, "empty": {} },
                    "a": { "d": "x", "c": [1, 2, { "z": 1, "a": 2 }] },
                },
                "a": { "k": "v" },
            },
            // Arrays with nested arrays and documents in non-sorted key order
            doc! {
                "_id": 3,
                "arr": [
                    1,
                    "two",
                    Bson::Null,
                    [true, false, [3.5, { "z": [1, {}], "a": "first" }]],
                    { "y": 1, "x": { "nested_in_arr": [1, 2] } },
                ],
            },
            // Special keys: dots, dollar-prefixed, empty key, unicode, prefix collisions
            doc! {
                "_id": "special-keys",
                "a.b": 1,
                "a": { "b": 2, "b.c": 3 },
                "$meta": "dollar",
                "": "empty-key",
                "日本語": { "é": "accent", "🚀": 99i32 },
                "prefix": { "x": 1 },
                "prefix_longer": 2,
            },
        ];

        for d in &docs {
            assert_matches_writer(w, hlc, d);
        }
    }

    /// Each count and position that takes more than one byte, and names that do.
    #[test]
    fn the_length_of_a_fresh_state_is_counted_as_it_is_written() {
        let numbers = |n: usize| (0..n).map(|i| (format!("k{i}"), Bson::from(1i64))).collect();
        let long = |n: usize| "n".repeat(n);
        for cells in [0, 1, 126, 127, 128, 129, 16_383, 16_384] {
            let inner: Document = numbers(cells);
            assert_matches_writer(wid(2, 3), Hlc::new(77, 1), &doc! { "_id": 1, long(300): inner });
        }
        for name in [0, 1, 127, 128, 16_383, 16_384] {
            let inner =
                doc! { long(name): { long(name): "v" }, "x": { long(name): [1i64, { "": 1i64 }] } };
            assert_matches_writer(wid(2, 3), Hlc::new(77, 1), &inner);
        }
        assert_eq!(
            [0, 1, 127, 128, 16_383, 16_384, usize::MAX].map(varint_len),
            [1, 1, 1, 2, 2, 3, 10]
        );
    }

    /// What the first pass counts is what the second writes: the cut of a loss record goes by the count, and so does the
    /// room for a state. Each kind of value, under one name and under several.
    #[test]
    fn the_first_pass_counts_what_the_second_writes() {
        use crate::merge_state::tests;
        let kinds = doc! {
            "null": Bson::Null, "i32": -7i32, "i64": 1i64 << 42, "dbl": -0.5f64, "s": "caf\u{e9}".repeat(90), "b": true,
            "dec": Bson::Decimal128("1.50".parse().unwrap()),
            "date": bson::DateTime::from_millis(-5),
            "id": ObjectId::from_bytes([7; 12]),
            "bin": bson::Binary { subtype: bson::spec::BinarySubtype::Uuid, bytes: vec![1; 16] },
            "ts": bson::Timestamp { time: 9, increment: 2 },
            "re": bson::Regex { pattern: "^foo".try_into().unwrap(), options: "i".try_into().unwrap() },
            "map": {},
            "array": [1, [2i64, { "name in an array": Bson::Null, "b": [] }], {}],
        };
        let doc = doc! { "one": 1, "a name": { "and one under it": kinds.clone() }, "last": kinds };
        let mut state = Writer::new(wid(7, 42), JoinOptions::default());
        let stamp = MStamp { hlc: Hlc::new(77, 1), writer: wid(7, 42) };
        state.insert_stamped(&document_to_fields(&doc).unwrap(), &mut || stamp).unwrap().unwrap();
        let mut state = state.state;
        let names = |of: &[&str]| Path::new(of.iter().copied()).unwrap();
        let fields =
            [names(&["one"]), names(&["two", "names"]), names(&["", "x", &"n".repeat(300)])];
        let mut lost: Vec<LossValue> = vec![
            LossValue::Fields(fields[..1].to_vec()),
            LossValue::Fields(fields.to_vec()),
            LossValue::CutFields(fields.to_vec()),
            LossValue::Total(Num::Int32(-70_000)),
            LossValue::Total(Num::Int64(1 << 42)),
            LossValue::Total(Num::Decimal128([3; 16])),
        ];
        for register in state.regs.values() {
            lost.push(LossValue::Value(register.value.clone()));
            lost.push(LossValue::CutValue(register.value.clone()));
        }
        for (i, value) in lost.into_iter().enumerate() {
            let mut written = W::after(Vec::new());
            written.loss_value(&value);
            assert_eq!(loss_value_len(&value), written.out.len(), "{value:?}");
            let stamp = MStamp { hlc: Hlc::new(i as u64, 0), ..stamp };
            let key = LossKey::field(LossKind::Clash, fields[i % fields.len()].clone(), stamp);
            state.losses.insert(key, value);
        }
        // The others have counters, deletes, dead lives and what several writers did.
        for state in [
            state,
            tests::golden_170(),
            tests::golden_mixed(),
            tests::golden_delete(),
            tests::golden_obs(),
            tests::golden_typed(),
        ] {
            let mut scan = W::scanning();
            state.write_sections(&mut scan, true);
            assert!(scan.out.is_empty(), "the first pass writes nothing");
            let (writers, lives) = (scan.seen_writers.len(), scan.seen_lives.len());
            assert!(writers < 128 && lives < 128, "an index takes one byte");
            let tables = 2 + writers * WriterId::LEN + lives * (Hlc::ZERO.to_bytes().len() + 1);
            assert_eq!(scan.counted + scan.indexes, state.compact_bytes().len() - tables);
        }
    }

    #[test]
    fn fresh_insert_fast_path_matches_depth_limit_and_refusals() {
        let w = wid(1, 0);
        let hlc = Hlc::new(100, 0);

        // Exactly 100 segments deep with a scalar leaf is accepted.
        let mut at_100 = doc! { "k100": 1i32 };
        for i in (1..100).rev() {
            let mut outer = Document::new();
            outer.insert(format!("k{i}"), at_100);
            at_100 = outer;
        }
        assert_matches_writer(w, hlc, &at_100);

        // 100 segments deep with a document (even empty) is TooDeep.
        let mut doc_at_100 = doc! { "k100": {} };
        for i in (1..100).rev() {
            let mut outer = Document::new();
            outer.insert(format!("k{i}"), doc_at_100);
            doc_at_100 = outer;
        }
        assert_eq!(
            MergeState::encode_fresh_insert_compact(w, hlc, &doc_at_100),
            Err(InvalidValue::TooDeep)
        );

        // 100 segments deep with an array is TooDeep.
        let mut arr_at_100 = doc! { "k100": [1] };
        for i in (1..100).rev() {
            let mut outer = Document::new();
            outer.insert(format!("k{i}"), arr_at_100);
            arr_at_100 = outer;
        }
        assert_eq!(
            MergeState::encode_fresh_insert_compact(w, hlc, &arr_at_100),
            Err(InvalidValue::TooDeep)
        );

        // Unsupported BSON types refused at top level, in subdoc, and in array.
        assert_eq!(
            MergeState::encode_fresh_insert_compact(w, hlc, &doc! { "x": Bson::MinKey }),
            Err(InvalidValue::UnsupportedType("minKey"))
        );
        assert_eq!(
            MergeState::encode_fresh_insert_compact(
                w,
                hlc,
                &doc! { "a": { "b": [Bson::Undefined] } }
            ),
            Err(InvalidValue::UnsupportedType("undefined"))
        );

        // NUL byte in field name refused.
        let mut nul_doc = Document::new();
        nul_doc.insert("a\0b", 1);
        assert_eq!(
            MergeState::encode_fresh_insert_compact(w, hlc, &nul_doc),
            Err(InvalidValue::BadFieldName)
        );
    }

    #[test]
    fn fresh_insert_fast_path_differential_random_documents() {
        let w = wid(3, 9);
        let hlc = Hlc::new(500_000, 3);
        let mut seed: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut next = || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            seed
        };

        let keys = ["_id", "z", "a", "m", "a.b", "$x", "", "é", "k1", "k2", "k10", "b"];
        fn rand_val(next: &mut impl FnMut() -> u64, keys: &[&str], depth: usize) -> Bson {
            let kind = (next() >> 32) % if depth >= 3 { 11 } else { 13 };
            match kind {
                0 => Bson::Null,
                1 => Bson::Int32((next() >> 16) as i32),
                2 => Bson::Int64(next() as i64),
                3 => Bson::Double(f64::from_bits(next())),
                4 => Bson::Boolean(next() & 1 == 1),
                5 => Bson::String(format!("s{}", next() % 10_000)),
                6 => Bson::DateTime(bson::DateTime::from_millis((next() as i64) % 1_000_000)),
                7 => Bson::ObjectId(ObjectId::from_bytes(
                    (next() as u128).to_le_bytes()[..12].try_into().unwrap(),
                )),
                8 => Bson::Decimal128(bson::Decimal128::from_bytes((next() as u128).to_le_bytes())),
                9 => Bson::Binary(bson::Binary {
                    subtype: bson::spec::BinarySubtype::from((next() & 0xff) as u8),
                    bytes: vec![(next() & 0xff) as u8; ((next() >> 8) % 5) as usize],
                }),
                10 => Bson::Timestamp(bson::Timestamp {
                    time: (next() >> 32) as u32,
                    increment: next() as u32,
                }),
                11 => {
                    let n = ((next() >> 16) % 4) as usize;
                    let mut items = Vec::with_capacity(n);
                    for _ in 0..n {
                        items.push(rand_val(next, keys, depth + 1));
                    }
                    Bson::Array(items)
                }
                _ => {
                    let n = ((next() >> 16) % 4) as usize;
                    let mut d = Document::new();
                    for _ in 0..n {
                        let k = keys[((next() >> 20) as usize) % keys.len()];
                        d.insert(k, rand_val(next, keys, depth + 1));
                    }
                    Bson::Document(d)
                }
            }
        }

        for i in 0..200 {
            let mut d = Document::new();
            d.insert("_id", i as i64);
            let n = ((next() >> 16) % 8) as usize;
            for _ in 0..n {
                let k = keys[((next() >> 20) as usize) % keys.len()];
                if k != "_id" {
                    d.insert(k, rand_val(&mut next, &keys, 1));
                }
            }
            assert_matches_writer(w, hlc, &d);
            let tmpl = MergeState::prepare_fresh_template(w, &d).expect("template");
            assert_eq!(tmpl.writer(), w);
            let (t_bytes, t_hash) = tmpl.stamp_into(hlc);
            let (e_bytes, e_hash) =
                MergeState::encode_fresh_insert_compact(w, hlc, &d).expect("direct");
            assert_eq!(t_bytes, e_bytes, "template bytes must match direct encode");
            assert_eq!(t_hash, e_hash, "template hash must match direct encode");
        }
    }

    #[test]
    fn prepared_fresh_template_matches_direct_across_all_types_and_writers() {
        let writers = [wid(1, 0), wid(2, 7), wid(255, 999_999)];
        let hlcs =
            [Hlc::new(1, 0), Hlc::new(1_700_000_000_000, 42), Hlc::new(u64::MAX - 1, u16::MAX)];
        let docs = vec![
            doc! {},
            doc! { "_id": "empty-neighbors" },
            doc! {
                "_id": ObjectId::from_bytes([7; 12]),
                "i32": 42i32,
                "i64": -9_000_000_000i64,
                "f64": 3.25f64,
                "neg_zero": -0.0f64,
                "bool_t": true,
                "bool_f": false,
                "null": Bson::Null,
                "str": "hello café",
                "date": bson::DateTime::from_millis(1_700_000_123_456),
                "dec": bson::Decimal128::from_bytes([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]),
                "bin": bson::Binary { subtype: bson::spec::BinarySubtype::Generic, bytes: vec![0xde, 0xad, 0xbe, 0xef] },
                "ts": bson::Timestamp { time: 123, increment: 456 },
                "re": bson::Regex {
                    pattern: "^foo.*$".try_into().unwrap(),
                    options: "im".try_into().unwrap(),
                },
                "arr": [1i32, "two", { "nested_in_arr": [true, Bson::Null, 99i64] }],
                "nested": {
                    "empty_map": {},
                    "deep": { "z": 1i64, "a": "first", "m": [10i32, 20i32] },
                },
            },
        ];
        for w in writers {
            for d in &docs {
                let tmpl = MergeState::prepare_fresh_template(w, d).expect("template");
                assert_eq!(tmpl.writer(), w);
                for hlc in hlcs {
                    let (t_bytes, t_hash) = tmpl.clone().stamp_into(hlc);
                    let (e_bytes, e_hash) =
                        MergeState::encode_fresh_insert_compact(w, hlc, d).expect("direct");
                    assert_eq!(t_bytes, e_bytes, "writer={w:?} hlc={hlc:?}");
                    assert_eq!(t_hash, e_hash, "writer={w:?} hlc={hlc:?}");
                }
            }
        }
    }
}
