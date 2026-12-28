//! redb table definitions.
//!
//! Keys are raw bytes or tuples of them, because ordering is decided by
//! [`kimmy_core::keyenc`] rather than by redb's type system. redb compares
//! `&[u8]` lexicographically and tuples component-wise, which is exactly the
//! behaviour the encoder is built to exploit.

use redb::TableDefinition;

/// Singleton engine state: node id, format version, collection id counter.
pub const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");

/// `db_name -> DatabaseMeta` (JSON).
pub const DATABASES: TableDefinition<&str, &[u8]> = TableDefinition::new("databases");

/// `(db_name, collection_name) -> CollectionMeta` (JSON).
pub const COLLECTIONS: TableDefinition<(&str, &str), &[u8]> = TableDefinition::new("collections");

/// `(collection_id, encoded _id) -> DocRecord`.
///
/// The collection id leads the key so that a whole collection is one
/// contiguous range, making scans and drops a single range operation.
pub const DOCS: TableDefinition<(u64, &[u8]), &[u8]> = TableDefinition::new("docs");

/// The missing-through vector of a `field` document (`missing.rs`): `(collection id, document key)` to the records
/// `origin (34 bytes) || stamp (10 bytes)`, the newest stamp per writer of a write to the document that this member
/// no longer holds as an entry. Raised in the transaction that removes an entry (retention) and in the one that
/// installs a state as state (a page document, a carried delete); removed with the tombstone retention collects and
/// with the collection the drop purger removes. Node-local, outside the replicated state, and carried by a backup:
/// the rewind's refusal of a document whose missing range may reach the target reads it.
pub const MISSING_THROUGH: TableDefinition<(u64, &[u8]), &[u8]> =
    TableDefinition::new("missing_through");

/// The loss records parked for a `field` document that has no life or delete to hold them (`loss_pending.rs`):
/// `(collection id, document key, the loss entry's oplog key)` to `expires_ms (8 bytes) || the record's body`
/// ([`kimmy_core::merge_state::MergeState::encode_loss_record`]). Written, with the entry's relay, in the
/// transaction that receives a loss entry for a missing or bare row; folded into the state by the next write
/// that gives the document a row; deleted by that fold or by expiry (the emission window), by a rewind of the
/// entries it was parked from, and with a dropped collection. Node-local, outside the replicated state and the
/// digest, and **not** carried by a backup: the entries are, and `Engine::open` parks again what a restore lost.
pub const LOSS_PENDING: TableDefinition<ParkedKey<'static>, &[u8]> =
    TableDefinition::new("loss_pending");

/// The key of [`LOSS_PENDING`]: collection id, document key, the loss entry's oplog key.
pub type ParkedKey<'a> = (u64, &'a [u8], &'a [u8]);

/// `collection id -> live records under that id in DOCS` (ADR-174).
///
/// Kept, not derived on read: moved in the transaction of every write to
/// [`DOCS`], through `live_count::put_record` and `live_count::remove_record`,
/// so the divergence check reads a count instead of walking a collection. A
/// collection with no live records has no row. Node-local and absent from a
/// backup; `Engine::open` rebuilds it when [`LIVE_COUNTS_THROUGH`] says it may
/// be stale.
///
/// Written **once per transaction**, not once per write in it: the writes
/// gather their moves on the transaction and `WriteTxn::commit` writes the
/// rows that moved, in the same commit as the records.
pub const LIVE_COUNTS: TableDefinition<u64, u64> = TableDefinition::new("live_counts");

/// `"arrival" -> where the live counts are kept through`: the arrival index's
/// next position and the oplog's newest key, as they stood after the last
/// write that kept [`LIVE_COUNTS`] (`live_count::mark_of`).
///
/// Written once by any transaction that appended to the oplog, at its commit,
/// by a build that keeps the counts — and carried forward by a rewind and by
/// retention, which remove rows without appending. Every document write
/// appends, so a mark that no longer matches means a build that does not keep
/// the counts wrote since, and a missing one means no build that does has
/// written here. Two values, because either alone can return to a value it
/// held: see the mark's own note.
pub const LIVE_COUNTS_THROUGH: TableDefinition<&str, &[u8]> =
    TableDefinition::new("live_counts_through");

/// `collection id -> the collection's cut-digest row` (B3, half 1): the XOR of
/// `xxh3_128(key || stamp)` over its live records, and the highest record stamp
/// per origin (`maxw`) and the highest bare-tombstone stamp per origin
/// (`bare_max`). See [`crate::live_digest`].
///
/// Kept beside [`LIVE_COUNTS`], through the same chokepoint and in the same
/// transaction as every write to [`DOCS`]. Node-local and absent from a backup;
/// `Engine::open` rebuilds it, in the same walk as the counts, when
/// [`LIVE_DIGESTS_THROUGH`] says it may be stale.
pub const LIVE_DIGESTS: TableDefinition<u64, &[u8]> = TableDefinition::new("live_digests");

/// The digest rows' own mark and the open walk's cursor (B3 design 2.1, 5).
///
/// `"arrival" -> [digest format] || where the digests are kept through`, the
/// same bytes as [`LIVE_COUNTS_THROUGH`] holds under the same key, behind a
/// format number: a build that changes what is hashed moves the mark. Its own,
/// because a shared mark would let a build that keeps the counts and not the
/// digests (0.47.2) keep it current. `"walk" -> the open walk's cursor`,
/// kept here because this table, like [`LIVE_DIGESTS`], is derived and absent
/// from a backup: a cursor must never outlive the records it was taken over.
pub const LIVE_DIGESTS_THROUGH: TableDefinition<&str, &[u8]> =
    TableDefinition::new("live_digests_through");

/// `(collection_id, index_id, encoded key, encoded _id)`.
pub type IndexKey<'a> = (u64, u32, &'a [u8], &'a [u8]);

/// `(collection_id, index_id, encoded key, encoded _id) -> ()`.
///
/// The document id is part of the key rather than the value so that a
/// non-unique index can hold many documents under one value without a
/// multimap, and so that deleting one entry needs no read-modify-write.
pub const INDEX_ENTRIES: TableDefinition<IndexKey<'static>, ()> =
    TableDefinition::new("index_entries");

/// `(hlc || node || epoch) -> OplogEntry`.
///
/// A flat byte key rather than a tuple, because the 44-byte concatenation
/// already sorts in exactly the total write order. The value is the entry
/// without its stamp, which is the key (`codec::encode_oplog_entry`).
pub const OPLOG: TableDefinition<&[u8], &[u8]> = TableDefinition::new("oplog");

/// `arrival sequence -> (hlc || node || epoch)`.
///
/// The oplog is keyed by *origin* stamp, because that is what last-writer-wins
/// and anti-entropy compare. A replicated entry therefore lands at its original
/// position, which may be **behind** the local tail — and a change-stream
/// subscriber already past that point would never see it.
///
/// So streams follow this second ordering instead: a monotonic counter assigned
/// when an entry is appended *here*, which is by construction append-only no
/// matter where the entry came from. On a single node the two orderings agree
/// exactly, which is why single-node semantics are unchanged.
///
/// Both this and [`OPLOG_ARRIVAL_SEQ`] are **derived** from [`OPLOG`] — see
/// `Engine::rebuild_arrival_index`. Nothing is lost if they are discarded.
pub const OPLOG_ARRIVAL: TableDefinition<u64, &[u8]> = TableDefinition::new("oplog_arrival");

/// `(hlc || node || epoch) -> arrival sequence`. The reverse of [`OPLOG_ARRIVAL`].
///
/// Exists so that resuming a stream stays a point lookup. A resume token names
/// an entry by stamp — it is a public, opaque contract that predates this index
/// and clients hold them across upgrades — and finding where that entry sits in
/// arrival order would otherwise be a scan, since stamp order and arrival order
/// differ precisely when it matters.
pub const OPLOG_ARRIVAL_SEQ: TableDefinition<&[u8], u64> =
    TableDefinition::new("oplog_arrival_seq");

/// `collection id -> the Stamp of the drop that removed it`.
///
/// The collection equivalent of a document tombstone, and it exists for the
/// `scope id (8) || the drop's full stamp key (44) -> database length (u16 big-endian) || database || collection name`: the drops
/// this member has seen, one row for each (scope, stamp).
///
/// The scope is the id the drop was recorded under: the collection's own, or the database's (`database_drop_id`, with the name
/// `DATABASE_DROP_NAME`). The key holds the whole stamp, because two origins can drop at one `Hlc` and both are facts. The value
/// holds the database and the collection as the entry wrote them, so that a drop can be listed by database; a drop that reached this
/// member by an id and a stamp alone (a snapshot page's list) holds an empty value, and no row's value decides anything. **A drop
/// held ahead of its position is not a fact.** Written and read only by `crate::ended_marks`.
///
/// Collected under `tombstone_retention_secs`, by age, and not while its id has rows left to purge or entries in the oplog.
pub const DROP_FACTS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("drop_facts");

/// `collection id (8) -> flags (1) || the stamps the flags name, 44 bytes each, in the order register, database, parent, floor`:
/// what ended the id, **each cause under its own value**.
///
/// - `by_register`: the function over the name's register (`kimmy_core::register_function::fold`): for a stage or a recreation the
///   stamp it ends at, for the identity the stamp above which a write to it is late. Written only by the pass that settles a
///   touched name, **overwritten**, for every physical the register names, held or not, and under the id of each one's vector
///   shadow too, in the same transaction.
/// - `by_database`: the newest drop of the id's database that reached the id. Keeps the greater.
/// - `by_parent`: the drop of a collection, recorded under its vector shadow's id. Derived; never a drop of the shadow itself.
///   Keeps the greater.
/// - `by_floor`: the floor a snapshot page carried for a life that began above a drop, where the page's life stands and the member
///   holds the collection. Keeps the greater.
///
/// Written and read only by `crate::ended_marks`. A mark of `by_register` is never collected while the register names the physical;
/// the others are collected by age under `tombstone_retention_secs`.
pub const ENDED_MARKS: TableDefinition<u64, &[u8]> = TableDefinition::new("ended_marks");

/// `logical collection id (8) || the drop's full stamp key (44) -> kind (1)`: `1` a drop of the collection, `2` a drop of the
/// database: the drops the function names as events of a swapped name's register, written by the pass that settles the name and
/// never collected, so that the register's answer does not depend on how long a drop fact outlives its retention. Written and read
/// only by `crate::ended_marks`.
pub const REGISTER_DROPS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("register_drops");

/// `(collection id, index id) -> the Stamp of the drop that removed the index`.
///
/// The index equivalent of [`DROP_FACTS`], and it exists because the
/// `DropIndex` entry was the only record of the drop. A peer re-serves the
/// window holding the `CreateIndex` entry as a matter of course — windows
/// overlap, because `entries_for_peer` serves in global stamp order from one
/// threshold — and once the drop ages out of the oplog nothing here said the
/// index was gone, so every replay rebuilt it. That is a resurrection, as a
/// replayed `CreateCollection` was before ADR-034, and it was worse than one:
/// the rebuild backfills over *this* node's current documents, which may by
/// then hold what the definition forbids (a document with arrays at two of a
/// compound index's paths, written legally once the index was gone; two
/// documents sharing a key the index calls unique), and the backfill's error
/// aborted the round, so the same window was re-requested for ever. Observed on
/// a three-member cluster running 0.20.0: one member's writes never reached the
/// others again, while the lag gauge read 0 and every member showed as live.
///
/// Keyed by the index **id**, which is derived from the index name
/// (`IndexMeta::derive_id`), so a `DropIndex` entry — which carries only the
/// name — and a `CreateIndex` entry — which carries the definition — compute
/// the same key. Keyed under the collection id for the same reason the
/// collection tombstone is: it is what a replicated entry names.
///
/// Collected under `tombstone_retention_secs`, alongside the other tombstones,
/// because it answers the same question over the same window. See ADR-123.
pub const INDEXES_DROPPED: TableDefinition<(u64, u32), &[u8]> =
    TableDefinition::new("indexes_dropped");

/// `origin (node id 16 bytes || epoch 18 bytes) -> highest Hlc held from that origin`.
///
/// The version vector, maintained incrementally rather than computed. Deriving
/// it on demand would mean scanning the whole oplog for a max-per-node, which
/// is O(n) for a value read on every gossip round.
///
/// **Rebuilt, but not purely derived.** `Engine::open` raises it to cover the
/// oplog if it does not already, so a lost or stale vector is repaired -- but
/// the rebuild only ever RAISES (ADR-036), and it skips the entries this node
/// holds as state (`OPLOG_HELD`, ADR-160). So the oplog is a lower bound on
/// coverage and not the whole of it: a completed snapshot's grant is not
/// recoverable from the oplog, and discarding this table loses it.
///
/// **Invariant I** (ADR-173's addendum of 2026-09-26): every oplog entry is at
/// or below this vector for its origin, or its key is in `OPLOG_HELD`. Every
/// writer keeps it, and a change-stream resume and the open both rely on it:
/// the open walks the oplog to raise this vector only when
/// [`VECTOR_VERIFIED`] does not say I already holds. A writer of this table,
/// the oplog, `OPLOG_HELD` or `OPLOG_WITNESSED` outside the audited ones fails
/// a source guard (`verified::tests`).
pub const OPLOG_VERSIONS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("oplog_versions");

/// Newest stamp this node has **processed** per origin (`node || epoch`, 34 bytes), appended or
/// not.
///
/// [`OPLOG_VERSIONS`] answers "what can I serve a peer"; this answers "what
/// have I already seen". They differ for everything a node handles correctly
/// without writing an oplog entry: replicated DDL (deliberately not logged) and
/// entries skipped by design. A document write that loses last-writer-wins is
/// logged, marked as never applied ([`OPLOG_UNAPPLIED`]).
///
/// Treating the first as though it were the second is what made every cluster
/// re-request the same entries on every sync round forever, and pinned
/// `kimmy_replication_lag_seconds` non-zero on a converged cluster. See
/// [ADR-054](../../../docs/decisions.md).
///
/// Always greater than or equal to [`OPLOG_VERSIONS`], because appending an
/// entry raises both.
pub const OPLOG_WITNESSED: TableDefinition<&[u8], &[u8]> = TableDefinition::new("oplog_witnessed");

/// **the figure, where it differs from [`OPLOG_VERSIONS`]** (ADR-282): origin (`node ||
/// epoch`, 34 bytes) -> the version vector at that origin as it would stand had this member appended no observation
/// (`OpKind::is_local_observation`). Only this member appends observations, so a row is only ever of one of its own
/// origins, its past epochs included. An origin with no row has the figure of the version vector.
///
/// A row is written where an observation's append raises the version vector over the figure, moved by every other
/// raise of that origin (dropped where the raise passes it), lowered by a rewind, carried by a backup and read by a
/// restore, and worked out by the open's rebuild with the kind of each raising row read. What a shown event with no
/// record standing adds to H, and what a snapshot page advertises, is the version vector with these rows in place
/// (`Engine::figure_vector_in`): no H, and no member's grant, stands on an observation, which no window carries.
pub const OPLOG_FIGURE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("oplog_figure");

/// **The removal records of the vector collections**: `time (10 bytes, `Hlc::to_bytes`) || collection id (8
/// bytes, big endian) || the encoded `_id` of the document` -> the BSON of a [`kimmy_core::Removal`]: the rows one
/// transaction removed of one document's vectors, none removed by a tombstone or a log entry. The time is minted after
/// the last row of the transaction, so the keys sort by it and retention collects a prefix. Carried by a backup (tag 24),
/// read by a rewind, never sent to another member: it is what this member removed, and what another member holds is
/// decided by its own door.
pub const VECTOR_REMOVALS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("vector_removals");

/// `oplog key -> ()`, for every entry this node appended as state rather than
/// as history: a snapshot document (ADR-152's `Position::Hold`).
///
/// **The one thing the oplog itself cannot say.** An entry records what the
/// change was, never how this node came by it, and a snapshot document is
/// deliberately reconstructed as an ordinary replicated write so that
/// last-writer-wins, the indexes and the unique check all treat it as one. So
/// `Engine::open`, rebuilding the version vector from the oplog, could not
/// tell a document it holds as *state* from one it holds as *history*, and
/// raised its position over both — claiming to be able to serve a contiguous
/// window it cannot serve. See ADR-160.
///
/// A node-local table and **not a flag on the entry**, because Hold-versus-Raise
/// is a property of how THIS node applied the entry and not of the entry: the
/// same entry is Raise at its origin and Hold at a snapshot receiver. A flag
/// would also be a wire and format change needing capability negotiation; this
/// needs neither. `OPLOG_WITNESSED` and `OPLOG_COLLECTED` are the same shape --
/// node-local, absent from the backup, re-derived -- so this follows the house
/// pattern rather than introducing one. This one is re-derived by the restore
/// itself, from the backup's own vector (ADR-244).
///
/// **What removes a mark, and what does not.** A mark goes when the entry stops
/// being state: a completed snapshot's grant releases every stamp it covers, in
/// the transaction that adopts it; the entry arriving in a window contiguous
/// from this node's position releases it, whether that arrival appends the key
/// or is superseded at it (ADR-169); a window the vector has covered the entry through,
/// when the entry is superseded at its key by a newer version, drops it (ADR-169's
/// amendment of 2026-11-12: a sender omits an entry from a window only when it
/// witnessed it as superseded); retention collects the mark with the entry
/// it names; and a rewind removes it with the row it discards.
///
/// **The table is not self-emptying, and it is worth being exact about when it
/// is not**, because the ADR-054 repair case turns a lingering mark into a node
/// that under-claims what it can serve:
///
/// * a **scoped** repair (ADR-148) grants no coverage at all, so none of its
///   marks is released by a grant. They go on retention, or when their entries
///   arrive in a window contiguous from this node's position (ADR-169).
/// * a **completed whole-database** snapshot releases only what its grant
///   covers, and the grant is the FIRST page's vector. A document written on
///   the sender after that vector was read, but still ahead of the cursor, is
///   carried at a stamp above it -- so its mark survives a snapshot that
///   completed perfectly.
///
/// So a healthy, caught-up node can hold marks, and on a busy sender it
/// normally will. That is safe -- `Engine::open` merges and never lowers, so a
/// mark can only withhold a raise -- but it is not nothing, and the rebuild is
/// exactly the path that matters when the stored vector has been lost.
///
/// A mark is half of invariant I (see [`OPLOG_VERSIONS`]): an entry above the
/// vector is allowed only while it is marked here. A backup does not carry this
/// table, so a restore marks every entry above the backup's vector for its
/// origin, which under I at the source are the entries the source held as state
/// (ADR-244). A restore by an older build marked none, and the open's walk raised
/// the vectors over them; which is why a backup never carries
/// [`VECTOR_VERIFIED`] either.
pub const OPLOG_HELD: TableDefinition<&[u8], ()> = TableDefinition::new("oplog_held");

/// `oplog key -> ()`, for every entry this member's log keeps and **never
/// applied here**: a replicated document write or loss record that lost to what
/// stands, that was history (its collection or database dropped, or its source
/// removed), or that a collection of this merge policy ignores.
///
/// **Why it is kept at all.** A member raises its vectors over what a window
/// carried, applied or not, and from then on no peer sends it again. A member
/// that did not log such a write still served later writes of the same writer,
/// so the member that took them was raised over a write nobody would send it.
/// The log therefore keeps every write its vectors come to cover.
///
/// A marked entry changed no document, index or count. It has an arrival
/// position like any other, and a window served to a peer carries it, for the
/// peer to judge by what it holds. **No reader that hands entries to a consumer
/// hands it:** a change stream, the embedding worker and webhook delivery pass
/// it over, and the pending loss table is not rebuilt from it. A rewind reads
/// one at or below its target, of a standing `document` collection, as part of
/// what the cluster held there (a vector row the entry door refuses excepted),
/// and takes the mark off one it puts back; one above the target undoes nothing,
/// and is removed.
///
/// A key the log already holds keeps what it is: an entry applied here and then
/// superseded is never marked. A marked entry that is later applied loses the
/// mark and takes a new arrival position, in the transaction that applies it, so
/// that every reader by arrival is handed it. The mark goes with its entry:
/// retention and a rewind remove both. Not [`OPLOG_HELD`], which marks state
/// above the vector; a marked entry is covered by the vector. A backup carries
/// this table.
pub const OPLOG_UNAPPLIED: TableDefinition<&[u8], ()> = TableDefinition::new("oplog_unapplied");

/// `collection id (8) || stamp key (44) -> ()`: one row per retained
/// `UniqueViolation` oplog entry, so `/violations` reads its own records and not
/// the whole oplog (ADR-200, `crate::violations_table`). The one-byte key
/// `[0x00]` is the sentinel and holds `through`, a stamp key: every violation
/// entry at or below it is in the table.
///
/// Node-local and derived from the oplog, absent from a backup: a restored store
/// has no table and no sentinel, and backfills. **Its redb key and value types
/// must never change**, for the reason [`VECTOR_VERIFIED`] gives.
pub const UNIQUE_VIOLATIONS: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("unique_violations");

/// `"verified" -> I_EPOCH ‖ schema ‖ rows ‖ logical bytes ‖ elapsed ms`: the
/// record that the version vector covers the oplog (invariant I), so
/// `Engine::open` need not walk the oplog to raise it (`crate::verified`).
///
/// Written only where I holds: after the open's walk, and by a rewind's lowering.
/// Counted only under this build's epoch and the store's schema. Its own table
/// rather than a `META` key because no build's backup carries a table it does
/// not list, so a restore, which can leave I broken, never carries it.
///
/// **Its redb key and value types must never change.** `Engine::open` opens it
/// with the others in its ensure-tables step, and redb refuses a table opened
/// under other types, so a change would stop every store that has the table
/// from opening. Version what it holds through `I_EPOCH` or the value's length
/// instead: a value of any other length is no record, and the open walks. A
/// read that fails for any other reason is no record too, logged.
pub const VECTOR_VERIFIED: TableDefinition<&str, &[u8]> = TableDefinition::new("vector_verified");

/// `peer node id (16 bytes) -> the snapshot pull left to resume with it`.
///
/// A snapshot that does not fit one round already resumes across rounds
/// (ADR-152), but only while the process lives: the progress is held in a map
/// on the cluster transport and dies with it. A member restarted part-way
/// through a large snapshot began again at page one, re-transferring
/// everything it had already applied.
///
/// Keyed by the peer serving the snapshot, and **the key is opaque here**:
/// this module stores the bytes and never asks what they mean. It is the same
/// shape `OPLOG_VERSIONS` and `OPLOG_WITNESSED` already use -- a node id as a
/// table key -- so nothing about a peer crosses into storage that was not
/// already here. See ADR-161.
pub const SNAPSHOT_PROGRESS: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("snapshot_progress");

/// The rows of the carry a whole-database snapshot pull has received and not yet merged (ADR-272): the names table's rows and the
/// base options' of the sender, which ride the first pages of the pull and are merged into their own tables in the transaction that
/// completes it. Key = the sender's node id (16 bytes), the pull's scope (1 byte, 0 for the whole database, 1 for one collection, then
/// the collection's id, 8 bytes, only for 1), the carry's wire tag (1 byte) and the row's key; value = the row's value as its table stores
/// it. Written in the transaction of the page that carried the rows, with the pull's stored cursor, so the two stand or fall together;
/// removed by the merge, by the first page of a later pull of the same sender and scope, and when that progress is forgotten. Never
/// carried by a backup. Created by its first row, never at the open.
pub const SNAPSHOT_CARRY_STAGE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("snapshot_carry_stage");

// Keys within the META table.
pub const META_NODE_ID: &str = "node_id";

/// `META`: this member's current epoch, 18 bytes (`kimmy_core::Epoch`): the HLC of the open
/// that minted it and 64 random bits. The incarnation part of the origin every local write is
/// stamped with.
///
/// **Not carried across a restore**: a backup copies `META` whole, but `restore_with` skips this
/// row (as it skips `redb_version`), so a restored store has none and its first open mints a
/// fresh one: the writes the restore threw away stay owed
/// under the old epoch, and the new writes cannot be mistaken for them. `rewind_to` clears it in
/// its own transaction, so the next open mints a new epoch there too. Minted at the open that
/// finds no row, never from a value read from the store.
pub const META_EPOCH: &str = "epoch";

/// The halt of a host that was told a newer epoch of its node exists (D13 containment, ADR-274):
/// the 18-byte epoch it halts (this member's own), a byte that is 1 when a newer epoch was told of
/// (0 for a halt by the mistaken-restore guard), and that epoch's 18 bytes. Read at the end of an
/// open, and **in force only when the epoch it names is the store's own**: a backup copies `META`
/// whole, and a restore mints a new epoch, so a restored copy of a halted host is not halted.
/// Written in a durable commit under the writer gate.
pub const META_HALT: &str = "halt";

/// The epoch whose host has completed a handshake with another node (D13 containment, ADR-274): the
/// 18-byte epoch, in force only when it is the store's own, so a restore, which mints a new epoch,
/// starts without it. An epoch that has met no peer, and is not the one the store was founded with
/// ([`META_FOUNDING_EPOCH`]), runs the mistaken-restore guard before it dials or accepts. Written
/// once, from outside a contact.
pub const META_MET_PEER: &str = "met_peer";

/// The epoch a store was founded with (ADR-274): the 18-byte epoch minted by the open that also
/// generated the node id, written in that transaction. In force only when it is the store's own
/// epoch. A restore does not carry it, and a rewind leaves it naming the epoch the rewind cleared.
pub const META_FOUNDING_EPOCH: &str = "founding_epoch";

/// The newest epoch of each node this member has recorded (D13 containment, ADR-274): the key is
/// the 16-byte node id and the value the 18-byte epoch, and a row only ever rises. Written from a
/// verified handshake (a peer's claim, within the clock bound) and from a relayed row, never from a
/// stamp. The newest epoch of a node is the larger of this row and the node's own origins in the
/// version vectors, read at each check. **Not carried by a backup**: a backup that carried the
/// table would take another cluster's newest epochs into one that shares node ids (finding 9).
/// **Created by the first row written to it, never at an open**: a store that has not met another
/// epoch has the file layout it had before the table existed (hand-cut fixtures depend on it), and
/// this member's own epoch is held in memory from its epoch row, never written here.
pub const EPOCH_NEWEST: TableDefinition<&[u8], &[u8]> = TableDefinition::new("epoch_newest");

/// Set, in the transaction that parks the loss records of the oplog, once `LOSS_PENDING` has been built from it
/// (`loss_pending.rs`). A restore **skips** it (the table is not carried, so a carried marker would lie), so a
/// restored store has none and its first open builds the table again; a new store builds an empty one.
pub const META_LOSS_PENDING_BUILT: &str = "loss_pending_built";
pub const META_FORMAT_VERSION: &str = "format_version";
/// The number of the last commit the database file holds (ADR-305), as a big-endian `u64`: every transaction of a store that is
/// served writes one more. The frames of the commit log after it are what a start applies.
pub const META_WAL_APPLIED: &str = "wal_applied_lsn";
/// The random id of the run whose commit log the database file needs, 16 bytes. No row: it needs none. Never shown or logged
/// ([`crate::wal`]).
pub const META_WAL_RUN: &str = "wal_run";
/// The last run that was in [`META_WAL_RUN`], kept when that row goes: by it the database file knows the commit log it was used
/// with from the one of another copy of the store. Never shown or logged either.
pub const META_WAL_LAST_RUN: &str = "wal_last_run";
/// The id a store has for its commit log, 16 bytes, made with its first run: it tells its log from another store's.
pub const META_WAL_STORE: &str = "wal_store";
/// What `META` says of the commit log beside the database file. A backup holds no log, and a restored store makes one of its own,
/// so neither carries these rows.
pub(crate) const META_WAL: [&str; 4] =
    [META_WAL_APPLIED, META_WAL_RUN, META_WAL_LAST_RUN, META_WAL_STORE];
/// Left over from counter-allocated collection ids. Ids are derived from the
/// collection name now, so nothing reads this; it is kept so that a database
/// written by an older build still round-trips rather than losing a key.
pub const META_NEXT_COLLECTION_ID: &str = "next_collection_id";

/// One row per origin, `state_held:<node uuid>/<36 hex epoch>` (the origin's wire string): the highest stamp a whole-database
/// snapshot granted this node over history it holds as state and has no entries
/// for (ADR-224).
///
/// In `META`, one row per origin, and not a table of its own, so that a backup
/// carries it and a build that does not know it restores the backup and never
/// reads the rows (`backup.rs` refuses a table tag it does not know, and
/// `META` rows are copied whatever their key). It cannot be re-derived at open,
/// as `OPLOG_COLLECTED` can, so a restore has to keep it.
pub const META_STATE_HELD_PREFIX: &str = "state_held:";
/// The first key after the `state_held:` rows (`;` follows `:`).
pub const META_STATE_HELD_END: &str = "state_held;";

/// One row per origin, `state_in_place:<origin>`, beside its `state_held:` row (ADR-311): the part of what that row covers that
/// this node took as state only because an entry no frame holds kept the entries from it. Until retention would have removed
/// them, a peer that lacks no more than that part is not behind history. Three [`kimmy_core::Hlc`]s: what `state_held:` said
/// before, what it says now, and the oldest write that the part can hold.
///
/// It says something only while the second is what `state_held:` says, so a build that does not know the row and raises the
/// other takes it back.
pub const META_STATE_IN_PLACE_PREFIX: &str = "state_in_place:";
/// The first key after the `state_in_place:` rows.
pub const META_STATE_IN_PLACE_END: &str = "state_in_place;";

/// The highest `Hlc` retention has removed from the oplog.
///
/// The replication horizon, recorded rather than inferred. The oldest *retained*
/// entry cannot stand in for it: on a node that has never collected anything,
/// that is simply the first write ever made, and a peer asking from before it
/// would be sent a full snapshot it does not need.
///
/// One stamp across every origin, which is why it is coarse: a peer whose
/// coverage of *one* origin sits below it is beyond it, even when nothing of
/// that origin was collected. [`OPLOG_COLLECTED`] is the same fact per origin.
pub const META_OPLOG_COLLECTED_THROUGH: &str = "oplog_collected_through";

/// Key prefix in `META` for the highest **non-observation (replicated)** `Hlc` retention has
/// removed per origin (`oplog_collected_figure:<origin>` -> 10-byte `Hlc::to_bytes()`).
///
/// Mirrors [`OPLOG_COLLECTED`], excluding member-local observations
/// (`OpKind::is_local_observation`) that are never shipped to peers. Stored in `META` (like
/// [`META_STATE_HELD_PREFIX`]) so schema 15 and backup format remain unchanged: peer-serving
/// horizon checks (`serve_verdict_in` and `behind_beyond_horizon`) compare against this record so
/// collecting a local observation never causes a subsequent real write on that origin to trigger
/// `BeyondHorizon` against a peer already at the figure, while [`OPLOG_COLLECTED`] stays intact
/// for local change streams, webhooks, and `entry_is_owed_to_the_oplog`.
///
/// A value of `Hlc::ZERO` explicitly records that retention has collected only local observations
/// (zero replicated entries) for that origin, distinguishing it from an origin whose record has
/// not yet been seeded from an earlier build.
pub const META_OPLOG_COLLECTED_FIGURE_PREFIX: &str = "oplog_collected_figure:";
/// The first key after the `oplog_collected_figure:` rows (`;` follows `:`).
pub const META_OPLOG_COLLECTED_FIGURE_END: &str = "oplog_collected_figure;";

/// `META`: the highest arrival position ever removed from `OPLOG_ARRIVAL` (fault 18), as eight big-endian bytes. Raised
/// in the transaction of every removal (retention, a rewind, the repair of the index at open) and never lowered; the
/// next position is past it and past the index's last row (`crate::arrival_high_water::next_position`), so no position
/// a token may name is given to another entry. Absent until a first removal.
pub const META_ARRIVAL_HIGH_WATER: &str = "arrival_high_water";

/// `META`: the number of the last retention pass that removed an entry a reader by arrival could have been handed
/// (fault 18, `crate::retention_record`), as eight big-endian bytes. Absent before the first.
pub const META_RETENTION_PASS: &str = "retention_pass";

/// `META`: one row per retention pass that removed such an entry, keyed by this prefix and the pass's number (twenty
/// digits), holding the highest arrival position it removed as eight big-endian bytes. A row a later pass equals or
/// exceeds is dropped (`crate::retention_record::record`).
pub const META_RETENTION_REMOVED_PREFIX: &str = "retention_removed:";

/// The end of [`META_RETENTION_REMOVED_PREFIX`]'s range: `;` follows `:`.
pub const META_RETENTION_REMOVED_END: &str = "retention_removed;";

/// `META`: the highest tombstone cutoff a retention pass has applied, the stamp below
/// which this member may have collected a tombstone (`crate::tombstone_horizon`). Raised
/// in the transaction of every pass that removes a tombstone, and only there; reset to the
/// start time by a start the evidence cannot vouch for.
pub const META_TOMBSTONE_HORIZON: &str = "gc:tombstone_horizon";

/// `META`: **the highest set id of an empty set a collector of this member has removed** (`crate::empty_cutoff`):
/// the id below which this member may have collected an empty set. No door stores an empty set whose set id
/// is at or below it, because the set it ended was collected with the tombstone horizon past it and a late copy of it
/// would end nothing and stand for ever. Raised by the collector only, to the highest id it removed in the transaction
/// that removed it, never to a pass's cutoff; **never reset at open and never adopted from a sender at a join** (the
/// tombstone horizon is). Carried by a backup like the rest of `META`. Absent: this member collected none, and every
/// empty set is stored.
pub const META_EMPTY_SETS_COLLECTED_THROUGH: &str = "vs:empty_sets_collected_through";

/// `META`: per-document entries for vectors given up by a point-in-time rewind whose empty set is
/// owed (`crate::vectors_owed`). Keyed by `vectors_owed:<shadow id hex>:<encoded doc key hex>`.
/// Paid in batches by `Engine::pay_vectors_owed` after `write_replay_floor` (during restore) or
/// after `arm_replay` and before serving (during node start) — never inside `Engine::open`.
pub const META_VECTORS_OWED_PREFIX: &str = "vectors_owed:";

/// The end of [`META_VECTORS_OWED_PREFIX`]'s range: `;` follows `:`.
pub const META_VECTORS_OWED_END: &str = "vectors_owed;";

/// Every point-in-time rewind this database has taken: its target, and per
/// origin the newest stamp it discarded (`Engine::rewinds`); under this member's
/// own origin, no lower than the newest tombstone it minted. A start resumes the
/// clock past every stamp it names (`Engine::resume_hlc`).
///
/// A rewind removes oplog entries a change stream may already have delivered,
/// so a resume token naming one of them describes history that no longer
/// exists and is refused (ADR-173). The record is what tells such a token from
/// one that names an entry this member simply never held. Appended to, never
/// collected: a rewind is a rare, deliberate operator action, and a record per
/// rewind is a few dozen bytes.
pub const META_REWOUND: &str = "rewound";

/// `META`: the origin this store got from the last point-in-time rewind (`Engine::rewind_origin`), 34
/// bytes (`kimmy_core::Origin`), or an empty value between the rewind and the next open.
///
/// `rewind_to` writes it empty in its own transaction, at every rewind that succeeds, one that
/// discarded nothing too, and the next open writes the origin it runs under into it. A later epoch
/// finds it written and leaves it: it names the rewind, not the member. A later rewind replaces it.
///
/// A webhook's receiver that was told of this origin has read the rewound store; one that was not is
/// told once to read again. A backup carries the row, and a restore keeps it: the restored store is
/// still one that was rewound.
pub const META_REWIND_ORIGIN: &str = "rewind_origin";

/// `origin (node id 16 bytes || epoch 18 bytes) -> highest Hlc retention has removed from that
/// origin`.
///
/// [`META_OPLOG_COLLECTED_THROUGH`] split by origin. It answers the question
/// the single stamp cannot: *does this peer lack anything I have collected?*
/// A peer trails an origin below the coarse horizon whenever that origin
/// wrote nothing for longer than retention and then wrote once — a member
/// that idles between rolling restarts does exactly that — and the coarse
/// answer is a snapshot, or a stale-rejoiner verdict, for a gap that holds
/// one servable entry. Per origin, the gap is seen to hold nothing collected.
///
/// Maintained by the retention pass in the same transaction as the removal.
/// A database an earlier build collected from has no record here of what
/// that build removed, so `Engine::open` seeds every origin it holds with the
/// coarse horizon: coarse below that point, exact above it (ADR-097).
pub const OPLOG_COLLECTED: TableDefinition<&[u8], &[u8]> = TableDefinition::new("oplog_collected");

/// `logical collection id (8) || stamp key (44) -> RegisterEvent` (`kimmy_core::RegisterEvent::encode`): the register
/// events of a logical name that are IN EFFECT on this member (ADR-272, decision 3), each under the stamp of the entry that
/// made it. Written only by `crate::register`, through `kimmy_core::register_state::Timeline::insert`, which refuses a
/// binding from another origin than its stage's creation or above its stage's deadline, and one of a stage whose creation
/// is not known. Durable state; a restore rebuilds it from the oplog (the restore commit of the swap's series).
pub const REGISTER: TableDefinition<&[u8], &[u8]> = TableDefinition::new("register");

/// The same key and value as [`REGISTER`]: the register events this member KNOWS and that are not yet in effect, because they
/// arrived ahead of their position (rule B). They count only for a D10 refusal. Written only by `crate::register`.
pub const REGISTER_INFO: TableDefinition<&[u8], &[u8]> = TableDefinition::new("register_info");

/// `stage physical collection id (8) -> creation stamp key (44) || deadline (10)`: what the register keeps of every stage's
/// creation, from the creation's own transaction. It **outlives the stage's physical collection** and is never pruned
/// with the oplog: a later binding's validity and the burial of a stage by a later event read it. Written only by
/// `crate::register`.
pub const REGISTER_STAGES: TableDefinition<&[u8], &[u8]> = TableDefinition::new("register_stages");

/// `logical collection id (8) -> the post-drop row of the name` (JSON, `register::PostRow`): the definitions of a swapped name stamped above
/// its newest logical drop, kept while the name is absent (ADR-272, decision 6; Q6.5-2). The indexes with their creation stamps, the index
/// tombstones and the validator with its stamp: what the drop's burial took from the physicals it buried, what arrived while the name was
/// absent, merged by stamp. Joined into the next physical that becomes visible and deleted in that transaction. Written only by
/// `crate::register`. Member-local state, not carried by a backup until Q6.6 does.
pub const REGISTER_POST: TableDefinition<&[u8], &[u8]> = TableDefinition::new("register_post");

/// `physical collection id (8) -> db length (u16 big-endian) || db || logical length (u16) || logical || physical (the rest)` (ADR-272):
/// the names of every physical the register has a row for, so that an id nothing else names (a recreation's, a buried identity's)
/// can be named. The identity's physical IS the logical name. Written at a name's first register row of any kind (in effect, seeded,
/// parked or carried), at a stage's creation and at a recreation's `Create` event; the row is a pure function of its names, so a write is
/// idempotent, and its key must derive from them (a row that does not is corrupt). Carried by a backup. Written only by `crate::register`.
pub const REGISTER_NAMES: TableDefinition<&[u8], &[u8]> = TableDefinition::new("register_names");

/// `collection id (8) -> register::BaseOptions as JSON` (ADR-272): the base options a creation fixes for a collection (its merge
/// policy with the creation's Hlc, `R`, `K`, the stage's deadline) and the database and name of the creation entry, so that a collection
/// that is gone, and has no definition row, can still be made again from what a later fact names by id. One row per id: the newest
/// creation seen on any route, applied or judged history, by `(creation Hlc, policy text)`, a tie going to the greater encoding of the whole
/// row (JSON, so numbers compare as text, the same on every member). Its key must derive from the names it holds (a row that does not is corrupt). Carried by a backup. Written only by `crate::register`.
pub const COLLECTION_BASE_OPTIONS: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("collection_base_options");

/// `logical collection id (8) -> what the settle pass decided for the name` (`register::VisibleRow`): which kind of answer the name gives,
/// the stamp of the event that is visible, the physical it names, the newest logical drop in effect and the newest event stored for the
/// name when the pass decided (ADR-272; Q6.6, the resolve row). DERIVED, never a second source of truth: the events and the stage rows are
/// the truth, a resolution reads this row and checks it is still current (the physical it names is alive, the newest event is the one it
/// was decided against) and computes the answer from the events when it is not, counting it. Written by the settle pass in the pass's own
/// transaction and deleted by every transaction that makes a collection arrive or leave. Not carried by a backup or a snapshot: rebuilt.
/// Written only by `crate::register`.
pub const REGISTER_VISIBLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("register_visible");

/// `logical collection id (8) || document digest (16) || lost write's stamp key (44) || place digest (16) -> the record's entry stamp key
/// (44) || the record's entry, as the oplog stores it` (ADR-272, decision 8): a swap's loss records IN EFFECT on this member, keyed by
/// what they collapse by (`crate::out_loss`; the digests are of the document's key encoding and of the place in the document, all zero
/// for a `document` collection's record, which names the document whole). A record is in effect once it is held in position and the
/// register here knows the physical its write was addressed to, and that physical is buried here (or was never alive here). Carried by a
/// backup, and by a whole-database pull within its grant. Made by its first row. Written only by `crate::out_loss`.
pub const OUT_LOSS_RECORDS: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("out_loss_records");

/// `physical collection id (8) || the key of an [`OUT_LOSS_RECORDS`] row -> its value`: the swap's loss records this member holds in
/// position whose physical is still alive here, or not known to the register here yet. Not in effect: no event is made of one, and a
/// burial of the physical moves its rows to [`OUT_LOSS_RECORDS`] in the burial's own transaction (as does the settle pass of a name
/// whose physical the register comes to know and is not alive here). A member does not mint a record it holds here. Carried by a
/// backup, and by a whole-database pull within its grant, judged again by the receiver. Made by its first row. Written only by
/// `crate::out_loss`.
pub const OUT_LOSS_PENDING: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("out_loss_pending");

/// `physical collection id -> a BSON document {superseded: the stamp key (44) above which a write to it is late here, db, name: the
/// logical name}` (ADR-272, decision 8): for each physical the events in effect on this member supersede, the lowest stamp its writes
/// were judged against. A write that arrives above it is late and reported in its own transaction; when an event lowers it, the writes
/// held between the two are judged in the settle pass's transaction. **Member-local and not carried by a backup**: the open of a store
/// that lacks the table (a restored one) judges every swapped name's writes again, which the collapse of the records makes harmless.
/// Made at open. Written only by `crate::out_loss`.
pub const OUT_LATE_FROM: TableDefinition<u64, &[u8]> = TableDefinition::new("out_late_from");

/// `physical collection id (8) || stamp key (44) -> the entry as the oplog stores it` (ADR-272, decision 8): the document writes a
/// snapshot page brought of a physical a register event superseded here, which were history on arrival and so are not stored and are not
/// entries of this member's oplog. Kept so that the oplog scan an event makes finds them as it finds the entries of the oplog, and judged
/// when they arrive and at each later event; collected by retention with the oplog entries of their stamp. Carried by a backup, and by a
/// whole-database pull within its grant. Made by its first row. Written only by `crate::out_retained` (and collected by retention).
pub const OUT_RETAINED_VERSIONS: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("out_retained_versions");

/// `buried physical collection id -> this member's wall clock, in milliseconds, before which the purger leaves its rows alone`
/// (ADR-272, decision 5): the burial's wall time plus `server.request_timeout_secs`, written in the burial's own transaction, so a
/// request that resolved the name before the swap finishes reading what it resolved. **Member-local, never replicated and not
/// carried by a backup**: it is this member's clock and this member's requests. Removed in the transaction of the chunk that
/// empties the physical.
pub const PURGE_NOT_BEFORE: TableDefinition<u64, u64> = TableDefinition::new("purge_not_before");

/// `(parent collection id, encoded document key) -> encoded DocId (BSON { "id": _id })`:
/// documents whose vector cleanup is due on this member because a chunk was stored while this
/// member held a tombstone of the document. Written in the transaction that stores the chunk
/// (entry, page, or converge), independent of the vector provider, and cleared in the cleanup's
/// own transaction. Node-local and not carried by a backup.
pub const VECTOR_CLEANUP_DUE: TableDefinition<(u64, &[u8]), &[u8]> =
    TableDefinition::new("vector_cleanup_due");

/// `(vector collection id, encoded key of the chunk's _id ‖ the set id's 10 bytes) -> its arrival on this member (8
/// bytes, milliseconds) ‖ the parent collection's id (8) ‖ the entry's oplog key ‖ the encoded entry`: the vector records this member holds **aside** (AS-1, `crate::vector_aside`). Under merge policy
/// `field`, a record from another member that names a life of its document this member has not heard of is not stored
/// in the vector collection, compared or served: it is kept here, whole, as the entry or page row it arrived as, until
/// this member hears every life it names, and then it is offered to the ordinary door. A chunk's key is a string's, which
/// no other key begins with, so a row here sorts right after the vector collection's row of the same chunk and before
/// the next one: a snapshot page walks the two tables as one. Written and removed with [`VECTOR_ASIDE_DOCS`].
pub const VECTOR_ASIDE: TableDefinition<(u64, &[u8]), &[u8]> = TableDefinition::new("vector_aside");

/// `(parent collection id, encoded document key) -> encoded { id, db, shadow }`: the documents [`VECTOR_ASIDE`] holds
/// records of, so that a write of a document's stored state, which knows only its key, finds them. One row for as long as
/// the document has a record aside, written and removed in the transactions that write and remove those records.
pub const VECTOR_ASIDE_DOCS: TableDefinition<(u64, &[u8]), &[u8]> =
    TableDefinition::new("vector_aside_docs");

/// `record_id (u64) -> JSON-encoded PendingRegisterRepairRecord`:
/// durable pending repair records created at confirmation of a register finding or hidden-physical
/// door stop. Carried by backups and never retired by the tombstone horizon; cleared only in a
/// completed whole-database pull's grant transaction once the pull carries every named fact
/// unparked and this member records every named fact after carry apply.
pub const REGISTER_REPAIR_RECORDS: TableDefinition<u64, &[u8]> =
    TableDefinition::new("register_repair_records");

/// Monotonic next `record_id` counter in `META` for [`REGISTER_REPAIR_RECORDS`] (8-byte BE `u64`).
pub const META_REGISTER_REPAIR_NEXT_ID: &str = "register_repair_next_id";
