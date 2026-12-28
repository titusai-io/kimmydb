//! Every walk of the store ends at the node's stop, or says why it need not.
//!
//! A walk holds the engine while it reads, and a stop can close the store
//! only once nothing holds it (ADR-147's 0.40.1 addendum). A walk serving a
//! peer's pull ran on past the stop's deadline, so the store was left for the
//! next start to repair. `walk::open_walk_table` gives a table whose `range`
//! and `iter` check the stop before every row; this reads the storage crate's
//! source and holds it to that, closed-world:
//!
//! - every function that iterates a table is in [`STOP_AWARE_WALKS`] or in
//!   [`BOUNDED_READS`] with the reason it cannot run long, and every entry in
//!   either names a function that still iterates one;
//! - a stop-aware walk opens its tables with `open_walk_table`, never
//!   `open_table`, and takes none as a plain redb table from its caller;
//! - a stop-aware walk does not swallow what a row yields: a row's `Err` is
//!   how the stop arrives, and a walk that dropped it would end early as if
//!   it had finished (a backup would write its `END` after half the store).
//!   Every row it binds is used only as `row?`, any other `.next()` is
//!   `.next().transpose()?`, and `.ok()`, `.flatten()`, `let Ok(`, a line
//!   naming `Stopping(` and any arm for an `Err` are refused there, unless
//!   the line, or the one above it, says `// not a row:` and why;
//! - a walk table hands out no table, so none of this can be gone around
//!   through it (`walk.rs`, which the rules above skip);
//! - every stop-aware walk is named on a `// covers:` line of an every-row
//!   test, which stops it at each row it checks and holds it to answering
//!   `Stopping`, however it is written: the rules above match source, and
//!   cannot refuse every spelling;
//! - the storage walks the API's guard counts as walks
//!   (`kimmy-api/tests/walks_leave_the_worker.rs`) are stop-aware, or are
//!   writes, which `close_writes` bounds (ADR-192);
//! - the loops that do not read the store row by row, and so cannot use a
//!   walk table, call `check_walk(` themselves.

use std::collections::BTreeMap;
use std::path::Path;

/// Functions whose table walks end at the stop, as `file::function`.
const STOP_AWARE_WALKS: &[&str] = &[
    // A client's backup: the whole store.
    "backup::Engine::backup_to",
    // Request scans of documents and of the oplog.
    "docs::Engine::collection_doc_bytes_in",
    // The collections table, read whole to find the stages that stand: the unbound stages' measure, which serves no client.
    "unbound_stages::stage_physicals_in",
    "docs::Engine::for_each_doc_or_undecodable_in",
    "docs::Engine::for_each_version_after",
    // Summary worker coverage scans of live documents with full RecordView metadata.
    "summaries::Engine::for_each_doc_view",
    // One document's vector chunks, its run and its 0.50 ids, in one read
    // (ADR-239).
    "docs::Engine::for_each_doc_after_each_in",
    "docs::Engine::live_unique_violations_from_oplog",
    "docs::Engine::live_unique_violations_from_table",
    // Retention's scans, which serve no client.
    "gc::Engine::collect_oplog",
    "gc::Engine::collect_tombstones_within",
    // Whether the log holds an entry of a collection whose tombstone has
    // expired (ADR-275, B1): the oplog's headers, in a pass that serves no client.
    "gc::Engine::newest_entries_in",
    // The read ahead of a drop purge chunk, which serves no client: the stop is
    // its error, so the chunk never reaches the writer during the drain.
    "engine::Engine::warm_purge_chunk",
    "purge_order::Engine::warm_spans",
    // The pass that completes the violations table, which serves no client.
    "violations_table::Engine::violations_backfill_scan",
    // An index build's fill, and every read of an index's entries.
    "index::Engine::backfill_index_in_txn",
    "index::Engine::count_index_covered",
    "index::Engine::index_keyed_entries_after",
    "index::Engine::read_covered_exact_page",
    "index::Walk::in_index_order",
    "index::Walk::in_index_order_flip_ties",
    "index::Walk::in_key_order",
    "index::Walk::in_reverse_index_order",
    "index::Walk::merged_runs",
    "index::Walk::one_run",
    "index::exact_merged_runs_in_write",
    "index::exact_one_run_in_write",
    "index::has_entries_at",
    "index::holders_of",
    "index::scan_table",
    // The page of an index's unkeyed run behind `GET …/indexes/{name}/unkeyed`.
    "index::Engine::unkeyed_documents",
    // The digest probe's read of the oplog above a cut, and the self-check's
    // walk of one collection's headers (B3).
    "digest_probe::Engine::scan_uncovered",
    "digest_probe::Engine::walk_headers",
    // A snapshot page served to a peer, which passes over what a drop left.
    "snapshot::Engine::snapshot_rows",
    // Whether every document fits on a page, asked where an entry is too large
    // to be sent (ADR-311).
    "unsendable::Engine::measure_documents",
    "unsendable::Engine::collections_with_state",
    // The marks a pull names to its peer.
    "sync::Engine::held_marks_covered_by",
    // The changes held under a mark at or below a removal's time, which a
    // webhook's drop notice waits for.
    "sync::Engine::held_stamps_through",
    // Raw-BSON scan and snapshot-consistent hydration of a shadow collection's vectors.
    "vectors::Engine::scan_vectors_and_hydrate",
    // Where a change stream starts, and what it replays.
    "watch::Engine::first_arrival_at_or_after",
    "watch::Engine::first_arrival_stamped_after",
    "watch::Engine::read_arrival_batch_until",
    "watch::Engine::entries_after_arrival_bounded",
    "watch::Seek::new",
    "watch::Seek::step",
    "watch::Walk::new",
    "watch::Walk::step",
    // The oplog window served to a peer, pushed to confirm a write, or read
    // for a client.
    "watch::Engine::read_oplog_by_arrival_keys_in",
    "watch::Engine::read_oplog_linear_decoding",
];

/// Functions that iterate a table without checking the stop, as
/// `(file::function, why it cannot hold a stop up)`.
const BOUNDED_READS: &[(&str, &str)] = &[
    (
        "capture/equivalence::CopyTo::table",
        "a test build's second store, filled from the store of one test; no build that ships has it",
    ),
    (
        "capture/txn::Table::range",
        "redb's own range, passed on by the type that every write opens its tables through; it reads no row itself, and what iterates its answer is judged where it does",
    ),
    (
        "vector_aside::side_rows_of_in",
        "the records one document holds aside, one run of the side: at most one set per list of lives of the document, each of its chunks (ADR-287)",
    ),
    (
        "vector_aside::Engine::vector_records_aside",
        "the records one document holds aside, one run of the side, as side_rows_of_in reads them (ADR-287)",
    ),
    (
        "vector_aside::Engine::collect_aside_chunk",
        "one chunk of the retention pass's walk of the side: at most ASIDE_COLLECT_CHUNK rows from the pass's resume cursor, one transaction of the retention writer, let go between two, and the run of each document whose records it judges by their time aside, which go together; the pass asks check_walk first and visits at most ASIDE_SCAN_BUDGET rows (ADR-151, ADR-287)",
    ),
    (
        "vector_aside::shadow_by_id_in",
        "the collection registry: one row per collection, however many documents, read once per vector collection in a chunk of the retention pass (ADR-287)",
    ),
    (
        "vector_aside::Engine::rewind_vector_aside_in",
        "the side, read once in a rewind, an offline operation that serves no client; bounded as the side is (ADR-287)",
    ),
    (
        "vector_aside::remove_collection_chunk",
        "one chunk of a drop's purge: at most the chunk's limit of rows, as the purge reads every other table (ADR-287)",
    ),
    (
        "vector_aside::holds_rows_of",
        "one row of each side table: the first at or after the collection's key, to say whether a purge is owed them (ADR-287)",
    ),
    (
        "vector_widen_tests::an_unreadable_row_of_the_documents_aside_is_skipped",
        "test code rewriting the documents aside of a store it wrote itself: one document",
    ),
    (
        "leaf_order_tests::a_plan_of_a_range_has_each_of_its_rows_once",
        "test code reading the index entries of one leaf at a time, in a store it wrote itself",
    ),
    (
        "log_walk_ahead_tests::every_leaf_is_asked_for_before_the_walk_is_there_and_in_the_order_of_the_file",
        "test code reading the oplog of a store it wrote itself, 6,000 rows, as the walk of a first start does",
    ),
    (
        "purge_order_tests::rows",
        "test code reading every document and index entry of a store it wrote itself, to compare it with another",
    ),
    (
        "commit_log/crash_tests::table",
        "test code reading every row of a store it wrote itself, a few hundred, to compare it with another",
    ),
    (
        "vector_widen_tests::live_rows",
        "test code counting the stored rows of one vector collection of a store it wrote itself: a handful",
    ),
    (
        "cut_origin_tests::dropped_index_stamps",
        "test code reading the dropped-index records of one collection in a store it wrote itself",
    ),
    (
        "cut_origin_tests::oplog_bytes_from",
        "test code summing the bytes of the oplog from a stamp, a few hundred rows of a store it wrote itself",
    ),
    (
        "register::options_rows_nothing_holds",
        "the base options table, one row per collection this member has held, read whole in a retention pass that serves no client and bounded by its catalogue, as check_restored reads the same table; a stop is answered by the next pass (ADR-272, unit P)",
    ),
    (
        "register::a_pull_is_in_flight",
        "the snapshot progress table, one row per peer a pull is under way with, read for its first row only (ADR-272, unit P)",
    ),
    (
        "late_drop::index_tombstone_above",
        "the index tombstones of ONE collection, one row per index name ever dropped on it, which the retention pass collects; read through the writer's transaction of a drop's keep test (ADR-272, unit P)",
    ),
    (
        "late_drop::Engine::webhook_standing_stages",
        "the collection index range under ONE name's stage prefix, usually empty, which ends at the first row off the prefix; then one point read of the stage row of each physical found there, which are as many as the stages of that name in flight on the member",
    ),
    (
        "late_drop::Engine::what_is_stamped_after",
        "the keep test of a drop, run through the writer's transaction of the drop: one seek (whether a collection with no digest row holds any record at all, ADR-236), and the other reads are keyed gets (ADR-272, unit P)",
    ),
    (
        "out_retained::carried_rows",
        "every row of the table of page versions kept for buried collections, in a read transaction: the backup's, whose walk of the store asks check_walk between its tables; a row is a version a join brought of a physical this member has buried, kept only for the oplog window and collected with it (ADR-272, decision 8)",
    ),
    (
        "out_retained::carry_retained",
        "one page of the carry of the kept versions, in a read transaction: it stops at the first row that does not fit the page's room, and the cursor it returns resumes there (ADR-272, decision 8)",
    ),
    (
        "out_retained::carry_kept_entries",
        "one page of the carry of the entries kept as never applied: one row of OUT_LATE_FROM for each physical buried here, then at most KEPT_ENTRIES_READ_PER_PAGE rows of the oplog's kept entries, wanted or not, with a cursor that resumes after the last one read (ADR-272, decision 8)",
    ),
    (
        "out_retained::read_in",
        "the kept versions of ONE physical above a stamp and at or below the superseding event, in the write transaction of the settle pass that found the event: a row for each version a join brought of that physical within the oplog window (ADR-272, decision 8)",
    ),
    (
        "out_retained::prune_through",
        "the table of kept versions, read whole in the retention pass's own write transaction, which serves no client: a row for each version a join brought of a physical this member has buried, kept only for the oplog window, as trim_violation_rows reads the violations table (ADR-272, decision 8)",
    ),
    (
        "out_loss::window_rows",
        "one document's window of loss records, a prefix range of the window's key prefix that holds at most K rows (K is at most 64), read in the write transaction of the entry that enters a record or of the group that mints the cells a scan found (ADR-272, decision 8)",
    ),
    (
        "out_loss::carried_rows",
        "every row of one table of a swap's loss records, in a read transaction: the backup's (whose walk of the store asks check_walk between its tables) and the open's, before the node serves; a table holds one row per lost write of a once-swapped name (ADR-272, decision 8)",
    ),
    (
        "out_loss::promote_buried_in",
        "a range of one physical's waiting loss records, inside the write transaction of that physical's burial: the records taken in position of the writes lost to its burial (ADR-272, decision 8)",
    ),
    (
        "out_loss::promote_known_of",
        "the waiting loss records, inside the write transaction of a settle pass, which reads nothing when none waits: a table holds a row per write lost to a swap and taken in position here while its physical lives or is not known here (ADR-272, decision 8)",
    ),
    (
        "out_loss::Engine::judge_oplog_above",
        "the oplog above one superseding event's stamp, and the entries kept as never applied above it, filtered to one physical, inside the write transaction of the settle pass that found the event: the oplog is read only when the physical's digest says something stored for it is stamped at or above the event, and what it reads is what this member took after the event that made it late, which the pass reads once (ADR-272, decision 8)",
    ),
    (
        "out_loss::Engine::judge_superseded_in",
        "one seek, for whether the physical stores a row at all, in the write transaction of the settle pass: it reads one row of the rows it is asked to walk, and walks none (ADR-272, decision 8)",
    ),
    (
        "out_loss::pending_loss_physical_ids_read",
        "the pending swap loss table, read in a retention pass to skip compacting physicals with waiting loss records; bounded by pending swap losses",
    ),
    (
        "out_loss::pending_loss_physical_ids",
        "the pending swap loss table, re-checked under the retention writer before compacting register rows; bounded by pending swap losses",
    ),
    (
        "out_loss::owed_scan_physical_ids_read",
        "the late-from table, one row per superseded physical, read in a retention pass to skip compacting physicals whose late-write scan is owed",
    ),
    (
        "out_loss::owed_scan_physical_ids",
        "the late-from table, one row per superseded physical, re-checked under the retention writer before compacting register rows",
    ),
    (
        "out_loss::all_late_from_physical_ids_read",
        "the late-from table, one row per superseded physical, read in owed_purges and retention pre-checks to keep compacted buried physicals discoverable",
    ),
    (
        "out_loss::all_late_from_physical_ids_write",
        "the late-from table, one row per superseded physical, re-checked under the retention writer to keep compacted buried physicals discoverable",
    ),
    (
        "out_loss::carry_late_from_rows",
        "the late-from table, one row per superseded physical, read in one read transaction beside the last-page register carry",
    ),
    (
        "out_loss::backup_late_from_rows",
        "the late-from table, one row per superseded physical, read in a backup's single read transaction",
    ),
    (
        "out_loss::Engine::merge_carried_late_from_in",
        "one seek per carried late-from physical, in the snapshot grant write transaction, to check whether stored rows owe a late-write scan",
    ),
    (
        "ended_marks::register_drop_keys",
        "the register drops table, one row per logical drop of a swapped name, read under the retention writer for register compaction",
    ),
    (
        "ended_marks::register_drop_keys_read",
        "the register drops table, one row per logical drop of a swapped name, read in a retention pass for register compaction eligibility",
    ),
    (
        "ended_marks::all_ended_ids_in_write",
        "the drop facts and ended marks tables, one row per dropped collection, read under the retention writer to find owed purges before register compaction",
    ),
    (
        "vector_aside::holds_rows_of_in_write",
        "two single-row prefix seeks on the vector aside tables for one collection id under the retention writer",
    ),
    (
        "register::read_register_table_grouped",
        "the register event table, bounded by swap history and shrunk by compaction, read in a retention pass for compaction planning",
    ),
    (
        "register::read_stages_all",
        "the register stages table, one row per stage, read in a retention pass for compaction planning",
    ),
    (
        "register::read_names_all",
        "the register names table, one row per swapped name or physical, read in a retention pass for compaction planning",
    ),
    (
        "register::read_post_ids",
        "the register post-drop table, at most one row per currently dropped swapped name, read in a retention pass for compaction planning",
    ),
    (
        "register::read_live_collections",
        "the collection catalogue, one row per live collection, read in a retention pass for compaction planning",
    ),
    (
        "gc::owed_ids_in_read",
        "two single-row prefix seeks per ended collection id in a retention pass to skip compacting physicals whose drop purge still owes rows",
    ),
    (
        "gc::owed_ids_in_write",
        "two single-row prefix seeks per ended collection id under the retention writer before compacting register rows",
    ),
    (
        "engine::Engine::bury_compacted_physicals_in_txn",
        "the collection catalogue, one row per live collection, checked in the snapshot grant transaction to bury local non-served physicals compacted on the sender",
    ),
    (
        "out_loss::Engine::scan_chunk",
        "one chunk of the walk of a superseded physical's stored rows: at most the chunk's rows (LATE_SCAN_CHUNK) from the cursor its row in OUT_LATE_FROM keeps, in one write transaction of its own that the purger lets go of between two; it asks check_walk first, and the purger takes the physical only after the last chunk has cleared the mark (ADR-272, decision 8)",
    ),
    (
        "recreate_tests::everything_with_observations",
        "test code reading the whole oplog of a store it wrote itself, a few entries (ADR-272, decision 8)",
    ),
    (
        "out_loss_late_tests::of_kind",
        "test code reading the whole oplog of a store it wrote itself, a few entries (ADR-272, decision 8)",
    ),
    (
        "out_loss_record_tests::oplog",
        "test code reading the whole oplog of a store it wrote itself, a few entries (ADR-272, decision 8)",
    ),
    (
        "replicated_run_tests::data",
        "test code reading the whole oplog of a store it wrote itself, a few hundred entries (ADR-302)",
    ),
    (
        "replicated_run_tests::rows",
        "test code reading every row of a store it wrote itself, a few hundred to a table (ADR-302)",
    ),
    (
        "remake_loss_tests::parked",
        "test code counting the parked loss records of one document in a store it wrote itself (ADR-272, unit P)",
    ),
    (
        "plain_life_page_rows_tests::parked_under",
        "test code reading the parked loss records of one collection id in a store it wrote itself (ADR-272, unit P)",
    ),
    (
        "join::Engine::tombstones_of",
        "the index tombstones of ONE collection, one row per index name ever dropped on it, which the retention pass collects; read under the writer of the transaction that joins the physical into the one that becomes visible (ADR-272, rule 3)",
    ),
    (
        "register::any_parked",
        "the information table of the register: the events known ahead of their position, which a window or a grant puts in effect and removes, so it is empty or a handful of rows; read in its own read transaction by an apply with no window, and the walk ends at the first row that answers (ADR-148, amended)",
    ),
    (
        "register::parked_stamps_of",
        "the information table of the register: the events known ahead of their position, which a window or a grant puts in effect and removes, so it is empty or a handful of rows; read whole in its own read transaction by a sync tick, a replay page's apply and a pull's request, for this member's own parked writes (ADR-212, amended)",
    ),
    (
        "register::parked_around_under_writer",
        "the information table of the register: the events known ahead of their position, which a window or a grant puts in effect and removes, so it is empty or a handful of rows; read whole inside the write transaction of a release, which asks it what is parked at and below the entry released (ADR-148, amended)",
    ),
    (
        "register::oplog_keys_of",
        "the information table of the register: the events known ahead of their position, which a window or a grant puts in effect and removes, so it is empty or a handful of rows; read whole by a retention pass in the read transaction of each scan and again in the write transaction that removes, to leave those entries in the log",
    ),
    (
        "register::parked_among",
        "the information table of the register: the events known ahead of their position, which a window or a grant puts in effect and removes, so it is empty or a handful of rows; read inside the write transaction of the release (ADR-272)",
    ),
    (
        "engine::Engine::held_stages_in_txn",
        "a prefix range of the collections table that reads the stages of ONE logical name, a handful, under the writer of the transaction that settles the register for that name (ADR-272, decision 5)",
    ),
    (
        "register::held_stage_deadline_inside",
        "a prefix range of the collections table that reads the stages of ONE logical name, a handful, in the read transaction of a local vector configuration or removal that asks whether the name is mid-`$out` (ADR-272, decision 12)",
    ),
    (
        "register::a_stage_is_older_than",
        "a prefix range of the collections table that reads the stages of ONE logical name, a handful, and the rows of the register's information table for that name, empty or a handful, in the read transaction of a replicated drop that asks whether the drop is a logical drop (ADR-272, decision 6)",
    ),
    (
        "register::stage_of_the_name_is_held",
        "a prefix range of the collections table that reads at most its first row: the first collection whose name begins with the stage mark of one logical name, asked inside the transaction of a drop (ADR-272, decision 6)",
    ),
    (
        "register::binding_of_stage_stored_read",
        "the register's rows of ONE logical name, a range of its 8-byte id from a stage's creation to its deadline: the name's events of the stage's own hour, which a describe, a commit that changed the register and a retention pass ask to judge whether the stage is bound (ADR-272, decision 15)",
    ),
    (
        "unbound_stages_tests::stored_bytes_of",
        "test code summing the stored bytes of one stage of a store it wrote itself: a handful of rows",
    ),
    (
        "unbound_stages::stages_of_the_name_in",
        "a prefix range of the collections table that reads the stages of ONE logical name, a handful, in the read transaction of a describe of that name or a post-commit refresh of touched names (ADR-272, decision 15)",
    ),
    (
        "register::not_alive_stage_ids",
        "the stage rows of ONE member, read whole in the same read transaction as the carry's tables, in a whole-database snapshot's last page: one row per stage the member has met, bounded by its own register, which the carry measures too (ADR-272; Q6.6, unit D)",
    ),
    (
        "register_carry::measure_register_carry_in",
        "the register's tables of ONE member (register, stages, post), measured in place without copying row bytes, at open and in each retention pass, to refresh the stored value that kimmy_snapshot_register_carry_bytes reads and to evaluate its quarter/half warnings (a metrics scrape reads the stored value and does not measure); O(1) when the register is empty and otherwise bounded by the member's own register (ADR-272)",
    ),
    (
        "register::name_from_held_collections",
        "the member's own collections table, read whole in the write transaction of a snapshot's last page and only when the carry has an event no stage row names: one row per collection of the member, bounded by its catalogue, the scan `check_restored` makes of the same table (ADR-272; Q6.6, unit C2e)",
    ),
    (
        "register::newest_event_of",
        "one logical name's newest row of the register: a reverse range read of the 8-byte id's prefix that takes its LAST row and no other, what a stored visibility row is checked current against, in a read transaction of one resolution or in the write transaction of the settle pass (ADR-272; Q6.6, the resolve row)",
    ),
    (
        "register::rows_in",
        "one logical name's rows of the register, a prefix range of the 8-byte id: the swap events of one name inside tombstone retention, read inside the write transaction of the entry that carries one of them (ADR-272)",
    ),
    (
        "register::carry_rows",
        "the rows of the names table and the base options one snapshot page carries: a range that stops at the page's byte budget (and reads one row beyond it), the sender's catalogue read in pieces by the pages of a join, in one read transaction (ADR-272, unit N)",
    ),
    (
        "snapshot::carry_stage_is",
        "the rows one pull staged of the carry, a range of the prefix of one sender and scope, compared with the rows a page carries as it streams: it reads a body only of a row the page names and stops at the first staged row the page's news does not name, so it reads at most one row more than the page carried, in the write transaction of the first page of a pull (ADR-272, unit N)",
    ),
    (
        "snapshot::clear_carry_stage",
        "the keys of the rows one pull staged of the carry, a range of the prefix of one sender and scope, read 1024 keys at a time and never a body, and removed before the next are read, in the write transaction of the first page of a pull, of the page that ends the carry, of the grant or of the forget; the writes of one transaction are bounded by the close of writes (ADR-192, ADR-272, unit N)",
    ),
    (
        "snapshot::staged_version_chunk",
        "the versions earlier pages of one pull staged, a range of the prefix of one sender, scope and table that takes at most one register apply chunk of rows and stops: the grant's merge of them reads one chunk, merges it and reads the next, inside the grant's write transaction (ADR-272)",
    ),
    (
        "snapshot::Engine::carry_stage_has_rows",
        "a range of the prefix of one sender and scope that takes its first row and no other: whether the pull staged anything, in a read transaction, before the page's own (ADR-272, unit N)",
    ),
    (
        "engine::drop_superseded_covered_marks",
        "inside a replicated window's write transaction, which does not stop (ADR-192): one row per held mark, the table `held_marks_covered_by` already reads whole on every pull (ADR-172); drops a mark only where the servable vector already covers it",
    ),
    (
        "backup::restore_to_temp",
        "`kimmyd restore`, which writes a new store to a temporary file beside the target offline, before any node opens it: the held marks are derived from the oplog it just wrote (ADR-244), and the register's rows are copied from the one backup stream it reads (ADR-272; Q6.6, unit A)",
    ),
    (
        "register::carried_rows",
        "the register's tables of ONE member (the four register tables, the names table and the base options), read whole in the read transaction of a backup (`kimmyd backup`, which serves no client): one row per event of a swapped name, per stage the member has met, per physical the register names and per collection created, bounded by the member's own register and collections (ADR-272; Q6.6, unit A; unit N)",
    ),
    (
        "register::collect_owned_ids",
        "the register's stage rows, REGISTER, and (for receiver-side deferral) REGISTER_INFO, read whole once per snapshot page (as its other lists are): one row per stage and per event of a swapped name the member has met, bounded by the member's own register, which the carry measures too (ADR-272; Q6.6, unit C3)",
    ),
    (
        "register::raw_rows",
        "a register table, the names table or the base options of the temporary store a restore has just written, which no node has opened: one row per event, per stage, per named physical and per collection of the backup, read inside the restore's own write transaction (ADR-272; Q6.6, unit A; unit N)",
    ),
    (
        "register::name_inputs",
        "the stage table read whole inside the writer's transaction that settles a swapped name at its commit: one row for each stage a swapped name of this member has ever made, and nothing for any other collection, the table the register already reads whole in `any_parked` and `stage_of_the_name_is_held`; bounded by the swapped names' own history, with no client waiting on a stop",
    ),
    (
        "ended_marks::facts_in",
        "the drop facts of ONE scope id, a prefix range of the 8-byte id: the drops seen for one collection, or for one database, inside tombstone retention, read in the writer's transaction that settles the name or in a read for a test",
    ),
    (
        "ended_marks::register_drops_in",
        "the register's drop rows of ONE logical name, a prefix range of the 8-byte id: the drops the function named as events of one swapped name, read in the writer's transaction that settles it at its commit, in a read for a floor or a removal time, and in a test",
    ),
    (
        "ended_marks::all_ended_ids",
        "the distinct ended ids across `DROP_FACTS` and `ENDED_MARKS`, read whole in a plain read transaction for purge discovery and `ended_ids`: one row per drop seen inside retention or register mark, bounded by drop retention and the register",
    ),
    (
        "ended_marks::high_water",
        "the highest stamp across `DROP_FACTS`, `ENDED_MARKS`, and `REGISTER_DROPS`, read once at open before anything serves to advance the logical clock high-water mark",
    ),
    (
        "ended_marks::scan_expired_drops",
        "the collectible drop facts and marks below the retention cutoff across `DROP_FACTS` and `ENDED_MARKS`, read whole in a plain read transaction by the retention pass: bounded by drop retention",
    ),
    (
        "ended_marks::fold_of_what_is_held",
        "the register's drop rows of ONE logical name and the drop facts of the name and of its database, prefix ranges of the 8-byte id, read in the writer's transaction that settles the name at its commit (`settle`), and in a read for a test",
    ),
    (
        "ended_marks::collect_id",
        "the drop facts of ONE collection id below a cutoff, a prefix range, read in the retention pass's write transaction as the id's tombstone is removed: one id's drops, which that pass removes with the tombstone",
    ),
    (
        "ended_marks::move_database_marks",
        "the ended marks table read whole inside the writer's transaction that records a newer drop of a database, to move the marks that carried the previous one; one row per collection a drop has ended inside retention, the same order as the whole tombstone table that `record_database_tombstone_in` already reads in that transaction for the same purpose",
    ),
    (
        "ended_marks::carried_rows",
        "the three tables of what ended a collection, read whole in the read transaction of a backup (`kimmyd backup`, which serves no client): one row for each drop seen and each id ended inside retention, and for each drop of a swapped name, bounded by the member's own tombstones and register",
    ),
    (
        "ended_marks::check_restored",
        "the consistency check of a restore, inside its write transaction on a temporary store no node has opened: reads the three tables and the tombstones once, bounded by the backup's own contents, with nothing waiting on it",
    ),
    (
        "register::check_restored",
        "the consistency check of a restore, inside its write transaction on a temporary store no node has opened: reads the carried version vector, the register's tables and the collections table once, bounded by the backup's own contents, with nothing waiting on it (ADR-272; Q6.6, unit A)",
    ),
    (
        "remake::find_standing_parent_for_shadow",
        "reads the collections catalogue once (cached per memo on the entries/page path) to check whether a gone vector shadow id belongs to a standing parent collection under Rule 2",
    ),
    (
        "engine::Engine::snapshot_pull_peers",
        "one row per peer a snapshot is under way with, the keys only, as snapshots_to_resume reads them: read once a tick by the cluster layer (ADR-272, unit P)",
    ),
    (
        "backup_register_tests::a_restore_leaves_no_purge_deferral_whatever_the_source_held",
        "test code counting the rows of a table in a store it wrote itself",
    ),
    (
        "database_tombstone::Engine::record_database_drop",
        "the collections table, one row per standing collection in the store, read once inside the database drop's write transaction to mint the drop stamp above every standing collection in that database",
    ),
    (
        "register::a_drop_is_logical",
        "the stage registry, collections table, and parked register events for one name, bounded by the store's collection and stage catalogue, read to decide whether a drop lies above a stage or register event",
    ),
    (
        "register::release_database_drop_in",
        "the parked register information table, bounded by the few register events ahead of their position, read inside the window-release write transaction to release parked database drops at one stamp",
    ),
    (
        "watch::Engine::creation_arrival",
        "the entries stamped at one instant, one per node that stamped there: a seek, not a walk",
    ),
    (
        "faults::Engine::corrupt_oplog_for_test",
        "test support, built only with test-hooks: damages the store on purpose",
    ),
    (
        "faults::Engine::collect_the_oplog_of_for_test",
        "test support, built only with test-hooks: the oplog of a test's own small store, read for one collection's keys",
    ),
    ("divergence::next_probe", "an in-memory set's range, not a table"),
    (
        "engine::Engine::metadata_high_water",
        "the collection registry and the two drop registries, read once at open before anything serves: one row per collection and per tombstone, no documents",
    ),
    (
        "engine::Engine::release_carry_purge_holds_in_txn",
        "inside the grant write transaction: one PURGE_NOT_BEFORE row per pending drop",
    ),
    (
        "ended_marks::carry_table_rows",
        "paged carry walk of a drop-fact or register-drop table, bounded by one snapshot page's byte budget",
    ),
    (
        "ended_marks::never_swapped_drop_facts",
        "reads the drop-facts registry once per whole-database snapshot page: one row per dropped collection",
    ),
    (
        "ended_marks::all_drop_facts_read",
        "reads the drop-facts registry once inside the register detector's read transaction: bounded by collection drop facts within tombstone retention",
    ),
    (
        "ended_marks::all_register_drops_read",
        "reads the register-drops registry once inside the register detector's read transaction: bounded by swapped-name drop events",
    ),
    (
        "register::detector_read_snapshot",
        "reads the register metadata tables once inside the register detector's read transaction: bounded by catalogue and swap-register size, never documents or oplog",
    ),
    (
        "register_detector::read_standing_collections_by_db",
        "reads the small COLLECTIONS metadata table once inside the register state-hash read transaction when both sides are at the cut",
    ),
    (
        "register_detector::read_store_snapshot",
        "reads the collections catalogue once inside the register detector's read transaction to resolve database names: bounded by the collection count",
    ),
    (
        "engine::Engine::remove_discharged_records_from_cursors_in_txn",
        "inside the grant write transaction: iterates the small snapshot progress table (one row per peer)",
    ),
    (
        "register::first_parked_at_or_below",
        "reads the small parked register table once before streaming a backup to refuse covered parked events",
    ),
    (
        "register_repair::Engine::confirm_register_finding_with_bound",
        "inside one confirmation write transaction: iterates the small pending register repair records table for exact-set deduplication",
    ),
    (
        "register_repair::Engine::pending_register_repair_records",
        "reads the small pending register repair records table once: bounded by active confirmed repair records",
    ),
    (
        "register_repair::evaluate_register_repair_grant_in_txn",
        "inside the grant write transaction: iterates the small pending register repair records table to evaluate discharge",
    ),
    (
        "register_repair::read_witnessed_in_write",
        "inside one confirmation write transaction: iterates OPLOG_WITNESSED (one row per cluster origin)",
    ),
    (
        "snapshot::read_register_stage",
        "reads the staged register carry rows once at the last page of a whole-database pull, before applying them in bounded chunks",
    ),
    (
        "snapshot::take_names_options_stage",
        "inside the merge_carry write transaction: drains only the staged names and options rows for the current pull",
    ),
    (
        "engine::Engine::indexes_dropped",
        "the index-drop registry: one row per index dropped within tombstone retention, collected on the same window as the oplog",
    ),
    (
        "engine::Engine::state_held_in",
        "the metadata keys of one prefix: one row per origin a snapshot raised the servable vector over, a few in a cluster, read per pull served",
    ),
    (
        "engine::Engine::state_in_place_in",
        "the metadata keys of one prefix: at most one row beside each of those of state_held_in, read per pull served that lacks some",
    ),
    (
        "engine::Engine::forget_state_in_place_in_txn",
        "the metadata keys of one prefix: the rows of state_in_place_in, read by a rewind and by the retention pass that removes one",
    ),
    (
        "engine::Engine::read_collected_figure_rows_in",
        "the metadata keys of one prefix: one row per origin retention collected entries for, a few in a cluster, read per serve_verdict and open",
    ),
    (
        "vectors::Engine::vector_rescans",
        "the metadata keys of one prefix: one row per collection that owes a scan, read at a start",
    ),
    (
        "key_walk_tests::the_oplog_and_its_arrival_index_hold_the_same_keys",
        "test code reading a store of a hundred rows it wrote itself",
    ),
    (
        "watch::Engine::arrival_tail_start",
        "one row: the first arrival position at or above a target, for the serve walk's bench",
    ),
    (
        "definition_probe::Engine::definition_above_cut",
        "the dropped-index tombstones of one collection: one row per index dropped within retention, read in the probe's one transaction; a definition probe has no per-key loop to budget (B3 half 2)",
    ),
    (
        "refusal_hint::Engine::refusal_hints_in",
        "the refusal hints of one collection: one row per definition this member refused, a handful at the most (B3 half 2)",
    ),
    (
        "refusal_hint::Engine::clear_refusal_hints_in",
        "the refusal hints of one collection, inside the write that buries it: the same handful",
    ),
    (
        "late_drop::Engine::walk_the_shadows_sources",
        "at most one chunk of a thousand vector chunks of one shadow, inside the write that removes those made from what a drop removed; the stop is looked for before each chunk (ADR-231)",
    ),
    (
        "vector_source::visit_run_records_stamped",
        "one document's run of chunks in one shadow, removed ones included, ending at the first key outside the run; read through the writer's transaction that marks, counts or removes for that document, a sweep's commit doing so for at most a thousand documents, and ending early once their records and the records of the vectors it takes with them pass the sweep's byte bound; and a transaction that stores other members' vector rows doing so once for each document they name, after its last row (ADR-231, ADR-239)",
    ),
    (
        "vector_removal::all_records",
        "every removal and refusal record, bounded by the retained oplog window and read offline by `kimmyd restore --until` so rewind sees guard and refusal names of any time",
    ),
    (
        "vector_removal::trim_above",
        "the removal records strictly above a rewind's target, read from the newest end to the first at or below the target and trimmed inside the rewind's offline write transaction",
    ),
    (
        "vectors_owed::read_batch",
        "at most `PAY_BATCH_SIZE` `vectors_owed:` rows from `META`, read in bounded batches during offline restore or at startup before serving",
    ),
    (
        "vectors_owed::Engine::vectors_owed_count",
        "counts pending `vectors_owed:` rows in `META` (inspection/tests; empty during normal serving)",
    ),
    (
        "vector_removal::Engine::vector_removals",
        "inspection: every removal record, as many as the retained window holds, read in one read transaction",
    ),
    (
        "vector_removal::Engine::collect_vector_removals",
        "a prefix of the table, a chunk of at most one oplog chunk of keys to a read transaction and ended at the first record not yet expired, repeated chunk after chunk as the oplog is collected, each chunk removed in a retention write of its own and the stop looked for before each (check_walk)",
    ),
    (
        "empty_collector::Engine::scan_for_empty_sets",
        "retention, a chunk of at most a thousand rows of the vector collections to a read transaction (EMPTY_SET_SCAN_CHUNK), a pass visiting at most EMPTY_SET_SCAN_BUDGET rows and resuming from a cursor at the next; the stop is looked for before each chunk (check_walk), and what a chunk found is removed in a retention write of its own, re-read under it",
    ),
    (
        "vectors::Engine::vector_cleanups_due",
        "bounded batch of at most `limit` pending document cleanups from VECTOR_CLEANUP_DUE, read by the embedding worker where something was committed since it last did, and cleared one transaction per document",
    ),
    (
        "late_drop::Engine::remove_stragglers",
        "at most one chunk of a thousand rows of one collection, ended early by the bytes of those rows and of the held vectors that go with them, inside the write that removes them; the stop is looked for between two chunks (ADR-231)",
    ),
    (
        "docs::WriteScope::for_each_doc_after",
        "inside a write scope, which holds the single writer: close_writes bounds it (ADR-192); \
         `for_each_doc` is it from the start, and the vector writes read one document's chunks \
         with it (ADR-239)",
    ),
    (
        "engine::Engine::all_collections_in",
        "the collection registry: one row per collection, however many documents",
    ),
    (
        "engine::Engine::bury_standing_in_txn",
        "the registry, and one row: whether a database has a collection left",
    ),
    ("engine::Engine::clear_stamp_half", "at open, before the node serves or has a stop to answer"),
    (
        "engine::Engine::collection_range_is_empty",
        "one row of each table: whether anything is left under an id",
    ),
    (
        "engine::Engine::count_probe_reading",
        "the collection registry: one row per collection, however many documents",
    ),
    ("engine::Engine::create_collection_in_txn", "one row of each table: whether an id is free"),
    (
        "collection_names::CollectionNames::load",
        "at open, before the node serves: the collection registry, one row per collection, to seed the in-memory names by id",
    ),
    (
        "collection_names::walk_for_id",
        "the collection registry: one row per collection, however many documents; read only by a lookup by id that was \
         under way while a collection was removed, never once per entry",
    ),
    (
        "engine::Engine::decide_violations_ready",
        "at open, before the node serves or has a stop to answer: the violations table's rows, \
         cleared when its marker is above the oplog's tail",
    ),
    ("engine::Engine::drop_database", "one row: whether a database has a collection left"),
    (
        "engine::Engine::list_collections",
        "the collection registry: one row per collection, however many documents",
    ),
    ("engine::Engine::list_databases", "the database registry: one row per database"),
    (
        "engine::Engine::purge_step",
        "one chunk of DROP_PURGE_CHUNK rows, in a write: close_writes bounds it (ADR-192)",
    ),
    ("engine::Engine::read_versions_in", "a version vector: one row per origin"),
    (
        "digest_probe::Engine::digest_marks_in",
        "the kept digest rows, one row per collection this member holds, bounded by its catalogue (as the probe's own read of the collections table in the same transaction), and the version vector, one row per origin: a digest answer's two sets of origins, and the requester's own (unit DV, ADR-230's 0.62.0 addendum)",
    ),
    (
        "engine::WriteTxn::read_witnessed",
        "the witnessed version vector, once per transaction: one row per origin",
    ),
    (
        "engine::Engine::figure_rows_in",
        "[MINE 33]'s figure rows: at most one per origin of this member's own, and only while an observation stands above its last real entry",
    ),
    (
        "engine::Engine::repair_arrival_index_from_oplog",
        "at open, before the node serves or has a stop to answer",
    ),
    (
        "key_walk_tests::the_verification_walk_repairs_a_pair_the_counts_cannot_see_before_it_records",
        "test code reading a store of forty rows it wrote itself",
    ),
    (
        "key_walk_tests::arrival_positions",
        "test code reading a store of sixteen rows it wrote itself",
    ),
    (
        "key_walk_tests::no_record_is_written_until_the_repair_has_committed",
        "test code reading a store of sixteen rows it wrote itself",
    ),
    (
        "engine::Engine::rebuild_stamp_half_from_positions",
        "at open, before the node serves or has a stop to answer",
    ),
    (
        "engine::Engine::rebuild_version_vector_if_stale",
        "at open, before the node serves or has a stop to answer",
    ),
    (
        "engine::Engine::release_held_under",
        "inside the write that applies a peer's batch: close_writes bounds it (ADR-192)",
    ),
    ("engine::Engine::lower_vectors_in", "`kimmyd rewind`, which runs on a stopped node"),
    ("engine::Engine::snapshots_to_resume", "one row per peer a snapshot is under way with"),
    (
        "register_detector::snapshot_pull_part_applied",
        "one row per peer a snapshot is under way with, read inside the state check's read transaction and stopping at the first that has a page applied",
    ),
    (
        "engine::collection_stands_under",
        "the collection registry: one row per collection, however many documents",
    ),
    (
        "gc::Engine::collections_arrived_after",
        "under retention's writer, the oplog's arrivals after the tail its walk of the log read: the writes that landed during that walk, and no more (ADR-275, B1)",
    ),
    (
        "gc::Engine::remove_oplog_entries",
        "the member's own collections table, one row per collection, read whole inside retention's own write and only where the chunk (at most 1,000 entries) removed a held document change that no token of this member covers: at most once for each chunk, bounded by its catalogue, as check_restored reads the same table; the scan for the next chunk ends at the stop",
    ),
    ("gc::Engine::scan_dropped_indexes", "the dropped-index registry: one row per drop"),
    (
        "gc::Engine::trim_violation_rows",
        "the violations table: one row per retained violation entry, read in a retention pass \
         that serves no client (ADR-200)",
    ),
    (
        "violations_table_tests::in_oplog",
        "test code reading a store of a few dozen rows it wrote itself",
    ),
    (
        "violations_table_tests::in_table",
        "test code reading a store of a few dozen rows it wrote itself",
    ),
    (
        "violations_table_tests::wipe_table",
        "test code emptying the table of a store it wrote itself",
    ),
    (
        "revc_break_tests::definitions",
        "test code reading a store of a few dozen rows it wrote itself",
    ),
    ("revc_break_tests::rows_of", "test code reading a store of a few dozen rows it wrote itself"),
    ("index_entries_tests::entries", "test code counting the few hundred rows it wrote itself"),
    (
        "parked_stop_tests::physical",
        "test code reading the stored rows of one collection of a store it wrote itself: a handful",
    ),
    (
        "young_stamp_model_tests::held_events",
        "test code reading a store of a few dozen rows it wrote itself",
    ),
    (
        "young_stamp_model_tests::old_release_collects",
        "test code reading a store of a few dozen rows it wrote itself",
    ),
    (
        "young_stamp_model_tests::rows",
        "test code reading a store of a few dozen rows it wrote itself",
    ),
    (
        "index::clear_index_entries_upto",
        "walks the walk table its caller opened, so its caller's WalkStop decides: in_write \
         for a drop, a rebuild or a migration, which close_writes bounds (ADR-192), and the \
         build's own for a superseded definition's clear, which stops with the build",
    ),
    (
        "live_walk::run",
        "at open, before the node serves: chunked, each chunk committed, and it looks for the \
         stop itself every 256 rows and at each chunk boundary, ending at the cursor it \
         committed (B3 design 5)",
    ),
    (
        "modify::scan_until",
        "inside a filtered write's transaction (find_and_modify, update and delete when no index \
         serves the filter, and a multikey range's fallback, in every chunk): close_writes \
         bounds it (ADR-192), and each candidate it passes ticks the request's deadline",
    ),
    (
        "missing::remove_collection_chunk",
        "at most the purge chunk's rows left over (DROP_PURGE_CHUNK, a thousand, less what the chunk already removed) of one collection, in the one write of `purge_step`: close_writes bounds it (ADR-192), and the stop lands between chunks, where `warm_purge_chunk` has read ahead stop-aware",
    ),
    (
        "loss_pending::any",
        "a range of one document's parked rows, stopped at the first: the read every write of a field row pays \
         before it folds",
    ),
    (
        "loss_pending::fold_into",
        "a range of one document's parked rows, inside the write that gives the document a row: the rows a \
         document can have parked are its loss entries of the last emission window, and close_writes bounds \
         the write (ADR-192)",
    ),
    (
        "loss_pending::expire",
        "the retention pass's removal of parked rows whose window has closed, in one write: the table holds at \
         most the loss entries of the last emission window of documents with no row, and close_writes bounds \
         the write (ADR-192)",
    ),
    (
        "gc::Engine::expire_parked_loss_records",
        "the retention pass's read of the parked table for a row whose window has closed, in a read \
         transaction that holds no writer, before it asks for one: the table is the loss entries of the last \
         emission window of documents with no row",
    ),
    (
        "loss_pending::remove_above",
        "a rewind's removal of the parked records of the entries it discards, in the rewind's one write: the \
         table holds at most the loss entries of the last emission window of documents with no row, and \
         close_writes bounds the write (ADR-192)",
    ),
    (
        "loss_pending::remove_collection_chunk",
        "at most the purge chunk's removals (what `purge_step` has left of DROP_PURGE_CHUNK) of one collection's \
         parked records, in the one write of `purge_step`: close_writes bounds it (ADR-192)",
    ),
    (
        "loss_pending::Engine::rebuild_loss_pending_if_needed",
        "at open, before the node serves, once for a store that has not built the table (a restored one, which \
         skips the marker): the oplog from the start of the largest emission window of any field collection \
         upward, each entry judged on its nine-byte header and only a loss record read, so the walk is the oplog's \
         tail of one retention window and not its length",
    ),
    (
        "loss_lifecycle_tests::parked_rows",
        "test code counting the parked rows of a store of a few rows it wrote itself",
    ),
    (
        "loss_apply_tests::parked_rows",
        "test code counting the parked rows of a store of a few rows it wrote itself",
    ),
    (
        "loss_entry_tests::a_loss_record_for_a_collection_that_is_not_a_field_collection_is_ignored",
        "test code counting the parked rows of a store of a few rows it wrote itself",
    ),
    (
        "purge::Engine::owed_purges",
        "the dropped registry, and one row per drop: whether rows are left",
    ),
    (
        "purge::Engine::rows_under",
        "test support for the purger: nothing that runs while serving calls it",
    ),
    ("rewind::Engine::rewind_to_with", "`kimmyd rewind`, which runs on a stopped node"),
    (
        "rewind::Engine::plan_field_documents",
        "only `rewind_to` calls it, which is `kimmyd restore --until`: it opens the file the restore has just written, offline, before any node serves it, so there is no live engine to hold up and no stop to honour (the entry above)",
    ),
    (
        "snapshot::Engine::collection_states",
        "the collection registry: one row per collection, however many documents",
    ),
    (
        "watch::Engine::read_arrival_from",
        "at most `limit` entries; test support, which no stream reads through",
    ),
    (
        "containment::Engine::load_newest_epochs",
        "the newest epochs: one row per node id this member has verified in a handshake, read once, in the read transaction at the end of an open, before the member serves (ADR-274)",
    ),
    (
        "checkpoint_sync/pages::Pages::cut_out",
        "no table: the pieces of the file held in memory, those that one write of redb's covers",
    ),
    (
        "checkpoint_sync/pages::Pages::copy_to",
        "no table: the pieces of the file held in memory, those that one read of redb's covers",
    ),
    (
        "checkpoint_sync/tests/mod::contents",
        "test code reading a store of at most 600 rows it wrote itself",
    ),
    (
        "checkpoint_sync/tests/mod::Store::after_a_kill",
        "test code reading a store of at most 600 rows it wrote itself",
    ),
    (
        "checkpoint_sync/tests/mod::Store::puts_and_removes",
        "no table: one entry of the test's own map of the rows it wrote",
    ),
    (
        "combiner::probe_existing_for_insert",
        "the first row at or after the id that a document is inserted under, in the insert's write",
    ),
    (
        "combined_mutation_tests::stored",
        "test code reading a store of a few dozen rows it wrote itself",
    ),
    (
        "arrival_position_tests::arrival_rows",
        "test code reading the arrival index of a store of a few rows it wrote itself",
    ),
    (
        "fresh_record_tests::entry_versions",
        "test code reading the log of a store of a few rows it wrote itself",
    ),
    (
        "retention_record_tests::positions",
        "test code reading the arrival index of a store of a few rows it wrote itself",
    ),
    (
        "retention_record::removed_since",
        "the first row of the retention record only, in META, read in a change stream's batch transaction (fault 18)",
    ),
    (
        "retention_record::record",
        "the latest rows of the retention record, in META, read back from the end while the new pass's position equals or exceeds them; every row it reads but the last is removed, so the record stays a short falling chain (fault 18)",
    ),
];

/// The API guard's walks that are writes: bounded by `close_writes`, which
/// waits for a write in progress up to its cap and then refuses a clean exit
/// (ADR-192). Every other entry there names a function in
/// [`STOP_AWARE_WALKS`].
const WRITES: &[&str] = &[
    "apply_peer_batch_into",
    "apply_peer_batch",
    "create_collection",
    "drop_collection",
    "drop_database",
    "drop_index_stamped",
    "configure_vectors",
    "disable_vectors",
    // A filter's match, run inside the write transaction that commits it: with an
    // index, the gather of its range's keys is a stop-aware walk (`index::scan_table`,
    // covered by the every-row test in `walk.rs`); with none, the whole collection
    // (`modify::scan_until`).
    "modify_where",
    "find_and_modify",
    // The same two for one document, which may share a transaction with other
    // requests (ADR-301): the walk is the same `modify::scan_until`.
    "modify_first",
    "find_and_modify_first",
];

/// Public walks that iterate no table themselves, and the function each
/// walks through, as `(Type::function, what its body calls)`: followed
/// until a [`STOP_AWARE_WALKS`] entry.
const DELEGATES: &[(&str, &str)] = &[
    ("docs::Engine::for_each_doc", "Engine::for_each_doc_after"),
    ("docs::Engine::live_unique_violations", "Engine::live_unique_violations_from_table"),
    ("docs::Engine::for_each_doc_after", "Engine::for_each_record_after"),
    ("docs::Engine::for_each_doc_or_undecodable", "Engine::for_each_doc_or_undecodable_in"),
    (
        "flushed_reads::Engine::for_each_flushed_doc_or_undecodable",
        "Engine::for_each_doc_or_undecodable_in",
    ),
    // The stamp-only form of the walk that hands the visitor each document's version identity.
    ("docs::Engine::for_each_record_after", "Engine::for_each_version_after"),
    ("docs::Engine::count", "Engine::for_each_doc"),
    ("index::Engine::visit_index_candidates", "Engine::visit_index_candidates_held"),
    ("index::Engine::visit_index_candidates_held", "Engine::visit_index_candidates_versioned_held"),
    (
        "index::Engine::visit_index_candidates_versioned_held",
        "Engine::visit_index_candidates_keyed_versioned_held",
    ),
    ("index::Engine::visit_index_candidates_keyed_versioned_held", "Walk::in_index_order"),
    ("index::Engine::create_index_with", "Engine::create_index_inner"),
    // The build of an index: the one backfill, which the client's and the peer's creation (and the register's join) all call.
    ("index::Engine::create_index_inner", "Engine::backfill_index_in_txn"),
    // An index's unkeyed run.
    ("index::Engine::unkeyed_count", "holders_of"),
    // A shadow collection's vectors, decoded from its documents.
    ("vectors::Engine::for_each_vector", "Engine::for_each_doc"),
    ("vectors::Engine::for_each_vector_raw", "Engine::scan_vectors_and_hydrate"),
    // The oplog window a peer is served, in each of its forms. The last one
    // reads by the arrival index's keys or linearly, both stop-aware; the
    // linear walk is named because every window can end up in it.
    ("sync::Engine::entries_for_peer", "Engine::entries_for_peer_holding"),
    ("sync::Engine::entries_for_peer_holding", "Engine::entries_for_peer_marked"),
    ("sync::Engine::entries_for_peer_marked", "Engine::entries_for_peer_counting"),
    ("sync::Engine::entries_for_peer_within", "Engine::entries_for_peer_counting"),
    ("sync::Engine::entries_for_peer_refit", "Engine::entries_for_peer_counting"),
    ("sync::Engine::entries_for_peer_counting", "Engine::read_oplog_linear_in"),
    // The window webhook delivery and durable cursors are handed from.
    ("sync::Engine::entries_for_delivery", "Engine::entries_for_delivery_passing"),
    ("sync::Engine::entries_for_delivery_passing", "Engine::entries_for_delivery_in"),
    ("sync::Engine::entries_for_delivery_bounded", "Engine::entries_for_delivery_in"),
    ("sync::Engine::entries_for_delivery_in", "Engine::read_oplog_linear_decoding"),
    // The oplog read from a position, in each of its forms.
    ("watch::Engine::read_oplog_from", "Engine::read_oplog_from_where"),
    ("watch::Engine::read_oplog_from_where", "Engine::read_oplog_from_skipping"),
    ("watch::Engine::read_oplog_from_skipping", "Engine::read_oplog_budgeted"),
    ("watch::Engine::read_oplog_budgeted", "Engine::read_oplog_linear_in"),
    ("watch::Engine::read_oplog_linear_in", "Engine::read_oplog_linear_decoding"),
];

/// Functions that open a table with `WalkStop::in_write()`, whose walks do
/// not stop: each must be inside a write transaction, which `close_writes`
/// bounds (ADR-192). A read path that used it would be a walk that ignores
/// the stop, so every use is listed here.
const IN_WRITE_SITES: &[&str] = &[
    // A write's index maintenance: its unique checks. `maintain` and the
    // rewind's form are one body, `maintain_local`; batched inserts reuse one
    // handle opened lazily in `BulkWriteTables::plan_indexes_for_insert`, and
    // a replicated run one opened lazily in `ReplicatedTables`.
    "index::maintain_local",
    "index::maintain_remote",
    "engine::BulkWriteTables::plan_indexes_for_insert",
    "replicated_tables::open_index_entries",
    // An index drop's removal of its entries, in the drop's write.
    "index::Engine::drop_index_inner",
];

/// Loops that do not iterate a table, each of which must call `check_walk(`,
/// as `(file under crates/, function)`.
const CHECKED_LOOPS: &[(&str, &str)] = &[
    // The three passes of an HNSW build, over vectors already read.
    ("kimmy-vector/src/index.rs", "insert"),
    ("kimmy-vector/src/index.rs", "link_cut_off"),
    ("kimmy-vector/src/index.rs", "bridges"),
    // A local model's embedding, which holds the worker's engine while it runs.
    ("kimmy-vector/src/worker.rs", "EmbeddingWorker::call_provider"),
];

/// A line with string and character literals and a trailing `//` comment
/// blanked, so that brackets and names inside them are not read as code.
/// `in_string` carries a literal that runs on to the next line.
fn code_of(line: &str, in_string: &mut bool) -> String {
    let mut out = String::with_capacity(line.len());
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        if !*in_string && c == '\'' {
            // `'x'` and `'\x'` are characters; `'a` alone is a lifetime.
            let ahead: Vec<char> = chars.clone().take(3).collect();
            let skip = match ahead.as_slice() {
                ['\\', _, '\'', ..] => 3,
                [_, '\'', ..] => 2,
                _ => 0,
            };
            for _ in 0..skip {
                chars.next();
            }
            out.push_str(&" ".repeat(skip + 1));
            continue;
        }
        if *in_string {
            match c {
                '\\' => {
                    chars.next();
                    out.push_str("  ");
                }
                '"' => {
                    *in_string = false;
                    out.push('"');
                }
                _ => out.push(' '),
            }
            continue;
        }
        match c {
            '"' => {
                *in_string = true;
                out.push('"');
            }
            '/' if chars.peek() == Some(&'/') => break,
            _ => out.push(c),
        }
    }
    out
}

/// One function of production code: its name, qualified by the type whose
/// `impl` holds it (`Engine::for_each_doc`), its lines as written, the same
/// lines as code only, and each one's number.
struct Function {
    name: String,
    text: Vec<String>,
    code: Vec<String>,
    /// Each line's number in the file: a `#[cfg(test)]` statement inside
    /// the function is left out of `text` and `code`, so an offset from
    /// `line` would drift past it.
    numbers: Vec<usize>,
}

/// The type an `impl` line is for: `Walk` for `impl<'t> Walk<'t> {`, and
/// `WriterHold` for `impl Drop for WriterHold<'_> {`.
fn implements(code: &str) -> Option<String> {
    let rest = code.trim_start().strip_prefix("impl")?;
    if !(rest.starts_with(' ') || rest.starts_with('<')) {
        return None;
    }
    // Past the impl's own generics.
    let mut rest = rest;
    if rest.starts_with('<') {
        let mut depth = 0;
        for (i, c) in rest.char_indices() {
            match c {
                '<' => depth += 1,
                '>' => depth -= 1,
                _ => {}
            }
            if depth == 0 {
                rest = &rest[i + 1..];
                break;
            }
        }
    }
    let start = 0;
    let target = rest[start..].rsplit(" for ").next().unwrap().trim();
    // The type's own name: `Engine` for `crate::Engine`, `Walk` for `Walk<'t>`.
    let path = target.split(['<', ' ', '{']).next().unwrap_or("");
    let last = path.rsplit("::").next().unwrap_or("");
    let name: String = last.chars().take_while(|c| c.is_alphanumeric() || *c == '_').collect();
    (!name.is_empty()).then_some(name)
}

/// The name a line declares a function by, if it does.
fn declares(code: &str) -> Option<String> {
    let at = code.find("fn ")?;
    let before = &code[..at];
    if !before.chars().all(|c| c.is_whitespace())
        && !["pub ", "pub(crate) ", "pub(super) ", "const ", "async ", "unsafe "]
            .iter()
            .any(|p| before.trim_start().starts_with(p.trim_end()))
    {
        return None;
    }
    let rest = &code[at + 3..];
    let name: String = rest.chars().take_while(|c| c.is_alphanumeric() || *c == '_').collect();
    (!name.is_empty()).then_some(name)
}

/// A `#[cfg(test)]` item that is being skipped.
#[derive(Default)]
struct TestItem {
    /// Its brackets that are still open.
    open: i64,
    /// A `where` was read, so a comma ends a bound and not the item.
    bounds: bool,
}

impl TestItem {
    /// Read the item's next line, `code`, and say whether the item ends on it: at
    /// a `;`, a `,` or a closing brace outside all brackets of its own, or ahead
    /// of the bracket that closes what it stands in.
    fn ends_on(&mut self, code: &str) -> bool {
        for c in code.chars() {
            match c {
                '(' | '[' | '{' => self.open += 1,
                ')' | ']' | '}' => self.open -= 1,
                _ => {}
            }
        }
        self.bounds |= code == "where";
        let comma = !self.bounds && code.ends_with(',');
        self.open < 0 || (self.open == 0 && (comma || code.ends_with([';', '}'])))
    }
}

/// Every function in `body` that is not test code, the innermost owning each
/// line. A `#[cfg(test)]` item is skipped whole, to its own end ([`TestItem`]):
/// a module, a function, a field, a statement or an arm of a match.
fn functions(body: &str) -> Vec<Function> {
    let lines: Vec<&str> = body.lines().collect();
    let mut out: Vec<Function> = Vec::new();
    // (index into `out`, depth at which its body opened)
    let mut open: Vec<(usize, i64)> = Vec::new();
    let mut depth = 0i64;
    let mut in_string = false;
    let mut skipping: Option<TestItem> = None;
    let mut test_gate = false;
    let mut pending: Option<usize> = None;
    // (type, depth at which its impl opened), and an impl line not yet opened.
    let mut impls: Vec<(String, i64)> = Vec::new();
    let mut pending_impl: Option<String> = None;
    for (n, line) in lines.iter().enumerate() {
        let code = code_of(line, &mut in_string);
        let trimmed = code.trim();
        if skipping.is_none() && trimmed == "#[cfg(test)]" {
            test_gate = true;
            continue;
        }
        if test_gate && !trimmed.starts_with("#[") && !trimmed.is_empty() {
            test_gate = false;
            skipping = Some(TestItem::default());
        }
        if skipping.is_none()
            && open.is_empty()
            && let Some(ty) = implements(&code)
        {
            pending_impl = Some(ty);
        }
        if skipping.is_none()
            && let Some(name) = declares(&code)
            && !trimmed.ends_with(';')
        {
            let name = match impls.last() {
                Some((ty, _)) if open.is_empty() => format!("{ty}::{name}"),
                _ => name,
            };
            out.push(Function { name, text: Vec::new(), code: Vec::new(), numbers: Vec::new() });
            pending = Some(out.len() - 1);
        }
        if skipping.is_none() {
            if let Some((i, _)) = open.last() {
                out[*i].text.push((*line).to_string());
                out[*i].code.push(code.clone());
                out[*i].numbers.push(n + 1);
            } else if let Some(i) = pending {
                out[i].text.push((*line).to_string());
                out[i].code.push(code.clone());
                out[i].numbers.push(n + 1);
            }
        }
        for c in code.chars() {
            match c {
                '{' => {
                    depth += 1;
                    if let Some(i) = pending.take() {
                        open.push((i, depth));
                    } else if let Some(ty) = pending_impl.take() {
                        impls.push((ty, depth));
                    }
                }
                '}' => {
                    if open.last().is_some_and(|(_, d)| *d == depth) {
                        open.pop();
                    }
                    if impls.last().is_some_and(|(_, d)| *d == depth) {
                        impls.pop();
                    }
                    depth -= 1;
                }
                _ => {}
            }
        }
        if skipping.as_mut().is_some_and(|item| item.ends_on(trimmed)) {
            skipping = None;
        }
    }
    out
}

/// Where `code`, one function's code joined, iterates a table: a `range`, an
/// `iter()` whose result is a `Result`, or a `retain` that returns one.
fn iterations(f: &Function) -> Vec<usize> {
    // The names this function binds a table to, from any way of opening one.
    let tables: Vec<String> = f
        .code
        .iter()
        .filter(|l| l.contains("open_table(") || l.contains("open_walk_table"))
        .filter_map(|l| {
            let rest = l.trim_start().strip_prefix("let ")?;
            let rest = rest.strip_prefix("mut ").unwrap_or(rest);
            let name: String =
                rest.chars().take_while(|c| c.is_alphanumeric() || *c == '_').collect();
            (!name.is_empty()).then_some(name)
        })
        .collect();
    let mut found = Vec::new();
    for (i, line) in f.code.iter().enumerate() {
        let next = f.code.get(i + 1).map_or("", |l| l.trim_start());
        let ranges = line.contains(".range(") || line.contains(".range::<");
        // Called as a path: `ReadableTable::iter(&t)`, `ReadableTable::range(&t, ..)`.
        let path = line.contains("::iter(") || line.contains("::range(");
        // A table's `iter` returns a `Result`, which a slice's does not, so
        // what follows it says which it was; and any `iter` on a name bound
        // to a table is one.
        let iter = line.match_indices(".iter()").any(|(at, _)| {
            let after = line[at + ".iter()".len()..].trim_start();
            let on_table = tables.iter().any(|t| line[..at].trim_end().ends_with(t.as_str()));
            let result = |s: &str| {
                ['?'].iter().any(|c| s.starts_with(*c))
                    || [".map_err", ".expect(", ".unwrap(", ".unwrap_or", ".ok()"]
                        .iter()
                        .any(|m| s.starts_with(m))
            };
            on_table || result(after) || (after.is_empty() && result(next))
        });
        let retains = (line.contains(".retain(") || line.contains(".retain_in("))
            && line.trim_end().ends_with(")?;");
        if ranges || path || iter || retains {
            found.push(f.numbers[i]);
        }
    }
    found
}

/// The swallows a stop-aware walk may not make, unless marked.
const SWALLOWS: [&str; 11] = [
    ".ok()",
    ".flatten()",
    "Result::ok",
    "let Ok(",
    // `let Some(Ok(r)) = rows.next() else`, `if let Some(Ok(..))`: the
    // stop's `Some(Err(..))` falls to the other arm.
    "Some(Ok(",
    "Result::is_ok",
    "filter_map(Result",
    ".is_ok()",
    "take_while",
    "unwrap_or",
    // Counting rows counts the stop's error as one more row.
    ".count()",
];

/// The crate's source files at any depth, by their path below `src` without
/// `.rs`, but for `walk.rs`: the wrapper itself, whose iterations are the
/// checked ones.
fn source_files() -> Vec<(String, std::path::PathBuf)> {
    fn read(dir: &Path, below: &str, out: &mut Vec<(String, std::path::PathBuf)>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_string_lossy().to_string();
            if path.is_dir() {
                read(&path, &format!("{below}{name}/"), out);
            } else if let Some(stem) = name.strip_suffix(".rs") {
                out.push((format!("{below}{stem}"), path));
            }
        }
    }
    let mut out = Vec::new();
    read(&Path::new(env!("CARGO_MANIFEST_DIR")).join("src"), "", &mut out);
    out.retain(|(stem, _)| stem != "walk");
    out.sort();
    out
}

/// The fields and tuple variants of the storage crate that hold a walk
/// table's rows, `rows: Rows<..>` and `Held(Rows<..>)`: a walk kept across
/// calls, a step at a time, whose rows are a walk's as much as a `range`'s.
fn rows_holders() -> Vec<String> {
    let mut out = Vec::new();
    for (_, path) in source_files() {
        let body = std::fs::read_to_string(&path).unwrap();
        for line in body.lines() {
            let trimmed = line.trim_start();
            let name: String =
                trimmed.chars().take_while(|c| c.is_alphanumeric() || *c == '_').collect();
            let rest = &trimmed[name.len()..];
            if !name.is_empty() && (rest.starts_with(": Rows<") || rest.starts_with("(Rows<")) {
                out.push(name);
            }
        }
    }
    out
}

/// Where `f` takes a row from one of `holders`: `self.rows.next()`, or
/// `marks.next()` after matching `Phase::Held(marks)`.
fn held_rows_taken(f: &Function, holders: &[String]) -> Vec<usize> {
    let mut names: Vec<String> = Vec::new();
    for code in &f.code {
        for holder in holders {
            names.push(format!(".{holder}"));
            // A variant's binding: `SeekPhase::Held(marks) =>`.
            for (at, _) in code.match_indices(&format!("::{holder}(")) {
                let rest = &code[at + holder.len() + 3..];
                let bound: String =
                    rest.chars().take_while(|c| c.is_alphanumeric() || *c == '_').collect();
                if !bound.is_empty() {
                    names.push(bound);
                }
            }
        }
    }
    let mut found = Vec::new();
    for (i, code) in f.code.iter().enumerate() {
        let takes = names.iter().any(|n| {
            [".next()", ".next_back()"].iter().any(|next| {
                code.match_indices(&format!("{n}{next}")).any(|(at, _)| {
                    n.starts_with('.')
                        || !code[..at]
                            .ends_with(|c: char| c.is_alphanumeric() || c == '_' || c == '.')
                })
            })
        });
        if takes {
            found.push(f.numbers[i]);
        }
    }
    found
}

fn storage_functions() -> Vec<(String, Function)> {
    let mut out = Vec::new();
    for (stem, path) in source_files() {
        let body = std::fs::read_to_string(&path).unwrap();
        out.extend(functions(&body).into_iter().map(|f| (stem.clone(), f)));
    }
    out
}

#[test]
fn every_walk_of_the_store_stops_or_says_why_it_need_not() {
    let mut problems = Vec::new();
    let mut walking: BTreeMap<String, (Vec<usize>, &Function)> = BTreeMap::new();
    let all = storage_functions();
    let holders = rows_holders();
    for (file, f) in &all {
        let mut found = iterations(f);
        found.extend(held_rows_taken(f, &holders));
        if !found.is_empty() {
            walking.insert(format!("{file}::{}", f.name), (found, f));
        }
    }
    let bounded: BTreeMap<&str, &str> = BOUNDED_READS.iter().copied().collect();
    for (key, (lines, _)) in &walking {
        let listed = STOP_AWARE_WALKS.contains(&key.as_str()) as u8
            + bounded.contains_key(key.as_str()) as u8;
        if listed != 1 {
            problems.push(format!(
                "{key} iterates a table (lines {lines:?}) and is listed {listed} times: make it \
                 stop-aware and list it in STOP_AWARE_WALKS, or list it once in BOUNDED_READS \
                 with why it cannot hold a stop up"
            ));
        }
    }
    for key in STOP_AWARE_WALKS.iter().chain(bounded.keys()) {
        if !walking.contains_key(*key) {
            problems.push(format!("{key} is listed but iterates no table; remove it"));
        }
    }
    for key in STOP_AWARE_WALKS {
        let Some((lines, f)) = walking.get(*key) else { continue };
        problems.extend(walk_problems(key, f, lines));
    }
    assert!(problems.is_empty(), "{} problem(s):\n  {}", problems.len(), problems.join("\n  "));
}

/// Whether `name` stands whole at `at` in `code`, not inside a longer name.
fn whole_word_at(code: &str, at: usize, name: &str) -> bool {
    let word = |c: char| c.is_alphanumeric() || c == '_';
    !code[..at].ends_with(word) && !code[at + name.len()..].starts_with(word)
}

/// The names `f` binds a table's rows to before it walks them:
/// `let mut rows = t.range(..)?`.
fn iterator_names(f: &Function, iterating: &[usize]) -> Vec<String> {
    let ident = |s: &str| -> String {
        s.chars().take_while(|c| c.is_alphanumeric() || *c == '_').collect()
    };
    (0..f.code.len())
        .filter(|&i| iterating.contains(&f.numbers[i]))
        .filter_map(|i| {
            let rest = f.code[i].trim_start().strip_prefix("let ")?;
            let name = ident(rest.strip_prefix("mut ").unwrap_or(rest));
            (!name.is_empty()).then_some(name)
        })
        .collect()
}

/// Iterator adapters that read a row's `Err` as something else: the end
/// (`.nth(0).is_none()`, `.peek().is_none()`, `.last()`), a row that does not
/// match (`.any(..)`, `.find(..)`, `.filter(..)`), or nothing (`.flat_map`).
const ROW_ADAPTERS: [&str; 11] = [
    ".nth(",
    ".peek",
    ".last()",
    ".any(",
    ".all(",
    ".find(",
    ".position(",
    ".filter(",
    ".flat_map(",
    ".skip_while(",
    ".map_while(",
];

/// The rows a stop-aware walk binds, as `(index into its code, name)`: the
/// pattern of a `for` over a table's `range` or `iter` (`iterating`, from
/// [`iterations`]), or over a name bound to one, and a `Some(row) =` taken
/// from `.next()` or `.next_back()`.
fn row_bindings(f: &Function, iterating: &[usize]) -> Vec<(usize, String)> {
    let ident = |s: &str| -> String {
        s.chars().take_while(|c| c.is_alphanumeric() || *c == '_').collect()
    };
    let flagged = |i: usize| iterating.contains(&f.numbers[i]);
    let iterators = iterator_names(f, iterating);
    let mut out = Vec::new();
    for (i, code) in f.code.iter().enumerate() {
        let trimmed = code.trim_start();
        if let Some(rest) = trimmed.strip_prefix("for ") {
            let name = ident(rest);
            let over = rest.split_once(" in ").map_or("", |(_, over)| over.trim_start());
            // The header up to its `{`, which rustfmt may break over lines.
            let mut header = i;
            while header + 1 < f.code.len() && !f.code[header].trim_end().ends_with('{') {
                header += 1;
            }
            let over_rows = (i..=header).any(flagged)
                || iterators
                    .iter()
                    .any(|t| ident(over) == *t || over.starts_with(&format!("&mut {t}")));
            if !name.is_empty() && over_rows {
                out.push((i, name));
            }
        }
        for (at, _) in code.match_indices("Some(") {
            let name = ident(&code[at + "Some(".len()..]);
            let after = &code[at + "Some(".len() + name.len()..];
            if !name.is_empty()
                && after.starts_with(") =")
                && (after.contains(".next()") || after.contains(".next_back()"))
            {
                out.push((i, name));
            }
        }
    }
    out
}

/// What is wrong with one stop-aware walk, `f`, listed as `key`, whose
/// table iterations are on `iterating`.
fn walk_problems(key: &str, f: &Function, iterating: &[usize]) -> Vec<String> {
    let mut problems = Vec::new();
    let iterators = iterator_names(f, iterating);
    let takes_walk_table = f.code.iter().any(|l| l.contains("WalkTable<"));
    let marked = |i: usize| {
        f.text[i].contains("// not a row:")
            || i.checked_sub(1).is_some_and(|p| f.text[p].trim_start().starts_with("// not a row:"))
    };
    for (i, code) in f.code.iter().enumerate() {
        let at = f.numbers[i];
        // `txn.open_table(..)`, and redb's called by path:
        // `ReadTransaction::open_table(&txn, ..)`.
        if code.contains("open_table(") || code.contains("open_untyped_table(") {
            problems.push(format!(
                "{key}:{at}: opens a table with open_table; a stop-aware walk opens every table \
                 with open_walk_table"
            ));
        }
        let plain = (code.contains("ReadableTable") && !takes_walk_table)
            || (["ReadOnlyTable<", "redb::Table<", "capture::Table<"]
                .iter()
                .any(|t| code.contains(t))
                && !code.contains("WalkTable<"));
        if plain {
            problems
                .push(format!("{key}:{at}: takes a plain redb table; pass a WalkTable instead"));
        }
        if marked(i) {
            continue;
        }
        // A walk propagates the stop; one that names it has found a way to
        // end without it, and an arm for an `Err` is a swallow however it is
        // spelled: `Err(_) => break`, `Err(e) => return Ok(None)`.
        if code.contains("Stopping(") || (code.contains("Err(") && code.contains("=>")) {
            problems.push(format!(
                "{key}:{at}: a stop-aware walk handles the stop or an Err itself; propagate it \
                 with `?`, or say `// not a row: <what it is>` on the line or the one above"
            ));
        }
        if let Some(s) = SWALLOWS.iter().find(|s| code.contains(*s)) {
            problems.push(format!(
                "{key}:{at}: `{s}` in a stop-aware walk can drop the stop's Err; propagate it, \
                 or say `// not a row: <what it is>` on the line or the one above"
            ));
        }
        // An adapter on a table's rows, straight off the `range` or on a
        // name bound to them.
        let on_rows = iterating.contains(&at)
            || iterators.iter().any(|t| {
                code.match_indices(&format!("{t}.")).any(|(pos, _)| whole_word_at(code, pos, t))
            });
        if on_rows && let Some(a) = ROW_ADAPTERS.iter().find(|a| code.contains(*a)) {
            problems.push(format!(
                "{key}:{at}: `{a}` on a table's rows reads the stop's Err as the end or as a row \
                 that does not match; walk the rows and take each with `?`"
            ));
        }
        // A row taken by hand is `Option<Result<..>>`: its `Err` goes
        // through `?` at once, or into a binding held to the rule below.
        // `match rows.next() { Some(Ok(r)) => .., _ => break }` is the stop
        // read as the end.
        for next in [".next()", ".next_back()"] {
            for (pos, _) in code.match_indices(next) {
                let bound = code[..pos].contains("Some(") && code[..pos].contains(") =");
                let through = code[pos + next.len()..].starts_with(".transpose()?");
                if !bound && !through {
                    problems.push(format!(
                        "{key}:{at}: a row taken with `{next}` must be `{next}.transpose()?` or \
                         bound as `Some(row) = ..{next}`, so its stop is not read as the end"
                    ));
                }
            }
        }
    }
    // Every use of a row goes through `?`, where its `Err`, the stop, is
    // propagated: `match row { Ok(r) => r, _ => break }`, `if let Ok(r) =
    // row`, `row.map_err(..)` or handing the row on all get past the rest.
    for (bound_at, name) in row_bindings(f, iterating) {
        let mut depth = 0i64;
        for (i, code) in f.code.iter().enumerate().skip(bound_at) {
            // The name bound again, `let entry = decode(..)?` after
            // `let (k, v) = entry?`: only what binds it is still the row.
            let rebound = i > bound_at
                && [format!("let {name} "), format!("let mut {name} ")]
                    .iter()
                    .any(|l| code.trim_start().starts_with(l.as_str()));
            let uses = match rebound {
                true => code.split_once('=').map_or("", |(_, rhs)| rhs),
                false => code.as_str(),
            };
            if i > bound_at && !marked(i) {
                for (pos, _) in uses.match_indices(name.as_str()) {
                    let method = uses[..pos].ends_with('.');
                    if whole_word_at(uses, pos, &name)
                        && !method
                        && !uses[pos + name.len()..].starts_with('?')
                    {
                        problems.push(format!(
                            "{key}:{}: the row `{name}` is used without `?`; a row's Err is the \
                             stop, so take it as `{name}?`, or say `// not a row:` and why",
                            f.numbers[i]
                        ));
                    }
                }
            }
            for c in code.chars() {
                match c {
                    '{' => depth += 1,
                    '}' => depth -= 1,
                    _ => {}
                }
            }
            // Out of the block the binding was made in, or rebound.
            if depth < 0 || rebound {
                break;
            }
        }
    }
    problems
}

#[test]
fn the_walks_the_api_counts_are_stop_aware_or_writes() {
    let guard =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../kimmy-api/tests/walks_leave_the_worker.rs");
    let body = std::fs::read_to_string(guard).unwrap();
    let start = body.find("const WALKS").expect("the API guard's WALKS");
    let end = start + body[start..].find("];").unwrap();
    let all = storage_functions();
    // An entry is `".name(`, one function, or `".name"` with no bracket, a
    // prefix naming every storage function that begins with it: a family
    // such as `entries_for_peer_*` is counted as one, and each member of it
    // is held to the rule here.
    let mut names: Vec<String> = Vec::new();
    let mut problems: Vec<String> = Vec::new();
    for entry in body[start..end].lines().filter_map(|l| l.trim().strip_prefix("\".")) {
        let entry = entry.split('"').next().unwrap();
        match entry.split_once('(') {
            Some((name, _)) => names.push(name.to_string()),
            None => {
                let mut family: Vec<String> = all
                    .iter()
                    .map(|(_, f)| f.name.rsplit("::").next().unwrap().to_string())
                    .filter(|n| n.starts_with(entry))
                    .collect();
                family.sort();
                family.dedup();
                if family.is_empty() {
                    problems.push(format!("{entry}: the prefix names no storage function"));
                }
                names.extend(family);
            }
        }
    }
    assert!(names.len() > 10, "read the API guard's walks: {names:?}");
    let body_of = |key: &str| {
        all.iter()
            .find(|(file, f)| format!("{file}::{}", f.name) == key)
            .map(|(_, f)| f.code.join("\n"))
    };
    // A delegate's name is `Type::function`; find it in any file.
    let resolve = |named: &str| {
        all.iter().find(|(_, f)| f.name == named).map(|(file, f)| format!("{file}::{}", f.name))
    };
    let stop_aware_by = |name: &str| -> Result<(), String> {
        let mut key = match STOP_AWARE_WALKS.iter().find(|k| k.ends_with(&format!("::{name}"))) {
            Some(_) => return Ok(()),
            None => DELEGATES
                .iter()
                .find(|(k, _)| k.ends_with(&format!("::{name}")))
                .map(|(k, _)| (*k).to_string())
                .ok_or(format!("{name}: neither stop-aware, a write, nor a delegate"))?,
        };
        for _ in 0..DELEGATES.len() + 1 {
            if STOP_AWARE_WALKS.contains(&key.as_str()) {
                return Ok(());
            }
            let (_, through) = DELEGATES
                .iter()
                .find(|(k, _)| *k == key)
                .ok_or(format!("{key}: not stop-aware and delegates nowhere"))?;
            let body = body_of(&key).ok_or(format!("{key} is gone; update DELEGATES"))?;
            let callee = through.rsplit("::").next().unwrap();
            if !body.contains(&format!("{callee}(")) {
                return Err(format!("{key} no longer calls {through}; update DELEGATES"));
            }
            key = resolve(through).ok_or(format!("{through} is gone; update DELEGATES"))?;
        }
        Err(format!("{name}: DELEGATES loops"))
    };
    let missing: Vec<String> = names
        .iter()
        .filter(|n| !WRITES.contains(&n.as_str()))
        .filter_map(|n| stop_aware_by(n).err())
        .chain(problems)
        .collect();
    assert!(
        missing.is_empty(),
        "the API guard counts these as walks, and they are neither stop-aware walks here nor \
         writes: {missing:?}"
    );
}

#[test]
fn the_loops_that_read_no_table_check_the_stop() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut missing = Vec::new();
    for (file, name) in CHECKED_LOOPS {
        let body = std::fs::read_to_string(crates.join(file)).unwrap();
        let found = functions(&body).into_iter().find(|f| f.name == *name);
        match found {
            Some(f) if f.code.iter().any(|l| l.contains("check_walk(")) => {}
            Some(_) => missing.push(format!("{file}::{name} does not call check_walk(")),
            None => missing.push(format!("{file}::{name} is gone; update CHECKED_LOOPS")),
        }
    }
    assert!(missing.is_empty(), "{missing:#?}");
}

#[test]
fn the_scanner_finds_a_walk_and_skips_test_code() {
    let body = "fn walks(t: &T) -> Result<()> {\n    for row in t.range(..)? {\n        \
                let _ = row?;\n    }\n    Ok(())\n}\n\n#[cfg(test)]\nfn helper() {\n    \
                for row in t.iter()? {}\n}\n\n#[cfg(test)]\nmod tests {\n    fn t() {\n        \
                for row in t.iter()? {}\n    }\n}\n\nfn vec_only(v: &[u8]) -> usize {\n    \
                v.iter().count()\n}\n";
    let fs = functions(body);
    let names: Vec<&str> = fs.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(names, ["walks", "vec_only"], "test code skipped");
    let methods = functions(
        "impl<'t> Walk<'t> {\n    fn new() {}\n}\nimpl Drop for Hold<'_> {\n    fn drop(&mut self) {}\n}\n",
    );
    let names: Vec<&str> = methods.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(names, ["Walk::new", "Hold::drop"]);
    assert_eq!(iterations(&fs[0]), [2]);
    assert!(iterations(&fs[1]).is_empty(), "a Vec's iter is not a table's");
    // A table's iter however its Result is handled, and redb's methods
    // called by path.
    let forms = "fn a() {\n    let rows = t.iter().expect(\"rows\");\n}\n\
                 fn b() {\n    for row in ReadableTable::iter(&t)? {}\n}\n\
                 fn c() {\n    let oplog = txn.open_table(OPLOG)?;\n    oplog.iter()\n}\n";
    let fs = functions(forms);
    for f in &fs {
        assert!(!iterations(f).is_empty(), "{} iterates a table", f.name);
    }
}

/// A test-only item is skipped to its own end, and the code after it is read:
/// a walk there that is listed nowhere is found. The items are a function, a
/// module, fields, statements and arms of a match, on one line and on several.
#[test]
fn a_test_only_item_hides_nothing_after_it() {
    let in_an_impl = |item: &str| {
        format!(
            "impl S {{\n    #[cfg(test)]\n{item}    fn after() {{\n        t.iter()?;\n    }}\n}}\n"
        )
    };
    let in_a_literal = |field: &str| {
        in_the_code(&format!("        S {{\n            #[cfg(test)]\n{field}        }};\n"))
    };
    let in_a_match = |arm: &str| {
        in_the_code(&format!(
            "        match x {{\n            #[cfg(test)]\n{arm}            _ => {{}}\n        }}\n"
        ))
    };
    let in_a_body = |statement: &str| in_the_code(&format!("        #[cfg(test)]\n{statement}"));
    for (what, body) in [
        ("a function", in_an_impl("    fn helper() {\n        u.iter()?;\n    }\n")),
        (
            "a function with bounds",
            in_an_impl(
                "    fn helper<T>(x: T)\n    where\n        T: Copy,\n    {\n        \
                 u.iter()?;\n    }\n",
            ),
        ),
        (
            "a module",
            format!(
                "#[cfg(test)]\nmod hooks {{\n    fn helper() {{\n        u.iter()?;\n    }}\n}}\n{}",
                in_the_code("")
            ),
        ),
        (
            "a field of a struct",
            format!("struct S {{\n    #[cfg(test)]\n    seen: u64,\n}}\n{}", in_the_code("")),
        ),
        ("a field of a literal", in_a_literal("            seen: 0,\n")),
        (
            "a field whose value is a block",
            in_a_literal("            seen: {\n                u.iter()?\n            },\n"),
        ),
        (
            "a field whose value is a call on several lines",
            in_a_literal(
                "            seen: call(\n                u.iter()?,\n                1,\n            ),\n",
            ),
        ),
        ("an arm on one line", in_a_match("            A => u.iter()?,\n")),
        (
            "an arm with a block",
            in_a_match("            A => {\n                u.iter()?;\n            }\n"),
        ),
        (
            "an arm of several patterns",
            in_a_match("            A\n            | B => u.iter()?,\n"),
        ),
        ("a statement", in_a_body("        u.iter()?;\n")),
        (
            "a statement on several lines",
            in_a_body("        call(\n            u.iter()?,\n            1,\n        );\n"),
        ),
        ("a block", in_a_body("        {\n            u.iter()?;\n        }\n")),
        (
            "the last expression of a block",
            in_the_code(
                "        if x {\n            #[cfg(test)]\n            u.iter()?\n        }\n",
            ),
        ),
    ] {
        let read = functions(&body);
        let walks: Vec<&str> =
            read.iter().filter(|f| !iterations(f).is_empty()).map(|f| f.name.as_str()).collect();
        let wanted: &[&str] =
            if body.contains("fn first") { &["S::first", "S::after"] } else { &["S::after"] };
        assert_eq!(walks, wanted, "{what}: every walk after it is found:\n{body}");
        assert!(
            read.iter().flat_map(|f| &f.code).all(|line| !line.contains("u.iter")),
            "{what}: it is test code itself, and no function owns it:\n{body}"
        );
    }
}

/// An `impl` of two functions that each walk a table. `code` stands in the
/// first, ahead of its walk.
fn in_the_code(code: &str) -> String {
    format!(
        "impl S {{\n    fn first() {{\n{code}        t.iter()?;\n    }}\n    fn after() {{\n        \
         t.iter()?;\n    }}\n}}\n"
    )
}

/// The guard's own mutants: each a way a stop-aware walk has read, or could
/// read, the stop as the end of its rows, spelled so no fixed string finds
/// it. And the forms a walk may use, which it must let through.
#[test]
fn the_guard_refuses_every_way_of_reading_the_stop_as_the_end() {
    let refused = [
        "fn a(t: &T) -> Result<()> {\n    for row in t.range(..)? {\n        \
         let (k, v) = match row { Ok(r) => r, _ => break };\n    }\n    Ok(())\n}\n",
        "fn b(t: &T) -> Result<()> {\n    for row in t.range(..)? {\n        \
         let (k, v) = match row {\n            Ok(r) => r,\n            Err(_e) => break,\n        \
         };\n    }\n    Ok(())\n}\n",
        "fn c(t: &T) -> Result<()> {\n    let mut rows = t.iter()?;\n    loop {\n        \
         let (k, v) = match rows.next() {\n            Some(Ok(r)) => r,\n            \
         Some(Err(_)) | None => break,\n        };\n    }\n    Ok(())\n}\n",
        "fn d(t: &T) -> Result<Option<u64>> {\n    for row in t.range(..)? {\n        \
         let (k, v) = match row {\n            Ok(r) => r,\n            \
         Err(e) => return Ok(None),\n        };\n    }\n    Ok(None)\n}\n",
        "fn e(&mut self) -> Result<Option<Option<u64>>> {\n    \
         let Some(row) = self.rows.next() else { return Ok(Some(None)) };\n    \
         let (seq, key) = match row { Ok(r) => r, _ => return Ok(Some(None)) };\n    \
         Ok(None)\n}\n",
        "fn f(t: &T) -> Result<()> {\n    for row in t.range(..)? {\n        \
         if let Some((k, v)) = row.ok() {}\n    }\n    Ok(())\n}\n",
        "fn g(t: &T) -> Result<bool> {\n    for row in t.range(..)? {\n        \
         let _ = row?;\n    }\n    Ok(t.range(..)?.next().is_none())\n}\n",
        "fn h(txn: &ReadTransaction) -> Result<()> {\n    \
         let t = ReadTransaction::open_table(txn, TABLE)?;\n    \
         for row in t.iter()? {\n        let _ = row?;\n    }\n    Ok(())\n}\n",
        "fn i(t: &T) -> Result<()> {\n    for row in t.range(..)? {\n        \
         consume(row);\n    }\n    Ok(())\n}\n",
        "fn j(t: &T) -> Result<()> {\n    let mut rows = t.iter()?;\n    \
         let Some(Ok((k, v))) = rows.next() else { return Ok(()) };\n    Ok(())\n}\n",
        "fn k(t: &T) -> Result<()> {\n    let mut rows = t.iter()?;\n    \
         if let Some(Ok((k, v))) = rows.next() {}\n    Ok(())\n}\n",
        "fn l(t: &T) -> Result<usize> {\n    \
         Ok(t.range(..)?.filter(Result::is_ok).count())\n}\n",
        "fn m(t: &T) -> Result<bool> {\n    Ok(t.range(..)?.nth(0).is_none())\n}\n",
        "fn n(t: &T) -> Result<bool> {\n    let mut rows = t.range(..)?.peekable();\n    \
         Ok(rows.peek().is_none())\n}\n",
        "fn o(t: &T) -> Result<bool> {\n    \
         Ok(t.range(..)?.any(|r| r.is_ok_and(|(k, _)| k.value() == 1)))\n}\n",
        "fn p(t: &T) -> Result<bool> {\n    Ok(t.range(..)?.last().is_none())\n}\n",
        "fn q(t: &T) -> Result<()> {\n    for (k, v) in t.range(..)?.flat_map(|r| r) {}\n    \
         Ok(())\n}\n",
        "fn r(t: &crate::capture::Table<'_, u64, u64>) -> Result<()> {\n    \
         for row in t.iter()? {\n        let _ = row?;\n    }\n    Ok(())\n}\n",
    ];
    for mutant in refused {
        let f = functions(mutant).remove(0);
        let found = walk_problems(&f.name, &f, &iterations(&f));
        assert!(!found.is_empty(), "the guard let through:\n{mutant}");
    }
    let allowed = "fn ok(t: &T, mut rows: Rows) -> Result<bool> {\n    \
                   for row in t.range(..)? {\n        let (k, v) = row?;\n        \
                   let row = decode(v)?;\n        use_it(row);\n    }\n    \
                   let Some(row) = rows.next() else { return Ok(false) };\n    \
                   let (k, v) = row?;\n    \
                   holders.entry(k).or_default();\n    \
                   Ok(t.range(..)?.next().transpose()?.is_none())\n}\n";
    let f = functions(allowed).remove(0);
    let found = walk_problems(&f.name, &f, &iterations(&f));
    assert!(found.is_empty(), "{found:#?}");
}

/// What makes a walk table's walks the checked ones is that nothing hands out
/// the table inside it: no `Deref` to it, no accessor, no conversion. So the
/// guard's other rules, which skip `walk.rs`, hold only while this does.
#[test]
fn a_walk_table_hands_out_no_table() {
    let body =
        std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("src/walk.rs")).unwrap();
    let mut problems = walk_table_problems(&body);
    // And its own mutants: each a way to reach the table again.
    let mutants = [
        "impl<T> std::ops::Deref for WalkTable<'_, T> {\n    type Target = T;\n    \
         fn deref(&self) -> &T {\n        &self.table\n    }\n}\n",
        "impl<T> AsRef<T> for WalkTable<'_, T> {\n    fn as_ref(&self) -> &T {\n        \
         &self.table\n    }\n}\n",
        "impl<'e, T> WalkTable<'e, T> {\n    pub(crate) fn inner(&self) -> &T {\n        \
         &self.table\n    }\n}\n",
        "impl<'e, T> WalkTable<'e, T> {\n    pub(crate) fn into_inner(self) -> T {\n        \
         self.table\n    }\n}\n",
        "impl<'e, T: ReadableTable<K, V>> WalkTable<'e, T> {\n    \
         pub(crate) fn raw(&self) -> Result<redb::Range<'_, K, V>> {\n        \
         Ok(self.table.range::<K>(..)?)\n    }\n}\n",
        "pub(crate) struct WalkTable<'e, T> {\n    pub(crate) table: T,\n    walk: WalkStop<'e>,\n}\n",
        "impl<'e, K: Key + 'static, V: Value + 'static> WalkTable<'e, redb::ReadOnlyTable<K, V>> {\n    \
         pub(crate) fn raw(&self) -> &redb::ReadOnlyTable<K, V> {\n        \
         let WalkTable { table, .. } = self;\n        table\n    }\n}\n",
    ];
    for mutant in mutants {
        if walk_table_problems(mutant).is_empty() {
            problems.push(format!("the check let through:\n{mutant}"));
        }
    }
    assert!(problems.is_empty(), "{problems:#?}");
}

/// What in `body`, `walk.rs` or a piece of it, hands out a walk table's
/// table.
fn walk_table_problems(body: &str) -> Vec<String> {
    const CONVERSIONS: [&str; 8] =
        ["Deref", "DerefMut", "AsRef", "AsMut", "Borrow", "BorrowMut", "From", "Into"];
    let mut problems = Vec::new();
    let mut in_string = false;
    let mut in_struct = false;
    for (n, line) in body.lines().enumerate() {
        let code = code_of(line, &mut in_string);
        let at = n + 1;
        let trimmed = code.trim();
        if trimmed.starts_with("pub(crate) struct WalkTable")
            || trimmed.starts_with("struct WalkTable")
        {
            in_struct = true;
        } else if in_struct && trimmed == "}" {
            in_struct = false;
        } else if in_struct && trimmed.starts_with("pub") {
            problems.push(format!("walk.rs:{at}: a walk table's field is public: {trimmed}"));
        }
        if trimmed.starts_with("impl")
            && code.contains(" for WalkTable")
            && CONVERSIONS.iter().any(|t| {
                code.match_indices(t).any(|(pos, _)| {
                    let after = &code[pos + t.len()..];
                    !code[..pos].ends_with(|c: char| c.is_alphanumeric())
                        && (after.starts_with(' ') || after.starts_with('<'))
                })
            })
        {
            problems.push(format!("walk.rs:{at}: converts a walk table to its table: {trimmed}"));
        }
        // The table is reached only by a call on it, and a walk only inside
        // `Rows`, which checks each row.
        for (pos, _) in code.match_indices(".table") {
            let after = &code[pos + ".table".len()..];
            if after.starts_with(|c: char| c.is_alphanumeric() || c == '_') {
                continue;
            }
            let call = after.strip_prefix('.').map_or("", |c| c);
            let walks = ["range", "iter"].iter().any(|m| call.starts_with(m));
            let bounded = ["get(", "len(", "first(", "last(", "insert(", "remove("]
                .iter()
                .any(|m| call.starts_with(m));
            if !(bounded || (walks && code.contains("Rows {"))) {
                problems.push(format!("walk.rs:{at}: hands out or walks the table: {trimmed}"));
            }
        }
    }
    // A walk table is made or taken apart only where it is defined and in
    // the constructors: `let WalkTable { table, .. } = self` hands out the
    // table as surely as a field would.
    let fns = functions(body);
    let mut in_string = false;
    for (n, line) in body.lines().enumerate() {
        let code = code_of(line, &mut in_string);
        let trimmed = code.trim();
        let defines = trimmed.starts_with("pub(crate) struct WalkTable")
            || trimmed.starts_with("struct WalkTable");
        let constructs = fns
            .iter()
            .any(|f| f.name.starts_with("open_walk_table") && f.numbers.contains(&(n + 1)));
        if code.contains("WalkTable {") && !defines && !constructs {
            problems.push(format!(
                "walk.rs:{}: builds or takes apart a walk table outside its constructors: \
                 {trimmed}",
                n + 1
            ));
        }
    }
    // No method of a walk table returns its table's type, or any redb table.
    for f in fns.iter().filter(|f| f.name.starts_with("WalkTable::")) {
        let signature: String = f.code.iter().take_while(|l| !l.contains('{')).cloned().collect();
        let signature = format!("{signature}{}", f.code.iter().find(|l| l.contains('{')).unwrap());
        let returns = signature.split_once("->").map_or("", |(_, r)| r);
        // Up to its body or `where`, spaces out (lifetimes are blanked to
        // spaces as code), and less the one alias that names `T` for its
        // key and value types.
        let returns = returns.split(['{']).next().unwrap_or("");
        let returns = returns.split(" where").next().unwrap_or("");
        let returns: String = returns.chars().filter(|c| !c.is_whitespace()).collect();
        let returns = returns.replace("EndRow<_,T>", "");
        let names_t = returns.match_indices('T').any(|(pos, _)| {
            let word = |c: char| c.is_alphanumeric() || c == '_';
            !returns[..pos].ends_with(word)
                && !returns[pos + 1..].starts_with(word)
                && !returns[pos + 1..].starts_with("::")
        });
        let names_a_table = ["ReadOnlyTable", "Table<", "ReadableTable", "UntypedTable"]
            .iter()
            .any(|t| returns.contains(t));
        if names_t || names_a_table {
            problems.push(format!(
                "walk.rs:{}: {} returns the table's own type:{returns}",
                f.numbers[0], f.name
            ));
        }
    }
    problems
}

/// The every-row tests: where each is, and its name. Between them they stop
/// every public walk at each row it checks (`walk::every_row`).
const EVERY_ROW_TESTS: &[(&str, &str)] = &[
    ("src/walk.rs", "every_stop_aware_walk_answers_stopping_at_every_row_it_reads"),
    ("src/watch.rs", "a_resumes_walks_end_at_the_signal_on_every_row"),
];

/// **Every stop-aware walk is stopped at every row by a test that calls it.**
/// The rules above refuse the common ways of reading the stop as the end,
/// but not every way: an adapter or a helper the rows are handed to can
/// still do it. The every-row test does not care how, since it checks the
/// answer. So each [`STOP_AWARE_WALKS`] entry must be named on a
/// `// covers:` line above a case of an every-row test that reaches it.
#[test]
fn every_stop_aware_walk_has_an_every_row_test() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let bodies: Vec<(String, String)> = EVERY_ROW_TESTS
        .iter()
        .map(|(file, test)| {
            let body = std::fs::read_to_string(root.join(file)).unwrap();
            let body = test_body(&body, test).unwrap_or_else(|| panic!("{file}: no {test}"));
            (format!("{file}::{test}"), body)
        })
        .collect();
    let problems = coverage_problems(STOP_AWARE_WALKS, &bodies);
    assert!(problems.is_empty(), "{problems:#?}");
}

/// The lines of test function `name` in `body`, to its closing brace.
fn test_body(body: &str, name: &str) -> Option<String> {
    let lines: Vec<&str> = body.lines().collect();
    let start = lines.iter().position(|l| l.trim_start().starts_with(&format!("fn {name}(")))?;
    let indent = &lines[start][..lines[start].len() - lines[start].trim_start().len()];
    let end = (start..lines.len()).find(|&i| lines[i] == format!("{indent}}}"))?;
    Some(lines[start..=end].join("\n"))
}

/// What leaves a walk in `walks` without an every-row test in `bodies`, each
/// `(where, body)`: a walk no `// covers:` line names, a name that is no
/// listed walk, and a `// covers:` line that is not on a case.
fn coverage_problems(walks: &[&str], bodies: &[(String, String)]) -> Vec<String> {
    let mut problems = Vec::new();
    let mut covered: Vec<String> = Vec::new();
    for (at, body) in bodies {
        let lines: Vec<&str> = body.lines().map(str::trim).collect();
        for (i, line) in lines.iter().enumerate() {
            let Some(keys) = line.strip_prefix("// covers:") else { continue };
            let case = lines[i + 1..].iter().find(|l| !l.starts_with("//"));
            if !case.is_some_and(|l| l.starts_with("(\"")) {
                problems.push(format!("{at}: `{line}` is not above a case"));
            }
            for key in keys.split(',').map(str::trim).filter(|k| !k.is_empty()) {
                if !walks.contains(&key) {
                    problems.push(format!("{at}: covers {key}, which is no stop-aware walk"));
                }
                covered.push(key.to_string());
            }
        }
    }
    for walk in walks {
        if !covered.iter().any(|c| c == walk) {
            problems.push(format!(
                "{walk} is stop-aware and no every-row test covers it: add a case that reaches \
                 it, with `// covers: {walk}` above it"
            ));
        }
    }
    problems
}

/// The coverage check's own mutants.
#[test]
fn the_coverage_check_finds_a_walk_with_no_every_row_test() {
    let walks = ["a::f", "a::g"];
    let body = |text: &str| vec![("t".to_string(), text.to_string())];
    let full = "fn t() {\n    let cases = [\n        // covers: a::f, a::g\n        (\"both\", 1),\n    ];\n}";
    assert!(coverage_problems(&walks, &body(full)).is_empty());
    let mutants = [
        // a::g named by nothing.
        "fn t() {\n    // covers: a::f\n    (\"f\", 1),\n}",
        // A name that is no listed walk.
        "fn t() {\n    // covers: a::f, a::g, a::h\n    (\"all\", 1),\n}",
        // A covers line on no case.
        "fn t() {\n    // covers: a::f, a::g\n    let x = 1;\n}",
    ];
    for mutant in mutants {
        assert!(!coverage_problems(&walks, &body(mutant)).is_empty(), "let through:\n{mutant}");
    }
}

#[test]
fn a_walk_that_does_not_stop_is_inside_a_write() {
    let all = storage_functions();
    let mut problems = Vec::new();
    for (file, f) in &all {
        let key = format!("{file}::{}", f.name);
        let uses = f.code.iter().any(|l| l.contains("WalkStop::in_write()"));
        let listed = IN_WRITE_SITES.contains(&key.as_str());
        if uses && !listed {
            problems.push(format!(
                "{key} opens a table that does not stop (WalkStop::in_write()); only a write \
                 transaction's walks may, and each is listed in IN_WRITE_SITES"
            ));
        }
        if uses
            && !f.code.iter().any(|l| {
                l.contains("capture::Txn") || l.contains("begin_write(") || l.contains("WriteTxn")
            })
        {
            problems.push(format!("{key} uses WalkStop::in_write() outside a write transaction"));
        }
    }
    for key in IN_WRITE_SITES {
        let found = all.iter().any(|(file, f)| {
            format!("{file}::{}", f.name) == *key
                && f.code.iter().any(|l| l.contains("WalkStop::in_write()"))
        });
        if !found {
            problems.push(format!("{key} is listed in IN_WRITE_SITES but does not use it"));
        }
    }
    assert!(problems.is_empty(), "{problems:#?}");
}
