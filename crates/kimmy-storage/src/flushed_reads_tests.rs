//! Who reads the log's newest state past [`crate::engine::Engine::consumer_read`], by name. That no commit is shown before
//! the commit log has it is `commit_log::shown_tests`.

/// **Every reader of the log takes flushed state, or is named here with why it need not** (ADR-303). A function of this
/// crate that opens the newest state itself and reads the log, its positions or its vectors is a finding until it is put
/// in one of these lists; so is one, in a file a stream or a webhook reads through, that opens it for anything, or asks
/// the catalogue or the register by a function that does ([`ASKS_THE_NEWEST`]). It sees no further than a function's own
/// text: a transaction or a database handed to it is its caller's to answer for.
#[test]
fn every_reader_of_the_log_is_flushed_or_named_here() {
    // Under the writer, or judged again under it, so that what they decide goes into a commit that carries every earlier
    // one to the disk; or at open, where nothing is unflushed.
    const FOR_A_COMMIT: &[(&str, &str)] = &[
        ("database_tombstone.rs", "sweep_collection"),
        ("engine.rs", "decide_violations_ready"),
        ("engine.rs", "open_cleared_forced"),
        ("engine.rs", "rebuild_arrival_index_if_stale"),
        ("engine.rs", "rebuild_version_vector_if_stale"),
        ("engine.rs", "seed_collected_if_untracked"),
        ("engine.rs", "verify_version_vector_at_open"),
        ("gc.rs", "age_state_in_place"),
        ("gc.rs", "collect_oplog"),
        ("gc.rs", "keep_tombstones_the_log_holds"),
        ("gc.rs", "oplog_tail"),
        ("gc.rs", "trim_violation_rows"),
        ("live_walk.rs", "run"),
        ("loss_pending.rs", "rebuild_loss_pending_if_needed"),
        ("rewind.rs", "plan_field_documents"),
        ("rewind.rs", "rewind_to_with"),
        ("sync.rs", "append_replicated_ddl_recording"),
        ("sync.rs", "apply_out_loss_entry"),
        ("sync.rs", "apply_positioned_database_drop"),
        ("sync.rs", "apply_unpositioned_database_drop"),
        ("sync.rs", "release_ddl_mark_if_held"),
        ("violations_table.rs", "advance_violations_through"),
        ("violations_table.rs", "violations_backfill_scan"),
    ];
    // Between members. The digests and register states compared are of the newest state: a comparison that differs is asked
    // again. The vector a member is known by, its figure, and the window a pull is served are not among them.
    const BETWEEN_MEMBERS: &[(&str, &str)] = &[
        ("digest_probe.rs", "digest_answer"),
        ("digest_probe.rs", "digest_marks"),
        ("digest_probe.rs", "digest_plan"),
        ("register_detector.rs", "register_detector_answer_facts"),
        ("register_detector.rs", "register_detector_ask"),
        ("register_detector.rs", "register_detector_finding"),
        ("register_detector.rs", "register_detector_reply_with_state"),
        ("engine.rs", "count_probe_reading"),
        ("sync.rs", "held_marks_covered_by"),
        ("watch.rs", "read_oplog_budgeted"),
    ];
    // Beside a consumer's flushed state, where being ahead of it is safe.
    const AHEAD_IS_SAFE: &[(&str, &str)] = &[
        // What retention took, and what is held as state alone: ahead, they refuse a token or have a receiver read again
        // where the log could still have served it.
        ("engine.rs", "read_versions"),
        ("engine.rs", "state_held"),
    ];
    // What a client asks of this member as it stands (its violations, the entry of its own schema change), figures for
    // people, backups (whose copy is a store of its own), and what only tests and tools call.
    const REQUESTS_AND_TOOLS: &[(&str, &str)] = &[
        ("backup.rs", "backup_to"),
        ("conflict_winner.rs", "conflict_winner"),
        ("docs.rs", "live_unique_violations_from_oplog"),
        ("docs.rs", "live_unique_violations_from_table"),
        ("engine.rs", "has_oplog_entry"),
        ("engine.rs", "held_len"),
        ("engine.rs", "held_marks"),
        ("engine.rs", "held_orphans"),
        ("engine.rs", "last_oplog_hlc"),
        ("engine.rs", "oldest_retained"),
        ("engine.rs", "oplog_collected_figure"),
        ("engine.rs", "oplog_entries"),
        ("engine.rs", "oplog_entry"),
        ("faults.rs", "collect_the_oplog_of_for_test"),
        ("register_detector.rs", "register_state_hash_ignoring_sweep_for_test"),
        ("watch.rs", "arrival_tail_start"),
        ("watch.rs", "check_resume_point"),
        ("watch.rs", "current_tail"),
        ("watch.rs", "read_arrival_from"),
    ];
    const READ_THROUGH: &[&str] = &["watch.rs", "late_drop.rs", "conflict_winner.rs"];
    const ASKS_THE_NEWEST: &[&str] = &[
        ".collection_by_id(",
        ".get_collection(",
        ".resolve(",
        ".get(coll",
        "self.ended_at(",
        "self.database_dropped_at(",
    ];
    const READS_THE_LOG: &[&str] = &[
        "tables::OPLOG",
        "read_versions",
        "_vector_in(",
        "_figure_in(",
        "state_held_in(",
        "digest_marks_in(",
        "read_store_snapshot(",
        "_linear_in(",
    ];
    fn fn_name(line: &str) -> Option<&str> {
        let line = line.trim_start();
        let before = line.find("fn ")?;
        let header = &line[..before];
        let words = ["pub", "async", "const", "unsafe"];
        header
            .split_whitespace()
            .all(|word| word.starts_with("pub(") || words.contains(&word))
            .then(|| line[before + 3..].split(|c: char| !c.is_alphanumeric() && c != '_').next())?
    }
    let mut found = Vec::new();
    for path in crate::source_files::all() {
        let name = path.file_name().unwrap().to_string_lossy().to_string();
        if !name.ends_with(".rs") || name.ends_with("_tests.rs") || name.ends_with("_bench.rs") {
            continue;
        }
        let source = std::fs::read_to_string(&path).unwrap();
        let mut functions: Vec<(String, String)> = Vec::new();
        for line in source.lines() {
            if line.contains("mod ") && line.contains("tests {") && !line.starts_with(' ') {
                break;
            }
            if line.trim_start().starts_with("//") {
                continue;
            }
            if let Some(function) = fn_name(line) {
                functions.push((function.to_string(), String::new()));
            }
            if let Some((_, body)) = functions.last_mut() {
                body.push_str(line);
                body.push('\n');
            }
        }
        for (function, body) in functions {
            let newest = body.contains("begin_read()") || body.contains("newest_read()");
            let of_the_log = READS_THE_LOG.iter().any(|read| body.contains(read));
            let of_a_stream = READ_THROUGH.contains(&name.as_str());
            let asks = name == "watch.rs" && ASKS_THE_NEWEST.iter().any(|ask| body.contains(ask));
            if (newest && (of_the_log || of_a_stream)) || asks {
                found.push((name.clone(), function));
            }
        }
    }
    let named: std::collections::BTreeSet<(String, String)> =
        [FOR_A_COMMIT, BETWEEN_MEMBERS, AHEAD_IS_SAFE, REQUESTS_AND_TOOLS]
            .concat()
            .into_iter()
            .map(|(file, function)| (file.to_string(), function.to_string()))
            .collect();
    let found: std::collections::BTreeSet<_> = found.into_iter().collect();
    assert_eq!(
        found.difference(&named).collect::<Vec<_>>(),
        Vec::<&(String, String)>::new(),
        "these read the newest state: take `Engine::consumer_read`, or name them here with why not"
    );
    assert_eq!(
        named.difference(&found).collect::<Vec<_>>(),
        Vec::<&(String, String)>::new(),
        "named here, and no longer a reader of the newest state"
    );
}
