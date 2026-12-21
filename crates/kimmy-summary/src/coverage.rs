//! `MergePolicy::Field`-aware coverage algebra and summary document encoding (ADR-290).
//!
//! Coverage integrity rests on two primitives from `kimmy-storage`:
//! - [`kimmy_storage::live_digest::term_of`] hashes `(encoded_key, stamp)` for `document` records
//!   and `(encoded_key, MergeState::loss_free_hash)` for `field` records, so even a concurrent
//!   field merge with an older stamp changes `sourceDigest`.
//! - [`kimmy_storage::codec::RecordView::origins`] exposes every `(Origin, Hlc)` inside a merged
//!   field state alongside `view.stamp`, so `covers_record` detects any partial merge that was
//!   not covered by the standing summary's `versionVector`.

use std::cmp::Ordering;

use bson::{Bson, DateTime, Document, doc};
use kimmy_core::{
    DocId, Hlc, Stamp, SummaryConfig, VersionVector, canonical_cmp,
    summary_meta::WHOLE_COLLECTION_GROUP_ID,
};
use kimmy_storage::codec::RecordView;
use kimmy_storage::live_digest::term_of;
use kimmy_storage::summaries::{
    format_coverage_vv, format_hlc_str, parse_coverage_vv, parse_hlc_str,
};

/// Result of extracting a summary group key from a source document.
#[derive(Clone, Debug, PartialEq)]
pub enum GroupKeyResult {
    /// Document belongs to summary group `id`, storing original BSON `key` in `groupKey`.
    Grouped { id: DocId, key: Bson },
    /// Document skipped because `group_by` was absent, null, not a valid `DocId`, or exceeded the
    /// ADR-250 4 KiB `_id` cap.
    Ungrouped,
}

/// Walk nested BSON documents along a dot-path without implicitly flattening arrays.
pub fn extract_dot_path<'a>(doc: &'a Document, path: &str) -> Option<&'a Bson> {
    let mut segs = path.split('.');
    let first = segs.next()?;
    let mut current = doc.get(first)?;
    for seg in segs {
        match current {
            Bson::Document(sub) => current = sub.get(seg)?,
            _ => return None,
        }
    }
    Some(current)
}

/// Extract a document's summary group `_id` and `groupKey` value under `group_by`.
pub fn extract_group_key(doc: &Document, group_by: Option<&str>) -> GroupKeyResult {
    let Some(path) = group_by else {
        return GroupKeyResult::Grouped {
            id: DocId::String(WHOLE_COLLECTION_GROUP_ID.to_string()),
            key: Bson::Null,
        };
    };
    let Some(val) = extract_dot_path(doc, path) else {
        return GroupKeyResult::Ungrouped;
    };
    if matches!(val, Bson::Null) {
        return GroupKeyResult::Ungrouped;
    }
    let Ok(id) = DocId::try_from_bson(val) else {
        return GroupKeyResult::Ungrouped;
    };
    if kimmy_core::limits::check_id(&id).is_err() {
        return GroupKeyResult::Ungrouped;
    }
    GroupKeyResult::Grouped { id, key: val.clone() }
}

/// One live source record participating in a summary group.
#[derive(Clone, Debug)]
pub struct SourceRecord {
    pub doc_id: DocId,
    pub encoded_key: Vec<u8>,
    pub view: RecordView,
    pub doc: Document,
}

/// Sort source records deterministically within a group across all replicas.
///
/// - When `order_by` is `None`: ascending by `(stamp.hlc, stamp.node, stamp.epoch, encoded_key)`.
/// - When `order_by` is `Some(path)`: ascending by extracted value (missing sorts first, then
///   [`canonical_cmp`]), with `(stamp.hlc, stamp.node, stamp.epoch, encoded_key)` tie-breaking.
pub fn sort_source_records(records: &mut [SourceRecord], order_by: Option<&str>) {
    records.sort_by(|a, b| {
        if let Some(path) = order_by {
            let ord = match (extract_dot_path(&a.doc, path), extract_dot_path(&b.doc, path)) {
                (None, None) => Ordering::Equal,
                (None, Some(_)) => Ordering::Less,
                (Some(_), None) => Ordering::Greater,
                (Some(va), Some(vb)) => canonical_cmp(va, vb),
            };
            if ord != Ordering::Equal {
                return ord;
            }
        }
        a.view
            .stamp
            .hlc
            .cmp(&b.view.stamp.hlc)
            .then_with(|| a.view.stamp.node.cmp(&b.view.stamp.node))
            .then_with(|| a.view.stamp.epoch.cmp(&b.view.stamp.epoch))
            .then_with(|| a.encoded_key.cmp(&b.encoded_key))
    });
}

/// Observe a record's standing stamp AND every `(origin, hlc)` inside `view.origins`.
pub fn observe_record_view(vv: &mut VersionVector, view: &RecordView) {
    vv.observe(view.stamp);
    for &(origin, hlc) in &view.origins {
        vv.observe(Stamp::new(hlc, origin.node, origin.epoch));
    }
}

/// Returns `true` iff `vv` covers `view.stamp` AND every `(origin, hlc)` in `view.origins`.
pub fn covers_record(vv: &VersionVector, view: &RecordView) -> bool {
    let stamp_origin = view.stamp.origin();
    if !vv.names(stamp_origin) || view.stamp.hlc > vv.get(stamp_origin) {
        return false;
    }
    for &(origin, hlc) in &view.origins {
        if !vv.names(origin) || hlc > vv.get(origin) {
            return false;
        }
    }
    true
}

/// Format a 128-bit XOR source digest as a canonical 32-char lowercase hex string.
pub fn format_digest_hex(digest: u128) -> String {
    format!("{digest:032x}")
}

/// Parse a 32-char lowercase hex source digest produced by [`format_digest_hex`].
pub fn parse_digest_hex(text: &str) -> Option<u128> {
    if text.len() != 32 {
        return None;
    }
    u128::from_str_radix(text, 16).ok()
}

/// Exact coverage summary of a set of live source records in one group.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupCoverage {
    pub source_count: u64,
    pub source_digest: u128,
    pub version_vector: VersionVector,
    pub max_hlc: Hlc,
}

impl GroupCoverage {
    pub fn empty() -> Self {
        Self {
            source_count: 0,
            source_digest: 0,
            version_vector: VersionVector::new(),
            max_hlc: Hlc::ZERO,
        }
    }

    pub fn digest_hex(&self) -> String {
        format_digest_hex(self.source_digest)
    }

    pub fn to_bson_doc(&self) -> Document {
        doc! {
            "sourceCount": self.source_count as i64,
            "sourceDigest": self.digest_hex(),
            "versionVector": format_coverage_vv(&self.version_vector),
            "maxHlc": format_hlc_str(self.max_hlc),
        }
    }

    pub fn from_bson_doc(doc: &Document) -> Option<Self> {
        let count_i64 = doc
            .get_i64("sourceCount")
            .or_else(|_| doc.get_i32("sourceCount").map(i64::from))
            .ok()?;
        let source_count = u64::try_from(count_i64).ok()?;
        let source_digest = parse_digest_hex(doc.get_str("sourceDigest").ok()?)?;
        let version_vector = parse_coverage_vv(doc.get_document("versionVector").ok()?)?;
        let max_hlc = parse_hlc_str(doc.get_str("maxHlc").ok()?)?;
        Some(Self { source_count, source_digest, version_vector, max_hlc })
    }
}

/// Compute order-independent `Field`-aware coverage over `records`.
pub fn compute_coverage(records: &[SourceRecord]) -> GroupCoverage {
    let mut source_digest = 0u128;
    let mut version_vector = VersionVector::new();
    let mut max_hlc = Hlc::ZERO;
    for r in records {
        source_digest ^= term_of(&r.encoded_key, &r.view);
        observe_record_view(&mut version_vector, &r.view);
        if r.view.stamp.hlc > max_hlc {
            max_hlc = r.view.stamp.hlc;
        }
        for &(_, hlc) in &r.view.origins {
            if hlc > max_hlc {
                max_hlc = hlc;
            }
        }
    }
    GroupCoverage { source_count: records.len() as u64, source_digest, version_vector, max_hlc }
}

/// Status string of a materialized summary document in `{coll}.__summaries`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SummaryStatus {
    Current,
    Stale,
    Error,
}

impl SummaryStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Current => "current",
            Self::Stale => "stale",
            Self::Error => "error",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "current" => Some(Self::Current),
            "stale" => Some(Self::Stale),
            "error" => Some(Self::Error),
            _ => None,
        }
    }
}

/// Compaction mode recorded in a summary document (`compactionMode`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompactionMode {
    Incremental,
    Full,
}

impl CompactionMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Incremental => "incremental",
            Self::Full => "full",
        }
    }
}

/// Parsed view of an existing summary document standing in `{coll}.__summaries`.
#[derive(Clone, Debug)]
pub struct StandingSummary {
    pub stamp: Stamp,
    pub status: Option<SummaryStatus>,
    pub summary: Bson,
    pub coverage: Option<GroupCoverage>,
    pub config_fingerprint: Option<String>,
    pub incremental_count: u32,
    pub compaction_mode: Option<String>,
    pub group_key: Bson,
}

impl StandingSummary {
    pub fn from_doc(stamp: Stamp, doc: &Document) -> Self {
        let status = doc.get_str("status").ok().and_then(SummaryStatus::parse);
        let summary = doc.get("summary").cloned().unwrap_or(Bson::Null);
        let coverage = doc.get_document("coverage").ok().and_then(GroupCoverage::from_bson_doc);
        let config_fingerprint = doc.get_str("configFingerprint").ok().map(String::from);
        let incremental_count = doc
            .get_i64("incrementalCount")
            .or_else(|_| doc.get_i32("incrementalCount").map(i64::from))
            .ok()
            .and_then(|n| u32::try_from(n).ok())
            .unwrap_or(0);
        let compaction_mode = doc.get_str("compactionMode").ok().map(String::from);
        let group_key = doc.get("groupKey").cloned().unwrap_or(Bson::Null);
        Self {
            stamp,
            status,
            summary,
            coverage,
            config_fingerprint,
            incremental_count,
            compaction_mode,
            group_key,
        }
    }
}

/// Decision produced by [`plan_group_compaction`] for one summary group.
#[derive(Debug)]
pub enum CompactionPlan {
    /// Summary is already exact and current (or group is empty with no summary). Zero LLM calls.
    NoOp,
    /// Group has no remaining live source documents and its standing summary must be deleted.
    DeleteEmpty { standing_stamp: Stamp, standing_digest: Option<String> },
    /// Case 2b: pure append on top of a valid current summary within `full_recompact_every`.
    Incremental {
        standing_stamp: Stamp,
        previous_summary: Bson,
        previous_incremental_count: u32,
        newly_arrived: Vec<SourceRecord>,
        all_records: Vec<SourceRecord>,
        target_coverage: GroupCoverage,
    },
    /// Case 2c / Case 3: full recompaction from all sorted live source records.
    FullRecompact {
        standing_stamp: Option<Stamp>,
        all_records: Vec<SourceRecord>,
        target_coverage: GroupCoverage,
    },
}

/// Pure coverage-verified decision engine (ADR-290 §4.4).
pub fn plan_group_compaction(
    mut records: Vec<SourceRecord>,
    standing: Option<&StandingSummary>,
    config: &SummaryConfig,
) -> CompactionPlan {
    // Case 1: Empty group.
    if records.is_empty() {
        return match standing {
            Some(s) => CompactionPlan::DeleteEmpty {
                standing_stamp: s.stamp,
                standing_digest: s.coverage.as_ref().map(GroupCoverage::digest_hex),
            },
            None => CompactionPlan::NoOp,
        };
    }

    let target_coverage = compute_coverage(&records);
    let fp_hex = config.fingerprint_hex();

    // Case 2: Existing standing summary with matching fingerprint and status == "current".
    if let Some(s) = standing
        && s.status == Some(SummaryStatus::Current)
        && s.config_fingerprint.as_deref() == Some(fp_hex.as_str())
        && let Some(ref s_cov) = s.coverage
    {
        let mut covered_count = 0u64;
        let mut covered_digest = 0u128;
        let mut newly_arrived = Vec::new();
        for r in &records {
            if covers_record(&s_cov.version_vector, &r.view) {
                covered_count += 1;
                covered_digest ^= term_of(&r.encoded_key, &r.view);
            } else {
                newly_arrived.push(r.clone());
            }
        }

        if covered_count == s_cov.source_count && covered_digest == s_cov.source_digest {
            // Case 2a: Exact match, zero new documents -> no-op.
            if newly_arrived.is_empty() {
                return CompactionPlan::NoOp;
            }
            // Case 2b: Pure append within incremental budget -> incremental update.
            if s.incremental_count < config.compaction.full_recompact_every
                && !matches!(s.summary, Bson::Null)
            {
                sort_source_records(&mut newly_arrived, config.order_by.as_deref());
                sort_source_records(&mut records, config.order_by.as_deref());
                return CompactionPlan::Incremental {
                    standing_stamp: s.stamp,
                    previous_summary: s.summary.clone(),
                    previous_incremental_count: s.incremental_count,
                    newly_arrived,
                    all_records: records,
                    target_coverage,
                };
            }
        }
    }

    // Case 2c / Case 3: Full recompaction.
    sort_source_records(&mut records, config.order_by.as_deref());
    CompactionPlan::FullRecompact {
        standing_stamp: standing.map(|s| s.stamp),
        all_records: records,
        target_coverage,
    }
}

/// Build a `"current"` summary document matching ADR-290 §4.3.
#[allow(clippy::too_many_arguments)]
pub fn build_current_summary_doc(
    group_id: &DocId,
    group_key: Bson,
    summary: Bson,
    coverage: &GroupCoverage,
    config_fingerprint_hex: &str,
    incremental_count: u32,
    mode: CompactionMode,
    now_ms: i64,
) -> Document {
    doc! {
        "_id": group_id.to_bson(),
        "groupKey": group_key,
        "status": SummaryStatus::Current.as_str(),
        "summary": summary,
        "coverage": coverage.to_bson_doc(),
        "configFingerprint": config_fingerprint_hex,
        "incrementalCount": incremental_count as i64,
        "compactionMode": mode.as_str(),
        "updatedAt": DateTime::from_millis(now_ms),
        "lastError": Bson::Null,
    }
}

/// Build a `"stale"` or `"error"` summary document preserving any prior `summary` and `coverage`.
#[allow(clippy::too_many_arguments)]
pub fn build_failure_summary_doc(
    group_id: &DocId,
    group_key: Bson,
    standing: Option<&StandingSummary>,
    status: SummaryStatus,
    config_fingerprint_hex: &str,
    error_class: &str,
    error_code: &str,
    error_message: &str,
    attempts: u32,
    now_ms: i64,
) -> Document {
    let summary = standing.map_or(Bson::Null, |s| s.summary.clone());
    let coverage_doc = standing
        .and_then(|s| s.coverage.as_ref())
        .map_or_else(|| GroupCoverage::empty().to_bson_doc(), GroupCoverage::to_bson_doc);
    let incremental_count = standing.map_or(0, |s| s.incremental_count);
    let compaction_mode = standing
        .and_then(|s| s.compaction_mode.as_deref())
        .unwrap_or(CompactionMode::Full.as_str());
    let preserved_fp =
        standing.and_then(|s| s.config_fingerprint.as_deref()).unwrap_or(config_fingerprint_hex);
    doc! {
        "_id": group_id.to_bson(),
        "groupKey": group_key,
        "status": status.as_str(),
        "summary": summary,
        "coverage": coverage_doc,
        "configFingerprint": preserved_fp,
        "incrementalCount": incremental_count as i64,
        "compactionMode": compaction_mode,
        "updatedAt": DateTime::from_millis(now_ms),
        "lastError": {
            "class": error_class,
            "code": error_code,
            "message": error_message,
            "attempts": attempts as i64,
            "at": DateTime::from_millis(now_ms),
        },
    }
}

#[cfg(test)]
mod tests {
    use kimmy_core::{Epoch, NodeId, Origin, SummaryCompactionConfig, SummaryProviderConfig};

    use super::*;

    fn test_config() -> SummaryConfig {
        SummaryConfig {
            group_by: Some("conv".into()),
            order_by: Some("seq".into()),
            fields: None,
            instructions: None,
            output_schema: None,
            provider: SummaryProviderConfig::OpenAi {
                model: "gpt-4o-mini".into(),
                endpoint: None,
                api_key_env: "OPENAI_API_KEY".into(),
                max_output_tokens: None,
            },
            compaction: SummaryCompactionConfig {
                full_recompact_every: 3,
                ..SummaryCompactionConfig::default()
            },
        }
    }

    fn make_record(
        id: &str,
        seq: i32,
        stamp: Stamp,
        state: Option<[u8; 16]>,
        origins: Vec<(Origin, Hlc)>,
    ) -> SourceRecord {
        let doc_id = DocId::String(id.to_string());
        let encoded_key = kimmy_core::keyenc::encode(&doc_id.to_bson()).unwrap();
        let view = RecordView { stamp, live: true, state, origins };
        SourceRecord {
            doc_id,
            encoded_key,
            view,
            doc: doc! { "_id": id, "conv": "c1", "seq": seq, "text": format!("msg-{seq}") },
        }
    }

    #[test]
    fn group_key_extraction_handles_whole_collection_nested_paths_and_invalid_values() {
        let d = doc! { "_id": "1", "meta": { "tenant": "acme" } };
        assert_eq!(
            extract_group_key(&d, None),
            GroupKeyResult::Grouped { id: DocId::String("__all".into()), key: Bson::Null }
        );
        assert_eq!(
            extract_group_key(&d, Some("meta.tenant")),
            GroupKeyResult::Grouped {
                id: DocId::String("acme".into()),
                key: Bson::String("acme".into()),
            }
        );

        // Missing, null, document, array, bool, double, >4KiB string -> Ungrouped.
        for bad in [
            doc! { "_id": "1" },
            doc! { "_id": "1", "g": Bson::Null },
            doc! { "_id": "1", "g": { "nested": 1 } },
            doc! { "_id": "1", "g": [1, 2] },
            doc! { "_id": "1", "g": true },
            doc! { "_id": "1", "g": 1.5 },
            doc! { "_id": "1", "g": "x".repeat(4097) },
        ] {
            assert_eq!(extract_group_key(&bad, Some("g")), GroupKeyResult::Ungrouped, "{bad:?}");
        }
    }

    #[test]
    fn coverage_algebra_decides_noop_incremental_full_and_empty_delete() {
        let cfg = test_config();
        let node_a = NodeId::generate();
        let s1 = Stamp::new(Hlc::new(100, 0), node_a, Epoch::ZERO);
        let s2 = Stamp::new(Hlc::new(200, 0), node_a, Epoch::ZERO);
        let r1 = make_record("d1", 1, s1, None, vec![]);

        // Empty with no standing -> NoOp.
        assert!(matches!(plan_group_compaction(vec![], None, &cfg), CompactionPlan::NoOp));

        // Initial insert -> FullRecompact.
        let plan = plan_group_compaction(vec![r1.clone()], None, &cfg);
        let CompactionPlan::FullRecompact { target_coverage: cov1, .. } = plan else {
            panic!("expected FullRecompact");
        };

        let standing_doc = build_current_summary_doc(
            &DocId::String("c1".into()),
            Bson::String("c1".into()),
            Bson::String("initial summary".into()),
            &cov1,
            &cfg.fingerprint_hex(),
            0,
            CompactionMode::Full,
            1_700_000_000_000,
        );
        let standing = StandingSummary::from_doc(s1, &standing_doc);

        // Case 2a: Unchanged -> NoOp (0 LLM calls).
        assert!(matches!(
            plan_group_compaction(vec![r1.clone()], Some(&standing), &cfg),
            CompactionPlan::NoOp
        ));

        // Case 2b: Pure append -> Incremental.
        let r2 = make_record("d2", 2, s2, None, vec![]);
        let plan = plan_group_compaction(vec![r1.clone(), r2.clone()], Some(&standing), &cfg);
        let CompactionPlan::Incremental { newly_arrived, previous_incremental_count, .. } = plan
        else {
            panic!("expected Incremental");
        };
        assert_eq!(newly_arrived.len(), 1);
        assert_eq!(newly_arrived[0].doc_id, DocId::String("d2".into()));
        assert_eq!(previous_incremental_count, 0);

        // Case 2c: Reaching full_recompact_every triggers FullRecompact.
        let mut at_limit = standing.clone();
        at_limit.incremental_count = cfg.compaction.full_recompact_every;
        assert!(matches!(
            plan_group_compaction(vec![r1.clone(), r2.clone()], Some(&at_limit), &cfg),
            CompactionPlan::FullRecompact { .. }
        ));

        // Case 2c: Editing r1 (new stamp) changes digest -> FullRecompact.
        let s1_edit = Stamp::new(Hlc::new(250, 0), node_a, Epoch::ZERO);
        let r1_edited = make_record("d1", 1, s1_edit, None, vec![]);
        assert!(matches!(
            plan_group_compaction(vec![r1_edited], Some(&standing), &cfg),
            CompactionPlan::FullRecompact { .. }
        ));

        // Case 2c: Config fingerprint change -> FullRecompact.
        let mut cfg2 = cfg.clone();
        cfg2.instructions = Some("Different prompt".into());
        assert!(matches!(
            plan_group_compaction(vec![r1.clone()], Some(&standing), &cfg2),
            CompactionPlan::FullRecompact { .. }
        ));

        // Case 1: Deleting last doc -> DeleteEmpty.
        assert!(matches!(
            plan_group_compaction(vec![], Some(&standing), &cfg),
            CompactionPlan::DeleteEmpty { .. }
        ));
    }

    #[test]
    fn field_policy_older_stamp_concurrent_merge_triggers_full_recompaction() {
        // MUST-1 regression test: doc at 100@A receives concurrent field merge at 90@B.
        // Standing record.stamp stays 100@A, but state hash and origins change!
        let cfg = test_config();
        let node_a = NodeId::generate();
        let node_b = NodeId::generate();
        let origin_a = Origin::new(node_a, Epoch::ZERO);
        let origin_b = Origin::new(node_b, Epoch::ZERO);
        let stamp_a = Stamp::new(Hlc::new(100, 0), node_a, Epoch::ZERO);

        let before =
            make_record("d1", 1, stamp_a, Some([1u8; 16]), vec![(origin_a, Hlc::new(100, 0))]);
        let cov_before = compute_coverage(&[before]);
        let standing_doc = build_current_summary_doc(
            &DocId::String("c1".into()),
            Bson::String("c1".into()),
            Bson::String("before merge".into()),
            &cov_before,
            &cfg.fingerprint_hex(),
            0,
            CompactionMode::Full,
            1_700_000_000_000,
        );
        let standing = StandingSummary::from_doc(stamp_a, &standing_doc);

        // Concurrent field merge at older HLC 90@B: standing stamp is STILL 100@A!
        let after_merge = make_record(
            "d1",
            1,
            stamp_a,
            Some([2u8; 16]),
            vec![(origin_a, Hlc::new(100, 0)), (origin_b, Hlc::new(90, 0))],
        );
        // covers_record must return false because origin_b@90 is not in standing vv!
        assert!(!covers_record(&cov_before.version_vector, &after_merge.view));
        // And plan_group_compaction must detect mismatch and force FullRecompact (not NoOp or Incremental)!
        let plan = plan_group_compaction(vec![after_merge], Some(&standing), &cfg);
        assert!(
            matches!(plan, CompactionPlan::FullRecompact { .. }),
            "Field merge with older stamp must force FullRecompact, got {plan:?}"
        );
    }
}
