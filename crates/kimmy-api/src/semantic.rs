//! Shared semantic subscription parsing, scoring, deduplication, rendering, and cap enforcement.
//!
//! Used by both WebSocket `watch` (`crate::watch`) and webhook dispatch (`crate::webhooks`,
//! `crate::dispatch`) so validation, similarity scoring, multi-chunk deduplication, and payload
//! shapes never diverge across transports.

use std::collections::{HashSet, VecDeque};

use axum::http::StatusCode;
use bson::{Binary, Document, doc, spec::BinarySubtype};
use kimmy_core::{DocId, Epoch, Hlc, Metric, NodeId, ResumeToken, VectorConfig, VectorRecord};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::error::{ApiError, ErrorCode};
use crate::json::{bson_to_json, document_to_json};
use crate::state::SharedState;

/// Operation name for semantic subscription matches on both WebSocket `watch` and webhooks.
pub const SEMANTIC_MATCH: &str = "semanticMatch";

/// Invalidate reason emitted when a collection's `VectorConfig` changes or is removed while a
/// semantic subscription is active.
pub const VECTOR_CONFIG_CHANGED: &str = "vectorConfigChanged";

/// Default maximum active semantic subscriptions per collection (shared across active WebSocket
/// semantic watches and registered semantic webhooks).
pub const DEFAULT_MAX_SEMANTIC_SUBSCRIPTIONS: usize = 64;

/// Maximum number of `(source, source_stamp, set)` keys remembered per stream/subscription for
/// multi-chunk deduplication.
const DEDUP_CACHE_CAP: usize = 8_192;

/// Caller-supplied semantic subscription specification (WebSocket `semantic` query JSON or webhook
/// `semantic` body object).
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SemanticInput {
    /// Query text embedded once at subscription start / webhook creation or update.
    /// Mutually exclusive with `vector`. Requires a server-side embedding provider.
    #[serde(default, deserialize_with = "crate::json::non_null_field")]
    pub query: Option<String>,
    /// Pre-computed query vector of length `VectorConfig::dim`.
    /// Mutually exclusive with `query`.
    #[serde(default, deserialize_with = "crate::json::non_null_field")]
    pub vector: Option<Vec<f32>>,
    /// Mandatory minimum similarity score (higher is better, same scale as `vector_search`).
    #[serde(rename = "minScore")]
    pub min_score: f64,
}

impl SemanticInput {
    /// Parse a JSON string (WebSocket query parameter) into a [`SemanticInput`].
    pub fn from_json_str(raw: &str) -> Result<Self, ApiError> {
        serde_json::from_str(raw)
            .map_err(|e| ApiError::bad_request(format!("invalid semantic JSON: {e}")))
    }

    /// Parse a JSON value (webhook request body field) into a [`SemanticInput`].
    pub fn from_json_value(value: &Value) -> Result<Self, ApiError> {
        if !value.is_object() {
            return Err(ApiError::bad_request("semantic must be a JSON object"));
        }
        serde_json::from_value(value.clone())
            .map_err(|e| ApiError::bad_request(format!("invalid semantic specification: {e}")))
    }
}

/// Validated, resolved semantic subscription ready for O(1)-per-subscription chunk scoring.
#[derive(Clone, Debug, PartialEq)]
pub struct ResolvedSemantic {
    /// Original query text when subscribed with `query` (for public display in webhook listings).
    pub query: Option<String>,
    /// Resolved query embedding vector (length matches `VectorConfig::dim`, finite squared norm).
    pub query_vector: Vec<f32>,
    /// Mandatory minimum similarity score (higher is better, finite).
    pub min_score: f64,
    /// Similarity metric captured from the collection's `VectorConfig`.
    pub metric: Metric,
    /// Fingerprint of the collection's `VectorConfig` at subscription creation/update time.
    pub config_fingerprint: u64,
}

impl ResolvedSemantic {
    /// Validate `input` against the collection's `VectorConfig`, embedding `query` once if text
    /// was provided.
    pub async fn resolve(
        state: &SharedState,
        config: &VectorConfig,
        input: SemanticInput,
    ) -> Result<Self, ApiError> {
        if !input.min_score.is_finite() || !(input.min_score as f32).is_finite() {
            return Err(ApiError::bad_request("semantic.minScore must be a finite number"));
        }
        let (query, query_vector) = match (input.query, input.vector) {
            (Some(_), Some(_)) => {
                return Err(ApiError::bad_request(
                    "semantic subscription must provide either `query` or `vector`, not both",
                ));
            }
            (None, None) => {
                return Err(ApiError::bad_request(
                    "semantic subscription must provide either `query` or `vector`",
                ));
            }
            (None, Some(vector)) => {
                if vector.len() != config.dim {
                    return Err(ApiError::bad_request(format!(
                        "semantic.vector has {} dimensions, but this collection stores {}",
                        vector.len(),
                        config.dim
                    )));
                }
                if !kimmy_vector::search::searchable(&vector) {
                    return Err(ApiError::bad_request(
                        "semantic.vector contains non-finite values or a squared length that \
                         overflows 32-bit float",
                    ));
                }
                (None, vector)
            }
            (Some(text), None) => {
                if text.trim().is_empty() {
                    return Err(ApiError::bad_request("semantic.query must be a non-empty string"));
                }
                let vector = crate::vectors::embed_query_text(state, config, &text).await?;
                if vector.len() != config.dim {
                    return Err(ApiError::new(
                        StatusCode::BAD_GATEWAY,
                        ErrorCode::ProviderError,
                        format!(
                            "the embedding provider returned {} dimensions, expected {}",
                            vector.len(),
                            config.dim
                        ),
                    ));
                }
                (Some(text), vector)
            }
        };

        Ok(Self {
            query,
            query_vector,
            min_score: input.min_score,
            metric: config.metric,
            config_fingerprint: config.fingerprint(),
        })
    }

    /// Encode this resolved subscription for storage inside `__kimmy.__webhooks`.
    pub fn to_bson_doc(&self) -> Document {
        let mut bytes = Vec::with_capacity(self.query_vector.len() * 4);
        for &v in &self.query_vector {
            bytes.extend_from_slice(&v.to_le_bytes());
        }
        let mut doc = doc! {
            "minScore": self.min_score,
            "queryVector": Binary { subtype: BinarySubtype::Generic, bytes },
            "metric": metric_name(self.metric),
            "configFingerprint": self.config_fingerprint as i64,
        };
        if let Some(q) = &self.query {
            doc.insert("query", q.clone());
        }
        doc
    }

    /// Decode a stored semantic subscription from a `__kimmy.__webhooks` BSON subdocument.
    pub fn from_bson_doc(doc: &Document) -> Result<Self, ApiError> {
        let min_score = doc
            .get_f64("minScore")
            .map_err(|_| ApiError::bad_request("stored semantic.minScore is missing or invalid"))?;
        if !min_score.is_finite() || !(min_score as f32).is_finite() {
            return Err(ApiError::bad_request("stored semantic.minScore is not finite"));
        }
        let query_vector = decode_vector_binary(doc)?;
        if query_vector.is_empty() || !kimmy_vector::search::searchable(&query_vector) {
            return Err(ApiError::bad_request("stored semantic.queryVector is invalid"));
        }
        let metric =
            doc.get_str("metric").ok().and_then(parse_metric_name).ok_or_else(|| {
                ApiError::bad_request("stored semantic.metric is missing or invalid")
            })?;
        let config_fingerprint = doc
            .get_i64("configFingerprint")
            .map(|bits| bits as u64)
            .map_err(|_| ApiError::bad_request("stored semantic.configFingerprint is missing"))?;
        let query = doc.get_str("query").ok().map(str::to_string);
        Ok(Self { query, query_vector, min_score, metric, config_fingerprint })
    }

    /// Public JSON view for webhook listings and PATCH responses.
    pub fn to_public_json(doc: &Document) -> Value {
        let min_score = doc.get_f64("minScore").unwrap_or_default();
        let mut out = json!({ "minScore": min_score });
        if let Ok(query) = doc.get_str("query") {
            out["query"] = json!(query);
        } else if let Ok(vector) = decode_vector_binary(doc) {
            out["vector"] = json!(vector);
        }
        out
    }
}

fn decode_vector_binary(doc: &Document) -> Result<Vec<f32>, ApiError> {
    let bytes = doc
        .get_binary_generic("queryVector")
        .map_err(|_| ApiError::bad_request("stored semantic.queryVector is missing or invalid"))?;
    if !bytes.len().is_multiple_of(4) {
        return Err(ApiError::bad_request("stored semantic.queryVector has invalid byte length"));
    }
    let (chunks, _) = bytes.as_chunks::<4>();
    let mut out = Vec::with_capacity(chunks.len());
    for chunk in chunks {
        out.push(f32::from_le_bytes(*chunk));
    }
    Ok(out)
}

fn metric_name(metric: Metric) -> &'static str {
    match metric {
        Metric::Cosine => "cosine",
        Metric::Dot => "dot",
        Metric::Euclidean => "euclidean",
    }
}

fn parse_metric_name(name: &str) -> Option<Metric> {
    match name {
        "cosine" => Some(Metric::Cosine),
        "dot" => Some(Metric::Dot),
        "euclidean" => Some(Metric::Euclidean),
        _ => None,
    }
}

/// Unique identity of one document embedding write (shared by all chunks of that write).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct VectorSetKey {
    pub source: DocId,
    pub source_hlc: Hlc,
    pub source_node: NodeId,
    pub source_epoch: Epoch,
    pub set: Hlc,
}

impl VectorSetKey {
    pub fn of(record: &VectorRecord) -> Self {
        Self {
            source: record.source.clone(),
            source_hlc: record.source_hlc,
            source_node: record.source_node,
            source_epoch: record.source_epoch,
            set: record.set,
        }
    }

    /// Stable dedup stamp for this document embedding write, identical across all chunks and peers.
    pub fn vector_stamp(&self) -> String {
        format!(
            "{}-{}-{}-{}",
            self.source_hlc,
            self.source_node,
            self.source_epoch.to_hex(),
            self.set
        )
    }
}

/// The best-scoring chunk of one document embedding that satisfied `minScore`.
#[derive(Clone, Debug, PartialEq)]
pub struct SemanticMatch {
    pub source: DocId,
    pub score: f32,
    pub chunk_index: u32,
    pub vector_stamp: String,
}

/// Score one document embedding's chunks against `sem` and return the best-scoring chunk if its
/// similarity is at least `sem.min_score`.
///
/// Ties are broken deterministically by smallest `chunk` index. Empty-set delete markers, vectors
/// with mismatched dimensions or non-finite norms, and records stamped with a different
/// `VectorConfig` fingerprint are skipped.
pub fn score_chunks(sem: &ResolvedSemantic, records: &[VectorRecord]) -> Option<SemanticMatch> {
    let mut best: Option<(f32, u32, &VectorRecord)> = None;
    for record in records {
        if record.is_empty_set() {
            continue;
        }
        if record.vector.len() != sem.query_vector.len() {
            continue;
        }
        if record.config.is_some_and(|fp| fp != sem.config_fingerprint) {
            continue;
        }
        if !kimmy_vector::search::searchable(&record.vector) {
            continue;
        }
        let score = kimmy_core::similarity(&sem.query_vector, &record.vector, sem.metric);
        if !score.is_finite() {
            continue;
        }
        let better = match best {
            None => true,
            Some((best_score, best_chunk, _)) => {
                score.total_cmp(&best_score).is_gt()
                    || (score.total_cmp(&best_score).is_eq() && record.chunk < best_chunk)
            }
        };
        if better {
            best = Some((score, record.chunk, record));
        }
    }

    let (score, chunk_index, record) = best?;
    if score < (sem.min_score as f32) {
        return None;
    }
    Some(SemanticMatch {
        source: record.source.clone(),
        score,
        chunk_index,
        vector_stamp: VectorSetKey::of(record).vector_stamp(),
    })
}

/// Decode a non-empty chunk `VectorRecord` from a shadow collection's oplog entry body.
///
/// Empty-set delete markers carry no embedding and never produce a semantic match, so they
/// return `None` here and are skipped before any parent or shadow read.
pub fn decode_vector_entry(entry: &kimmy_core::OplogEntry) -> Option<VectorRecord> {
    if !matches!(entry.kind, kimmy_core::OpKind::Insert | kimmy_core::OpKind::Replace) {
        return None;
    }
    let body = entry.body.as_deref()?;
    let record = bson::deserialize_from_slice::<VectorRecord>(body).ok()?;
    if record.is_empty_set() {
        return None;
    }
    Some(record)
}

/// Bounded FIFO deduplication cache of emitted [`VectorSetKey`]s so multi-chunk documents emit at
/// most once per document embedding while keeping per-subscription memory strictly bounded.
#[derive(Clone, Debug)]
pub struct BoundedSetCache {
    seen: HashSet<VectorSetKey>,
    order: VecDeque<VectorSetKey>,
    cap: usize,
}

impl Default for BoundedSetCache {
    fn default() -> Self {
        Self::with_capacity(DEDUP_CACHE_CAP)
    }
}

impl BoundedSetCache {
    pub fn with_capacity(cap: usize) -> Self {
        Self { seen: HashSet::new(), order: VecDeque::new(), cap: cap.max(1) }
    }

    pub fn contains(&self, key: &VectorSetKey) -> bool {
        self.seen.contains(key)
    }

    pub fn insert(&mut self, key: VectorSetKey) -> bool {
        if !self.seen.insert(key.clone()) {
            return false;
        }
        self.order.push_back(key);
        while self.order.len() > self.cap {
            if let Some(evicted) = self.order.pop_front() {
                self.seen.remove(&evicted);
            }
        }
        true
    }
}

/// Render a `semanticMatch` event for WebSocket `watch`.
pub fn render_ws_semantic_match(
    db: &str,
    coll: &str,
    matched: &SemanticMatch,
    parent_doc: &Document,
    token: &ResumeToken,
    cluster_time: Hlc,
) -> Value {
    json!({
        "operationType": SEMANTIC_MATCH,
        "database": db,
        "collection": coll,
        "documentKey": { "_id": bson_to_json(&matched.source.to_bson()) },
        "document": document_to_json(parent_doc),
        "score": matched.score,
        "chunkIndex": matched.chunk_index,
        "vectorStamp": matched.vector_stamp,
        "resumeToken": token.encode(),
        "clusterTime": cluster_time.to_string(),
    })
}

/// Render a `semanticMatch` event for webhook delivery.
pub fn render_webhook_semantic_match(
    event_id: &str,
    db: &str,
    coll: &str,
    matched: &SemanticMatch,
    parent_doc: Option<&Document>,
    cluster_time: Hlc,
    omitted_reason: Option<&str>,
) -> Value {
    let mut payload = json!({
        "eventId": event_id,
        "operationType": SEMANTIC_MATCH,
        "database": db,
        "collection": coll,
        "documentKey": { "_id": bson_to_json(&matched.source.to_bson()) },
        "score": matched.score,
        "chunkIndex": matched.chunk_index,
        "vectorStamp": matched.vector_stamp,
        "clusterTime": cluster_time.to_string(),
    });
    if let Some(doc) = parent_doc {
        payload["document"] = document_to_json(doc);
    } else if let Some(reason) = omitted_reason {
        payload["documentOmitted"] = json!(reason);
    }
    payload
}

/// RAII guard tracking one active WebSocket semantic watch on `(db, coll)`.
/// Dropping the guard decrements the active counter on [`crate::AppState`].
pub struct SemanticWatchGuard {
    state: SharedState,
    key: (String, String),
}

impl Drop for SemanticWatchGuard {
    fn drop(&mut self) {
        let mut watches = self.state.semantic_watches.lock();
        if let Some(count) = watches.get_mut(&self.key) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                watches.remove(&self.key);
            }
        }
    }
}

/// Fast, non-authoritative cap pre-check run before awaiting an external embedding provider or
/// outbound DNS lookup so over-cap requests fail promptly without amplifying upstream calls.
pub fn precheck_semantic_cap(state: &SharedState, db: &str, coll: &str) -> Result<(), ApiError> {
    let cap = state.max_semantic_subscriptions();
    let webhooks = crate::webhooks::count_semantic_webhooks(state, db, coll)?;
    let key = (db.to_string(), coll.to_string());
    let active_ws = state.semantic_watches.lock().get(&key).copied().unwrap_or(0);
    if active_ws.saturating_add(webhooks) >= cap {
        return Err(semantic_cap_error(db, coll, cap));
    }
    Ok(())
}

/// Reserve one WebSocket semantic watch slot on `(db, coll)`, enforcing
/// `vector.max_semantic_subscriptions` atomically under [`crate::AppState::semantic_cap_lock`]
/// across active WebSocket semantic watches and registered semantic webhooks.
pub async fn acquire_ws_slot(
    state: &SharedState,
    db: &str,
    coll: &str,
) -> Result<SemanticWatchGuard, ApiError> {
    // Waited for without a thread: who holds it walks the registry.
    let _cap_guard = state.semantic_cap_lock.lock().await;
    let cap = state.max_semantic_subscriptions();
    let webhooks = crate::webhooks::count_semantic_webhooks(state, db, coll)?;
    let key = (db.to_string(), coll.to_string());
    let mut watches = state.semantic_watches.lock();
    let active_ws = watches.get(&key).copied().unwrap_or(0);
    if active_ws.saturating_add(webhooks) >= cap {
        return Err(semantic_cap_error(db, coll, cap));
    }
    *watches.entry(key.clone()).or_insert(0) += 1;
    Ok(SemanticWatchGuard { state: SharedState::clone(state), key })
}

/// Enforce `vector.max_semantic_subscriptions` while the caller already holds
/// [`crate::AppState::semantic_cap_lock`] across the cap check and webhook commit.
pub fn check_webhook_cap_locked(state: &SharedState, db: &str, coll: &str) -> Result<(), ApiError> {
    let cap = state.max_semantic_subscriptions();
    let webhooks = crate::webhooks::count_semantic_webhooks(state, db, coll)?;
    let key = (db.to_string(), coll.to_string());
    let active_ws = state.semantic_watches.lock().get(&key).copied().unwrap_or(0);
    if active_ws.saturating_add(webhooks) >= cap {
        return Err(semantic_cap_error(db, coll, cap));
    }
    Ok(())
}

/// Build the `429 rate_limited` refusal when `vector.max_semantic_subscriptions` is reached.
pub fn semantic_cap_error(db: &str, coll: &str, cap: usize) -> ApiError {
    ApiError::new(
        StatusCode::TOO_MANY_REQUESTS,
        ErrorCode::RateLimited,
        format!(
            "semantic subscription cap ({cap}) reached for collection \"{db}\".\"{coll}\"; \
             close an active semantic watch, remove a semantic webhook, or raise \
             vector.max_semantic_subscriptions"
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_record(chunk: u32, vector: Vec<f32>, config: Option<u64>) -> VectorRecord {
        VectorRecord {
            source: DocId::Int64(42),
            chunk,
            source_hlc: Hlc::new(100, 1),
            source_node: NodeId::from_bytes([7; 16]),
            source_epoch: Epoch::ZERO,
            source_lives: Vec::new(),
            marker: false,
            set: Hlc::new(100, 2),
            source_oldest: Some(Hlc::new(100, 1)),
            vector,
            text: format!("chunk {chunk}"),
            config,
            text_fp: None,
        }
    }

    #[test]
    fn score_chunks_picks_best_chunk_and_respects_min_score() {
        let sem = ResolvedSemantic {
            query: None,
            query_vector: vec![1.0, 0.0, 0.0],
            min_score: 0.75,
            metric: Metric::Cosine,
            config_fingerprint: 999,
        };
        let chunks = vec![
            sample_record(0, vec![0.5, 0.866, 0.0], Some(999)), // ~0.50
            sample_record(1, vec![0.95, 0.312, 0.0], Some(999)), // ~0.95 (best)
            sample_record(2, vec![0.8, 0.6, 0.0], Some(999)),   // 0.80
        ];
        let hit = score_chunks(&sem, &chunks).expect("should match");
        assert_eq!(hit.source, DocId::Int64(42));
        assert_eq!(hit.chunk_index, 1);
        assert!(hit.score > 0.94, "expected ~0.95, got {}", hit.score);

        // Raise threshold above best chunk -> no match.
        let strict = ResolvedSemantic { min_score: 0.99, ..sem };
        assert!(score_chunks(&strict, &chunks).is_none());
    }

    #[test]
    fn score_chunks_skips_mismatched_config_and_dimension() {
        let sem = ResolvedSemantic {
            query: None,
            query_vector: vec![1.0, 0.0],
            min_score: 0.5,
            metric: Metric::Cosine,
            config_fingerprint: 111,
        };
        let mismatched = vec![
            sample_record(0, vec![1.0, 0.0], Some(222)), // wrong fingerprint
            sample_record(1, vec![1.0, 0.0, 0.0], Some(111)), // wrong dim
        ];
        assert!(score_chunks(&sem, &mismatched).is_none());
    }

    #[test]
    fn resolved_semantic_bson_round_trips_and_public_json_hides_internals() {
        let sem = ResolvedSemantic {
            query: Some("shipping delay".into()),
            query_vector: vec![0.25, -0.5, 0.75],
            min_score: 0.7,
            metric: Metric::Dot,
            config_fingerprint: u64::MAX - 5,
        };
        let doc = sem.to_bson_doc();
        let decoded = ResolvedSemantic::from_bson_doc(&doc).unwrap();
        assert_eq!(decoded, sem);

        let public = ResolvedSemantic::to_public_json(&doc);
        assert_eq!(public["query"], "shipping delay");
        assert!((public["minScore"].as_f64().unwrap() - 0.7).abs() < 1e-6);
        assert!(public.get("configFingerprint").is_none());
        assert!(public.get("queryVector").is_none());
    }

    #[test]
    fn bounded_set_cache_evicts_oldest_at_capacity() {
        let mut cache = BoundedSetCache::with_capacity(2);
        let k1 = VectorSetKey {
            source: DocId::Int64(1),
            source_hlc: Hlc::new(1, 0),
            source_node: NodeId::from_bytes([1; 16]),
            source_epoch: Epoch::ZERO,
            set: Hlc::new(1, 1),
        };
        let k2 = VectorSetKey { source: DocId::Int64(2), ..k1.clone() };
        let k3 = VectorSetKey { source: DocId::Int64(3), ..k1.clone() };
        assert!(cache.insert(k1.clone()));
        assert!(!cache.insert(k1.clone()));
        assert!(cache.insert(k2.clone()));
        assert!(cache.insert(k3.clone()));
        assert!(!cache.contains(&k1));
        assert!(cache.contains(&k2));
        assert!(cache.contains(&k3));
    }

    #[test]
    fn decode_vector_entry_skips_empty_set_markers() {
        let chunk = sample_record(0, vec![1.0, 0.0], Some(111));
        let empty = VectorRecord::empty_set(
            chunk.source.clone(),
            kimmy_core::Stamp::new(chunk.source_hlc, chunk.source_node, chunk.source_epoch),
            Hlc::new(2, 0),
            None,
            Vec::new(),
            Some(111),
            None,
        );
        let entry_for = |rec: &VectorRecord| kimmy_core::OplogEntry {
            stamp: kimmy_core::Stamp::new(
                Hlc::new(10, 0),
                NodeId::from_bytes([1; 16]),
                Epoch::ZERO,
            ),
            collection: kimmy_core::CollectionId::derive("app", "docs.__vectors"),
            kind: kimmy_core::OpKind::Replace,
            doc_id: Some(DocId::String("k".into())),
            body: Some(bson::serialize_to_vec(rec).unwrap()),
            meta: None,
        };
        assert_eq!(decode_vector_entry(&entry_for(&chunk)), Some(chunk));
        assert_eq!(decode_vector_entry(&entry_for(&empty)), None);
    }
}
