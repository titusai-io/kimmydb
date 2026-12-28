//! Prompt assembly, pure-JSON `output_schema` validation, and bounded hierarchical tree folding
//! (ADR-290 §4.5 & §4.6).

use async_trait::async_trait;
use base64::Engine as _;
use bson::{Bson, Document};
use kimmy_core::{SummaryConfig, json_schema::Schema};
use kimmy_task::Shutdown;

use crate::coverage::{CompactionMode, CompactionPlan, SourceRecord, extract_dot_path};
use crate::error::{Result, SummaryError};
use crate::provider::{ChatMessage, CompletionRequest, SummaryProvider, TokenUsage};

/// Default system instructions used when `SummaryConfig.instructions` is `None`.
pub const DEFAULT_INSTRUCTIONS: &str = "Maintain an accurate, concise, factual summary of the \
    provided records. Preserve key entities, decisions, facts, preferences, and open items. \
    Do not invent facts not present in the source records.";

/// Minimum per-call content chunk budget after subtracting prompt framing overhead.
pub const MIN_CHUNK_CHARS: usize = 500;

/// Maximum recursive reduction depth for hierarchical tree folding.
pub const MAX_FOLD_DEPTH: usize = 4;

/// Maximum total outbound LLM calls allowed for a single group compaction.
pub const MAX_FOLD_CALLS: usize = 64;

/// Conservative framing overhead reserved for system prompt + user wrapper text.
const PROMPT_FRAMING_OVERHEAD: usize = 256;

/// Gate consulted before every outbound LLM call during single-shot or multi-step folding.
///
/// The worker uses this to re-check shutdown, ownership, majority visibility, active configuration
/// fingerprint, per-collection rate limiting, and global concurrency permits before every batch
/// call, as well as to record provider call and hierarchical fold metrics.
#[async_trait]
pub trait FoldGate: Send {
    /// Opaque guard held across the outbound LLM call (e.g. an owned semaphore permit).
    type CallGuard: Send;

    /// Called before each outbound LLM request. Returning `Err(SummaryError::Cancelled)` aborts
    /// cleanly without recording a provider failure.
    async fn before_call(&mut self) -> Result<Self::CallGuard>;

    /// Called after each completed outbound LLM request to record token usage.
    fn record_usage(&mut self, usage: TokenUsage);

    /// Called once when a compaction enters multi-batch hierarchical tree folding.
    fn record_hierarchical_fold(&mut self);
}

/// No-op [`FoldGate`] for unit tests exercising prompt assembly and folding directly.
#[derive(Default)]
pub struct UnboundedGate {
    pub calls: usize,
    pub hierarchical_folds: usize,
    pub total_input_tokens: u64,
    pub total_output_tokens: u64,
}

#[async_trait]
impl FoldGate for UnboundedGate {
    type CallGuard = ();

    async fn before_call(&mut self) -> Result<Self::CallGuard> {
        self.calls += 1;
        Ok(())
    }

    fn record_usage(&mut self, usage: TokenUsage) {
        self.total_input_tokens += usage.input_tokens;
        self.total_output_tokens += usage.output_tokens;
    }

    fn record_hierarchical_fold(&mut self) {
        self.hierarchical_folds += 1;
    }
}

/// Output of [`execute_compaction`].
#[derive(Clone, Debug)]
pub struct CompactionOutput {
    pub summary: Bson,
    pub mode: CompactionMode,
    pub incremental_count: u32,
    pub calls_made: usize,
}

/// Convert a BSON value to clean plain JSON (no Extended JSON `$numberInt` / `$numberLong`
/// wrappers). Used both for `output_schema` serialization and readable source record formatting.
pub fn bson_to_plain_json(value: &Bson) -> serde_json::Value {
    match value {
        Bson::Null | Bson::Undefined => serde_json::Value::Null,
        Bson::Boolean(b) => serde_json::Value::Bool(*b),
        Bson::String(s) | Bson::Symbol(s) => serde_json::Value::String(s.clone()),
        Bson::Int32(i) => serde_json::Value::from(*i),
        Bson::Int64(i) => serde_json::Value::from(*i),
        Bson::Double(f) => serde_json::Number::from_f64(*f)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        Bson::Array(items) => {
            serde_json::Value::Array(items.iter().map(bson_to_plain_json).collect())
        }
        Bson::Document(doc) => document_to_plain_json(doc),
        Bson::ObjectId(oid) => serde_json::Value::String(oid.to_hex()),
        Bson::DateTime(dt) => serde_json::Value::String(
            dt.try_to_rfc3339_string().unwrap_or_else(|_| dt.timestamp_millis().to_string()),
        ),
        Bson::Binary(b) => {
            serde_json::Value::String(base64::engine::general_purpose::STANDARD.encode(&b.bytes))
        }
        Bson::RegularExpression(re) => {
            serde_json::Value::String(format!("/{}/{}", re.pattern, re.options))
        }
        Bson::Timestamp(ts) => serde_json::Value::String(format!("{}:{}", ts.time, ts.increment)),
        Bson::Decimal128(d) => serde_json::Value::String(d.to_string()),
        Bson::MinKey => serde_json::Value::String("MinKey".into()),
        Bson::MaxKey => serde_json::Value::String("MaxKey".into()),
        Bson::JavaScriptCode(c) => serde_json::Value::String(c.clone()),
        Bson::JavaScriptCodeWithScope(c) => serde_json::Value::String(c.code.clone()),
        Bson::DbPointer(_) => serde_json::Value::Null,
    }
}

/// Convert a BSON [`Document`] to a plain JSON object (preserving field order).
pub fn document_to_plain_json(doc: &Document) -> serde_json::Value {
    let mut map = serde_json::Map::with_capacity(doc.len());
    for (k, v) in doc {
        map.insert(k.clone(), bson_to_plain_json(v));
    }
    serde_json::Value::Object(map)
}

/// Convert a plain JSON value returned by an LLM into BSON.
pub fn plain_json_to_bson(value: &serde_json::Value) -> std::result::Result<Bson, String> {
    match value {
        serde_json::Value::Null => Ok(Bson::Null),
        serde_json::Value::Bool(b) => Ok(Bson::Boolean(*b)),
        serde_json::Value::String(s) => Ok(Bson::String(s.clone())),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                if let Ok(i32_val) = i32::try_from(i) {
                    Ok(Bson::Int32(i32_val))
                } else {
                    Ok(Bson::Int64(i))
                }
            } else if let Some(u) = n.as_u64() {
                if let Ok(i64_val) = i64::try_from(u) {
                    Ok(Bson::Int64(i64_val))
                } else {
                    Ok(Bson::Double(u as f64))
                }
            } else if let Some(f) = n.as_f64() {
                if f.is_finite() {
                    Ok(Bson::Double(f))
                } else {
                    Err("non-finite floating-point number is not valid JSON".into())
                }
            } else {
                Err("unsupported JSON number".into())
            }
        }
        serde_json::Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(plain_json_to_bson(item)?);
            }
            Ok(Bson::Array(out))
        }
        serde_json::Value::Object(map) => {
            let mut doc = Document::new();
            for (k, v) in map {
                doc.insert(k.clone(), plain_json_to_bson(v)?);
            }
            Ok(Bson::Document(doc))
        }
    }
}

/// Convert a plain JSON object into a BSON [`Document`], rejecting non-object roots.
pub fn plain_json_to_document(value: &serde_json::Value) -> std::result::Result<Document, String> {
    match plain_json_to_bson(value)? {
        Bson::Document(doc) => Ok(doc),
        other => Err(format!("expected a JSON object root, got {:?}", other.element_type())),
    }
}

fn insert_nested_path(target: &mut Document, path: &str, value: Bson) {
    let segs: Vec<&str> = path.split('.').collect();
    if segs.is_empty() {
        return;
    }
    let mut cur = target;
    for &seg in &segs[..segs.len() - 1] {
        let entry = cur.entry(seg.to_string()).or_insert_with(|| Bson::Document(Document::new()));
        if !matches!(entry, Bson::Document(_)) {
            *entry = Bson::Document(Document::new());
        }
        let Bson::Document(sub) = entry else { unreachable!() };
        cur = sub;
    }
    cur.insert(segs[segs.len() - 1].to_string(), value);
}

/// Deterministically format a source document for prompt inclusion.
///
/// When `fields` is `Some`, projects only the listed dot-paths **and always includes `_id`** so
/// document attribution stays deterministic even if none of the projected fields exist on a doc.
pub fn format_source_doc(doc: &Document, fields: Option<&[String]>) -> String {
    match fields {
        None => serde_json::to_string(&document_to_plain_json(doc)).unwrap_or_default(),
        Some(paths) => {
            let mut projected = Document::new();
            if let Some(id) = doc.get("_id") {
                projected.insert("_id", id.clone());
            }
            for path in paths {
                if path == "_id" {
                    continue;
                }
                if let Some(val) = extract_dot_path(doc, path) {
                    insert_nested_path(&mut projected, path, val.clone());
                }
            }
            serde_json::to_string(&document_to_plain_json(&projected)).unwrap_or_default()
        }
    }
}

/// Split a single rendered item into UTF-8-safe labeled chunks when it exceeds `budget` characters.
pub fn split_oversized_item(doc_label: &str, rendered: &str, budget: usize) -> Vec<String> {
    let budget = budget.max(1);
    let total_chars = rendered.chars().count();
    if total_chars <= budget {
        return vec![rendered.to_string()];
    }

    // Reserve enough characters for the `[doc <label> part i/k]: ` header.
    let truncated_label: String = doc_label.chars().take(64).collect();
    // Estimate max header length conservatively (up to 6-digit part numbers).
    let est_header_len = format!("[doc {truncated_label} part 999999/999999]: ").chars().count();
    let payload_cap = if budget > est_header_len + 16 {
        budget - est_header_len
    } else {
        // Extremely tiny budget fallback: ensure forward progress with short header.
        (budget / 2).max(1)
    };

    let mut raw_slices: Vec<&str> = Vec::new();
    let mut start_byte = 0usize;
    let mut chars_in_slice = 0usize;
    for (byte_idx, _) in rendered.char_indices() {
        if chars_in_slice == payload_cap {
            raw_slices.push(&rendered[start_byte..byte_idx]);
            start_byte = byte_idx;
            chars_in_slice = 0;
        }
        chars_in_slice += 1;
    }
    if start_byte < rendered.len() {
        raw_slices.push(&rendered[start_byte..]);
    }

    let total_parts = raw_slices.len();
    raw_slices
        .into_iter()
        .enumerate()
        .map(|(i, slice)| format!("[doc {truncated_label} part {}/{total_parts}]: {slice}", i + 1))
        .collect()
}

/// Pack ordered items sequentially into batches of at most `budget` characters each.
pub fn pack_items(items: &[String], budget: usize) -> Vec<String> {
    let budget = budget.max(1);
    let mut batches = Vec::new();
    let mut current = String::new();
    let mut current_chars = 0usize;

    for item in items {
        let item_chars = item.chars().count();
        if current.is_empty() {
            current.push_str(item);
            current_chars = item_chars;
        } else if current_chars + 1 + item_chars <= budget {
            current.push('\n');
            current.push_str(item);
            current_chars += 1 + item_chars;
        } else {
            batches.push(std::mem::take(&mut current));
            current.push_str(item);
            current_chars = item_chars;
        }
    }
    if !current.is_empty() {
        batches.push(current);
    }
    batches
}

fn render_records_for_budget(
    records: &[SourceRecord],
    fields: Option<&[String]>,
    budget: usize,
) -> Vec<String> {
    let mut items = Vec::with_capacity(records.len());
    for r in records {
        let rendered = format_source_doc(&r.doc, fields);
        let label = r.doc_id.to_string();
        items.extend(split_oversized_item(&label, &rendered, budget));
    }
    items
}

fn strip_markdown_json_fence(raw: &str) -> &str {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("```") {
        // Drop optional language tag on the opening fence line (e.g. ```json).
        let after_lang = match rest.find('\n') {
            Some(nl) => &rest[nl + 1..],
            None => return trimmed,
        };
        if let Some(inner) = after_lang.strip_suffix("```") {
            return inner.trim();
        }
    }
    trimmed
}

/// Validate a raw LLM reply against optional `output_schema`.
pub fn parse_and_validate_response(
    raw_content: &str,
    compiled_schema: Option<&Schema>,
    provider_name: &'static str,
) -> std::result::Result<Bson, ValidationOutcome> {
    let trimmed = raw_content.trim();
    if trimmed.is_empty() {
        return Err(ValidationOutcome::Empty { provider: provider_name });
    }
    let Some(schema) = compiled_schema else {
        return Ok(Bson::String(trimmed.to_string()));
    };
    let candidate = strip_markdown_json_fence(trimmed);
    let parsed: serde_json::Value = serde_json::from_str(candidate)
        .map_err(|e| ValidationOutcome::SchemaFailure(format!("invalid JSON: {e}")))?;
    let doc = plain_json_to_document(&parsed).map_err(ValidationOutcome::SchemaFailure)?;
    match schema.failure(&doc) {
        Ok(None) => Ok(Bson::Document(doc)),
        Ok(Some(reason)) => Err(ValidationOutcome::SchemaFailure(reason)),
        Err(stopped) => Err(ValidationOutcome::SchemaFailure(stopped.to_string())),
    }
}

#[derive(Debug)]
pub enum ValidationOutcome {
    Empty { provider: &'static str },
    SchemaFailure(String),
}

fn build_system_prompt(
    instructions: &str,
    plain_schema: Option<&serde_json::Value>,
    intermediate: bool,
) -> String {
    if intermediate {
        return format!(
            "{instructions}\n\nYou are summarizing one ordered chunk of a larger collection. \
             Produce concise, factual intermediate notes preserving all concrete entities, \
             numbers, dates, decisions, and open items so they can be merged with other chunks."
        );
    }
    match plain_schema {
        None => instructions.to_string(),
        Some(schema) => {
            let schema_text = serde_json::to_string(schema).unwrap_or_default();
            format!(
                "{instructions}\n\nReturn ONLY a valid JSON object matching this JSON Schema \
                 (no prose or commentary outside the JSON object):\n{schema_text}"
            )
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn invoke_single_call<G: FoldGate>(
    messages: Vec<ChatMessage>,
    plain_schema: Option<serde_json::Value>,
    compiled_schema: Option<&Schema>,
    max_output_tokens: Option<u32>,
    provider: &dyn SummaryProvider,
    shutdown: &Shutdown,
    gate: &mut G,
    calls_used: &mut usize,
) -> Result<Bson> {
    if *calls_used >= MAX_FOLD_CALLS {
        return Err(SummaryError::FoldBudgetExceeded {
            calls: *calls_used + 1,
            max_calls: MAX_FOLD_CALLS,
        });
    }

    let req = CompletionRequest {
        messages: messages.clone(),
        output_schema: plain_schema.clone(),
        max_output_tokens,
    };

    let guard = gate.before_call().await?;
    *calls_used += 1;
    let first = provider.complete(&req, shutdown).await;
    drop(guard);
    let first = first?;
    gate.record_usage(first.usage);

    match parse_and_validate_response(&first.content, compiled_schema, provider.name()) {
        Ok(val) => Ok(val),
        Err(ValidationOutcome::Empty { provider: name }) => {
            Err(SummaryError::EmptyResponse { provider: name })
        }
        Err(ValidationOutcome::SchemaFailure(first_reason)) => {
            // At most 1 corrective retry on invalid JSON / schema violation (ADR-290 §4.6).
            if *calls_used >= MAX_FOLD_CALLS {
                return Err(SummaryError::SchemaValidationFailed { detail: first_reason });
            }
            let mut retry_messages = messages;
            retry_messages.push(ChatMessage::assistant(first.content));
            retry_messages.push(ChatMessage::user(format!(
                "Your previous response did not satisfy the required JSON Schema: {first_reason}. \
                 Respond with ONLY a valid JSON object matching the schema."
            )));
            let retry_req = CompletionRequest {
                messages: retry_messages,
                output_schema: plain_schema,
                max_output_tokens,
            };
            let guard = gate.before_call().await?;
            *calls_used += 1;
            let second = provider.complete(&retry_req, shutdown).await;
            drop(guard);
            let second = second?;
            gate.record_usage(second.usage);

            match parse_and_validate_response(&second.content, compiled_schema, provider.name()) {
                Ok(val) => Ok(val),
                Err(ValidationOutcome::Empty { provider: name }) => {
                    Err(SummaryError::EmptyResponse { provider: name })
                }
                Err(ValidationOutcome::SchemaFailure(second_reason)) => {
                    Err(SummaryError::SchemaValidationFailed { detail: second_reason })
                }
            }
        }
    }
}

fn max_output_tokens_of(config: &SummaryConfig) -> Option<u32> {
    match &config.provider {
        kimmy_core::SummaryProviderConfig::OpenAi { max_output_tokens, .. } => *max_output_tokens,
        kimmy_core::SummaryProviderConfig::Profile { .. } => None,
    }
}

/// Execute an `Incremental` or `FullRecompact` [`CompactionPlan`] using bounded hierarchical tree
/// folding when inputs exceed `max_input_chars`.
pub async fn execute_compaction<G: FoldGate>(
    plan: &CompactionPlan,
    config: &SummaryConfig,
    provider: &dyn SummaryProvider,
    shutdown: &Shutdown,
    gate: &mut G,
) -> Result<CompactionOutput> {
    let instructions = config.instructions.as_deref().unwrap_or(DEFAULT_INSTRUCTIONS);
    let compiled_schema = match &config.output_schema {
        Some(doc) => Some(Schema::parse_stored(&Bson::Document(doc.clone())).map_err(|e| {
            SummaryError::SchemaValidationFailed {
                detail: format!("invalid stored output_schema: {e}"),
            }
        })?),
        None => None,
    };
    let plain_schema = config.output_schema.as_ref().map(document_to_plain_json);
    let max_output_tokens = max_output_tokens_of(config);

    let system_prompt_final = build_system_prompt(instructions, plain_schema.as_ref(), false);
    let prompt_overhead = system_prompt_final.chars().count() + PROMPT_FRAMING_OVERHEAD;
    let budget =
        config.compaction.max_input_chars.saturating_sub(prompt_overhead).max(MIN_CHUNK_CHARS);

    let mut calls_used = 0usize;

    match plan {
        CompactionPlan::NoOp | CompactionPlan::DeleteEmpty { .. } => {
            unreachable!("execute_compaction only handles Incremental and FullRecompact plans");
        }
        CompactionPlan::Incremental {
            previous_summary,
            previous_incremental_count,
            newly_arrived,
            all_records,
            ..
        } => {
            let prev_str = match previous_summary {
                Bson::String(s) => s.clone(),
                other => serde_json::to_string(&bson_to_plain_json(other)).unwrap_or_default(),
            };
            let prev_chars = prev_str.chars().count();

            // Low-budget fallback (ADR-290 §4.5 #4): when the previous summary consumes half or
            // more of the budget (or leaves less than MIN_CHUNK_CHARS), fall back to full
            // hierarchical tree folding over all live records.
            if prev_chars >= budget / 2 || budget.saturating_sub(prev_chars) < MIN_CHUNK_CHARS {
                let summary = run_full_compaction(
                    all_records,
                    config,
                    instructions,
                    &system_prompt_final,
                    plain_schema,
                    compiled_schema.as_ref(),
                    max_output_tokens,
                    budget,
                    provider,
                    shutdown,
                    gate,
                    &mut calls_used,
                )
                .await?;
                return Ok(CompactionOutput {
                    summary,
                    mode: CompactionMode::Full,
                    incremental_count: 0,
                    calls_made: calls_used,
                });
            }

            let inc_budget = budget - prev_chars;
            let items =
                render_records_for_budget(newly_arrived, config.fields.as_deref(), inc_budget);
            let batches = pack_items(&items, inc_budget);

            if batches.len() > MAX_FOLD_CALLS / 2 {
                let summary = run_full_compaction(
                    all_records,
                    config,
                    instructions,
                    &system_prompt_final,
                    plain_schema,
                    compiled_schema.as_ref(),
                    max_output_tokens,
                    budget,
                    provider,
                    shutdown,
                    gate,
                    &mut calls_used,
                )
                .await?;
                return Ok(CompactionOutput {
                    summary,
                    mode: CompactionMode::Full,
                    incremental_count: 0,
                    calls_made: calls_used,
                });
            }

            let mut running = prev_str;
            let last_idx = batches.len().saturating_sub(1);
            let intermediate_sys = build_system_prompt(instructions, None, true);
            for (idx, batch) in batches.iter().enumerate() {
                let is_final = idx == last_idx;
                let sys = if is_final { &system_prompt_final } else { &intermediate_sys };
                let user = format!(
                    "Previous summary:\n{running}\n\nNewly arrived records to incorporate:\n{batch}"
                );
                let result = invoke_single_call(
                    vec![ChatMessage::system(sys.clone()), ChatMessage::user(user)],
                    if is_final { plain_schema.clone() } else { None },
                    if is_final { compiled_schema.as_ref() } else { None },
                    max_output_tokens,
                    provider,
                    shutdown,
                    gate,
                    &mut calls_used,
                )
                .await?;
                if is_final {
                    return Ok(CompactionOutput {
                        summary: result,
                        mode: CompactionMode::Incremental,
                        incremental_count: previous_incremental_count.saturating_add(1),
                        calls_made: calls_used,
                    });
                }
                running = match result {
                    Bson::String(s) => s,
                    other => serde_json::to_string(&bson_to_plain_json(&other)).unwrap_or_default(),
                };
                // Guard multi-batch incremental fold (ADR-290 §4.5): if an intermediate summary
                // expands to >= budget / 2 (or leaves < MIN_CHUNK_CHARS for the next batch), fall
                // back to full hierarchical tree folding instead of exceeding max_input_chars.
                let running_chars = running.chars().count();
                if running_chars >= budget / 2
                    || budget.saturating_sub(running_chars) < MIN_CHUNK_CHARS
                {
                    let summary = run_full_compaction(
                        all_records,
                        config,
                        instructions,
                        &system_prompt_final,
                        plain_schema,
                        compiled_schema.as_ref(),
                        max_output_tokens,
                        budget,
                        provider,
                        shutdown,
                        gate,
                        &mut calls_used,
                    )
                    .await?;
                    return Ok(CompactionOutput {
                        summary,
                        mode: CompactionMode::Full,
                        incremental_count: 0,
                        calls_made: calls_used,
                    });
                }
            }

            unreachable!("non-empty newly_arrived produces at least one batch")
        }
        CompactionPlan::FullRecompact { all_records, .. } => {
            let summary = run_full_compaction(
                all_records,
                config,
                instructions,
                &system_prompt_final,
                plain_schema,
                compiled_schema.as_ref(),
                max_output_tokens,
                budget,
                provider,
                shutdown,
                gate,
                &mut calls_used,
            )
            .await?;
            Ok(CompactionOutput {
                summary,
                mode: CompactionMode::Full,
                incremental_count: 0,
                calls_made: calls_used,
            })
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_full_compaction<G: FoldGate>(
    all_records: &[SourceRecord],
    config: &SummaryConfig,
    instructions: &str,
    system_prompt_final: &str,
    plain_schema: Option<serde_json::Value>,
    compiled_schema: Option<&Schema>,
    max_output_tokens: Option<u32>,
    budget: usize,
    provider: &dyn SummaryProvider,
    shutdown: &Shutdown,
    gate: &mut G,
    calls_used: &mut usize,
) -> Result<Bson> {
    let items = render_records_for_budget(all_records, config.fields.as_deref(), budget);
    let batches = pack_items(&items, budget);

    // Single batch: one LLM call directly with final instructions + output_schema.
    if batches.len() == 1 {
        let user = format!("Source records to summarize:\n{}", batches[0]);
        return invoke_single_call(
            vec![ChatMessage::system(system_prompt_final.to_string()), ChatMessage::user(user)],
            plain_schema,
            compiled_schema,
            max_output_tokens,
            provider,
            shutdown,
            gate,
            calls_used,
        )
        .await;
    }

    // Multi-batch recursive hierarchical tree fold (ADR-290 §4.5 #6).
    gate.record_hierarchical_fold();
    if *calls_used + batches.len() + 1 > MAX_FOLD_CALLS {
        return Err(SummaryError::FoldBudgetExceeded {
            calls: *calls_used + batches.len() + 1,
            max_calls: MAX_FOLD_CALLS,
        });
    }

    let intermediate_sys = build_system_prompt(instructions, None, true);
    let mut intermediates: Vec<String> = Vec::with_capacity(batches.len());
    let total_leaf = batches.len();
    for (i, batch) in batches.into_iter().enumerate() {
        let user = format!("Source records chunk {}/{total_leaf}:\n{batch}", i + 1);
        let note = invoke_single_call(
            vec![ChatMessage::system(intermediate_sys.clone()), ChatMessage::user(user)],
            None,
            None,
            max_output_tokens,
            provider,
            shutdown,
            gate,
            calls_used,
        )
        .await?;
        let text = match note {
            Bson::String(s) => s,
            other => serde_json::to_string(&bson_to_plain_json(&other)).unwrap_or_default(),
        };
        intermediates.push(text);
    }

    let mut prev_total_chars: usize = intermediates.iter().map(|s| s.chars().count()).sum();

    for depth in 1..=MAX_FOLD_DEPTH {
        let mut sized_notes = Vec::with_capacity(intermediates.len());
        for (i, note) in intermediates.iter().enumerate() {
            let label = format!("chunk-{}", i + 1);
            sized_notes.extend(split_oversized_item(&label, note, budget));
        }
        let reduce_batches = pack_items(&sized_notes, budget);

        if reduce_batches.len() == 1 {
            let user = format!(
                "Synthesize the following ordered intermediate summaries into the final summary:\n{}",
                reduce_batches[0]
            );
            return invoke_single_call(
                vec![ChatMessage::system(system_prompt_final.to_string()), ChatMessage::user(user)],
                plain_schema,
                compiled_schema,
                max_output_tokens,
                provider,
                shutdown,
                gate,
                calls_used,
            )
            .await;
        }

        if depth == MAX_FOLD_DEPTH {
            return Err(SummaryError::FoldNonConvergent {
                depth,
                detail: format!(
                    "intermediates still required {} batches after {MAX_FOLD_DEPTH} reduction levels",
                    reduce_batches.len()
                ),
            });
        }

        if *calls_used + reduce_batches.len() + 1 > MAX_FOLD_CALLS {
            return Err(SummaryError::FoldBudgetExceeded {
                calls: *calls_used + reduce_batches.len() + 1,
                max_calls: MAX_FOLD_CALLS,
            });
        }

        let mut next_intermediates = Vec::with_capacity(reduce_batches.len());
        let n_batches = reduce_batches.len();
        for (i, batch) in reduce_batches.into_iter().enumerate() {
            let user = format!(
                "Combine these ordered intermediate summaries (reduce level {depth}, part {}/{n_batches}):\n{batch}",
                i + 1
            );
            let reduced = invoke_single_call(
                vec![ChatMessage::system(intermediate_sys.clone()), ChatMessage::user(user)],
                None,
                None,
                max_output_tokens,
                provider,
                shutdown,
                gate,
                calls_used,
            )
            .await?;
            let text = match reduced {
                Bson::String(s) => s,
                other => serde_json::to_string(&bson_to_plain_json(&other)).unwrap_or_default(),
            };
            next_intermediates.push(text);
        }

        let new_total_chars: usize = next_intermediates.iter().map(|s| s.chars().count()).sum();
        // Must shrink by at least 20% between reduction levels.
        if new_total_chars.saturating_mul(100) > prev_total_chars.saturating_mul(80) {
            return Err(SummaryError::FoldNonConvergent {
                depth,
                detail: format!(
                    "intermediate size did not shrink by at least 20% ({prev_total_chars} -> {new_total_chars} chars)"
                ),
            });
        }
        prev_total_chars = new_total_chars;
        intermediates = next_intermediates;
    }

    Err(SummaryError::FoldNonConvergent {
        depth: MAX_FOLD_DEPTH,
        detail: "exhausted hierarchical fold depth".into(),
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bson::doc;
    use kimmy_core::{
        DocId, Epoch, Hlc, NodeId, Stamp, SummaryCompactionConfig, SummaryProviderConfig,
    };
    use kimmy_storage::codec::RecordView;

    use super::*;
    use crate::coverage::compute_coverage;
    use crate::provider::{CompletionResponse, FakeSummaryProvider};

    fn make_source(id: &str, text: &str, ts: u64) -> SourceRecord {
        let doc_id = DocId::String(id.into());
        let encoded_key = kimmy_core::keyenc::encode(&doc_id.to_bson()).unwrap();
        let stamp = Stamp::new(Hlc::new(ts, 0), NodeId::generate(), Epoch::ZERO);
        SourceRecord {
            doc_id,
            encoded_key,
            view: RecordView::plain(stamp, true),
            doc: doc! { "_id": id, "body": text, "extra": "ignored" },
        }
    }

    fn base_config(max_input_chars: usize) -> SummaryConfig {
        SummaryConfig {
            group_by: None,
            order_by: None,
            fields: Some(vec!["body".into()]),
            instructions: Some("Summarize factually.".into()),
            output_schema: None,
            provider: SummaryProviderConfig::OpenAi {
                model: "gpt-4o-mini".into(),
                endpoint: None,
                api_key_env: "OPENAI_API_KEY".into(),
                max_output_tokens: None,
            },
            compaction: SummaryCompactionConfig {
                max_input_chars,
                ..SummaryCompactionConfig::default()
            },
        }
    }

    #[test]
    fn format_source_doc_always_includes_id_and_projects_fields() {
        let d = doc! { "_id": "doc-1", "a": { "b": 42 }, "secret": "nope" };
        let rendered = format_source_doc(&d, Some(&["a.b".into()]));
        let parsed: serde_json::Value = serde_json::from_str(&rendered).unwrap();
        assert_eq!(parsed["_id"], "doc-1");
        assert_eq!(parsed["a"]["b"], 42);
        assert!(parsed.get("secret").is_none());

        // Even when none of the projected fields exist, `_id` is still present.
        let missing = doc! { "_id": "doc-2", "other": 1 };
        let rendered_missing = format_source_doc(&missing, Some(&["nonexistent".into()]));
        assert_eq!(rendered_missing, r#"{"_id":"doc-2"}"#);
    }

    #[test]
    fn oversized_utf8_document_splits_cleanly_without_truncation() {
        let payload = "é".repeat(1200);
        let parts = split_oversized_item("doc-utf8", &payload, 500);
        assert!(parts.len() >= 3);
        for (i, p) in parts.iter().enumerate() {
            assert!(p.chars().count() <= 500, "part {i} exceeded budget: {}", p.chars().count());
            assert!(p.starts_with(&format!("[doc doc-utf8 part {}/{}]: ", i + 1, parts.len())));
        }
        let reconstructed: String = parts.iter().map(|p| p.split_once("]: ").unwrap().1).collect();
        assert_eq!(reconstructed, payload);
    }

    #[tokio::test]
    async fn free_text_empty_reply_is_rejected() {
        let cfg = base_config(4_000);
        let recs = vec![make_source("1", "hello", 100)];
        let plan = CompactionPlan::FullRecompact {
            standing_stamp: None,
            target_coverage: compute_coverage(&recs),
            all_records: recs,
        };
        let provider = FakeSummaryProvider::new();
        provider.push_content("   \n  ");
        let shutdown = Shutdown::new();
        let mut gate = UnboundedGate::default();
        let err =
            execute_compaction(&plan, &cfg, &provider, &shutdown, &mut gate).await.unwrap_err();
        assert!(matches!(err, SummaryError::EmptyResponse { .. }));
        assert!(err.is_permanent());
    }

    #[tokio::test]
    async fn structured_output_schema_retries_once_then_succeeds_or_fails_permanently() {
        let mut cfg = base_config(4_000);
        cfg.output_schema = Some(doc! {
            "type": "object",
            "required": ["headline", "count"],
            "properties": {
                "headline": { "type": "string" },
                "count": { "type": "number", "minimum": 1 }
            },
            "additionalProperties": false
        });
        let recs = vec![make_source("1", "hello", 100)];
        let plan = CompactionPlan::FullRecompact {
            standing_stamp: None,
            target_coverage: compute_coverage(&recs),
            all_records: recs,
        };
        let shutdown = Shutdown::new();

        // 1st reply invalid JSON, 2nd reply valid (even wrapped in ```json fence) -> succeeds!
        let provider = FakeSummaryProvider::new();
        provider.push_content("not json at all");
        provider.push_content("```json\n{\"headline\":\"Ok\",\"count\":2}\n```");
        let mut gate = UnboundedGate::default();
        let out = execute_compaction(&plan, &cfg, &provider, &shutdown, &mut gate).await.unwrap();
        assert_eq!(out.calls_made, 2);
        assert_eq!(out.summary, Bson::Document(doc! { "headline": "Ok", "count": 2i32 }));
        // Verify corrective retry message was appended with error detail.
        let calls = provider.calls();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[1].messages.len(), 4);
        assert_eq!(calls[1].messages[2].role, "assistant");
        assert!(calls[1].messages[3].content.contains("invalid JSON"));

        // 2 consecutive schema violations -> Permanent SchemaValidationFailed (no 3rd call!).
        let provider2 = FakeSummaryProvider::new();
        provider2.push_content(r#"{"headline":"missing count"}"#);
        provider2.push_content(r#"{"headline":"bad count","count":0}"#);
        let mut gate2 = UnboundedGate::default();
        let err =
            execute_compaction(&plan, &cfg, &provider2, &shutdown, &mut gate2).await.unwrap_err();
        assert!(matches!(err, SummaryError::SchemaValidationFailed { .. }));
        assert!(err.is_permanent());
        assert_eq!(provider2.call_count(), 2);
    }

    #[tokio::test]
    async fn hierarchical_tree_folding_reduces_oversized_input_and_tracks_folds() {
        let cfg = base_config(1_000); // budget = ~700 chars
        let recs: Vec<SourceRecord> =
            (0..8).map(|i| make_source(&format!("d{i}"), &"alpha ".repeat(40), 100 + i)).collect();
        let plan = CompactionPlan::FullRecompact {
            standing_stamp: None,
            target_coverage: compute_coverage(&recs),
            all_records: recs,
        };
        let provider = FakeSummaryProvider::new();
        provider.set_handler(Arc::new(|req| {
            let is_synth = req.messages.iter().any(|m| m.content.contains("Synthesize"));
            let content = if is_synth {
                "FINAL SYNTHESIZED SUMMARY".to_string()
            } else {
                "compact note".to_string()
            };
            Ok(CompletionResponse {
                content,
                usage: TokenUsage { input_tokens: 10, output_tokens: 5 },
            })
        }));
        let shutdown = Shutdown::new();
        let mut gate = UnboundedGate::default();
        let out = execute_compaction(&plan, &cfg, &provider, &shutdown, &mut gate).await.unwrap();
        assert_eq!(out.summary, Bson::String("FINAL SYNTHESIZED SUMMARY".into()));
        assert_eq!(gate.hierarchical_folds, 1);
        assert!(
            out.calls_made >= 3,
            "expected leaf calls + final synthesis, got {}",
            out.calls_made
        );
    }

    #[tokio::test]
    async fn incremental_low_budget_falls_back_to_full_compaction() {
        let cfg = base_config(1_000); // budget ~= 700, budget/2 ~= 350
        let r1 = make_source("d1", "first", 100);
        let r2 = make_source("d2", "second", 200);
        let plan = CompactionPlan::Incremental {
            standing_stamp: r1.view.stamp,
            previous_summary: Bson::String("P".repeat(450)), // >= budget / 2!
            previous_incremental_count: 5,
            newly_arrived: vec![r2.clone()],
            all_records: vec![r1, r2],
            target_coverage: compute_coverage(&[]),
        };
        let provider = FakeSummaryProvider::new();
        provider.push_content("fresh full summary");
        let shutdown = Shutdown::new();
        let mut gate = UnboundedGate::default();
        let out = execute_compaction(&plan, &cfg, &provider, &shutdown, &mut gate).await.unwrap();
        assert_eq!(out.mode, CompactionMode::Full);
        assert_eq!(out.incremental_count, 0);
        assert_eq!(out.summary, Bson::String("fresh full summary".into()));
    }

    #[tokio::test]
    async fn multi_batch_incremental_falls_back_to_full_when_intermediate_expands() {
        let cfg = base_config(1_400); // budget ~= 1100; prev_chars = 50 (< budget/2)
        // Two newly arrived records that force 2 incremental batches (~700 chars each).
        let r1 = make_source("d1", &"a".repeat(650), 100);
        let r2 = make_source("d2", &"b".repeat(650), 200);
        let plan = CompactionPlan::Incremental {
            standing_stamp: r1.view.stamp,
            previous_summary: Bson::String("short prev".into()),
            previous_incremental_count: 2,
            newly_arrived: vec![r1.clone(), r2.clone()],
            all_records: vec![r1, r2],
            target_coverage: compute_coverage(&[]),
        };
        let provider = FakeSummaryProvider::new();
        // First intermediate incremental call returns an expanded 700-char string (>= budget/2),
        // triggering fallback to full tree compaction!
        provider.push_content("E".repeat(700));
        provider.set_handler(Arc::new(|req| {
            let is_synth = req.messages.iter().any(|m| m.content.contains("Synthesize"));
            let content = if is_synth {
                "full fallback summary".to_string()
            } else {
                "compact chunk".to_string()
            };
            Ok(CompletionResponse { content, usage: TokenUsage::default() })
        }));
        let shutdown = Shutdown::new();
        let mut gate = UnboundedGate::default();
        let out = execute_compaction(&plan, &cfg, &provider, &shutdown, &mut gate).await.unwrap();
        assert_eq!(out.mode, CompactionMode::Full);
        assert_eq!(out.incremental_count, 0);
        assert_eq!(out.summary, Bson::String("full fallback summary".into()));
        assert_eq!(gate.hierarchical_folds, 1);
    }

    #[tokio::test]
    async fn fold_budget_exceeded_and_non_convergent_fail_permanently() {
        let cfg = base_config(1_000);
        // > 63 leaf batches -> immediate FoldBudgetExceeded without burning LLM calls!
        let huge_recs: Vec<SourceRecord> =
            (0..70).map(|i| make_source(&format!("d{i}"), &"x".repeat(600), 100 + i)).collect();
        let plan = CompactionPlan::FullRecompact {
            standing_stamp: None,
            target_coverage: compute_coverage(&huge_recs),
            all_records: huge_recs,
        };
        let provider = FakeSummaryProvider::new();
        let shutdown = Shutdown::new();
        let mut gate = UnboundedGate::default();
        let err =
            execute_compaction(&plan, &cfg, &provider, &shutdown, &mut gate).await.unwrap_err();
        assert!(matches!(err, SummaryError::FoldBudgetExceeded { .. }));
        assert!(err.is_permanent());
        assert_eq!(provider.call_count(), 0, "must reject upfront before calling LLM");

        // Non-convergent fold: provider always echoes 450-char notes that never shrink!
        let recs: Vec<SourceRecord> =
            (0..6).map(|i| make_source(&format!("n{i}"), &"y".repeat(500), 100 + i)).collect();
        let plan2 = CompactionPlan::FullRecompact {
            standing_stamp: None,
            target_coverage: compute_coverage(&recs),
            all_records: recs,
        };
        let provider2 = FakeSummaryProvider::new();
        provider2.set_handler(Arc::new(|_| {
            Ok(CompletionResponse { content: "Z".repeat(450), usage: TokenUsage::default() })
        }));
        let mut gate2 = UnboundedGate::default();
        let err2 =
            execute_compaction(&plan2, &cfg, &provider2, &shutdown, &mut gate2).await.unwrap_err();
        assert!(matches!(err2, SummaryError::FoldNonConvergent { .. }));
        assert!(err2.is_permanent());
    }
}
