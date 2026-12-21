//! Per-collection LLM summary shadow configuration and centralized multi-shadow helpers.
//!
//! Lives in `kimmy-core` alongside [`crate::vector_meta`] because storage writes
//! and buries summary shadows, the summary worker reads provider and compaction
//! settings, auth inherits source-collection grants, and the API validates
//! user input.

use bson::{Bson, Document};
use serde::{Deserialize, Serialize};

/// Suffix appended to a collection's name to hold its LLM-maintained summaries.
///
/// The `__` prefix on the segment is reserved for system objects, so a user
/// cannot create a collection that collides with a summary shadow.
pub const SUMMARY_SUFFIX: &str = ".__summaries";

/// The `_id` of the single summary document produced when `group_by` is `None`.
pub const WHOLE_COLLECTION_GROUP_ID: &str = "__all";

/// Default base URL for an `open_ai` summary provider when `endpoint` is omitted.
pub const OPENAI_ENDPOINT: &str = "https://api.openai.com/v1";

/// The shadow collection name for a source collection.
pub fn shadow_name(collection: &str) -> String {
    format!("{collection}{SUMMARY_SUFFIX}")
}

/// Alias for [`shadow_name`].
pub fn shadow_name_of(collection: &str) -> String {
    shadow_name(collection)
}

/// Whether a name refers to a summary shadow collection (`{coll}.__summaries`).
pub fn is_shadow(name: &str) -> bool {
    name.ends_with(SUMMARY_SUFFIX)
}

/// The source collection a summary shadow serves, or `None` if `name` is not a summary shadow.
pub fn base_name(name: &str) -> Option<&str> {
    name.strip_suffix(SUMMARY_SUFFIX)
}

/// Alias for [`base_name`].
pub fn source_name_of(name: &str) -> Option<&str> {
    base_name(name)
}

/// Whether `name` uses the reserved `.__summaries` suffix or segment (`*.__summaries` or `*.__summaries.*`).
pub fn is_reserved_name(name: &str) -> bool {
    is_shadow(name) || name.contains(".__summaries.")
}

/// Whether `name` is any derived shadow collection (`*.__vectors` or `*.__summaries`,
/// including `*.__summaries.__vectors`).
pub fn is_any_shadow(name: &str) -> bool {
    crate::vector_meta::is_shadow(name) || is_shadow(name)
}

/// All dependent shadow collection names owned by `name` (in burial order):
/// - ordinary `base`    -> `[base.__vectors, base.__summaries, base.__summaries.__vectors]`
/// - `base.__summaries` -> `[base.__summaries.__vectors]`
/// - `*.__vectors`      -> `[]`
pub fn dependent_shadow_names(name: &str) -> Vec<String> {
    if crate::vector_meta::is_shadow(name) {
        Vec::new()
    } else if is_shadow(name) {
        vec![crate::vector_meta::shadow_name(name)]
    } else {
        let sum = shadow_name(name);
        let sum_vec = crate::vector_meta::shadow_name(&sum);
        vec![crate::vector_meta::shadow_name(name), sum, sum_vec]
    }
}

/// Ancestor chain of a shadow, nearest parent first:
/// - `base.__summaries.__vectors` -> `["base.__summaries", "base"]`
/// - `base.__summaries`           -> `["base"]`
/// - `base.__vectors`             -> `["base"]`
/// - ordinary `base`              -> `[]`
pub fn parent_chain(name: &str) -> Vec<&str> {
    let mut chain = Vec::new();
    let mut cur = name;
    loop {
        if let Some(p) = crate::vector_meta::base_name(cur) {
            chain.push(p);
            cur = p;
        } else if let Some(p) = base_name(cur) {
            chain.push(p);
            cur = p;
        } else {
            break;
        }
    }
    chain
}

/// Per-collection LLM summary shadow configuration.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SummaryConfig {
    /// Optional dot-path to group source documents by. Absent => whole-collection summary (`_id: "__all"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_by: Option<String>,
    /// Optional dot-path to sort source documents within each group. Absent => write HLC stamp order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order_by: Option<String>,
    /// Optional subset of source document fields (dot-paths) sent to the LLM. Absent => full document.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fields: Option<Vec<String>>,
    /// Custom system instructions for the LLM. Absent => server default factual summarization prompt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
    /// Optional pure JSON Schema (`kimmy_core::json_schema::Schema`, root `type: "object"`, no `bsonType`
    /// or non-JSON BSON values). Absent => free-text string in `summary`; present => validated BSON document.
    #[serde(default, skip_serializing_if = "Option::is_none", with = "opt_stored_schema")]
    pub output_schema: Option<Document>,
    pub provider: SummaryProviderConfig,
    #[serde(default)]
    pub compaction: SummaryCompactionConfig,
}

impl PartialEq for SummaryConfig {
    fn eq(&self, other: &Self) -> bool {
        self.group_by == other.group_by
            && self.order_by == other.order_by
            && self.fields == other.fields
            && self.instructions == other.instructions
            && self.output_schema.as_ref().map(crate::validator::stored_schema::canonical)
                == other.output_schema.as_ref().map(crate::validator::stored_schema::canonical)
            && self.provider == other.provider
            && self.compaction == other.compaction
    }
}

impl Eq for SummaryConfig {}

mod opt_stored_schema {
    use bson::Document;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    use crate::validator::stored_schema;

    pub fn serialize<S: Serializer>(schema: &Option<Document>, s: S) -> Result<S::Ok, S::Error> {
        match schema {
            Some(doc) if s.is_human_readable() => Some(stored_schema::canonical(doc)).serialize(s),
            Some(doc) => Some(doc).serialize(s),
            None => s.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Document>, D::Error> {
        Option::<Document>::deserialize(d)
    }
}

/// LLM provider configuration for a summary shadow.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SummaryProviderConfig {
    OpenAi {
        model: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        endpoint: Option<String>,
        #[serde(default = "default_openai_key_env")]
        api_key_env: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_output_tokens: Option<u32>,
    },
    Profile {
        name: String,
    },
}

fn default_openai_key_env() -> String {
    "OPENAI_API_KEY".to_string()
}

impl SummaryProviderConfig {
    pub fn name(&self) -> &'static str {
        match self {
            Self::OpenAi { .. } => "openai",
            Self::Profile { .. } => "profile",
        }
    }

    /// Base URL for this provider, with the dialect's default applied when `endpoint` is omitted.
    /// Returns `None` for `Profile`, whose endpoint is resolved server-side.
    pub fn endpoint(&self) -> Option<&str> {
        match self {
            Self::OpenAi { endpoint, .. } => Some(endpoint.as_deref().unwrap_or(OPENAI_ENDPOINT)),
            Self::Profile { .. } => None,
        }
    }

    /// Name of the environment variable holding the provider API key, if inline.
    pub fn api_key_env(&self) -> Option<&str> {
        match self {
            Self::OpenAi { api_key_env, .. } => Some(api_key_env),
            Self::Profile { .. } => None,
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        match self {
            Self::OpenAi { model, endpoint, api_key_env, max_output_tokens } => {
                if model.trim().is_empty() {
                    return Err("summary.provider.model must not be empty".into());
                }
                if api_key_env.trim().is_empty() {
                    return Err("summary.provider.api_key_env must not be empty".into());
                }
                if let Some(url) = endpoint {
                    check_url(url)?;
                }
                if let Some(tokens) = max_output_tokens
                    && !(16..=128_000).contains(tokens)
                {
                    return Err(format!(
                        "summary.provider.max_output_tokens ({tokens}) must be between 16 and 128000"
                    ));
                }
                Ok(())
            }
            Self::Profile { name } => {
                if name.trim().is_empty() {
                    return Err("summary.provider.name must not be empty".into());
                }
                Ok(())
            }
        }
    }
}

fn check_url(url: &str) -> Result<(), String> {
    if url.starts_with("http://") || url.starts_with("https://") {
        Ok(())
    } else {
        Err(format!("endpoint {url:?} must start with http:// or https://"))
    }
}

/// Compaction cadence, input budget, and rate-limiting settings for a summary shadow.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SummaryCompactionConfig {
    /// Coalescing debounce window in milliseconds (default 2000, range 0..=300_000).
    pub debounce_ms: u64,
    /// Run a full recompaction after this many consecutive incremental updates (default 20, range 1..=10_000).
    pub full_recompact_every: u32,
    /// Hard character budget per LLM call before triggering explicit hierarchical chunked folding
    /// (default 32_000, range 1_000..=2_000_000).
    pub max_input_chars: usize,
    /// Maximum outbound LLM calls per minute for this collection on the owning member
    /// (default 30, range 1..=6_000).
    pub max_calls_per_minute: u32,
}

impl Default for SummaryCompactionConfig {
    fn default() -> Self {
        Self {
            debounce_ms: 2_000,
            full_recompact_every: 20,
            max_input_chars: 32_000,
            max_calls_per_minute: 30,
        }
    }
}

impl SummaryCompactionConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.debounce_ms > 300_000 {
            return Err(format!(
                "summary.compaction.debounce_ms ({}) exceeds maximum of 300000",
                self.debounce_ms
            ));
        }
        if !(1..=10_000).contains(&self.full_recompact_every) {
            return Err(format!(
                "summary.compaction.full_recompact_every ({}) must be between 1 and 10000",
                self.full_recompact_every
            ));
        }
        if !(1_000..=2_000_000).contains(&self.max_input_chars) {
            return Err(format!(
                "summary.compaction.max_input_chars ({}) must be between 1000 and 2000000",
                self.max_input_chars
            ));
        }
        if !(1..=6_000).contains(&self.max_calls_per_minute) {
            return Err(format!(
                "summary.compaction.max_calls_per_minute ({}) must be between 1 and 6000",
                self.max_calls_per_minute
            ));
        }
        Ok(())
    }
}

/// Validate a summary configuration at configure time.
pub fn validate_summary_config(config: &SummaryConfig) -> Result<(), String> {
    config.validate()
}

impl SummaryConfig {
    /// Reject configurations that cannot work, at configuration time rather than in the background worker.
    pub fn validate(&self) -> Result<(), String> {
        if let Some(path) = &self.group_by {
            validate_dot_path("summary.group_by", path)?;
        }
        if let Some(path) = &self.order_by {
            validate_dot_path("summary.order_by", path)?;
        }
        if let Some(fields) = &self.fields {
            if fields.is_empty() {
                return Err("summary.fields must not be empty when specified".into());
            }
            for field in fields {
                validate_dot_path("summary.fields", field)?;
            }
        }
        if let Some(instructions) = &self.instructions {
            if instructions.trim().is_empty() {
                return Err("summary.instructions must not be blank when specified".into());
            }
            const MAX_INSTRUCTIONS_BYTES: usize = 16_384;
            if instructions.len() > MAX_INSTRUCTIONS_BYTES {
                return Err(format!(
                    "summary.instructions is {} bytes, exceeding the maximum of {MAX_INSTRUCTIONS_BYTES}",
                    instructions.len()
                ));
            }
        }
        if let Some(schema) = &self.output_schema {
            validate_output_schema(schema)?;
        }
        self.provider.validate()?;
        self.compaction.validate()?;
        Ok(())
    }

    /// Stable FNV-1a-64 fingerprint over semantic fields that affect summary output (ADR-203 / ADR-290).
    ///
    /// Includes: `group_by`, `order_by`, `fields`, `instructions`, canonical `output_schema`,
    /// `provider` (`OpenAi { model, endpoint, max_output_tokens }` or `Profile { name }`),
    /// and `compaction.max_input_chars`.
    ///
    /// Excludes: `compaction.debounce_ms`, `compaction.full_recompact_every`,
    /// `compaction.max_calls_per_minute`, and `api_key_env`, so operators can tune
    /// cadence, rate limits, or env var names without triggering recompaction storms.
    pub fn fingerprint(&self) -> u64 {
        const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
        const PRIME: u64 = 0x100_0000_01b3;

        struct Hasher(u64);
        impl Hasher {
            fn write(&mut self, bytes: &[u8]) {
                for &b in bytes {
                    self.0 ^= u64::from(b);
                    self.0 = self.0.wrapping_mul(PRIME);
                }
            }
            fn write_u8(&mut self, v: u8) {
                self.write(&[v]);
            }
            fn write_u64(&mut self, v: u64) {
                self.write(&v.to_le_bytes());
            }
            fn write_str(&mut self, s: &str) {
                self.write_u64(s.len() as u64);
                self.write(s.as_bytes());
            }
            fn write_opt_str(&mut self, s: Option<&str>) {
                match s {
                    None => self.write_u8(0),
                    Some(v) => {
                        self.write_u8(1);
                        self.write_str(v);
                    }
                }
            }
        }

        let mut h = Hasher(OFFSET);
        h.write_str("summary-config-v1");
        h.write_opt_str(self.group_by.as_deref());
        h.write_opt_str(self.order_by.as_deref());
        match &self.fields {
            None => h.write_u8(0),
            Some(fields) => {
                h.write_u8(1);
                h.write_u64(fields.len() as u64);
                for f in fields {
                    h.write_str(f);
                }
            }
        }
        h.write_opt_str(self.instructions.as_deref());
        match &self.output_schema {
            None => h.write_u8(0),
            Some(schema) => {
                h.write_u8(1);
                let canonical =
                    canonicalize_json(crate::validator::stored_schema::canonical(schema));
                let bytes = serde_json::to_vec(&canonical).unwrap_or_default();
                h.write_u64(bytes.len() as u64);
                h.write(&bytes);
            }
        }
        match &self.provider {
            SummaryProviderConfig::OpenAi {
                model,
                endpoint,
                api_key_env: _,
                max_output_tokens,
            } => {
                h.write_u8(1);
                h.write_str(model);
                h.write_str(endpoint.as_deref().unwrap_or(OPENAI_ENDPOINT));
                match max_output_tokens {
                    None => h.write_u8(0),
                    Some(n) => {
                        h.write_u8(1);
                        h.write(&n.to_le_bytes());
                    }
                }
            }
            SummaryProviderConfig::Profile { name } => {
                h.write_u8(2);
                h.write_str(name);
            }
        }
        h.write_u64(self.compaction.max_input_chars as u64);
        h.0
    }

    /// Lowercase 16-character hex encoding of [`Self::fingerprint`].
    pub fn fingerprint_hex(&self) -> String {
        format!("{:016x}", self.fingerprint())
    }
}

fn canonicalize_json(v: serde_json::Value) -> serde_json::Value {
    match v {
        serde_json::Value::Object(map) => {
            let mut entries: Vec<(String, serde_json::Value)> = map.into_iter().collect();
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            let mut out = serde_json::Map::with_capacity(entries.len());
            for (k, val) in entries {
                out.insert(k, canonicalize_json(val));
            }
            serde_json::Value::Object(out)
        }
        serde_json::Value::Array(arr) => {
            serde_json::Value::Array(arr.into_iter().map(canonicalize_json).collect())
        }
        other => other,
    }
}

fn validate_dot_path(field_name: &str, path: &str) -> Result<(), String> {
    if path.is_empty() {
        return Err(format!("{field_name} must not be empty"));
    }
    if path.contains('\0') {
        return Err(format!("{field_name} {path:?} must not contain NUL bytes"));
    }
    for segment in path.split('.') {
        if segment.is_empty() {
            return Err(format!("{field_name} {path:?} contains an empty path segment"));
        }
        if segment.starts_with('$') {
            return Err(format!(
                "{field_name} {path:?} segment {segment:?} must not start with '$'"
            ));
        }
    }
    Ok(())
}

fn validate_output_schema(schema: &Document) -> Result<(), String> {
    // 1. Parse with KimmyDB's strict JSON Schema validator (rejects unknown keywords & invalid constructs).
    crate::json_schema::Schema::parse(&Bson::Document(schema.clone()))
        .map_err(|e| format!("summary.output_schema is invalid: {e}"))?;

    // 2. Require root `"type": "object"` so structured summaries are always queryable BSON documents.
    match schema.get("type") {
        Some(Bson::String(t)) if t == "object" => {}
        _ => {
            return Err("summary.output_schema must specify root \"type\": \"object\"".into());
        }
    }

    // 3. Enforce pure JSON Schema: forbid `bsonType` keyword and any non-JSON BSON values.
    check_pure_json_schema_node(schema, "summary.output_schema")?;
    Ok(())
}

fn check_pure_json_schema_node(doc: &Document, path: &str) -> Result<(), String> {
    if doc.contains_key("bsonType") {
        return Err(format!(
            "{path}: keyword \"bsonType\" is not allowed in summary.output_schema; use standard JSON Schema \"type\""
        ));
    }
    for (k, v) in doc {
        let child_path = format!("{path}.{k}");
        match k.as_str() {
            "properties" | "patternProperties" => {
                if let Bson::Document(map) = v {
                    for (prop_name, sub) in map {
                        let sub_path = format!("{child_path}.{prop_name}");
                        if let Bson::Document(sub_doc) = sub {
                            check_pure_json_schema_node(sub_doc, &sub_path)?;
                        } else {
                            check_pure_json_value(sub, &sub_path)?;
                        }
                    }
                } else {
                    check_pure_json_value(v, &child_path)?;
                }
            }
            "additionalProperties" | "additionalItems" | "not" => {
                if let Bson::Document(sub_doc) = v {
                    check_pure_json_schema_node(sub_doc, &child_path)?;
                } else {
                    check_pure_json_value(v, &child_path)?;
                }
            }
            "items" => match v {
                Bson::Document(sub_doc) => check_pure_json_schema_node(sub_doc, &child_path)?,
                Bson::Array(arr) => {
                    for (i, item) in arr.iter().enumerate() {
                        let item_path = format!("{child_path}[{i}]");
                        if let Bson::Document(sub_doc) = item {
                            check_pure_json_schema_node(sub_doc, &item_path)?;
                        } else {
                            check_pure_json_value(item, &item_path)?;
                        }
                    }
                }
                other => check_pure_json_value(other, &child_path)?,
            },
            "allOf" | "anyOf" | "oneOf" => {
                if let Bson::Array(arr) = v {
                    for (i, item) in arr.iter().enumerate() {
                        let item_path = format!("{child_path}[{i}]");
                        if let Bson::Document(sub_doc) = item {
                            check_pure_json_schema_node(sub_doc, &item_path)?;
                        } else {
                            check_pure_json_value(item, &item_path)?;
                        }
                    }
                } else {
                    check_pure_json_value(v, &child_path)?;
                }
            }
            "dependencies" => {
                if let Bson::Document(map) = v {
                    for (dep_name, sub) in map {
                        let dep_path = format!("{child_path}.{dep_name}");
                        if let Bson::Document(sub_doc) = sub {
                            check_pure_json_schema_node(sub_doc, &dep_path)?;
                        } else {
                            check_pure_json_value(sub, &dep_path)?;
                        }
                    }
                } else {
                    check_pure_json_value(v, &child_path)?;
                }
            }
            _ => check_pure_json_value(v, &child_path)?,
        }
    }
    Ok(())
}

fn check_pure_json_value(val: &Bson, path: &str) -> Result<(), String> {
    match val {
        Bson::String(_) | Bson::Boolean(_) | Bson::Null | Bson::Int32(_) | Bson::Int64(_) => Ok(()),
        Bson::Double(d) if d.is_finite() => Ok(()),
        Bson::Double(_) => Err(format!(
            "{path}: non-finite floating-point value is not allowed in pure JSON summary.output_schema"
        )),
        Bson::Array(arr) => {
            for (i, item) in arr.iter().enumerate() {
                check_pure_json_value(item, &format!("{path}[{i}]"))?;
            }
            Ok(())
        }
        Bson::Document(doc) => {
            for (k, v) in doc {
                check_pure_json_value(v, &format!("{path}.{k}"))?;
            }
            Ok(())
        }
        other => Err(format!(
            "{path}: non-JSON BSON value ({:?}) is not allowed in summary.output_schema",
            other.element_type()
        )),
    }
}

#[cfg(test)]
mod tests {
    use bson::{Binary, Decimal128, doc, oid::ObjectId, spec::BinarySubtype};

    use super::*;

    fn base_config() -> SummaryConfig {
        SummaryConfig {
            group_by: Some("conversation_id".into()),
            order_by: Some("ts".into()),
            fields: Some(vec!["role".into(), "text".into()]),
            instructions: Some("Summarize concisely.".into()),
            output_schema: None,
            provider: SummaryProviderConfig::OpenAi {
                model: "gpt-4o-mini".into(),
                endpoint: None,
                api_key_env: "OPENAI_API_KEY".into(),
                max_output_tokens: Some(1024),
            },
            compaction: SummaryCompactionConfig::default(),
        }
    }

    #[test]
    fn shadow_helpers_cover_vectors_summaries_and_nested_shadows() {
        assert_eq!(shadow_name("chats"), "chats.__summaries");
        assert_eq!(shadow_name_of("chats"), "chats.__summaries");
        assert!(is_shadow("chats.__summaries"));
        assert!(!is_shadow("chats"));
        assert!(!is_shadow("chats.__vectors"));
        assert!(!is_shadow("chats.__summaries.__vectors"));

        assert_eq!(base_name("chats.__summaries"), Some("chats"));
        assert_eq!(source_name_of("chats.__summaries"), Some("chats"));
        assert_eq!(base_name("chats"), None);

        assert!(is_reserved_name("chats.__summaries"));
        assert!(is_reserved_name("chats.__summaries.__vectors"));
        assert!(is_reserved_name("chats.__summaries.extra"));
        assert!(!is_reserved_name("chats"));
        assert!(!is_reserved_name("chats.__summariesx"));

        assert!(is_any_shadow("chats.__vectors"));
        assert!(is_any_shadow("chats.__summaries"));
        assert!(is_any_shadow("chats.__summaries.__vectors"));
        assert!(!is_any_shadow("chats"));

        assert_eq!(
            dependent_shadow_names("chats"),
            vec!["chats.__vectors", "chats.__summaries", "chats.__summaries.__vectors"]
        );
        assert_eq!(
            dependent_shadow_names("chats.__summaries"),
            vec!["chats.__summaries.__vectors"]
        );
        assert!(dependent_shadow_names("chats.__vectors").is_empty());
        assert!(dependent_shadow_names("chats.__summaries.__vectors").is_empty());

        assert_eq!(parent_chain("chats.__summaries.__vectors"), vec!["chats.__summaries", "chats"]);
        assert_eq!(parent_chain("chats.__summaries"), vec!["chats"]);
        assert_eq!(parent_chain("chats.__vectors"), vec!["chats"]);
        assert!(parent_chain("chats").is_empty());
    }

    #[test]
    fn valid_config_passes_and_round_trips_json_and_bson() {
        let mut cfg = base_config();
        cfg.output_schema = Some(doc! {
            "type": "object",
            "required": ["headline", "sentiment"],
            "properties": {
                "headline": { "type": "string" },
                "sentiment": { "type": "string", "enum": ["positive", "neutral", "negative"] },
                "score": { "type": "number", "minimum": 0, "maximum": 1 }
            },
            "additionalProperties": false
        });
        validate_summary_config(&cfg).unwrap();

        let json = serde_json::to_string(&cfg).unwrap();
        let back_json: SummaryConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(back_json, cfg);

        let bson_bytes = bson::serialize_to_vec(&cfg).unwrap();
        let back_bson: SummaryConfig = bson::deserialize_from_slice(&bson_bytes).unwrap();
        assert_eq!(back_bson, cfg);
    }

    #[test]
    fn output_schema_rejects_non_object_root_bsontype_unknown_keywords_and_non_json_values() {
        // Non-object root
        let mut cfg = base_config();
        cfg.output_schema = Some(doc! { "type": "string" });
        assert!(cfg.validate().is_err());

        // Missing root type
        cfg.output_schema = Some(doc! { "properties": { "a": { "type": "string" } } });
        assert!(cfg.validate().is_err());

        // Root bsonType
        cfg.output_schema = Some(doc! { "bsonType": "object" });
        assert!(cfg.validate().is_err());

        // Nested bsonType
        cfg.output_schema = Some(doc! {
            "type": "object",
            "properties": { "a": { "bsonType": "string" } }
        });
        assert!(cfg.validate().is_err());

        // Unknown JSON Schema keyword
        cfg.output_schema = Some(doc! {
            "type": "object",
            "properties": { "a": { "type": "string", "format": "email" } }
        });
        assert!(cfg.validate().is_err());

        // Non-JSON BSON values: ObjectId, Binary, DateTime, Decimal128, NaN, Infinity
        for bad_val in [
            Bson::ObjectId(ObjectId::parse_str("0123456789abcdef01234567").unwrap()),
            Bson::Binary(Binary { subtype: BinarySubtype::Generic, bytes: vec![1, 2] }),
            Bson::DateTime(bson::DateTime::from_millis(1_700_000_000_000)),
            Bson::Decimal128("1.5".parse::<Decimal128>().unwrap()),
            Bson::Double(f64::NAN),
            Bson::Double(f64::INFINITY),
            Bson::Double(f64::NEG_INFINITY),
        ] {
            cfg.output_schema = Some(doc! {
                "type": "object",
                "properties": { "x": { "enum": [bad_val.clone()] } }
            });
            assert!(cfg.validate().is_err(), "must reject non-JSON BSON value {bad_val:?}");
        }

        // A user property literally named "bsonType" with valid JSON Schema type is allowed
        cfg.output_schema = Some(doc! {
            "type": "object",
            "properties": { "bsonType": { "type": "string" } }
        });
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn dot_paths_instructions_provider_and_compaction_bounds_are_enforced() {
        for bad_path in ["", ".a", "a.", "a..b", "$a", "a.$b", "a\0b"] {
            let mut c = base_config();
            c.group_by = Some(bad_path.into());
            assert!(c.validate().is_err(), "group_by {bad_path:?}");

            let mut c = base_config();
            c.order_by = Some(bad_path.into());
            assert!(c.validate().is_err(), "order_by {bad_path:?}");

            let mut c = base_config();
            c.fields = Some(vec![bad_path.into()]);
            assert!(c.validate().is_err(), "fields {bad_path:?}");
        }

        let mut c = base_config();
        c.fields = Some(vec![]);
        assert!(c.validate().is_err());

        let mut c = base_config();
        c.instructions = Some("   ".into());
        assert!(c.validate().is_err());

        let mut c = base_config();
        c.instructions = Some("x".repeat(16_385));
        assert!(c.validate().is_err());

        let mut c = base_config();
        c.provider = SummaryProviderConfig::OpenAi {
            model: " ".into(),
            endpoint: None,
            api_key_env: "OPENAI_API_KEY".into(),
            max_output_tokens: None,
        };
        assert!(c.validate().is_err());

        let mut c = base_config();
        c.provider = SummaryProviderConfig::OpenAi {
            model: "gpt-4o-mini".into(),
            endpoint: Some("ftp://bad".into()),
            api_key_env: "OPENAI_API_KEY".into(),
            max_output_tokens: None,
        };
        assert!(c.validate().is_err());

        let mut c = base_config();
        c.provider = SummaryProviderConfig::OpenAi {
            model: "gpt-4o-mini".into(),
            endpoint: None,
            api_key_env: "OPENAI_API_KEY".into(),
            max_output_tokens: Some(8),
        };
        assert!(c.validate().is_err());

        let mut c = base_config();
        c.provider = SummaryProviderConfig::Profile { name: "".into() };
        assert!(c.validate().is_err());

        let mut c = base_config();
        c.compaction.debounce_ms = 300_001;
        assert!(c.validate().is_err());

        let mut c = base_config();
        c.compaction.full_recompact_every = 0;
        assert!(c.validate().is_err());

        let mut c = base_config();
        c.compaction.max_input_chars = 999;
        assert!(c.validate().is_err());

        let mut c = base_config();
        c.compaction.max_calls_per_minute = 0;
        assert!(c.validate().is_err());
    }

    #[test]
    fn fingerprint_is_pinned_and_excludes_cadence_and_key_env() {
        let a = base_config();
        let fp = a.fingerprint();

        // Changing non-semantic tuning fields and api_key_env does NOT change fingerprint.
        let mut tuned = a.clone();
        tuned.compaction.debounce_ms = 10_000;
        tuned.compaction.full_recompact_every = 50;
        tuned.compaction.max_calls_per_minute = 120;
        if let SummaryProviderConfig::OpenAi { api_key_env, .. } = &mut tuned.provider {
            *api_key_env = "ALT_OPENAI_KEY".into();
        }
        assert_eq!(tuned.fingerprint(), fp);

        // Explicit default OpenAI endpoint canonicalizes to the same fingerprint as None.
        let mut explicit_default = a.clone();
        if let SummaryProviderConfig::OpenAi { endpoint, .. } = &mut explicit_default.provider {
            *endpoint = Some(OPENAI_ENDPOINT.into());
        }
        assert_eq!(explicit_default.fingerprint(), fp);

        // Changing semantic fields DOES change fingerprint.
        let mut diff_group = a.clone();
        diff_group.group_by = None;
        assert_ne!(diff_group.fingerprint(), fp);

        let mut diff_budget = a.clone();
        diff_budget.compaction.max_input_chars = 64_000;
        assert_ne!(diff_budget.fingerprint(), fp);

        let mut diff_model = a.clone();
        if let SummaryProviderConfig::OpenAi { model, .. } = &mut diff_model.provider {
            *model = "gpt-4o".into();
        }
        assert_ne!(diff_model.fingerprint(), fp);

        // Profile hashes its name.
        let mut prof1 = a.clone();
        prof1.provider = SummaryProviderConfig::Profile { name: "fast".into() };
        let mut prof2 = a.clone();
        prof2.provider = SummaryProviderConfig::Profile { name: "smart".into() };
        assert_ne!(prof1.fingerprint(), prof2.fingerprint());
        assert_ne!(prof1.fingerprint(), fp);

        // Output schema field order is canonicalized.
        let mut s1 = a.clone();
        s1.output_schema = Some(doc! {
            "type": "object",
            "properties": { "a": { "type": "string" }, "b": { "type": "number" } }
        });
        let mut s2 = a.clone();
        s2.output_schema = Some(doc! {
            "properties": { "b": { "type": "number" }, "a": { "type": "string" } },
            "type": "object"
        });
        assert_eq!(s1.fingerprint(), s2.fingerprint());

        // Pin exact value so accidental encoding drift is caught immediately (ADR-203).
        assert_eq!(a.fingerprint_hex().len(), 16);
        assert_eq!(fp, 0x4c65_6a38_e008_ac01_u64);
    }
}
