//! Long-term memory (`BaseStore`) and run-time context.
//!
//! A store persists values across threads and runs (LangGraph's `BaseStore`), while the
//! runtime context carries per-run user data and the store into node code.

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::_internal::error::{Error, Result};
use crate::checkpoint::now_millis;

/// Hierarchical namespace of a stored item (`("users", "42")`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Namespace(pub Vec<String>);

impl Namespace {
    /// Build a namespace from string segments.
    pub fn new<I, T>(segments: I) -> Self
    where
        I: IntoIterator<Item = T>,
        T: Into<String>,
    {
        Self(segments.into_iter().map(Into::into).collect())
    }

    /// Namespace segments.
    pub fn as_slice(&self) -> &[String] {
        &self.0
    }

    /// Render as `a/b/c`.
    pub fn joined(&self) -> String {
        self.0.join("/")
    }
}

/// A stored value with its namespace and timestamps.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StoreItem {
    /// Namespace of the item.
    pub namespace: Vec<String>,
    /// Item key.
    pub key: String,
    /// Stored value.
    pub value: Value,
    /// Creation time in milliseconds since the Unix epoch.
    pub created_at_millis: u64,
    /// Last update time in milliseconds since the Unix epoch.
    pub updated_at_millis: u64,
    /// Expiry time in milliseconds since the Unix epoch (`None` = no TTL).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_millis: Option<u64>,
}

impl StoreItem {
    /// Whether a TTL expired this item.
    pub fn is_expired(&self) -> bool {
        self.expires_at_millis
            .is_some_and(|expires| now_millis() >= expires)
    }
}

/// Options of a `search` call (LangGraph's `query` / `filter` / `limit` / `offset`).
#[derive(Clone, Debug, Default)]
pub struct SearchOptions {
    /// Text or semantic query.
    pub query: Option<String>,
    /// Value filter (LangGraph's JSONB-like matching).
    pub filter: Option<serde_json::Map<String, Value>>,
    /// Maximum number of hits (`0` = every match).
    pub limit: usize,
    /// Number of matching items to skip.
    pub offset: usize,
}

/// One search result with an optional semantic score.
#[derive(Clone, Debug, PartialEq)]
pub struct SearchHit {
    /// Stored item.
    pub item: StoreItem,
    /// Cosine similarity when the store indexes embeddings.
    pub score: Option<f64>,
}

impl SearchHit {
    /// Build an unscored hit.
    pub fn new(item: StoreItem) -> Self {
        Self { item, score: None }
    }
}

/// Options of a `list_namespaces` call (LangGraph's namespace listing).
#[derive(Clone, Debug, Default)]
pub struct NamespaceOptions {
    /// Keep namespaces that start with these segments.
    pub prefix: Option<Vec<String>>,
    /// Keep namespaces that end with these segments.
    pub suffix: Option<Vec<String>>,
    /// Cut namespaces to this many segments.
    pub max_depth: Option<usize>,
    /// Maximum number of namespaces (`0` = every match).
    pub limit: usize,
    /// Number of namespaces to skip.
    pub offset: usize,
}

/// Turns text into embedding vectors (LangGraph's `IndexConfig["embed"]`).
pub trait Embedder: Send + Sync {
    /// Embed a batch of documents (one vector per input).
    fn embed_documents(&self, texts: Vec<String>) -> Result<Vec<Vec<f32>>>;

    /// Embed a search query.
    fn embed_query(&self, text: &str) -> Result<Vec<f32>>;
}

/// Vector-index configuration for a store (LangGraph's `IndexConfig`).
#[derive(Clone)]
pub struct IndexConfig {
    /// Expected vector size.
    pub dims: usize,
    /// Embedding backend.
    pub embed: Arc<dyn Embedder>,
    /// Fields to index (`None` = the whole value, serialized as JSON).
    pub fields: Option<Vec<String>>,
}

impl std::fmt::Debug for IndexConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IndexConfig")
            .field("dims", &self.dims)
            .field("fields", &self.fields)
            .finish()
    }
}

/// Texts extracted for one indexed field.
///
/// A field path is a dotted path with optional `[n]` indices (`text`, `meta.title`, `items[0]`).
/// `$` means "the whole value". Wildcards (`*`) are not supported.
pub fn indexed_texts(value: &Value, path: &str) -> Vec<String> {
    if path == "$" || path.is_empty() {
        // LangGraph's `get_text_at_path(obj, "$")` always returns `json.dumps(obj,
        // sort_keys=True, ensure_ascii=False)`, even for scalar values.
        return vec![python_json(value)];
    }
    let tokens = tokenize_field_path(path);
    extract_texts(value, &tokens, 0)
}

fn extract_texts(value: &Value, tokens: &[FieldToken], position: usize) -> Vec<String> {
    if position >= tokens.len() {
        return leaf_texts(value);
    }
    match &tokens[position] {
        FieldToken::Key(key) => value
            .get(key)
            .map(|next| extract_texts(next, tokens, position + 1))
            .unwrap_or_default(),
        FieldToken::Index(index) => {
            let Some(items) = value.as_array() else {
                return Vec::new();
            };
            let resolved = if *index < 0 {
                items.len() as i64 + index
            } else {
                *index
            };
            if resolved < 0 || resolved as usize >= items.len() {
                return Vec::new();
            }
            extract_texts(&items[resolved as usize], tokens, position + 1)
        }
        FieldToken::All => match value {
            Value::Array(items) => items
                .iter()
                .flat_map(|item| extract_texts(item, tokens, position + 1))
                .collect(),
            Value::Object(map) => map
                .values()
                .flat_map(|item| extract_texts(item, tokens, position + 1))
                .collect(),
            _ => Vec::new(),
        },
        FieldToken::Multi(fields) => {
            if !value.is_object() {
                return Vec::new();
            }
            let mut texts = Vec::new();
            for field in fields {
                let nested = tokenize_field_path(field);
                texts.extend(extract_texts(value, &nested, 0));
            }
            texts
        }
    }
}

fn leaf_texts(value: &Value) -> Vec<String> {
    match value {
        Value::String(text) => vec![text.clone()],
        Value::Number(number) => vec![number.to_string()],
        Value::Bool(flag) => vec![if *flag { "True" } else { "False" }.to_string()],
        Value::Null => Vec::new(),
        other => vec![python_json(other)],
    }
}

/// `json.dumps(value, sort_keys=True, ensure_ascii=False)`, the text LangGraph embeds.
///
/// Python's default separators (`", "` / `": "`) and `str`-style booleans/scalars are part of
/// the embedded text, so the formatting has to match exactly for scores to line up.
pub fn python_json(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(flag) => flag.to_string(),
        Value::Number(number) => python_number(number),
        Value::String(text) => python_string(text),
        Value::Array(items) => {
            let rendered = items.iter().map(python_json).collect::<Vec<_>>();
            format!("[{}]", rendered.join(", "))
        }
        Value::Object(map) => {
            let mut keys = map.keys().collect::<Vec<_>>();
            keys.sort();
            let rendered = keys
                .into_iter()
                .map(|key| format!("{}: {}", python_string(key), python_json(&map[key])))
                .collect::<Vec<_>>();
            format!("{{{}}}", rendered.join(", "))
        }
    }
}

fn python_number(number: &serde_json::Number) -> String {
    // Python prints floats with a trailing `.0`; serde already does for whole floats, and its
    // exponent form matches for the common range.
    number.to_string()
}

fn python_string(text: &str) -> String {
    let mut rendered = String::with_capacity(text.len() + 2);
    rendered.push('"');
    for ch in text.chars() {
        match ch {
            '"' => rendered.push_str("\\\""),
            '\\' => rendered.push_str("\\\\"),
            '\n' => rendered.push_str("\\n"),
            '\r' => rendered.push_str("\\r"),
            '\t' => rendered.push_str("\\t"),
            '\u{08}' => rendered.push_str("\\b"),
            '\u{0c}' => rendered.push_str("\\f"),
            ch if (ch as u32) < 0x20 => {
                rendered.push_str(&format!("\\u{:04x}", ch as u32));
            }
            ch => rendered.push(ch),
        }
    }
    rendered.push('"');
    rendered
}

enum FieldToken {
    Key(String),
    Index(i64),
    All,
    Multi(Vec<String>),
}

/// Split on `separator` while ignoring separators inside `[...]` / `{...}` groups.
fn split_path(text: &str, separator: char) -> Vec<String> {
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut depth = 0usize;
    for ch in text.chars() {
        match ch {
            '[' | '{' => {
                depth += 1;
                current.push(ch);
            }
            ']' | '}' => {
                depth = depth.saturating_sub(1);
                current.push(ch);
            }
            ch if ch == separator && depth == 0 => {
                parts.push(std::mem::take(&mut current));
            }
            ch => current.push(ch),
        }
    }
    parts.push(current);
    parts
}

fn tokenize_field_path(path: &str) -> Vec<FieldToken> {
    let mut tokens = Vec::new();
    for part in split_path(path, '.') {
        if part.is_empty() {
            continue;
        }
        if part.starts_with('{') && part.ends_with('}') {
            tokens.push(FieldToken::Multi(split_path(&part[1..part.len() - 1], ',')));
            continue;
        }
        let mut rest = part.as_str();
        if let Some(position) = rest.find('[') {
            let key = &rest[..position];
            if !key.is_empty() {
                tokens.push(FieldToken::Key(key.to_string()));
            }
            rest = &rest[position..];
        } else {
            tokens.push(FieldToken::Key(part));
            continue;
        }
        while let Some(stripped) = rest.strip_prefix('[') {
            let Some(end) = stripped.find(']') else {
                break;
            };
            let inside = &stripped[..end];
            if inside == "*" {
                tokens.push(FieldToken::All);
            } else if let Ok(index) = inside.trim().parse::<i64>() {
                tokens.push(FieldToken::Index(index));
            }
            rest = &stripped[end + 1..];
        }
        if !rest.is_empty() {
            tokens.push(FieldToken::Key(rest.to_string()));
        }
    }
    tokens
}

/// Cosine similarity, mirroring LangGraph's `_cosine_similarity`.
pub(crate) fn cosine_similarity(query: &[f32], vector: &[f32]) -> f64 {
    if query.len() != vector.len() || query.is_empty() {
        return 0.0;
    }
    let mut dot = 0.0f64;
    let mut query_norm = 0.0f64;
    let mut vector_norm = 0.0f64;
    for (left, right) in query.iter().zip(vector) {
        dot += f64::from(*left) * f64::from(*right);
        query_norm += f64::from(*left) * f64::from(*left);
        vector_norm += f64::from(*right) * f64::from(*right);
    }
    if query_norm == 0.0 || vector_norm == 0.0 {
        return 0.0;
    }
    dot / (query_norm.sqrt() * vector_norm.sqrt())
}
/// Text-only search used by stores without a vector index (and by every backend's default).
///
/// Order matches LangGraph: text search -> drop expired -> filter -> `[offset:offset+limit]`.
pub fn default_search_with(
    store: &dyn BaseStore,
    namespace_prefix: &[String],
    options: &SearchOptions,
) -> Result<Vec<SearchHit>> {
    if let Some(filter) = &options.filter {
        validate_filter(filter)?;
    }
    let items = store.search(namespace_prefix, options.query.as_deref(), None)?;
    Ok(items
        .into_iter()
        .filter(|item| !item.is_expired())
        .filter(|item| match &options.filter {
            Some(filter) => item_matches_filter(&item.value, filter),
            None => true,
        })
        .skip(options.offset)
        .take(if options.limit == 0 {
            usize::MAX
        } else {
            options.limit
        })
        .map(SearchHit::new)
        .collect())
}
/// Long-term memory backend (port).
///
/// Implementations can store values in memory, SQLite, Postgres, Redis, ...
pub trait BaseStore: Send + Sync {
    /// Read a value.
    fn get(&self, namespace: &[String], key: &str) -> Result<Option<Value>>;

    /// Insert or replace a value.
    fn put(&self, namespace: &[String], key: &str, value: Value) -> Result<()>;

    /// Delete a value.
    fn delete(&self, namespace: &[String], key: &str) -> Result<()>;

    /// List values under a namespace prefix, optionally filtered by a substring query.
    fn search(
        &self,
        namespace_prefix: &[String],
        query: Option<&str>,
        limit: Option<usize>,
    ) -> Result<Vec<StoreItem>>;

    /// List every namespace that contains at least one item.
    fn namespaces(&self) -> Result<Vec<Vec<String>>>;

    /// Insert or replace a value with an optional TTL in minutes.
    ///
    /// Backends without TTL support ignore the TTL and store the value permanently.
    fn put_with_ttl(
        &self,
        namespace: &[String],
        key: &str,
        value: Value,
        _ttl_minutes: Option<f64>,
    ) -> Result<()> {
        self.put(namespace, key, value)
    }

    /// Search with LangGraph's `filter` / `limit` / `offset` semantics.
    ///
    /// The default implementation reuses [`BaseStore::search`] for the text query, drops expired
    /// items, applies the filter and finally paginates — the same order LangGraph uses.
    fn search_with(
        &self,
        namespace_prefix: &[String],
        options: &SearchOptions,
    ) -> Result<Vec<SearchHit>> {
        if let Some(filter) = &options.filter {
            validate_filter(filter)?;
        }
        // Text search -> drop expired -> filter -> `[offset:offset+limit]`, like LangGraph.
        let items = self.search(namespace_prefix, options.query.as_deref(), None)?;
        Ok(items
            .into_iter()
            .filter(|item| !item.is_expired())
            .filter(|item| match &options.filter {
                Some(filter) => item_matches_filter(&item.value, filter),
                None => true,
            })
            .skip(options.offset)
            .take(if options.limit == 0 {
                usize::MAX
            } else {
                options.limit
            })
            .map(SearchHit::new)
            .collect())
    }

    /// List namespaces with prefix / suffix / depth filters and pagination.
    fn list_namespaces(&self, options: &NamespaceOptions) -> Result<Vec<Vec<String>>> {
        let mut namespaces = self.namespaces()?;
        if let Some(prefix) = &options.prefix {
            namespaces.retain(|namespace| namespace_matches(prefix, namespace));
        }
        if let Some(suffix) = &options.suffix {
            namespaces.retain(|namespace| {
                namespace.len() >= suffix.len()
                    && namespace[namespace.len() - suffix.len()..] == suffix[..]
            });
        }
        if let Some(depth) = options.max_depth {
            for namespace in &mut namespaces {
                namespace.truncate(depth);
            }
            namespaces.sort();
            namespaces.dedup();
        }
        let start = options.offset.min(namespaces.len());
        let end = if options.limit == 0 {
            namespaces.len()
        } else {
            (start + options.limit).min(namespaces.len())
        };
        Ok(namespaces[start..end].to_vec())
    }
}

/// Per-run runtime information available from node code.
#[derive(Clone, Default)]
pub struct Runtime {
    /// Thread id of the run, if checkpoint-bound.
    pub thread_id: Option<String>,
    /// Checkpoint namespace of the run (`""` for the root graph).
    pub namespace: String,
    /// Long-term memory store, when the graph was compiled with one.
    pub store: Option<Arc<dyn BaseStore>>,
    /// User-provided context for this run.
    pub context: Option<Value>,
}

impl std::fmt::Debug for Runtime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Runtime")
            .field("thread_id", &self.thread_id)
            .field("namespace", &self.namespace)
            .field("store", &self.store.is_some())
            .field("context", &self.context)
            .finish()
    }
}

/// `true` when `namespace` starts with `prefix`.
pub(crate) fn namespace_matches(prefix: &[String], namespace: &[String]) -> bool {
    namespace.len() >= prefix.len() && namespace.iter().zip(prefix).all(|(a, b)| a == b)
}

/// `true` when the item passes the optional search query (substring over key + value).
pub(crate) fn item_matches(item: &StoreItem, query: Option<&str>) -> bool {
    let Some(query) = query else {
        return true;
    };
    let query = query.to_lowercase();
    item.key.to_lowercase().contains(&query)
        || item.value.to_string().to_lowercase().contains(&query)
}

/// LangGraph's JSONB-like filter matching (`_compare_values` in `langgraph.store.memory`).
///
/// A filter object compares recursively; a nested object whose keys start with `$` applies
/// comparison operators (`$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte`).
pub(crate) fn item_matches_filter(value: &Value, filter: &serde_json::Map<String, Value>) -> bool {
    filter
        .iter()
        .all(|(key, expected)| compare_values(value.get(key), expected))
}

const FILTER_OPERATORS: [&str; 6] = ["$eq", "$ne", "$gt", "$gte", "$lt", "$lte"];

/// LangGraph raises `ValueError("Unsupported operator: ...")` for unknown `$` operators.
pub(crate) fn validate_filter(filter: &serde_json::Map<String, Value>) -> Result<()> {
    for expected in filter.values() {
        validate_filter_value(expected)?;
    }
    Ok(())
}

fn validate_filter_value(expected: &Value) -> Result<()> {
    match expected {
        Value::Object(map) => {
            let has_operator = map.keys().any(|key| key.starts_with('$'));
            if has_operator {
                for operator in map.keys() {
                    if !FILTER_OPERATORS.contains(&operator.as_str()) {
                        return Err(Error::validation(format!(
                            "Unsupported operator: {operator}"
                        )));
                    }
                }
            }
            for value in map.values() {
                if !has_operator {
                    validate_filter_value(value)?;
                }
            }
            Ok(())
        }
        Value::Array(items) => {
            for item in items {
                validate_filter_value(item)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn compare_values(value: Option<&Value>, expected: &Value) -> bool {
    if let Some(filter) = expected.as_object() {
        if filter.keys().any(|key| key.starts_with('$')) {
            return filter
                .iter()
                .all(|(operator, operand)| apply_operator(value, operator, operand));
        }
        let Some(value) = value.and_then(Value::as_object) else {
            return false;
        };
        return filter
            .iter()
            .all(|(key, expected)| compare_values(value.get(key), expected));
    }
    if let Some(expected_items) = expected.as_array() {
        let Some(value_items) = value.and_then(Value::as_array) else {
            return false;
        };
        return value_items.len() == expected_items.len()
            && value_items
                .iter()
                .zip(expected_items)
                .all(|(value, expected)| compare_values(Some(value), expected));
    }
    matches!(value, Some(actual) if actual == expected)
}

fn apply_operator(value: Option<&Value>, operator: &str, operand: &Value) -> bool {
    let number = |value: Option<&Value>| value.and_then(Value::as_f64);
    match operator {
        "$eq" => matches!(value, Some(actual) if actual == operand),
        "$ne" => !matches!(value, Some(actual) if actual == operand),
        "$gt" => {
            number(value).is_some_and(|actual| actual > number(Some(operand)).unwrap_or(f64::NAN))
        }
        "$gte" => {
            number(value).is_some_and(|actual| actual >= number(Some(operand)).unwrap_or(f64::NAN))
        }
        "$lt" => {
            number(value).is_some_and(|actual| actual < number(Some(operand)).unwrap_or(f64::NAN))
        }
        "$lte" => {
            number(value).is_some_and(|actual| actual <= number(Some(operand)).unwrap_or(f64::NAN))
        }
        _ => false,
    }
}
/// Current timestamp helper for store items.
pub(crate) fn store_now() -> u64 {
    now_millis()
}
