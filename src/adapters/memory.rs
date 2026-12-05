//! In-memory checkpoint adapter.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::_internal::cache::{CachedOutput, NodeCache};
use crate::_internal::error::Result;
use crate::_internal::ports::{CheckpointSerializer, Checkpointer, SerializedCheckpoint};
use crate::checkpoint::Checkpoint;
use crate::store::{BaseStore, StoreItem, item_matches, namespace_matches, store_now};

#[derive(Clone)]
enum StoredValue {
    Structured(std::sync::Arc<Checkpoint>),
    Encoded(SerializedCheckpoint),
}

#[derive(Clone)]
pub struct StoredCheckpoint {
    id: String,
    namespace: String,
    value: StoredValue,
}

impl StoredCheckpoint {
    pub(crate) fn new(
        checkpoint: std::sync::Arc<Checkpoint>,
        serializer: Option<&dyn CheckpointSerializer>,
    ) -> Result<Self> {
        let value = match serializer {
            Some(serializer) => StoredValue::Encoded(serializer.dumps(checkpoint.as_ref())?),
            None => StoredValue::Structured(checkpoint.clone()),
        };
        Ok(Self {
            id: checkpoint.id.clone(),
            namespace: checkpoint.namespace.clone(),
            value,
        })
    }

    pub(crate) fn load(
        &self,
        serializer: Option<&dyn CheckpointSerializer>,
    ) -> Result<std::sync::Arc<Checkpoint>> {
        match &self.value {
            StoredValue::Structured(checkpoint) => Ok(checkpoint.clone()),
            StoredValue::Encoded(serialized) => {
                let serializer = serializer.ok_or_else(|| {
                    crate::Error::Checkpoint(
                        "checkpoint was encoded but the saver has no serializer".to_string(),
                    )
                })?;
                Ok(std::sync::Arc::new(serializer.loads(serialized)?))
            }
        }
    }
}

/// Pluggable storage used by [`InMemorySaver`].
pub trait CheckpointStorage: Send + Sync {
    /// Append or replace a checkpoint.
    fn put(&self, thread_id: &str, checkpoint: StoredCheckpoint) -> Result<()>;
    /// All checkpoints of a thread, oldest first.
    fn load(&self, thread_id: &str) -> Result<Vec<StoredCheckpoint>>;
    /// Replace a thread's checkpoint list (used by prune/copy).
    fn replace(&self, thread_id: &str, checkpoints: Vec<StoredCheckpoint>) -> Result<()>;
    /// Remove a thread.
    fn remove(&self, thread_id: &str) -> Result<()>;
    /// Thread ids currently stored.
    fn threads(&self) -> Result<Vec<String>>;
}

/// Factory for a [`CheckpointStorage`].
pub trait CheckpointStorageFactory: Send + Sync {
    /// Build a fresh, empty storage container.
    fn create(&self) -> Result<Box<dyn CheckpointStorage>>;
}

#[derive(Default)]
struct HashMapStorage {
    inner: Mutex<HashMap<String, Vec<StoredCheckpoint>>>,
}

impl CheckpointStorage for HashMapStorage {
    fn put(&self, thread_id: &str, checkpoint: StoredCheckpoint) -> Result<()> {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let checkpoints = inner.entry(thread_id.to_string()).or_default();
        if let Some(existing) = checkpoints
            .iter_mut()
            .find(|existing| existing.id == checkpoint.id)
        {
            *existing = checkpoint;
            return Ok(());
        }
        checkpoints.push(checkpoint);
        Ok(())
    }

    fn load(&self, thread_id: &str) -> Result<Vec<StoredCheckpoint>> {
        Ok(self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(thread_id)
            .cloned()
            .unwrap_or_default())
    }

    fn replace(&self, thread_id: &str, checkpoints: Vec<StoredCheckpoint>) -> Result<()> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(thread_id.to_string(), checkpoints);
        Ok(())
    }

    fn remove(&self, thread_id: &str) -> Result<()> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(thread_id);
        Ok(())
    }

    fn threads(&self) -> Result<Vec<String>> {
        Ok(self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .keys()
            .cloned()
            .collect())
    }
}

/// In-memory checkpointer, useful for tests, notebooks and short-lived services.
pub struct InMemorySaver {
    storage: Arc<dyn CheckpointStorage>,
    serializer: Option<std::sync::Arc<dyn CheckpointSerializer>>,
}

impl Default for InMemorySaver {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for InMemorySaver {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("InMemorySaver")
            .field("serializer", &self.serializer.is_some())
            .finish_non_exhaustive()
    }
}

impl InMemorySaver {
    /// Create an empty saver.
    pub fn new() -> Self {
        Self {
            storage: Arc::new(HashMapStorage::default()),
            serializer: None,
        }
    }

    /// Create an empty saver that encodes every checkpoint with `serializer`.
    pub fn with_serializer(serializer: std::sync::Arc<dyn CheckpointSerializer>) -> Self {
        Self {
            storage: Arc::new(HashMapStorage::default()),
            serializer: Some(serializer),
        }
    }

    /// Create an empty saver whose containers come from `factory`.
    pub fn with_storage_factory(
        factory: Arc<dyn CheckpointStorageFactory>,
        serializer: Option<Arc<dyn CheckpointSerializer>>,
    ) -> Result<Self> {
        Ok(Self {
            storage: Arc::from(factory.create()?),
            serializer,
        })
    }

    fn serializer(&self) -> Option<&dyn CheckpointSerializer> {
        self.serializer.as_deref()
    }
}

impl Checkpointer for InMemorySaver {
    fn is_in_memory(&self) -> bool {
        true
    }

    fn put(&self, checkpoint: Checkpoint) -> Result<()> {
        self.put_shared(std::sync::Arc::new(checkpoint))
    }

    fn put_shared(&self, checkpoint: std::sync::Arc<Checkpoint>) -> Result<()> {
        let stored = StoredCheckpoint::new(checkpoint.clone(), self.serializer())?;
        self.storage.put(&checkpoint.thread_id, stored)?;
        Ok(())
    }

    fn get(&self, thread_id: &str, checkpoint_id: &str) -> Result<Option<Checkpoint>> {
        let selected = self
            .storage
            .load(thread_id)?
            .into_iter()
            .find(|checkpoint| checkpoint.id == checkpoint_id);
        selected
            .map(|checkpoint| checkpoint.load(self.serializer()).map(|arc| (*arc).clone()))
            .transpose()
    }

    fn history_shared(&self, thread_id: &str) -> Result<Vec<std::sync::Arc<Checkpoint>>> {
        let selected: Vec<StoredCheckpoint> =
            self.storage.load(thread_id)?.into_iter().rev().collect();
        selected
            .iter()
            .map(|checkpoint| checkpoint.load(self.serializer()))
            .collect()
    }

    fn history_in_shared(
        &self,
        thread_id: &str,
        namespace: &str,
    ) -> Result<Vec<std::sync::Arc<Checkpoint>>> {
        let selected: Vec<StoredCheckpoint> = self
            .storage
            .load(thread_id)?
            .into_iter()
            .rev()
            .filter(|checkpoint| checkpoint.namespace == namespace)
            .collect();
        selected
            .iter()
            .map(|checkpoint| checkpoint.load(self.serializer()))
            .collect()
    }

    fn history_page_in_shared(
        &self,
        thread_id: &str,
        namespace: &str,
        before: Option<&str>,
        limit: Option<usize>,
    ) -> Result<Vec<std::sync::Arc<Checkpoint>>> {
        let mut selected: Vec<StoredCheckpoint> = self
            .storage
            .load(thread_id)?
            .into_iter()
            .rev()
            .filter(|checkpoint| checkpoint.namespace == namespace)
            .collect();
        if let Some(before) = before {
            match selected
                .iter()
                .position(|checkpoint| checkpoint.id == before)
            {
                Some(index) => selected.drain(..=index),
                None => return Ok(Vec::new()),
            };
        }
        if let Some(limit) = limit {
            selected.truncate(limit);
        }
        selected
            .iter()
            .map(|checkpoint| checkpoint.load(self.serializer()))
            .collect()
    }

    fn latest_shared(&self, thread_id: &str) -> Result<Option<std::sync::Arc<Checkpoint>>> {
        let selected = self.storage.load(thread_id)?.into_iter().last();
        selected
            .map(|checkpoint| checkpoint.load(self.serializer()))
            .transpose()
    }

    fn latest_in_shared(
        &self,
        thread_id: &str,
        namespace: &str,
    ) -> Result<Option<std::sync::Arc<Checkpoint>>> {
        let selected = self
            .storage
            .load(thread_id)?
            .into_iter()
            .rev()
            .find(|checkpoint| checkpoint.namespace == namespace);
        selected
            .map(|checkpoint| checkpoint.load(self.serializer()))
            .transpose()
    }

    fn has_thread(&self, thread_id: &str) -> Result<bool> {
        Ok(!self.storage.load(thread_id)?.is_empty())
    }

    fn latest(&self, thread_id: &str) -> Result<Option<Checkpoint>> {
        Ok(self
            .latest_shared(thread_id)?
            .map(|checkpoint| (*checkpoint).clone()))
    }

    fn history(&self, thread_id: &str) -> Result<Vec<Checkpoint>> {
        Ok(self
            .history_shared(thread_id)?
            .into_iter()
            .map(|checkpoint| (*checkpoint).clone())
            .collect())
    }

    fn threads(&self) -> Result<Vec<String>> {
        self.storage.threads()
    }

    fn latest_in(&self, thread_id: &str, namespace: &str) -> Result<Option<Checkpoint>> {
        Ok(self
            .latest_in_shared(thread_id, namespace)?
            .map(|checkpoint| (*checkpoint).clone()))
    }

    fn history_page_in(
        &self,
        thread_id: &str,
        namespace: &str,
        before: Option<&str>,
        limit: Option<usize>,
    ) -> Result<Vec<Checkpoint>> {
        Ok(self
            .history_page_in_shared(thread_id, namespace, before, limit)?
            .into_iter()
            .map(|checkpoint| (*checkpoint).clone())
            .collect())
    }

    fn history_in(&self, thread_id: &str, namespace: &str) -> Result<Vec<Checkpoint>> {
        Ok(self
            .history_in_shared(thread_id, namespace)?
            .into_iter()
            .map(|checkpoint| (*checkpoint).clone())
            .collect())
    }

    fn prune_thread(&self, thread_id: &str, keep_last: usize) -> Result<()> {
        let mut checkpoints = self.storage.load(thread_id)?;
        let excess = checkpoints.len().saturating_sub(keep_last);
        checkpoints.drain(..excess);
        self.storage.replace(thread_id, checkpoints)?;
        Ok(())
    }

    fn delete_thread(&self, thread_id: &str) -> Result<()> {
        self.storage.remove(thread_id)?;
        Ok(())
    }

    fn copy_thread(&self, source_thread: &str, target_thread: &str) -> Result<()> {
        let source = self.storage.load(source_thread)?;
        if source.is_empty() {
            return Ok(());
        }
        let mut copies = Vec::with_capacity(source.len());
        for stored in source {
            let mut checkpoint = (*stored.load(self.serializer())?).clone();
            checkpoint.thread_id = target_thread.to_string();
            copies.push(StoredCheckpoint::new(
                std::sync::Arc::new(checkpoint),
                self.serializer(),
            )?);
        }
        self.storage.replace(target_thread, copies)?;
        Ok(())
    }
}

/// LangGraph-compatible alias for [`InMemorySaver`].
pub type MemorySaver = InMemorySaver;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Map, json};

    fn checkpoint(id: &str, thread: &str, step: usize, value: i64) -> Checkpoint {
        Checkpoint::new(
            id,
            thread,
            step,
            Map::from_iter([("value".to_string(), json!(value))]),
        )
    }

    #[test]
    fn saves_latest_and_history() {
        let saver = InMemorySaver::new();
        saver.put(checkpoint("c1", "thread", 0, 1)).unwrap();
        saver.put(checkpoint("c2", "thread", 1, 2)).unwrap();

        let latest = saver.latest("thread").unwrap().unwrap();
        assert_eq!(latest.id, "c2");

        let history = saver.history("thread").unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(history[0].id, "c2");
        assert_eq!(history[1].id, "c1");
        assert_eq!(saver.threads().unwrap(), vec!["thread".to_string()]);
    }

    #[test]
    fn unknown_thread_returns_nothing() {
        let saver = InMemorySaver::new();
        assert!(saver.latest("missing").unwrap().is_none());
        assert!(saver.get("missing", "nope").unwrap().is_none());
    }
}

/// Entry stored by the in-memory cache: output, expiry and LRU sequence.
type CacheEntry = (CachedOutput, Option<Instant>, u64);

/// In-memory node cache adapter with optional per-entry TTL and a bounded LRU size.
#[derive(Debug, Default)]
pub struct InMemoryCache {
    entries: Mutex<HashMap<String, CacheEntry>>,
    sequence: std::sync::atomic::AtomicU64,
    max_entries: Option<usize>,
}

impl InMemoryCache {
    /// Create an empty cache.
    pub fn new() -> Self {
        Self::default()
    }

    /// Bound the cache to `max_entries`, evicting the least-recently-used entry.
    pub fn with_max_entries(mut self, max_entries: usize) -> Self {
        self.max_entries = Some(max_entries.max(1));
        self
    }

    /// Number of entries (expired entries are not pruned eagerly).
    pub fn len(&self) -> usize {
        self.entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }

    /// Returns `true` when the cache holds no entry.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn next_sequence(&self) -> u64 {
        self.sequence
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }
}

impl NodeCache for InMemoryCache {
    fn get(&self, key: &str) -> Result<Option<CachedOutput>> {
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let now = Instant::now();
        let Some((output, expires_at, last_used)) = entries.get_mut(key) else {
            return Ok(None);
        };
        if let Some(expires_at) = expires_at {
            if now >= *expires_at {
                entries.remove(key);
                return Ok(None);
            }
        }
        *last_used = self.next_sequence();
        Ok(Some(output.clone()))
    }

    fn put(&self, key: &str, output: CachedOutput, ttl: Option<Duration>) -> Result<()> {
        let expires_at = ttl.map(|ttl| Instant::now() + ttl);
        let sequence = self.next_sequence();
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(max_entries) = self.max_entries
            && entries.len() >= max_entries
            && !entries.contains_key(key)
            && let Some(oldest) = entries
                .iter()
                .min_by_key(|(_, (_, _, last_used))| *last_used)
                .map(|(key, _)| key.clone())
        {
            entries.remove(&oldest);
        }
        entries.insert(key.to_string(), (output, expires_at, sequence));
        Ok(())
    }

    fn clear(&self) -> Result<()> {
        self.entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clear();
        Ok(())
    }
}

type StoreKey = (Vec<String>, String);
type StoreEntry = (Value, u64, u64, Option<u64>);

/// In-memory long-term memory store (LangGraph `BaseStore` adapter).
#[derive(Debug, Default)]
pub struct InMemoryStore {
    /// Insertion-ordered like LangGraph's `dict[namespace][key]`: search results come back in
    /// namespace insertion order, then key insertion order, not sorted alphabetically.
    items: Mutex<indexmap::IndexMap<StoreKey, StoreEntry>>,
    /// `(namespace, key, field path)` -> embedding vector.
    vectors: Mutex<HashMap<(StoreKey, String), Vec<f32>>>,
    index: Option<crate::store::IndexConfig>,
}

impl InMemoryStore {
    /// Create an empty store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of stored items.
    pub fn len(&self) -> usize {
        self.items
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }

    /// Returns `true` when the store holds no item.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Enable vector search with this configuration.
    pub fn with_index(mut self, index: crate::store::IndexConfig) -> Self {
        self.index = Some(index);
        self
    }

    /// Whether the store has a vector index.
    pub fn has_index(&self) -> bool {
        self.index.is_some()
    }

    /// Fields indexed by default (`None` = the whole value).
    pub fn indexed_fields(&self) -> Option<Vec<String>> {
        self.index.as_ref().and_then(|index| index.fields.clone())
    }

    /// Store a value and index the requested fields.
    ///
    /// `index`: `None` = the configured fields (or the whole value), `Some([])` = skip indexing
    /// (LangGraph's `index=False`), `Some(paths)` = index exactly those fields.
    pub fn put_indexed(
        &self,
        namespace: &[String],
        key: &str,
        value: Value,
        index: Option<&[String]>,
        ttl_minutes: Option<f64>,
    ) -> Result<()> {
        let paths: Vec<String> = match (&self.index, index) {
            (None, _) => {
                return self.put_with_ttl(namespace, key, value, ttl_minutes);
            }
            (Some(_), Some(paths)) => paths.to_vec(),
            (Some(config), None) => config.fields.clone().unwrap_or_else(|| vec!["$".into()]),
        };
        let mut texts = Vec::new();
        let mut slots = Vec::new();
        for path in &paths {
            let path_texts = crate::store::indexed_texts(&value, path);
            let single = path_texts.len() == 1;
            for (position, text) in path_texts.into_iter().enumerate() {
                let slot = if single {
                    path.clone()
                } else {
                    format!("{path}.{position}")
                };
                texts.push(text);
                slots.push(slot);
            }
        }
        if let Some(config) = &self.index
            && !texts.is_empty()
        {
            let vectors = config.embed.embed_documents(texts)?;
            let mut stored = self
                .vectors
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let store_key = (namespace.to_vec(), key.to_string());
            stored.retain(|(owner, _), _| owner != &store_key);
            for (slot, vector) in slots.iter().zip(vectors) {
                stored.insert((store_key.clone(), slot.clone()), vector);
            }
        }
        self.insert_entry(namespace, key, value);
        if let Some(minutes) = ttl_minutes {
            let expires = store_now() + (minutes * 60_000.0) as u64;
            let mut items = self
                .items
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(entry) = items.get_mut(&(namespace.to_vec(), key.to_string())) {
                entry.3 = Some(expires);
            }
        }
        Ok(())
    }

    /// Write the value without touching the vector index.
    fn insert_entry(&self, namespace: &[String], key: &str, value: Value) {
        let now = store_now();
        let mut items = self
            .items
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let entry = items
            .entry((namespace.to_vec(), key.to_string()))
            .or_insert_with(|| (value.clone(), now, now, None));
        entry.0 = value;
        entry.2 = now;
        entry.3 = None;
    }

    /// Embedding vectors of one item (`field path` -> vector).
    fn item_vectors(&self, namespace: &[String], key: &str) -> Vec<Vec<f32>> {
        self.vectors
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .filter(|((owner, _), _)| owner.0 == namespace && owner.1 == key)
            .map(|(_, vector)| vector.clone())
            .collect()
    }
}

impl BaseStore for InMemoryStore {
    fn get(&self, namespace: &[String], key: &str) -> Result<Option<Value>> {
        Ok(self
            .items
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&(namespace.to_vec(), key.to_string()))
            .filter(|(_, _, _, expires)| !expires.is_some_and(|expires| store_now() >= expires))
            .map(|(value, _, _, _)| value.clone()))
    }

    fn put(&self, namespace: &[String], key: &str, value: Value) -> Result<()> {
        if self.index.is_some() {
            return self.put_indexed(namespace, key, value, None, None);
        }
        self.insert_entry(namespace, key, value);
        Ok(())
    }

    fn put_with_ttl(
        &self,
        namespace: &[String],
        key: &str,
        value: Value,
        ttl_minutes: Option<f64>,
    ) -> Result<()> {
        self.put(namespace, key, value)?;
        if let Some(minutes) = ttl_minutes {
            let expires = store_now() + (minutes * 60_000.0) as u64;
            let mut items = self
                .items
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(entry) = items.get_mut(&(namespace.to_vec(), key.to_string())) {
                entry.3 = Some(expires);
            }
        }
        Ok(())
    }

    fn delete(&self, namespace: &[String], key: &str) -> Result<()> {
        self.items
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .shift_remove(&(namespace.to_vec(), key.to_string()));
        Ok(())
    }

    fn search_with(
        &self,
        namespace_prefix: &[String],
        options: &crate::store::SearchOptions,
    ) -> Result<Vec<crate::store::SearchHit>> {
        if let Some(filter) = &options.filter {
            crate::store::validate_filter(filter)?;
        }
        let Some(config) = &self.index else {
            // Without a vector index LangGraph ignores `query` entirely (it only ranks items that
            // have embeddings), so the text query becomes a no-op here as well.
            let mut options = options.clone();
            options.query = None;
            return crate::store::default_search_with(self, namespace_prefix, &options);
        };
        let candidates: Vec<StoreItem> = self
            .search(namespace_prefix, None, None)?
            .into_iter()
            .filter(|item| !item.is_expired())
            .filter(|item| match &options.filter {
                Some(filter) => crate::store::item_matches_filter(&item.value, filter),
                None => true,
            })
            .collect();
        let limit = if options.limit == 0 {
            usize::MAX
        } else {
            options.limit
        };
        let Some(query) = options.query.as_deref().filter(|query| !query.is_empty()) else {
            return Ok(candidates
                .into_iter()
                .skip(options.offset)
                .take(limit)
                .map(crate::store::SearchHit::new)
                .collect());
        };
        let embedding = config.embed.embed_query(query)?;
        let mut scored: Vec<(f64, StoreItem)> = Vec::new();
        let mut scoreless: Vec<StoreItem> = Vec::new();
        for item in candidates {
            let vectors = self.item_vectors(&item.namespace, &item.key);
            if vectors.is_empty() {
                scoreless.push(item);
                continue;
            }
            for vector in vectors {
                scored.push((
                    crate::store::cosine_similarity(&embedding, &vector),
                    item.clone(),
                ));
            }
        }
        scored.sort_by(|left, right| {
            right
                .0
                .partial_cmp(&left.0)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        let mut seen = std::collections::HashSet::new();
        let mut kept: Vec<crate::store::SearchHit> = Vec::new();
        for (score, item) in scored {
            if !seen.insert((item.namespace.clone(), item.key.clone())) {
                continue;
            }
            let position = seen.len() - 1;
            if position >= options.offset + limit {
                break;
            }
            if position < options.offset {
                continue;
            }
            kept.push(crate::store::SearchHit {
                item,
                score: Some(score),
            });
        }
        if !scoreless.is_empty() && kept.len() < limit {
            let room = limit - kept.len();
            kept.extend(
                scoreless
                    .into_iter()
                    .take(room)
                    .map(crate::store::SearchHit::new),
            );
        }
        Ok(kept)
    }

    fn search(
        &self,
        namespace_prefix: &[String],
        query: Option<&str>,
        limit: Option<usize>,
    ) -> Result<Vec<StoreItem>> {
        let items = self
            .items
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut results: Vec<StoreItem> = items
            .iter()
            .filter(|((namespace, _), _)| namespace_matches(namespace_prefix, namespace))
            .map(
                |((namespace, key), (value, created_at, updated_at, expires))| StoreItem {
                    namespace: namespace.clone(),
                    key: key.clone(),
                    value: value.clone(),
                    created_at_millis: *created_at,
                    updated_at_millis: *updated_at,
                    expires_at_millis: *expires,
                },
            )
            .filter(|item| item_matches(item, query))
            .collect();
        // LangGraph keeps `dict[namespace][key]` and iterates namespaces in first-insertion order,
        // then each namespace's keys in insertion order. Reproduce that grouping with a stable
        // sort by the namespace's first appearance.
        let mut order: Vec<Vec<String>> = Vec::new();
        for ((namespace, _), _) in items.iter() {
            if !order.iter().any(|seen| seen == namespace) {
                order.push(namespace.clone());
            }
        }
        results.sort_by_key(|item| {
            order
                .iter()
                .position(|namespace| namespace == &item.namespace)
                .unwrap_or(usize::MAX)
        });
        if let Some(limit) = limit {
            results.truncate(limit);
        }
        Ok(results)
    }

    fn namespaces(&self) -> Result<Vec<Vec<String>>> {
        let items = self
            .items
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut namespaces: Vec<Vec<String>> = items
            .keys()
            .map(|(namespace, _)| namespace.clone())
            .collect();
        namespaces.sort();
        namespaces.dedup();
        Ok(namespaces)
    }
}
