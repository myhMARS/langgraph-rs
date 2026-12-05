//! Ports (hexagonal architecture): the traits the kernel depends on.
//!
//! Adapters in `crate::adapters` (and in downstream crates) implement these traits.
//! The kernel never constructs an adapter itself.

use super::error::Result;
use super::usage::NodeExecution;
use crate::checkpoint::Checkpoint;

/// Hook that hands a parent's checkpointer to a subgraph compiled without one.
pub(crate) type SaverHook = std::sync::Arc<dyn Fn(&std::sync::Arc<dyn Checkpointer>) + Send + Sync>;

/// A list of [`SaverHook`]s.
pub(crate) type SaverHooks = Vec<SaverHook>;

/// One checkpoint encoded by a [`CheckpointSerializer`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SerializedCheckpoint {
    /// Serializer type tag (LangGraph's `dumps_typed` type, e.g. `"msgpack"`).
    pub type_name: String,
    /// Serialized bytes.
    pub data: Vec<u8>,
}

/// Pluggable checkpoint encoding for savers that store bytes.
///
/// The default in-memory path stores structured checkpoints and does not call this trait;
/// callers opt in with [`InMemorySaver::with_serializer`](crate::InMemorySaver::with_serializer).
pub trait CheckpointSerializer: Send + Sync {
    /// Encode a checkpoint.
    fn dumps(&self, checkpoint: &Checkpoint) -> Result<SerializedCheckpoint>;
    /// Decode a checkpoint.
    fn loads(&self, serialized: &SerializedCheckpoint) -> Result<Checkpoint>;
}

/// Storage backend for checkpoints.
///
/// Implementations can persist to memory, a file, Redis, Postgres, ... The engine only
/// needs to append checkpoints and read back the latest one for a thread.
pub trait Checkpointer: Send + Sync {
    /// Persist a checkpoint.
    fn put(&self, checkpoint: Checkpoint) -> Result<()>;

    /// `true` when `put` cannot block on I/O, so the async durability writer would only
    /// add a thread and a per-checkpoint clone. In-memory savers override this.
    fn is_in_memory(&self) -> bool {
        false
    }

    /// Latest checkpoint of a thread, shared rather than copied.
    ///
    /// Read paths only need to borrow it for one snapshot build; savers that already store
    /// `Arc<Checkpoint>` (in-memory) return the stored handle without copying.
    fn latest_shared(&self, thread_id: &str) -> Result<Option<std::sync::Arc<Checkpoint>>> {
        Ok(self.latest(thread_id)?.map(std::sync::Arc::new))
    }

    /// Namespace-scoped variant of [`Checkpointer::latest_shared`].
    fn latest_in_shared(
        &self,
        thread_id: &str,
        namespace: &str,
    ) -> Result<Option<std::sync::Arc<Checkpoint>>> {
        Ok(self
            .latest_in(thread_id, namespace)?
            .map(std::sync::Arc::new))
    }

    /// Full history of a thread, newest first, as shared handles.
    fn history_shared(&self, thread_id: &str) -> Result<Vec<std::sync::Arc<Checkpoint>>> {
        Ok(self
            .history(thread_id)?
            .into_iter()
            .map(std::sync::Arc::new)
            .collect())
    }

    /// Namespace-scoped variant of [`Checkpointer::history_shared`].
    fn history_in_shared(
        &self,
        thread_id: &str,
        namespace: &str,
    ) -> Result<Vec<std::sync::Arc<Checkpoint>>> {
        Ok(self
            .history_in(thread_id, namespace)?
            .into_iter()
            .map(std::sync::Arc::new)
            .collect())
    }

    /// Paged variant of [`Checkpointer::history_in_shared`].
    fn history_page_in_shared(
        &self,
        thread_id: &str,
        namespace: &str,
        before: Option<&str>,
        limit: Option<usize>,
    ) -> Result<Vec<std::sync::Arc<Checkpoint>>> {
        Ok(self
            .history_page_in(thread_id, namespace, before, limit)?
            .into_iter()
            .map(std::sync::Arc::new)
            .collect())
    }

    /// `true` when the thread has at least one checkpoint.
    ///
    /// Bindings use this instead of building a full `StateSnapshot` just to find out whether
    /// a thread exists; savers that can answer without materialising a checkpoint override it.
    fn has_thread(&self, thread_id: &str) -> Result<bool> {
        Ok(self.latest(thread_id)?.is_some())
    }

    /// Persist a checkpoint that the run loop still shares.
    ///
    /// The default copies, which is what savers that serialise immediately need anyway;
    /// in-memory savers override it to keep the `Arc` and avoid the deep clone entirely.
    fn put_shared(&self, checkpoint: std::sync::Arc<Checkpoint>) -> Result<()> {
        self.put((*checkpoint).clone())
    }

    /// Read a specific checkpoint.
    fn get(&self, thread_id: &str, checkpoint_id: &str) -> Result<Option<Checkpoint>>;

    /// Read the newest checkpoint of a thread.
    fn latest(&self, thread_id: &str) -> Result<Option<Checkpoint>>;

    /// Read the full history of a thread, newest first.
    fn history(&self, thread_id: &str) -> Result<Vec<Checkpoint>>;

    /// List all threads that have at least one checkpoint.
    fn threads(&self) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    /// Read a page of a thread's history (newest first) instead of the whole history.
    ///
    /// The default implementation reads everything and slices it; savers that can seek
    /// (in-memory vectors, SQL LIMIT) override it so long threads are not cloned fully.
    fn history_page_in(
        &self,
        thread_id: &str,
        namespace: &str,
        before: Option<&str>,
        limit: Option<usize>,
    ) -> Result<Vec<Checkpoint>> {
        let all = self.history_in(thread_id, namespace)?;
        Ok(crate::checkpoint::slice_history(all, before, limit))
    }

    /// Newest checkpoint of a thread in a namespace (`""` is the root graph).
    ///
    /// The default implementation ignores namespaces; adapters that store the
    /// namespace (all bundled adapters do) override it.
    fn latest_in(&self, thread_id: &str, namespace: &str) -> Result<Option<Checkpoint>> {
        let _ = namespace;
        self.latest(thread_id)
    }

    /// Full history of a thread in a namespace, newest first.
    fn history_in(&self, thread_id: &str, namespace: &str) -> Result<Vec<Checkpoint>> {
        let _ = namespace;
        self.history(thread_id)
    }

    /// Keep only the newest `keep_last` checkpoints of a thread.
    fn prune_thread(&self, thread_id: &str, keep_last: usize) -> Result<()> {
        let _ = (thread_id, keep_last);
        Err(crate::_internal::error::Error::Checkpoint(
            "prune_thread is not supported by this checkpointer".to_string(),
        ))
    }

    /// Delete every checkpoint of a thread.
    fn delete_thread(&self, thread_id: &str) -> Result<()> {
        let _ = thread_id;
        Err(crate::_internal::error::Error::Checkpoint(
            "delete_thread is not supported by this checkpointer".to_string(),
        ))
    }

    /// Copy every checkpoint of one thread to another thread id.
    fn copy_thread(&self, source_thread: &str, target_thread: &str) -> Result<()> {
        let _ = (source_thread, target_thread);
        Err(crate::_internal::error::Error::Checkpoint(
            "copy_thread is not supported by this checkpointer".to_string(),
        ))
    }
}

/// Boxed future returned by [`AsyncCheckpointer`] methods.
#[cfg(feature = "async")]
pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

/// Async storage backend for checkpoints.
///
/// Mirrors [`Checkpointer`] with awaitable methods so adapters can use async database
/// drivers or offload blocking clients to a blocking pool. The async engine uses this
/// trait when a graph is compiled with [`with_async_checkpointer`].
///
/// [`with_async_checkpointer`]: crate::tokio_runtime::AsyncStateGraph::with_async_checkpointer
#[cfg(feature = "async")]
pub trait AsyncCheckpointer: Send + Sync {
    /// Persist a checkpoint.
    fn put(&self, checkpoint: Checkpoint) -> BoxFuture<'_, Result<()>>;

    /// Shared variant of [`AsyncCheckpointer::put`]; defaults to a deep copy.
    fn put_shared(&self, checkpoint: std::sync::Arc<Checkpoint>) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move { self.put((*checkpoint).clone()).await })
    }
    /// Read a specific checkpoint.
    fn get(
        &self,
        thread_id: &str,
        checkpoint_id: &str,
    ) -> BoxFuture<'_, Result<Option<Checkpoint>>>;
    /// Read the newest checkpoint of a thread.
    fn latest(&self, thread_id: &str) -> BoxFuture<'_, Result<Option<Checkpoint>>>;
    /// Read the full history of a thread, newest first.
    fn history(&self, thread_id: &str) -> BoxFuture<'_, Result<Vec<Checkpoint>>>;
    /// Newest checkpoint of a thread in a namespace.
    fn latest_in(
        &self,
        thread_id: &str,
        namespace: &str,
    ) -> BoxFuture<'_, Result<Option<Checkpoint>>> {
        let _ = namespace;
        self.latest(thread_id)
    }
    /// Full history of a thread in a namespace, newest first.
    fn history_in(
        &self,
        thread_id: &str,
        namespace: &str,
    ) -> BoxFuture<'_, Result<Vec<Checkpoint>>> {
        let _ = namespace;
        self.history(thread_id)
    }
    /// List all threads with at least one checkpoint.
    fn threads(&self) -> BoxFuture<'_, Result<Vec<String>>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    /// Keep only the newest `keep_last` checkpoints of a thread.
    fn prune_thread(&self, thread_id: &str, keep_last: usize) -> BoxFuture<'_, Result<()>> {
        let _ = (thread_id, keep_last);
        Box::pin(async {
            Err(crate::_internal::error::Error::Checkpoint(
                "prune_thread is not supported by this async checkpointer".to_string(),
            ))
        })
    }

    /// Delete every checkpoint of a thread.
    fn delete_thread(&self, thread_id: &str) -> BoxFuture<'_, Result<()>> {
        let _ = thread_id;
        Box::pin(async {
            Err(crate::_internal::error::Error::Checkpoint(
                "delete_thread is not supported by this async checkpointer".to_string(),
            ))
        })
    }
    /// Copy every checkpoint of one thread to another thread id.
    fn copy_thread(&self, source: &str, target: &str) -> BoxFuture<'_, Result<()>> {
        let _ = (source, target);
        Box::pin(async {
            Err(crate::_internal::error::Error::Checkpoint(
                "copy_thread is not supported by this async checkpointer".to_string(),
            ))
        })
    }
}

/// Output port for per-node execution records (duration + consumption).
///
/// Adapters forward these records to logs, metrics, OpenTelemetry, a database, ...
/// A blanket implementation covers plain closures: `Arc::new(|execution| ...)`.
pub trait TraceSink: Send + Sync {
    /// Record one finished node execution.
    fn record(&self, execution: &NodeExecution);
}

impl<F> TraceSink for F
where
    F: Fn(&NodeExecution) + Send + Sync,
{
    fn record(&self, execution: &NodeExecution) {
        self(execution);
    }
}
