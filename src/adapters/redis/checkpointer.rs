//! Redis checkpoint persistence (feature `redis`).
//!
//! Each checkpoint is a JSON string under `langgraph_rs:checkpoint:{thread}:{id}` and a
//! thread index is kept in a sorted set scored by creation time, so `latest` and
//! `history` are cheap range lookups.

use std::sync::{Mutex, MutexGuard};

use redis::Commands;

use crate::_internal::error::{Error, Result};
use crate::_internal::ports::{CheckpointSerializer, Checkpointer, SerializedCheckpoint};
use crate::checkpoint::Checkpoint;
use std::sync::Arc;

const THREADS_KEY: &str = "langgraph_rs:threads";
const CUSTOM_PREFIX: &str = "__langgraph_rs_encoding__:";

fn checkpoint_key(thread_id: &str, checkpoint_id: &str) -> String {
    format!("langgraph_rs:checkpoint:{thread_id}:{checkpoint_id}")
}

fn index_key(thread_id: &str) -> String {
    format!("langgraph_rs:thread:{thread_id}:index")
}

/// Checkpointer backed by Redis.
pub struct RedisSaver {
    connection: Mutex<redis::Connection>,
    serializer: Option<Arc<dyn CheckpointSerializer>>,
}

impl std::fmt::Debug for RedisSaver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisSaver").finish_non_exhaustive()
    }
}

impl RedisSaver {
    /// Connect to Redis (`redis://...` URL) and return the adapter.
    pub fn connect(url: &str) -> Result<Self> {
        Self::connect_inner(url, None)
    }

    /// Connect and encode checkpoints with `serializer`.
    pub fn connect_with_serializer(
        url: &str,
        serializer: Arc<dyn CheckpointSerializer>,
    ) -> Result<Self> {
        Self::connect_inner(url, Some(serializer))
    }

    fn connect_inner(url: &str, serializer: Option<Arc<dyn CheckpointSerializer>>) -> Result<Self> {
        let client = redis::Client::open(url)
            .map_err(|error| Error::Checkpoint(format!("redis: open client: {error}")))?;
        let connection = client
            .get_connection()
            .map_err(|error| Error::Checkpoint(format!("redis: connect: {error}")))?;
        Ok(Self {
            connection: Mutex::new(connection),
            serializer,
        })
    }

    fn lock(&self) -> MutexGuard<'_, redis::Connection> {
        self.connection
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn encode(&self, checkpoint: &Checkpoint) -> Result<String> {
        if let Some(serializer) = &self.serializer {
            let serialized = serializer.dumps(checkpoint)?;
            return Ok(format!(
                "{CUSTOM_PREFIX}{}:{}",
                serialized.type_name,
                hex_encode(&serialized.data)
            ));
        }
        serde_json::to_string(checkpoint)
            .map_err(|error| Error::Checkpoint(format!("redis: serialize checkpoint: {error}")))
    }

    fn decode(&self, payload: String) -> Result<Checkpoint> {
        if let Some(rest) = payload.strip_prefix(CUSTOM_PREFIX) {
            let (type_name, hex) = rest.split_once(':').ok_or_else(|| {
                Error::Checkpoint("redis: malformed custom checkpoint payload".to_string())
            })?;
            let serializer = self.serializer.as_ref().ok_or_else(|| {
                Error::Checkpoint(
                    "redis: checkpoint has a custom encoding but the saver has no serializer"
                        .to_string(),
                )
            })?;
            let data = hex_decode(hex).ok_or_else(|| {
                Error::Checkpoint("redis: checkpoint payload is not valid hex".to_string())
            })?;
            return serializer.loads(&SerializedCheckpoint {
                type_name: type_name.to_string(),
                data,
            });
        }
        serde_json::from_str(&payload)
            .map_err(|error| Error::Checkpoint(format!("redis: decode checkpoint: {error}")))
    }

    fn load(&self, connection: &mut redis::Connection, key: &str) -> Result<Option<Checkpoint>> {
        let payload: Option<String> = connection
            .get(key)
            .map_err(|error| Error::Checkpoint(format!("redis: get checkpoint: {error}")))?;
        payload.map(|payload| self.decode(payload)).transpose()
    }

    fn load_many(
        &self,
        connection: &mut redis::Connection,
        thread_id: &str,
        ids: Vec<String>,
    ) -> Result<Vec<Checkpoint>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut command = redis::cmd("MGET");
        for id in &ids {
            command.arg(checkpoint_key(thread_id, id));
        }
        let payloads: Vec<Option<String>> = command
            .query(connection)
            .map_err(|error| Error::Checkpoint(format!("redis: read history: {error}")))?;
        let mut checkpoints = Vec::with_capacity(payloads.len());
        for payload in payloads.into_iter().flatten() {
            checkpoints.push(self.decode(payload)?);
        }
        Ok(checkpoints)
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output
}

fn hex_decode(text: &str) -> Option<Vec<u8>> {
    if text.len() % 2 != 0 {
        return None;
    }
    let mut output = Vec::with_capacity(text.len() / 2);
    let value = |byte: u8| -> Option<u8> {
        match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            b'A'..=b'F' => Some(byte - b'A' + 10),
            _ => None,
        }
    };
    for pair in text.as_bytes().chunks_exact(2) {
        output.push((value(pair[0])? << 4) | value(pair[1])?);
    }
    Some(output)
}

impl Checkpointer for RedisSaver {
    fn put(&self, checkpoint: Checkpoint) -> Result<()> {
        let payload = self.encode(&checkpoint)?;
        let mut connection = self.lock();
        let key = checkpoint_key(&checkpoint.thread_id, &checkpoint.id);
        let index = index_key(&checkpoint.thread_id);
        let score = if checkpoint.created_at_millis > 0 {
            checkpoint.created_at_millis as f64
        } else {
            checkpoint.step as f64
        };
        redis::pipe()
            .set(&key, payload)
            .ignore()
            .zadd(&index, &checkpoint.id, score)
            .ignore()
            .sadd(THREADS_KEY, &checkpoint.thread_id)
            .ignore()
            .query::<()>(&mut *connection)
            .map_err(|error| Error::Checkpoint(format!("redis: store checkpoint: {error}")))
    }

    fn get(&self, thread_id: &str, checkpoint_id: &str) -> Result<Option<Checkpoint>> {
        let mut connection = self.lock();
        self.load(&mut connection, &checkpoint_key(thread_id, checkpoint_id))
    }

    fn latest(&self, thread_id: &str) -> Result<Option<Checkpoint>> {
        let mut connection = self.lock();
        let ids: Vec<String> = connection
            .zrevrange(index_key(thread_id), 0, 0)
            .map_err(|error| Error::Checkpoint(format!("redis: read latest id: {error}")))?;
        let Some(id) = ids.first() else {
            return Ok(None);
        };
        self.load(&mut connection, &checkpoint_key(thread_id, id))
    }

    fn history(&self, thread_id: &str) -> Result<Vec<Checkpoint>> {
        let mut connection = self.lock();
        let ids: Vec<String> = connection
            .zrevrange(index_key(thread_id), 0, -1)
            .map_err(|error| Error::Checkpoint(format!("redis: read history ids: {error}")))?;
        self.load_many(&mut connection, thread_id, ids)
    }

    fn latest_in(&self, thread_id: &str, namespace: &str) -> Result<Option<Checkpoint>> {
        let mut connection = self.lock();
        let ids: Vec<String> = connection
            .zrevrange(index_key(thread_id), 0, -1)
            .map_err(|error| Error::Checkpoint(format!("redis: read latest ids: {error}")))?;
        for id in ids {
            if let Some(checkpoint) = self.load(&mut connection, &checkpoint_key(thread_id, &id))? {
                if checkpoint.namespace == namespace {
                    return Ok(Some(checkpoint));
                }
            }
        }
        Ok(None)
    }

    fn history_in(&self, thread_id: &str, namespace: &str) -> Result<Vec<Checkpoint>> {
        let mut connection = self.lock();
        let ids: Vec<String> = connection
            .zrevrange(index_key(thread_id), 0, -1)
            .map_err(|error| Error::Checkpoint(format!("redis: read history ids: {error}")))?;
        let mut checkpoints = self.load_many(&mut connection, thread_id, ids)?;
        checkpoints.retain(|checkpoint| checkpoint.namespace == namespace);
        Ok(checkpoints)
    }

    fn prune_thread(&self, thread_id: &str, keep_last: usize) -> Result<()> {
        let mut connection = self.lock();
        let ids: Vec<String> = connection
            .zrevrange(index_key(thread_id), 0, -1)
            .map_err(|error| Error::Checkpoint(format!("redis: read thread ids: {error}")))?;
        let excess: Vec<&String> = ids.iter().skip(keep_last).collect();
        if excess.is_empty() {
            return Ok(());
        }
        let mut pipeline = redis::pipe();
        for id in &excess {
            pipeline.del(checkpoint_key(thread_id, id)).ignore();
            pipeline.zrem(index_key(thread_id), *id).ignore();
        }
        if keep_last == 0 {
            pipeline.srem(THREADS_KEY, thread_id).ignore();
        }
        pipeline
            .query::<()>(&mut *connection)
            .map_err(|error| Error::Checkpoint(format!("redis: prune thread: {error}")))?;
        Ok(())
    }

    fn delete_thread(&self, thread_id: &str) -> Result<()> {
        let mut connection = self.lock();
        let ids: Vec<String> = connection
            .zrevrange(index_key(thread_id), 0, -1)
            .map_err(|error| Error::Checkpoint(format!("redis: read thread ids: {error}")))?;
        let mut pipeline = redis::pipe();
        for id in &ids {
            pipeline.del(checkpoint_key(thread_id, id)).ignore();
        }
        pipeline
            .del(index_key(thread_id))
            .ignore()
            .srem(THREADS_KEY, thread_id)
            .ignore()
            .query::<()>(&mut *connection)
            .map_err(|error| Error::Checkpoint(format!("redis: delete thread: {error}")))?;
        Ok(())
    }

    fn copy_thread(&self, source_thread: &str, target_thread: &str) -> Result<()> {
        let checkpoints = self.history(source_thread)?;
        for mut checkpoint in checkpoints.into_iter().rev() {
            checkpoint.thread_id = target_thread.to_string();
            self.put(checkpoint)?;
        }
        Ok(())
    }

    fn threads(&self) -> Result<Vec<String>> {
        let mut connection = self.lock();
        connection
            .smembers(THREADS_KEY)
            .map_err(|error| Error::Checkpoint(format!("redis: read threads: {error}")))
    }
}
