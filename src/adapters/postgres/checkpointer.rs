//! Postgres checkpoint persistence (feature `postgres`).
//!
//! Checkpoints are stored as JSON payloads in `langgraph_rs_checkpoints`, ordered by
//! superstep and creation time.

use std::sync::{Mutex, MutexGuard};

use crate::_internal::error::{Error, Result};
use crate::_internal::ports::{CheckpointSerializer, Checkpointer, SerializedCheckpoint};
use crate::checkpoint::Checkpoint;
use std::sync::Arc;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS langgraph_rs_checkpoints (
    thread_id TEXT NOT NULL,
    id TEXT NOT NULL,
    namespace TEXT NOT NULL DEFAULT '',
    step BIGINT NOT NULL,
    created_at BIGINT NOT NULL,
    payload TEXT NOT NULL,
    encoding TEXT NOT NULL DEFAULT 'json',
    PRIMARY KEY (thread_id, id)
);
CREATE INDEX IF NOT EXISTS langgraph_rs_checkpoints_thread
    ON langgraph_rs_checkpoints (thread_id, namespace, step DESC, created_at DESC);
";

/// Checkpointer backed by Postgres.
pub struct PostgresSaver {
    client: Mutex<postgres::Client>,
    put_statement: Mutex<Option<postgres::Statement>>,
    serializer: Option<Arc<dyn CheckpointSerializer>>,
}

impl std::fmt::Debug for PostgresSaver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresSaver").finish_non_exhaustive()
    }
}

impl PostgresSaver {
    /// Connect to Postgres (`postgres://...` URL) and ensure the schema exists.
    pub fn connect(url: &str) -> Result<Self> {
        let client = postgres::Client::connect(url, postgres::NoTls)
            .map_err(|error| Error::Checkpoint(format!("postgres: connect: {error}")))?;
        Self::from_client(client, None)
    }

    /// Connect and encode checkpoints with `serializer`.
    pub fn connect_with_serializer(
        url: &str,
        serializer: Arc<dyn CheckpointSerializer>,
    ) -> Result<Self> {
        let client = postgres::Client::connect(url, postgres::NoTls)
            .map_err(|error| Error::Checkpoint(format!("postgres: connect: {error}")))?;
        Self::from_client(client, Some(serializer))
    }

    fn from_client(
        mut client: postgres::Client,
        serializer: Option<Arc<dyn CheckpointSerializer>>,
    ) -> Result<Self> {
        client
            .batch_execute(SCHEMA)
            .map_err(|error| Error::Checkpoint(format!("postgres: create schema: {error}")))?;
        // Migration for databases created before namespace support.
        let _ = client.batch_execute(
            "ALTER TABLE langgraph_rs_checkpoints
             ADD COLUMN IF NOT EXISTS namespace TEXT NOT NULL DEFAULT ''",
        );
        let _ = client.batch_execute(
            "ALTER TABLE langgraph_rs_checkpoints
             ADD COLUMN IF NOT EXISTS encoding TEXT NOT NULL DEFAULT 'json'",
        );
        Ok(Self {
            client: Mutex::new(client),
            put_statement: Mutex::new(None),
            serializer,
        })
    }

    fn lock(&self) -> MutexGuard<'_, postgres::Client> {
        self.client
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn decode(&self, row: &postgres::Row) -> Result<Checkpoint> {
        let payload: String = row
            .try_get("payload")
            .map_err(|error| Error::Checkpoint(format!("postgres: read payload: {error}")))?;
        let encoding: String = row
            .try_get::<_, Option<String>>("encoding")
            .map_err(|error| Error::Checkpoint(format!("postgres: read encoding: {error}")))?
            .unwrap_or_else(|| "json".to_string());
        if encoding == "json"
            && (self.serializer.is_none() || payload.trim_start().starts_with('{'))
        {
            return serde_json::from_str(&payload).map_err(|error| {
                Error::Checkpoint(format!("postgres: decode checkpoint: {error}"))
            });
        }
        let serializer = self.serializer.as_ref().ok_or_else(|| {
            Error::Checkpoint(
                "postgres: checkpoint has a custom encoding but the saver has no serializer"
                    .to_string(),
            )
        })?;
        let data = hex_decode(&payload).ok_or_else(|| {
            Error::Checkpoint("postgres: checkpoint payload is not valid hex".to_string())
        })?;
        serializer.loads(&SerializedCheckpoint {
            type_name: encoding,
            data,
        })
    }

    fn encode(&self, checkpoint: &Checkpoint) -> Result<(String, String)> {
        if let Some(serializer) = &self.serializer {
            let serialized = serializer.dumps(checkpoint)?;
            return Ok((serialized.type_name, hex_encode(&serialized.data)));
        }
        let payload = serde_json::to_string(checkpoint).map_err(|error| {
            Error::Checkpoint(format!("postgres: serialize checkpoint: {error}"))
        })?;
        Ok(("json".to_string(), payload))
    }

    fn collect(&self, rows: Vec<postgres::Row>) -> Result<Vec<Checkpoint>> {
        rows.iter().map(|row| self.decode(row)).collect()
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

impl Checkpointer for PostgresSaver {
    fn put(&self, checkpoint: Checkpoint) -> Result<()> {
        let (encoding, payload) = self.encode(&checkpoint)?;
        let mut client = self.lock();
        let mut statement = self
            .put_statement
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if statement.is_none() {
            *statement = Some(
                client
                    .prepare(
                        "INSERT INTO langgraph_rs_checkpoints
                             (thread_id, id, namespace, step, created_at, encoding, payload)
                         VALUES ($1, $2, $3, $4, $5, $6, $7)
                         ON CONFLICT (thread_id, id) DO UPDATE SET
                             namespace = EXCLUDED.namespace,
                             step = EXCLUDED.step,
                             created_at = EXCLUDED.created_at,
                             encoding = EXCLUDED.encoding,
                             payload = EXCLUDED.payload",
                    )
                    .map_err(|error| {
                        Error::Checkpoint(format!("postgres: prepare checkpoint write: {error}"))
                    })?,
            );
        }
        client
            .execute(
                statement.as_ref().expect("prepared statement"),
                &[
                    &checkpoint.thread_id,
                    &checkpoint.id,
                    &checkpoint.namespace,
                    &(checkpoint.step as i64),
                    &(checkpoint.created_at_millis as i64),
                    &encoding,
                    &payload,
                ],
            )
            .map_err(|error| Error::Checkpoint(format!("postgres: store checkpoint: {error}")))?;
        Ok(())
    }

    fn get(&self, thread_id: &str, checkpoint_id: &str) -> Result<Option<Checkpoint>> {
        let mut client = self.lock();
        let row = client
            .query_opt(
                "SELECT payload, encoding FROM langgraph_rs_checkpoints WHERE thread_id = $1 AND id = $2",
                &[&thread_id, &checkpoint_id],
            )
            .map_err(|error| Error::Checkpoint(format!("postgres: read checkpoint: {error}")))?;
        row.as_ref().map(|row| self.decode(row)).transpose()
    }

    fn latest(&self, thread_id: &str) -> Result<Option<Checkpoint>> {
        let mut client = self.lock();
        let row = client
            .query_opt(
                "SELECT payload, encoding FROM langgraph_rs_checkpoints
                 WHERE thread_id = $1
                 ORDER BY created_at DESC, id DESC
                 LIMIT 1",
                &[&thread_id],
            )
            .map_err(|error| {
                Error::Checkpoint(format!("postgres: read latest checkpoint: {error}"))
            })?;
        row.as_ref().map(|row| self.decode(row)).transpose()
    }

    fn history(&self, thread_id: &str) -> Result<Vec<Checkpoint>> {
        let mut client = self.lock();
        let rows = client
            .query(
                "SELECT payload, encoding FROM langgraph_rs_checkpoints
                 WHERE thread_id = $1
                 ORDER BY created_at DESC, id DESC",
                &[&thread_id],
            )
            .map_err(|error| Error::Checkpoint(format!("postgres: read history: {error}")))?;
        self.collect(rows)
    }

    fn latest_in(&self, thread_id: &str, namespace: &str) -> Result<Option<Checkpoint>> {
        let mut client = self.lock();
        let row = client
            .query_opt(
                "SELECT payload, encoding FROM langgraph_rs_checkpoints
                 WHERE thread_id = $1 AND namespace = $2
                 ORDER BY created_at DESC, id DESC
                 LIMIT 1",
                &[&thread_id, &namespace],
            )
            .map_err(|error| {
                Error::Checkpoint(format!("postgres: read latest checkpoint: {error}"))
            })?;
        row.as_ref().map(|row| self.decode(row)).transpose()
    }

    fn history_in(&self, thread_id: &str, namespace: &str) -> Result<Vec<Checkpoint>> {
        let mut client = self.lock();
        let rows = client
            .query(
                "SELECT payload, encoding FROM langgraph_rs_checkpoints
                 WHERE thread_id = $1 AND namespace = $2
                 ORDER BY created_at DESC, id DESC",
                &[&thread_id, &namespace],
            )
            .map_err(|error| Error::Checkpoint(format!("postgres: read history: {error}")))?;
        self.collect(rows)
    }

    fn prune_thread(&self, thread_id: &str, keep_last: usize) -> Result<()> {
        self.lock()
            .execute(
                "DELETE FROM langgraph_rs_checkpoints
                 WHERE thread_id = $1
                   AND id NOT IN (
                       SELECT id FROM langgraph_rs_checkpoints
                       WHERE thread_id = $1
                       ORDER BY created_at DESC, id DESC
                       LIMIT $2
                   )",
                &[&thread_id, &(keep_last as i64)],
            )
            .map_err(|error| Error::Checkpoint(format!("postgres: prune thread: {error}")))?;
        Ok(())
    }

    fn delete_thread(&self, thread_id: &str) -> Result<()> {
        self.lock()
            .execute(
                "DELETE FROM langgraph_rs_checkpoints WHERE thread_id = $1",
                &[&thread_id],
            )
            .map_err(|error| Error::Checkpoint(format!("postgres: delete thread: {error}")))?;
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
        let mut client = self.lock();
        let rows = client
            .query(
                "SELECT DISTINCT thread_id FROM langgraph_rs_checkpoints ORDER BY thread_id ASC",
                &[],
            )
            .map_err(|error| Error::Checkpoint(format!("postgres: read threads: {error}")))?;
        rows.iter()
            .map(|row| {
                row.try_get::<_, String>(0)
                    .map_err(|error| Error::Checkpoint(format!("postgres: read thread: {error}")))
            })
            .collect()
    }
}
