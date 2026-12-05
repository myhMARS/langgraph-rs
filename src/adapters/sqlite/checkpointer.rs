//! SQLite checkpoint persistence (feature `sqlite`).
//!
//! Checkpoints are stored as JSON payloads in a single table, ordered by superstep and
//! creation time. The adapter is a plain [`Checkpointer`] implementation and needs no
//! runtime or connection pool.

use std::path::Path;
use std::sync::{Mutex, MutexGuard};

use crate::_internal::error::{Error, Result};
use crate::_internal::ports::{CheckpointSerializer, Checkpointer, SerializedCheckpoint};
use crate::checkpoint::Checkpoint;
use rusqlite::{Connection, OptionalExtension, params};
use std::sync::Arc;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS langgraph_rs_checkpoints (
    thread_id TEXT NOT NULL,
    id TEXT NOT NULL,
    namespace TEXT NOT NULL DEFAULT '',
    step INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    payload TEXT NOT NULL,
    encoding TEXT NOT NULL DEFAULT 'json',
    PRIMARY KEY (thread_id, id)
);
CREATE INDEX IF NOT EXISTS langgraph_rs_checkpoints_thread
    ON langgraph_rs_checkpoints (thread_id, namespace, step DESC, created_at DESC);
";

/// Checkpointer backed by a SQLite database file.
///
/// The connection lives in an `Option` so [`SqliteSaver::close`] can release the file handle; every
/// method goes through `lock`, which refuses a closed saver instead of touching a dropped connection.
pub struct SqliteSaver {
    connection: Mutex<Option<Connection>>,
    serializer: Option<Arc<dyn CheckpointSerializer>>,
}

/// Guard that dereferences to the open connection.
pub struct OpenConnection<'a>(MutexGuard<'a, Option<Connection>>);

impl std::ops::Deref for OpenConnection<'_> {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        // `lock` returns only after checking that the connection is present.
        self.0
            .as_ref()
            .expect("lock() checks that the connection is open")
    }
}

impl std::fmt::Debug for SqliteSaver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteSaver").finish_non_exhaustive()
    }
}

impl SqliteSaver {
    /// Open (or create) a database file and ensure the schema exists.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let connection = Connection::open(path)
            .map_err(|error| Error::Checkpoint(format!("sqlite: open database: {error}")))?;
        Self::from_connection(connection, None)
    }

    /// Open a database file whose checkpoints are encoded with `serializer`.
    pub fn open_with_serializer(
        path: impl AsRef<Path>,
        serializer: Arc<dyn CheckpointSerializer>,
    ) -> Result<Self> {
        let connection = Connection::open(path)
            .map_err(|error| Error::Checkpoint(format!("sqlite: open database: {error}")))?;
        Self::from_connection(connection, Some(serializer))
    }

    /// Open an in-memory database (useful for tests and short-lived processes).
    pub fn in_memory() -> Result<Self> {
        let connection = Connection::open_in_memory()
            .map_err(|error| Error::Checkpoint(format!("sqlite: open memory database: {error}")))?;
        Self::from_connection(connection, None)
    }

    /// Open an in-memory database with a custom serializer.
    pub fn in_memory_with_serializer(serializer: Arc<dyn CheckpointSerializer>) -> Result<Self> {
        let connection = Connection::open_in_memory()
            .map_err(|error| Error::Checkpoint(format!("sqlite: open memory database: {error}")))?;
        Self::from_connection(connection, Some(serializer))
    }

    fn from_connection(
        connection: Connection,
        serializer: Option<Arc<dyn CheckpointSerializer>>,
    ) -> Result<Self> {
        // WAL + NORMAL keeps checkpoint writes durable without an fsync per commit.
        let _ = connection.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=5000;",
        );
        connection
            .execute_batch(SCHEMA)
            .map_err(|error| Error::Checkpoint(format!("sqlite: create schema: {error}")))?;
        // Migration for databases created before namespace support.
        let _ = connection.execute(
            "ALTER TABLE langgraph_rs_checkpoints ADD COLUMN namespace TEXT NOT NULL DEFAULT ''",
            [],
        );
        let _ = connection.execute(
            "ALTER TABLE langgraph_rs_checkpoints ADD COLUMN encoding TEXT NOT NULL DEFAULT 'json'",
            [],
        );
        Ok(Self {
            connection: Mutex::new(Some(connection)),
            serializer,
        })
    }

    fn lock(&self) -> Result<OpenConnection<'_>> {
        let guard = self
            .connection
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if guard.is_none() {
            return Err(Error::Checkpoint("sqlite: database is closed".to_string()));
        }
        Ok(OpenConnection(guard))
    }

    /// Close the connection, releasing the file handle.
    ///
    /// LangGraph's `with SqliteSaver.from_conn_string(path)` closes on exit; calling this twice is
    /// harmless, and any use afterwards fails with "database is closed".
    pub fn close(&self) -> Result<()> {
        let mut guard = self
            .connection
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(connection) = guard.take() {
            connection.close().map_err(|(_, error)| {
                Error::Checkpoint(format!("sqlite: close database: {error}"))
            })?;
        }
        Ok(())
    }

    fn decode(&self, row: &rusqlite::Row<'_>) -> rusqlite::Result<Checkpoint> {
        let payload: String = row.get("payload")?;
        let encoding: String = row
            .get::<_, Option<String>>("encoding")?
            .unwrap_or_else(|| "json".to_string());
        if encoding == "json"
            && (self.serializer.is_none() || payload.trim_start().starts_with('{'))
        {
            return serde_json::from_str(&payload).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    0,
                    rusqlite::types::Type::Text,
                    Box::new(error),
                )
            });
        }
        let serializer = self.serializer.as_ref().ok_or_else(|| {
            rusqlite::Error::FromSqlConversionFailure(
                0,
                rusqlite::types::Type::Text,
                Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "checkpoint has a custom encoding but the saver has no serializer",
                )),
            )
        })?;
        let data = hex_decode(&payload).ok_or_else(|| {
            rusqlite::Error::FromSqlConversionFailure(
                0,
                rusqlite::types::Type::Text,
                Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "checkpoint payload is not valid hex",
                )),
            )
        })?;
        serializer
            .loads(&SerializedCheckpoint {
                type_name: encoding,
                data,
            })
            .map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    0,
                    rusqlite::types::Type::Text,
                    Box::new(std::io::Error::other(error.to_string())),
                )
            })
    }

    fn encode(&self, checkpoint: &Checkpoint) -> Result<(String, String)> {
        if let Some(serializer) = &self.serializer {
            let serialized = serializer.dumps(checkpoint)?;
            return Ok((serialized.type_name, hex_encode(&serialized.data)));
        }
        let payload = serde_json::to_string(checkpoint)
            .map_err(|error| Error::Checkpoint(format!("sqlite: serialize checkpoint: {error}")))?;
        Ok(("json".to_string(), payload))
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
    let bytes = text.as_bytes();
    let value = |byte: u8| -> Option<u8> {
        match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            b'A'..=b'F' => Some(byte - b'A' + 10),
            _ => None,
        }
    };
    for pair in bytes.chunks_exact(2) {
        output.push((value(pair[0])? << 4) | value(pair[1])?);
    }
    Some(output)
}

impl Checkpointer for SqliteSaver {
    fn put(&self, checkpoint: Checkpoint) -> Result<()> {
        let (encoding, payload) = self.encode(&checkpoint)?;
        let connection = self.lock()?;
        let mut statement = connection
            .prepare_cached(
                "INSERT INTO langgraph_rs_checkpoints
                     (thread_id, id, namespace, step, created_at, encoding, payload)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT (thread_id, id) DO UPDATE SET
                     namespace = excluded.namespace,
                     step = excluded.step,
                     created_at = excluded.created_at,
                     encoding = excluded.encoding,
                     payload = excluded.payload",
            )
            .map_err(|error| {
                Error::Checkpoint(format!("sqlite: prepare checkpoint write: {error}"))
            })?;
        statement
            .execute(params![
                checkpoint.thread_id,
                checkpoint.id,
                checkpoint.namespace,
                checkpoint.step as i64,
                checkpoint.created_at_millis as i64,
                encoding,
                payload
            ])
            .map_err(|error| Error::Checkpoint(format!("sqlite: store checkpoint: {error}")))?;
        Ok(())
    }

    fn get(&self, thread_id: &str, checkpoint_id: &str) -> Result<Option<Checkpoint>> {
        self.lock()?
            .query_row(
                "SELECT payload, encoding FROM langgraph_rs_checkpoints WHERE thread_id = ?1 AND id = ?2",
                params![thread_id, checkpoint_id],
                |row| self.decode(row),
            )
            .optional()
            .map_err(|error| Error::Checkpoint(format!("sqlite: read checkpoint: {error}")))
    }

    fn latest(&self, thread_id: &str) -> Result<Option<Checkpoint>> {
        self.lock()?
            .query_row(
                "SELECT payload, encoding FROM langgraph_rs_checkpoints
                 WHERE thread_id = ?1
                 ORDER BY created_at DESC, id DESC
                 LIMIT 1",
                params![thread_id],
                |row| self.decode(row),
            )
            .optional()
            .map_err(|error| Error::Checkpoint(format!("sqlite: read latest checkpoint: {error}")))
    }

    fn history(&self, thread_id: &str) -> Result<Vec<Checkpoint>> {
        let connection = self.lock()?;
        let mut statement = connection
            .prepare(
                "SELECT payload, encoding FROM langgraph_rs_checkpoints
                 WHERE thread_id = ?1
                 ORDER BY created_at DESC, id DESC",
            )
            .map_err(|error| Error::Checkpoint(format!("sqlite: prepare history: {error}")))?;
        let rows = statement
            .query_map(params![thread_id], |row| self.decode(row))
            .map_err(|error| Error::Checkpoint(format!("sqlite: read history: {error}")))?;
        let mut checkpoints = Vec::new();
        for row in rows {
            checkpoints.push(
                row.map_err(|error| Error::Checkpoint(format!("sqlite: decode row: {error}")))?,
            );
        }
        Ok(checkpoints)
    }

    fn latest_in(&self, thread_id: &str, namespace: &str) -> Result<Option<Checkpoint>> {
        self.lock()?
            .query_row(
                "SELECT payload, encoding FROM langgraph_rs_checkpoints
                 WHERE thread_id = ?1 AND namespace = ?2
                 ORDER BY created_at DESC, id DESC
                 LIMIT 1",
                params![thread_id, namespace],
                |row| self.decode(row),
            )
            .optional()
            .map_err(|error| Error::Checkpoint(format!("sqlite: read latest checkpoint: {error}")))
    }

    fn history_in(&self, thread_id: &str, namespace: &str) -> Result<Vec<Checkpoint>> {
        let connection = self.lock()?;
        let mut statement = connection
            .prepare(
                "SELECT payload, encoding FROM langgraph_rs_checkpoints
                 WHERE thread_id = ?1 AND namespace = ?2
                 ORDER BY created_at DESC, id DESC",
            )
            .map_err(|error| Error::Checkpoint(format!("sqlite: prepare history: {error}")))?;
        let rows = statement
            .query_map(params![thread_id, namespace], |row| self.decode(row))
            .map_err(|error| Error::Checkpoint(format!("sqlite: read history: {error}")))?;
        let mut checkpoints = Vec::new();
        for row in rows {
            checkpoints.push(
                row.map_err(|error| Error::Checkpoint(format!("sqlite: decode row: {error}")))?,
            );
        }
        Ok(checkpoints)
    }

    fn prune_thread(&self, thread_id: &str, keep_last: usize) -> Result<()> {
        let connection = self.lock()?;
        connection
            .execute(
                "DELETE FROM langgraph_rs_checkpoints
                 WHERE thread_id = ?1
                   AND id NOT IN (
                       SELECT id FROM langgraph_rs_checkpoints
                       WHERE thread_id = ?1
                       ORDER BY created_at DESC, id DESC
                       LIMIT ?2
                   )",
                params![thread_id, keep_last as i64],
            )
            .map_err(|error| Error::Checkpoint(format!("sqlite: prune thread: {error}")))?;
        Ok(())
    }

    fn delete_thread(&self, thread_id: &str) -> Result<()> {
        self.lock()?
            .execute(
                "DELETE FROM langgraph_rs_checkpoints WHERE thread_id = ?1",
                params![thread_id],
            )
            .map_err(|error| Error::Checkpoint(format!("sqlite: delete thread: {error}")))?;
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
        let connection = self.lock()?;
        let mut statement = connection
            .prepare(
                "SELECT DISTINCT thread_id FROM langgraph_rs_checkpoints ORDER BY thread_id ASC",
            )
            .map_err(|error| Error::Checkpoint(format!("sqlite: prepare threads: {error}")))?;
        let rows = statement
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(|error| Error::Checkpoint(format!("sqlite: read threads: {error}")))?;
        let mut threads = Vec::new();
        for row in rows {
            threads.push(
                row.map_err(|error| Error::Checkpoint(format!("sqlite: decode thread: {error}")))?,
            );
        }
        Ok(threads)
    }
}
