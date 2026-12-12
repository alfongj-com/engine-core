//! Independent, single-host recovery authority. Redis is a queue projection.
//! Never initialize a missing ledger from normal server startup.
use fs2::FileExt;
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::{Mutex as AsyncMutex, RwLock, Semaphore};
use twmq::redis::{self, aio::ConnectionManager};

pub mod fairness;
pub mod metrics;

struct SerialGuard<'a> {
    _guard: tokio::sync::MutexGuard<'a, ()>,
    _timer: prometheus::HistogramTimer,
    // Drop after the global mutex so a chain never has two global contenders.
    _lane: tokio::sync::OwnedSemaphorePermit,
}

static GLOBAL: OnceLock<Arc<RecoveryJournal>> = OnceLock::new();
const SCHEMA: i64 = 3;
#[path = "recovery/maintenance.rs"]
mod maintenance;
pub use maintenance::CompactionResult;
#[path = "recovery/inventory.rs"]
mod inventory;
pub use inventory::RebuildRecord;
#[path = "recovery/operations.rs"]
mod operations;
#[path = "recovery/preparation_failure.rs"]
mod preparation_failure;
#[path = "recovery/projection.rs"]
mod projection;
#[path = "recovery/solana_projection.rs"]
mod solana_projection;
pub use solana_projection::{
    MAX_SOLANA_RECOVERY_BROADCASTS, RetainedSolanaAttempt, SolanaRecoveryBroadcast,
};
// Additive physical indexes: no journal-schema/token or evidence changes.
const HISTORY_INDEX_SQL: &str = "
    CREATE INDEX IF NOT EXISTS terminal_evidence_id_sequence ON terminal_evidence(id,sequence);
    CREATE INDEX IF NOT EXISTS attempts_id_sequence ON attempts(id,sequence);
";
const MAX_RECORD_BYTES: usize = 16 * 1024 * 1024;
// Admission waits are bounded; reconciliation and existing broadcasts do not
// consume these permits and can drain work while intake is overloaded.
const MAX_CONCURRENT_ADMISSIONS: usize = 64;
// Health checks may acknowledge pending publication and therefore outlive a
// cancelled caller. Bound those retained tasks; waiting for a slot is cancellable.
const MAX_CONCURRENT_HEALTH_CHECKS: usize = 32;

#[derive(Debug, thiserror::Error)]
pub enum RecoveryError {
    #[error("Redis checkpoint publication is pending; retry the same transaction ID")]
    PublicationPending,
    #[error(
        "Recovery admission is busy; retry the same transaction ID after capacity is available"
    )]
    Busy,
    #[error("Recovery ledger storage is unavailable or invalid; transaction execution is blocked")]
    Storage,
    #[error("Recovery ledger is already owned by an active process")]
    Locked,
    #[error("Recovery ledger is missing; initialize a fresh deployment explicitly")]
    Missing,
    #[error("Recovery required: {0}")]
    RecoveryRequired(&'static str),
    #[error("Recovery request conflicts with immutable admitted intent or replay identity")]
    Conflict,
    #[error("Invalid recovery configuration: {0}")]
    Invalid(&'static str),
}
impl From<rusqlite::Error> for RecoveryError {
    fn from(error: rusqlite::Error) -> Self {
        tracing::error!(code = ?error.sqlite_error_code(), "Recovery SQLite operation failed");
        Self::Storage
    }
}
impl From<std::io::Error> for RecoveryError {
    fn from(error: std::io::Error) -> Self {
        tracing::error!(kind = ?error.kind(), "Recovery filesystem operation failed");
        Self::Storage
    }
}
impl From<redis::RedisError> for RecoveryError {
    fn from(error: redis::RedisError) -> Self {
        tracing::error!(kind = ?error.kind(), "Recovery Redis operation failed");
        Self::Storage
    }
}
type Result<T> = std::result::Result<T, RecoveryError>;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AdmissionState {
    Admitted,
    Terminal,
    Quarantined,
}
impl AdmissionState {
    fn parse(s: &str) -> Result<Self> {
        match s {
            "admitted" => Ok(Self::Admitted),
            "terminal" => Ok(Self::Terminal),
            "quarantined" => Ok(Self::Quarantined),
            _ => Err(RecoveryError::Storage),
        }
    }
}
/// Deliberately no Debug: payload can contain credentials.
pub struct AdmissionReservation {
    pub payload: Value,
    pub terminal: bool,
}
#[derive(Serialize, Deserialize)]
pub struct AdmissionRecord {
    pub id: String,
    pub kind: String,
    pub fingerprint: String,
    pub payload: Value,
    pub state: AdmissionState,
    pub replay_key: Option<String>,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct RecoveryStatus {
    pub schema: i64,
    pub deployment: String,
    pub epoch: i64,
    pub checkpoint: i64,
    pub projection_pending: bool,
    pub namespace: Option<String>,
    pub halted: bool,
    pub halt_reason: Option<String>,
    pub admissions: u64,
    pub attempts: u64,
    pub terminal: u64,
    pub quarantined: u64,
    pub solana_recovery_intents: u64,
    pub solana_recovery_broadcasts: u64,
}
#[derive(Clone, PartialEq, Eq)]
struct Control {
    schema: i64,
    deployment: String,
    epoch: i64,
    checkpoint: i64,
    namespace: Option<String>,
    run_id: String,
    halted: bool,
    reason: Option<String>,
}
impl Control {
    fn token_for(&self, schema: i64, checkpoint: i64) -> String {
        format!(
            "v{}:{}:{}:{}",
            schema, self.deployment, self.epoch, checkpoint
        )
    }
    fn token(&self) -> String {
        self.token_for(self.schema, self.checkpoint)
    }
    fn key(&self) -> String {
        marker_key(&self.namespace)
    }
}

struct PendingTransition {
    #[cfg_attr(not(test), allow(dead_code))]
    previous: Control,
    current: Control,
    pending: projection::PendingUpdate,
}

struct AdmissionMeta {
    id: String,
    kind: String,
    fingerprint: String,
    state: AdmissionState,
    replay_key: Option<String>,
}

static PUBLISH_CHECKPOINT_SCRIPT: std::sync::LazyLock<redis::Script> =
    std::sync::LazyLock::new(|| {
        redis::Script::new(
            r#"
            local current = redis.call('GET', KEYS[1])
            if current == ARGV[2] then return 1 end
            if current ~= ARGV[1] then return 0 end
            redis.call('SET', KEYS[1], ARGV[2])
            return 1
        "#,
        )
    });

/// Holding this object owns the exclusive OS lock until process shutdown.
/// SQLite and its WAL must live on one durable local filesystem, never NFS.
pub struct RecoveryJournal {
    db: Arc<Mutex<Connection>>,
    _owner: Arc<File>,
    redis: ConnectionManager,
    serial: AsyncMutex<()>,
    fairness: fairness::JournalFairness,
    admission_slots: Arc<Semaphore>,
    health_slots: Arc<Semaphore>,
    // Read guards register owned work; true permanently closes registration.
    owned_operations: Arc<RwLock<bool>>,
    failed: AtomicBool,
    #[cfg(test)]
    before_ack: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    #[cfg(test)]
    before_mirror: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
}

pub fn global() -> Option<Arc<RecoveryJournal>> {
    GLOBAL.get().cloned()
}
pub fn install(journal: Arc<RecoveryJournal>) -> Result<()> {
    GLOBAL
        .set(journal)
        .map_err(|_| RecoveryError::Invalid("journal already installed"))
}
/// Optional for embedded library tests. The actual server must install a journal.
pub async fn ensure_healthy() -> Result<()> {
    if let Some(journal) = global() {
        journal.ensure_healthy().await?;
    }
    Ok(())
}

/// Borrowing canonical JSON serializer (recursively sorted object keys, zero Value clones).
struct CanonicalValue<'a>(&'a Value);

impl Serialize for CanonicalValue<'_> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::{SerializeMap, SerializeSeq};
        match self.0 {
            Value::Object(map) => {
                let mut entries: Vec<(&String, &Value)> = map.iter().collect();
                entries.sort_unstable_by(|a, b| a.0.cmp(b.0));
                let mut ser = serializer.serialize_map(Some(entries.len()))?;
                for (k, v) in entries {
                    ser.serialize_entry(k, &CanonicalValue(v))?;
                }
                ser.end()
            }
            Value::Array(items) => {
                let mut ser = serializer.serialize_seq(Some(items.len()))?;
                for item in items {
                    ser.serialize_element(&CanonicalValue(item))?;
                }
                ser.end()
            }
            other => other.serialize(serializer),
        }
    }
}

/// Borrowing canonical serializer that omits one optional top-level object key.
struct CanonicalExcludingTopKey<'a> {
    value: &'a Value,
    skip_key: Option<&'static str>,
}

impl Serialize for CanonicalExcludingTopKey<'_> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        match (self.value, self.skip_key) {
            (Value::Object(map), Some(skip)) => {
                let mut entries: Vec<(&String, &Value)> =
                    map.iter().filter(|(k, _)| k.as_str() != skip).collect();
                entries.sort_unstable_by(|a, b| a.0.cmp(b.0));
                let mut ser = serializer.serialize_map(Some(entries.len()))?;
                for (k, v) in entries {
                    ser.serialize_entry(k, &CanonicalValue(v))?;
                }
                ser.end()
            }
            (other, _) => CanonicalValue(other).serialize(serializer),
        }
    }
}

/// Borrowing canonical serializer that omits `checkpointNumber`/`checkpointHash` inside top-level `finality`.
struct CanonicalTerminalIdentity<'a>(&'a Value);

struct CanonicalFinality<'a>(&'a serde_json::Map<String, Value>);

impl Serialize for CanonicalFinality<'_> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut entries: Vec<(&String, &Value)> = self
            .0
            .iter()
            .filter(|(k, _)| !matches!(k.as_str(), "checkpointNumber" | "checkpointHash"))
            .collect();
        entries.sort_unstable_by(|a, b| a.0.cmp(b.0));
        let mut ser = serializer.serialize_map(Some(entries.len()))?;
        for (k, v) in entries {
            ser.serialize_entry(k, &CanonicalValue(v))?;
        }
        ser.end()
    }
}

impl Serialize for CanonicalTerminalIdentity<'_> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        match self.0 {
            Value::Object(map) => {
                let mut entries: Vec<(&String, &Value)> = map.iter().collect();
                entries.sort_unstable_by(|a, b| a.0.cmp(b.0));
                let mut ser = serializer.serialize_map(Some(entries.len()))?;
                for (k, v) in entries {
                    if k == "finality"
                        && let Value::Object(finality) = v
                    {
                        ser.serialize_entry(k, &CanonicalFinality(finality))?;
                    } else {
                        ser.serialize_entry(k, &CanonicalValue(v))?;
                    }
                }
                ser.end()
            }
            other => CanonicalValue(other).serialize(serializer),
        }
    }
}

struct BoundedVecWriter {
    buf: Vec<u8>,
    limit: usize,
    exceeded: bool,
}

impl std::io::Write for BoundedVecWriter {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        if self.buf.len().saturating_add(data.len()) > self.limit {
            self.exceeded = true;
            return Err(std::io::Error::other("record exceeds limit"));
        }
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct BoundedSha256Writer {
    hasher: Sha256,
    written: usize,
    limit: usize,
    exceeded: bool,
}

impl std::io::Write for BoundedSha256Writer {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        let next = self.written.saturating_add(data.len());
        if next > self.limit {
            self.exceeded = true;
            return Err(std::io::Error::other("record exceeds limit"));
        }
        self.written = next;
        self.hasher.update(data);
        Ok(data.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn serialize_bounded<T: Serialize>(value: &T) -> Result<String> {
    let mut writer = BoundedVecWriter {
        buf: Vec::new(),
        limit: MAX_RECORD_BYTES,
        exceeded: false,
    };
    if let Err(_) = serde_json::to_writer(&mut writer, value) {
        return Err(if writer.exceeded {
            RecoveryError::Invalid("record exceeds 16 MiB")
        } else {
            RecoveryError::Invalid("cannot encode record")
        });
    }
    String::from_utf8(writer.buf).map_err(|_| RecoveryError::Invalid("cannot encode record"))
}

fn canonical(value: &Value) -> Result<String> {
    serialize_bounded(&CanonicalValue(value))
}

fn fingerprint_skip_key(kind: &str) -> Option<&'static str> {
    match kind {
        "erc4337" => Some("pregeneratedNonce"),
        "eip7702" => Some("nonce"),
        _ => None,
    }
}

fn hash_canonical_fingerprint(kind: &str, canonical_body: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(kind.as_bytes());
    hasher.update(b"\0");
    hasher.update(canonical_body.as_bytes());
    format!("{:x}", hasher.finalize())
}

pub fn admission_fingerprint(kind: &str, payload: &Value) -> Result<String> {
    let mut hasher = Sha256::new();
    hasher.update(kind.as_bytes());
    hasher.update(b"\0");
    let mut writer = BoundedSha256Writer {
        hasher,
        written: 0,
        limit: MAX_RECORD_BYTES,
        exceeded: false,
    };
    if let Err(_) = serde_json::to_writer(
        &mut writer,
        &CanonicalExcludingTopKey {
            value: payload,
            skip_key: fingerprint_skip_key(kind),
        },
    ) {
        return Err(if writer.exceeded {
            RecoveryError::Invalid("record exceeds 16 MiB")
        } else {
            RecoveryError::Invalid("cannot encode record")
        });
    }
    Ok(format!("{:x}", writer.hasher.finalize()))
}
fn identity(kind: &str, id: &str) -> Result<()> {
    if !matches!(kind, "eoa" | "eoa_noop" | "solana" | "erc4337" | "eip7702")
        || id.is_empty()
        || id.len() > 1024
    {
        return Err(RecoveryError::Invalid(
            "unsupported kind or invalid transaction ID",
        ));
    }
    Ok(())
}
fn namespace_valid(namespace: &Option<String>) -> Result<()> {
    if let Some(ns) = namespace {
        if ns.is_empty()
            || ns.len() > 128
            || !ns
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            return Err(RecoveryError::Invalid(
                "namespace must use ASCII letters, digits, hyphens or underscores",
            ));
        }
    }
    Ok(())
}
fn marker_key(namespace: &Option<String>) -> String {
    format!(
        "{}:recovery:checkpoint",
        namespace.as_deref().unwrap_or("engine")
    )
}

#[cfg(unix)]
fn check_private(path: &Path, directory: bool) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let metadata = fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink()
        || if directory {
            !metadata.is_dir()
        } else {
            !metadata.is_file()
        }
        || metadata.permissions().mode() & 0o077 != 0
    {
        return Err(RecoveryError::Invalid(
            "ledger directory must be private (0700), files private (0600), and not symlinks",
        ));
    }
    Ok(())
}
#[cfg(not(unix))]
fn check_private(_: &Path, _: bool) -> Result<()> {
    Err(RecoveryError::Invalid(
        "local recovery requires a supported Unix filesystem",
    ))
}
fn private_new_file(path: &Path) -> Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options.open(path)?;
    file.sync_all()?;
    Ok(file)
}
fn prepare_directory(path: &Path, create: bool) -> Result<()> {
    let parent =
        path.parent()
            .filter(|p| !p.as_os_str().is_empty())
            .ok_or(RecoveryError::Invalid(
                "ledger path needs a parent directory",
            ))?;
    if !parent.exists() && create {
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(parent)?;
        let ancestor = parent
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        File::open(ancestor)?.sync_all()?;
    }
    check_private(parent, true)
}
fn lock_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".lock");
    PathBuf::from(name)
}
fn owner_lock(path: &Path, create: bool) -> Result<File> {
    prepare_directory(path, create)?;
    let lock = lock_path(path);
    let file = if create && !lock.exists() {
        private_new_file(&lock)?
    } else {
        check_private(&lock, false)?;
        OpenOptions::new().read(true).write(true).open(&lock)?
    };
    FileExt::try_lock_exclusive(&file).map_err(|_| RecoveryError::Locked)?;
    File::open(path.parent().unwrap())?.sync_all()?;
    Ok(file)
}
fn connection(path: &Path, readonly: bool) -> Result<Connection> {
    if !path.exists() {
        return Err(RecoveryError::Missing);
    }
    prepare_directory(path, false)?;
    check_private(path, false)?;
    let flags = if readonly {
        OpenFlags::SQLITE_OPEN_READ_ONLY
    } else {
        OpenFlags::SQLITE_OPEN_READ_WRITE
    };
    let conn = Connection::open_with_flags(path, flags)?;
    conn.set_prepared_statement_cache_capacity(32);
    conn.busy_timeout(Duration::from_secs(5))?;
    if !readonly {
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "FULL")?;
        conn.pragma_update(None, "fullfsync", "ON")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        let mode: String = conn.pragma_query_value(None, "journal_mode", |r| r.get(0))?;
        let sync: i64 = conn.pragma_query_value(None, "synchronous", |r| r.get(0))?;
        if mode != "wal" || sync != 2 {
            return Err(RecoveryError::Storage);
        }
    }
    Ok(conn)
}
/// One crash-atomic DDL transaction; an error rolls back both indexes.
/// Only explicit initialization and healthy owned startup may invoke this.
fn ensure_history_indexes(conn: &mut Connection) -> Result<()> {
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    tx.execute_batch(HISTORY_INDEX_SQL)?;
    commit_transaction(tx)?;
    Ok(())
}

fn commit_transaction(tx: rusqlite::Transaction<'_>) -> Result<()> {
    let _timer = metrics::timer("database", "sql_commit");
    tx.commit()?;
    Ok(())
}

fn control(conn: &Connection) -> Result<Control> {
    let stmt = conn.prepare_cached(
        "SELECT schema_version,deployment,epoch,checkpoint,namespace,run_id,halted,reason FROM control WHERE singleton=1",
    );
    match stmt {
        Ok(mut stmt) => {
            let current = stmt.query_row([], |row| {
                Ok(Control {
                    schema: row.get(0)?,
                    deployment: row.get(1)?,
                    epoch: row.get(2)?,
                    checkpoint: row.get(3)?,
                    namespace: row.get(4)?,
                    run_id: row.get(5)?,
                    halted: row.get(6)?,
                    reason: row.get(7)?,
                })
            })?;
            if !matches!(current.schema, 1 | 2 | SCHEMA) {
                return Err(RecoveryError::Invalid("unknown ledger schema"));
            }
            Ok(current)
        }
        Err(err) => {
            // Preserve unknown-schema error even if a future schema alters control columns.
            if let Ok(schema) = conn.query_row(
                "SELECT schema_version FROM control WHERE singleton=1",
                [],
                |r| r.get::<_, i64>(0),
            ) && !matches!(schema, 1 | 2 | SCHEMA)
            {
                return Err(RecoveryError::Invalid("unknown ledger schema"));
            }
            Err(err.into())
        }
    }
}
fn lookup(conn: &Connection, id: &str) -> Result<Option<AdmissionRecord>> {
    let mut stmt = conn.prepare_cached(
        "SELECT id,kind,fingerprint,payload,state,replay_key FROM admissions WHERE id=?",
    )?;
    let row = stmt
        .query_row([id], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, Option<String>>(5)?,
            ))
        })
        .optional()?;
    row.map(|(id, kind, fingerprint, payload, state, replay_key)| {
        Ok(AdmissionRecord {
            id,
            kind,
            fingerprint,
            payload: serde_json::from_str(&payload).map_err(|_| RecoveryError::Storage)?,
            state: AdmissionState::parse(&state)?,
            replay_key,
        })
    })
    .transpose()
}
fn lookup_meta(conn: &Connection, id: &str) -> Result<Option<AdmissionMeta>> {
    let mut stmt = conn
        .prepare_cached("SELECT id,kind,fingerprint,state,replay_key FROM admissions WHERE id=?")?;
    let row = stmt
        .query_row([id], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, Option<String>>(4)?,
            ))
        })
        .optional()?;
    row.map(|(id, kind, fingerprint, state, replay_key)| {
        Ok(AdmissionMeta {
            id,
            kind,
            fingerprint,
            state: AdmissionState::parse(&state)?,
            replay_key,
        })
    })
    .transpose()
}
fn advance(conn: &Connection) -> Result<PendingTransition> {
    let old = control(conn)?;
    if old.checkpoint == i64::MAX {
        return Err(RecoveryError::Invalid("checkpoint exhausted"));
    }
    let changed = conn
        .prepare_cached("UPDATE control SET checkpoint=checkpoint+1 WHERE singleton=1")?
        .execute([])?;
    if changed != 1 {
        return Err(RecoveryError::Storage);
    }
    let mut target = old.clone();
    target.checkpoint += 1;
    let pending = projection::record(conn, &old, &target)?;
    Ok(PendingTransition {
        previous: old,
        current: target,
        pending,
    })
}
async fn redis_connection(url: &str) -> Result<ConnectionManager> {
    let config = redis::aio::ConnectionManagerConfig::new()
        .set_connection_timeout(Duration::from_secs(5))
        .set_response_timeout(Duration::from_secs(5))
        .set_number_of_retries(0);
    Ok(redis::Client::open(url)?
        .get_connection_manager_with_config(config)
        .await?)
}
async fn observation(
    redis: &ConnectionManager,
    key: &str,
) -> Result<(String, String, Option<String>)> {
    let _timer = metrics::timer("continuity", "redis_observation");
    let (server, replication, marker): (String, String, Option<String>) = redis::pipe()
        .atomic()
        .cmd("INFO")
        .arg("server")
        .cmd("INFO")
        .arg("replication")
        .cmd("GET")
        .arg(key)
        .query_async(&mut redis.clone())
        .await?;
    fn field(info: &str, key: &str) -> Result<String> {
        info.lines()
            .find_map(|l| l.strip_prefix(key))
            .map(str::to_owned)
            .ok_or(RecoveryError::Storage)
    }
    Ok((
        field(&server, "run_id:")?,
        field(&replication, "role:")?,
        marker,
    ))
}
async fn empty_namespace(redis: &ConnectionManager, namespace: &Option<String>) -> Result<()> {
    namespace_valid(namespace)?;
    let patterns = match namespace {
        Some(ns) => vec![format!("{ns}:*"), format!("twmq:{ns}_*")],
        None => vec!["*".into()],
    };
    for pattern in patterns {
        let mut cursor = 0u64;
        loop {
            let (next, keys): (u64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(&pattern)
                .arg("COUNT")
                .arg(1000)
                .query_async(&mut redis.clone())
                .await?;
            if !keys.is_empty() {
                return Err(RecoveryError::Invalid(
                    "destination Redis namespace is not empty",
                ));
            }
            cursor = next;
            if cursor == 0 {
                break;
            }
        }
    }
    Ok(())
}

impl RecoveryJournal {
    /// Explicit offline initialization, never called as a fallback from open().
    pub async fn initialize(
        path: impl AsRef<Path>,
        redis_url: &str,
        namespace: Option<String>,
    ) -> Result<()> {
        let path = path.as_ref();
        namespace_valid(&namespace)?;
        if path.exists() {
            return Err(RecoveryError::Invalid("ledger already exists"));
        }
        let _owner = owner_lock(path, true)?;
        let redis = redis_connection(redis_url).await?;
        empty_namespace(&redis, &namespace).await?;
        let (run_id, role, _) = observation(&redis, &marker_key(&namespace)).await?;
        if role != "master" {
            return Err(RecoveryError::Invalid("Redis must be a writable primary"));
        }
        private_new_file(path)?;
        let conn = connection(path, false)?;
        conn.execute_batch("BEGIN IMMEDIATE;
            CREATE TABLE control(singleton INTEGER PRIMARY KEY CHECK(singleton=1),schema_version INTEGER NOT NULL,deployment TEXT NOT NULL,epoch INTEGER NOT NULL,checkpoint INTEGER NOT NULL,namespace TEXT,run_id TEXT NOT NULL,halted INTEGER NOT NULL,reason TEXT);
            CREATE TABLE admissions(id TEXT PRIMARY KEY,kind TEXT NOT NULL,fingerprint TEXT NOT NULL,payload TEXT NOT NULL,state TEXT NOT NULL CHECK(state IN ('admitted','terminal','quarantined')),replay_key TEXT UNIQUE);
            CREATE TABLE attempts(sequence INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT NOT NULL REFERENCES admissions(id),replay_key TEXT NOT NULL,digest TEXT NOT NULL,payload TEXT NOT NULL,UNIQUE(id,digest));
            CREATE TABLE terminal_evidence(sequence INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT NOT NULL REFERENCES admissions(id),evidence TEXT NOT NULL);
            CREATE TABLE chain_checkpoints(chain_id TEXT PRIMARY KEY,evidence TEXT NOT NULL);
            CREATE TABLE chain_halts(chain_id TEXT PRIMARY KEY,reason TEXT NOT NULL);
            CREATE TABLE recovery_events(sequence INTEGER PRIMARY KEY AUTOINCREMENT,event TEXT NOT NULL);")?;
        conn.execute_batch(HISTORY_INDEX_SQL)?;
        conn.execute_batch(projection::TABLE_SQL)?;
        conn.execute_batch(solana_projection::TABLE_SQL)?;
        conn.execute(
            "INSERT INTO control VALUES(1,?, ?,1,0,?,?,1,'initializing')",
            params![SCHEMA, uuid::Uuid::new_v4().to_string(), namespace, run_id],
        )?;
        conn.execute_batch("COMMIT")?;
        File::open(path.parent().unwrap())?.sync_all()?;
        let c = control(&conn)?;
        let result: Option<String> = redis::cmd("SET")
            .arg(c.key())
            .arg(c.token())
            .arg("NX")
            .query_async(&mut redis.clone())
            .await?;
        if result.is_none() {
            return Err(RecoveryError::RecoveryRequired("initialization collision"));
        }
        conn.execute(
            "UPDATE control SET halted=0,reason=NULL WHERE singleton=1",
            [],
        )?;
        Ok(())
    }
    pub async fn open(
        path: impl AsRef<Path>,
        redis_url: &str,
        namespace: Option<String>,
    ) -> Result<Arc<Self>> {
        let path = path.as_ref();
        if !path.exists() {
            return Err(RecoveryError::Missing);
        }
        namespace_valid(&namespace)?;
        let owner = owner_lock(path, false)?;
        let conn = connection(path, false)?;
        let check: String = conn.query_row("PRAGMA quick_check", [], |r| r.get(0))?;
        if check != "ok" {
            return Err(RecoveryError::Storage);
        }
        if control(&conn)?.namespace != namespace {
            return Err(RecoveryError::Invalid(
                "configured namespace does not match ledger",
            ));
        }
        let this = Arc::new(Self {
            db: Arc::new(Mutex::new(conn)),
            _owner: Arc::new(owner),
            redis: redis_connection(redis_url).await?,
            serial: AsyncMutex::new(()),
            fairness: fairness::JournalFairness::new(),
            admission_slots: Arc::new(Semaphore::new(MAX_CONCURRENT_ADMISSIONS)),
            health_slots: Arc::new(Semaphore::new(MAX_CONCURRENT_HEALTH_CHECKS)),
            owned_operations: Arc::new(RwLock::new(false)),
            failed: AtomicBool::new(false),
            #[cfg(test)]
            before_ack: Mutex::new(None),
            #[cfg(test)]
            before_mirror: Mutex::new(None),
        });
        Self::prepare_owned_startup(this.clone(), || {})
            .await
            .map_err(|_| RecoveryError::Storage)??;
        Ok(this)
    }
    /// The callback is a local synchronization seam for ownership tests; normal
    /// startup uses a no-op. It never changes the DDL or its safety checks.
    fn prepare_owned_startup(
        preparing: Arc<Self>,
        before_ddl: impl FnOnce() + Send + 'static,
    ) -> tokio::task::JoinHandle<Result<Control>> {
        // Retain ownership even if the caller cancels while SQLite is working.
        tokio::spawn(async move {
            let _guard = preparing.serial_guard("startup").await;
            let schema_check = preparing
                .db(|conn| solana_projection::validate_schema(conn))
                .await;
            preparing.storage_result(schema_check).await?;
            preparing.healthy_locked().await?;
            // Blocking work may outlive its async task during runtime shutdown.
            let ddl_owner = preparing.clone();
            preparing
                .db(move |conn| {
                    let _owner = ddl_owner;
                    before_ddl();
                    ensure_history_indexes(conn)
                })
                .await?;
            let current = preparing.healthy_locked().await?;
            if current.schema < SCHEMA {
                let result = preparing.db(projection::migrate).await;
                preparing.storage_result(result).await?;
                #[cfg(test)]
                projection_tests::crash_cut("after_migration_commit").await;
                preparing.healthy_locked().await
            } else {
                Ok(current)
            }
        })
    }
    async fn lane_permit(&self, operation: &'static str) -> tokio::sync::OwnedSemaphorePermit {
        let lane_wait = metrics::timer(operation, "lane_wait");
        let lane = self.fairness.acquire().await;
        drop(lane_wait);
        lane
    }
    async fn serial_guard(&self, operation: &'static str) -> SerialGuard<'_> {
        let lane = self.lane_permit(operation).await;
        self.serial_guard_with_lane(operation, lane).await
    }
    async fn serial_guard_with_lane(
        &self,
        operation: &'static str,
        lane: tokio::sync::OwnedSemaphorePermit,
    ) -> SerialGuard<'_> {
        let wait = metrics::timer(operation, "serial_wait");
        let guard = self.serial.lock().await;
        drop(wait);
        SerialGuard {
            _guard: guard,
            _timer: metrics::timer(operation, "serial_hold"),
            _lane: lane,
        }
    }
    /// Once a mutation begins, caller cancellation must not split its FULL
    /// commit from the Redis mirror. The owned task retains serialization and
    /// admission capacity through completion. After a process crash, a recorded
    /// pending transition can be repaired without recreating the caller's permit.
    async fn run_owned<T, F, Fut>(self: &Arc<Self>, operation: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(Arc<Self>) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<T>> + Send + 'static,
    {
        // Register before spawn, so shutdown also sees tasks not yet polled.
        // Never wait behind a drain writer while holding a lane/health slot:
        // an already registered mutation may need that same lane to drain.
        let registered = self
            .owned_operations
            .clone()
            .try_read_owned()
            .map_err(|_| RecoveryError::Busy)?;
        // Check under the registration guard: either shutdown observes this
        // reader and waits for it, or its completed close excludes the task.
        if *registered {
            return Err(RecoveryError::Busy);
        }
        let journal = self.clone();
        let chain = fairness::current();
        tokio::spawn(fairness::scope(chain, async move {
            let _registered = registered;
            operation(journal).await
        }))
        .await
        .map_err(|_| RecoveryError::Storage)?
    }
    /// Wait for currently registered operations. This reusable barrier does not
    /// exclude callers that register after it returns; use close_and_drain when
    /// shutting down the runtime.
    pub async fn drain_mutations(&self) {
        let _drained = self.owned_operations.write().await;
    }
    /// Stop HTTP/workers first, then permanently close registration and wait for
    /// all owned work. Late probes still waiting for a lane or capacity cannot
    /// begin a repair after this returns. Already registered work finishes fully.
    pub async fn close_and_drain(&self) {
        let mut closed = self.owned_operations.write().await;
        *closed = true;
    }
    async fn db<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let db = self.db.clone();
        let owner = self._owner.clone();
        let submitted = Instant::now();
        tokio::task::spawn_blocking(move || {
            let _owner = owner;
            metrics::observe("database", "blocking_queue", submitted.elapsed());
            let wait = metrics::timer("database", "db_mutex_wait");
            let mut db = db.lock().map_err(|_| RecoveryError::Storage)?;
            drop(wait);
            let _execution = metrics::timer("database", "db_execution");
            f(&mut db)
        })
        .await
        .map_err(|_| RecoveryError::Storage)?
    }
    async fn halt(&self, reason: &'static str) -> RecoveryError {
        self.failed.store(true, Ordering::SeqCst);
        tracing::error!(reason, "Recovery safety gate latched");
        // Never overwrite an earlier cause: reattach may clear only continuity loss.
        let _ = self
            .db(move |c| {
                c.execute(
                    "UPDATE control SET halted=1,reason=COALESCE(reason,?) WHERE singleton=1",
                    [reason],
                )?;
                Ok(())
            })
            .await;
        RecoveryError::RecoveryRequired(reason)
    }
    async fn healthy_locked(&self) -> Result<Control> {
        if self.failed.load(Ordering::SeqCst) {
            return Err(RecoveryError::RecoveryRequired(
                "process safety gate is latched",
            ));
        }
        let state = self
            .db(|db| {
                let current = control(db)?;
                let pending = projection::load(db, &current)?;
                Ok((current, pending))
            })
            .await;
        let (current, pending) = match state {
            Ok(state) => state,
            Err(_) => return Err(self.halt("ledger unavailable").await),
        };
        if current.halted {
            tracing::error!(reason = ?current.reason, "Recovery ledger is durably halted");
            self.failed.store(true, Ordering::SeqCst);
            return Err(RecoveryError::RecoveryRequired(
                "durable safety gate is halted",
            ));
        }
        self.observe_checkpoint(&current, pending.as_ref()).await?;
        if let Some(pending) = pending {
            self.complete_pending(&current, pending).await?;
        }
        Ok(current)
    }

    /// Only a recorded, unacknowledged transition permits its predecessor.
    /// Transport uncertainty is retryable only while that exact record exists.
    async fn observe_checkpoint(
        &self,
        current: &Control,
        pending: Option<&projection::PendingUpdate>,
    ) -> Result<()> {
        let (run, role, marker) = match observation(&self.redis, &current.key()).await {
            Ok(observed) => observed,
            Err(_) if pending.is_some() => return Err(RecoveryError::PublicationPending),
            Err(_) => return Err(self.halt("Redis continuity unavailable").await),
        };
        let matches_target = marker.as_deref() == Some(current.token().as_str());
        let matches_previous =
            pending.is_some_and(|p| marker.as_deref() == Some(p.previous_token.as_str()));
        if !matches_target && !matches_previous {
            return Err(self.halt("Redis checkpoint mismatch").await);
        }
        if role != "master" {
            return Err(self.halt("Redis primary role changed").await);
        }
        if run != current.run_id {
            return Err(self.halt("Redis process changed").await);
        }
        Ok(())
    }

    pub async fn ensure_healthy(self: &Arc<Self>) -> Result<()> {
        // Wait cancellably in this chain's lane before reserving global health
        // capacity. A hot chain must not fill all slots with its lane waiters.
        // Both permits transfer to the owned task before any repair can begin.
        let lane_wait = metrics::timer("health", "lane_wait");
        let lane = self.fairness.acquire_health().await;
        drop(lane_wait);
        let capacity_wait = metrics::timer("health", "health_capacity_wait");
        let permit = self
            .health_slots
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| RecoveryError::Storage)?;
        drop(capacity_wait);
        self.run_owned(move |journal| async move {
            let _permit = permit;
            let _guard = journal.serial_guard_with_lane("health", lane).await;
            journal.healthy_locked().await.map(|_| ())
        })
        .await
    }

    async fn complete_pending(
        &self,
        current: &Control,
        pending: projection::PendingUpdate,
    ) -> Result<()> {
        let mirror_timer = metrics::timer("checkpoint", "redis_mirror");
        let result: redis::RedisResult<i32> = PUBLISH_CHECKPOINT_SCRIPT
            .key(&pending.redis_key)
            .arg(&pending.previous_token)
            .arg(&pending.target_token)
            .invoke_async(&mut self.redis.clone())
            .await;
        drop(mirror_timer);
        match result {
            Ok(1) => {}
            Ok(_) => return Err(self.halt("Redis checkpoint mismatch").await),
            Err(_) => return Err(RecoveryError::PublicationPending),
        }
        #[cfg(test)]
        projection_tests::crash_cut("after_redis_apply").await;
        // The CAS response alone cannot authorize a send: bind the applied
        // marker to the same Redis process acting as writable primary.
        let (run, role, marker) = observation(&self.redis, &current.key())
            .await
            .map_err(|_| RecoveryError::PublicationPending)?;
        if marker.as_deref() != Some(pending.target_token.as_str()) {
            return Err(self.halt("Redis checkpoint mismatch").await);
        }
        if role != "master" {
            return Err(self.halt("Redis primary role changed").await);
        }
        if run != pending.run_id {
            return Err(self.halt("Redis process changed").await);
        }
        #[cfg(test)]
        {
            projection_tests::crash_cut("before_ack").await;
            let pause = self.before_ack.lock().unwrap().take();
            if let Some((entered, resume)) = pause {
                let _ = entered.send(());
                let _ = resume.await;
            }
        }
        let result = self
            .db(move |conn| projection::acknowledge(conn, &pending))
            .await;
        self.storage_result(result).await?;
        #[cfg(test)]
        projection_tests::crash_cut("after_ack").await;
        // No pending exception remains after acknowledgement. A subsequent
        // rollback or unavailable observation follows the ordinary hard fence.
        self.observe_checkpoint(current, None).await
    }

    async fn mirror(&self, transition: PendingTransition) -> Result<()> {
        #[cfg(test)]
        {
            projection_tests::crash_cut("after_authority_commit").await;
            let pause = self.before_mirror.lock().unwrap().take();
            if let Some((entered, resume)) = pause {
                let _ = entered.send(());
                let _ = resume.await;
            }
        }
        let PendingTransition {
            current, pending, ..
        } = transition;
        self.observe_checkpoint(&current, Some(&pending)).await?;
        self.complete_pending(&current, pending).await
    }
    pub async fn reserve_admission(
        self: &Arc<Self>,
        kind: &str,
        id: &str,
        fingerprint: &str,
        payload: Value,
    ) -> Result<AdmissionReservation> {
        let _permit = self
            .admission_slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| RecoveryError::Busy)?;
        identity(kind, id)?;
        let encoded = canonical(&payload)?;
        let expected_fingerprint = if fingerprint_skip_key(kind).is_none() {
            hash_canonical_fingerprint(kind, &encoded)
        } else {
            admission_fingerprint(kind, &payload)?
        };
        if expected_fingerprint != fingerprint {
            return Err(RecoveryError::Conflict);
        }
        let (kind, id, fingerprint) = (kind.to_owned(), id.to_owned(), fingerprint.to_owned());
        self.run_owned(move |journal| async move {
            let _permit = _permit;
            let _guard = journal.serial_guard("admission").await;
            journal.healthy_locked().await?;
            let result = journal.db(move |conn| {
                let tx = conn.transaction()?;
                if let Some(old) = lookup(&tx, &id)? {
                    if old.kind != kind || old.fingerprint != fingerprint {
                        return Err(RecoveryError::Conflict);
                    }
                    if old.state == AdmissionState::Quarantined {
                        return Err(RecoveryError::RecoveryRequired("transaction is quarantined"));
                    }
                    return Ok((AdmissionReservation {
                        payload: old.payload,
                        terminal: old.state == AdmissionState::Terminal,
                    }, None));
                }
                tx.prepare_cached(
                    "INSERT INTO admissions(id,kind,fingerprint,payload,state) VALUES(?,?,?,?,'admitted')",
                )?
                .execute(params![id, kind, fingerprint, encoded])?;
                let transition = advance(&tx)?;
                commit_transaction(tx)?;
                Ok((AdmissionReservation { payload, terminal: false }, Some(transition)))
        }).await;
        let (reservation, transition) = journal.storage_result(result).await?;
        if let Some(transition) = transition {
            journal.mirror(transition).await?;
        }
        Ok(reservation)
        }).await
    }
    async fn storage_result<T>(&self, result: Result<T>) -> Result<T> {
        match result {
            Err(RecoveryError::Storage) => Err(self.halt("ledger unavailable").await),
            other => other,
        }
    }
    pub async fn admission(&self, kind: &str, id: &str) -> Result<Option<AdmissionRecord>> {
        let (kind, id) = (kind.to_owned(), id.to_owned());
        self.db(move |c| {
            let result = lookup(c, &id)?;
            if result.as_ref().is_some_and(|x| x.kind != kind) {
                return Err(RecoveryError::Conflict);
            }
            Ok(result)
        })
        .await
    }
    pub async fn admission_state(&self, kind: &str, id: &str) -> Result<Option<AdmissionState>> {
        let (kind, id) = (kind.to_owned(), id.to_owned());
        self.db(move |c| {
            let result = lookup_meta(c, &id)?;
            if result.as_ref().is_some_and(|x| x.kind != kind) {
                return Err(RecoveryError::Conflict);
            }
            Ok(result.map(|r| r.state))
        })
        .await
    }
    /// First committed terminal witness. Later contradictory observations remain
    /// in the audit history and halt execution; they never replace this witness.
    pub async fn terminal_evidence(&self, kind: &str, id: &str) -> Result<Option<Value>> {
        let (kind, id) = (kind.to_owned(), id.to_owned());
        self.db(move |c| {
            let Some(record) = lookup_meta(c, &id)? else {
                return Ok(None);
            };
            if record.kind != kind {
                return Err(RecoveryError::Conflict);
            }
            if record.state != AdmissionState::Terminal {
                return Ok(None);
            }
            let body: String = c
                .prepare_cached(
                    "SELECT evidence FROM terminal_evidence WHERE id=? ORDER BY sequence LIMIT 1",
                )?
                .query_row([id], |r| r.get(0))?;
            Ok(Some(
                serde_json::from_str(&body).map_err(|_| RecoveryError::Storage)?,
            ))
        })
        .await
    }
    pub async fn validate_admission(
        self: &Arc<Self>,
        kind: &str,
        id: &str,
        fingerprint: &str,
    ) -> Result<()> {
        self.ensure_healthy().await?;
        let (kind, id, fingerprint) = (kind.to_owned(), id.to_owned(), fingerprint.to_owned());
        self.db(move |c| {
            let record = lookup_meta(c, &id)?
                .ok_or(RecoveryError::RecoveryRequired("untracked transaction"))?;
            if record.kind != kind || record.fingerprint != fingerprint {
                return Err(RecoveryError::Conflict);
            }
            if record.state != AdmissionState::Admitted {
                return Err(RecoveryError::RecoveryRequired(
                    "transaction is terminal or quarantined",
                ));
            }
            Ok(())
        })
        .await
    }

    async fn admitted_record(
        self: &Arc<Self>,
        kind: &str,
        id: &str,
        fingerprint: &str,
    ) -> Result<AdmissionRecord> {
        self.ensure_healthy().await?;
        let record = self
            .admission(kind, id)
            .await?
            .ok_or(RecoveryError::RecoveryRequired("untracked transaction"))?;
        if record.fingerprint != fingerprint {
            return Err(RecoveryError::Conflict);
        }
        if record.state != AdmissionState::Admitted {
            return Err(RecoveryError::RecoveryRequired(
                "transaction is terminal or quarantined",
            ));
        }
        Ok(record)
    }
    pub async fn validate_payload(
        self: &Arc<Self>,
        kind: &str,
        id: &str,
        payload: &Value,
    ) -> Result<()> {
        let fingerprint = admission_fingerprint(kind, payload)?;
        let record = self.admitted_record(kind, id, &fingerprint).await?;
        if canonical(&record.payload)? != canonical(payload)? {
            return Err(RecoveryError::Conflict);
        }
        Ok(())
    }

    /// Recognize only the durable unsigned ERC-4337 cancellation state. Queue
    /// cleanup may be interrupted after cancellation commits; it must not turn
    /// an attempted, mismatched or unhealthy admission into a discarded job.
    pub async fn cancelled_unbroadcast_payload(
        self: &Arc<Self>,
        id: &str,
        payload: &Value,
    ) -> Result<bool> {
        identity("erc4337", id)?;
        let (id, payload) = (id.to_owned(), payload.clone());
        let fingerprint = admission_fingerprint("erc4337", &payload)?;
        self.run_owned(move |journal| async move {
            let _guard = journal.serial_guard("cancellation_projection").await;
            journal.healthy_locked().await?;
            journal
                .db(move |conn| {
                    let Some(record) = lookup(conn, &id)? else {
                        return Ok(false);
                    };
                    if record.kind != "erc4337"
                        || record.fingerprint != fingerprint
                        || canonical(&record.payload)? != canonical(&payload)?
                    {
                        return Err(RecoveryError::Conflict);
                    }
                    if record.state != AdmissionState::Quarantined || record.replay_key.is_some() {
                        return Ok(false);
                    }
                    let attempted: bool = conn.query_row(
                        "SELECT EXISTS(SELECT 1 FROM attempts WHERE id=?)",
                        [id],
                        |row| row.get(0),
                    )?;
                    Ok(!attempted)
                })
                .await
        })
        .await
    }

    /// Revoke an unsigned ERC-4337 intent before touching its queue projection.
    /// Competes with before_broadcast under the same serial guard/SQL authority:
    /// once a replay identity exists, cancellation cannot discard reconciliation.
    /// Quarantined is the existing durable no-execution state; no schema or new
    /// Redis tombstone is needed. An exact retry of cancellation is idempotent.
    pub async fn cancel_unbroadcast(self: &Arc<Self>, id: &str) -> Result<bool> {
        identity("erc4337", id)?;
        let id = id.to_owned();
        self.run_owned(move |journal| async move {
            let _guard = journal.serial_guard("cancellation").await;
            journal.healthy_locked().await?;
            let result = journal
                .db(move |conn| {
                    let tx = conn.transaction()?;
                    let Some(record) = lookup_meta(&tx, &id)? else {
                        return Ok((false, None));
                    };
                    if record.kind != "erc4337" {
                        return Err(RecoveryError::Conflict);
                    }
                    let attempted: bool = tx
                        .prepare_cached("SELECT EXISTS(SELECT 1 FROM attempts WHERE id=?)")?
                        .query_row([&id], |row| row.get(0))?;
                    if record.state == AdmissionState::Terminal
                        || record.replay_key.is_some()
                        || attempted
                    {
                        return Ok((false, None));
                    }
                    if record.state == AdmissionState::Quarantined {
                        return Ok((true, None));
                    }
                    tx.prepare_cached("UPDATE admissions SET state='quarantined' WHERE id=?")?
                        .execute([&id])?;
                    tx.prepare_cached("INSERT INTO recovery_events(event) VALUES(?)")?
                        .execute([
                            serde_json::json!({"action":"cancel_before_broadcast","id":id})
                                .to_string(),
                        ])?;
                    let transition = advance(&tx)?;
                    commit_transaction(tx)?;
                    Ok((true, Some(transition)))
                })
                .await;
            let (cancelled, transition) = journal.storage_result(result).await?;
            if let Some(transition) = transition {
                journal.mirror(transition).await?;
            }
            Ok(cancelled)
        })
        .await
    }
    /// Read-only pre-sign check. Network emission still requires before_broadcast,
    /// which atomically binds the identity and commits the exact attempted wire.
    pub async fn validate_replay_binding(
        self: &Arc<Self>,
        kind: &str,
        id: &str,
        replay_key: &str,
    ) -> Result<()> {
        identity(kind, id)?;
        validate_replay_key(kind, replay_key)?;
        let (kind, id, key) = (kind.to_owned(), id.to_owned(), replay_key.to_owned());
        self.run_owned(move |journal| async move {
            let _guard = journal.serial_guard("replay_validation").await;
            journal.healthy_locked().await?;
            journal
                .db(move |c| {
                    let record = lookup_meta(c, &id)?
                        .ok_or(RecoveryError::RecoveryRequired("untracked signing intent"))?;
                    if record.kind != kind || record.replay_key.as_ref().is_some_and(|k| k != &key)
                    {
                        return Err(RecoveryError::Conflict);
                    }
                    if record.state != AdmissionState::Admitted {
                        return Err(RecoveryError::RecoveryRequired(
                            "transaction is terminal or quarantined",
                        ));
                    }
                    let owner: Option<String> = c
                        .prepare_cached("SELECT id FROM admissions WHERE replay_key=?")?
                        .query_row([&key], |r| r.get(0))
                        .optional()?;
                    if owner.as_ref().is_some_and(|owner| owner != &id) {
                        return Err(RecoveryError::Conflict);
                    }
                    if kind != "solana" {
                        let chain = key
                            .split(':')
                            .nth(1)
                            .ok_or(RecoveryError::Invalid("missing replay chain"))?;
                        ensure_chain_not_halted(c, chain)?;
                    }
                    Ok(())
                })
                .await
        })
        .await
    }
    /// Commit exact attempted wire/request BEFORE network I/O. A committed record
    /// is conservatively possibly broadcast even if the process dies before send.
    pub async fn before_broadcast(
        self: &Arc<Self>,
        kind: &str,
        id: &str,
        replay_key: &str,
        attempt: Value,
    ) -> Result<()> {
        identity(kind, id)?;
        validate_replay_key(kind, replay_key)?;
        let encoded = canonical(&attempt)?;
        let digest = format!("{:x}", Sha256::digest(encoded.as_bytes()));
        let (kind, id, replay_key) = (kind.to_owned(), id.to_owned(), replay_key.to_owned());
        self.run_owned(move |journal| async move {
            let _guard = journal.serial_guard("broadcast").await;
            journal.healthy_locked().await?;
            let result = journal
                .db(move |conn| {
                    let tx = conn.transaction()?;
                    let record = lookup_meta(&tx, &id)?
                        .ok_or(RecoveryError::RecoveryRequired("untracked broadcast"))?;
                    if record.kind != kind {
                        return Err(RecoveryError::Conflict);
                    }
                    if record.state != AdmissionState::Admitted {
                        return Err(RecoveryError::RecoveryRequired(
                            "transaction is terminal or quarantined",
                        ));
                    }
                    if kind == "solana" && solana_projection::recovery_mode(&tx, &id)? {
                        return Err(RecoveryError::RecoveryRequired(
                            "restored Solana intent requires a durable recovery broadcast claim",
                        ));
                    }
                    if kind != "solana" {
                        let chain = replay_key
                            .split(':')
                            .nth(1)
                            .ok_or(RecoveryError::Invalid("replay key has no chain identity"))?;
                        ensure_chain_not_halted(&tx, chain)?;
                    }
                    if record
                        .replay_key
                        .as_ref()
                        .is_some_and(|key| key != &replay_key)
                    {
                        return Err(RecoveryError::Conflict);
                    }
                    let owner: Option<String> = tx
                        .prepare_cached("SELECT id FROM admissions WHERE replay_key=?")?
                        .query_row([&replay_key], |r| r.get(0))
                        .optional()?;
                    if owner.as_ref().is_some_and(|owner| owner != &id) {
                        return Err(RecoveryError::Conflict);
                    }
                    // An exact retry already has FULL-committed evidence. Check its
                    // current owner/state/chain above, but do not fsync the same wire
                    // again or advance the checkpoint merely for a retransmission.
                    let existing: Option<(String, String)> = tx
                        .prepare_cached(
                            "SELECT replay_key,payload FROM attempts WHERE id=? AND digest=?",
                        )?
                        .query_row(params![id, digest], |row| Ok((row.get(0)?, row.get(1)?)))
                        .optional()?;
                    if let Some((stored_key, stored_payload)) = existing {
                        if stored_key != replay_key
                            || stored_payload != encoded
                            || record.replay_key.as_deref() != Some(replay_key.as_str())
                        {
                            return Err(RecoveryError::Storage);
                        }
                        return Ok(None);
                    }
                    tx.prepare_cached("UPDATE admissions SET replay_key=? WHERE id=?")?
                        .execute(params![replay_key, id])?;
                    tx.prepare_cached(
                        "INSERT INTO attempts(id,replay_key,digest,payload) VALUES(?,?,?,?)",
                    )?
                    .execute(params![id, replay_key, digest, encoded])?;
                    let transition = advance(&tx)?;
                    commit_transaction(tx)?;
                    Ok(Some(transition))
                })
                .await;
            let transition = journal.storage_result(result).await?;
            if let Some(transition) = transition {
                journal.mirror(transition).await?;
            }
            Ok(())
        })
        .await
    }
    /// Read one already persisted attempt for exact-wire gap recovery. This is
    /// not broadcast authorization: callers must decode/validate the wire and
    /// pass before_broadcast again immediately before dispatch.
    pub async fn latest_eoa_attempt(
        self: &Arc<Self>,
        id: &str,
        expected_replay_key: &str,
    ) -> Result<Option<Value>> {
        identity("eoa", id)?;
        validate_replay_key("eoa", expected_replay_key)?;
        self.ensure_healthy().await?;
        let (id, expected) = (id.to_owned(), expected_replay_key.to_owned());
        self.db(move |conn| {
            let record = lookup_meta(conn, &id)?
                .ok_or(RecoveryError::RecoveryRequired("untracked gap recovery"))?;
            if record.kind != "eoa" || record.replay_key.as_deref() != Some(expected.as_str()) {
                return Err(RecoveryError::Conflict);
            }
            if record.state != AdmissionState::Admitted {
                return Err(RecoveryError::RecoveryRequired(
                    "gap recovery is terminal or quarantined",
                ));
            }
            let chain = expected.split(':').nth(1).ok_or(RecoveryError::Storage)?;
            ensure_chain_not_halted(conn, chain)?;
            let row: Option<(String, String)> = conn
                .prepare_cached(
                    "SELECT replay_key,payload FROM attempts WHERE id=? ORDER BY sequence DESC LIMIT 1",
                )?
                .query_row([&id], |r| Ok((r.get(0)?, r.get(1)?)))
                .optional()?;
            let Some((key, payload)) = row else {
                return Ok(None);
            };
            if key != expected {
                return Err(RecoveryError::Storage);
            }
            Ok(Some(
                serde_json::from_str(&payload).map_err(|_| RecoveryError::Storage)?,
            ))
        })
        .await
    }

    /// Verify that confirmation identity belongs to this admission's durable
    /// attempt history. This can run before network queries, and is repeated in
    /// the terminal transaction so no earlier validation can bypass a halt.
    pub async fn validate_attempt_identity(
        self: &Arc<Self>,
        kind: &str,
        id: &str,
        identity: &Value,
    ) -> Result<()> {
        self.ensure_healthy().await?;
        let (kind, id, identity) = (kind.to_owned(), id.to_owned(), identity.clone());
        self.db(move |conn| {
            let record = lookup_meta(conn, &id)?
                .ok_or(RecoveryError::RecoveryRequired("untracked confirmation"))?;
            if record.kind != kind {
                return Err(RecoveryError::Conflict);
            }
            validate_attempt_identity_in_db(conn, &record, &identity)
        })
        .await
    }
    /// Only a trusted chain reconciliation path may supply terminal evidence.
    /// A null receipt or nonce progress cannot supply a terminal outcome.
    pub async fn record_terminal(
        self: &Arc<Self>,
        kind: &str,
        id: &str,
        evidence: Value,
    ) -> Result<()> {
        identity(kind, id)?;
        let normalized = terminal_identity(&evidence)?;
        let encoded = canonical(&evidence)?;
        let (kind, id) = (kind.to_owned(), id.to_owned());
        self.run_owned(move |journal| async move {
            let _guard = journal.serial_guard("terminal").await;
            journal.healthy_locked().await?;
            let result = journal.db(move |conn| {
                let tx = conn.transaction()?;
                let record = lookup_meta(&tx, &id)?
                    .ok_or(RecoveryError::RecoveryRequired("untracked terminal observation"))?;
                if record.kind != kind { return Err(RecoveryError::Conflict); }
                validate_attempt_identity_in_db(&tx, &record, &evidence)?;
                if record.state == AdmissionState::Terminal {
                    let previous: String = tx
                        .prepare_cached(
                            "SELECT evidence FROM terminal_evidence WHERE id=? ORDER BY sequence LIMIT 1",
                        )?
                        .query_row([&id], |row| row.get(0))?;
                    let previous: Value = serde_json::from_str(&previous).map_err(|_| RecoveryError::Storage)?;
                    if terminal_identity(&previous)? == normalized { return Ok((None, false)); }
                    tx.prepare_cached("INSERT INTO terminal_evidence(id,evidence) VALUES(?,?)")?
                        .execute(params![id, encoded])?;
                    tx.execute("UPDATE control SET halted=1,reason='terminal evidence conflict' WHERE singleton=1", [])?;
                    commit_transaction(tx)?;
                    return Ok((None, true));
                }
                tx.prepare_cached("INSERT INTO terminal_evidence(id,evidence) VALUES(?,?)")?
                    .execute(params![id, encoded])?;
                tx.prepare_cached("UPDATE admissions SET state='terminal' WHERE id=?")?
                    .execute([id])?;
                let transition = advance(&tx)?;
                commit_transaction(tx)?;
                Ok((Some(transition), false))
        }).await;
        let (transition, conflict) = journal.storage_result(result).await?;
        if conflict {
            journal.failed.store(true, Ordering::SeqCst);
            return Err(RecoveryError::RecoveryRequired(
                "terminal evidence conflict",
            ));
        }
        if let Some(transition) = transition {
            journal.mirror(transition).await?;
        }
        Ok(())
        }).await
    }

    pub async fn check_chain_healthy(self: &Arc<Self>, chain_id: u64) -> Result<()> {
        self.ensure_healthy().await?;
        self.db(move |c| ensure_chain_not_halted(c, &chain_id.to_string()))
            .await
    }
    pub async fn load_checkpoint(
        self: &Arc<Self>,
        chain_id: u64,
    ) -> Result<Option<crate::finality::FinalityEvidence>> {
        self.ensure_healthy().await?;
        self.db(move |c| {
            let chain_key = chain_id.to_string();
            ensure_chain_not_halted(c, &chain_key)?;
            load_chain_checkpoint(c, chain_id)
        })
        .await
    }
    /// Compare-and-swap the prior evidence whose canonicality the caller checked.
    /// A concurrent advancement requires another chain check, never a blind overwrite.
    pub async fn commit_checkpoint(
        self: &Arc<Self>,
        chain_id: u64,
        expected: Option<crate::finality::FinalityEvidence>,
        evidence: crate::finality::FinalityEvidence,
    ) -> Result<bool> {
        self.run_owned(move |journal| async move {
            let _guard = journal.serial_guard("checkpoint").await;
            journal.healthy_locked().await?;
            let result = journal.db(move |conn| {
                let tx = conn.transaction()?;
                let chain_key = chain_id.to_string();
                ensure_chain_not_halted(&tx, &chain_key)?;
                let current = load_chain_checkpoint(&tx, chain_id)?;
                if current != expected {
                    return Ok((false, None, false));
                }
                if let Some(previous) = current {
                    if previous.policy != evidence.policy
                        || (previous.checkpoint_number == evidence.checkpoint_number
                            && previous.checkpoint_hash != evidence.checkpoint_hash) {
                        tx.execute(
                            "INSERT OR IGNORE INTO chain_halts VALUES(?,'finality checkpoint conflict')",
                            [&chain_key],
                        )?;
                        let transition = advance(&tx)?;
                        commit_transaction(tx)?;
                        return Ok((false, Some(transition), true));
                    }
                    if evidence.checkpoint_number < previous.checkpoint_number {
                        return Ok((false, None, false));
                    }
                    if evidence.checkpoint_number == previous.checkpoint_number {
                        // Receipt block identity belongs to each terminal witness.
                        // The chain fence is unchanged when policy/head/hash match.
                        return Ok((true, None, false));
                    }
                }
                let encoded = serde_json::to_string(&evidence).map_err(|_| RecoveryError::Storage)?;
                tx.prepare_cached(
                    "INSERT INTO chain_checkpoints(chain_id,evidence) VALUES(?,?) ON CONFLICT(chain_id) DO UPDATE SET evidence=excluded.evidence",
                )?
                .execute(params![chain_key, encoded])?;
                let transition = advance(&tx)?;
                commit_transaction(tx)?;
                Ok((true, Some(transition), false))
        }).await;
        let (accepted, transition, conflict) = journal.storage_result(result).await?;
        if let Some(transition) = transition {
            journal.mirror(transition).await?;
        }
        if conflict {
            return Err(RecoveryError::RecoveryRequired(
                "chain finality checkpoint conflicts",
            ));
        }
        Ok(accepted)
        }).await
    }
    pub async fn halt_chain(self: &Arc<Self>, chain_id: u64, _reason: &str) -> Result<()> {
        self.run_owned(move |journal| async move {
            let _guard = journal.serial_guard("chain_halt").await;
            journal.healthy_locked().await?;
            let result = journal
                .db(move |conn| {
                    let tx = conn.transaction()?;
                    tx.execute(
                        "INSERT OR IGNORE INTO chain_halts VALUES(?,'finality checkpoint conflict')",
                        [chain_id.to_string()],
                    )?;
                    let transition = advance(&tx)?;
                    commit_transaction(tx)?;
                    Ok(transition)
                })
                .await;
            let transition = journal.storage_result(result).await?;
            journal.mirror(transition).await
        })
        .await
    }
}

fn ensure_chain_not_halted(conn: &Connection, chain: &str) -> Result<()> {
    let halted: bool = conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM chain_halts WHERE chain_id=?)")?
        .query_row([chain], |row| row.get(0))?;
    if halted {
        return Err(RecoveryError::RecoveryRequired(
            "chain finality conflict requires reconciliation",
        ));
    }
    Ok(())
}

fn validate_attempt_identity_in_db(
    conn: &Connection,
    record: &AdmissionMeta,
    identity: &Value,
) -> Result<()> {
    use alloy::primitives::{Address, B256, U256};
    fn field<T: serde::de::DeserializeOwned>(value: &Value, name: &str) -> Result<T> {
        let raw = value.get(name).ok_or(RecoveryError::Conflict)?;
        T::deserialize(raw).map_err(|_| RecoveryError::Conflict)
    }
    #[derive(Deserialize)]
    struct EoaAttemptHash {
        #[serde(rename = "transactionHash", default)]
        transaction_hash: Option<Value>,
    }
    #[derive(Deserialize)]
    struct SolanaAttemptSignature {
        #[serde(default)]
        signature: Option<Value>,
    }
    enum ParsedIdentity {
        Eoa {
            wanted: B256,
        },
        Solana {
            signature: solana_signature::Signature,
            key_matches: bool,
        },
        Erc4337 {
            chain_id: u64,
            sender: Address,
            entrypoint: Address,
            nonce: U256,
            wanted: B256,
        },
    }
    if record.state == AdmissionState::Quarantined {
        return Err(RecoveryError::RecoveryRequired(
            "transaction is quarantined",
        ));
    }
    let key = record
        .replay_key
        .as_deref()
        .ok_or(RecoveryError::RecoveryRequired(
            "confirmation has no recorded broadcast attempt",
        ))?;
    let chain = key.split(':').nth(1).ok_or(RecoveryError::Storage)?;
    if record.kind != "solana" {
        let supplied_chain: u64 = field(identity, "chainId")?;
        if chain.parse::<u64>().ok() != Some(supplied_chain) {
            return Err(RecoveryError::Conflict);
        }
        ensure_chain_not_halted(conn, chain)?;
    }
    if record.kind == "eip7702" {
        return Err(RecoveryError::RecoveryRequired(
            "bundled EIP-7702 lacks a qualified canonical UID witness",
        ));
    }
    // The id prefix of UNIQUE(id,digest) bounds the query to this request's
    // history. Iterate rows instead of materializing every signed payload.
    let mut statement =
        conn.prepare_cached("SELECT payload FROM attempts WHERE id=? ORDER BY sequence")?;
    let mut rows = statement.query([&record.id])?;
    let mut parsed_identity: Option<ParsedIdentity> = None;
    while let Some(row) = rows.next()? {
        let payload: String = row.get(0)?;
        let expected = match &parsed_identity {
            Some(expected) => expected,
            None => {
                let parsed = match record.kind.as_str() {
                    "eoa" | "eoa_noop" => ParsedIdentity::Eoa {
                        wanted: field(identity, "transactionHash")?,
                    },
                    "solana" => {
                        let signature_text: String = field(identity, "signature")?;
                        let signature: solana_signature::Signature = signature_text
                            .parse()
                            .map_err(|_| RecoveryError::Conflict)?;
                        let supplied_chain: String = field(identity, "chainId")?;
                        let key_matches = key == format!("solana:{supplied_chain}:{signature}");
                        ParsedIdentity::Solana {
                            signature,
                            key_matches,
                        }
                    }
                    "erc4337" => {
                        let chain_id: u64 = field(identity, "chainId")?;
                        let sender: Address = field(identity, "sender")?;
                        let entrypoint: Address = field(identity, "entrypoint")?;
                        let nonce: U256 = field(identity, "nonce")?;
                        let wanted: B256 = field(identity, "userOperationHash")?;
                        if key != format!("erc4337:{chain_id}:{entrypoint:#x}:{sender:#x}:{nonce}")
                        {
                            return Err(RecoveryError::Conflict);
                        }
                        ParsedIdentity::Erc4337 {
                            chain_id,
                            sender,
                            entrypoint,
                            nonce,
                            wanted,
                        }
                    }
                    _ => return Err(RecoveryError::Invalid("unsupported confirmation kind")),
                };
                parsed_identity.insert(parsed)
            }
        };
        let matches = match expected {
            ParsedIdentity::Eoa { wanted } => {
                let attempt: EoaAttemptHash =
                    serde_json::from_str(&payload).map_err(|_| RecoveryError::Storage)?;
                attempt
                    .transaction_hash
                    .as_ref()
                    .and_then(|v| B256::deserialize(v).ok())
                    == Some(*wanted)
            }
            ParsedIdentity::Solana {
                signature,
                key_matches,
            } => {
                let attempt: SolanaAttemptSignature =
                    serde_json::from_str(&payload).map_err(|_| RecoveryError::Storage)?;
                *key_matches
                    && attempt
                        .signature
                        .as_ref()
                        .and_then(Value::as_str)
                        .and_then(|value| value.parse::<solana_signature::Signature>().ok())
                        == Some(*signature)
            }
            ParsedIdentity::Erc4337 {
                chain_id,
                sender,
                entrypoint,
                nonce,
                wanted,
            } => {
                let attempt: Value =
                    serde_json::from_str(&payload).map_err(|_| RecoveryError::Storage)?;
                let operation: engine_aa_types::VersionedUserOp = field(&attempt, "userOperation")?;
                field::<u64>(&attempt, "chainId").ok() == Some(*chain_id)
                    && field::<Address>(&attempt, "sender").ok() == Some(*sender)
                    && field::<Address>(&attempt, "entrypoint").ok() == Some(*entrypoint)
                    && field::<U256>(&attempt, "nonce").ok() == Some(*nonce)
                    && operation
                        .hash_with_custom_entrypoint(*chain_id, *entrypoint)
                        .ok()
                        == Some(*wanted)
            }
        };
        if matches {
            return Ok(());
        }
    }
    Err(RecoveryError::RecoveryRequired(
        "confirmation identity is not a recorded broadcast attempt",
    ))
}

fn load_chain_checkpoint(
    conn: &Connection,
    chain_id: u64,
) -> Result<Option<crate::finality::FinalityEvidence>> {
    let body: Option<String> = conn
        .prepare_cached("SELECT evidence FROM chain_checkpoints WHERE chain_id=?")?
        .query_row([chain_id.to_string()], |r| r.get(0))
        .optional()?;
    body.map(|body| serde_json::from_str(&body).map_err(|_| RecoveryError::Storage))
        .transpose()
}
fn terminal_identity(evidence: &Value) -> Result<String> {
    serialize_bounded(&CanonicalTerminalIdentity(evidence))
}

fn status(conn: &Connection) -> Result<RecoveryStatus> {
    let c = control(conn)?;
    let (admissions, terminal, quarantined): (i64, i64, i64) = conn.query_row(
        "SELECT count(*), COALESCE(SUM(CASE WHEN state='terminal' THEN 1 ELSE 0 END), 0), COALESCE(SUM(CASE WHEN state='quarantined' THEN 1 ELSE 0 END), 0) FROM admissions",
        [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    let attempts: i64 = conn.query_row("SELECT count(*) FROM attempts", [], |r| r.get(0))?;
    let to_u64 = |n: i64| -> Result<u64> { n.try_into().map_err(|_| RecoveryError::Storage) };
    let projection_pending = projection::load(conn, &c)?.is_some();
    let (solana_recovery_intents, solana_recovery_broadcasts) =
        solana_projection::counts(conn, c.schema)?;
    Ok(RecoveryStatus {
        schema: c.schema,
        projection_pending,
        deployment: c.deployment,
        epoch: c.epoch,
        checkpoint: c.checkpoint,
        namespace: c.namespace,
        halted: c.halted,
        halt_reason: c.reason,
        admissions: to_u64(admissions)?,
        attempts: to_u64(attempts)?,
        terminal: to_u64(terminal)?,
        quarantined: to_u64(quarantined)?,
        solana_recovery_intents,
        solana_recovery_broadcasts,
    })
}
/// Canonical keys prevent textual aliases from evading wallet+nonce uniqueness.
fn validate_replay_key(kind: &str, key: &str) -> Result<()> {
    if key.is_empty() || key.len() > 2048 {
        return Err(RecoveryError::Invalid("invalid replay key"));
    }
    if matches!(kind, "eoa" | "eoa_noop") {
        let fields: Vec<_> = key.split(':').collect();
        if fields.len() != 4 || fields[0] != "evm" {
            return Err(RecoveryError::Invalid(
                "EOA replay key must be evm:chain:lowercase-address:nonce",
            ));
        }
        let chain = fields[1]
            .parse::<u64>()
            .map_err(|_| RecoveryError::Invalid("invalid replay chain"))?;
        let nonce = fields[3]
            .parse::<u64>()
            .map_err(|_| RecoveryError::Invalid("invalid replay nonce"))?;
        let address = fields[2];
        if fields[1] != chain.to_string()
            || fields[3] != nonce.to_string()
            || address.len() != 42
            || !address.starts_with("0x")
            || !address[2..]
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(RecoveryError::Invalid("EOA replay key is not canonical"));
        }
    } else if !key.starts_with(&format!("{kind}:")) {
        return Err(RecoveryError::Invalid("replay key kind mismatch"));
    }
    Ok(())
}

#[cfg(test)]
#[path = "recovery/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "recovery/benchmark.rs"]
mod benchmark;

#[path = "recovery/export.rs"]
mod export;

#[cfg(test)]
#[path = "recovery/history_index_tests.rs"]
mod history_index_tests;

#[cfg(test)]
mod cancellation_tests;

#[cfg(test)]
#[path = "recovery/projection_tests.rs"]
mod projection_tests;
