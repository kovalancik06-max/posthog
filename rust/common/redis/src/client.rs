use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use async_trait::async_trait;
use redis::aio::{ConnectionLike, MultiplexedConnection};
use redis::{AsyncCommands, Cmd, RedisError, RedisFuture, RedisResult, Value};
use tracing::{info, warn};

use crate::pipeline::{PipelineCommand, PipelineResult};
use crate::{Client, CompressionConfig, CustomRedisError, RedisValueFormat};

// Error messages for consistent handling of RawBytes format
const ERR_RAWBYTES_GET: &str = "Use get_raw_bytes() for RawBytes format";
const ERR_RAWBYTES_SET: &str =
    "RawBytes format not supported in set_with_format, use set_raw_bytes instead";

#[derive(Clone)]
pub struct RedisClient<C = HealableConnection> {
    connection: C,
    compression: CompressionConfig,
    format: RedisValueFormat,
}

/// Connection-level hook behind [`Client::heal`]. `HealableConnection`
/// rebuilds on demand; connections that heal themselves (or have nothing to
/// heal) use a no-op.
pub trait HealHook {
    fn heal(&self) -> impl std::future::Future<Output = ()> + Send;
}

/// The default connection: a `MultiplexedConnection` plus an explicit,
/// caller-driven rebuild behind [`Client::heal`].
#[derive(Clone)]
pub struct HealableConnection {
    /// Shared across clones so a `heal()` on any handle repairs all of them.
    /// `MultiplexedConnection` does not reconnect after its TCP connection
    /// dies; `heal()` swaps in a rebuilt one.
    connection: Arc<ArcSwap<MultiplexedConnection>>,
    /// Connection info retained so `heal()` can rebuild.
    client: redis::Client,
    response_timeout: Option<Duration>,
    connection_timeout: Option<Duration>,
    /// Serializes heal attempts and carries the last-attempt time for the
    /// cooldown, so an error burst cannot stampede reconnects.
    heal_state: Arc<tokio::sync::Mutex<Instant>>,
}

/// Minimum time between reconnect attempts (see `RedisClient::heal_connection`).
const HEAL_COOLDOWN: Duration = Duration::from_secs(5);

impl ConnectionLike for HealableConnection {
    fn req_packed_command<'a>(&'a mut self, cmd: &'a Cmd) -> RedisFuture<'a, Value> {
        Box::pin(async move { self.conn().req_packed_command(cmd).await })
    }

    fn req_packed_commands<'a>(
        &'a mut self,
        cmd: &'a redis::Pipeline,
        offset: usize,
        count: usize,
    ) -> RedisFuture<'a, Vec<Value>> {
        Box::pin(async move { self.conn().req_packed_commands(cmd, offset, count).await })
    }

    fn get_db(&self) -> i64 {
        self.client.get_connection_info().redis.db
    }
}

impl HealHook for HealableConnection {
    async fn heal(&self) {
        self.heal_connection().await;
    }
}

impl HealableConnection {
    /// Current connection handle. Cheap: one atomic load plus a
    /// `MultiplexedConnection` clone (an mpsc sender clone).
    fn conn(&self) -> MultiplexedConnection {
        self.connection.load().as_ref().clone()
    }

    /// Rebuild the underlying connection after it has died.
    ///
    /// `MultiplexedConnection` never reconnects on its own: once its TCP
    /// connection drops (Redis failover, node replacement), every command
    /// errors forever. Callers that detect an unrecoverable error
    /// (`CustomRedisError::is_unrecoverable_error`) call this to swap in a
    /// fresh connection; all clones of this client share the swap. Attempts
    /// are serialized and rate-limited by `HEAL_COOLDOWN`, and a failed
    /// attempt just waits for the next caller -- the client keeps failing
    /// open in the meantime, exactly as it would without healing.
    pub async fn heal_connection(&self) {
        let mut last_attempt = self.heal_state.lock().await;
        if last_attempt.elapsed() < HEAL_COOLDOWN {
            return;
        }
        *last_attempt = Instant::now();

        let mut config = redis::AsyncConnectionConfig::new();
        if let Some(timeout) = self.response_timeout {
            config = config.set_response_timeout(timeout);
        }
        if let Some(timeout) = self.connection_timeout {
            config = config.set_connection_timeout(timeout);
        }

        match self
            .client
            .get_multiplexed_async_connection_with_config(&config)
            .await
        {
            Ok(connection) => {
                self.connection.store(Arc::new(connection));
                info!("Redis connection healed after unrecoverable error");
            }
            Err(e) => {
                warn!(error = %e, "Redis heal attempt failed; will retry after cooldown");
            }
        }
    }
}

impl HealHook for SelfHealingConnection {
    async fn heal(&self) {}
}

/// `RedisClient` backed by [`SelfHealingConnection`], which re-establishes its
/// connection after it breaks — e.g. an ElastiCache failover or node
/// replacement. The default `MultiplexedConnection` never reconnects: once its
/// TCP session dies, every command fails with "broken pipe" until the process
/// restarts. Commands issued while the connection is down still fail, so
/// fail-open callers behave the same as with the default client during an
/// outage — they just recover afterwards.
pub type SelfHealingRedisClient = RedisClient<SelfHealingConnection>;

/// A `ConnectionLike` that lazily redials its `MultiplexedConnection` after a
/// connection-level failure. Each command clones the current connection; a
/// hard failure (dropped/IO/READONLY) clears the shared slot immediately,
/// response timeouts clear it only after several in a row, and a later
/// command dials a fresh connection (bounded by the configured connection
/// timeout). Redials are single-flight: while one caller dials, concurrent
/// commands fail fast instead of stampeding Redis with connection attempts.
/// Each installed connection carries a generation, so a straggling error from
/// a dead connection cannot evict a newer healthy one. Same drop-and-rebuild
/// approach as `common_limiters::custom_key_source`, packaged as a connection
/// so the whole `Client` surface gets it.
#[derive(Clone)]
pub struct SelfHealingConnection {
    client: redis::Client,
    config: redis::AsyncConnectionConfig,
    db: i64,
    slot: Arc<Mutex<DialSlot<MultiplexedConnection>>>,
}

/// How a failed command affects the shared connection slot.
#[derive(Debug, PartialEq)]
enum FailureClass {
    /// The connection is dead or pointing at the wrong node: redial now.
    /// ReadOnly counts because after a failover the old primary can stay
    /// alive as a replica, and only a redial (re-resolving the primary
    /// endpoint) heals the writes.
    Hard,
    /// A response timeout is ambiguous: it can mean a half-dead socket (e.g.
    /// a proxied connection whose backend vanished, which never surfaces as
    /// a drop) or just a slow-but-healthy Redis. Redialing on every timeout
    /// would churn connections exactly when Redis is under load, so only
    /// repeated timeouts trigger a redial.
    Timeout,
    /// Application-level error: the connection proved it works.
    None,
}

fn classify_failure(e: &RedisError) -> FailureClass {
    // Timeouts first: a response timeout surfaces as an IO error (TimedOut),
    // so the Hard IO check below would otherwise swallow it.
    if e.is_timeout() {
        return FailureClass::Timeout;
    }
    if e.is_connection_dropped() || e.is_io_error() || e.kind() == redis::ErrorKind::ReadOnly {
        return FailureClass::Hard;
    }
    FailureClass::None
}

/// Server errors cross the `ConnectionLike` boundary as `Ok(Value::ServerError)`
/// — `query_async` extracts them into `Err` only above this layer — so a
/// demoted-primary's READONLY reply must be detected in the raw value.
fn value_has_readonly_error(value: &Value) -> bool {
    match value {
        Value::ServerError(err) => err.code() == "READONLY",
        Value::Array(items) | Value::Set(items) => items.iter().any(value_has_readonly_error),
        Value::Map(pairs) => pairs
            .iter()
            .any(|(k, v)| value_has_readonly_error(k) || value_has_readonly_error(v)),
        Value::Attribute { data, attributes } => {
            value_has_readonly_error(data)
                || attributes
                    .iter()
                    .any(|(k, v)| value_has_readonly_error(k) || value_has_readonly_error(v))
        }
        _ => false,
    }
}

/// How long commands fail fast after a failed dial or a cleared connection.
/// Bounds redial frequency to one per window per process during any sustained
/// failure loop: connect refused, a demoted node rejecting writes with
/// READONLY, or a timeout streak.
const DIAL_COOLDOWN: Duration = Duration::from_secs(1);

/// How many consecutive response timeouts (with no success in between) it
/// takes to treat the connection as dead. A half-dead socket recovers this
/// many response timeouts later; an isolated timeout on a slow Redis keeps
/// the connection.
const TIMEOUT_INVALIDATE_THRESHOLD: u32 = 3;

/// Connection slot state shared by all clones of a [`SelfHealingConnection`].
/// Kept generic and lock-free so the single-flight, generation, cooldown, and
/// timeout-threshold rules are unit-testable without a Redis.
struct DialSlot<C> {
    conn: Option<C>,
    generation: u64,
    dialing: bool,
    retry_after: Option<std::time::Instant>,
    consecutive_timeouts: u32,
    /// When the last counted timeout was observed. Commands that started
    /// before this instant belong to the same timeout wave and don't extend
    /// the streak.
    last_timeout_at: Option<std::time::Instant>,
}

enum Acquire<C> {
    /// A connection is installed: use it, remember its generation.
    Ready(C, u64),
    /// Slot is empty and this caller won the right to dial.
    Dial,
    /// Slot is empty and another caller is dialing, or the last dial failed
    /// within the cooldown window: fail fast.
    Busy,
}

impl<C: Clone> DialSlot<C> {
    fn new(conn: C) -> Self {
        DialSlot {
            conn: Some(conn),
            generation: 0,
            dialing: false,
            retry_after: None,
            consecutive_timeouts: 0,
            last_timeout_at: None,
        }
    }

    fn acquire(&mut self, now: std::time::Instant) -> Acquire<C> {
        if let Some(conn) = self.conn.clone() {
            return Acquire::Ready(conn, self.generation);
        }
        if self.dialing {
            return Acquire::Busy;
        }
        if self.retry_after.is_some_and(|t| now < t) {
            return Acquire::Busy;
        }
        self.dialing = true;
        Acquire::Dial
    }

    fn install(&mut self, conn: C) -> u64 {
        self.conn = Some(conn);
        self.generation += 1;
        self.retry_after = None;
        self.consecutive_timeouts = 0;
        self.last_timeout_at = None;
        self.generation
    }

    fn dial_failed(&mut self, now: std::time::Instant, cooldown: Duration) {
        self.retry_after = Some(now + cooldown);
    }

    /// Clear the slot, but only if the failing connection is still the
    /// installed one — a straggling error from an old generation must not
    /// evict a newer healthy connection. Clearing also arms the dial
    /// cooldown: a demoted-but-live node accepts dials and then rejects
    /// writes with READONLY, so without this the connect → fail → redial
    /// loop runs at connection-setup speed until failover DNS settles.
    fn invalidate(&mut self, generation: u64, now: std::time::Instant, cooldown: Duration) {
        if self.generation == generation && self.conn.is_some() {
            self.conn = None;
            self.consecutive_timeouts = 0;
            self.last_timeout_at = None;
            self.retry_after = Some(now + cooldown);
        }
    }

    /// A command on `generation` completed (any reply, including application
    /// errors): the connection works, reset the timeout streak.
    fn note_success(&mut self, generation: u64) {
        if self.generation == generation {
            self.consecutive_timeouts = 0;
            self.last_timeout_at = None;
        }
    }

    /// A command on `generation` timed out; invalidate only once
    /// [`TIMEOUT_INVALIDATE_THRESHOLD`] timeouts land in a row. A timeout
    /// extends the streak only when its command started after the previously
    /// counted timeout: cymbal fans out hundreds of concurrent commands, so
    /// one latency spike times out a whole wave at once, and that wave is one
    /// data point about the connection, not a streak.
    fn note_timeout(
        &mut self,
        generation: u64,
        started_at: std::time::Instant,
        now: std::time::Instant,
        cooldown: Duration,
    ) {
        if self.generation != generation || self.conn.is_none() {
            return;
        }
        if self.last_timeout_at.is_some_and(|last| started_at <= last) {
            return;
        }
        self.last_timeout_at = Some(now);
        self.consecutive_timeouts += 1;
        if self.consecutive_timeouts >= TIMEOUT_INVALIDATE_THRESHOLD {
            self.invalidate(generation, now, cooldown);
        }
    }
}

/// Clears `dialing` when the dial attempt completes, errors, or is cancelled
/// (the caller's future can be dropped at the connect await point).
struct DialGuard<'a>(&'a Mutex<DialSlot<MultiplexedConnection>>);

impl Drop for DialGuard<'_> {
    fn drop(&mut self) {
        self.0.lock().unwrap().dialing = false;
    }
}

impl SelfHealingConnection {
    async fn current(&self) -> RedisResult<(MultiplexedConnection, u64)> {
        match self.slot.lock().unwrap().acquire(std::time::Instant::now()) {
            Acquire::Ready(conn, generation) => return Ok((conn, generation)),
            Acquire::Busy => {
                return Err(RedisError::from((
                    redis::ErrorKind::IoError,
                    "redis reconnect in progress or cooling down",
                )))
            }
            Acquire::Dial => {}
        }

        let _guard = DialGuard(&self.slot);
        match self
            .client
            .get_multiplexed_async_connection_with_config(&self.config)
            .await
        {
            Ok(conn) => {
                let generation = self.slot.lock().unwrap().install(conn.clone());
                Ok((conn, generation))
            }
            Err(e) => {
                self.slot
                    .lock()
                    .unwrap()
                    .dial_failed(std::time::Instant::now(), DIAL_COOLDOWN);
                Err(e)
            }
        }
    }

    async fn run<T, F, Fut>(&self, call: F, has_role_error: fn(&T) -> bool) -> RedisResult<T>
    where
        F: FnOnce(MultiplexedConnection) -> Fut,
        Fut: std::future::Future<Output = RedisResult<T>>,
    {
        let (conn, generation) = self.current().await?;
        let started_at = std::time::Instant::now();
        let result = call(conn).await;
        let now = std::time::Instant::now();
        let mut slot = self.slot.lock().unwrap();
        match &result {
            Err(e) => match classify_failure(e) {
                FailureClass::Hard => slot.invalidate(generation, now, DIAL_COOLDOWN),
                FailureClass::Timeout => {
                    slot.note_timeout(generation, started_at, now, DIAL_COOLDOWN)
                }
                FailureClass::None => slot.note_success(generation),
            },
            Ok(value) if has_role_error(value) => slot.invalidate(generation, now, DIAL_COOLDOWN),
            Ok(_) => slot.note_success(generation),
        }
        drop(slot);
        result
    }
}

impl ConnectionLike for SelfHealingConnection {
    fn req_packed_command<'a>(&'a mut self, cmd: &'a Cmd) -> RedisFuture<'a, Value> {
        Box::pin(self.run(
            move |mut conn| async move { conn.req_packed_command(cmd).await },
            value_has_readonly_error,
        ))
    }

    fn req_packed_commands<'a>(
        &'a mut self,
        cmd: &'a redis::Pipeline,
        offset: usize,
        count: usize,
    ) -> RedisFuture<'a, Vec<Value>> {
        Box::pin(self.run(
            move |mut conn| async move { conn.req_packed_commands(cmd, offset, count).await },
            |values| values.iter().any(value_has_readonly_error),
        ))
    }

    fn get_db(&self) -> i64 {
        self.db
    }
}

fn validate_timeout(timeout: Option<Duration>, what: &str) -> Result<(), CustomRedisError> {
    if timeout == Some(Duration::ZERO) {
        return Err(CustomRedisError::InvalidConfiguration(format!(
            "Redis {what} timeout cannot be Duration::ZERO - use None for no timeout"
        )));
    }
    Ok(())
}

impl SelfHealingRedisClient {
    /// Create a self-healing client. Arguments match
    /// `RedisClient::with_config`, and like it, this fails fast if Redis is
    /// unreachable at startup. See the `SelfHealingRedisClient` docs for when
    /// to use this. Named distinctly because `RedisClient::with_config` call
    /// sites leave the connection type to inference, and a same-named
    /// constructor here would make them ambiguous.
    pub async fn with_config_self_healing(
        addr: String,
        compression: CompressionConfig,
        format: RedisValueFormat,
        response_timeout: Option<Duration>,
        connection_timeout: Option<Duration>,
    ) -> Result<SelfHealingRedisClient, CustomRedisError> {
        let client = redis::Client::open(addr)?;

        validate_timeout(response_timeout, "response")?;
        validate_timeout(connection_timeout, "connection")?;

        let mut config = redis::AsyncConnectionConfig::new();
        if let Some(timeout) = response_timeout {
            config = config.set_response_timeout(timeout);
        }
        if let Some(timeout) = connection_timeout {
            config = config.set_connection_timeout(timeout);
        }

        let initial = client
            .get_multiplexed_async_connection_with_config(&config)
            .await?;
        let db = client.get_connection_info().redis.db;

        let connection = SelfHealingConnection {
            client,
            config,
            db,
            slot: Arc::new(Mutex::new(DialSlot::new(initial))),
        };

        Ok(RedisClient {
            connection,
            compression,
            format,
        })
    }
}

impl RedisClient {
    /// Delegate kept for callers that hold a concrete client rather than
    /// `dyn Client`; see [`HealableConnection::heal_connection`].
    pub async fn heal_connection(&self) {
        self.connection.heal_connection().await;
    }

    /// Create a new RedisClient with default settings
    ///
    /// Defaults:
    /// - Format: Pickle (Django-compatible)
    /// - Compression: Disabled
    /// - Timeouts: None (blocks indefinitely)
    ///
    /// For timeout configuration, use `with_config()` and specify `response_timeout` and `connection_timeout`.
    pub async fn new(addr: String) -> Result<RedisClient, CustomRedisError> {
        Self::with_config(
            addr,
            CompressionConfig::disabled(),
            RedisValueFormat::default(),
            None, // No response timeout
            None, // No connection timeout
        )
        .await
    }

    /// Create a new RedisClient with full configuration control
    ///
    /// # Arguments
    /// * `addr` - Redis connection string
    /// * `compression` - Compression configuration (see CompressionConfig)
    /// * `format` - Serialization format for values (see RedisValueFormat)
    /// * `response_timeout` - Optional timeout for Redis command responses. `None` means no timeout (blocks indefinitely).
    /// * `connection_timeout` - Optional timeout for establishing connections. `None` means no timeout (blocks indefinitely).
    ///
    /// # Errors
    /// Returns `CustomRedisError::InvalidConfiguration` if `Some(Duration::ZERO)` is passed - use `None` for no timeout instead.
    ///
    /// # Examples
    /// ```no_run
    /// use common_redis::{RedisClient, CompressionConfig, RedisValueFormat};
    /// use std::time::Duration;
    ///
    /// # async fn example() {
    /// // With timeouts (100ms response, 5000ms connection)
    /// let client = RedisClient::with_config(
    ///     "redis://localhost:6379".to_string(),
    ///     CompressionConfig::disabled(),
    ///     RedisValueFormat::default(),
    ///     Some(Duration::from_millis(100)),
    ///     Some(Duration::from_millis(5000)),
    /// ).await.unwrap();
    ///
    /// // No timeouts (blocks indefinitely)
    /// let client = RedisClient::with_config(
    ///     "redis://localhost:6379".to_string(),
    ///     CompressionConfig::disabled(),
    ///     RedisValueFormat::default(),
    ///     None,
    ///     None,
    /// ).await.unwrap();
    ///
    /// // Custom compression with timeouts
    /// let client = RedisClient::with_config(
    ///     "redis://localhost:6379".to_string(),
    ///     CompressionConfig::new(true, 1024, 3),
    ///     RedisValueFormat::default(),
    ///     Some(Duration::from_millis(100)),
    ///     Some(Duration::from_millis(5000)),
    /// ).await.unwrap();
    ///
    /// // Custom format with no timeouts
    /// let client = RedisClient::with_config(
    ///     "redis://localhost:6379".to_string(),
    ///     CompressionConfig::default(),
    ///     RedisValueFormat::Utf8,
    ///     None,
    ///     None,
    /// ).await.unwrap();
    ///
    /// // Full custom configuration with timeouts
    /// let client = RedisClient::with_config(
    ///     "redis://localhost:6379".to_string(),
    ///     CompressionConfig::new(true, 1024, 3),
    ///     RedisValueFormat::Utf8,
    ///     Some(Duration::from_millis(100)),
    ///     Some(Duration::from_millis(5000)),
    /// ).await.unwrap();
    /// # }
    /// ```
    pub async fn with_config(
        addr: String,
        compression: CompressionConfig,
        format: RedisValueFormat,
        response_timeout: Option<Duration>,
        connection_timeout: Option<Duration>,
    ) -> Result<RedisClient, CustomRedisError> {
        let client = redis::Client::open(addr)?;

        // Validate that Duration::ZERO is not passed - use None instead
        if let Some(timeout) = response_timeout {
            if timeout.is_zero() {
                return Err(CustomRedisError::InvalidConfiguration(
                    "Redis response timeout cannot be Duration::ZERO - use None for no timeout"
                        .to_string(),
                ));
            }
        }
        if let Some(timeout) = connection_timeout {
            if timeout.is_zero() {
                return Err(CustomRedisError::InvalidConfiguration(
                    "Redis connection timeout cannot be Duration::ZERO - use None for no timeout"
                        .to_string(),
                ));
            }
        }

        // Use Redis native timeout configuration
        // None means no timeout (blocks indefinitely)
        let mut config = redis::AsyncConnectionConfig::new();

        if let Some(timeout) = response_timeout {
            config = config.set_response_timeout(timeout);
        }

        if let Some(timeout) = connection_timeout {
            config = config.set_connection_timeout(timeout);
        }

        let connection = client
            .get_multiplexed_async_connection_with_config(&config)
            .await?;

        Ok(RedisClient {
            connection: HealableConnection {
                connection: Arc::new(ArcSwap::from_pointee(connection)),
                client,
                response_timeout,
                connection_timeout,
                heal_state: Arc::new(tokio::sync::Mutex::new(Instant::now() - HEAL_COOLDOWN)),
            },
            compression,
            format,
        })
    }
}

/// Attempt to decompress data, falling back to original if not compressed
///
/// Mimics Django's ZstdCompressor.decompress() behavior:
/// - Try to decompress with zstd
/// - If decompression fails, return original data unchanged
/// - This allows graceful handling of both compressed and uncompressed data
///
/// Logs a warning if decompression fails and data starts with zstd magic bytes,
/// which indicates potential corruption rather than uncompressed data.
pub(crate) fn try_decompress(data: Vec<u8>) -> Vec<u8> {
    match zstd::decode_all(&data[..]) {
        Ok(decompressed) => decompressed,
        Err(e) => {
            // Check if data starts with zstd magic bytes (0x28, 0xB5, 0x2F, 0xFD)
            // If so, this is likely corruption rather than uncompressed data
            if data.len() >= 4 && data[0..4] == [0x28, 0xB5, 0x2F, 0xFD] {
                warn!(
                    error = %e,
                    data_len = data.len(),
                    "Failed to decompress data with zstd magic bytes - possible corruption"
                );
            }
            data
        }
    }
}

/// Compress data if it exceeds the configured threshold
///
/// Mimics Django's ZstdCompressor.compress() behavior:
/// - Only compress if enabled and data size > threshold
/// - Uses configured compression level (default 0 to match Django)
/// - Returns error if compression fails
pub(crate) fn maybe_compress(
    data: Vec<u8>,
    config: &CompressionConfig,
) -> Result<Vec<u8>, CustomRedisError> {
    if config.enabled && data.len() > config.threshold {
        zstd::encode_all(&data[..], config.level).map_err(|e| e.into())
    } else {
        Ok(data)
    }
}

impl<C: ConnectionLike + Clone + Send + Sync> RedisClient<C> {
    /// Serialize a string value according to the format and apply compression if configured
    ///
    /// This helper consolidates the common pattern of:
    /// 1. Serializing a string value based on the format (Pickle, Utf8, or error for RawBytes)
    /// 2. Applying compression if enabled and above threshold
    ///
    /// Returns an error if RawBytes format is used (should use set_raw_bytes instead)
    fn serialize_and_compress(
        &self,
        value: String,
        format: RedisValueFormat,
    ) -> Result<Vec<u8>, CustomRedisError> {
        let bytes = match format {
            RedisValueFormat::Pickle => serde_pickle::to_vec(&value, Default::default())?,
            RedisValueFormat::Utf8 => value.into_bytes(),
            RedisValueFormat::RawBytes => {
                return Err(CustomRedisError::ParseError(ERR_RAWBYTES_SET.to_string()))
            }
        };

        maybe_compress(bytes, &self.compression)
    }

    /// Evaluate a Lua script (EVALSHA with EVAL fallback) and decode the reply
    /// as a list of integers. Used by the error-tracking rate limiter, whose
    /// fused script returns `{ issue_admitted, team_admitted }`. Bypasses this
    /// client's value (de)serialization and compression — the script operates
    /// on raw Redis types directly.
    pub async fn eval_int_vec(
        &self,
        script: &str,
        keys: Vec<String>,
        args: Vec<String>,
    ) -> Result<Vec<i64>, CustomRedisError> {
        let script = redis::Script::new(script);
        let mut invocation = script.prepare_invoke();
        for key in keys {
            invocation.key(key);
        }
        for arg in args {
            invocation.arg(arg);
        }
        let mut conn = self.connection.clone();
        let result: Vec<i64> = invocation.invoke_async(&mut conn).await?;
        Ok(result)
    }
}

#[async_trait]
impl<C: ConnectionLike + Clone + Send + Sync + HealHook> Client for RedisClient<C> {
    async fn heal(&self) {
        self.connection.heal().await;
    }

    async fn zrangebyscore(
        &self,
        k: String,
        min: String,
        max: String,
    ) -> Result<Vec<String>, CustomRedisError> {
        let mut conn = self.connection.clone();
        let results = conn.zrangebyscore(k, min, max).await?;
        Ok(results)
    }

    async fn zadd(&self, k: String, member: String, score: i64) -> Result<(), CustomRedisError> {
        let mut conn = self.connection.clone();
        conn.zadd::<_, _, _, ()>(k, member, score).await?;
        Ok(())
    }

    async fn hincrby(&self, k: String, v: String, count: i64) -> Result<(), CustomRedisError> {
        let mut conn = self.connection.clone();
        conn.hincr::<_, _, _, ()>(k, v, count).await?;
        Ok(())
    }

    async fn get(&self, k: String) -> Result<String, CustomRedisError> {
        self.get_with_format(k, self.format).await
    }

    async fn get_with_format(
        &self,
        k: String,
        format: RedisValueFormat,
    ) -> Result<String, CustomRedisError> {
        let mut conn = self.connection.clone();
        let raw_bytes: Vec<u8> = conn.get(k).await?;

        // return NotFound error when empty
        if raw_bytes.is_empty() {
            return Err(CustomRedisError::NotFound);
        }

        // Always attempt decompression - handles both compressed and uncompressed data gracefully
        // This ensures clients can read data regardless of compression settings used when writing
        let decompressed = try_decompress(raw_bytes);

        match format {
            RedisValueFormat::Pickle => {
                let string_response: String =
                    serde_pickle::from_slice(&decompressed, Default::default())?;
                Ok(string_response)
            }
            RedisValueFormat::Utf8 => {
                let string_response = String::from_utf8(decompressed)?;
                Ok(string_response)
            }
            RedisValueFormat::RawBytes => {
                Err(CustomRedisError::ParseError(ERR_RAWBYTES_GET.to_string()))
            }
        }
    }

    async fn get_raw_bytes(&self, k: String) -> Result<Vec<u8>, CustomRedisError> {
        let mut conn = self.connection.clone();
        let raw_bytes: Vec<u8> = conn.get(k).await?;

        // return NotFound error when empty
        if raw_bytes.is_empty() {
            return Err(CustomRedisError::NotFound);
        }

        // Always attempt decompression - handles both compressed and uncompressed data gracefully
        // This ensures clients can read data regardless of compression settings used when writing
        Ok(try_decompress(raw_bytes))
    }

    async fn set_bytes(
        &self,
        k: String,
        v: Vec<u8>,
        ttl_seconds: Option<u64>,
    ) -> Result<(), CustomRedisError> {
        let mut conn = self.connection.clone();
        match ttl_seconds {
            Some(ttl) => conn.set_ex::<_, _, ()>(k, v, ttl).await?,
            None => conn.set::<_, _, ()>(k, v).await?,
        }
        Ok(())
    }

    async fn set(&self, k: String, v: String) -> Result<(), CustomRedisError> {
        self.set_with_format(k, v, self.format).await
    }

    async fn set_with_format(
        &self,
        k: String,
        v: String,
        format: RedisValueFormat,
    ) -> Result<(), CustomRedisError> {
        let final_bytes = self.serialize_and_compress(v, format)?;

        let mut conn = self.connection.clone();
        conn.set::<_, _, ()>(k, final_bytes).await?;
        Ok(())
    }

    async fn setex(&self, k: String, v: String, seconds: u64) -> Result<(), CustomRedisError> {
        self.setex_with_format(k, v, seconds, self.format).await
    }

    async fn setex_with_format(
        &self,
        k: String,
        v: String,
        seconds: u64,
        format: RedisValueFormat,
    ) -> Result<(), CustomRedisError> {
        let final_bytes = self.serialize_and_compress(v, format)?;

        let mut conn = self.connection.clone();
        conn.set_ex::<_, _, ()>(k, final_bytes, seconds).await?;
        Ok(())
    }

    async fn set_nx_ex(
        &self,
        k: String,
        v: String,
        seconds: u64,
    ) -> Result<bool, CustomRedisError> {
        self.set_nx_ex_with_format(k, v, seconds, self.format).await
    }

    async fn set_nx_ex_with_format(
        &self,
        k: String,
        v: String,
        seconds: u64,
        format: RedisValueFormat,
    ) -> Result<bool, CustomRedisError> {
        let final_bytes = self.serialize_and_compress(v, format)?;

        let mut conn = self.connection.clone();
        let seconds_usize = seconds as usize;

        // Use SET with both NX and EX options
        let result: Result<Option<String>, RedisError> = redis::cmd("SET")
            .arg(&k)
            .arg(&final_bytes)
            .arg("EX")
            .arg(seconds_usize)
            .arg("NX")
            .query_async(&mut conn)
            .await;

        match result {
            Ok(Some(_)) => Ok(true), // Key was set successfully
            Ok(None) => Ok(false),   // Key already existed
            Err(e) => Err(e.into()),
        }
    }

    async fn batch_incr_by_expire_nx(
        &self,
        items: Vec<(String, i64)>,
        ttl_seconds: usize,
    ) -> Result<(), CustomRedisError> {
        let mut pipe = redis::pipe();
        for (k, by) in items {
            pipe.cmd("INCRBY").arg(&k).arg(by).ignore();
            pipe.cmd("EXPIRE")
                .arg(&k)
                .arg(ttl_seconds)
                .arg("NX")
                .ignore();
        }

        let mut conn = self.connection.clone();
        pipe.query_async::<()>(&mut conn).await?;
        Ok(())
    }

    async fn batch_incr_by_expire(
        &self,
        items: Vec<(String, i64)>,
        ttl_seconds: usize,
    ) -> Result<(), CustomRedisError> {
        let mut pipe = redis::pipe();
        for (k, by) in items {
            pipe.cmd("INCRBY").arg(&k).arg(by).ignore();
            pipe.cmd("EXPIRE").arg(&k).arg(ttl_seconds).ignore();
        }

        let mut conn = self.connection.clone();
        pipe.query_async::<()>(&mut conn).await?;
        Ok(())
    }

    async fn del(&self, k: String) -> Result<(), CustomRedisError> {
        let mut conn = self.connection.clone();
        conn.del::<_, ()>(k).await?;
        Ok(())
    }

    async fn hget(&self, k: String, field: String) -> Result<String, CustomRedisError> {
        let mut conn = self.connection.clone();
        let result: Option<String> = conn.hget(k, field).await?;

        match result {
            Some(value) => Ok(value),
            None => Err(CustomRedisError::NotFound),
        }
    }

    async fn scard(&self, k: String) -> Result<u64, CustomRedisError> {
        let mut conn = self.connection.clone();
        let result = conn.scard(k).await?;
        Ok(result)
    }

    async fn mget(&self, keys: Vec<String>) -> Result<Vec<Option<Vec<u8>>>, CustomRedisError> {
        if keys.is_empty() {
            return Ok(vec![]);
        }
        let mut conn = self.connection.clone();
        let results: Vec<Option<Vec<u8>>> = conn.mget(&keys).await?;
        Ok(results)
    }

    async fn scard_multiple(&self, keys: Vec<String>) -> Result<Vec<u64>, CustomRedisError> {
        if keys.is_empty() {
            return Ok(vec![]);
        }
        let mut pipe = redis::pipe();
        for k in &keys {
            pipe.scard(k);
        }
        let mut conn = self.connection.clone();
        let results: Vec<u64> = pipe.query_async(&mut conn).await?;
        Ok(results)
    }

    async fn batch_sadd_expire(
        &self,
        items: Vec<(String, String)>,
        ttl_seconds: usize,
    ) -> Result<(), CustomRedisError> {
        if items.is_empty() {
            return Ok(());
        }
        let mut pipe = redis::pipe();
        for (k, member) in items {
            pipe.sadd(&k, &member).ignore();
            pipe.cmd("EXPIRE")
                .arg(&k)
                .arg(ttl_seconds)
                .arg("NX")
                .ignore();
        }
        let mut conn = self.connection.clone();
        pipe.query_async::<()>(&mut conn).await?;
        Ok(())
    }

    async fn batch_set_nx_ex(
        &self,
        items: Vec<(String, String, usize)>,
    ) -> Result<Vec<bool>, CustomRedisError> {
        if items.is_empty() {
            return Ok(vec![]);
        }
        let mut pipe = redis::pipe();
        for (k, v, ttl) in &items {
            pipe.cmd("SET").arg(k).arg(v).arg("NX").arg("EX").arg(ttl);
        }
        let mut conn = self.connection.clone();
        let results: Vec<Option<String>> = pipe.query_async(&mut conn).await?;
        Ok(results.into_iter().map(|r| r.is_some()).collect())
    }

    async fn batch_del(&self, keys: Vec<String>) -> Result<(), CustomRedisError> {
        if keys.is_empty() {
            return Ok(());
        }
        let mut conn = self.connection.clone();
        redis::cmd("DEL")
            .arg(&keys)
            .query_async::<()>(&mut conn)
            .await?;
        Ok(())
    }

    async fn execute_pipeline(
        &self,
        commands: Vec<PipelineCommand>,
    ) -> Result<Vec<Result<PipelineResult, CustomRedisError>>, CustomRedisError> {
        let mut pipe = redis::pipe();
        // Wrap the batch in MULTI/EXEC so partial commits are impossible.
        // Without this, a connection drop after some commands have been
        // acknowledged returns `Err` here while leaving those commands
        // committed in Redis — which breaks any caller that retries on `Err`
        // with non-idempotent commands (e.g. HINCRBY in the billing
        // aggregator: a retry would double-increment the surviving writes).
        pipe.atomic();

        // Track commands for result processing
        let mut metas: Vec<PipelineCommand> = Vec::with_capacity(commands.len());

        // Build the pipeline
        for cmd in commands {
            match &cmd {
                PipelineCommand::Get { key, .. } | PipelineCommand::GetRawBytes { key } => {
                    pipe.cmd("GET").arg(key);
                }
                PipelineCommand::Set { key, value, format } => {
                    let bytes = self.serialize_and_compress(value.clone(), *format)?;
                    pipe.cmd("SET").arg(key).arg(&bytes);
                }
                PipelineCommand::SetEx {
                    key,
                    value,
                    seconds,
                    format,
                } => {
                    let bytes = self.serialize_and_compress(value.clone(), *format)?;
                    pipe.cmd("SETEX").arg(key).arg(*seconds).arg(&bytes);
                }
                PipelineCommand::SetNxEx {
                    key,
                    value,
                    seconds,
                    format,
                } => {
                    let bytes = self.serialize_and_compress(value.clone(), *format)?;
                    pipe.cmd("SET")
                        .arg(key)
                        .arg(&bytes)
                        .arg("EX")
                        .arg(*seconds)
                        .arg("NX");
                }
                PipelineCommand::Del { key } => {
                    pipe.cmd("DEL").arg(key);
                }
                PipelineCommand::HGet { key, field } => {
                    pipe.cmd("HGET").arg(key).arg(field);
                }
                PipelineCommand::HIncrBy { key, field, count } => {
                    pipe.cmd("HINCRBY").arg(key).arg(field).arg(*count);
                }
                PipelineCommand::Scard { key } => {
                    pipe.cmd("SCARD").arg(key);
                }
                PipelineCommand::SAdd { key, member } => {
                    pipe.cmd("SADD").arg(key).arg(member);
                }
                PipelineCommand::Expire { key, seconds } => {
                    pipe.cmd("EXPIRE").arg(key).arg(*seconds);
                }
                PipelineCommand::ZRangeByScore { key, min, max } => {
                    pipe.cmd("ZRANGEBYSCORE").arg(key).arg(min).arg(max);
                }
            }
            metas.push(cmd);
        }

        // Execute the pipeline
        let mut conn = self.connection.clone();
        let raw_results: Vec<redis::Value> = pipe.query_async(&mut conn).await?;

        // Process results
        let mut results = Vec::with_capacity(raw_results.len());
        for (i, raw) in raw_results.into_iter().enumerate() {
            let cmd = &metas[i];
            let result = self.process_pipeline_result(raw, cmd);
            results.push(result);
        }

        Ok(results)
    }
}

impl<C: ConnectionLike + Clone + Send + Sync> RedisClient<C> {
    /// Process a single pipeline result based on the command type.
    fn process_pipeline_result(
        &self,
        raw: redis::Value,
        command: &PipelineCommand,
    ) -> Result<PipelineResult, CustomRedisError> {
        match command {
            PipelineCommand::Get { format, .. } => {
                let bytes: Vec<u8> = redis::from_redis_value(&raw)?;
                if bytes.is_empty() {
                    return Err(CustomRedisError::NotFound);
                }
                let decompressed = try_decompress(bytes);
                let string = match format {
                    RedisValueFormat::Pickle => {
                        serde_pickle::from_slice(&decompressed, Default::default())?
                    }
                    RedisValueFormat::Utf8 => String::from_utf8(decompressed)?,
                    RedisValueFormat::RawBytes => {
                        return Err(CustomRedisError::ParseError(ERR_RAWBYTES_GET.to_string()))
                    }
                };
                Ok(PipelineResult::String(string))
            }
            PipelineCommand::GetRawBytes { .. } => {
                let bytes: Vec<u8> = redis::from_redis_value(&raw)?;
                if bytes.is_empty() {
                    return Err(CustomRedisError::NotFound);
                }
                let decompressed = try_decompress(bytes);
                Ok(PipelineResult::Bytes(decompressed))
            }
            PipelineCommand::Set { .. }
            | PipelineCommand::SetEx { .. }
            | PipelineCommand::Del { .. }
            | PipelineCommand::HIncrBy { .. } => Ok(PipelineResult::Ok),
            PipelineCommand::Expire { .. } => {
                // EXPIRE returns 1 if the timeout was set, 0 if the key does not exist
                Ok(PipelineResult::Bool(matches!(raw, redis::Value::Int(1))))
            }
            PipelineCommand::SAdd { .. } => {
                let count: u64 = redis::from_redis_value(&raw)?;
                Ok(PipelineResult::Count(count))
            }
            PipelineCommand::SetNxEx { .. } => {
                // SET NX returns OK if set, nil if key existed
                match raw {
                    redis::Value::Okay | redis::Value::SimpleString(_) => {
                        Ok(PipelineResult::Bool(true))
                    }
                    redis::Value::Nil => Ok(PipelineResult::Bool(false)),
                    _ => Ok(PipelineResult::Bool(false)),
                }
            }
            PipelineCommand::HGet { .. } => {
                let result: Option<String> = redis::from_redis_value(&raw)?;
                match result {
                    Some(value) => Ok(PipelineResult::String(value)),
                    None => Err(CustomRedisError::NotFound),
                }
            }
            PipelineCommand::Scard { .. } => {
                let count: u64 = redis::from_redis_value(&raw)?;
                Ok(PipelineResult::Count(count))
            }
            PipelineCommand::ZRangeByScore { .. } => {
                let strings: Vec<String> = redis::from_redis_value(&raw)?;
                Ok(PipelineResult::Strings(strings))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Test helper functions to reduce duplication
    mod helpers {
        use super::*;

        pub(super) fn serialize_value(value: &str, format: RedisValueFormat) -> Vec<u8> {
            match format {
                RedisValueFormat::Pickle => {
                    serde_pickle::to_vec(&value, Default::default()).unwrap()
                }
                RedisValueFormat::Utf8 => value.as_bytes().to_vec(),
                RedisValueFormat::RawBytes => {
                    panic!("RawBytes not supported for string serialization")
                }
            }
        }

        pub(super) fn deserialize_value(bytes: &[u8], format: RedisValueFormat) -> String {
            match format {
                RedisValueFormat::Pickle => {
                    serde_pickle::from_slice(bytes, Default::default()).unwrap()
                }
                RedisValueFormat::Utf8 => String::from_utf8(bytes.to_vec()).unwrap(),
                RedisValueFormat::RawBytes => {
                    panic!("RawBytes not supported for string deserialization")
                }
            }
        }

        pub(super) fn assert_compression_applied(
            original: &[u8],
            processed: &[u8],
            config: &CompressionConfig,
        ) {
            if config.enabled && original.len() > config.threshold {
                assert!(
                    processed.len() < original.len(),
                    "Expected compression for {} bytes (threshold: {})",
                    original.len(),
                    config.threshold
                );
                let decompressed = try_decompress(processed.to_vec());
                assert_eq!(decompressed, original);
            } else {
                assert_eq!(processed, original, "Expected no compression");
            }
        }
    }

    mod dial_slot {
        use super::*;
        use std::time::Instant;

        const COOLDOWN: Duration = Duration::from_secs(1);

        #[test]
        fn acquire_returns_installed_connection_and_generation() {
            let mut slot = DialSlot::new("a");
            assert!(matches!(
                slot.acquire(Instant::now()),
                Acquire::Ready("a", 0)
            ));
        }

        // While one caller dials, others fail fast instead of each opening
        // their own connection.
        #[test]
        fn concurrent_acquires_fail_fast_while_dialing() {
            let now = Instant::now();
            let mut slot = DialSlot::new("a");
            slot.invalidate(0, now, COOLDOWN);
            let after = now + COOLDOWN;
            assert!(matches!(slot.acquire(after), Acquire::Dial));
            assert!(matches!(slot.acquire(after), Acquire::Busy));
            // The winning dialer installs; the slot serves again.
            slot.dialing = false;
            let generation = slot.install("b");
            assert!(matches!(slot.acquire(after), Acquire::Ready("b", g) if g == generation));
        }

        // A cancelled dial releases the single-flight lock so a later caller
        // can dial (DialGuard clears `dialing` on drop).
        #[test]
        fn cancelled_dial_releases_single_flight() {
            let now = Instant::now();
            let mut slot = DialSlot::new("a");
            slot.invalidate(0, now, COOLDOWN);
            let after = now + COOLDOWN;
            assert!(matches!(slot.acquire(after), Acquire::Dial));
            slot.dialing = false;
            assert!(matches!(slot.acquire(after), Acquire::Dial));
        }

        // A failed dial opens a cooldown window: commands fail fast instead of
        // each paying the full connection timeout during an outage.
        #[test]
        fn failed_dial_opens_cooldown_window() {
            let now = Instant::now();
            let mut slot = DialSlot::new("a");
            slot.invalidate(0, now, COOLDOWN);
            let after = now + COOLDOWN;
            assert!(matches!(slot.acquire(after), Acquire::Dial));
            slot.dialing = false;
            slot.dial_failed(after, COOLDOWN);
            assert!(matches!(slot.acquire(after), Acquire::Busy));
            assert!(matches!(slot.acquire(after + COOLDOWN), Acquire::Dial));
        }

        // Every slot-clearing invalidation arms the cooldown, so a live but
        // demoted node (dial succeeds, writes fail READONLY) cannot drive a
        // connect -> fail -> redial loop faster than one dial per window.
        #[test]
        fn invalidation_arms_cooldown() {
            let now = Instant::now();
            let mut slot = DialSlot::new("a");
            slot.invalidate(0, now, COOLDOWN);
            assert!(matches!(slot.acquire(now), Acquire::Busy));
            assert!(matches!(slot.acquire(now + COOLDOWN), Acquire::Dial));

            // The demoted-node loop: install succeeds, the write fails, the
            // re-invalidation arms the cooldown again.
            slot.dialing = false;
            let generation = slot.install("b");
            let later = now + COOLDOWN;
            slot.invalidate(generation, later, COOLDOWN);
            assert!(matches!(slot.acquire(later), Acquire::Busy));
            assert!(matches!(slot.acquire(later + COOLDOWN), Acquire::Dial));
        }

        #[test]
        fn install_clears_cooldown() {
            let now = Instant::now();
            let mut slot = DialSlot::new("a");
            slot.invalidate(0, now, COOLDOWN);
            slot.dial_failed(now, COOLDOWN);
            let generation = slot.install("b");
            assert!(matches!(slot.acquire(now), Acquire::Ready("b", g) if g == generation));
        }

        // A straggling error from a dead connection must not evict the
        // replacement another caller already installed.
        #[test]
        fn stale_generation_does_not_evict_replacement() {
            let now = Instant::now();
            let mut slot = DialSlot::new("a");
            let old_generation = 0;
            slot.invalidate(old_generation, now, COOLDOWN);
            slot.dialing = false;
            let new_generation = slot.install("b");
            slot.invalidate(old_generation, now, COOLDOWN);
            assert!(matches!(slot.acquire(now), Acquire::Ready("b", g) if g == new_generation));
        }

        // Failover can demote a still-live node to a replica: READONLY must
        // redial. A response timeout is ambiguous (slow Redis vs half-dead
        // socket) and surfaces as an IO error, so it must classify as
        // Timeout, not Hard — otherwise one slow command over cymbal's 100 ms
        // budget churns a healthy connection.
        #[test]
        fn failures_classify_by_recovery_action() {
            let readonly = RedisError::from((redis::ErrorKind::ReadOnly, "READONLY"));
            assert_eq!(classify_failure(&readonly), FailureClass::Hard);

            let dropped = RedisError::from(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "broken pipe",
            ));
            assert_eq!(classify_failure(&dropped), FailureClass::Hard);

            let timeout = RedisError::from(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "timed out",
            ));
            assert_eq!(classify_failure(&timeout), FailureClass::Timeout);

            let app_error = RedisError::from((redis::ErrorKind::TypeError, "WRONGTYPE"));
            assert_eq!(classify_failure(&app_error), FailureClass::None);
        }

        // Only a streak of sequential timeouts (a half-dead socket)
        // invalidates; a success in between proves the connection healthy and
        // resets the streak, and stale-generation timeouts don't count
        // against a replacement connection.
        #[test]
        fn timeouts_invalidate_only_after_consecutive_streak() {
            let t = |ms: u64| Instant::now() + Duration::from_millis(ms);
            let mut slot = DialSlot::new("a");

            // Sequential timeouts: each command starts after the previous
            // timeout was counted.
            slot.note_timeout(0, t(0), t(100), COOLDOWN);
            slot.note_timeout(0, t(150), t(250), COOLDOWN);
            assert!(matches!(slot.acquire(t(250)), Acquire::Ready("a", 0)));
            slot.note_success(0);
            slot.note_timeout(0, t(300), t(400), COOLDOWN);
            slot.note_timeout(0, t(450), t(550), COOLDOWN);
            assert!(matches!(slot.acquire(t(550)), Acquire::Ready("a", 0)));
            slot.note_timeout(0, t(600), t(700), COOLDOWN);
            assert!(matches!(slot.acquire(t(700) + COOLDOWN), Acquire::Dial));

            slot.dialing = false;
            let generation = slot.install("b");
            slot.note_timeout(0, t(800), t(900), COOLDOWN);
            slot.note_timeout(0, t(950), t(1050), COOLDOWN);
            slot.note_timeout(0, t(1100), t(1200), COOLDOWN);
            assert!(matches!(slot.acquire(t(1200)), Acquire::Ready("b", g) if g == generation));
        }

        // Hundreds of concurrent commands time out together when one latency
        // spike lands; that wave is one streak point, not an instant
        // invalidation.
        #[test]
        fn overlapping_timeout_wave_counts_once() {
            let t = |ms: u64| Instant::now() + Duration::from_millis(ms);
            let mut slot = DialSlot::new("a");

            // A wave: every command started before the first timeout was
            // observed at t(100).
            for _ in 0..10 {
                slot.note_timeout(0, t(0), t(100), COOLDOWN);
            }
            assert!(matches!(slot.acquire(t(100)), Acquire::Ready("a", 0)));

            // Two more waves, each started after the previous counted
            // timeout, complete the streak.
            for _ in 0..10 {
                slot.note_timeout(0, t(150), t(250), COOLDOWN);
            }
            assert!(matches!(slot.acquire(t(250)), Acquire::Ready("a", 0)));
            for _ in 0..10 {
                slot.note_timeout(0, t(300), t(400), COOLDOWN);
            }
            assert!(matches!(slot.acquire(t(400) + COOLDOWN), Acquire::Dial));
        }

        // Server errors cross ConnectionLike as Ok(Value::ServerError), not
        // Err, so READONLY must also be detected in raw values — including
        // nested inside pipeline (array) replies.
        #[test]
        fn readonly_server_error_value_is_detected() {
            let readonly = redis::parse_redis_value(
                b"-READONLY You can't write against a read only replica.\r\n",
            )
            .unwrap();
            assert!(matches!(readonly, Value::ServerError(_)));
            assert!(value_has_readonly_error(&readonly));

            let nested = Value::Array(vec![Value::Okay, readonly]);
            assert!(value_has_readonly_error(&nested));

            let app_error = redis::parse_redis_value(b"-WRONGTYPE nope\r\n").unwrap();
            assert!(!value_has_readonly_error(&app_error));
            assert!(!value_has_readonly_error(&Value::Okay));
        }
    }

    mod redis_client_config {
        use super::*;

        #[test]
        fn test_default_configuration_is_backwards_compatible() {
            // Documents default behavior and prevents accidental changes
            let default_compression = CompressionConfig::disabled();
            assert!(!default_compression.enabled);

            let default_format = RedisValueFormat::default();
            assert_eq!(default_format, RedisValueFormat::Pickle);
        }

        #[test]
        fn test_compression_config_default_is_django_compatible() {
            // CompressionConfig::default() provides Django-compatible settings
            let config = CompressionConfig::default();
            assert!(config.enabled);
            assert_eq!(config.threshold, 512);
            assert_eq!(config.level, 0);
        }

        #[tokio::test]
        async fn test_zero_response_timeout_returns_error() {
            let result = RedisClient::with_config(
                "redis://localhost:6379".to_string(),
                CompressionConfig::disabled(),
                RedisValueFormat::Pickle,
                Some(Duration::ZERO),
                None,
            )
            .await;

            assert!(matches!(
                result,
                Err(CustomRedisError::InvalidConfiguration(_))
            ));
            if let Err(CustomRedisError::InvalidConfiguration(msg)) = result {
                assert!(msg.contains("response timeout"));
            }
        }

        #[tokio::test]
        async fn test_zero_connection_timeout_returns_error() {
            let result = RedisClient::with_config(
                "redis://localhost:6379".to_string(),
                CompressionConfig::disabled(),
                RedisValueFormat::Pickle,
                None,
                Some(Duration::ZERO),
            )
            .await;

            assert!(matches!(
                result,
                Err(CustomRedisError::InvalidConfiguration(_))
            ));
            if let Err(CustomRedisError::InvalidConfiguration(msg)) = result {
                assert!(msg.contains("connection timeout"));
            }
        }
    }

    mod compression_behavior {
        use super::*;

        #[test]
        fn test_try_decompress_uncompressed() {
            let original = b"Hello, World!".to_vec();
            let result = try_decompress(original.clone());
            assert_eq!(result, original);
        }

        #[test]
        fn test_try_decompress_compressed() {
            let original = b"Hello, World!".to_vec();
            let compressed = zstd::encode_all(&original[..], 0).unwrap();
            let result = try_decompress(compressed);
            assert_eq!(result, original);
        }

        #[test]
        fn test_disabled() {
            let data = vec![0u8; 1000];
            let config = CompressionConfig::disabled();
            let result = maybe_compress(data.clone(), &config).unwrap();
            assert_eq!(result, data);
        }

        #[test]
        fn test_below_threshold() {
            let data = vec![0u8; 100];
            let config = CompressionConfig::default();
            let result = maybe_compress(data.clone(), &config).unwrap();
            assert_eq!(result, data);
        }

        #[test]
        fn test_above_threshold() {
            let data = vec![0u8; 1000];
            let config = CompressionConfig::default();
            let result = maybe_compress(data.clone(), &config).unwrap();
            helpers::assert_compression_applied(&data, &result, &config);
        }

        #[test]
        fn test_exactly_at_threshold() {
            let data = vec![0u8; 512];
            let config = CompressionConfig::default();
            let result = maybe_compress(data.clone(), &config).unwrap();
            assert_eq!(result, data); // Should NOT compress (> threshold, not >=)
        }

        #[test]
        fn test_one_byte_over_threshold() {
            let data = vec![0u8; 513];
            let config = CompressionConfig::default();
            let result = maybe_compress(data.clone(), &config).unwrap();
            helpers::assert_compression_applied(&data, &result, &config);
        }

        #[test]
        fn test_roundtrip() {
            let data = vec![42u8; 1000];
            let config = CompressionConfig::default();
            let compressed = maybe_compress(data.clone(), &config).unwrap();
            let decompressed = try_decompress(compressed);
            assert_eq!(decompressed, data);
        }

        #[test]
        fn test_custom_threshold() {
            let data = vec![0u8; 256];
            let config = CompressionConfig::new(true, 128, 0);
            let result = maybe_compress(data.clone(), &config).unwrap();
            helpers::assert_compression_applied(&data, &result, &config);
        }

        #[test]
        fn test_custom_level() {
            let data = vec![42u8; 1000];
            let config_level1 = CompressionConfig::new(true, 512, 1);
            let config_level10 = CompressionConfig::new(true, 512, 10);

            let compressed_level1 = maybe_compress(data.clone(), &config_level1).unwrap();
            let compressed_level10 = maybe_compress(data.clone(), &config_level10).unwrap();

            assert!(compressed_level10.len() <= compressed_level1.len());

            let decompressed1 = try_decompress(compressed_level1);
            let decompressed10 = try_decompress(compressed_level10);
            assert_eq!(decompressed1, data);
            assert_eq!(decompressed10, data);
        }
    }

    mod serialization_formats {
        use super::*;

        #[test]
        fn test_default_format() {
            let format = RedisValueFormat::default();
            assert_eq!(format, RedisValueFormat::Pickle);
        }

        #[test]
        fn test_pickle_without_compression() {
            let test_value = "test_string";
            let config = CompressionConfig::disabled();

            let serialized = helpers::serialize_value(test_value, RedisValueFormat::Pickle);
            let processed = maybe_compress(serialized.clone(), &config).unwrap();

            helpers::assert_compression_applied(&serialized, &processed, &config);

            let decompressed = try_decompress(processed);
            let deserialized = helpers::deserialize_value(&decompressed, RedisValueFormat::Pickle);
            assert_eq!(deserialized, test_value);
        }

        #[test]
        fn test_pickle_with_compression() {
            let test_value = "x".repeat(600); // Above 512 threshold
            let config = CompressionConfig::default();

            let serialized = helpers::serialize_value(&test_value, RedisValueFormat::Pickle);
            let processed = maybe_compress(serialized.clone(), &config).unwrap();

            helpers::assert_compression_applied(&serialized, &processed, &config);

            let decompressed = try_decompress(processed);
            let deserialized = helpers::deserialize_value(&decompressed, RedisValueFormat::Pickle);
            assert_eq!(deserialized, test_value);
        }

        #[test]
        fn test_utf8_without_compression() {
            let test_value = "test_string";
            let config = CompressionConfig::disabled();

            let serialized = helpers::serialize_value(test_value, RedisValueFormat::Utf8);
            let processed = maybe_compress(serialized.clone(), &config).unwrap();

            helpers::assert_compression_applied(&serialized, &processed, &config);

            let decompressed = try_decompress(processed);
            let deserialized = helpers::deserialize_value(&decompressed, RedisValueFormat::Utf8);
            assert_eq!(deserialized, test_value);
        }

        #[test]
        fn test_utf8_with_compression() {
            let test_value = "x".repeat(600); // Above 512 threshold
            let config = CompressionConfig::default();

            let serialized = helpers::serialize_value(&test_value, RedisValueFormat::Utf8);
            let processed = maybe_compress(serialized.clone(), &config).unwrap();

            helpers::assert_compression_applied(&serialized, &processed, &config);

            let decompressed = try_decompress(processed);
            let deserialized = helpers::deserialize_value(&decompressed, RedisValueFormat::Utf8);
            assert_eq!(deserialized, test_value);
        }

        #[test]
        fn test_pickle_vs_utf8_different_output() {
            let test_value = "test";

            let pickle_bytes = helpers::serialize_value(test_value, RedisValueFormat::Pickle);
            let utf8_bytes = helpers::serialize_value(test_value, RedisValueFormat::Utf8);

            assert_ne!(pickle_bytes, utf8_bytes);

            let pickle_result = helpers::deserialize_value(&pickle_bytes, RedisValueFormat::Pickle);
            let utf8_result = helpers::deserialize_value(&utf8_bytes, RedisValueFormat::Utf8);

            assert_eq!(pickle_result, test_value);
            assert_eq!(utf8_result, test_value);
        }

        #[test]
        fn test_compression_applied_to_both_formats() {
            let large_value = "x".repeat(1000);
            let config = CompressionConfig::default();

            let pickle_serialized =
                helpers::serialize_value(&large_value, RedisValueFormat::Pickle);
            let pickle_compressed = maybe_compress(pickle_serialized.clone(), &config).unwrap();
            helpers::assert_compression_applied(&pickle_serialized, &pickle_compressed, &config);

            let utf8_serialized = helpers::serialize_value(&large_value, RedisValueFormat::Utf8);
            let utf8_compressed = maybe_compress(utf8_serialized.clone(), &config).unwrap();
            helpers::assert_compression_applied(&utf8_serialized, &utf8_compressed, &config);

            let pickle_decompressed = try_decompress(pickle_compressed);
            let pickle_result =
                helpers::deserialize_value(&pickle_decompressed, RedisValueFormat::Pickle);

            let utf8_decompressed = try_decompress(utf8_compressed);
            let utf8_result =
                helpers::deserialize_value(&utf8_decompressed, RedisValueFormat::Utf8);

            assert_eq!(pickle_result, large_value);
            assert_eq!(utf8_result, large_value);
        }

        #[test]
        fn test_try_decompress_handles_both_compressed_and_uncompressed() {
            let uncompressed = b"hello world".to_vec();
            let result = try_decompress(uncompressed.clone());
            assert_eq!(result, uncompressed);

            let large_data = "x".repeat(1000);
            let compressed = zstd::encode_all(large_data.as_bytes(), 0).unwrap();
            let decompressed = try_decompress(compressed);
            assert_eq!(decompressed, large_data.as_bytes());
        }

        #[test]
        fn test_cross_compression_compatibility() {
            // Data written with compression can be read regardless of reader's compression config
            let test_value = "x".repeat(1000);

            let compressed_config = CompressionConfig::default();
            let serialized = helpers::serialize_value(&test_value, RedisValueFormat::Pickle);
            let compressed = maybe_compress(serialized, &compressed_config).unwrap();

            assert!(compressed.len() < test_value.len());

            let decompressed = try_decompress(compressed);
            let result = helpers::deserialize_value(&decompressed, RedisValueFormat::Pickle);

            assert_eq!(result, test_value);
        }
    }

    mod compression_config {
        use super::*;

        #[test]
        fn test_default() {
            let config = CompressionConfig::default();
            assert!(config.enabled);
            assert_eq!(config.threshold, 512);
            assert_eq!(config.level, 0);
        }

        #[test]
        fn test_disabled() {
            let config = CompressionConfig::disabled();
            assert!(!config.enabled);
            assert_eq!(config.threshold, 0);
            assert_eq!(config.level, 0);
        }

        #[test]
        fn test_new() {
            let config = CompressionConfig::new(true, 1024, 3);
            assert!(config.enabled);
            assert_eq!(config.threshold, 1024);
            assert_eq!(config.level, 3);
        }
    }
}

/// Integration tests using a real Redis instance via testcontainers.
///
/// These tests verify the actual Redis protocol implementation works correctly,
/// complementing the mock-based unit tests.
///
/// # Requirements
/// - Docker must be running and accessible
/// - The `redis:7-alpine` image will be pulled if not present
///
/// # Running the tests
/// These tests are ignored by default because they require Docker and are slower.
/// Run them explicitly with:
/// ```sh
/// cargo test client::integration_tests -- --ignored --test-threads=1
/// ```
///
/// The `--test-threads=1` flag is recommended to avoid container conflicts.
#[cfg(test)]
mod integration_tests {
    use super::*;
    use crate::{ClientPipelineExt, PipelineResult};
    use testcontainers::core::{IntoContainerPort, WaitFor};
    use testcontainers::runners::AsyncRunner;
    use testcontainers::{GenericImage, ImageExt};

    async fn create_test_client() -> (RedisClient, testcontainers::ContainerAsync<GenericImage>) {
        let container = GenericImage::new("redis", "7-alpine")
            .with_exposed_port(6379.tcp())
            .with_wait_for(WaitFor::message_on_stdout("Ready to accept connections"))
            .start()
            .await
            .unwrap();

        let host = container.get_host().await.unwrap();
        let port = container.get_host_port_ipv4(6379).await.unwrap();
        let url = format!("redis://{host}:{port}");

        let client = RedisClient::with_config(
            url,
            CompressionConfig::disabled(),
            RedisValueFormat::Utf8,
            None,
            None,
        )
        .await
        .unwrap();

        (client, container)
    }

    // Kill the Redis container and bring it back on the same port: the plain
    // client's multiplexed connection is dead for good, while the self-healing
    // client reconnects and resumes serving commands.
    #[tokio::test]
    #[ignore] // Requires Docker; run with: cargo test integration_tests -- --ignored
    async fn test_self_healing_client_reconnects_after_redis_restart() {
        // A fixed host port: docker assigns a NEW random host port when a
        // killed container restarts, which would leave both clients dialing a
        // dead port and turn this test into a false failure.
        let host_port = 30000 + (std::process::id() % 10000) as u16;
        let container = GenericImage::new("redis", "7-alpine")
            .with_wait_for(WaitFor::message_on_stdout("Ready to accept connections"))
            .with_mapped_port(host_port, 6379.tcp())
            .start()
            .await
            .unwrap();
        let host = container.get_host().await.unwrap();
        let port = container.get_host_port_ipv4(6379).await.unwrap();
        let url = format!("redis://{host}:{port}");

        let timeouts = (
            Some(Duration::from_millis(1000)),
            Some(Duration::from_millis(2000)),
        );
        // The readiness banner can land a hair before the socket accepts, so
        // probe with a real command until Redis answers.
        let mut plain = None;
        for _ in 0..20 {
            if let Ok(c) = RedisClient::with_config(
                url.clone(),
                CompressionConfig::disabled(),
                RedisValueFormat::Utf8,
                timeouts.0,
                timeouts.1,
            )
            .await
            {
                if c.set("probe".to_string(), "1".to_string()).await.is_ok() {
                    plain = Some(c);
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let plain = plain.expect("redis container never became ready");
        let healing = SelfHealingRedisClient::with_config_self_healing(
            url,
            CompressionConfig::disabled(),
            RedisValueFormat::Utf8,
            timeouts.0,
            timeouts.1,
        )
        .await
        .unwrap();

        plain
            .set("plain".to_string(), "v".to_string())
            .await
            .unwrap();
        healing
            .set("healing".to_string(), "v".to_string())
            .await
            .unwrap();

        // Kill/start via the docker CLI: `ContainerAsync::stop_with_timeout` can
        // hang on a current-thread runtime, and an abrupt kill matches the
        // node-replacement failure this guards against.
        let docker = |args: Vec<String>| {
            let status = std::process::Command::new("docker")
                .args(&args)
                .status()
                .unwrap();
            assert!(status.success(), "docker {args:?} failed");
        };
        docker(vec!["kill".to_string(), container.id().to_string()]);

        assert!(plain
            .set("plain".to_string(), "v".to_string())
            .await
            .is_err());
        // First command after the drop fails and kicks off the manager's reconnect.
        assert!(healing
            .set("healing".to_string(), "v".to_string())
            .await
            .is_err());

        docker(vec!["start".to_string(), container.id().to_string()]);

        let mut healed = false;
        for _ in 0..40 {
            if healing
                .set("healing".to_string(), "v".to_string())
                .await
                .is_ok()
            {
                healed = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        assert!(
            healed,
            "SelfHealingRedisClient never recovered after the Redis restart"
        );

        // The plain client's connection stays dead - the failure mode the
        // self-healing client exists to avoid.
        assert!(plain
            .set("plain".to_string(), "v".to_string())
            .await
            .is_err());
    }

    #[tokio::test]
    #[ignore] // Requires Docker; run with: cargo test integration_tests -- --ignored
    async fn test_pipeline_set_and_get() {
        let (client, _container) = create_test_client().await;

        let results = client
            .pipeline()
            .set("key1", "value1")
            .set("key2", "value2")
            .get("key1")
            .get("key2")
            .execute()
            .await
            .unwrap();

        assert_eq!(results.len(), 4);
        assert!(matches!(results[0], Ok(PipelineResult::Ok)));
        assert!(matches!(results[1], Ok(PipelineResult::Ok)));
        assert!(matches!(&results[2], Ok(PipelineResult::String(s)) if s == "value1"));
        assert!(matches!(&results[3], Ok(PipelineResult::String(s)) if s == "value2"));
    }

    #[tokio::test]
    #[ignore] // Requires Docker; run with: cargo test integration_tests -- --ignored
    async fn test_pipeline_get_nonexistent_key() {
        let (client, _container) = create_test_client().await;

        let results = client
            .pipeline()
            .get("nonexistent_key")
            .execute()
            .await
            .unwrap();

        assert_eq!(results.len(), 1);
        assert!(matches!(results[0], Err(CustomRedisError::NotFound)));
    }

    #[tokio::test]
    #[ignore] // Requires Docker; run with: cargo test integration_tests -- --ignored
    async fn test_pipeline_setex_with_ttl() {
        let (client, _container) = create_test_client().await;

        let results = client
            .pipeline()
            .setex("expiring_key", "temp_value", 3600)
            .get("expiring_key")
            .execute()
            .await
            .unwrap();

        assert_eq!(results.len(), 2);
        assert!(matches!(results[0], Ok(PipelineResult::Ok)));
        assert!(matches!(&results[1], Ok(PipelineResult::String(s)) if s == "temp_value"));
    }

    #[tokio::test]
    #[ignore] // Requires Docker; run with: cargo test integration_tests -- --ignored
    async fn test_pipeline_set_nx_ex() {
        let (client, _container) = create_test_client().await;

        // First set should succeed (key doesn't exist)
        let results = client
            .pipeline()
            .set_nx_ex("nx_key", "first_value", 3600)
            .execute()
            .await
            .unwrap();

        assert_eq!(results.len(), 1);
        assert!(matches!(results[0], Ok(PipelineResult::Bool(true))));

        // Second set should fail (key exists)
        let results = client
            .pipeline()
            .set_nx_ex("nx_key", "second_value", 3600)
            .get("nx_key")
            .execute()
            .await
            .unwrap();

        assert_eq!(results.len(), 2);
        assert!(matches!(results[0], Ok(PipelineResult::Bool(false))));
        // Value should still be the first one
        assert!(matches!(&results[1], Ok(PipelineResult::String(s)) if s == "first_value"));
    }

    #[tokio::test]
    #[ignore] // Requires Docker; run with: cargo test integration_tests -- --ignored
    async fn test_pipeline_del() {
        let (client, _container) = create_test_client().await;

        let results = client
            .pipeline()
            .set("to_delete", "value")
            .del("to_delete")
            .get("to_delete")
            .execute()
            .await
            .unwrap();

        assert_eq!(results.len(), 3);
        assert!(matches!(results[0], Ok(PipelineResult::Ok)));
        assert!(matches!(results[1], Ok(PipelineResult::Ok)));
        assert!(matches!(results[2], Err(CustomRedisError::NotFound)));
    }

    #[tokio::test]
    #[ignore] // Requires Docker; run with: cargo test integration_tests -- --ignored
    async fn test_pipeline_expire() {
        let (client, _container) = create_test_client().await;

        // EXPIRE on a key that exists should return true
        let results = client
            .pipeline()
            .set("expirable_key", "value")
            .expire("expirable_key", 3600)
            .execute()
            .await
            .unwrap();

        assert_eq!(results.len(), 2);
        assert!(matches!(results[0], Ok(PipelineResult::Ok)));
        assert!(matches!(results[1], Ok(PipelineResult::Bool(true))));

        // EXPIRE on a key that doesn't exist should return false
        let results = client
            .pipeline()
            .expire("nonexistent_key", 3600)
            .execute()
            .await
            .unwrap();

        assert_eq!(results.len(), 1);
        assert!(matches!(results[0], Ok(PipelineResult::Bool(false))));
    }

    #[tokio::test]
    #[ignore] // Requires Docker; run with: cargo test integration_tests -- --ignored
    async fn test_pipeline_empty() {
        let (client, _container) = create_test_client().await;

        let results = client.pipeline().execute().await.unwrap();

        assert!(results.is_empty());
    }

    #[tokio::test]
    #[ignore] // Requires Docker; run with: cargo test integration_tests -- --ignored
    async fn test_pipeline_result_order_preserved() {
        let (client, _container) = create_test_client().await;

        // Set up keys with different values
        client
            .pipeline()
            .set("order_a", "1")
            .set("order_b", "2")
            .set("order_c", "3")
            .execute()
            .await
            .unwrap();

        // Get them back in a different order
        let results = client
            .pipeline()
            .get("order_c")
            .get("order_a")
            .get("order_b")
            .execute()
            .await
            .unwrap();

        assert_eq!(results.len(), 3);
        assert!(matches!(&results[0], Ok(PipelineResult::String(s)) if s == "3"));
        assert!(matches!(&results[1], Ok(PipelineResult::String(s)) if s == "1"));
        assert!(matches!(&results[2], Ok(PipelineResult::String(s)) if s == "2"));
    }

    #[tokio::test]
    #[ignore] // Requires Docker; run with: cargo test integration_tests -- --ignored
    async fn test_pipeline_large_batch() {
        let (client, _container) = create_test_client().await;

        // Build a pipeline with 100 operations
        let mut pipeline = client.pipeline();
        for i in 0..100 {
            pipeline = pipeline.set(format!("batch_key_{i}"), format!("value_{i}"));
        }
        let results = pipeline.execute().await.unwrap();
        assert_eq!(results.len(), 100);
        assert!(results.iter().all(|r| matches!(r, Ok(PipelineResult::Ok))));

        // Verify all keys were set correctly
        let mut pipeline = client.pipeline();
        for i in 0..100 {
            pipeline = pipeline.get(format!("batch_key_{i}"));
        }
        let results = pipeline.execute().await.unwrap();
        assert_eq!(results.len(), 100);

        for (i, result) in results.iter().enumerate() {
            let expected = format!("value_{i}");
            assert!(
                matches!(result, Ok(PipelineResult::String(s)) if s == &expected),
                "Mismatch at index {i}: expected {expected:?}, got {result:?}"
            );
        }
    }

    /// Helper to create a test client with compression enabled.
    /// Uses a low threshold (100 bytes) to ensure compression triggers for test values.
    async fn create_test_client_with_compression(
    ) -> (RedisClient, testcontainers::ContainerAsync<GenericImage>) {
        let container = GenericImage::new("redis", "7-alpine")
            .with_exposed_port(6379.tcp())
            .with_wait_for(WaitFor::message_on_stdout("Ready to accept connections"))
            .start()
            .await
            .unwrap();

        let host = container.get_host().await.unwrap();
        let port = container.get_host_port_ipv4(6379).await.unwrap();
        let url = format!("redis://{host}:{port}");

        let client = RedisClient::with_config(
            url,
            CompressionConfig::new(true, 100, 0), // threshold: 100 bytes, level: default
            RedisValueFormat::Utf8,
            None,
            None,
        )
        .await
        .unwrap();

        (client, container)
    }

    #[tokio::test]
    #[ignore] // Requires Docker; run with: cargo test integration_tests -- --ignored
    async fn test_pipeline_with_compression_enabled() {
        let (client, _container) = create_test_client_with_compression().await;

        // Create values that exceed the compression threshold (100 bytes)
        let large_value = "x".repeat(500); // 500 bytes > 100 byte threshold

        let results = client
            .pipeline()
            .set("compressed_key1", large_value.clone())
            .set("compressed_key2", large_value.clone())
            .get("compressed_key1")
            .get("compressed_key2")
            .execute()
            .await
            .unwrap();

        assert_eq!(results.len(), 4);
        assert!(matches!(results[0], Ok(PipelineResult::Ok)));
        assert!(matches!(results[1], Ok(PipelineResult::Ok)));
        assert!(
            matches!(&results[2], Ok(PipelineResult::String(s)) if s == &large_value),
            "Expected large_value, got {:?}",
            results[2]
        );
        assert!(
            matches!(&results[3], Ok(PipelineResult::String(s)) if s == &large_value),
            "Expected large_value, got {:?}",
            results[3]
        );
    }

    #[tokio::test]
    #[ignore] // Requires Docker; run with: cargo test integration_tests -- --ignored
    async fn test_pipeline_compression_mixed_sizes() {
        let (client, _container) = create_test_client_with_compression().await;

        // Mix of small (no compression) and large (compressed) values
        let small_value = "tiny"; // 4 bytes < 100 byte threshold
        let large_value = "y".repeat(200); // 200 bytes > 100 byte threshold

        let results = client
            .pipeline()
            .set("small_key", small_value)
            .set("large_key", large_value.clone())
            .get("small_key")
            .get("large_key")
            .execute()
            .await
            .unwrap();

        assert_eq!(results.len(), 4);
        assert!(matches!(results[0], Ok(PipelineResult::Ok)));
        assert!(matches!(results[1], Ok(PipelineResult::Ok)));
        assert!(
            matches!(&results[2], Ok(PipelineResult::String(s)) if s == small_value),
            "Expected small_value, got {:?}",
            results[2]
        );
        assert!(
            matches!(&results[3], Ok(PipelineResult::String(s)) if s == &large_value),
            "Expected large_value, got {:?}",
            results[3]
        );
    }
}
