use anyhow::{Context, Result};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio_postgres::{Client, Row, Statement};

use crate::utils::db;

/// One pool slot: the current client (replaceable when it dies) plus the
/// prepared statements prepared on that client. The cache must be
/// invalidated with the client — statement handles from a dead
/// connection are meaningless on its replacement.
struct PoolSlot {
    client: tokio::sync::RwLock<Arc<Client>>,
    cache: Mutex<HashMap<String, Statement>>,
}

/// A simple round-robin connection pool for resolver queries.
/// Each connection maintains its own prepared statement cache.
///
/// Slots heal in-process: every round-trip carries a client-side
/// deadline, and a connection-class failure (server restart,
/// terminated backend, blackholed peer) replaces the slot's client and
/// retries once. Before this, clients were held for the life of the
/// process with no timeout, so one dead connection stayed in rotation
/// failing every Nth query forever and a hung peer wedged callers
/// (GraphQL enrichment, listen/consume composition, the pgvector
/// upsert sink) indefinitely. SQL errors are not retried: they would
/// fail identically on a fresh connection. The one write caller
/// (`execute_cached`) is an idempotent upsert, so retrying after a
/// lost response cannot double-apply.
pub struct QueryConn {
    slots: Vec<PoolSlot>,
    next: AtomicUsize,
    global_cache: Arc<GlobalDataCache>,
    url: String,
    use_tls: bool,
    deadline: Duration,
}

const DEFAULT_POOL_SIZE: usize = 4;
const DEFAULT_CACHE_TTL_SECS: u64 = 60;
/// Per-round-trip deadline, matching the replicate applier and the
/// graphql-mutate sink (30 s server-side budget + grace). Only a
/// blackholed peer or a lock wait longer than this should hit it.
const QUERY_DEADLINE: Duration = Duration::from_secs(40);
/// Hard caps on one resolver query's result. Resolver SQL is operator
/// config, but its *result* is data-sized: a root resolver without
/// LIMIT, or a batched child resolver where one parent has a million
/// children, previously collected every row (then a JSON tree per row,
/// then clones into the global cache) with no ceiling. Past either
/// cap the query fails loud — truncating would silently corrupt the
/// assembled document — and the operator narrows the resolver
/// (LIMIT / tighter WHERE). 64 MiB matches the other fixed budgets
/// (WAL queue, batch buffers, broker messages).
const MAX_RESULT_ROWS: usize = 100_000;
const MAX_RESULT_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug)]
struct QueryDeadlineExceeded {
    what: &'static str,
    deadline: Duration,
}

impl std::fmt::Display for QueryDeadlineExceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "query pool PostgreSQL did not answer {} within {:?} (client-side deadline; connection presumed blackholed)",
            self.what, self.deadline
        )
    }
}

impl std::error::Error for QueryDeadlineExceeded {}

#[derive(Debug)]
struct ResultTooLarge {
    rows: usize,
    bytes: usize,
}

impl std::fmt::Display for ResultTooLarge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "resolver query result exceeded the in-memory cap ({} rows / {} raw bytes seen; caps {} rows / {} bytes) — add LIMIT or narrow the resolver SQL instead of collecting the whole result",
            self.rows, self.bytes, MAX_RESULT_ROWS, MAX_RESULT_BYTES
        )
    }
}

impl std::error::Error for ResultTooLarge {}

async fn bounded<T>(
    deadline: Duration,
    what: &'static str,
    fut: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    match tokio::time::timeout(deadline, fut).await {
        Ok(result) => result,
        Err(_) => Err(QueryDeadlineExceeded { what, deadline }.into()),
    }
}

/// True when the failure means the connection itself is gone, as
/// opposed to the server answering with a SQL error.
fn is_connection_error(err: &anyhow::Error) -> bool {
    err.chain()
        .any(|cause| cause.downcast_ref::<QueryDeadlineExceeded>().is_some())
        || db::is_connection_error(err)
}

impl QueryConn {
    /// Create a pool with `DEFAULT_POOL_SIZE` connections.
    pub async fn connect(url: &str, use_tls: bool) -> Result<Self> {
        Self::connect_with_size(url, use_tls, DEFAULT_POOL_SIZE).await
    }

    /// Create a pool with the given number of connections.
    pub async fn connect_with_size(url: &str, use_tls: bool, pool_size: usize) -> Result<Self> {
        let pool_size = pool_size.max(1);
        let mut slots = Vec::with_capacity(pool_size);
        for _ in 0..pool_size {
            let client = db::connect(url, use_tls).await?;
            slots.push(PoolSlot {
                client: tokio::sync::RwLock::new(Arc::new(client)),
                cache: Mutex::new(HashMap::new()),
            });
        }
        Ok(Self {
            slots,
            next: AtomicUsize::new(0),
            global_cache: Arc::new(GlobalDataCache::new(Duration::from_secs(
                DEFAULT_CACHE_TTL_SECS,
            ))),
            url: url.to_string(),
            use_tls,
            deadline: QUERY_DEADLINE,
        })
    }

    fn next_slot(&self) -> Result<usize> {
        if self.slots.is_empty() {
            anyhow::bail!("connection pool is empty");
        }
        Ok(self.next.fetch_add(1, Ordering::Relaxed) % self.slots.len())
    }

    /// Get the next client from the pool (round-robin).
    #[allow(dead_code)]
    pub async fn get(&self) -> Result<Arc<Client>> {
        let idx = self.next_slot()?;
        Ok(Arc::clone(&*self.slots[idx].client.read().await))
    }

    /// Replace a slot's dead client, unless another caller already did.
    async fn replace_dead(&self, idx: usize, dead: &Arc<Client>) -> Result<Arc<Client>> {
        let slot = &self.slots[idx];
        let mut guard = slot.client.write().await;
        if !Arc::ptr_eq(&guard, dead) {
            return Ok(Arc::clone(&guard));
        }
        let client = db::connect(&self.url, self.use_tls)
            .await
            .context("reconnecting query pool connection")?;
        *guard = Arc::new(client);
        slot.cache.lock().unwrap().clear();
        Ok(Arc::clone(&guard))
    }

    async fn prepare(&self, idx: usize, client: &Arc<Client>, sql: &str) -> Result<Statement> {
        let cached = {
            let guard = self.slots[idx].cache.lock().unwrap();
            guard.get(sql).cloned()
        };
        if let Some(stmt) = cached {
            return Ok(stmt);
        }
        let stmt = bounded(self.deadline, "PREPARE", async {
            client.prepare(sql).await.map_err(anyhow::Error::from)
        })
        .await?;
        // Only cache if this client is still the slot's current one;
        // caching a statement from a replaced connection would hand
        // the next caller a handle prepared on a dead client.
        let current = self.slots[idx].client.read().await;
        if Arc::ptr_eq(&current, client) {
            self.slots[idx]
                .cache
                .lock()
                .unwrap()
                .insert(sql.to_string(), stmt.clone());
        }
        Ok(stmt)
    }

    /// Execute a query using a prepared statement cache.
    /// The statement is prepared once per connection and reused.
    pub async fn query_cached(
        &self,
        sql: &str,
        params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    ) -> Result<Vec<Row>> {
        let idx = self.next_slot()?;
        let mut client = Arc::clone(&*self.slots[idx].client.read().await);
        for attempt in 0..2 {
            let result = async {
                let stmt = self.prepare(idx, &client, sql).await?;
                bounded(self.deadline, "a query", async {
                    // Stream and count as rows arrive so an oversize
                    // result is refused at the cap, not after the
                    // whole result (and its JSON tree) is in memory.
                    // Dropping the stream stops the server sending;
                    // the connection stays usable (env-gated test).
                    use futures::TryStreamExt;
                    let stream = client
                        .query_raw(&stmt, params.iter().copied())
                        .await
                        .map_err(anyhow::Error::from)?;
                    futures::pin_mut!(stream);
                    let mut rows = Vec::new();
                    let mut bytes = 0usize;
                    while let Some(row) = stream.try_next().await.map_err(anyhow::Error::from)? {
                        bytes = bytes.saturating_add(row.raw_size_bytes());
                        if rows.len() >= MAX_RESULT_ROWS || bytes > MAX_RESULT_BYTES {
                            return Err(ResultTooLarge {
                                rows: rows.len() + 1,
                                bytes,
                            }
                            .into());
                        }
                        rows.push(row);
                    }
                    Ok(rows)
                })
                .await
            }
            .await;
            match result {
                Ok(rows) => return Ok(rows),
                Err(err) if attempt == 0 && is_connection_error(&err) => {
                    client = self.replace_dead(idx, &client).await?;
                }
                Err(err) => return Err(err),
            }
        }
        unreachable!("attempt loop returns on the second pass")
    }

    /// Execute a non-SELECT statement (INSERT/UPDATE/DELETE) using a prepared
    /// statement cache, returning the affected row count. Mirrors
    /// [`Self::query_cached`] for write statements. The retry-once on a
    /// dead connection assumes the statement is idempotent (the sole
    /// caller is an upsert); a lost response after commit re-applies
    /// harmlessly.
    pub async fn execute_cached(
        &self,
        sql: &str,
        params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    ) -> Result<u64> {
        let idx = self.next_slot()?;
        let mut client = Arc::clone(&*self.slots[idx].client.read().await);
        for attempt in 0..2 {
            let result = async {
                let stmt = self.prepare(idx, &client, sql).await?;
                bounded(self.deadline, "a statement", async {
                    client
                        .execute(&stmt, params)
                        .await
                        .map_err(anyhow::Error::from)
                })
                .await
            }
            .await;
            match result {
                Ok(affected) => return Ok(affected),
                Err(err) if attempt == 0 && is_connection_error(&err) => {
                    client = self.replace_dead(idx, &client).await?;
                }
                Err(err) => return Err(err),
            }
        }
        unreachable!("attempt loop returns on the second pass")
    }

    /// Number of connections in the pool.
    #[allow(dead_code)]
    pub fn size(&self) -> usize {
        self.slots.len()
    }

    /// Shared cross-message cache reference.
    pub fn global_cache(&self) -> Arc<GlobalDataCache> {
        Arc::clone(&self.global_cache)
    }
}

/// Cross-message cache key: (sql, batch_by_column) -> (key -> children)
type CacheKey = (String, String);

struct CacheEntry {
    children: HashMap<String, Vec<Value>>,
    inserted_at: Instant,
}

/// A TTL-based cache for DataLoader results that persists across messages.
/// When the same resolver SQL + batch_by pair is seen with the same keys,
/// cached results are returned instead of executing a new query.
/// Entry-count cap for the cross-message cache. Keys are
/// (resolver SQL, batch_by), so distinct entries are bounded by the
/// resolver config in practice; the cap keeps a config with very many
/// resolvers (or future dynamic SQL) from retaining entries forever —
/// expired entries were previously only removed by an `evict_expired`
/// nobody called.
const MAX_CACHE_ENTRIES: usize = 256;
/// Per-entry child-row cap: an entry larger than this is not cached
/// (the caller still gets its rows from the DataLoader). Matches
/// MAX_RESULT_ROWS, the most one query can return anyway.
const MAX_CACHED_CHILDREN: usize = MAX_RESULT_ROWS;

pub struct GlobalDataCache {
    inner: Mutex<HashMap<CacheKey, CacheEntry>>,
    ttl: Duration,
}

impl GlobalDataCache {
    pub fn new(ttl: Duration) -> Self {
        Self {
            inner: Mutex::new(HashMap::new()),
            ttl,
        }
    }

    /// Look up cached children for the given (sql, batch_by, keys) tuple.
    /// Returns `Some` only if all keys are present and the entry is not expired.
    pub fn get(
        &self,
        sql: &str,
        batch_by: &str,
        keys: &[String],
    ) -> Option<HashMap<String, Vec<Value>>> {
        let cache = self.inner.lock().unwrap();
        let entry = cache.get(&(sql.to_string(), batch_by.to_string()))?;
        if entry.inserted_at.elapsed() > self.ttl {
            return None;
        }
        let result: HashMap<_, _> = keys
            .iter()
            .filter_map(|k| entry.children.get(k).map(|v| (k.clone(), v.clone())))
            .collect();
        if result.len() == keys.len() {
            Some(result)
        } else {
            None
        }
    }

    /// Insert children for the given (sql, batch_by) into the cache.
    pub fn insert(&self, sql: &str, batch_by: &str, children: HashMap<String, Vec<Value>>) {
        if children.values().map(Vec::len).sum::<usize>() > MAX_CACHED_CHILDREN {
            return;
        }
        let mut cache = self.inner.lock().unwrap();
        let key = (sql.to_string(), batch_by.to_string());
        if !cache.contains_key(&key) && cache.len() >= MAX_CACHE_ENTRIES {
            cache.retain(|_, entry| entry.inserted_at.elapsed() < self.ttl);
            while cache.len() >= MAX_CACHE_ENTRIES {
                let oldest = cache
                    .iter()
                    .min_by_key(|(_, entry)| entry.inserted_at)
                    .map(|(k, _)| k.clone());
                match oldest {
                    Some(k) => {
                        cache.remove(&k);
                    }
                    None => break,
                }
            }
        }
        cache.insert(
            key,
            CacheEntry {
                children,
                inserted_at: Instant::now(),
            },
        );
    }

    /// Remove expired entries.
    #[allow(dead_code)]
    pub fn evict_expired(&self) {
        let mut cache = self.inner.lock().unwrap();
        cache.retain(|_, entry| entry.inserted_at.elapsed() < self.ttl);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn global_cache_hit() {
        let cache = GlobalDataCache::new(Duration::from_secs(60));
        let mut children = HashMap::new();
        children.insert("key1".to_string(), vec![Value::String("val1".into())]);
        children.insert("key2".to_string(), vec![Value::String("val2".into())]);
        cache.insert("SELECT * FROM t WHERE id = ANY($1)", "id", children);

        let result = cache.get(
            "SELECT * FROM t WHERE id = ANY($1)",
            "id",
            &["key1".to_string(), "key2".to_string()],
        );
        assert!(result.is_some());
        let map = result.unwrap();
        assert_eq!(map.len(), 2);
    }

    #[test]
    fn global_cache_miss_key_not_found() {
        let cache = GlobalDataCache::new(Duration::from_secs(60));
        let mut children = HashMap::new();
        children.insert("key1".to_string(), vec![]);
        cache.insert("SELECT * FROM t WHERE id = ANY($1)", "id", children);

        let result = cache.get(
            "SELECT * FROM t WHERE id = ANY($1)",
            "id",
            &["missing".to_string()],
        );
        assert!(result.is_none());
    }

    #[test]
    fn global_cache_miss_different_sql() {
        let cache = GlobalDataCache::new(Duration::from_secs(60));
        cache.insert("SELECT * FROM t1", "id", HashMap::new());

        let result = cache.get("SELECT * FROM t2", "id", &["key1".to_string()]);
        assert!(result.is_none());
    }

    #[test]
    fn global_cache_evict_expired() {
        let cache = GlobalDataCache::new(Duration::from_secs(0)); // TTL = 0 → immediate expiry
        cache.insert("SELECT * FROM t", "id", HashMap::new());

        // Small sleep to let time pass
        std::thread::sleep(Duration::from_millis(10));

        let result = cache.get("SELECT * FROM t", "id", &["key".to_string()]);
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn pool_deadline_fires_and_classifies_as_connection_error() {
        let err = bounded(Duration::from_millis(10), "a query", async {
            std::future::pending::<Result<()>>().await
        })
        .await
        .unwrap_err();
        assert!(is_connection_error(&err), "{err:#}");
        assert!(!is_connection_error(&anyhow::anyhow!(
            "relation \"nope\" does not exist"
        )));
    }

    /// A pool slot whose backend dies (server restart, terminated
    /// backend) must not stay in rotation failing every Nth query:
    /// the next query reconnects, re-prepares (the cached statement
    /// belonged to the dead client), and succeeds. Run when
    /// PGX_TEST_TARGET_URL is set.
    #[tokio::test]
    async fn pool_reconnects_after_backend_termination() {
        let Ok(url) = std::env::var("PGX_TEST_TARGET_URL") else {
            return;
        };
        let pool = QueryConn::connect_with_size(&url, false, 1).await.unwrap();
        let rows = pool
            .query_cached("SELECT pg_backend_pid()", &[])
            .await
            .unwrap();
        let pid: i32 = rows[0].get(0);

        let (admin, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
            .await
            .expect("connect PGX_TEST_TARGET_URL");
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let killed: bool = admin
            .query_one("SELECT pg_terminate_backend($1)", &[&pid])
            .await
            .unwrap()
            .get(0);
        assert!(killed);

        // Same SQL, so the statement cache is exercised: it must have
        // been invalidated with the dead client, not handed to the
        // replacement.
        let rows = pool
            .query_cached("SELECT pg_backend_pid()", &[])
            .await
            .unwrap();
        let new_pid: i32 = rows[0].get(0);
        assert_ne!(new_pid, pid);
    }

    #[test]
    fn global_cache_refuses_oversize_entry() {
        let cache = GlobalDataCache::new(Duration::from_secs(60));
        let mut children = HashMap::new();
        children.insert("k".to_string(), vec![Value::Null; MAX_CACHED_CHILDREN + 1]);
        cache.insert("SELECT big", "id", children);
        assert!(cache.get("SELECT big", "id", &["k".to_string()]).is_none());
        // At the cap it caches.
        let mut children = HashMap::new();
        children.insert("k".to_string(), vec![Value::Null; MAX_CACHED_CHILDREN]);
        cache.insert("SELECT big", "id", children);
        assert!(cache.get("SELECT big", "id", &["k".to_string()]).is_some());
    }

    #[test]
    fn global_cache_evicts_oldest_past_entry_cap() {
        let cache = GlobalDataCache::new(Duration::from_secs(60));
        for i in 0..=MAX_CACHE_ENTRIES {
            let mut children = HashMap::new();
            children.insert("k".to_string(), vec![Value::from(i)]);
            cache.insert(&format!("SELECT {i}"), "id", children);
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(cache.get("SELECT 0", "id", &["k".to_string()]).is_none());
        assert!(cache
            .get(
                &format!("SELECT {MAX_CACHE_ENTRIES}"),
                "id",
                &["k".to_string()]
            )
            .is_some());
    }

    /// A resolver result past the row/byte cap must fail loud at the
    /// cap (not collect whole, not truncate silently), must not be
    /// retried as a connection error, and the pooled connection must
    /// stay usable afterwards. Run when PGX_TEST_TARGET_URL is set.
    #[tokio::test]
    async fn pool_result_cap_env_gated() {
        let Ok(url) = std::env::var("PGX_TEST_TARGET_URL") else {
            return;
        };
        let pool = QueryConn::connect_with_size(&url, false, 1).await.unwrap();
        let err = pool
            .query_cached(
                &format!("SELECT generate_series(1, {})", MAX_RESULT_ROWS + 1),
                &[],
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("in-memory cap"), "{err:#}");
        assert!(!is_connection_error(&err));
        // Byte cap: few rows, each ~100 KiB raw.
        let err = pool
            .query_cached(
                "SELECT repeat('x', 102400) FROM generate_series(1, 1000)",
                &[],
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("in-memory cap"), "{err:#}");
        // Same single-slot pool still answers after both refusals.
        let rows = pool.query_cached("SELECT 1", &[]).await.unwrap();
        assert_eq!(rows.len(), 1);
    }
}
