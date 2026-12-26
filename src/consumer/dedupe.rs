use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tracing::warn;

/// Hard ceiling on remembered ids across both generations. TTL alone does
/// not bound memory: entries accumulate at message rate × TTL (the default
/// 900 s at 10k msg/s is 9M ids), so a busy or hostile producer could grow
/// this cache without limit inside one TTL window.
pub const MAX_ENTRIES: usize = 500_000;

/// Ids longer than this are not recorded. A message id is a header/key value
/// inside the 64 MiB broker-message cap, so without a length bound a single
/// entry could retain megabytes; legitimate ids (UUIDs, event ids) are far
/// shorter. Unrecorded ids simply never dedupe — redeliveries reprocess,
/// which the idempotent sink keys still absorb.
pub const MAX_ID_BYTES: usize = 1024;

/// In-memory, TTL- and count-bounded set of recently seen message ids.
///
/// Used by `consume --idempotent` to skip redelivered messages. The cache is
/// per-process. Two generations (current + previous) bound the count without
/// an eviction queue: when the current generation fills, it becomes the
/// previous one and the older generation is dropped whole. An id therefore
/// survives at least one full generation of newer ids, and at most the TTL;
/// under sustained high rate the effective dedupe window shrinks below the
/// TTL instead of memory growing — a rotation is logged when it happens.
pub struct DedupCache {
    ttl: Duration,
    /// Per-generation capacity; total entries stay ≤ 2× this.
    generation_cap: usize,
    inner: Mutex<Generations>,
}

#[derive(Default)]
struct Generations {
    current: HashMap<String, Instant>,
    previous: HashMap<String, Instant>,
}

impl DedupCache {
    pub fn new(ttl: Duration) -> Arc<Self> {
        Self::with_capacity(ttl, MAX_ENTRIES)
    }

    /// `max_entries` is the total ceiling across both generations.
    pub fn with_capacity(ttl: Duration, max_entries: usize) -> Arc<Self> {
        Arc::new(Self {
            ttl,
            generation_cap: (max_entries / 2).max(1),
            inner: Mutex::new(Generations::default()),
        })
    }

    /// Whether `id` is currently recorded and not yet expired.
    pub async fn contains(&self, id: &str) -> bool {
        if id.len() > MAX_ID_BYTES {
            return false;
        }
        let mut inner = self.inner.lock().await;
        let Generations { current, previous } = &mut *inner;
        for generation in [current, previous] {
            match generation.get(id) {
                Some(seen) if seen.elapsed() <= self.ttl => return true,
                Some(_) => {
                    generation.remove(id);
                }
                None => {}
            }
        }
        false
    }

    /// Record `id` as seen, starting its TTL.
    pub async fn record(&self, id: &str) {
        if id.len() > MAX_ID_BYTES {
            return;
        }
        let mut inner = self.inner.lock().await;
        if !inner.current.contains_key(id) && inner.current.len() >= self.generation_cap {
            let dropped = inner.previous.len();
            inner.previous = std::mem::take(&mut inner.current);
            if dropped > 0 {
                warn!(
                    dropped,
                    generation_cap = self.generation_cap,
                    "dedupe cache full: oldest generation evicted, effective dedupe window is below the TTL at this message rate"
                );
            }
        }
        inner.current.insert(id.to_string(), Instant::now());
    }

    /// Drop all entries whose TTL has elapsed.
    pub async fn expire(&self) {
        let mut inner = self.inner.lock().await;
        inner.current.retain(|_, seen| seen.elapsed() <= self.ttl);
        inner.previous.retain(|_, seen| seen.elapsed() <= self.ttl);
    }
}

/// Background task that periodically sweeps expired entries so the cache stays
/// bounded even for ids that are never seen again.
pub fn spawn_dedup_sweeper(cache: Arc<DedupCache>, interval: Duration) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        loop {
            ticker.tick().await;
            cache.expire().await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn records_and_reports_seen_ids() {
        let cache = DedupCache::new(Duration::from_secs(60));
        assert!(!cache.contains("msg-1").await);
        cache.record("msg-1").await;
        assert!(cache.contains("msg-1").await);
    }

    #[tokio::test]
    async fn expired_ids_are_reported_as_not_seen() {
        let cache = DedupCache::new(Duration::from_millis(50));
        cache.record("msg-1").await;
        assert!(cache.contains("msg-1").await);
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(!cache.contains("msg-1").await);
    }

    #[tokio::test]
    async fn expire_removes_only_stale_entries() {
        let cache = DedupCache::new(Duration::from_millis(50));
        cache.record("stale").await;
        tokio::time::sleep(Duration::from_millis(80)).await;
        cache.record("fresh").await;
        cache.expire().await;
        assert!(!cache.contains("stale").await);
        assert!(cache.contains("fresh").await);
    }

    #[tokio::test]
    async fn record_refreshes_an_existing_id() {
        let cache = DedupCache::new(Duration::from_millis(50));
        cache.record("msg-1").await;
        tokio::time::sleep(Duration::from_millis(30)).await;
        cache.record("msg-1").await;
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(cache.contains("msg-1").await);
    }

    #[tokio::test]
    async fn count_is_capped_by_generation_rotation() {
        // Total cap 4 = 2 per generation.
        let cache = DedupCache::with_capacity(Duration::from_secs(60), 4);
        for id in ["a", "b", "c", "d"] {
            cache.record(id).await;
        }
        // a,b rotated into previous; c,d current — all still remembered.
        for id in ["a", "b", "c", "d"] {
            assert!(cache.contains(id).await, "{id}");
        }
        cache.record("e").await;
        // Second rotation drops a,b whole; the rest survive.
        assert!(!cache.contains("a").await);
        assert!(!cache.contains("b").await);
        for id in ["c", "d", "e"] {
            assert!(cache.contains(id).await, "{id}");
        }
        let inner = cache.inner.lock().await;
        assert!(inner.current.len() + inner.previous.len() <= 4);
    }

    #[tokio::test]
    async fn re_recording_a_previous_generation_id_keeps_it_alive() {
        let cache = DedupCache::with_capacity(Duration::from_secs(60), 4);
        for id in ["a", "b", "c"] {
            cache.record(id).await;
        }
        // a is in previous now; recording it again pulls it into current,
        // so the next rotation drops b but not a.
        cache.record("a").await;
        cache.record("d").await;
        assert!(cache.contains("a").await);
        assert!(!cache.contains("b").await);
    }

    #[tokio::test]
    async fn oversize_ids_are_never_recorded() {
        let cache = DedupCache::new(Duration::from_secs(60));
        let huge = "x".repeat(MAX_ID_BYTES + 1);
        cache.record(&huge).await;
        assert!(!cache.contains(&huge).await);
        assert!(cache.inner.lock().await.current.is_empty());
        let at_cap = "y".repeat(MAX_ID_BYTES);
        cache.record(&at_cap).await;
        assert!(cache.contains(&at_cap).await);
    }
}
