use field_types::FieldName;
use serde::Deserialize;

pub const DEFAULT_CACHE_CAPACITY: u64 = 30;
/// Default cap on the time a request adding a graph waits for a flush, in milliseconds (see
/// `max_flush_wait_ms`).
pub const DEFAULT_MAX_FLUSH_WAIT_MS: u64 = 30_000;

#[derive(Debug, Deserialize, PartialEq, Clone, serde::Serialize, FieldName)]
pub struct CacheConfig {
    pub capacity: u64,
    /// Maximum time in milliseconds a request that adds a graph waits for a flush to finish when
    /// the cache is over its capacity; after that the request fails. Defaults to
    /// `DEFAULT_MAX_FLUSH_WAIT_MS`; `None` means no limit: the request waits as long as the flush
    /// takes.
    pub max_flush_wait_ms: Option<u64>,
    /// Serve every graph read-only: reads skip per-access segment locking entirely and
    /// graph mutations fail. For deployments whose workload has no updates.
    pub read_only: bool,
    /// Serve only the graphs at these paths (relative to the work dir, e.g. `ns/graph`)
    /// read-only, leaving every other graph writable. When set, supersedes `read_only`.
    pub read_only_graphs: Option<Vec<String>>,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            capacity: DEFAULT_CACHE_CAPACITY,
            max_flush_wait_ms: Some(DEFAULT_MAX_FLUSH_WAIT_MS),
            read_only: false,
            read_only_graphs: None,
        }
    }
}
