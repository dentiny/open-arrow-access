use super::error;
use open_arrow_access_core::Result;
use std::path::PathBuf;

/// cache_httpfs policy shared by a DuckDB database and its cloned connections.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CachePolicy {
    /// Cache remote blocks in memory, bounded by `block_size * max_blocks` bytes.
    InMemory { block_size: u64, max_blocks: u64 },
    /// Cache remote blocks on disk, with an optional memory read-through cache.
    OnDisk {
        /// Caller-owned cache directory, retained after connections close.
        /// None uses the connection-owned temporary cache directory.
        directory: Option<PathBuf>,
        block_size: u64,
        /// Number of memory blocks above the disk cache; zero disables this layer.
        max_in_memory_blocks: u64,
        /// Trigger disk eviction below this free-space threshold, in bytes.
        /// Zero retains cache_httpfs's default 5% free-space reservation.
        /// This is not a maximum cache-directory size.
        min_free_disk_bytes: u64,
    },
}

impl Default for CachePolicy {
    /// A 128 MiB memory cache using 512 KiB blocks.
    fn default() -> Self {
        Self::InMemory {
            block_size: 524288,
            max_blocks: 256,
        }
    }
}

impl CachePolicy {
    /// Disk caching with the extension's default block size, 128 MiB memory
    /// read-through cache, and default free-space reservation.
    pub const fn on_disk() -> Self {
        Self::OnDisk {
            directory: None,
            block_size: 524288,
            max_in_memory_blocks: 256,
            min_free_disk_bytes: 0,
        }
    }

    /// Validate block sizes, memory capacities and directory before opening a connection.
    /// Disk mode permits zero memory blocks to disable its read-through cache.
    pub fn validate(&self) -> Result<()> {
        self.to_wrapper().validate().map_err(error::cache_config)
    }

    pub(super) fn to_wrapper(&self) -> duckdb_session_wrapper::CachePolicy {
        match self {
            Self::InMemory {
                block_size,
                max_blocks,
            } => duckdb_session_wrapper::CachePolicy::InMemory {
                block_size: *block_size,
                max_blocks: *max_blocks,
            },
            Self::OnDisk {
                directory,
                block_size,
                max_in_memory_blocks,
                min_free_disk_bytes,
            } => duckdb_session_wrapper::CachePolicy::OnDisk {
                directory: directory.clone(),
                block_size: *block_size,
                max_in_memory_blocks: *max_in_memory_blocks,
                min_free_disk_bytes: *min_free_disk_bytes,
            },
        }
    }
}
