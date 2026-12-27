use std::path::PathBuf;

/// How a size budget treats the bytes a live build output still holds:
/// blobs whose last store reference an entry holds while a target directory
/// hardlinks or clones them too. This decides whether those bytes count
/// toward `max_size`. An entry that also owns private blobs can be evicted
/// under either policy.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HeldBytesBudget {
    /// Left out (kunobi-ninja/kache#1206): a sweep stops once the rest of
    /// the store is under its target, so the store can stay over `max_size`
    /// by what build outputs hold.
    #[default]
    LeftOut,
    /// Counted: a sweep includes held bytes in its target and evicts other
    /// eligible entries. Protected entries can leave it above `max_size`.
    Counted,
}

impl HeldBytesBudget {
    /// `[cache] count_held_in_max_size`.
    pub fn from_count_held_in_max_size(counted: bool) -> Self {
        if counted {
            Self::Counted
        } else {
            Self::LeftOut
        }
    }

    /// The part of `held` bytes the budget leaves out.
    pub fn left_out(self, held: u64) -> u64 {
        match self {
            Self::LeftOut => held,
            Self::Counted => 0,
        }
    }
}

/// Performance policy for the local SQLite index.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum IndexMode {
    /// Follow Kache's recommended policy. Currently resolves to conservative.
    #[default]
    Auto,
    /// Keep the established WAL + NORMAL policy.
    Conservative,
    /// Disable index fsync for storage discarded with the job.
    Off,
}

/// A concrete index policy after resolving the automatic mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResolvedIndexMode {
    Conservative,
    Off,
}

impl IndexMode {
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "auto" => Some(Self::Auto),
            "conservative" => Some(Self::Conservative),
            "off" => Some(Self::Off),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Conservative => "conservative",
            Self::Off => "off",
        }
    }

    pub fn resolve(self) -> ResolvedIndexMode {
        match self {
            Self::Auto | Self::Conservative => ResolvedIndexMode::Conservative,
            Self::Off => ResolvedIndexMode::Off,
        }
    }
}

impl ResolvedIndexMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Conservative => "conservative",
            Self::Off => "off",
        }
    }

    pub fn pragma_value(self) -> &'static str {
        match self {
            Self::Conservative => "NORMAL",
            Self::Off => "OFF",
        }
    }
}

/// Options needed by local storage; remote and compiler settings stay with the caller.
#[derive(Clone, Debug)]
pub struct Config {
    pub cache_dir: PathBuf,
    pub max_size: u64,
    pub gc_evict_shared: bool,
    /// Whether bytes a build output still holds count toward `max_size`.
    pub held_bytes_budget: HeldBytesBudget,
    pub upload_spool_max_jobs: usize,
    /// Store new entries without an fsync on the build path and flush them
    /// later; a hit on an entry still pending verifies its bytes first.
    pub deferred_durability: bool,
    pub index_mode: IndexMode,
    /// SQLite `busy_timeout` for the index writer, in milliseconds. Zero
    /// leaves SQLite's default (no wait).
    pub index_busy_timeout_ms: u64,
    /// Attempts at `BEGIN IMMEDIATE` while the write lock stays busy. One
    /// attempt means no retry beyond the busy timeout.
    pub index_lock_attempts: u32,
    /// Base delay between lock retries, in milliseconds; doubles per retry
    /// with jitter and is capped at one second.
    pub index_lock_backoff_ms: u64,
    /// Maximum committed entries the store admits; `0` is unlimited.
    pub max_entries: u64,
    /// Maximum bytes one entry may hold; `0` is unlimited.
    pub max_entry_bytes: u64,
    /// Number of local SQLite index shards, `1..=MAX_INDEX_SHARDS`. One keeps
    /// the single `index.db`; more split entries and blobs by cache-key hash
    /// across independent writer locks. Default 8.
    pub index_shards: usize,
}

/// Default [`Config::index_shards`]. Measured best overall in concurrent put
/// benchmarks: 4-8 shards remove the single-writer bottleneck without the
/// open-file and checkpoint overhead that makes 32 shards regress.
pub const DEFAULT_INDEX_SHARDS: usize = 8;

/// Upper bound for [`Config::index_shards`]. Each shard is a separate SQLite
/// connection and WAL, so more than this only multiplies open files and
/// checkpoint work without reducing contention.
pub const MAX_INDEX_SHARDS: usize = 64;

impl From<&Config> for Config {
    fn from(config: &Config) -> Self {
        config.clone()
    }
}

impl Config {
    pub fn store_dir(&self) -> PathBuf {
        self.cache_dir.join("store")
    }

    pub fn upload_spool_dir(&self) -> PathBuf {
        self.cache_dir.join("upload-queue")
    }

    pub fn index_db_path(&self) -> PathBuf {
        self.cache_dir.join("index.db")
    }

    /// Effective shard count, clamped to the supported range.
    pub fn effective_index_shards(&self) -> usize {
        self.index_shards.clamp(1, MAX_INDEX_SHARDS)
    }

    /// Path of one index shard. Shard 0 keeps the historical `index.db` path;
    /// extra shards sit beside it as `index.db.shard-<n>`.
    pub fn index_db_path_for_shard(&self, shard: usize) -> PathBuf {
        if shard == 0 {
            self.index_db_path()
        } else {
            self.cache_dir.join(format!("index.db.shard-{shard}"))
        }
    }

    pub fn index_db_paths(&self) -> Vec<PathBuf> {
        (0..self.effective_index_shards())
            .map(|shard| self.index_db_path_for_shard(shard))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn held_bytes_are_excluded_by_default_and_counting_is_explicit() {
        assert_eq!(HeldBytesBudget::default(), HeldBytesBudget::LeftOut);
        assert_eq!(
            HeldBytesBudget::from_count_held_in_max_size(false),
            HeldBytesBudget::LeftOut
        );
        assert_eq!(
            HeldBytesBudget::from_count_held_in_max_size(true),
            HeldBytesBudget::Counted
        );
    }

    #[test]
    fn held_byte_accounting_leaves_out_only_the_selected_amount() {
        for held in [0, 137] {
            assert_eq!(HeldBytesBudget::LeftOut.left_out(held), held);
            assert_eq!(HeldBytesBudget::Counted.left_out(held), 0);
        }
    }

    #[test]
    fn index_mode_parses_each_mode_and_rejects_the_rest() {
        for (value, expected) in [
            ("auto", IndexMode::Auto),
            (" AUTO ", IndexMode::Auto),
            ("conservative", IndexMode::Conservative),
            (" Conservative ", IndexMode::Conservative),
            ("off", IndexMode::Off),
            (" OFF ", IndexMode::Off),
        ] {
            assert_eq!(IndexMode::parse(value), Some(expected), "{value:?}");
        }
        for value in ["", "  ", "normal", "full", "fast", "0"] {
            assert_eq!(IndexMode::parse(value), None, "{value:?}");
        }
        assert_eq!(IndexMode::default(), IndexMode::Auto);
    }

    #[test]
    fn index_modes_resolve_to_the_expected_sqlite_policy() {
        for (mode, configured, effective, pragma) in [
            (IndexMode::Auto, "auto", "conservative", "NORMAL"),
            (
                IndexMode::Conservative,
                "conservative",
                "conservative",
                "NORMAL",
            ),
            (IndexMode::Off, "off", "off", "OFF"),
        ] {
            assert_eq!(mode.as_str(), configured);
            assert_eq!(mode.resolve().as_str(), effective);
            assert_eq!(mode.resolve().pragma_value(), pragma);
        }
        assert_eq!(IndexMode::Auto.resolve(), ResolvedIndexMode::Conservative);
        assert_eq!(
            IndexMode::Conservative.resolve(),
            ResolvedIndexMode::Conservative
        );
        assert_eq!(IndexMode::Off.resolve(), ResolvedIndexMode::Off);
    }

    #[test]
    fn store_paths_belong_to_the_selected_cache_and_have_separate_names() {
        let paths = |config: &Config| {
            [
                config.store_dir(),
                config.upload_spool_dir(),
                config.index_db_path(),
            ]
        };
        let first = Config {
            cache_dir: PathBuf::from("first cache"),
            max_size: 1,
            gc_evict_shared: false,
            held_bytes_budget: HeldBytesBudget::default(),
            upload_spool_max_jobs: 2,
            deferred_durability: false,
            index_mode: IndexMode::default(),
            index_busy_timeout_ms: 5000,
            index_lock_attempts: 3,
            index_lock_backoff_ms: 20,
            max_entries: 0,
            max_entry_bytes: 0,
            index_shards: 1,
        };
        let second = Config {
            cache_dir: PathBuf::from("second/cache"),
            ..first.clone()
        };
        let first_paths = paths(&first);
        for config in [&first, &second] {
            let selected = paths(config);
            for (index, path) in selected.iter().enumerate() {
                assert_eq!(path.parent(), Some(config.cache_dir.as_path()));
                assert!(path.file_name().is_some());
                assert!(!selected[..index].contains(path));
            }
        }
        assert_eq!(
            paths(&first),
            first_paths,
            "resolving a second cache cannot change the first"
        );
        assert!(
            paths(&second)
                .iter()
                .all(|path| !first_paths.contains(path))
        );
    }

    #[test]
    fn index_shards_clamp_and_name_extra_shards_beside_the_main_index() {
        let base = Config {
            cache_dir: PathBuf::from("cache"),
            max_size: 1,
            gc_evict_shared: false,
            held_bytes_budget: HeldBytesBudget::default(),
            upload_spool_max_jobs: 2,
            deferred_durability: false,
            index_mode: IndexMode::default(),
            index_busy_timeout_ms: 5000,
            index_lock_attempts: 3,
            index_lock_backoff_ms: 20,
            max_entries: 0,
            max_entry_bytes: 0,
            index_shards: 0,
        };
        assert_eq!(base.effective_index_shards(), 1);
        assert_eq!(base.index_db_paths(), vec![base.index_db_path()]);

        let sharded = Config {
            index_shards: 4,
            ..base.clone()
        };
        assert_eq!(sharded.effective_index_shards(), 4);
        assert_eq!(sharded.index_db_path_for_shard(0), sharded.index_db_path());
        assert_eq!(
            sharded.index_db_path_for_shard(2),
            PathBuf::from("cache/index.db.shard-2")
        );
        assert_eq!(sharded.index_db_paths().len(), 4);

        let capped = Config {
            index_shards: MAX_INDEX_SHARDS + 10,
            ..base
        };
        assert_eq!(capped.effective_index_shards(), MAX_INDEX_SHARDS);
    }
}
