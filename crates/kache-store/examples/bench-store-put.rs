//! Concurrent put benchmark for the local store index.
//! Usage: bench-store-put DIR THREADS PUTS SIZE_BYTES [deferred:0|1] [shards:1]

use kache_store::config::{Config, DEFAULT_INDEX_SHARDS, IndexMode};
use kache_store::{ArtifactPolicy, ArtifactStore};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

struct BenchPolicy;

impl ArtifactPolicy for BenchPolicy {
    fn allow_hardlink(name: &str) -> bool {
        name.ends_with(".rlib")
    }
    fn allow_empty(_name: &str, _kinds: &[String]) -> bool {
        false
    }
    fn emit_kind(_name: &str) -> Option<&'static str> {
        None
    }
    fn stable_after_store(_name: &str) -> bool {
        true
    }
}

type Store = ArtifactStore<BenchPolicy>;

fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let dir = PathBuf::from(&args[1]);
    let threads: usize = args[2].parse()?;
    let puts: usize = args[3].parse()?;
    let size: usize = args[4].parse()?;
    let deferred: bool = args.get(5).map(|v| v == "1").unwrap_or(false);
    let shards: usize = args
        .get(6)
        .map(|v| v.parse())
        .transpose()?
        .unwrap_or(DEFAULT_INDEX_SHARDS);
    std::fs::create_dir_all(&dir)?;
    let config = Config {
        cache_dir: dir.clone(),
        max_size: 8 * 1024 * 1024 * 1024,
        gc_evict_shared: false,
        held_bytes_budget: Default::default(),
        upload_spool_max_jobs: 65_536,
        deferred_durability: deferred,
        index_mode: IndexMode::Conservative,
        index_busy_timeout_ms: 5000,
        index_lock_attempts: 3,
        index_lock_backoff_ms: 20,
        max_entries: 0,
        max_entry_bytes: 0,
        index_shards: shards,
    };
    let config = Arc::new(config);
    let sources = dir.join("sources");
    std::fs::create_dir_all(&sources)?;
    let ok = Arc::new(AtomicU64::new(0));
    let err = Arc::new(AtomicU64::new(0));
    let bytes = Arc::new(AtomicU64::new(0));
    let start = Instant::now();
    let mut handles = Vec::new();
    for t in 0..threads {
        let config = Arc::clone(&config);
        let ok = Arc::clone(&ok);
        let err = Arc::clone(&err);
        let bytes = Arc::clone(&bytes);
        let sources = sources.clone();
        handles.push(std::thread::spawn(move || {
            let store = Store::open(&*config).unwrap();
            for i in 0..puts {
                let key = format!("key-{t}-{i}");
                let path = sources.join(format!("{key}.rlib"));
                let mut data = vec![0u8; size];
                let seed = (t * 131 + i * 17) as u8;
                data[0] = seed;
                data[size - 1] = seed ^ 0x5a;
                std::fs::write(&path, &data).unwrap();
                let outputs = vec![(path.clone(), format!("lib{key}.rlib"))];
                match store.put(
                    &key,
                    "bench_crate",
                    &["lib".to_string()],
                    &[],
                    "x86_64-unknown-linux-gnu",
                    "dev",
                    &outputs,
                    "",
                    "",
                ) {
                    Ok(_) => {
                        ok.fetch_add(1, Ordering::Relaxed);
                        bytes.fetch_add(size as u64, Ordering::Relaxed);
                    }
                    Err(e) => {
                        err.fetch_add(1, Ordering::Relaxed);
                        if err.load(Ordering::Relaxed) <= 5 {
                            eprintln!("put error: {e:#}");
                        }
                    }
                }
                let _ = std::fs::remove_file(&path);
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let elapsed = start.elapsed().as_secs_f64();
    let total = (threads * puts) as f64;
    let ok_n = ok.load(Ordering::Relaxed);
    let err_n = err.load(Ordering::Relaxed);
    println!(
        "{{\"threads\":{threads},\"puts_per_thread\":{puts},\"size_bytes\":{size},\"deferred\":{deferred},\"shards\":{shards},\"ok\":{ok_n},\"err\":{err_n},\"elapsed_s\":{elapsed:.3},\"puts_per_s\":{:.1},\"mb_per_s\":{:.1},\"entries\":{}}}",
        total / elapsed,
        bytes.load(Ordering::Relaxed) as f64 / 1e6 / elapsed,
        Store::open(&*config)?.entry_count()?
    );
    Ok(())
}
