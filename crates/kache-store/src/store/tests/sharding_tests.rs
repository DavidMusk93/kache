use super::*;

fn home_shard(key: &str, count: usize) -> usize {
    let digest = blake3::hash(key.as_bytes());
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&digest.as_bytes()[..8]);
    (u64::from_le_bytes(bytes) as usize) % count
}

fn key_for_shard(tag: &str, count: usize, shard: usize) -> String {
    for salt in 0u64.. {
        let key = blake3::hash(format!("{tag}-{salt}").as_bytes())
            .to_hex()
            .to_string();
        if home_shard(&key, count) == shard {
            return key;
        }
    }
    unreachable!("a home shard is always reachable")
}

fn sharded_config(dir: &Path, shards: usize) -> Config {
    Config {
        index_shards: shards,
        ..test_config(dir)
    }
}

fn put_entry(
    store: &Store,
    dir: &Path,
    key: &str,
    crate_name: &str,
    body: &[u8],
    compile_time_ms: u64,
) -> PathBuf {
    let source = dir.join(format!("{key}.out"));
    // A snapshot publish may make the source inode read-only through its blob
    // hardlink; unlink the old path so a republish writes a fresh inode.
    let _ = fs::remove_file(&source);
    fs::write(&source, body).unwrap();
    store
        .put_with_compile_time(
            key,
            crate_name,
            &["lib".into()],
            &[],
            "x86_64-unknown-linux-gnu",
            "dev",
            &[(source.clone(), "lib.rlib".into())],
            "",
            "",
            compile_time_ms,
            crate::store::PutSource::Snapshot,
        )
        .unwrap();
    source
}

fn shard_row_count(store: &Store, shard: usize, table: &str) -> i64 {
    store
        .shard_conn(shard)
        .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
            row.get(0)
        })
        .unwrap()
}

fn shard_entry_count(store: &Store, shard: usize, key: &str) -> i64 {
    store
        .shard_conn(shard)
        .query_row(
            "SELECT count(*) FROM entries WHERE cache_key = ?1",
            params![key],
            |row| row.get(0),
        )
        .unwrap()
}

fn shard_blob_refcount(store: &Store, shard: usize, hash: &str) -> Option<i64> {
    store
        .shard_conn(shard)
        .query_row(
            "SELECT refcount FROM blobs WHERE hash = ?1",
            params![hash],
            |row| row.get(0),
        )
        .optional()
        .unwrap()
}

#[test]
fn sharded_store_distributes_entries_and_serves_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let config = sharded_config(dir.path(), 4);
    let store = Store::open(&config).unwrap();

    for shard in [0usize, 1, 2, 3] {
        let path = config.index_db_path_for_shard(shard);
        assert!(path.is_file(), "shard {shard} db missing: {path:?}");
    }
    assert!(
        config
            .index_db_path_for_shard(1)
            .ends_with("index.db.shard-1")
    );
    assert!(config.index_db_path_for_shard(0).ends_with("index.db"));

    let mut keys = Vec::new();
    for shard in [0usize, 1, 2, 3] {
        let key = key_for_shard("roundtrip", 4, shard);
        assert_eq!(store.locate_shard_index(&key).unwrap(), shard);
        put_entry(&store, dir.path(), &key, "probe", key.as_bytes(), 10);
        keys.push((key, shard));
    }

    for (key, shard) in &keys {
        assert_eq!(
            shard_entry_count(&store, *shard, key),
            1,
            "entry must land on its home shard"
        );
        for other in 0..4 {
            if other != *shard {
                assert_eq!(shard_entry_count(&store, other, key), 0);
            }
        }
        assert!(store.contains(key));
        let meta = store.get(key).unwrap().unwrap();
        assert_eq!(meta.cache_key, *key);
        assert_eq!(meta.files[0].name, "lib.rlib");
    }
    assert_eq!(store.entry_count().unwrap(), 4);
    assert_eq!(store.list_entries("crate").unwrap().len(), 4);

    for (key, shard) in keys {
        store.remove_entry(&key).unwrap();
        assert!(!store.contains(&key));
        assert_eq!(shard_entry_count(&store, shard, &key), 0);
    }
    assert_eq!(store.entry_count().unwrap(), 0);
}

#[test]
fn sharded_store_keeps_shared_blob_until_the_last_shard_reference_is_removed() {
    let dir = tempfile::tempdir().unwrap();
    let config = sharded_config(dir.path(), 4);
    let store = Store::open(&config).unwrap();

    let first = key_for_shard("shared-a", 4, 0);
    let second = key_for_shard("shared-b", 4, 1);
    let body = b"shared payload across index shards";
    put_entry(&store, dir.path(), &first, "probe", body, 10);
    put_entry(&store, dir.path(), &second, "probe", body, 10);

    let hash = crate::file_hash::hash_file(&dir.path().join(format!("{first}.out"))).unwrap();
    let blob = store.blob_path(&hash);
    assert!(blob.is_file());
    assert_eq!(shard_blob_refcount(&store, 0, &hash), Some(1));
    assert_eq!(shard_blob_refcount(&store, 1, &hash), Some(1));
    assert_eq!(shard_blob_refcount(&store, 2, &hash), None);
    assert_eq!(store.physical_size().unwrap(), body.len() as u64);
    assert_eq!(store.blob_stats().unwrap().total_blobs, 1);

    store.remove_entry(&first).unwrap();
    assert!(blob.is_file(), "second shard still references the blob");
    assert_eq!(shard_blob_refcount(&store, 0, &hash), None);
    assert_eq!(shard_blob_refcount(&store, 1, &hash), Some(1));

    store.remove_entry(&second).unwrap();
    assert!(!blob.exists(), "last shard reference must unlink the blob");
    for shard in 0..4 {
        assert_eq!(shard_blob_refcount(&store, shard, &hash), None);
    }
    assert_eq!(store.physical_size().unwrap(), 0);
}

#[test]
fn sharded_store_evicts_entries_across_shards_and_records_shadow_evidence() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = sharded_config(dir.path(), 4);
    config.max_size = 450_000;
    let store = Store::open(&config).unwrap();

    let huge = key_for_shard("shadow-huge", 4, 0);
    let small = key_for_shard("shadow-small", 4, 1);
    let huge_src = put_entry(&store, dir.path(), &huge, "c", &vec![b'a'; 400_000], 60_000);
    let small_src = put_entry(&store, dir.path(), &small, "c", &vec![b'b'; 100_000], 7);
    store.remove_clone_for_test(&huge_src);
    store.remove_clone_for_test(&small_src);
    store.set_last_accessed_for_test(&huge, "-1 hour");
    store.set_last_accessed_for_test(&small, "-1 hour");

    let stats = store.evict().unwrap();
    assert_eq!(stats.entries_evicted, 1);
    assert!(!store.contains(&huge));
    assert!(
        store.contains(&small),
        "the live policy kept the small entry"
    );

    let recorded: Vec<(String, i64, i64)> = {
        let mut stmt = store
            .db
            .prepare("SELECT cache_key, size, compile_time_ms FROM shadow_victims")
            .unwrap();
        stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    };
    assert_eq!(recorded, vec![(small.clone(), 100_000, 7)]);

    let quiet = store.shadow_counterfactual().unwrap();
    assert_eq!(
        quiet.live,
        PolicyCost {
            evicted: 1,
            bytes: 400_000,
            demanded_compile_time_ms: 0,
        }
    );
    assert_eq!(
        quiet.shadow,
        PolicyCost {
            evicted: 1,
            bytes: 100_000,
            demanded_compile_time_ms: 0,
        }
    );

    assert!(store.get(&huge).unwrap().is_none());
    assert!(store.get(&small).unwrap().is_some());
    let used = store.shadow_counterfactual().unwrap();
    assert_eq!(used.live.demanded_compile_time_ms, 60_000);
    assert_eq!(used.shadow.demanded_compile_time_ms, 7);

    let now = crate::file_hash::unix_now();
    store
        .eviction_horizon_evidence(now + 60, 30)
        .expect("horizon evidence reads entries across all shards");
}

#[test]
fn sharded_store_orphan_sweep_consults_every_shard() {
    let dir = tempfile::tempdir().unwrap();
    let config = sharded_config(dir.path(), 4);
    let store = Store::open(&config).unwrap();

    let key = key_for_shard("orphan", 4, 2);
    let src = put_entry(&store, dir.path(), &key, "probe", b"referenced", 10);
    let referenced = crate::file_hash::hash_file(&src).unwrap();
    assert!(store.blob_path(&referenced).is_file());

    let orphan_hash = blake3::hash(b"orphan bytes").to_hex().to_string();
    let orphan = store.blob_path(&orphan_hash);
    fs::create_dir_all(orphan.parent().unwrap()).unwrap();
    fs::write(&orphan, b"orphan bytes").unwrap();

    let stats = store.sweep_orphan_blobs(Duration::ZERO).unwrap();
    assert!(stats.removed >= 1);
    assert!(!orphan.exists(), "orphan blob must be swept");
    assert!(store.blob_path(&referenced).is_file());
}

#[test]
fn sharded_store_reconciles_and_rebuilds_index_across_shards() {
    let dir = tempfile::tempdir().unwrap();
    let config = sharded_config(dir.path(), 4);
    let store = Store::open(&config).unwrap();

    let first = key_for_shard("reconcile-a", 4, 0);
    let second = key_for_shard("reconcile-b", 4, 2);
    put_entry(&store, dir.path(), &first, "probe", b"reconcile one", 10);
    put_entry(&store, dir.path(), &second, "probe", b"reconcile two", 10);

    assert_eq!(store.blob_index_drift().unwrap().total(), 0);
    assert!(store.blob_refcount_drift().unwrap().is_clean());

    // Corrupt one shard's mapping; drift must be reported and repaired.
    store
        .shard_conn(2)
        .execute(
            "DELETE FROM entry_blobs WHERE cache_key = ?1",
            params![second],
        )
        .unwrap();
    assert!(store.blob_index_drift().unwrap().total() > 0);
    let drift = store.reconcile_blob_index().unwrap();
    assert!(drift.total() > 0);
    assert_eq!(store.blob_index_drift().unwrap().total(), 0);
    assert!(store.blob_refcount_drift().unwrap().is_clean());

    // Drop every index row while keeping blobs and meta.json, then rebuild.
    for shard in 0..4 {
        store
            .shard_conn(shard)
            .execute_batch("DELETE FROM entries; DELETE FROM entry_blobs; DELETE FROM blobs;")
            .unwrap();
    }
    assert_eq!(store.entry_count().unwrap(), 0);
    let rebuilt = store.rebuild_index_from_store().unwrap();
    assert_eq!(rebuilt.entries_rebuilt, 2);
    assert_eq!(rebuilt.entries_skipped, 0);
    assert_eq!(store.entry_count().unwrap(), 2);
    assert_eq!(shard_entry_count(&store, 0, &first), 1);
    assert_eq!(shard_entry_count(&store, 2, &second), 1);
    assert!(store.get(&first).unwrap().is_some());
    assert!(store.get(&second).unwrap().is_some());
    assert_eq!(store.blob_index_drift().unwrap().total(), 0);

    // Idempotent: a second rebuild adds no refcounts.
    let again = store.rebuild_index_from_store().unwrap();
    assert_eq!(again.entries_rebuilt, 0);
    assert!(store.blob_refcount_drift().unwrap().is_clean());
}

#[test]
fn legacy_shard_zero_rows_resolve_after_enabling_shards() {
    let dir = tempfile::tempdir().unwrap();
    let single = Store::open(test_config(dir.path())).unwrap();
    let key = key_for_shard("legacy", 4, 3);
    let src = put_entry(&single, dir.path(), &key, "probe", b"legacy row", 10);
    let hash = crate::file_hash::hash_file(&src).unwrap();
    assert_eq!(shard_entry_count(&single, 0, &key), 1);
    drop(single);

    let store = Store::open(sharded_config(dir.path(), 4)).unwrap();
    assert_eq!(
        store.locate_shard_index(&key).unwrap(),
        0,
        "the legacy row remains on shard 0"
    );
    assert!(store.contains(&key));
    assert!(store.get(&key).unwrap().is_some());
    store.remove_entry(&key).unwrap();
    assert!(!store.blob_path(&hash).exists());

    // A fresh publication uses the key's home shard.
    put_entry(&store, dir.path(), &key, "probe", b"new row", 10);
    assert_eq!(shard_entry_count(&store, 3, &key), 1);
    assert_eq!(shard_entry_count(&store, 0, &key), 0);
}

#[test]
fn sharded_file_hash_cache_finds_entries_on_every_shard() {
    let dir = tempfile::tempdir().unwrap();
    let config = sharded_config(dir.path(), 4);
    let store = Store::open(&config).unwrap();

    let key = key_for_shard("unit", 4, 2);
    put_entry(&store, dir.path(), &key, "probe_crate", b"unit body", 10);
    store.record_entry_unit(&key, "unit-a", None).unwrap();
    let primary_key = key_for_shard("unit-primary", 4, 0);
    put_entry(
        &store,
        dir.path(),
        &primary_key,
        "probe_primary",
        b"primary unit body",
        10,
    );
    store
        .record_entry_unit(&primary_key, "unit-primary", None)
        .unwrap();
    let cache = store.file_hash_cache();
    assert_eq!(cache.index_connections().len(), 4);
    assert!(
        cache
            .has_entry_for_unit("probe_primary", "unit-primary")
            .unwrap()
    );
    assert!(cache.has_entry_for_unit("probe_crate", "unit-a").unwrap());
    assert!(cache.has_entry_for_unit("probe_crate", "").unwrap());
    assert!(!cache.has_entry_for_unit("probe_crate", "unit-z").unwrap());
    assert!(!cache.has_entry_for_unit("other_crate", "unit-a").unwrap());
}

#[test]
fn sharded_max_entries_cap_is_global_and_allows_rewrites() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = sharded_config(dir.path(), 4);
    config.max_entries = 2;
    let store = Store::open(&config).unwrap();

    let keys: Vec<String> = [0usize, 1, 2]
        .into_iter()
        .map(|shard| key_for_shard("cap", 4, shard))
        .collect();
    for key in &keys[..2] {
        let src = dir.path().join(format!("{key}.out"));
        fs::write(&src, format!("body {key}")).unwrap();
        let result = store
            .put_with_compile_time(
                key,
                "probe",
                &["lib".into()],
                &[],
                "target",
                "dev",
                &[(src, "lib.rlib".into())],
                "",
                "",
                10,
                crate::store::PutSource::Snapshot,
            )
            .unwrap();
        assert_eq!(result.skip, StorePutSkip::None);
    }
    assert_eq!(store.entry_count().unwrap(), 2);

    let third_src = dir.path().join(format!("{}.out", keys[2]));
    fs::write(&third_src, b"third").unwrap();
    let skipped = store
        .put_with_compile_time(
            &keys[2],
            "probe",
            &["lib".into()],
            &[],
            "target",
            "dev",
            &[(third_src, "lib.rlib".into())],
            "",
            "",
            10,
            crate::store::PutSource::Snapshot,
        )
        .unwrap();
    assert_eq!(skipped.skip, StorePutSkip::MaxEntries);
    assert_eq!(store.entry_count().unwrap(), 2);

    // Rewriting an existing key at the cap is allowed.
    let rewrite_src = dir.path().join(format!("{}.rewrite", keys[0]));
    fs::write(&rewrite_src, b"rewritten").unwrap();
    let rewritten = store
        .put_with_compile_time(
            &keys[0],
            "probe",
            &["lib".into()],
            &[],
            "target",
            "dev",
            &[(rewrite_src, "lib.rlib".into())],
            "",
            "",
            20,
            crate::store::PutSource::Snapshot,
        )
        .unwrap();
    assert_eq!(rewritten.skip, StorePutSkip::None);
    assert_eq!(store.entry_count().unwrap(), 2);
}

#[test]
fn sharded_import_clear_and_reconcile_handle_home_shard() {
    let dir = tempfile::tempdir().unwrap();
    let config = sharded_config(dir.path(), 4);
    let store = Store::open(&config).unwrap();

    let key = key_for_shard("import", 4, 1);
    let entry_dir = store.entry_dir(&key);
    fs::create_dir_all(&entry_dir).unwrap();
    let body = b"downloaded shard artifact";
    fs::write(entry_dir.join("lib.rlib"), body).unwrap();
    let hash = crate::file_hash::hash_file(&entry_dir.join("lib.rlib")).unwrap();
    let meta = EntryMeta {
        cache_key: key.clone(),
        key_schema: kache_format::CACHE_KEY_VERSION,
        rustc_version: None,
        crate_name: "downloaded_crate".to_string(),
        crate_types: vec!["lib".to_string()],
        files: vec![CachedFile {
            name: "lib.rlib".to_string(),
            size: body.len() as u64,
            hash: hash.clone(),
            executable: false,
        }],
        stdout: String::new(),
        stderr: String::new(),
        features: vec![],
        target: "x86_64-unknown-linux-gnu".to_string(),
        profile: "dev".to_string(),
        compile_time_ms: 0,
        emit_kinds: Vec::new(),
    };
    fs::write(
        entry_dir.join("meta.json"),
        serde_json::to_string_pretty(&meta).unwrap(),
    )
    .unwrap();
    store.import_downloaded_entry(&key).unwrap();
    assert_eq!(shard_entry_count(&store, 1, &key), 1);
    assert_eq!(shard_blob_refcount(&store, 1, &hash), Some(1));
    assert!(store.contains(&key));

    let other = key_for_shard("clear", 4, 2);
    put_entry(&store, dir.path(), &other, "probe", b"clear me", 10);
    store.clear().unwrap();
    assert_eq!(store.entry_count().unwrap(), 0);
    for shard in 0..4 {
        assert_eq!(shard_row_count(&store, shard, "entries"), 0);
        assert_eq!(shard_row_count(&store, shard, "blobs"), 0);
        assert_eq!(shard_row_count(&store, shard, "entry_blobs"), 0);
    }
    assert!(!store.blob_path(&hash).exists());
}

#[test]
fn sharded_compile_time_candidates_merge_every_shard_by_retry_time() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(sharded_config(dir.path(), 4)).unwrap();
    let later = key_for_shard("compile-later", 4, 0);
    let earlier = key_for_shard("compile-earlier", 4, 1);
    for (key, shard, retry_at) in [(&later, 0usize, 5i64), (&earlier, 1usize, 0i64)] {
        store
            .shard_conn(shard)
            .execute(
                "INSERT INTO entries
                    (cache_key, crate_name, size, committed, compile_time_ms,
                     compile_time_backfilled, compile_time_retry_at, compile_time_retry_count)
                 VALUES (?1, 'probe', 1, 1, 0, 0, ?2, 0)",
                params![key, retry_at],
            )
            .unwrap();
    }
    let candidates = store.compile_time_candidates(1, 1000).unwrap();
    assert_eq!(candidates.len(), 1);
    let rendered = format!("{:?}", candidates[0]);
    assert!(rendered.contains(&earlier), "{rendered}");
    assert!(rendered.contains("shard: 1"), "{rendered}");
}

#[test]
fn opening_with_fewer_shards_than_existing_shard_files_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    {
        let store = Store::open(sharded_config(dir.path(), 4)).unwrap();
        let key = key_for_shard("unconfigured", 4, 3);
        put_entry(&store, dir.path(), &key, "probe", b"lives on shard 3", 10);
        assert!(store.config.index_db_path_for_shard(3).is_file());
    }

    let error = match Store::open(sharded_config(dir.path(), 2)) {
        Ok(_) => panic!("opening with hidden shard files must fail"),
        Err(error) => error,
    };
    let message = format!("{error:#}");
    assert!(
        message.contains("beyond the configured index_shards=2"),
        "unexpected error: {message}"
    );
    assert!(
        message.contains("index.db.shard-2"),
        "unexpected error: {message}"
    );
}

#[test]
fn sharded_maintenance_apis_aggregate_across_every_shard() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(sharded_config(dir.path(), 4)).unwrap();
    for shard in 0..4 {
        let key = key_for_shard("maintenance", 4, shard);
        put_entry(
            &store,
            dir.path(),
            &key,
            "probe",
            format!("maintenance-body-{shard}").as_bytes(),
            10,
        );
    }

    store.set_index_busy_timeout(250).unwrap();
    let pages = store.index_page_stats().unwrap();
    assert!(pages.pages > 0);
    assert!(pages.page_size > 0);
    let _ = store.index_should_compact().unwrap();
    let _ = store.compact_index().unwrap();
    let _ = store.compact_sparse_index().unwrap();
    assert!(store.total_size().unwrap() > 0);
    assert!(store.physical_size().unwrap() > 0);
    assert_eq!(store.blobs_at_least(0).unwrap().len(), 4);
    let blobs = store.blob_stats().unwrap();
    assert_eq!(blobs.total_blobs, 4);
    let _ = store.flush_durability(100).unwrap();
    let _ = store.shadow_counterfactual().unwrap();
    let _ = store.backfill_content_hashes().unwrap();
    let _ = store.evict_stale_key_schemas(u32::MAX).unwrap();
    let _ = store.sweep_orphan_blobs(Duration::from_secs(0)).unwrap();
    assert_eq!(store.blob_index_drift().unwrap().total(), 0);
    assert_eq!(store.blob_refcount_drift().unwrap().mismatched(), 0);
    assert_eq!(store.reconcile_blob_index().unwrap().total(), 0);
}

#[test]
fn sharded_backfill_entry_blobs_visits_every_shard_and_rebuilds_drift() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(sharded_config(dir.path(), 4)).unwrap();
    let mut keys = Vec::new();
    for shard in 0..4 {
        let key = key_for_shard("backfill-blobs", 4, shard);
        put_entry(
            &store,
            dir.path(),
            &key,
            "probe",
            format!("backfill-body-{shard}").as_bytes(),
            10,
        );
        keys.push((key, shard));
    }
    for extra in 0..2 {
        let key = key_for_shard(&format!("backfill-extra-{extra}"), 4, 0);
        put_entry(
            &store,
            dir.path(),
            &key,
            "probe",
            format!("backfill-extra-body-{extra}").as_bytes(),
            10,
        );
        keys.push((key, 0));
    }
    for shard in 0..4 {
        store
            .shard_conn(shard)
            .execute("DELETE FROM entry_blobs", [])
            .unwrap();
    }

    assert_eq!(store.backfill_entry_blobs().unwrap(), keys.len());
    for (key, shard) in &keys {
        let mappings: i64 = store
            .shard_conn(*shard)
            .query_row(
                "SELECT count(*) FROM entry_blobs WHERE cache_key = ?1",
                params![key],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(mappings, 1, "missing mapping for {key} on shard {shard}");
    }

    store
        .shard_conn(2)
        .execute("DELETE FROM entry_blobs", [])
        .unwrap();
    assert!(store.blob_index_drift().unwrap().total() > 0);
    let (repaired, dropped) = store.reconcile_blob_index_dropping_unverifiable().unwrap();
    assert!(repaired.total() > 0);
    assert!(dropped.is_empty());
    assert_eq!(store.blob_index_drift().unwrap().total(), 0);
}

#[test]
fn sharded_reconcile_drops_unverifiable_entry_and_rebuilds_drift() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(sharded_config(dir.path(), 2)).unwrap();
    let key = key_for_shard("unverifiable", 2, 1);
    put_entry(&store, dir.path(), &key, "probe", b"broken metadata", 10);
    fs::remove_file(store.entry_dir(&key).join("meta.json")).unwrap();

    let (drift, dropped) = store.reconcile_blob_index_dropping_unverifiable().unwrap();
    assert_eq!(dropped, vec![key.clone()]);
    assert!(drift.total() > 0);
    assert!(!store.contains(&key));
    assert!(!store.entry_dir(&key).exists());
    assert_eq!(store.blob_index_drift().unwrap().total(), 0);
}

#[test]
fn sharded_list_entries_sorts_merged_rows_and_shadow_counterfactual_reads_all_shards() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(sharded_config(dir.path(), 2)).unwrap();
    let key = key_for_shard("shadow", 2, 1);
    put_entry(&store, dir.path(), &key, "probe", b"shadow body", 10);

    for sort in ["", "size", "hits", "age"] {
        let listed = store.list_entries(sort).unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].cache_key, key);
    }

    let live_policy = crate::eviction::SIZE_PRESSURE_POLICY;
    store
        .db
        .execute(
            "INSERT INTO shadow_victims
                (cache_key, swept_at, shadow_policy, size, hit_count, compile_time_ms, live_policy)
             VALUES (?1, '2026-12-27 00:00:00', 'value-density', 11, 0, 100, ?2)",
            params![key, live_policy],
        )
        .unwrap();
    store
        .db
        .execute(
            "INSERT INTO eviction_tombstones
                (cache_key, evicted_at, policy, size, hit_count, idle_hours,
                 compile_time_ms, demanded_at, shadow_policy, shadow_would_evict)
             VALUES (?1, '2026-12-27 00:01:00', ?2, 11, 0, 0, 100, NULL, 'value-density', 1)",
            params![key, live_policy],
        )
        .unwrap();

    let counterfactual = store.shadow_counterfactual().unwrap();
    assert_eq!(counterfactual.shadow.evicted, 1);
    assert_eq!(counterfactual.shadow.bytes, 11);
    assert!(store.compile_time_candidates(0, 1000).unwrap().is_empty());
    assert_eq!(
        store.preview_rustc_version("nonexistent").unwrap().entries,
        0
    );
}
