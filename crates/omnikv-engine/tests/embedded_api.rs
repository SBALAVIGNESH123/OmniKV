use omni_engine::{EmbeddedBatch, EmbeddedConfig, EmbeddedOmniKv, EmbeddedSqlResult, KeyValue};
use omni_engine::{Manifest, OmniKV, WriteBatch, embedded::NamespacePlan};

fn raw(dir: &tempfile::TempDir) -> std::sync::Arc<OmniKV> {
    OmniKV::open(
        dir.path().join("manifest.json").to_str().unwrap(),
        dir.path().join("wal.bin").to_str().unwrap(),
    )
    .unwrap()
}

#[test]
fn unscoped_reads_skip_both_reserved_ranges_before_counting_rows() {
    let dir = tempfile::tempdir().unwrap();
    let db = EmbeddedOmniKv::open_dir(dir.path()).unwrap();
    let scoped = db.scoped("a:b").unwrap();
    let manifest = || {
        Manifest::load(db.manifest_path().to_str().unwrap())
            .unwrap()
            .format_version
    };
    for key in ["__omnikv_ns9", "__omnikv_ns<", "z"] {
        db.put(key, "root").unwrap();
    }
    assert_eq!(scoped.get("x").unwrap(), None);
    assert_eq!(manifest(), 1);
    scoped.put("x", "scoped").unwrap();
    assert_eq!(manifest(), 4);
    for key in [
        "__omnikv_ns:",
        "__omnikv_ns:a:b:x",
        "__omnikv_ns;",
        "__omnikv_ns;a:b!x",
    ] {
        assert!(db.get(key).is_err());
        assert!(db.put_with_ttl(key, "bad", 60).is_err());
        assert!(db.delete(key).is_err());
        assert!(
            db.write_batch(EmbeddedBatch::new().put("before", "bad").delete(key))
                .is_err()
        );
        assert_eq!(db.get("before").unwrap(), None);
        assert_eq!(db.scan_prefix(key, None).unwrap(), []);
    }
    let two = db.scan_all(Some(2)).unwrap();
    assert_eq!(two[0].key, "__omnikv_ns9");
    assert_eq!(two[1].key, "__omnikv_ns<");
    assert_eq!(db.scan_prefix("__omnikv_ns", None).unwrap(), two);
    assert_eq!(db.scan("__omnikv_ns:", "z", Some(1)).unwrap(), two[1..]);
    assert_eq!(db.scan("!", "__omnikv_ns;", None).unwrap(), two[..1]);
    assert_eq!(scoped.get("x").unwrap().as_deref(), Some("scoped"));
}

#[test]
fn staged_upgrade_keeps_source_and_backup_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let work = tempfile::tempdir().unwrap();
    let archive = work.path().join("legacy.tar.gz");
    let staged = work.path().join("candidate");
    let db = raw(&dir);
    let mut batch = WriteBatch::new();
    batch
        .set("__omnikv_ns:a:events/key:1", "kept".into())
        .unwrap();
    batch.set("__omnikv_ns:b:λ", "second".into()).unwrap();
    batch.set("plain", "root".into()).unwrap();
    db.commit_batch(&batch).unwrap();
    let file = dir.path().join("manifest.json");
    omni_engine::backup::create_backup_with_wal(
        &db,
        file.to_str().unwrap(),
        dir.path().join("wal.bin").to_str().unwrap(),
        archive.to_str().unwrap(),
    )
    .unwrap();
    drop(db);
    let original = std::fs::read(&file).unwrap();
    let backup = std::fs::read(&archive).unwrap();
    let broken = work.path().join("truncated.tar.gz");
    std::fs::write(&broken, &backup[..backup.len() / 2]).unwrap();
    assert!(NamespacePlan::stage_backup(&broken, &staged, None).is_err());
    assert!(!staged.exists());
    NamespacePlan::stage_backup(&archive, &staged, None).unwrap();
    assert!(NamespacePlan::stage_backup(&archive, &staged, None).is_err());
    assert!(NamespacePlan::stage_backup(&archive, dir.path(), None).is_err());
    assert_eq!(NamespacePlan::migrate_unique(&staged, false).unwrap(), 2);
    assert!(EmbeddedOmniKv::open_dir(&staged).is_err());
    let db = EmbeddedOmniKv::open_upgrading(EmbeddedConfig::new(&staged)).unwrap();
    assert_eq!(db.get("plain").unwrap().as_deref(), Some("root"));
    assert_eq!(
        db.scoped("a")
            .unwrap()
            .get("events/key:1")
            .unwrap()
            .as_deref(),
        Some("kept")
    );
    assert_eq!(
        db.scoped("b").unwrap().get("λ").unwrap().as_deref(),
        Some("second")
    );
    drop(db);
    assert_eq!(NamespacePlan::migrate_unique(&staged, true).unwrap(), 0);
    assert_eq!(std::fs::read(&file).unwrap(), original);
    assert_eq!(std::fs::read(&archive).unwrap(), backup);
    let source = raw(&dir);
    assert_eq!(
        source
            .find_latest_internal("__omnikv_ns:b:λ")
            .unwrap()
            .as_deref(),
        Some("second")
    );
    assert_eq!(source.load_roots().manifest.format_version, 1);
}

#[tokio::test]
async fn embedded_opens_refuse_a_stopped_raft_node_before_its_first_vote() {
    use omni_engine::{
        raft_init::start_node, raft_network::OmniNetwork, raft_storage::OmniRaftStorage,
    };
    let dir = tempfile::tempdir().unwrap();
    for _ in 0..2 {
        let node = start_node(
            2,
            std::sync::Arc::new(openraft::Config::default().validate().unwrap()),
            OmniNetwork::default(),
            OmniRaftStorage::new(raw(&dir)),
        )
        .await
        .unwrap();
        assert!(!node.is_initialized().await.unwrap());
        node.shutdown().await.unwrap();
        drop(node);
        let config = EmbeddedConfig::new(dir.path()).namespace("a");
        for result in [
            EmbeddedOmniKv::open(config.clone()),
            EmbeddedOmniKv::open_dir(dir.path()),
            EmbeddedOmniKv::open_upgrading(config),
        ] {
            let err = result.err().expect("opened a stopped Raft node");
            assert!(err.to_string().contains("Raft"), "{err}");
        }
        assert_eq!(raw(&dir).load_roots().manifest.format_version, 1);
    }
}

#[tokio::test]
async fn namespace_upgrades_refuse_stopped_raft_replicas() {
    use omni_engine::raft_storage::OmniRaftStorage;
    use openraft::{RaftStorage, Vote};

    for legacy_vote in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let db = raw(&dir);
        let mut batch = WriteBatch::new();
        batch.set("__omnikv_ns:a:k", "original".into()).unwrap();
        db.commit_batch(&batch).unwrap();
        let mut storage = OmniRaftStorage::new(db);
        if legacy_vote {
            storage.save_vote(r#"{"term":1,"node_id":1}"#).unwrap();
        } else {
            RaftStorage::save_vote(&mut storage, &Vote::new(1, 1))
                .await
                .unwrap();
        }
        drop(storage);

        let plan = NamespacePlan {
            namespaces: vec!["a".into()],
            owners: vec![],
        };
        let path = dir.path();
        let err = EmbeddedOmniKv::open_dir(path)
            .err()
            .expect("opened a stopped Raft replica");
        assert!(err.to_string().contains("Raft"), "{err}");
        let err = EmbeddedOmniKv::open_upgrading(EmbeddedConfig::new(path))
            .err()
            .expect("upgraded a stopped Raft replica");
        assert!(err.to_string().contains("Raft"));
        for apply in [false, true] {
            for result in [
                plan.migrate(path, apply),
                NamespacePlan::migrate_unique(path, apply),
            ] {
                assert!(result.unwrap_err().to_string().contains("Raft"));
            }
        }
        let db = raw(&dir);
        assert_eq!(
            db.find_latest_internal("__omnikv_ns:a:k")
                .unwrap()
                .as_deref(),
            Some("original")
        );
        assert_eq!(db.find_latest_internal("__omnikv_ns;a!k").unwrap(), None);
        assert_eq!(db.find_latest_internal("__omnikv_ns;").unwrap(), None);
        assert_eq!(db.load_roots().manifest.format_version, 1);
    }
}

#[test]
fn retained_versions_can_be_exported_before_migration_without_guessing_owners() {
    let dir = tempfile::tempdir().unwrap();
    let db = raw(&dir);
    let key = "__omnikv_ns:a:b:k";
    for value in ["one\nλ", "two"] {
        let mut batch = WriteBatch::new();
        batch
            .set_with_expiry(key, value.into(), 4_102_444_800)
            .unwrap();
        db.commit_batch(&batch).unwrap();
    }
    drop(db);
    assert!(EmbeddedOmniKv::open_upgrading(EmbeddedConfig::new(dir.path())).is_err());
    let mut out = Vec::new();
    assert_eq!(
        NamespacePlan::export_history(dir.path(), "a:b:k", &mut out).unwrap(),
        2
    );
    let records = String::from_utf8(out)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(records[0]["value"], "two");
    assert_eq!(records[1]["value"], "one\nλ");
    assert_eq!(records[1]["expires_at"], 4_102_444_800_u64);
    assert!(records[0]["sequence"].as_u64() > records[1]["sequence"].as_u64());
    let db = raw(&dir);
    assert_eq!(db.load_roots().manifest.format_version, 1);
    let mut batch = WriteBatch::new();
    batch.delete(key).unwrap();
    batch
        .set_with_expiry("__omnikv_ns:a:expired", "gone".into(), 1)
        .unwrap();
    db.commit_batch(&batch).unwrap();
    drop(db);
    assert_eq!(
        NamespacePlan::export_history(dir.path(), "a:expired", Vec::new()).unwrap(),
        0
    );
    assert_eq!(
        NamespacePlan::export_history(dir.path(), "a:b:k", Vec::new()).unwrap(),
        0
    );
}

#[test]
fn legacy_migration_checks_every_row_before_changing_the_store() {
    let dir = tempfile::tempdir().unwrap();
    let db = raw(&dir);
    let mut batch = WriteBatch::new();
    for i in 0..520 {
        batch
            .set(&format!("__omnikv_ns:a:{i:03}"), i.to_string())
            .unwrap();
    }
    batch.set("__omnikv_ns:a:b:k", "survivor".into()).unwrap();
    batch.set("__omnikv_ns:a:b:z", "other".into()).unwrap();
    batch
        .set_with_expiry("__omnikv_ns:a:expired", "expired".into(), 1)
        .unwrap();
    batch.set("plain", "root".into()).unwrap();
    db.commit_batch(&batch).unwrap();
    db.compact_sstables().unwrap();
    let seq = db.get_seq();
    drop(db);
    assert!(EmbeddedOmniKv::open_dir(dir.path()).is_err());
    assert!(EmbeddedOmniKv::open(EmbeddedConfig::new(dir.path()).namespace("a")).is_err());
    assert!(NamespacePlan::migrate_unique(dir.path(), true).is_err());
    let mut plan = NamespacePlan {
        namespaces: vec!["a".into()],
        owners: vec![],
    };
    assert!(
        plan.migrate(dir.path(), true)
            .unwrap_err()
            .to_string()
            .contains("ambiguous")
    );
    plan.namespaces.push("a:b".into());
    assert!(plan.migrate(dir.path(), false).is_err());
    plan.owners.push(("a:b:k".into(), "a".into()));
    plan.owners.push(("a:b:z".into(), "a:b".into()));
    assert_eq!(plan.migrate(dir.path(), false).unwrap(), 522);
    let db = raw(&dir);
    assert_eq!(db.load_roots().manifest.format_version, 1);
    assert_eq!(db.get_seq(), seq);
    assert_eq!(
        db.find_latest_internal("__omnikv_ns:a:000")
            .unwrap()
            .as_deref(),
        Some("0")
    );
    assert!(plan.migrate(dir.path(), true).is_err());
    drop(db);
    assert_eq!(plan.migrate(dir.path(), true).unwrap(), 522);
    assert_eq!(plan.migrate(dir.path(), true).unwrap(), 0);
    let db = EmbeddedOmniKv::open_dir(dir.path()).unwrap();
    db.compact().unwrap();
    let a = db.scoped("a").unwrap();
    let ab = db.scoped("a:b").unwrap();
    assert_eq!(db.scan_all(None).unwrap()[0].key, "plain");
    assert_eq!(a.scan_all(None).unwrap().len(), 521);
    assert_eq!(a.get("b:k").unwrap().as_deref(), Some("survivor"));
    assert_eq!(a.get("b:z").unwrap(), None);
    assert_eq!(a.get("expired").unwrap(), None);
    assert_eq!(ab.get("k").unwrap(), None);
    assert_eq!(ab.get("z").unwrap().as_deref(), Some("other"));
    for i in 0..520 {
        assert_eq!(a.get(&format!("{i:03}")).unwrap(), Some(i.to_string()));
    }
}

#[test]
fn migration_refuses_raw_conflicts_and_existing_destinations() {
    let plan = NamespacePlan {
        namespaces: vec!["a".into()],
        owners: vec![],
    };
    for initialized in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        if initialized {
            let db = EmbeddedOmniKv::open_dir(dir.path()).unwrap();
            db.scoped("a").unwrap().put("k", "keep").unwrap();
        }
        let db = raw(&dir);
        let mut batch = WriteBatch::new();
        if !initialized {
            batch.set("__omnikv_ns;a!k", "keep".into()).unwrap();
        }
        batch.set("__omnikv_ns:a:k", "legacy".into()).unwrap();
        db.commit_batch(&batch).unwrap();
        drop(db);
        assert!(plan.migrate(dir.path(), true).is_err());
        let db = raw(&dir);
        assert_eq!(
            db.find_latest_internal("__omnikv_ns;a!k")
                .unwrap()
                .as_deref(),
            Some("keep")
        );
        assert_eq!(
            db.find_latest_internal("__omnikv_ns:a:k")
                .unwrap()
                .as_deref(),
            Some("legacy")
        );
    }
}

#[test]
fn migration_refuses_retained_deletes_and_expired_destinations() {
    let plan = NamespacePlan {
        namespaces: vec!["a".into()],
        owners: vec![],
    };
    for deleted in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let root = EmbeddedOmniKv::open_dir(dir.path()).unwrap();
        root.scoped("a").unwrap().put("k", "previous").unwrap();
        drop(root);
        let db = raw(&dir);
        let mut batch = WriteBatch::new();
        let dest = "__omnikv_ns;a!k";
        if deleted {
            batch.delete(dest).unwrap();
        } else {
            batch.set_with_expiry(dest, "expired".into(), 1).unwrap();
        }
        batch.set("__omnikv_ns:a:k", "legacy".into()).unwrap();
        db.commit_batch(&batch).unwrap();
        db.compact_sstables().unwrap();
        assert_eq!(db.find_latest_internal(dest).unwrap(), None);
        let version = db.get_seq_for_key(dest, db.get_seq());
        assert_ne!(version, 0);
        drop(db);
        for apply in [false, true] {
            for result in [
                plan.migrate(dir.path(), apply),
                NamespacePlan::migrate_unique(dir.path(), apply),
            ] {
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("destination version")
                );
            }
        }
        let db = raw(&dir);
        assert_eq!(db.get_seq_for_key(dest, db.get_seq()), version);
        assert_eq!(db.find_latest_internal(dest).unwrap(), None);
        assert_eq!(
            db.find_latest_internal("__omnikv_ns:a:k")
                .unwrap()
                .as_deref(),
            Some("legacy")
        );
    }
}

#[test]
fn concurrent_first_writes_keep_overlapping_names_separate_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let root = EmbeddedOmniKv::open_dir(dir.path()).unwrap();
    let barrier = std::sync::Barrier::new(8);
    std::thread::scope(|threads| {
        for i in 1..=8 {
            let handle = root.scoped(":".repeat(i)).unwrap();
            let barrier = &barrier;
            threads.spawn(move || {
                barrier.wait();
                handle
                    .put(&format!("{}!λ", ":".repeat(8 - i)), i.to_string())
                    .unwrap();
            });
        }
    });
    drop(root);
    let db = raw(&dir);
    let marker = db.get_seq_for_key("__omnikv_ns;", db.get_seq());
    assert!(marker > 0);
    assert_eq!(db.find("__omnikv_ns;", marker - 1).unwrap(), None);
    drop(db);
    let root = EmbeddedOmniKv::open_dir(dir.path()).unwrap();
    for i in 1..=8 {
        let rows = root.scoped(":".repeat(i)).unwrap().scan_all(None).unwrap();
        assert_eq!(
            rows,
            [KeyValue {
                key: format!("{}!λ", ":".repeat(8 - i)),
                value: i.to_string()
            }]
        );
    }
}

#[test]
fn colon_names_and_keys_have_disjoint_storage_and_scans() {
    let dir = tempfile::tempdir().unwrap();
    let root = EmbeddedOmniKv::open_dir(dir.path()).unwrap();
    let a = root.scoped("a").unwrap();
    let ab = root.scoped("a:b").unwrap();
    a.put("b:k", "one").unwrap();
    ab.put("k", "two").unwrap();
    assert_eq!(a.get("b:k").unwrap().as_deref(), Some("one"));
    assert_eq!(ab.get("k").unwrap().as_deref(), Some("two"));
    assert_eq!(
        a.scan_prefix("b:", None).unwrap(),
        a.scan_all(None).unwrap()
    );
    assert_eq!(a.scan("a", "z", None).unwrap().len(), 1);
    let before = a.snapshot();
    ab.write_batch(EmbeddedBatch::new().delete("k").put("!", "other"))
        .unwrap();
    assert_eq!(a.get("b:k").unwrap().as_deref(), Some("one"));
    assert_eq!(ab.get_at("k", &before).unwrap().as_deref(), Some("two"));
    assert_eq!(ab.get("k").unwrap(), None);
    assert_eq!(ab.scan_all(None).unwrap()[0].key, "!");
    assert_eq!(root.scan_all(None).unwrap(), []);
}

#[test]
fn embedded_scans_respect_zero_limits_half_open_ranges_and_unicode_prefixes() {
    let dir = tempfile::tempdir().unwrap();
    let db = EmbeddedOmniKv::open(EmbeddedConfig::new(dir.path())).unwrap();
    let high = "\u{10ffff}tail";
    db.put(high, "top").unwrap();
    assert_eq!(
        db.scan_all(None).unwrap(),
        [KeyValue {
            key: high.into(),
            value: "top".into()
        }]
    );
    let store = db.scoped("tenant").unwrap();
    for key in ["a", "a\u{10ffff}tail", "b", high] {
        store.put(key, key).unwrap();
    }
    assert_eq!(store.scan_all(Some(0)).unwrap(), []);
    assert_eq!(store.scan_prefix("a", Some(0)).unwrap(), []);
    assert_eq!(store.scan("a", "b", Some(0)).unwrap(), []);
    assert_eq!(store.scan("a", "a", None).unwrap(), []);
    let prefix = store.scan_prefix("a", None).unwrap();
    assert_eq!(prefix.len(), 2);
    assert_eq!(prefix[1].key, "a\u{10ffff}tail");
    assert_eq!(store.scan("a", "b", None).unwrap(), prefix);
    assert_eq!(store.scan_all(Some(1)).unwrap(), prefix[..1]);
    let all = store.scan_all(None).unwrap();
    assert_eq!(all.len(), 4);
    assert_eq!(all[3].key, high);
}

#[test]
fn embedded_api_round_trips_namespaced_data_and_reopens() {
    let dir = tempfile::tempdir().expect("embedded db dir");
    let store = EmbeddedOmniKv::open(EmbeddedConfig::new(dir.path()).namespace("sketchlog"))
        .expect("open embedded store");

    store
        .put("streams/api/p95", "42.5")
        .expect("put percentile");
    store
        .write_batch(
            EmbeddedBatch::new()
                .put("streams/api/cardinality", "128")
                .put("streams/worker/p95", "80.0"),
        )
        .expect("write batch");

    assert_eq!(
        store.get("streams/api/p95").expect("get percentile"),
        Some("42.5".to_string())
    );

    let stream_rows = store
        .scan_prefix("streams/api/", None)
        .expect("scan stream prefix");
    assert_eq!(
        stream_rows,
        vec![
            KeyValue {
                key: "streams/api/cardinality".to_string(),
                value: "128".to_string(),
            },
            KeyValue {
                key: "streams/api/p95".to_string(),
                value: "42.5".to_string(),
            },
        ]
    );

    let snapshot = store.snapshot();
    store
        .put("streams/api/p95", "44.0")
        .expect("overwrite percentile");
    assert_eq!(
        store
            .get_at("streams/api/p95", &snapshot)
            .expect("snapshot read"),
        Some("42.5".to_string())
    );
    drop(snapshot);

    store.compact().expect("compact embedded store");
    let stats = store.stats();
    assert!(stats.sequence >= 3, "expected committed sequence growth");
    drop(store);

    let reopened = EmbeddedOmniKv::open(EmbeddedConfig::new(dir.path()).namespace("sketchlog"))
        .expect("reopen embedded store");
    assert_eq!(
        reopened.get("streams/api/p95").expect("read after reopen"),
        Some("44.0".to_string())
    );
}

#[test]
fn embedded_scopes_isolate_same_key_for_sketchlog_tenants() {
    let dir = tempfile::tempdir().expect("embedded db dir");
    let sketchlog = EmbeddedOmniKv::open(EmbeddedConfig::new(dir.path()).namespace("sketchlog"))
        .expect("open sketchlog scope");
    let tenant_a = sketchlog.scoped("tenant_a").expect("tenant a scope");
    let tenant_b = sketchlog.scoped("tenant_b").expect("tenant b scope");

    tenant_a.put("latest", "a").expect("put tenant a");
    tenant_b.put("latest", "b").expect("put tenant b");

    assert_eq!(
        tenant_a.get("latest").expect("read tenant a"),
        Some("a".to_string())
    );
    assert_eq!(
        tenant_b.get("latest").expect("read tenant b"),
        Some("b".to_string())
    );
    assert!(
        sketchlog
            .get("latest")
            .expect("read product namespace")
            .is_none(),
        "parent product namespace must not see tenant-local key"
    );
}

#[test]
fn embedded_backup_restore_roundtrip() {
    let source_dir = tempfile::tempdir().expect("source dir");
    let restore_dir = tempfile::tempdir().expect("restore dir");
    let backup_path = source_dir.path().join("omnikv-backup.tar.gz");
    let store = EmbeddedOmniKv::open(EmbeddedConfig::new(source_dir.path()).namespace("sketchlog"))
        .expect("open source store");

    store
        .put("telemetry/api/000001", r#"{"latency_ms":42}"#)
        .expect("put telemetry");
    store
        .create_backup(&backup_path)
        .expect("create embedded backup");
    drop(store);

    let restored = EmbeddedOmniKv::restore_from_backup(&backup_path, restore_dir.path())
        .expect("restore backup")
        .scoped("sketchlog")
        .expect("restore sketchlog scope");
    assert_eq!(
        restored
            .get("telemetry/api/000001")
            .expect("read restored telemetry"),
        Some(r#"{"latency_ms":42}"#.to_string())
    );
}

#[test]
fn embedded_encrypted_backup_restore_roundtrip() {
    let source_dir = tempfile::tempdir().expect("source dir");
    let restore_dir = tempfile::tempdir().expect("restore dir");
    let backup_path = source_dir.path().join("omnikv-backup.enc");
    let store = EmbeddedOmniKv::open(EmbeddedConfig::new(source_dir.path()).namespace("sketchlog"))
        .expect("open source store");

    store
        .put("sketches/api/p99", "91.4")
        .expect("put sketch state");
    store
        .create_encrypted_backup(&backup_path, "correct horse battery staple")
        .expect("create encrypted backup");
    drop(store);

    let staged = source_dir.path().join("staged");
    assert!(NamespacePlan::stage_backup(&backup_path, &staged, Some("wrong passphrase")).is_err());
    assert!(!staged.exists());
    NamespacePlan::stage_backup(&backup_path, &staged, Some("correct horse battery staple"))
        .unwrap();
    let candidate =
        EmbeddedOmniKv::open_upgrading(EmbeddedConfig::new(&staged).namespace("sketchlog"))
            .unwrap();
    assert_eq!(
        candidate.get("sketches/api/p99").unwrap().as_deref(),
        Some("91.4")
    );

    let restored = EmbeddedOmniKv::restore_from_encrypted_backup(
        &backup_path,
        restore_dir.path(),
        "correct horse battery staple",
    )
    .expect("restore encrypted backup")
    .scoped("sketchlog")
    .expect("restore sketchlog scope");

    assert_eq!(
        restored
            .get("sketches/api/p99")
            .expect("read restored sketch state"),
        Some("91.4".to_string())
    );
}

#[test]
fn embedded_sql_execution_uses_engine_global_tables() {
    let dir = tempfile::tempdir().expect("embedded db dir");
    let store = EmbeddedOmniKv::open_dir(dir.path()).expect("open embedded store");

    assert!(matches!(
        store
            .execute_sql("CREATE TABLE metrics (id INT PRIMARY KEY, name TEXT)")
            .expect("create table"),
        EmbeddedSqlResult::Ok(_)
    ));
    assert!(matches!(
        store
            .execute_sql("INSERT INTO metrics (id, name) VALUES (1, 'api')")
            .expect("insert row"),
        EmbeddedSqlResult::Modified { count: 1, .. }
    ));

    let result = store
        .execute_sql("SELECT name FROM metrics WHERE id = 1")
        .expect("select row");
    assert_eq!(
        result,
        EmbeddedSqlResult::Rows {
            columns: vec!["name".to_string()],
            rows: vec![vec!["api".to_string()]],
        }
    );
}
