use flate2::Compression;
use flate2::write::GzEncoder;
use omni_engine::backup::{
    create_backup_with_wal, create_encrypted_backup_with_wal, restore_backup,
    restore_encrypted_backup, restore_encrypted_legacy_backup_allowing_zero_base,
    restore_legacy_backup_allowing_zero_base,
};
use omni_engine::{OmniKV, WriteBatch};
use tar::{Builder, EntryType, Header};

fn open_db(dir: &tempfile::TempDir) -> (std::sync::Arc<OmniKV>, String, String) {
    let manifest = dir
        .path()
        .join("manifest.json")
        .to_string_lossy()
        .to_string();
    let wal = dir.path().join("wal.bin").to_string_lossy().to_string();
    let db = OmniKV::open(&manifest, &wal).expect("open database");
    (db, manifest, wal)
}

fn put_keys(db: &OmniKV, prefix: &str, count: usize) {
    let mut batch = WriteBatch::new();
    for i in 0..count {
        batch
            .set(&format!("{prefix}:{i:04}"), format!("value-{i}"))
            .expect("buffer write");
    }
    db.commit_batch(&batch).expect("commit batch");
}

fn verify_keys(db: &OmniKV, prefix: &str, count: usize) {
    let seq = db.get_seq();
    for i in 0..count {
        let key = format!("{prefix}:{i:04}");
        let expected = format!("value-{i}");
        assert_eq!(db.find(&key, seq).expect("find key"), Some(expected));
    }
}

#[test]
fn overwrite_restore_requires_a_readable_target_version() {
    let src = tempfile::tempdir().unwrap();
    let dst = tempfile::tempdir().unwrap();
    let (db, manifest, wal) = open_db(&src);
    let archive = src.path().join("backup.tar.gz");
    create_backup_with_wal(&db, &manifest, &wal, archive.to_str().unwrap()).unwrap();
    let target = dst.path().join("manifest.json");
    let unknown = br#"{"base_path":"base","heap_path":"heap","sstables":[],"format_version":4}"#;
    std::fs::write(&target, unknown).unwrap();
    let err = restore_backup(archive.to_str().unwrap(), dst.path().to_str().unwrap()).unwrap_err();
    assert!(err.contains("unsupported manifest version 4"), "{err}");
    assert_eq!(std::fs::read(target).unwrap(), unknown);
}

#[test]
fn raft_protocol_backup_preserves_version_with_and_without_bound_wal() {
    use omni_engine::Manifest;
    use omni_engine::raft_storage::OmniRaftStorage;

    let src = tempfile::tempdir().unwrap();
    let dst = tempfile::tempdir().unwrap();
    let archives = tempfile::tempdir().unwrap();
    let (db, manifest, wal) = open_db(&src);
    let plain = archives.path().join("plain.tar.gz");
    create_backup_with_wal(&db, &manifest, &wal, plain.to_str().unwrap()).unwrap();
    let storage = OmniRaftStorage::new(db.clone());
    storage.append_log(2, "OMNI_PROTOCOL_V1 pending").unwrap();
    let archive = archives.path().join("protected.tar.gz");
    create_backup_with_wal(&db, &manifest, &wal, archive.to_str().unwrap()).unwrap();
    let destination = dst.path().join("manifest.json");
    for overwrite in [false, true] {
        restore_backup(archive.to_str().unwrap(), dst.path().to_str().unwrap()).unwrap();
        let restored = Manifest::load(destination.to_str().unwrap()).unwrap();
        assert_eq!(restored.format_version, 3);
        assert!(restored.wal_path.is_some());
        let (db, manifest, wal) = open_db(&dst);
        assert_eq!(
            OmniRaftStorage::new(db.clone()).read_log(2).as_deref(),
            Some("OMNI_PROTOCOL_V1 pending")
        );
        if overwrite {
            let copy = archives.path().join("copy.tar.gz");
            create_backup_with_wal(&db, &manifest, &wal, copy.to_str().unwrap()).unwrap();
            let fresh = tempfile::tempdir().unwrap();
            restore_backup(copy.to_str().unwrap(), fresh.path().to_str().unwrap()).unwrap();
            let copied =
                Manifest::load(fresh.path().join("manifest.json").to_str().unwrap()).unwrap();
            assert_eq!(copied.format_version, 3);
            assert!(copied.wal_path.is_some());
        }
    }
    restore_backup(plain.to_str().unwrap(), dst.path().to_str().unwrap()).unwrap();
    let restored = Manifest::load(destination.to_str().unwrap()).unwrap();
    assert_eq!(restored.format_version, 3);
    let (db, _, _) = open_db(&dst);
    assert!(OmniRaftStorage::new(db).read_log(2).is_none());
}

#[test]
fn plain_backup_restore_roundtrip_uses_public_contract() {
    let source_dir = tempfile::tempdir().expect("source dir");
    let restore_dir = tempfile::tempdir().expect("restore dir");
    let backup_path = source_dir.path().join("backup.tar.gz");

    let (db, manifest, wal) = open_db(&source_dir);
    put_keys(&db, "plain", 128);

    create_backup_with_wal(&db, &manifest, &wal, backup_path.to_str().unwrap())
        .expect("create backup");

    restore_backup(
        backup_path.to_str().unwrap(),
        restore_dir.path().to_str().unwrap(),
    )
    .expect("restore backup");

    let restored_manifest = restore_dir
        .path()
        .join("manifest.json")
        .to_string_lossy()
        .to_string();
    let restored_wal = restore_dir
        .path()
        .join("wal.bin")
        .to_string_lossy()
        .to_string();
    let restored = OmniKV::open(&restored_manifest, &restored_wal).expect("open restored backup");

    verify_keys(&restored, "plain", 128);
}

#[test]
fn restore_rejects_concatenated_backups_before_publishing() {
    let source = tempfile::tempdir().unwrap();
    let (db, manifest, wal) = open_db(&source);
    let mut combined = Vec::new();
    for key in ["early", "late"] {
        put_keys(&db, key, 1);
        let path = source.path().join(format!("{key}.tar.gz"));
        create_backup_with_wal(&db, &manifest, &wal, path.to_str().unwrap()).unwrap();
        combined.extend(std::fs::read(path).unwrap());
    }

    let target = tempfile::tempdir().unwrap();
    let dest = target.path().to_str().unwrap();
    let path = source.path().join("combined.tar.gz");
    std::fs::write(&path, &combined).unwrap();
    let err = restore_backup(path.to_str().unwrap(), dest).unwrap_err();
    assert!(err.contains("trailing data after gzip member"), "{err}");
    assert_eq!(target.path().read_dir().unwrap().count(), 0);

    let encrypted = omni_engine::crypto::encrypt(&combined, "backup-pass").unwrap();
    let path = source.path().join("combined.enc");
    std::fs::write(&path, encrypted).unwrap();
    let err = restore_encrypted_backup(path.to_str().unwrap(), dest, "backup-pass").unwrap_err();
    assert!(err.contains("trailing data after gzip member"), "{err}");
    assert_eq!(target.path().read_dir().unwrap().count(), 0);
}

#[test]
fn restore_allows_only_zero_padding_after_tar_end() {
    use std::io::{Read, Write};

    let source = tempfile::tempdir().unwrap();
    let (db, manifest, wal) = open_db(&source);
    put_keys(&db, "padded", 1);
    let path = source.path().join("backup.tar.gz");
    create_backup_with_wal(&db, &manifest, &wal, path.to_str().unwrap()).unwrap();
    let mut tar = Vec::new();
    flate2::read::GzDecoder::new(std::fs::File::open(&path).unwrap())
        .read_to_end(&mut tar)
        .unwrap();
    tar.extend([0; 16 * 1024]);
    let write_archive = |bytes: &[u8]| {
        let file = std::fs::File::create(&path).unwrap();
        let mut gzip = GzEncoder::new(file, Compression::default());
        gzip.write_all(bytes).unwrap();
        gzip.finish().unwrap();
    };
    let target = tempfile::tempdir().unwrap();
    let restore = || restore_backup(path.to_str().unwrap(), target.path().to_str().unwrap());
    *tar.last_mut().unwrap() = 1;
    write_archive(&tar);
    let err = restore().unwrap_err();
    assert!(err.contains("nonzero data after tar end"), "{err}");
    assert_eq!(target.path().read_dir().unwrap().count(), 0);

    *tar.last_mut().unwrap() = 0;
    write_archive(&tar);
    restore().unwrap();
    verify_keys(&open_db(&target).0, "padded", 1);
}

#[test]
fn encrypted_backup_restore_roundtrip_and_wrong_passphrase_rejection() {
    let source_dir = tempfile::tempdir().expect("source dir");
    let restore_dir = tempfile::tempdir().expect("restore dir");
    let wrong_restore_dir = tempfile::tempdir().expect("wrong restore dir");
    let backup_path = source_dir.path().join("backup.omnikv.enc");

    let (db, manifest, wal) = open_db(&source_dir);
    put_keys(&db, "encrypted", 64);

    create_encrypted_backup_with_wal(
        &db,
        &manifest,
        &wal,
        backup_path.to_str().unwrap(),
        "correct horse battery staple",
    )
    .expect("create encrypted backup");

    let wrong_passphrase = restore_encrypted_backup(
        backup_path.to_str().unwrap(),
        wrong_restore_dir.path().to_str().unwrap(),
        "not the passphrase",
    );
    assert!(
        wrong_passphrase.is_err(),
        "wrong passphrase must not restore encrypted backups"
    );

    restore_encrypted_backup(
        backup_path.to_str().unwrap(),
        restore_dir.path().to_str().unwrap(),
        "correct horse battery staple",
    )
    .expect("restore encrypted backup");

    let restored_manifest = restore_dir
        .path()
        .join("manifest.json")
        .to_string_lossy()
        .to_string();
    let restored_wal = restore_dir
        .path()
        .join("wal.bin")
        .to_string_lossy()
        .to_string();
    let restored = OmniKV::open(&restored_manifest, &restored_wal).expect("open restored backup");

    verify_keys(&restored, "encrypted", 64);
}

#[test]
fn restore_rejects_path_traversal_entries() {
    let archive_dir = tempfile::tempdir().expect("archive dir");
    let restore_dir = tempfile::tempdir().expect("restore dir");
    let archive_path = archive_dir.path().join("malicious.tar.gz");
    let evil_path = restore_dir
        .path()
        .parent()
        .expect("restore parent")
        .join("evil.txt");

    let file = std::fs::File::create(&archive_path).expect("malicious archive");
    let encoder = GzEncoder::new(file, Compression::default());
    let mut tar = Builder::new(encoder);
    let mut header = Header::new_gnu();
    header.set_entry_type(EntryType::Symlink);
    header.set_size(0);
    header.set_mode(0o600);
    header.set_cksum();
    tar.append_link(&mut header, "safe-looking-link", "../evil.txt")
        .expect("append malicious symlink");
    tar.finish().expect("finish tar");
    let encoder = tar.into_inner().expect("finish tar stream");
    encoder.finish().expect("finish gzip");

    let err = restore_backup(
        archive_path.to_str().unwrap(),
        restore_dir.path().to_str().unwrap(),
    )
    .expect_err("path traversal archive must be rejected");

    assert!(
        err.contains("Unsupported backup entry type"),
        "unexpected restore error: {err}"
    );
    assert!(!evil_path.exists(), "restore must not write outside target");

    // Also reject duplicate normalized tar entries and extra unverified entries.
    let dup_archive = archive_dir.path().join("duplicate.tar.gz");
    let dup_file = std::fs::File::create(&dup_archive).expect("dup archive");
    let mut dup_tar = Builder::new(GzEncoder::new(dup_file, Compression::default()));
    append_repacked_entry(&mut dup_tar, "base.bin", b"first");
    append_repacked_entry(&mut dup_tar, "./base.bin", b"second");
    dup_tar.finish().expect("finish dup tar");
    dup_tar.into_inner().expect("inner").finish().expect("gzip");
    let dup_err = restore_backup(
        dup_archive.to_str().unwrap(),
        restore_dir.path().to_str().unwrap(),
    )
    .expect_err("duplicate tar entries must be rejected");
    assert!(
        dup_err.contains("Duplicate backup archive entry"),
        "unexpected duplicate error: {dup_err}"
    );
}

#[derive(Default)]
struct RepackOverrides<'a> {
    replace_base: Option<&'a [u8]>,
    replace_base_bloom: Option<&'a [u8]>,
    omit_base_bloom: bool,
    omit_metadata: bool,
    force_legacy_format: bool,
    force_wal_checkpoint_seq: Option<u64>,
    force_read_seq_floor: Option<u64>,
}

fn append_repacked_entry<W: std::io::Write>(tar: &mut Builder<W>, path: &str, bytes: &[u8]) {
    let mut header = Header::new_gnu();
    header.set_size(bytes.len() as u64);
    header.set_mode(0o600);
    header.set_cksum();
    tar.append_data(&mut header, path, bytes)
        .expect("append repacked entry");
}

fn repack_backup_archive_with_overrides(
    src_archive: &std::path::Path,
    dst_archive: &std::path::Path,
    overrides: &RepackOverrides<'_>,
) {
    use flate2::read::GzDecoder;
    use omni_engine::backup::BackupMetadata;
    use std::io::Read;
    use tar::Archive;

    let src_file = std::fs::File::open(src_archive).expect("open src archive");
    let mut archive = Archive::new(GzDecoder::new(src_file));
    let mut entries: Vec<(String, Vec<u8>)> = Vec::new();
    let mut orig_meta: Option<BackupMetadata> = None;

    for entry in archive.entries().expect("src archive entries") {
        let mut entry = entry.expect("src entry");
        let path = entry
            .path()
            .expect("src entry path")
            .to_string_lossy()
            .replace('\\', "/");
        let mut bytes = Vec::new();
        entry.read_to_end(&mut bytes).expect("read src entry");
        if path == "omnikv-backup.json" {
            orig_meta = Some(serde_json::from_slice(&bytes).expect("parse src metadata"));
            continue;
        }
        if overrides.omit_base_bloom && path == "base.bloom" {
            continue;
        }
        if path == "base.bloom"
            && let Some(replacement) = overrides.replace_base_bloom
        {
            replacement.clone_into(&mut bytes);
        }
        if path == "base.bin"
            && let Some(replacement) = overrides.replace_base
        {
            replacement.clone_into(&mut bytes);
        }
        if path == "manifest.json"
            && (overrides.force_wal_checkpoint_seq.is_some()
                || overrides.force_read_seq_floor.is_some())
        {
            let mut manifest: omni_engine::Manifest =
                serde_json::from_slice(&bytes).expect("parse archive manifest");
            if let Some(checkpoint_seq) = overrides.force_wal_checkpoint_seq {
                manifest.wal_checkpoint_seq = checkpoint_seq;
            }
            if let Some(read_seq_floor) = overrides.force_read_seq_floor {
                manifest.read_seq_floor = read_seq_floor;
            }
            bytes = serde_json::to_vec_pretty(&manifest).expect("serialize archive manifest");
        }
        entries.push((path, bytes));
    }

    let mut metadata = orig_meta.expect("src metadata");
    if overrides.force_legacy_format {
        metadata.base_format_v2 = false;
    }
    metadata.files.clear();

    let dst_file = std::fs::File::create(dst_archive).expect("create dst archive");
    let mut tar = Builder::new(GzEncoder::new(dst_file, Compression::default()));
    for (path, bytes) in &entries {
        append_repacked_entry(&mut tar, path, bytes);
        metadata
            .files
            .push(omni_engine::backup::BackupFileMetadata {
                path: path.clone(),
                bytes: bytes.len() as u64,
                crc32: crc32fast::hash(bytes),
            });
    }
    if !overrides.omit_metadata {
        let meta_bytes = serde_json::to_vec_pretty(&metadata).expect("serialize repacked metadata");
        append_repacked_entry(&mut tar, "omnikv-backup.json", &meta_bytes);
    }

    tar.finish().expect("finish repacked tar");
    tar.into_inner()
        .expect("repacked tar inner")
        .finish()
        .expect("finish repacked gzip");
}

fn read_archive_entry(archive_path: &std::path::Path, target_path: &str) -> Vec<u8> {
    use flate2::read::GzDecoder;
    use std::io::Read;
    use tar::Archive;

    let file = std::fs::File::open(archive_path).expect("open archive for inspection");
    let mut archive = Archive::new(GzDecoder::new(file));
    for entry in archive.entries().expect("inspect archive entries") {
        let mut entry = entry.expect("inspect entry");
        let path = entry
            .path()
            .expect("inspect entry path")
            .to_string_lossy()
            .replace('\\', "/");
        if path == target_path {
            let mut bytes = Vec::new();
            entry.read_to_end(&mut bytes).expect("read archive entry");
            return bytes;
        }
    }
    panic!("archive missing expected entry {target_path}");
}

fn assert_restored_legacy_archive_runs_gc_and_l1_to_l2(
    legacy_archive: &std::path::Path,
    use_legacy_opt_in: bool,
) {
    for op in ["gc", "l1_to_l2"] {
        let restore_dir = tempfile::tempdir().expect("legacy restore dir");
        if use_legacy_opt_in {
            restore_legacy_backup_allowing_zero_base(
                legacy_archive.to_str().unwrap(),
                restore_dir.path().to_str().unwrap(),
            )
            .expect("restore bloom-less pre-v2 archive via explicit opt-in");
        } else {
            restore_backup(
                legacy_archive.to_str().unwrap(),
                restore_dir.path().to_str().unwrap(),
            )
            .expect("restore pre-v2 archive");
        }

        let upgraded_base =
            std::fs::read(restore_dir.path().join("base.bin")).expect("read restored base");
        assert_eq!(upgraded_base.len(), 24);
        assert_eq!(&upgraded_base[16..24], b"OMNIV2**");

        let restored = OmniKV::open(
            restore_dir.path().join("manifest.json").to_str().unwrap(),
            restore_dir.path().join("wal.bin").to_str().unwrap(),
        )
        .expect("open restored pre-v2 archive");

        match op {
            "gc" => restored
                .run_garbage_collection()
                .expect("restored pre-v2 archive with L0/L1 must run GC"),
            "l1_to_l2" => {
                restored
                    .compact_l1_to_l2()
                    .expect("restored pre-v2 archive with L0/L1 must run L1->L2");
                restored
                    .run_garbage_collection()
                    .expect("restored pre-v2 archive must pass GC after L1->L2");
            }
            _ => unreachable!(),
        }
        verify_keys(&restored, "l1_data", 16);
        verify_keys(&restored, "l0_data", 16);
    }
}

fn assert_restore_rejects_corrupt_base(
    result: Result<(), String>,
    restore_dir: &std::path::Path,
    reason: &str,
) {
    let err = result.expect_err(reason);
    assert!(
        err.contains("corrupt base SSTable") || err.contains("corrupt empty base SSTable"),
        "{reason}: expected staged base SSTable validation error, got: {err}"
    );
    assert!(
        !restore_dir.join("manifest.json").exists(),
        "{reason}: rejected corrupt archive must not publish manifest.json"
    );
}

fn assert_corrupt_archive_fails_closed_on_open(
    archive: &std::path::Path,
    also_reject_legacy_opt_in: bool,
    reason: &str,
) {
    let default_dir = tempfile::tempdir().expect("default corrupt restore dir");
    assert_restore_rejects_corrupt_base(
        restore_backup(
            archive.to_str().unwrap(),
            default_dir.path().to_str().unwrap(),
        ),
        default_dir.path(),
        &format!("default restore: {reason}"),
    );

    if also_reject_legacy_opt_in {
        let opt_in_dir = tempfile::tempdir().expect("opt-in corrupt restore dir");
        assert_restore_rejects_corrupt_base(
            restore_legacy_backup_allowing_zero_base(
                archive.to_str().unwrap(),
                opt_in_dir.path().to_str().unwrap(),
            ),
            opt_in_dir.path(),
            &format!("legacy opt-in restore: {reason}"),
        );
    }
}

#[test]
fn restored_pre_v2_legacy_zero_base_backup_with_l0_and_l1_opens_compacts_and_runs_gc() {
    let source_dir = tempfile::tempdir().expect("source dir");
    let (db, manifest, wal) = open_db(&source_dir);

    put_keys(&db, "l1_data", 16);
    db.compact_sstables().expect("flush first L0");
    db.compact_l0_to_l1().expect("compact to L1");

    put_keys(&db, "l0_data", 16);
    db.compact_sstables().expect("flush second L0");

    let source_base_path = db.load_roots().manifest.base_path.clone();
    drop(db);

    // Replace the untouched initial base with a pre-v2 4096-byte zero placeholder.
    std::fs::write(&source_base_path, vec![0u8; 4096]).expect("write legacy 4096B zero base");
    let db = OmniKV::open(&manifest, &wal).expect("reopen pre-v2 source DB");

    // 1. Fresh backup of the pre-v2 DB writes a valid 24-byte `OMNIV2**` `base.bin`
    //    and records `base_format_v2: true`.
    let fresh_backup = source_dir.path().join("fresh_legacy_backup.tar.gz");
    create_backup_with_wal(&db, &manifest, &wal, fresh_backup.to_str().unwrap())
        .expect("create backup from pre-v2 DB");
    drop(db);

    let archived_base = read_archive_entry(&fresh_backup, "base.bin");
    assert_eq!(archived_base.len(), 24);
    assert_eq!(&archived_base[16..24], b"OMNIV2**");
    let fresh_meta: omni_engine::backup::BackupMetadata =
        serde_json::from_slice(&read_archive_entry(&fresh_backup, "omnikv-backup.json"))
            .expect("parse fresh metadata");
    assert!(fresh_meta.base_format_v2);
    assert_restored_legacy_archive_runs_gc_and_l1_to_l2(&fresh_backup, false);

    // 2. Pre-existing pre-v2 archive (`base_format_v2: false`) with positive
    //    empty `base.bloom` evidence auto-upgrades via default `restore_backup`.
    let zero_base = vec![0u8; 4096];
    let legacy_with_empty_bloom = source_dir.path().join("legacy_empty_bloom.tar.gz");
    repack_backup_archive_with_overrides(
        &fresh_backup,
        &legacy_with_empty_bloom,
        &RepackOverrides {
            replace_base: Some(&zero_base),
            force_legacy_format: true,
            ..RepackOverrides::default()
        },
    );
    assert_restored_legacy_archive_runs_gc_and_l1_to_l2(&legacy_with_empty_bloom, false);

    // 3. Pre-v2 archives WITHOUT `base.bloom` lack positive empty-base metadata
    //    when L0/L1 tables exist: default `restore_backup` fails closed on open
    //    (even if a leftover empty `base.bloom` already sits in `restore_dir`),
    //    while explicit opt-in restores both plain and encrypted archives.
    for (idx, read_seq_floor) in [None, Some(10)].into_iter().enumerate() {
        let legacy_archive = source_dir
            .path()
            .join(format!("legacy_bloomless_{idx}.tar.gz"));
        repack_backup_archive_with_overrides(
            &fresh_backup,
            &legacy_archive,
            &RepackOverrides {
                replace_base: Some(&zero_base),
                omit_base_bloom: true,
                force_legacy_format: true,
                force_read_seq_floor: read_seq_floor,
                ..RepackOverrides::default()
            },
        );
        assert_corrupt_archive_fails_closed_on_open(
            &legacy_archive,
            false,
            "bloom-less non-empty pre-v2 archive must not auto-upgrade without opt-in",
        );
        assert_restored_legacy_archive_runs_gc_and_l1_to_l2(&legacy_archive, true);
    }

    assert_leftover_bloom_and_encrypted_legacy_restore(
        source_dir.path(),
        &source_dir.path().join("legacy_bloomless_0.tar.gz"),
        &legacy_with_empty_bloom,
    );
}

fn assert_leftover_bloom_and_encrypted_legacy_restore(
    scratch_dir: &std::path::Path,
    bloomless_archive: &std::path::Path,
    verified_pre_v2_archive: &std::path::Path,
) {
    // 1. Leftover empty `base.bloom` in `restore_dir` must not bypass `base_bloom_verified`.
    let dirty_restore_dir = tempfile::tempdir().expect("dirty restore dir");
    omni_engine::BloomFilter::new(100)
        .save(
            dirty_restore_dir
                .path()
                .join("base.bloom")
                .to_str()
                .unwrap(),
        )
        .expect("plant leftover empty base.bloom");
    assert_restore_rejects_corrupt_base(
        restore_backup(
            bloomless_archive.to_str().unwrap(),
            dirty_restore_dir.path().to_str().unwrap(),
        ),
        dirty_restore_dir.path(),
        "untracked leftover empty base.bloom must not authorize silent zero-base upgrade",
    );

    // 2. Leftover `omnikv-backup.json` + empty `base.bloom` from a prior pre-v2
    //    restore must NOT be inherited by a later metadata-less, bloom-less archive.
    let retained_meta_dir = tempfile::tempdir().expect("retained metadata restore dir");
    let prev_meta = read_archive_entry(verified_pre_v2_archive, "omnikv-backup.json");
    let prev_bloom = read_archive_entry(verified_pre_v2_archive, "base.bloom");
    std::fs::write(
        retained_meta_dir.path().join("omnikv-backup.json"),
        prev_meta,
    )
    .expect("plant retained pre-v2 metadata");
    std::fs::write(retained_meta_dir.path().join("base.bloom"), prev_bloom)
        .expect("plant retained empty base.bloom");
    let metadata_less_bloomless = scratch_dir.join("metadata_less_bloomless.tar.gz");
    repack_backup_archive_with_overrides(
        bloomless_archive,
        &metadata_less_bloomless,
        &RepackOverrides {
            omit_base_bloom: true,
            omit_metadata: true,
            ..RepackOverrides::default()
        },
    );
    assert_restore_rejects_corrupt_base(
        restore_backup(
            metadata_less_bloomless.to_str().unwrap(),
            retained_meta_dir.path().to_str().unwrap(),
        ),
        retained_meta_dir.path(),
        "retained metadata and sidecar from prior restore must not qualify current archive",
    );

    assert_dirty_dir_opt_in_and_manifest_less_reject(scratch_dir, bloomless_archive);

    // 4. Encrypted bloom-less pre-v2 archive: default fails closed, opt-in restores.
    let encrypted_legacy = scratch_dir.join("legacy_bloomless.omnikv.enc");
    let plain_bytes = std::fs::read(bloomless_archive).expect("read bloomless archive");
    let enc_bytes = omni_engine::crypto::encrypt(&plain_bytes, "legacy-pass").expect("encrypt");
    std::fs::write(&encrypted_legacy, enc_bytes).expect("write encrypted legacy archive");

    let enc_default_dir = tempfile::tempdir().expect("enc default dir");
    assert_restore_rejects_corrupt_base(
        restore_encrypted_backup(
            encrypted_legacy.to_str().unwrap(),
            enc_default_dir.path().to_str().unwrap(),
            "legacy-pass",
        ),
        enc_default_dir.path(),
        "default encrypted restore must fail closed on bloom-less pre-v2 archive",
    );

    let enc_opt_in_dir = tempfile::tempdir().expect("enc opt-in dir");
    restore_encrypted_legacy_backup_allowing_zero_base(
        encrypted_legacy.to_str().unwrap(),
        enc_opt_in_dir.path().to_str().unwrap(),
        "legacy-pass",
    )
    .expect("opt-in encrypted legacy restore");
    let restored = OmniKV::open(
        enc_opt_in_dir
            .path()
            .join("manifest.json")
            .to_str()
            .unwrap(),
        enc_opt_in_dir.path().join("wal.bin").to_str().unwrap(),
    )
    .expect("open opt-in encrypted legacy restore");
    verify_keys(&restored, "l1_data", 16);
    verify_keys(&restored, "l0_data", 16);
}

fn assert_dirty_dir_opt_in_and_manifest_less_reject(
    scratch_dir: &std::path::Path,
    bloomless_archive: &std::path::Path,
) {
    // Retained populated `base.bloom` from an earlier DB must NOT block
    // explicit opt-in restore of a bloom-less pre-v2 archive, and a
    // manifest-less archive must never silently reuse a retained manifest.
    let populated_dirty_dir = tempfile::tempdir().expect("populated dirty dir");
    let mut populated_bloom = omni_engine::BloomFilter::new(100);
    populated_bloom.add(0xDEAD_BEEF);
    populated_bloom
        .save(
            populated_dirty_dir
                .path()
                .join("base.bloom")
                .to_str()
                .unwrap(),
        )
        .expect("plant leftover populated base.bloom");
    restore_legacy_backup_allowing_zero_base(
        bloomless_archive.to_str().unwrap(),
        populated_dirty_dir.path().to_str().unwrap(),
    )
    .expect("opt-in restore ignores retained populated base.bloom");
    let recovered = OmniKV::open(
        populated_dirty_dir
            .path()
            .join("manifest.json")
            .to_str()
            .unwrap(),
        populated_dirty_dir.path().join("wal.bin").to_str().unwrap(),
    )
    .expect("open opt-in restore over dirty populated bloom");
    verify_keys(&recovered, "l1_data", 16);
    verify_keys(&recovered, "l0_data", 16);
    drop(recovered);

    let manifest_less_archive = scratch_dir.join("manifest_less.tar.gz");
    let file = std::fs::File::create(&manifest_less_archive).expect("create manifest-less tar");
    let mut tar = Builder::new(GzEncoder::new(file, Compression::default()));
    append_repacked_entry(&mut tar, "base.bin", &[0u8; 4096]);
    tar.finish().expect("finish manifest-less tar");
    tar.into_inner().expect("inner").finish().expect("gzip");
    let missing_manifest_err = restore_backup(
        manifest_less_archive.to_str().unwrap(),
        populated_dirty_dir.path().to_str().unwrap(),
    )
    .expect_err("manifest-less archive must not reuse retained manifest.json");
    assert!(
        missing_manifest_err.contains("missing manifest.json"),
        "expected missing manifest.json error, got {missing_manifest_err}"
    );
}

#[test]
fn already_restored_legacy_empty_backup_upgrades_on_open_and_survives_flush_backup_and_reopen() {
    let dir = tempfile::tempdir().expect("pre-restored legacy empty backup dir");
    let manifest_path = dir.path().join("manifest.json");
    let base_path = dir.path().join("base.bin");
    let heap_path = dir.path().join("heap.bin");
    let wal_path = dir.path().join("wal.bin");

    std::fs::write(&base_path, vec![0u8; 4096]).expect("write legacy 4096B zero base.bin");
    std::fs::write(&heap_path, b"").expect("write empty heap.bin");
    let manifest = omni_engine::Manifest {
        format_version: omni_engine::MANIFEST_FORMAT_VERSION,
        heap_path: heap_path.to_string_lossy().to_string(),
        base_path: base_path.to_string_lossy().to_string(),
        sstables: Vec::new(),
        l1_sstables: Vec::new(),
        max_seq: 0,
        wal_checkpoint_seq: 0,
        read_seq_floor: 0,
        wal_path: None,
    };
    manifest
        .save(manifest_path.to_str().unwrap())
        .expect("save legacy empty restored manifest");

    let db = OmniKV::open(manifest_path.to_str().unwrap(), wal_path.to_str().unwrap())
        .expect("open already-restored empty pre-v2 backup");
    let upgraded_base = std::fs::read(&base_path).expect("read upgraded base.bin");
    assert_eq!(upgraded_base.len(), 24);
    assert_eq!(&upgraded_base[16..24], b"OMNIV2**");

    // Committing and flushing to L0 must NOT self-brick live reads, backup,
    // compaction, GC, or reopen when `manifest.sstables` becomes non-empty.
    put_keys(&db, "post_open", 8);
    db.compact_sstables().expect("first L0 flush must succeed");
    assert_eq!(
        db.scan("post_open:", "post_open:~", db.get_seq())
            .expect("scan after first L0 flush")
            .len(),
        8
    );

    let backup_out = dir.path().join("after_flush.tar.gz");
    create_backup_with_wal(
        &db,
        manifest_path.to_str().unwrap(),
        wal_path.to_str().unwrap(),
        backup_out.to_str().unwrap(),
    )
    .expect("backup after first L0 flush must succeed");
    drop(db);

    let reopened = OmniKV::open(manifest_path.to_str().unwrap(), wal_path.to_str().unwrap())
        .expect("reopen after first L0 flush must not self-brick");
    reopened.compact_l0_to_l1().expect("L0->L1 after reopen");
    reopened.compact_l1_to_l2().expect("L1->L2 after reopen");
    reopened.run_garbage_collection().expect("GC after reopen");
    verify_keys(&reopened, "post_open", 8);
}

#[test]
fn create_backup_rejects_corrupt_source_tables_without_leaving_partial_archive() {
    let source_dir = tempfile::tempdir().expect("corrupt backup source dir");
    let (db, manifest_str, wal_str) = open_db(&source_dir);

    put_keys(&db, "live", 8);
    db.compact_sstables().expect("flush L0");

    let corrupt_file = source_dir.path().join("corrupt_table.sst");
    std::fs::write(&corrupt_file, vec![0xFF; 64]).expect("write corrupt table");

    let orig_manifest = omni_engine::Manifest::load(&manifest_str).expect("load orig manifest");

    // Also build a table whose Block 0 start record, sparse index, and footer
    // remain intact, while non-indexed Record 1 inside Block 0 is corrupted.
    let mut mid_block_corrupt =
        std::fs::read(&orig_manifest.sstables[0]).expect("read live L0 table");
    let (_, rec0_len) =
        omni_engine::OmniRecord::decode(&mid_block_corrupt).expect("decode indexed first record");
    mid_block_corrupt[rec0_len..rec0_len + 12].fill(0xFF);
    let mid_corrupt_file = source_dir.path().join("mid_block_corrupt.sst");
    std::fs::write(&mid_corrupt_file, &mid_block_corrupt).expect("write mid-block corrupt table");

    // Pre-create a healthy backup at `existing_out` to prove failed validation
    // never overwrites an existing good backup archive.
    let existing_out = source_dir.path().join("existing_good.tar.gz");
    create_backup_with_wal(&db, &manifest_str, &wal_str, existing_out.to_str().unwrap())
        .expect("create initial healthy backup");
    let existing_good_bytes = std::fs::read(&existing_out).expect("read healthy backup");

    for (label, mutate_l0, victim_path, target_out) in [
        ("corrupt_base", false, &corrupt_file, None),
        ("corrupt_l0", true, &corrupt_file, None),
        (
            "corrupt_l0_non_indexed_record",
            true,
            &mid_corrupt_file,
            Some(&existing_out),
        ),
        (
            "corrupt_base_non_indexed_record",
            false,
            &mid_corrupt_file,
            Some(&existing_out),
        ),
    ] {
        let mut tampered = orig_manifest.clone();
        if mutate_l0 {
            tampered.sstables[0] = victim_path.to_string_lossy().to_string();
        } else {
            tampered.base_path = victim_path.to_string_lossy().to_string();
        }
        tampered
            .save(&manifest_str)
            .expect("save tampered manifest");

        let fresh_out = source_dir.path().join(format!("{label}.tar.gz"));
        let out_path = target_out.unwrap_or(&fresh_out);
        let err = create_backup_with_wal(&db, &manifest_str, &wal_str, out_path.to_str().unwrap())
            .expect_err("backup must reject corrupt source SSTable");
        assert!(
            err.contains("Validate source"),
            "{label}: expected source SSTable validation error, got {err}"
        );
        if target_out.is_some() {
            assert_eq!(
                std::fs::read(out_path).expect("read preserved backup"),
                existing_good_bytes,
                "{label}: failed backup must not overwrite existing good archive"
            );
        } else {
            assert!(
                !out_path.exists(),
                "{label}: failed backup must not leave partial archive at output path"
            );
        }
        let prefix = format!("{}.", out_path.file_name().unwrap().to_string_lossy());
        let staged_leftovers: Vec<String> = std::fs::read_dir(source_dir.path())
            .expect("read source dir")
            .filter_map(|entry| {
                let name = entry.ok()?.file_name().to_string_lossy().to_string();
                name.starts_with(&prefix).then_some(name)
            })
            .collect();
        assert_eq!(
            staged_leftovers,
            Vec::<String>::new(),
            "{label}: failed backup must clean up temporary staging files"
        );
    }
    orig_manifest
        .save(&manifest_str)
        .expect("restore original manifest");
}

#[test]
fn restore_does_not_upgrade_corrupted_zero_filled_4096_byte_generated_base() {
    let source_dir = tempfile::tempdir().expect("source dir");
    let (db, manifest, wal) = open_db(&source_dir);

    // One 2010-byte key produces an exact 4096-byte generated L2 base table.
    let key_2010 = "g".repeat(2010);
    let mut b1 = WriteBatch::new();
    b1.set(&key_2010, "live_base_val".into())
        .expect("stage 2010B key");
    db.commit_batch(&b1).expect("commit 2010B key");
    db.compact_sstables().expect("flush L0");
    db.compact_l0_to_l1().expect("compact L0->L1");
    db.compact_l1_to_l2().expect("compact L1->L2");
    assert_eq!(
        std::fs::metadata(&db.load_roots().manifest.base_path)
            .expect("generated base metadata")
            .len(),
        4096
    );

    put_keys(&db, "l0_extra", 4);
    db.compact_sstables().expect("flush extra L0");

    let valid_backup = source_dir.path().join("valid_4096_base.tar.gz");
    create_backup_with_wal(&db, &manifest, &wal, valid_backup.to_str().unwrap())
        .expect("create valid backup");
    drop(db);

    let zero_base = vec![0u8; 4096];
    let empty_bloom_json =
        serde_json::to_vec(&omni_engine::BloomFilter::new(100)).expect("serialize empty bloom");

    assert_corrupt_4096_base_cases(
        source_dir.path(),
        &valid_backup,
        &zero_base,
        &empty_bloom_json,
    );
    assert_encrypted_modern_missing_bloom_fails_closed(
        source_dir.path(),
        &source_dir.path().join("modern_missing_bloom.tar.gz"),
    );
    assert_nested_zero_base_not_authorized_by_top_level_bloom(
        source_dir.path(),
        &valid_backup,
        &zero_base,
        &empty_bloom_json,
    );
}

fn assert_corrupt_4096_base_cases(
    scratch_dir: &std::path::Path,
    valid_backup: &std::path::Path,
    zero_base: &[u8],
    empty_bloom_json: &[u8],
) {
    let corrupt_bloom_json = br#"{"bitset":[],"num_bits":0,"num_hashes":0}"#;

    let cases: [(&str, RepackOverrides<'_>, bool); 7] = [
        (
            "modern_populated_bloom",
            RepackOverrides {
                replace_base: Some(zero_base),
                ..RepackOverrides::default()
            },
            true,
        ),
        (
            "modern_missing_bloom",
            RepackOverrides {
                replace_base: Some(zero_base),
                omit_base_bloom: true,
                ..RepackOverrides::default()
            },
            true,
        ),
        (
            "modern_empty_bloom",
            RepackOverrides {
                replace_base: Some(zero_base),
                replace_base_bloom: Some(empty_bloom_json),
                ..RepackOverrides::default()
            },
            true,
        ),
        (
            "legacy_populated_bloom",
            RepackOverrides {
                replace_base: Some(zero_base),
                force_legacy_format: true,
                ..RepackOverrides::default()
            },
            true,
        ),
        (
            "legacy_corrupt_bloom",
            RepackOverrides {
                replace_base: Some(zero_base),
                replace_base_bloom: Some(corrupt_bloom_json),
                force_legacy_format: true,
                ..RepackOverrides::default()
            },
            true,
        ),
        (
            "legacy_nonzero_checkpoint",
            RepackOverrides {
                replace_base: Some(zero_base),
                omit_base_bloom: true,
                force_legacy_format: true,
                force_wal_checkpoint_seq: Some(5),
                ..RepackOverrides::default()
            },
            true,
        ),
        (
            "metadata_stripped_empty_bloom",
            RepackOverrides {
                replace_base: Some(zero_base),
                replace_base_bloom: Some(empty_bloom_json),
                omit_metadata: true,
                ..RepackOverrides::default()
            },
            false,
        ),
    ];

    for (label, overrides, also_reject_opt_in) in cases {
        let archive = scratch_dir.join(format!("{label}.tar.gz"));
        repack_backup_archive_with_overrides(valid_backup, &archive, &overrides);
        assert_corrupt_archive_fails_closed_on_open(
            &archive,
            also_reject_opt_in,
            &format!("{label}: zero-filled 4096B generated base must fail closed on open"),
        );
    }
}

fn assert_nested_zero_base_not_authorized_by_top_level_bloom(
    scratch_dir: &std::path::Path,
    valid_backup: &std::path::Path,
    zero_base: &[u8],
    empty_bloom_json: &[u8],
) {
    use flate2::read::GzDecoder;
    use omni_engine::backup::BackupMetadata;
    use std::io::Read;
    use tar::Archive;

    // Build a pre-v2 archive containing verified top-level `base.bin` + empty
    // `base.bloom`, while `manifest.json` points to `nested/base.bin` alongside
    // an unverified empty `nested/base.bloom`. Top-level verification must NOT
    // authorize converting `nested/base.bin`.
    let src_file = std::fs::File::open(valid_backup).expect("open valid backup");
    let mut archive = Archive::new(GzDecoder::new(src_file));
    let mut entries: Vec<(String, Vec<u8>)> = Vec::new();
    let mut meta: Option<BackupMetadata> = None;
    for entry in archive.entries().expect("entries") {
        let mut entry = entry.expect("entry");
        let path = entry
            .path()
            .expect("path")
            .to_string_lossy()
            .replace('\\', "/");
        let mut bytes = Vec::new();
        entry.read_to_end(&mut bytes).expect("read");
        if path == "omnikv-backup.json" {
            meta = Some(serde_json::from_slice(&bytes).expect("parse meta"));
            continue;
        }
        if path == "manifest.json" {
            let mut m: omni_engine::Manifest = serde_json::from_slice(&bytes).expect("manifest");
            m.base_path = "nested/base.bin".to_string();
            bytes = serde_json::to_vec_pretty(&m).expect("serialize manifest");
        } else if path == "base.bloom" {
            empty_bloom_json.clone_into(&mut bytes);
        }
        entries.push((path, bytes));
    }

    let mut metadata = meta.expect("meta");
    metadata.base_format_v2 = false;
    metadata.files.clear();

    let nested_archive = scratch_dir.join("nested_zero_base.tar.gz");
    let dst_file = std::fs::File::create(&nested_archive).expect("create nested archive");
    let mut tar = Builder::new(GzEncoder::new(dst_file, Compression::default()));
    for (path, bytes) in &entries {
        append_repacked_entry(&mut tar, path, bytes);
        metadata
            .files
            .push(omni_engine::backup::BackupFileMetadata {
                path: path.clone(),
                bytes: bytes.len() as u64,
                crc32: crc32fast::hash(bytes),
            });
    }
    // Include `nested/base.bin` (4096 zeros) and `nested/base.bloom` (empty)
    // in the archive and metadata so metadata verification succeeds while
    // canonical top-level path binding still refuses to convert `nested/base.bin`.
    for (nested_path, nested_bytes) in [
        ("nested/base.bin", zero_base),
        ("nested/base.bloom", empty_bloom_json),
    ] {
        append_repacked_entry(&mut tar, nested_path, nested_bytes);
        metadata
            .files
            .push(omni_engine::backup::BackupFileMetadata {
                path: nested_path.to_string(),
                bytes: nested_bytes.len() as u64,
                crc32: crc32fast::hash(nested_bytes),
            });
    }
    let meta_bytes = serde_json::to_vec_pretty(&metadata).expect("serialize nested metadata");
    append_repacked_entry(&mut tar, "omnikv-backup.json", &meta_bytes);
    tar.finish().expect("finish tar");
    tar.into_inner().expect("inner").finish().expect("gzip");

    for opt_in in [false, true] {
        let restore_dir = tempfile::tempdir().expect("nested restore dir");
        let res = if opt_in {
            restore_legacy_backup_allowing_zero_base(
                nested_archive.to_str().unwrap(),
                restore_dir.path().to_str().unwrap(),
            )
        } else {
            restore_backup(
                nested_archive.to_str().unwrap(),
                restore_dir.path().to_str().unwrap(),
            )
        };
        assert_restore_rejects_corrupt_base(
            res,
            restore_dir.path(),
            &format!(
                "nested base must not be converted using top-level evidence (opt_in={opt_in})"
            ),
        );
    }
}

fn assert_encrypted_modern_missing_bloom_fails_closed(
    scratch_dir: &std::path::Path,
    modern_missing_archive: &std::path::Path,
) {
    let enc_modern_missing = scratch_dir.join("modern_missing_bloom.omnikv.enc");
    let raw_missing = std::fs::read(modern_missing_archive).expect("read modern_missing_bloom");
    let enc_missing =
        omni_engine::crypto::encrypt(&raw_missing, "modern-pass").expect("encrypt modern");
    std::fs::write(&enc_modern_missing, enc_missing).expect("write encrypted modern");
    for opt_in in [false, true] {
        let restore_dir = tempfile::tempdir().expect("enc modern restore dir");
        let res = if opt_in {
            restore_encrypted_legacy_backup_allowing_zero_base(
                enc_modern_missing.to_str().unwrap(),
                restore_dir.path().to_str().unwrap(),
                "modern-pass",
            )
        } else {
            restore_encrypted_backup(
                enc_modern_missing.to_str().unwrap(),
                restore_dir.path().to_str().unwrap(),
                "modern-pass",
            )
        };
        assert_restore_rejects_corrupt_base(
            res,
            restore_dir.path(),
            &format!("encrypted modern missing-bloom archive must fail closed (opt_in={opt_in})"),
        );
    }
}

#[cfg(unix)]
#[test]
fn backup_preserves_existing_destination_mode_without_forcing_new_mode() {
    use std::os::unix::fs::PermissionsExt;

    let source_dir = tempfile::tempdir().expect("source dir");
    let (db, manifest, wal) = open_db(&source_dir);
    put_keys(&db, "perm", 4);

    // Reference mode produced by default process umask.
    let ref_file = source_dir.path().join("umask_ref");
    std::fs::File::create(&ref_file).expect("create reference file");
    let default_mode = std::fs::metadata(&ref_file)
        .expect("ref metadata")
        .permissions()
        .mode()
        & 0o777;

    // New plain and encrypted backups keep the default umask mode.
    let plain_path = source_dir.path().join("plain.tar.gz");
    let enc_path = source_dir.path().join("enc.omnikv.enc");
    create_backup_with_wal(&db, &manifest, &wal, plain_path.to_str().unwrap())
        .expect("create new plain backup");
    create_encrypted_backup_with_wal(
        &db,
        &manifest,
        &wal,
        enc_path.to_str().unwrap(),
        "passphrase",
    )
    .expect("create new encrypted backup");
    assert_eq!(
        std::fs::metadata(&plain_path)
            .expect("new plain metadata")
            .permissions()
            .mode()
            & 0o777,
        default_mode
    );
    assert_eq!(
        std::fs::metadata(&enc_path)
            .expect("new encrypted metadata")
            .permissions()
            .mode()
            & 0o777,
        default_mode
    );

    // Overwriting existing destinations preserves their mode (choose a mode
    // distinct from `default_mode` so the check is non-vacuous even under umask 0077).
    let target_mode = if default_mode == 0o600 { 0o640 } else { 0o600 };
    std::fs::set_permissions(&plain_path, std::fs::Permissions::from_mode(target_mode))
        .expect("chmod plain target_mode");
    std::fs::set_permissions(&enc_path, std::fs::Permissions::from_mode(target_mode))
        .expect("chmod encrypted target_mode");

    create_backup_with_wal(&db, &manifest, &wal, plain_path.to_str().unwrap())
        .expect("overwrite custom-mode plain backup");
    create_encrypted_backup_with_wal(
        &db,
        &manifest,
        &wal,
        enc_path.to_str().unwrap(),
        "passphrase",
    )
    .expect("overwrite custom-mode encrypted backup");

    assert_eq!(
        std::fs::metadata(&plain_path)
            .expect("overwritten plain metadata")
            .permissions()
            .mode()
            & 0o777,
        target_mode
    );
    assert_eq!(
        std::fs::metadata(&enc_path)
            .expect("overwritten encrypted metadata")
            .permissions()
            .mode()
            & 0o777,
        target_mode
    );
}

#[test]
fn create_backup_rejects_corrupt_source_heap_and_wal_preserving_existing_archive() {
    let source_dir = tempfile::tempdir().expect("source dir");
    let (db, manifest_str, wal_str) = open_db(&source_dir);
    put_keys(&db, "heap_wal", 12);
    db.compact_sstables().expect("flush L0");

    let existing_out = source_dir.path().join("existing_healthy.tar.gz");
    create_backup_with_wal(&db, &manifest_str, &wal_str, existing_out.to_str().unwrap())
        .expect("create baseline backup");
    let healthy_bytes = std::fs::read(&existing_out).expect("read baseline backup");

    let heap_path = db.load_roots().manifest.heap_path.clone();
    let orig_heap = std::fs::read(&heap_path).expect("read orig heap");
    let orig_wal = std::fs::read(&wal_str).expect("read orig wal");

    // 1. Corrupt byte inside live `heap.bin` referenced by an L0 SSTable.
    let mut bitflipped_heap = orig_heap.clone();
    bitflipped_heap[0] ^= 0x5A;
    std::fs::write(&heap_path, &bitflipped_heap).expect("corrupt heap byte");
    let heap_err =
        create_backup_with_wal(&db, &manifest_str, &wal_str, existing_out.to_str().unwrap())
            .expect_err("backup must reject corrupt source heap payload");
    assert!(
        heap_err.contains("Validate source"),
        "expected heap validation error, got: {heap_err}"
    );
    assert_eq!(
        std::fs::read(&existing_out).expect("read preserved backup"),
        healthy_bytes,
        "failed heap validation must not clobber existing backup"
    );

    // 2. Truncated `heap.bin` leaving SSTable pointers out of bounds.
    std::fs::write(&heap_path, &orig_heap[..orig_heap.len() / 2]).expect("truncate heap");
    let trunc_err =
        create_backup_with_wal(&db, &manifest_str, &wal_str, existing_out.to_str().unwrap())
            .expect_err("backup must reject truncated source heap");
    assert!(
        trunc_err.contains("Validate source"),
        "expected truncated heap validation error, got: {trunc_err}"
    );
    assert_eq!(
        std::fs::read(&existing_out).expect("read preserved backup"),
        healthy_bytes
    );
    std::fs::write(&heap_path, &orig_heap).expect("restore healthy heap");

    // 3. Corrupt trailing bytes appended to `wal.bin`.
    let mut corrupt_wal = orig_wal.clone();
    corrupt_wal.extend_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF, 0x01]);
    std::fs::write(&wal_str, &corrupt_wal).expect("corrupt wal tail");
    let wal_err =
        create_backup_with_wal(&db, &manifest_str, &wal_str, existing_out.to_str().unwrap())
            .expect_err("backup must reject corrupt source WAL");
    assert!(
        wal_err.contains("Validate source WAL"),
        "expected WAL validation error, got: {wal_err}"
    );
    assert_eq!(
        std::fs::read(&existing_out).expect("read preserved backup"),
        healthy_bytes,
        "failed WAL validation must not clobber existing backup"
    );
    std::fs::write(&wal_str, &orig_wal).expect("restore healthy wal");
}

#[test]
fn restore_backup_stages_atomically_and_leaves_target_untouched_on_errors() {
    let source_dir = tempfile::tempdir().expect("source dir");
    let (db, manifest_str, wal_str) = open_db(&source_dir);
    put_keys(&db, "atomic_restore", 10);

    let good_archive = source_dir.path().join("good.tar.gz");
    create_backup_with_wal(&db, &manifest_str, &wal_str, good_archive.to_str().unwrap())
        .expect("create good archive");
    drop(db);

    // Pre-populate target directory with a valid sentinel DB/manifest so we can
    // prove failed restores never overwrite or leave staging directories behind.
    let target_dir = tempfile::tempdir().expect("target dir");
    let sentinel_manifest = target_dir.path().join("manifest.json");
    std::fs::write(&sentinel_manifest, b"{\"sentinel\":true}").expect("write sentinel manifest");

    // 1. Archive with a mismatched file CRC in `omnikv-backup.json`.
    let bad_crc_archive = source_dir.path().join("bad_crc.tar.gz");
    {
        use flate2::read::GzDecoder;
        use std::io::Read;
        use tar::Archive;

        let mut archive = Archive::new(GzDecoder::new(
            std::fs::File::open(&good_archive).expect("open"),
        ));
        let mut tar = Builder::new(GzEncoder::new(
            std::fs::File::create(&bad_crc_archive).expect("create bad crc"),
            Compression::default(),
        ));
        for entry in archive.entries().expect("entries") {
            let mut entry = entry.expect("entry");
            let path = entry
                .path()
                .expect("path")
                .to_string_lossy()
                .replace('\\', "/");
            let mut bytes = Vec::new();
            entry.read_to_end(&mut bytes).expect("read");
            if path == "heap.bin" && !bytes.is_empty() {
                bytes[0] ^= 0xFF;
            }
            append_repacked_entry(&mut tar, &path, &bytes);
        }
        tar.finish().expect("finish");
        tar.into_inner().expect("inner").finish().expect("gzip");
    }

    // 2. Truncated gzip archive and 3. Bit-flipped gzip CRC32/ISIZE trailer.
    let good_bytes = std::fs::read(&good_archive).expect("read good bytes");
    let truncated_archive = source_dir.path().join("truncated.tar.gz");
    std::fs::write(&truncated_archive, &good_bytes[..good_bytes.len() / 2])
        .expect("write truncated archive");
    let mut bad_trailer = good_bytes.clone();
    let trailer_pos = bad_trailer.len() - 4;
    bad_trailer[trailer_pos] ^= 0x01;
    let bad_trailer_archive = source_dir.path().join("bad_gzip_trailer.tar.gz");
    std::fs::write(&bad_trailer_archive, &bad_trailer).expect("write bad trailer archive");

    let extra_byte_archive = source_dir.path().join("extra_byte.tar.gz");
    let mut extra_byte = good_bytes;
    extra_byte.push(0);
    std::fs::write(&extra_byte_archive, extra_byte).unwrap();

    for (label, archive_path) in [
        ("bad_crc", &bad_crc_archive),
        ("truncated_gzip", &truncated_archive),
        ("bad_gzip_trailer", &bad_trailer_archive),
        ("extra_byte", &extra_byte_archive),
    ] {
        let err = restore_backup(
            archive_path.to_str().unwrap(),
            target_dir.path().to_str().unwrap(),
        )
        .expect_err("corrupt backup must fail restore");
        if label == "bad_crc" {
            assert!(
                err.contains("heap.bin") && err.contains("crc32"),
                "{label}: restore must reach file CRC validation for heap.bin, got: {err}"
            );
        } else if label == "extra_byte" {
            assert!(err.contains("trailing data after gzip member"), "{err}");
        } else {
            assert!(
                !err.is_empty(),
                "{label}: restore must report diagnostic gzip/archive error"
            );
        }
        assert_eq!(
            std::fs::read(&sentinel_manifest).expect("read sentinel manifest"),
            b"{\"sentinel\":true}",
            "{label}: failed restore must leave pre-existing manifest untouched"
        );
        let leftovers: Vec<String> = std::fs::read_dir(target_dir.path())
            .expect("read target dir")
            .filter_map(|e| {
                let name = e.ok()?.file_name().to_string_lossy().to_string();
                (name != "manifest.json").then_some(name)
            })
            .collect();
        assert_eq!(
            leftovers,
            Vec::<String>::new(),
            "{label}: failed restore must leave zero staged or partial files"
        );
    }
}

#[test]
fn restore_rejects_archive_containing_reserved_lock_entry() {
    let source_dir = tempfile::tempdir().expect("source dir");
    let (db, manifest_str, wal_str) = open_db(&source_dir);
    put_keys(&db, "lock_guard", 4);
    let good_archive = source_dir.path().join("good.tar.gz");
    create_backup_with_wal(&db, &manifest_str, &wal_str, good_archive.to_str().unwrap())
        .expect("create good backup");
    drop(db);

    for (label, bad_entry, expected_diag) in [
        ("top_level_lock", "LOCK", "reserved database lock path"),
        (
            "nested_under_lock",
            "LOCK/foo.bin",
            "reserved database lock path",
        ),
        (
            "top_level_ledger",
            ".omnikv_restore_generations.json",
            "reserved restore ledger path",
        ),
        (
            "nested_under_ledger",
            ".omnikv_restore_generations.json/foo.bin",
            "reserved restore ledger path",
        ),
        (
            "top_level_dir_sync_marker",
            ".omnikv_dir_sync_pending",
            "reserved directory sync marker path",
        ),
        (
            "nested_under_dir_sync_marker",
            ".omnikv_dir_sync_pending/foo.bin",
            "reserved directory sync marker path",
        ),
    ] {
        let crafted = source_dir.path().join(format!("with_{label}.tar.gz"));
        {
            let src_file = std::fs::File::open(&good_archive).expect("open good archive");
            let mut src_tar = tar::Archive::new(flate2::read::GzDecoder::new(src_file));
            let dst_file = std::fs::File::create(&crafted).expect("create crafted archive");
            let mut dst_tar = Builder::new(GzEncoder::new(dst_file, Compression::default()));
            for entry in src_tar.entries().expect("entries") {
                let mut entry = entry.expect("entry");
                let path = entry.path().expect("path").to_string_lossy().to_string();
                let mut bytes = Vec::new();
                std::io::Read::read_to_end(&mut entry, &mut bytes).expect("read entry");
                append_repacked_entry(&mut dst_tar, &path, &bytes);
            }
            append_repacked_entry(&mut dst_tar, bad_entry, b"forged reserved");
            dst_tar.finish().expect("finish tar");
            dst_tar.into_inner().expect("inner").finish().expect("gzip");
        }

        let restore_dir = tempfile::tempdir().expect("restore dir");
        let err = restore_backup(
            crafted.to_str().unwrap(),
            restore_dir.path().to_str().unwrap(),
        )
        .expect_err("archive containing reserved path must be rejected");
        assert!(
            err.contains(expected_diag),
            "{label}: expected '{expected_diag}', got: {err}"
        );
        assert!(
            !restore_dir.path().join("manifest.json").exists(),
            "{label}: rejected archive must not publish manifest.json"
        );
    }
}

#[cfg(unix)]
#[test]
fn restore_rejects_outside_symlink_before_creating_descendant_directories() {
    use std::os::unix::fs::symlink;

    let source_dir = tempfile::tempdir().expect("source dir");
    let (db, manifest_str, wal_str) = open_db(&source_dir);
    put_keys(&db, "sym_guard", 4);
    let good_archive = source_dir.path().join("good.tar.gz");
    create_backup_with_wal(&db, &manifest_str, &wal_str, good_archive.to_str().unwrap())
        .expect("create good backup");
    drop(db);

    // Craft an archive containing a nested path `sstables/deep/escape.bin`.
    let crafted = source_dir.path().join("nested_escape.tar.gz");
    {
        let src_file = std::fs::File::open(&good_archive).expect("open good archive");
        let mut src_tar = tar::Archive::new(flate2::read::GzDecoder::new(src_file));
        let dst_file = std::fs::File::create(&crafted).expect("create crafted archive");
        let mut dst_tar = Builder::new(GzEncoder::new(dst_file, Compression::default()));
        for entry in src_tar.entries().expect("entries") {
            let mut entry = entry.expect("entry");
            let path = entry.path().expect("path").to_string_lossy().to_string();
            if path == "omnikv-backup.json" {
                continue;
            }
            let mut bytes = Vec::new();
            std::io::Read::read_to_end(&mut entry, &mut bytes).expect("read entry");
            append_repacked_entry(&mut dst_tar, &path, &bytes);
        }
        append_repacked_entry(&mut dst_tar, "sstables/deep/escape.bin", b"payload");
        dst_tar.finish().expect("finish tar");
        dst_tar.into_inner().expect("inner").finish().expect("gzip");
    }

    let outside_dir = tempfile::tempdir().expect("outside dir");
    let restore_dir = tempfile::tempdir().expect("restore dir");
    symlink(outside_dir.path(), restore_dir.path().join("sstables"))
        .expect("plant symlink escaping restore root");

    let err = restore_backup(
        crafted.to_str().unwrap(),
        restore_dir.path().to_str().unwrap(),
    )
    .expect_err("restore through symlink escaping root must fail");
    assert!(
        err.contains("symlink"),
        "expected symlink rejection error, got: {err}"
    );
    assert!(
        !outside_dir.path().join("deep").exists(),
        "restore must reject symlink BEFORE creating descendant directories outside restore root"
    );
}

#[test]
fn overwrite_restore_supports_subsequent_backup_and_repeated_overwrites() {
    let dir_a = tempfile::tempdir().expect("dir a");
    let (db_a, manifest_a, wal_a) = open_db(&dir_a);
    put_keys(&db_a, "gen_a", 5);
    let archive_a = dir_a.path().join("a.tar.gz");
    create_backup_with_wal(&db_a, &manifest_a, &wal_a, archive_a.to_str().unwrap())
        .expect("backup a");
    drop(db_a);

    let dir_b = tempfile::tempdir().expect("dir b");
    let (db_b, manifest_b, wal_b) = open_db(&dir_b);
    put_keys(&db_b, "gen_b", 6);
    let archive_b = dir_b.path().join("b.tar.gz");
    create_backup_with_wal(&db_b, &manifest_b, &wal_b, archive_b.to_str().unwrap())
        .expect("backup b");
    drop(db_b);

    // Restore into a brand-new nested nonexistent path (verifying ancestor
    // creation + syncing), then overwrite with A, then overwrite with B, then
    // back up the overwritten DB with WAL and restore into a fresh directory.
    let outer = tempfile::tempdir().expect("outer");
    let target_nested = outer.path().join("nested").join("db_target");
    restore_backup(archive_a.to_str().unwrap(), target_nested.to_str().unwrap())
        .expect("fresh restore into nested nonexistent dir");

    let target_manifest = target_nested.join("manifest.json");
    let target_wal = target_nested.join("wal.bin");
    {
        let db = OmniKV::open(
            target_manifest.to_str().unwrap(),
            target_wal.to_str().unwrap(),
        )
        .expect("open nested restore");
        verify_keys(&db, "gen_a", 5);
    }

    // Overwrite closed target with B, then overwrite again with A.
    restore_backup(archive_b.to_str().unwrap(), target_nested.to_str().unwrap())
        .expect("first overwrite restore");
    {
        let db = OmniKV::open(
            target_manifest.to_str().unwrap(),
            target_wal.to_str().unwrap(),
        )
        .expect("open after first overwrite");
        verify_keys(&db, "gen_b", 6);
        assert_eq!(db.find("gen_a:0000", db.get_seq()).expect("find"), None);
        put_keys(&db, "post_overwrite", 3);

        // Taking a new backup from the generation-swapped DB must locate its
        // active manifest-bound WAL automatically.
        let follow_up_archive = outer.path().join("follow_up.tar.gz");
        create_backup_with_wal(
            &db,
            target_manifest.to_str().unwrap(),
            target_wal.to_str().unwrap(),
            follow_up_archive.to_str().unwrap(),
        )
        .expect("backup generation-swapped DB with WAL");

        let final_dir = tempfile::tempdir().expect("final dir");
        restore_backup(
            follow_up_archive.to_str().unwrap(),
            final_dir.path().to_str().unwrap(),
        )
        .expect("restore follow-up backup");
        let final_db = OmniKV::open(
            final_dir.path().join("manifest.json").to_str().unwrap(),
            final_dir.path().join("wal.bin").to_str().unwrap(),
        )
        .expect("open final db");
        verify_keys(&final_db, "gen_b", 6);
        verify_keys(&final_db, "post_overwrite", 3);
    }

    assert_repeated_overwrite_prunes_retired_and_retains_unretired_ledger(
        &target_nested,
        &archive_a,
        &target_manifest,
        &target_wal,
    );
}

fn assert_repeated_overwrite_prunes_retired_and_retains_unretired_ledger(
    target_nested: &std::path::Path,
    archive_a: &std::path::Path,
    target_manifest: &std::path::Path,
    target_wal: &std::path::Path,
) {
    // Capture the first overwrite generation name and plant a still-existing
    // unretired generation in the ledger before running the second overwrite.
    let ledger_path = target_nested.join(".omnikv_restore_generations.json");
    let first_ledger: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&ledger_path).expect("read first ledger"))
            .expect("parse first ledger");
    let first_gen_dir = first_ledger["generations"][0]["dir_name"]
        .as_str()
        .expect("first gen dir")
        .to_string();
    let unretired_dir = target_nested.join("restore_gen_unretired_1");
    std::fs::create_dir(&unretired_dir).expect("create unretired dir");
    let mut seeded_ledger = first_ledger;
    seeded_ledger["generations"]
        .as_array_mut()
        .expect("generations array")
        .push(serde_json::json!({
            "dir_name": "restore_gen_unretired_1",
            "wal_name": "wal.restore_gen_unretired_1.bin",
        }));
    std::fs::write(
        &ledger_path,
        serde_json::to_vec(&seeded_ledger).expect("encode seeded ledger"),
    )
    .expect("write seeded ledger");

    // Second overwrite retires the first generation directory cleanly, prunes
    // it from `.omnikv_restore_generations.json`, and keeps both the new active
    // generation and the still-present unretired generation in the ledger.
    restore_backup(archive_a.to_str().unwrap(), target_nested.to_str().unwrap())
        .expect("second overwrite restore");
    let second_ledger: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&ledger_path).expect("ledger must survive retire"))
            .expect("parse second ledger");
    let recorded_dirs: Vec<&str> = second_ledger["generations"]
        .as_array()
        .expect("generations array")
        .iter()
        .filter_map(|rec| rec["dir_name"].as_str())
        .collect();
    assert!(
        !recorded_dirs.contains(&first_gen_dir.as_str()),
        "retired first generation must be pruned from ledger: {recorded_dirs:?}"
    );
    assert!(
        recorded_dirs.contains(&"restore_gen_unretired_1"),
        "still-existing unretired generation must be retained in ledger: {recorded_dirs:?}"
    );
    assert_eq!(
        recorded_dirs.len(),
        2,
        "ledger should contain active generation plus unretired orphan: {recorded_dirs:?}"
    );

    let reopened = OmniKV::open(
        target_manifest.to_str().unwrap(),
        target_wal.to_str().unwrap(),
    )
    .expect("open after second overwrite");
    assert!(
        !unretired_dir.exists(),
        "OmniKV::open must scavenge retained unretired orphan from ledger"
    );
    let gen_dirs: Vec<String> = std::fs::read_dir(target_nested)
        .expect("read target nested")
        .filter_map(|e| {
            let name = e.ok()?.file_name().to_string_lossy().to_string();
            name.starts_with("restore_gen_").then_some(name)
        })
        .collect();
    assert_eq!(
        gen_dirs.len(),
        1,
        "only the active generation directory should remain after open: {gen_dirs:?}"
    );
    verify_keys(&reopened, "gen_a", 5);
    assert_eq!(
        reopened
            .find("gen_b:0000", reopened.get_seq())
            .expect("find"),
        None
    );
}

#[test]
fn restore_ledger_rejects_unsafe_entries_wrong_types_and_corrupt_ledger() {
    let src_dir = tempfile::tempdir().expect("src dir");
    let (src_db, src_manifest, src_wal) = open_db(&src_dir);
    put_keys(&src_db, "ledger_sec", 3);
    let archive = src_dir.path().join("sec.tar.gz");
    create_backup_with_wal(&src_db, &src_manifest, &src_wal, archive.to_str().unwrap())
        .expect("backup sec");
    drop(src_db);

    // 1. Overwrite restore fails closed BEFORE creating any `restore_gen_*`
    //    dir when `.omnikv_restore_generations.json` is corrupt JSON or a symlink.
    let bad_ledger_dir = tempfile::tempdir().expect("bad ledger dir");
    let (db, bad_manifest, bad_wal) = open_db(&bad_ledger_dir);
    put_keys(&db, "existing", 2);
    drop(db);
    let ledger_path = bad_ledger_dir
        .path()
        .join(".omnikv_restore_generations.json");
    std::fs::write(&ledger_path, br#"{"unexpected":"user_file"}"#).expect("write non-ledger json");
    let err = restore_backup(
        archive.to_str().unwrap(),
        bad_ledger_dir.path().to_str().unwrap(),
    )
    .expect_err("overwrite restore must fail closed on unrecognized ledger JSON");
    assert!(
        err.contains("Record restore generation ledger"),
        "expected ledger error, got: {err}"
    );
    let leaked_gens: Vec<_> = std::fs::read_dir(bad_ledger_dir.path())
        .expect("read dir")
        .filter_map(|e| {
            let n = e.ok()?.file_name().to_string_lossy().to_string();
            n.starts_with("restore_gen_").then_some(n)
        })
        .collect();
    assert!(
        leaked_gens.is_empty(),
        "failed ledger check must not create restore_gen_* dirs: {leaked_gens:?}"
    );

    // 2. Scavenger must ignore unsafe names (traversal, wrong prefix, wrong ext)
    //    and wrong-type entries (regular file where dir expected, dir where WAL expected).
    let keep_dir = bad_ledger_dir.path().join("other_user_dir");
    std::fs::create_dir(&keep_dir).expect("create user dir");
    let keep_txt = bad_ledger_dir.path().join("wal.restore_gen_1.txt");
    std::fs::write(&keep_txt, b"keep").expect("write txt");
    let wrong_dir_is_file = bad_ledger_dir.path().join("restore_gen_wrong_type");
    std::fs::write(&wrong_dir_is_file, b"file not dir").expect("write wrong file");
    let wrong_wal_is_dir = bad_ledger_dir.path().join("wal.restore_gen_wrong_type.bin");
    std::fs::create_dir(&wrong_wal_is_dir).expect("create wrong dir");

    let malicious_ledger = serde_json::json!({
        "generations": [
            {"dir_name": "../escape", "wal_name": "wal.restore_gen_1.bin"},
            {"dir_name": "restore_gen_a/b", "wal_name": "wal.restore_gen_1.bin"},
            {"dir_name": "other_user_dir", "wal_name": "wal.restore_gen_1.bin"},
            {"dir_name": "restore_gen_1", "wal_name": "wal.restore_gen_1.txt"},
            {"dir_name": "restore_gen_1", "wal_name": "other.bin"},
            {"dir_name": "restore_gen_wrong_type", "wal_name": "wal.restore_gen_wrong_type.bin"}
        ]
    });
    std::fs::write(
        &ledger_path,
        serde_json::to_vec(&malicious_ledger).expect("encode malicious ledger"),
    )
    .expect("write malicious ledger");

    let reopened = OmniKV::open(&bad_manifest, &bad_wal).expect("open with malicious ledger");
    verify_keys(&reopened, "existing", 2);
    assert!(
        keep_dir.exists(),
        "non-prefix user dir must never be deleted"
    );
    assert!(keep_txt.exists(), "non-.bin file must never be deleted");
    assert!(
        wrong_dir_is_file.exists(),
        "regular file at restore_gen_* dir entry must never be deleted"
    );
    assert!(
        wrong_wal_is_dir.exists(),
        "directory at wal.restore_gen_*.bin entry must never be deleted"
    );
    drop(reopened);

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        let sym_target = tempfile::tempdir().expect("sym target");
        let target_file = sym_target.path().join("precious.json");
        std::fs::write(&target_file, br#"{"generations":[]}"#).expect("write target");
        std::fs::remove_file(&ledger_path).expect("remove old ledger");
        symlink(&target_file, &ledger_path).expect("symlink ledger");
        let sym_err = restore_backup(
            archive.to_str().unwrap(),
            bad_ledger_dir.path().to_str().unwrap(),
        )
        .expect_err("overwrite restore must reject symlinked ledger");
        assert!(
            sym_err.contains("not a regular file"),
            "expected non-regular ledger error, got: {sym_err}"
        );
    }
}

#[test]
fn open_scavenges_orphaned_restore_generations_without_touching_active_generation() {
    let dir_a = tempfile::tempdir().expect("dir a");
    let (db_a, manifest_a, wal_a) = open_db(&dir_a);
    put_keys(&db_a, "gen_a", 4);
    let archive_a = dir_a.path().join("a.tar.gz");
    create_backup_with_wal(&db_a, &manifest_a, &wal_a, archive_a.to_str().unwrap())
        .expect("backup a");
    drop(db_a);

    let target = tempfile::tempdir().expect("target dir");
    let (old_db, target_manifest, target_wal) = open_db(&target);
    put_keys(&old_db, "old_gen", 3);
    drop(old_db);

    restore_backup(archive_a.to_str().unwrap(), target.path().to_str().unwrap())
        .expect("overwrite restore creates active restore_gen_*");

    // Verify `create_backup_with_wal` on an overwrite-restored DB records the
    // actual generation WAL in `omnikv-backup.json` rather than the fallback.
    {
        let db = OmniKV::open(&target_manifest, &target_wal).expect("open overwritten db");
        let check_archive = dir_a.path().join("meta_check.tar.gz");
        create_backup_with_wal(
            &db,
            &target_manifest,
            &target_wal,
            check_archive.to_str().unwrap(),
        )
        .expect("backup overwritten db");
        let meta_bytes = read_archive_entry(&check_archive, "omnikv-backup.json");
        let meta: omni_engine::backup::BackupMetadata =
            serde_json::from_slice(&meta_bytes).expect("parse backup metadata");
        let active_manifest =
            omni_engine::Manifest::load(&target_manifest).expect("load active manifest");
        let expected_wal = std::fs::canonicalize(
            active_manifest
                .wal_path
                .as_deref()
                .expect("overwritten manifest must bind wal_path"),
        )
        .expect("canonicalize active manifest wal_path");
        let recorded_wal = std::fs::canonicalize(
            meta.source_wal_path
                .as_deref()
                .expect("backup metadata must record source_wal_path"),
        )
        .expect("canonicalize metadata source_wal_path");
        assert_eq!(
            recorded_wal, expected_wal,
            "backup metadata source_wal_path must match active manifest wal_path exactly"
        );
    }

    // Plant BOTH:
    // 1. A crash orphan recorded in `.omnikv_restore_generations.json` (scavenged), and
    // 2. Unrecognized user entries with the same prefixes NOT in the ledger (preserved).
    let dead_gen_dir = target.path().join("restore_gen_999999_999999");
    std::fs::create_dir(&dead_gen_dir).expect("create orphan gen dir");
    std::fs::write(dead_gen_dir.join("base.bin"), b"orphan").expect("write orphan file");
    let dead_gen_wal = target.path().join("wal.restore_gen_999999_999999.bin");
    std::fs::write(&dead_gen_wal, b"orphan wal").expect("write orphan wal");
    let ledger_path = target.path().join(".omnikv_restore_generations.json");
    let mut ledger_json: serde_json::Value = serde_json::from_slice(
        &std::fs::read(&ledger_path).expect("read restore generation ledger"),
    )
    .expect("parse restore generation ledger");
    ledger_json["generations"]
        .as_array_mut()
        .expect("generations array")
        .push(serde_json::json!({
            "dir_name": "restore_gen_999999_999999",
            "wal_name": "wal.restore_gen_999999_999999.bin",
        }));
    std::fs::write(
        &ledger_path,
        serde_json::to_vec(&ledger_json).expect("serialize ledger"),
    )
    .expect("write ledger");

    let user_dir = target.path().join("restore_gen_exports");
    std::fs::create_dir(&user_dir).expect("create unrecognized user dir");
    std::fs::write(user_dir.join("report.txt"), b"keep me").expect("write user file");
    let user_file = target.path().join("wal.restore_gen_user.bin");
    std::fs::write(&user_file, b"keep user file").expect("write user file");

    let scavenged =
        OmniKV::open(&target_manifest, &target_wal).expect("open scavenges restore crash orphans");
    assert!(
        !dead_gen_dir.exists(),
        "OmniKV::open must scavenge ledger-owned restore_gen_* crash orphan"
    );
    assert!(
        !dead_gen_wal.exists(),
        "OmniKV::open must scavenge ledger-owned wal.restore_gen_*.bin crash orphan"
    );
    assert!(
        user_dir.join("report.txt").exists(),
        "OmniKV::open must NEVER delete unrecognized user restore_gen_* directories"
    );
    assert!(
        user_file.exists(),
        "OmniKV::open must NEVER delete unrecognized user wal.restore_gen_*.bin files"
    );
    verify_keys(&scavenged, "gen_a", 4);
}

#[test]
fn open_preserves_custom_manifest_or_decoy_json_named_as_restore_ledger() {
    // 1. A live manifest literally named `.omnikv_restore_generations.json`
    //    must NEVER be unlinked by `OmniKV::open`.
    let custom_dir = tempfile::tempdir().expect("custom ledger dir");
    let custom_manifest = custom_dir
        .path()
        .join(".omnikv_restore_generations.json")
        .to_string_lossy()
        .to_string();
    let custom_wal = custom_dir
        .path()
        .join("wal.bin")
        .to_string_lossy()
        .to_string();
    let custom_db = OmniKV::open(&custom_manifest, &custom_wal).expect("open custom manifest");
    put_keys(&custom_db, "custom_ledger_name", 2);
    drop(custom_db);
    assert!(
        std::path::Path::new(&custom_manifest).exists(),
        "OmniKV::open must never delete a live manifest named .omnikv_restore_generations.json"
    );
    let custom_reopen =
        OmniKV::open(&custom_manifest, &custom_wal).expect("reopen custom manifest");
    verify_keys(&custom_reopen, "custom_ledger_name", 2);
    drop(custom_reopen);

    // 2. An arbitrary unrecognized user JSON object named
    //    `.omnikv_restore_generations.json` must NEVER be deleted either.
    let decoy_dir = tempfile::tempdir().expect("decoy json dir");
    let (decoy_db, decoy_manifest, decoy_wal) = open_db(&decoy_dir);
    put_keys(&decoy_db, "decoy_user", 2);
    drop(decoy_db);
    let decoy_file = decoy_dir.path().join(".omnikv_restore_generations.json");
    std::fs::write(&decoy_file, br#"{"user_note":"do not delete"}"#).expect("write decoy json");
    let decoy_reopen = OmniKV::open(&decoy_manifest, &decoy_wal).expect("open with decoy json");
    verify_keys(&decoy_reopen, "decoy_user", 2);
    assert!(
        decoy_file.exists(),
        "OmniKV::open must never delete an unrecognized JSON object named .omnikv_restore_generations.json"
    );
}

#[test]
fn missing_manifest_bound_wal_fails_closed_and_manifest_cannot_reference_wal_as_heap() {
    let dir_a = tempfile::tempdir().expect("dir a");
    let (db_a, manifest_a, wal_a) = open_db(&dir_a);
    put_keys(&db_a, "bound_wal", 4);
    let archive_wal_less = dir_a.path().join("wal_less.tar.gz");
    omni_engine::backup::create_backup(&db_a, &manifest_a, archive_wal_less.to_str().unwrap())
        .expect("create wal-less backup");
    let archive_with_wal = dir_a.path().join("with_wal.tar.gz");
    create_backup_with_wal(
        &db_a,
        &manifest_a,
        &wal_a,
        archive_with_wal.to_str().unwrap(),
    )
    .expect("create with-wal backup");
    drop(db_a);

    // 1. WAL-less overwrite restore creates an empty generation WAL on disk;
    //    if that manifest-bound WAL is deleted later, `OmniKV::open` must fail
    //    closed rather than recreating an empty WAL.
    let target = tempfile::tempdir().expect("target dir");
    let (old_db, target_manifest, target_wal) = open_db(&target);
    put_keys(&old_db, "old_db", 2);
    drop(old_db);

    restore_backup(
        archive_wal_less.to_str().unwrap(),
        target.path().to_str().unwrap(),
    )
    .expect("wal-less overwrite restore");
    let manifest =
        omni_engine::Manifest::load(&target_manifest).expect("load overwritten manifest");
    assert_eq!(
        manifest.format_version,
        omni_engine::MANIFEST_FORMAT_VERSION_WITH_WAL_PATH
    );
    let bound_wal = manifest
        .wal_path
        .expect("overwrite restore must bind manifest.wal_path");
    assert!(
        std::path::Path::new(&bound_wal).exists(),
        "WAL-less overwrite restore must create empty generation WAL before publish"
    );
    std::fs::remove_file(&bound_wal).expect("remove manifest-bound WAL");
    let open_err = OmniKV::open(&target_manifest, &target_wal)
        .err()
        .expect("missing manifest-bound WAL must fail closed on open");
    assert!(
        open_err.to_string().contains("manifest-bound WAL"),
        "expected missing manifest-bound WAL error, got: {open_err}"
    );
    assert!(
        !std::path::Path::new(&bound_wal).exists(),
        "failed open must not recreate deleted manifest-bound WAL"
    );

    // 2. Crafted archive whose manifest references `wal.bin` (including
    //    case-variants like `WAL.BIN` for APFS/Windows) or `omnikv-backup.json`
    //    as `heap_path` must be rejected before promotion.
    for (bad_heap_path, expected_err) in [
        ("wal.bin", "must not reference wal.bin"),
        ("WAL.BIN", "must not reference wal.bin"),
        (
            "omnikv-backup.json",
            "must not reference omnikv-backup.json",
        ),
    ] {
        let crafted = dir_a.path().join(format!(
            "manifest_heap_is_{}.tar.gz",
            bad_heap_path.replace('.', "_")
        ));
        {
            let src_file = std::fs::File::open(&archive_with_wal).expect("open archive");
            let mut src_tar = tar::Archive::new(flate2::read::GzDecoder::new(src_file));
            let dst_file = std::fs::File::create(&crafted).expect("create crafted");
            let mut dst_tar = Builder::new(GzEncoder::new(dst_file, Compression::default()));
            for entry in src_tar.entries().expect("entries") {
                let mut entry = entry.expect("entry");
                let path = entry.path().expect("path").to_string_lossy().to_string();
                if path == "omnikv-backup.json" {
                    continue;
                }
                let mut bytes = Vec::new();
                std::io::Read::read_to_end(&mut entry, &mut bytes).expect("read");
                if path == "manifest.json" {
                    let mut m: omni_engine::Manifest =
                        serde_json::from_slice(&bytes).expect("parse manifest");
                    m.heap_path = bad_heap_path.to_string();
                    bytes = serde_json::to_vec(&m).expect("serialize");
                }
                append_repacked_entry(&mut dst_tar, &path, &bytes);
            }
            dst_tar.finish().expect("finish");
            dst_tar.into_inner().expect("inner").finish().expect("gzip");
        }
        let bad_restore = tempfile::tempdir().expect("bad restore dir");
        let err = restore_backup(
            crafted.to_str().unwrap(),
            bad_restore.path().to_str().unwrap(),
        )
        .expect_err("manifest referencing reserved entry as heap_path must be rejected");
        assert!(
            err.contains(expected_err),
            "for {bad_heap_path}: expected '{expected_err}', got: {err}"
        );
    }
}

#[test]
fn restore_refuses_active_open_database_and_wal_less_restore_clears_stale_wal() {
    let source_dir = tempfile::tempdir().expect("source dir");
    let (db, manifest_str, _wal_str) = open_db(&source_dir);
    put_keys(&db, "clean_snap", 6);
    // Create a WAL-less backup using `create_backup`.
    let wal_less_archive = source_dir.path().join("wal_less.tar.gz");
    omni_engine::backup::create_backup(&db, &manifest_str, wal_less_archive.to_str().unwrap())
        .expect("create wal-less backup");
    drop(db);

    // 1. Live open target DB must reject restore before modifying any files.
    let live_dir = tempfile::tempdir().expect("live target dir");
    let (live_db, live_manifest, live_wal) = open_db(&live_dir);
    put_keys(&live_db, "live_only", 4);
    let lock_err = restore_backup(
        wal_less_archive.to_str().unwrap(),
        live_dir.path().to_str().unwrap(),
    )
    .expect_err("restore into actively locked live DB must fail");
    assert!(
        lock_err.contains("Cannot lock restore directory"),
        "expected lock refusal error, got: {lock_err}"
    );
    verify_keys(&live_db, "live_only", 4);
    drop(live_db);

    // 2. Once closed, restoring the WAL-less archive into `live_dir` binds a
    //    fresh v2 empty generation WAL so `live_only` keys do NOT replay onto
    //    the restored DB — without guessing or deleting the unbound `wal.bin`.
    let old_wal_bytes = std::fs::read(live_dir.path().join("wal.bin"))
        .expect("stale wal.bin must exist prior to WAL-less restore");
    restore_backup(
        wal_less_archive.to_str().unwrap(),
        live_dir.path().to_str().unwrap(),
    )
    .expect("restore WAL-less archive after closing target DB");
    assert_eq!(
        std::fs::read(live_dir.path().join("wal.bin")).expect("unbound wal.bin preserved"),
        old_wal_bytes,
        "overwrite restore replacing an unbound v1 manifest must not guess/delete wal.bin"
    );
    let restored_manifest =
        omni_engine::Manifest::load(&live_manifest).expect("load restored manifest");
    assert_eq!(restored_manifest.format_version, 2);
    assert!(
        restored_manifest
            .wal_path
            .as_deref()
            .is_some_and(|p| p != live_wal),
        "WAL-less overwrite restore must bind its own unique empty generation WAL"
    );

    let reopened = OmniKV::open(&live_manifest, &live_wal).expect("open restored WAL-less DB");
    verify_keys(&reopened, "clean_snap", 6);
    assert_eq!(
        reopened
            .find("live_only:0000", reopened.get_seq())
            .expect("find stale key"),
        None,
        "stale pre-restore WAL entries must not resurrect in restored DB"
    );
}

#[test]
fn non_overwrite_restore_binds_wal_for_wal_less_and_wal_included_archives() {
    // 1. WAL-less archive restored into a manifest-less directory containing an
    //    unrelated `custom.wal` with a committed tombstone for a restored key.
    let src_dir = tempfile::tempdir().expect("src dir");
    let (src_db, src_manifest, src_wal) = open_db(&src_dir);
    put_keys(&src_db, "keep", 4);
    let wal_less = src_dir.path().join("wal_less.tar.gz");
    omni_engine::backup::create_backup(&src_db, &src_manifest, wal_less.to_str().unwrap())
        .expect("create wal-less archive");

    // Also add an unflushed WAL-only key and create a WAL-included archive.
    let mut wb = WriteBatch::new();
    wb.set("wal_only_key", "from_archive_wal".into())
        .expect("stage wal_only_key");
    src_db.commit_batch(&wb).expect("commit wal_only_key");
    let with_wal = src_dir.path().join("with_wal.tar.gz");
    create_backup_with_wal(&src_db, &src_manifest, &src_wal, with_wal.to_str().unwrap())
        .expect("create wal-included archive");
    drop(src_db);

    // Build an unrelated `custom.wal` containing a high-seq tombstone for `keep:0000`.
    let custom_dir = tempfile::tempdir().expect("custom wal restore dir");
    let custom_wal = custom_dir.path().join("custom.wal");
    {
        let mut w = omni_engine::wal::WriteAheadLog::new(custom_wal.to_str().unwrap())
            .expect("create custom");
        w.append_batch(&[
            (
                omni_engine::OmniRecord::new(999, b"keep:0000".to_vec(), 0, 0, 0, 0),
                None,
            ),
            (
                omni_engine::OmniRecord::new(1000, b"__COMMIT_MARKER__".to_vec(), 0, 0, 0, 0),
                None,
            ),
        ])
        .expect("append custom tombstone");
    }

    restore_backup(
        wal_less.to_str().unwrap(),
        custom_dir.path().to_str().unwrap(),
    )
    .expect("restore WAL-less archive into dir with custom.wal");
    assert!(
        custom_wal.exists(),
        "WAL-less restore must not delete unrelated custom.wal"
    );
    let restored_manifest =
        omni_engine::Manifest::load(custom_dir.path().join("manifest.json").to_str().unwrap())
            .expect("load restored WAL-less manifest");
    assert_eq!(restored_manifest.format_version, 2);
    assert!(
        restored_manifest.wal_path.is_some(),
        "WAL-less restore must bind a newly created empty WAL"
    );
    let opened = OmniKV::open(
        custom_dir.path().join("manifest.json").to_str().unwrap(),
        custom_wal.to_str().unwrap(),
    )
    .expect("open WAL-less restore with custom.wal argument");
    verify_keys(&opened, "keep", 4);
    drop(opened);

    // 2. WAL-less archive into a manifest-less directory with a pre-existing
    //    `wal.bin` preserves the unrelated `wal.bin` and binds a unique empty WAL.
    let stray_dir = tempfile::tempdir().expect("stray wal.bin dir");
    let stray_wal = stray_dir.path().join("wal.bin");
    std::fs::copy(&custom_wal, &stray_wal).expect("plant stray wal.bin");
    restore_backup(
        wal_less.to_str().unwrap(),
        stray_dir.path().to_str().unwrap(),
    )
    .expect("restore WAL-less archive beside stray wal.bin");
    assert!(stray_wal.exists(), "stray wal.bin must not be deleted");
    let opened_stray = OmniKV::open(
        stray_dir.path().join("manifest.json").to_str().unwrap(),
        stray_wal.to_str().unwrap(),
    )
    .expect("open WAL-less restore with stray wal.bin");
    verify_keys(&opened_stray, "keep", 4);
    drop(opened_stray);

    // 3. WAL-included archive restored into a fresh directory binds the archived
    //    `wal.bin` so opening with an unrelated `custom.wal` still replays it.
    let with_wal_dir = tempfile::tempdir().expect("with-wal restore dir");
    restore_backup(
        with_wal.to_str().unwrap(),
        with_wal_dir.path().to_str().unwrap(),
    )
    .expect("restore WAL-included archive");
    let opened_wal = OmniKV::open(
        with_wal_dir.path().join("manifest.json").to_str().unwrap(),
        with_wal_dir.path().join("other.wal").to_str().unwrap(),
    )
    .expect("open WAL-included restore with custom WAL path");
    assert_eq!(
        opened_wal
            .find("wal_only_key", opened_wal.snapshot())
            .expect("read archived WAL key"),
        Some("from_archive_wal".into()),
        "archived WAL must be replayed even when caller passes a different WAL path"
    );
}

#[test]
fn restore_rejects_zero_byte_base_and_corrupt_wal_without_retiring_working_db() {
    let src_dir = tempfile::tempdir().expect("src dir");
    let (src_db, src_manifest, src_wal) = open_db(&src_dir);
    put_keys(&src_db, "src", 4);
    let good_archive = src_dir.path().join("good.tar.gz");
    create_backup_with_wal(
        &src_db,
        &src_manifest,
        &src_wal,
        good_archive.to_str().unwrap(),
    )
    .expect("create good archive");
    drop(src_db);

    // Working target DB that must remain untouched on every invalid restore.
    let target_dir = tempfile::tempdir().expect("working target dir");
    let (working_db, target_manifest, target_wal) = open_db(&target_dir);
    put_keys(&working_db, "working", 5);
    working_db.compact_sstables().expect("flush working db");
    drop(working_db);

    // 1. Metadata-less archive with valid gzip trailer + 0-byte `base.bin`.
    let zero_byte_base_archive = src_dir.path().join("zero_byte_base.tar.gz");
    repack_backup_archive_with_overrides(
        &good_archive,
        &zero_byte_base_archive,
        &RepackOverrides {
            replace_base: Some(&[]),
            omit_metadata: true,
            ..RepackOverrides::default()
        },
    );
    let err = restore_backup(
        zero_byte_base_archive.to_str().unwrap(),
        target_dir.path().to_str().unwrap(),
    )
    .expect_err("restore must reject 0-byte base.bin before promotion");
    assert!(
        err.contains("base SSTable"),
        "expected base SSTable error, got: {err}"
    );

    // 2. Metadata-less archive with corrupt trailing bytes in `wal.bin`.
    let corrupt_wal_archive = src_dir.path().join("corrupt_wal.tar.gz");
    {
        let src_file = std::fs::File::open(&good_archive).expect("open good archive");
        let mut src_tar = tar::Archive::new(flate2::read::GzDecoder::new(src_file));
        let dst_file =
            std::fs::File::create(&corrupt_wal_archive).expect("create corrupt wal archive");
        let gz = GzEncoder::new(dst_file, Compression::default());
        let mut dst_tar = Builder::new(gz);
        for entry in src_tar.entries().expect("good archive entries") {
            let mut entry = entry.expect("entry");
            let path = entry.path().expect("path").to_string_lossy().into_owned();
            if path == "omnikv-backup.json" {
                continue;
            }
            let mut bytes = Vec::new();
            std::io::Read::read_to_end(&mut entry, &mut bytes).expect("read entry");
            if path == "wal.bin" {
                bytes.extend_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF, 0x01]);
            }
            append_repacked_entry(&mut dst_tar, &path, &bytes);
        }
        dst_tar.finish().expect("finish tar");
        dst_tar.into_inner().expect("inner").finish().expect("gzip");
    }
    let wal_err = restore_backup(
        corrupt_wal_archive.to_str().unwrap(),
        target_dir.path().to_str().unwrap(),
    )
    .expect_err("restore must reject corrupt WAL before promotion");
    assert!(
        wal_err.contains("corrupt WAL"),
        "expected corrupt WAL error, got: {wal_err}"
    );

    // Previous working database must still open cleanly with every key intact.
    let intact = OmniKV::open(&target_manifest, &target_wal)
        .expect("working DB must remain openable after rejected invalid restores");
    verify_keys(&intact, "working", 5);
}

#[test]
fn overwrite_restore_retires_cwd_relative_old_paths_and_preserves_doubled_decoy() {
    let src_dir = tempfile::tempdir().expect("src dir");
    let (src_db, src_manifest, src_wal) = open_db(&src_dir);
    put_keys(&src_db, "replacement", 3);
    let archive = src_dir.path().join("replacement.tar.gz");
    create_backup_with_wal(&src_db, &src_manifest, &src_wal, archive.to_str().unwrap())
        .expect("create replacement archive");
    drop(src_db);

    let target = tempfile::tempdir().expect("target dir");
    let (old_db, target_manifest, target_wal) = open_db(&target);
    put_keys(&old_db, "old", 3);
    drop(old_db);

    // Plant an unrelated regular file at `<restore_root>/data/decoy_heap.bin`
    // and set the old manifest's `heap_path` to the CWD-relative path
    // `data/decoy_heap.bin`. Buggy `restore_root.join(p)` resolution would
    // construct `<restore_root>/data/decoy_heap.bin` and delete the decoy!
    let decoy_dir = target.path().join("data");
    std::fs::create_dir(&decoy_dir).expect("create decoy subdir");
    let decoy_file = decoy_dir.join("decoy_heap.bin");
    std::fs::write(&decoy_file, b"unrelated-user-file").expect("write decoy file");

    let mut old_manifest =
        omni_engine::Manifest::load(&target_manifest).expect("load old manifest");
    old_manifest.heap_path = "data/decoy_heap.bin".to_string();
    old_manifest
        .save(&target_manifest)
        .expect("save manifest with relative path");

    restore_backup(archive.to_str().unwrap(), target.path().to_str().unwrap())
        .expect("overwrite restore with relative old manifest path");
    assert!(
        decoy_file.exists(),
        "retirement must resolve relative paths from CWD, not restore_root.join(p)"
    );
    assert_eq!(
        std::fs::read(&decoy_file).expect("read decoy"),
        b"unrelated-user-file"
    );

    let opened = OmniKV::open(&target_manifest, &target_wal).expect("open replaced db");
    verify_keys(&opened, "replacement", 3);
}

#[test]
fn restore_preserves_preexisting_ledger_tmp_and_supports_manifest_tmp_heap_name() {
    let src_dir = tempfile::tempdir().expect("src dir");
    let (src_db, src_manifest, src_wal) = open_db(&src_dir);
    put_keys(&src_db, "safe", 4);
    src_db.compact_sstables().expect("flush safe keys");
    let good_archive = src_dir.path().join("good.tar.gz");
    create_backup_with_wal(
        &src_db,
        &src_manifest,
        &src_wal,
        good_archive.to_str().unwrap(),
    )
    .expect("create good archive");
    drop(src_db);

    // 1. Pre-existing `.omnikv_restore_generations.json.tmp` must not be
    //    truncated or removed when overwrite restore updates the ledger.
    let target = tempfile::tempdir().expect("target dir");
    let (old_db, target_manifest, target_wal) = open_db(&target);
    put_keys(&old_db, "old", 2);
    drop(old_db);
    let user_tmp = target.path().join(".omnikv_restore_generations.json.tmp");
    std::fs::write(&user_tmp, b"keep-my-tmp-file").expect("plant user tmp file");
    restore_backup(
        good_archive.to_str().unwrap(),
        target.path().to_str().unwrap(),
    )
    .expect("overwrite restore with preexisting .tmp file");
    assert_eq!(
        std::fs::read(&user_tmp).expect("read preserved .tmp file"),
        b"keep-my-tmp-file",
        "atomic ledger update must use unique create_new temp files and never touch .tmp"
    );

    // 2. Archive whose `heap_path` is literally `manifest.json.tmp` must restore
    //    cleanly because the rebased manifest is written outside staging_root.
    let colliding_archive = src_dir.path().join("manifest_tmp_heap.tar.gz");
    {
        let src_file = std::fs::File::open(&good_archive).expect("open good archive");
        let mut src_tar = tar::Archive::new(flate2::read::GzDecoder::new(src_file));
        let dst_file = std::fs::File::create(&colliding_archive).expect("create colliding archive");
        let gz = GzEncoder::new(dst_file, Compression::default());
        let mut dst_tar = Builder::new(gz);
        for entry in src_tar.entries().expect("good archive entries") {
            let mut entry = entry.expect("entry");
            let path = entry.path().expect("path").to_string_lossy().into_owned();
            if path == "omnikv-backup.json" {
                continue;
            }
            let mut bytes = Vec::new();
            std::io::Read::read_to_end(&mut entry, &mut bytes).expect("read entry");
            if path == "manifest.json" {
                let mut manifest: omni_engine::Manifest =
                    serde_json::from_slice(&bytes).expect("parse manifest");
                manifest.heap_path = "manifest.json.tmp".to_string();
                let rewritten = serde_json::to_vec(&manifest).expect("serialize manifest");
                append_repacked_entry(&mut dst_tar, "manifest.json", &rewritten);
            } else if path == "heap.bin" {
                append_repacked_entry(&mut dst_tar, "manifest.json.tmp", &bytes);
            } else {
                append_repacked_entry(&mut dst_tar, &path, &bytes);
            }
        }
        dst_tar.finish().expect("finish tar");
        dst_tar.into_inner().expect("inner").finish().expect("gzip");
    }

    let tmp_heap_dir = tempfile::tempdir().expect("manifest.json.tmp heap dir");
    restore_backup(
        colliding_archive.to_str().unwrap(),
        tmp_heap_dir.path().to_str().unwrap(),
    )
    .expect("restore archive with heap named manifest.json.tmp");
    let reopened = OmniKV::open(
        tmp_heap_dir.path().join("manifest.json").to_str().unwrap(),
        tmp_heap_dir.path().join("wal.bin").to_str().unwrap(),
    )
    .expect("open restored DB with manifest.json.tmp heap");
    verify_keys(&reopened, "safe", 4);
    let _ = (target_manifest, target_wal);
}

#[test]
fn open_scavenging_protects_restore_generation_traversed_by_active_wal_path() {
    let src = tempfile::tempdir().expect("src dir");
    let (src_db, src_manifest, src_wal) = open_db(&src);
    put_keys(&src_db, "trav", 3);
    let archive = src.path().join("trav.tar.gz");
    create_backup_with_wal(&src_db, &src_manifest, &src_wal, archive.to_str().unwrap())
        .expect("create archive");
    drop(src_db);

    let target = tempfile::tempdir().expect("target dir");
    let (old_db, target_manifest, target_wal) = open_db(&target);
    put_keys(&old_db, "old", 2);
    drop(old_db);
    restore_backup(archive.to_str().unwrap(), target.path().to_str().unwrap())
        .expect("overwrite restore");

    // Plant two ledger-tracked orphan generations: one traversed by the active
    // manifest's `wal_path` via `..`, and one truly unreferenced.
    let traversed_dir = target.path().join("restore_gen_777777_1");
    std::fs::create_dir(&traversed_dir).expect("create traversed orphan dir");
    let traversed_wal = target.path().join("wal.restore_gen_777777_1.bin");
    std::fs::write(&traversed_wal, b"orphan").expect("write traversed orphan wal");

    let unused_dir = target.path().join("restore_gen_777777_2");
    std::fs::create_dir(&unused_dir).expect("create unused orphan dir");
    let unused_wal = target.path().join("wal.restore_gen_777777_2.bin");
    std::fs::write(&unused_wal, b"orphan").expect("write unused orphan wal");

    let ledger_path = target.path().join(".omnikv_restore_generations.json");
    let mut ledger: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&ledger_path).expect("read ledger"))
            .expect("parse ledger");
    let gens = ledger["generations"].as_array_mut().expect("generations");
    gens.push(serde_json::json!({
        "dir_name": "restore_gen_777777_1",
        "wal_name": "wal.restore_gen_777777_1.bin",
    }));
    gens.push(serde_json::json!({
        "dir_name": "restore_gen_777777_2",
        "wal_name": "wal.restore_gen_777777_2.bin",
    }));
    std::fs::write(&ledger_path, serde_json::to_vec(&ledger).expect("ser"))
        .expect("write updated ledger");

    // Route the active manifest's `wal_path` through `restore_gen_777777_1/..`.
    let mut manifest = omni_engine::Manifest::load(&target_manifest).expect("load manifest");
    let actual_wal_name = std::path::Path::new(
        manifest
            .wal_path
            .as_deref()
            .expect("active manifest must bind wal_path"),
    )
    .file_name()
    .expect("wal file name")
    .to_os_string();
    let traversed_active_wal = traversed_dir.join("..").join(actual_wal_name);
    manifest.wal_path = Some(traversed_active_wal.to_str().unwrap().to_string());
    manifest.save(&target_manifest).expect("save traversed wal");

    let db1 = OmniKV::open(&target_manifest, &target_wal).expect("first open with traversed wal");
    verify_keys(&db1, "trav", 3);
    assert!(
        traversed_dir.exists(),
        "scavenging must preserve generation directory traversed by active wal_path"
    );
    assert!(
        !unused_dir.exists() && !unused_wal.exists(),
        "scavenging must still reclaim unreferenced orphan generations"
    );
    drop(db1);

    let db2 = OmniKV::open(&target_manifest, &target_wal)
        .expect("subsequent open must succeed because traversed directory survived");
    verify_keys(&db2, "trav", 3);
}

#[test]
fn non_overwrite_restore_refuses_to_overwrite_existing_regular_files() {
    let src_dir = tempfile::tempdir().expect("src dir");
    let (db, src_manifest, src_wal) = open_db(&src_dir);
    put_keys(&db, "l0_data", 6);
    db.compact_sstables().expect("flush L0 table");
    let mut wb = WriteBatch::new();
    wb.set("wal_tail", "wal_val".into()).expect("stage wal key");
    db.commit_batch(&wb).expect("commit wal key");

    let wal_less_archive = src_dir.path().join("wal_less.tar.gz");
    omni_engine::backup::create_backup(&db, &src_manifest, wal_less_archive.to_str().unwrap())
        .expect("create wal-less backup");
    let with_wal_archive = src_dir.path().join("with_wal.tar.gz");
    create_backup_with_wal(
        &db,
        &src_manifest,
        &src_wal,
        with_wal_archive.to_str().unwrap(),
    )
    .expect("create with-wal backup");
    assert!(
        !omni_engine::Manifest::load(&src_manifest)
            .expect("load source manifest")
            .sstables
            .is_empty(),
        "precondition: source backup must include sstables/l0_000000.sst"
    );
    drop(db);

    let cases: [(&str, &std::path::Path, &str); 3] = [
        ("heap_collision", &wal_less_archive, "heap.bin"),
        ("wal_collision", &with_wal_archive, "wal.bin"),
        (
            "nested_l0_collision",
            &wal_less_archive,
            "sstables/l0_000000.sst",
        ),
    ];

    for (label, archive, rel_conflict) in cases {
        let dst_dir = tempfile::tempdir().expect("collision dst dir");
        let conflict_path = dst_dir.path().join(rel_conflict);
        if let Some(parent) = conflict_path.parent() {
            std::fs::create_dir_all(parent).expect("create conflict parent");
        }
        let sentinel = format!("unrelated-user-payload-{label}-do-not-clobber").into_bytes();
        std::fs::write(&conflict_path, &sentinel).expect("plant pre-existing file");

        let err = restore_backup(archive.to_str().unwrap(), dst_dir.path().to_str().unwrap())
            .expect_err("non-overwrite restore must refuse to clobber existing regular file");
        assert!(
            err.contains("already exists"),
            "{label}: expected existing-file error, got: {err}"
        );
        assert_eq!(
            std::fs::read(&conflict_path).expect("read pre-existing file after rejection"),
            sentinel,
            "{label}: pre-existing regular file must remain byte-identical"
        );
        assert!(
            !dst_dir.path().join("manifest.json").exists(),
            "{label}: rejected restore must not create manifest.json"
        );
        if rel_conflict != "heap.bin" {
            assert!(
                !dst_dir.path().join("heap.bin").exists(),
                "{label}: preflight rejection must not promote earlier files like heap.bin"
            );
        }
    }
}

#[test]
fn overwrite_restore_preserves_unrelated_wal_bin_when_old_manifest_has_no_wal_binding() {
    let src_dir = tempfile::tempdir().expect("src dir");
    let (src_db, src_manifest, src_wal) = open_db(&src_dir);
    put_keys(&src_db, "restored", 4);
    let wal_less = src_dir.path().join("wal_less.tar.gz");
    omni_engine::backup::create_backup(&src_db, &src_manifest, wal_less.to_str().unwrap())
        .expect("create wal-less backup");
    let with_wal = src_dir.path().join("with_wal.tar.gz");
    create_backup_with_wal(&src_db, &src_manifest, &src_wal, with_wal.to_str().unwrap())
        .expect("create with-wal backup");
    drop(src_db);

    // Existing DB opened with a caller-supplied custom WAL (unbound v1 manifest)
    // alongside an unrelated regular file sitting at `restore_root/wal.bin`.
    let dst_dir = tempfile::tempdir().expect("custom wal target dir");
    let dst_manifest = dst_dir.path().join("manifest.json");
    let dst_custom_wal = dst_dir.path().join("custom.wal");
    let unrelated_wal_bin = dst_dir.path().join("wal.bin");
    {
        let existing = OmniKV::open(
            dst_manifest.to_str().unwrap(),
            dst_custom_wal.to_str().unwrap(),
        )
        .expect("open existing DB with custom.wal");
        put_keys(&existing, "old_db", 3);
    }
    assert!(
        omni_engine::Manifest::load(dst_manifest.to_str().unwrap())
            .expect("load v1 manifest")
            .wal_path
            .is_none(),
        "precondition: existing DB manifest must have no explicit wal_path binding"
    );
    let unrelated_sentinel = b"UNRELATED_USER_FILE_NAMED_WAL_BIN_MUST_SURVIVE".to_vec();
    std::fs::write(&unrelated_wal_bin, &unrelated_sentinel).expect("plant unrelated wal.bin");

    // 1. WAL-less overwrite restore preserves unrelated `wal.bin` byte-identical.
    restore_backup(wal_less.to_str().unwrap(), dst_dir.path().to_str().unwrap())
        .expect("WAL-less overwrite restore into custom-WAL DB");
    assert_eq!(
        std::fs::read(&unrelated_wal_bin).expect("read unrelated wal.bin after WAL-less restore"),
        unrelated_sentinel
    );
    let gen1_bound_wal = omni_engine::Manifest::load(dst_manifest.to_str().unwrap())
        .expect("load gen1 manifest")
        .wal_path
        .expect("gen1 manifest must bind its own generation WAL");
    assert!(std::path::Path::new(&gen1_bound_wal).exists());

    // 2. Subsequent overwrite restore replaces the explicitly bound gen1 WAL
    //    (retiring `gen1_bound_wal`) while STILL keeping unrelated `wal.bin` intact.
    restore_backup(with_wal.to_str().unwrap(), dst_dir.path().to_str().unwrap())
        .expect("WAL-included overwrite restore over gen1");
    assert_eq!(
        std::fs::read(&unrelated_wal_bin).expect("read unrelated wal.bin after gen2 restore"),
        unrelated_sentinel
    );
    assert!(
        !std::path::Path::new(&gen1_bound_wal).exists(),
        "explicitly bound previous generation WAL must still be retired"
    );

    // 3. Opening with either `wal.bin` or `custom.wal` recovers the restored DB
    //    cleanly without touching or replaying either unowned file.
    for passed_wal in [&unrelated_wal_bin, &dst_custom_wal] {
        let reopened = OmniKV::open(dst_manifest.to_str().unwrap(), passed_wal.to_str().unwrap())
            .expect("open restored DB");
        verify_keys(&reopened, "restored", 4);
        assert_eq!(
            reopened
                .find("old_db:0000", reopened.get_seq())
                .expect("old key absent"),
            None
        );
    }
}
