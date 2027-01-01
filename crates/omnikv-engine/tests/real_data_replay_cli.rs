use serde_json::Value;
use std::fs;
use std::path::Path;
use std::process::Command;

fn command(root: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_real_data_replay"));
    cmd.arg("--input")
        .arg(root.join("events.jsonl"))
        .arg("--workdir")
        .arg(root.join("db"));
    cmd
}

fn reopen(root: &Path) -> std::sync::Arc<omni_engine::OmniKV> {
    omni_engine::OmniKV::open(
        root.join("db/manifest.json").to_str().unwrap(),
        root.join("db/data.wal").to_str().unwrap(),
    )
    .unwrap()
}

fn compacted_run(root: &Path, report: &str, rows: u64) {
    let path = root.join(report);
    let output = command(root)
        .args([
            "--reset",
            "--key-field",
            "id",
            "--key-buffer-mib",
            "1",
            "--report",
        ])
        .arg(&path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let json: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        json,
        serde_json::from_slice::<Value>(&fs::read(path).unwrap()).unwrap()
    );
    assert_eq!(json["status"], "passed");
    assert_eq!(json["key_buffer_mib"], 1);
    assert_eq!(json["rows_imported"], rows);
    for phase in [
        "verify_after_import",
        "verify_after_reopen",
        "verify_after_compaction",
    ] {
        assert_eq!(json[phase]["stored_rows"], rows);
        assert_eq!(json[phase]["checksum"], json["source_checksum"]);
        assert_eq!(json[phase]["mismatches"], 0);
    }
}

#[test]
fn cross_chunk_duplicate_preserves_compacted_store_until_valid_reset() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let input = root.join("events.jsonl");
    let padding = "x".repeat(1100);
    let rows: Vec<_> = (0..1001)
        .map(|n| format!(r#"{{"id":"{padding}{n}"}}"#))
        .collect();
    let mut data = rows.join("\n");
    fs::write(&input, &data).unwrap();
    compacted_run(root, "first.json", 1001);
    data.push_str("\n\n");
    data.push_str(&rows[0]);
    fs::write(&input, data).unwrap();
    let output = command(root)
        .args(["--reset", "--key-field", "id", "--key-buffer-mib", "1"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let json: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(json["rows_imported"], 0);
    assert_eq!(json["distinct_keys"], 1001);
    assert_eq!(
        json["collision_samples"],
        serde_json::json!([{"first_line":1,"duplicate_line":1003}])
    );
    let previous = format!("real:{padding}0");
    let db = reopen(root);
    assert_eq!(db.find_local(&previous).unwrap().as_ref(), Some(&rows[0]));
    drop(db);

    fs::write(&input, "{\"id\":7}\n{\"id\":8}\n").unwrap();
    compacted_run(root, "next.json", 2);
    let db = reopen(root);
    assert_eq!(db.find_local(&previous).unwrap(), None);
    for id in [7, 8] {
        assert_eq!(
            db.find_local(&format!("real:{id}")).unwrap(),
            Some(format!(r#"{{"id":{id}}}"#))
        );
    }
}

#[cfg(target_os = "linux")]
#[test]
fn unwritable_report_directory_fails_before_reset() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let input = root.join("events.jsonl");
    fs::write(&input, r#"{"id":"keep"}"#).unwrap();
    compacted_run(root, "first.json", 1);
    fs::write(&input, r#"{"id":"replace"}"#).unwrap();
    let output = command(root)
        .args([
            "--reset",
            "--key-field",
            "id",
            "--report",
            "/proc/self/omnikv-replay.json",
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let db = reopen(root);
    assert_eq!(
        db.find_local("real:keep").unwrap().as_deref(),
        Some(r#"{"id":"keep"}"#)
    );
    assert_eq!(db.find_local("real:replace").unwrap(), None);
}

#[test]
fn relative_reset_keeps_the_final_directory_in_the_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let input = root.join("events.jsonl");
    fs::write(&input, r#"{"id":"old"}"#).unwrap();
    compacted_run(root, "previous.json", 1);
    fs::write(&input, r#"{"id":"new"}"#).unwrap();
    let result = Command::new(env!("CARGO_BIN_EXE_real_data_replay"))
        .current_dir(root)
        .args([
            "--input",
            "events.jsonl",
            "--workdir",
            "db",
            "--report",
            "next.json",
            "--key-field",
            "id",
            "--reset",
            "--no-compact",
        ])
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let manifest: Value =
        serde_json::from_slice(&fs::read(root.join("db/manifest.json")).unwrap()).unwrap();
    for field in ["heap_path", "base_path"] {
        let path = Path::new(manifest[field].as_str().unwrap());
        assert_eq!(path.parent(), Some(Path::new("db")));
        assert!(root.join(path).is_file());
    }
    assert_eq!(fs::read_dir(root).unwrap().count(), 4);
}

#[test]
fn key_collisions_abort_before_reset_and_report_original_lines() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let input = root.join("events.jsonl");
    fs::write(&input, r#"{"id":"keep"}"#).unwrap();
    assert!(command(root).output().unwrap().status.success());
    let manifest = root.join("db/manifest.json");
    let original = fs::read(&manifest).unwrap();
    for batch in ["1", "1000"] {
        for (n, duplicate) in [r#"{"id":1}"#, r#"{"id":1,"new":true}"#, r#"{"id":"1"}"#]
            .iter()
            .enumerate()
        {
            let report = root.join(format!("{batch}-{n}.json"));
            let data = [r#"{"id":1}"#, "", r#"{"id":"two"}"#, duplicate, duplicate].join("\r\n");
            fs::write(&input, &data).unwrap();
            let output = command(root)
                .args([
                    "--reset",
                    "--key-field",
                    "id",
                    "--batch-size",
                    batch,
                    "--report",
                ])
                .arg(&report)
                .output()
                .unwrap();
            assert!(!output.status.success());
            let json: Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(
                json,
                serde_json::from_slice::<Value>(&fs::read(report).unwrap()).unwrap()
            );
            assert_eq!(json["status"], "failed");
            assert_eq!(json["key_buffer_mib"], 16);
            assert_eq!(json["input_rows"], 4);
            assert_eq!(json["rows_imported"], 0);
            assert_eq!(json["distinct_keys"], 2);
            assert_eq!(json["collisions"], 2);
            assert_eq!(
                json["collision_samples"],
                serde_json::json!([
                    {"first_line":1,"duplicate_line":4},{"first_line":1,"duplicate_line":5}
                ])
            );
            assert!(json["verify_after_import"].is_null());
            assert_eq!(fs::read(&manifest).unwrap(), original);
            assert_eq!(fs::read_to_string(&input).unwrap(), data);
        }
    }
}

#[test]
fn duplicate_values_in_line_number_mode_survive_reset_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::write(root.join("events.jsonl"), "42\n\n42\n").unwrap();
    for _ in 0..2 {
        let output = command(root)
            .args(["--reset", "--no-compact"])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let json: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(json["distinct_keys"], 2);
        assert_eq!(json["key_buffer_mib"], Value::Null);
        assert_eq!(json["collisions"], 0);
        assert_eq!(json["verify_after_reopen"]["stored_rows"], 2);
        assert!(json["verify_after_compaction"].is_null());
        let db = reopen(root);
        assert_eq!(
            db.find_local("real:00000000000000000003")
                .unwrap()
                .as_deref(),
            Some("42")
        );
    }
}

#[test]
fn empty_or_invalid_input_cannot_discard_a_previous_run() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let input = root.join("events.jsonl");
    fs::write(&input, "42").unwrap();
    assert!(command(root).output().unwrap().status.success());
    let manifest = root.join("db/manifest.json");
    let original = fs::read(&manifest).unwrap();
    for invalid in ["", " \r\n", "{\"id\":1}\n{", "{\"id\":1}\n{}"] {
        fs::write(&input, invalid).unwrap();
        let output = command(root)
            .args(["--reset", "--key-field", "id", "--batch-size", "1"])
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert_eq!(fs::read(&manifest).unwrap(), original);
    }
    fs::remove_file(input).unwrap();
    assert!(
        !command(root)
            .arg("--reset")
            .output()
            .unwrap()
            .status
            .success()
    );
    assert_eq!(fs::read(&manifest).unwrap(), original);
}

#[test]
fn report_and_reset_cannot_clobber_source_or_live_store() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let input = root.join("events.jsonl");
    fs::write(&input, "42").unwrap();
    for path in [&input, &root.join("db")] {
        assert!(
            !command(root)
                .arg("--report")
                .arg(path)
                .output()
                .unwrap()
                .status
                .success()
        );
    }
    assert_eq!(fs::read_to_string(&input).unwrap(), "42");
    assert!(!root.join("db").exists());
    assert!(command(root).output().unwrap().status.success());
    let manifest = root.join("db/manifest.json");
    let original = fs::read(&manifest).unwrap();
    let database = omni_engine::OmniKV::open(
        manifest.to_str().unwrap(),
        root.join("db/data.wal").to_str().unwrap(),
    )
    .unwrap();
    assert!(
        !command(root)
            .arg("--reset")
            .output()
            .unwrap()
            .status
            .success()
    );
    drop(database);
    assert_eq!(fs::read(&manifest).unwrap(), original);
    let nested = root.join("db/data.wal");
    fs::write(&nested, "123").unwrap();
    let result = command(root)
        .arg("--input")
        .arg(&nested)
        .arg("--reset")
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert_eq!(fs::read_to_string(&nested).unwrap(), "123");
    fs::write(root.join("db/manifest.json_unrelated.bin"), "keep").unwrap();
    assert!(
        !command(root)
            .arg("--reset")
            .output()
            .unwrap()
            .status
            .success()
    );
    assert_eq!(fs::read(&manifest).unwrap(), original);
    assert_eq!(
        fs::read_to_string(root.join("db/manifest.json_unrelated.bin")).unwrap(),
        "keep"
    );
}

#[test]
fn refuses_reserved_keys_oversized_batches_and_reused_reports() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::write(root.join("events.jsonl"), r#"{"id":"__sys__/raft/meta"}"#).unwrap();
    for args in [
        &["--key-field", "id", "--key-prefix", ""][..],
        &["--batch-size", "10001"],
        &["--batch-size", "0"],
        &["--key-buffer-mib", "0"],
        &["--key-buffer-mib", "1025"],
    ] {
        let output = command(root).args(args).output().unwrap();
        assert!(!output.status.success());
        assert!(!root.join("db").exists());
    }
    let report = root.join("existing.json");
    fs::write(&report, "previous run").unwrap();
    assert!(
        !command(root)
            .arg("--report")
            .arg(&report)
            .output()
            .unwrap()
            .status
            .success()
    );
    assert_eq!(fs::read_to_string(report).unwrap(), "previous run");
    assert!(!root.join("db").exists());
}

#[cfg(unix)]
#[test]
fn reset_installs_a_private_workdir() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::write(root.join("events.jsonl"), r#"{"id":"key"}"#).unwrap();
    compacted_run(root, "first.json", 1);
    let db = root.join("db");
    fs::set_permissions(&db, fs::Permissions::from_mode(0o750)).unwrap();
    compacted_run(root, "second.json", 1);
    assert_eq!(db.metadata().unwrap().permissions().mode() & 0o777, 0o700);
}

#[cfg(unix)]
#[test]
fn reset_rejects_a_symlink_to_a_marked_directory() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::write(root.join("events.jsonl"), "42").unwrap();
    assert!(command(root).output().unwrap().status.success());
    let original = root.join("original");
    fs::rename(root.join("db"), &original).unwrap();
    std::os::unix::fs::symlink(&original, root.join("db")).unwrap();
    assert!(
        !command(root)
            .arg("--reset")
            .output()
            .unwrap()
            .status
            .success()
    );
    assert!(root.join("db").is_symlink());
    assert!(original.join("manifest.json").is_file());
}

#[test]
fn real_data_replay_imports_reopens_and_compacts_jsonl() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let input = dir.path().join("events.jsonl");
    let workdir = dir.path().join("replay-workdir");
    let report = dir.path().join("report.json");

    std::fs::write(
        &input,
        [
            r#"{"id":"evt-1","tenant":"acme","service":"api","latency_ms":42}"#,
            r#"{"id":"evt-2","tenant":"acme","service":"worker","latency_ms":330}"#,
            r#"{"id":"evt-3","tenant":"globex","service":"api","latency_ms":17}"#,
        ]
        .join("\n"),
    )
    .expect("write JSONL fixture");

    let output = Command::new(env!("CARGO_BIN_EXE_real_data_replay"))
        .arg("--input")
        .arg(&input)
        .arg("--workdir")
        .arg(&workdir)
        .arg("--report")
        .arg(&report)
        .arg("--key-field")
        .arg("id")
        .arg("--key-prefix")
        .arg("event:")
        .output()
        .expect("run real_data_replay");

    assert!(
        output.status.success(),
        "real_data_replay failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let report_json: Value =
        serde_json::from_slice(&output.stdout).expect("stdout should be JSON report");
    assert_eq!(report_json["status"], "passed");
    assert_eq!(report_json["rows_imported"], 3);
    assert_eq!(report_json["input_rows"], 3);
    assert_eq!(report_json["distinct_keys"], 3);
    assert_eq!(report_json["collisions"], 0);
    for phase in [
        "verify_after_import",
        "verify_after_reopen",
        "verify_after_compaction",
    ] {
        assert_eq!(report_json[phase]["stored_rows"], 3);
        assert_eq!(
            report_json[phase]["checksum"],
            report_json["source_checksum"]
        );
    }
    assert_eq!(report_json["verify_after_import"]["mismatches"], 0);
    assert_eq!(report_json["verify_after_reopen"]["mismatches"], 0);
    assert_eq!(
        report_json["verify_after_compaction"]["mismatches"], 0,
        "compaction verification should pass"
    );

    let report_file = std::fs::read_to_string(&report).expect("report file should exist");
    assert!(
        report_file.contains("\"status\": \"passed\""),
        "report file should contain passed status"
    );
}

#[cfg(feature = "failpoints")]
mod failures {
    use super::*;
    use std::collections::BTreeMap;
    use std::io::{BufRead, BufReader, Write};
    use std::process::Stdio;

    fn contents(dir: &Path) -> BTreeMap<std::ffi::OsString, Vec<u8>> {
        fs::read_dir(dir)
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                (entry.file_name(), fs::read(entry.path()).unwrap())
            })
            .collect()
    }

    fn prior_run() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("events.jsonl");
        fs::write(&input, r#"{"id":"old"}"#).unwrap();
        compacted_run(dir.path(), "first.json", 1);
        fs::write(input, r#"{"id":"new"}"#).unwrap();
        dir
    }

    fn reset(root: &Path, point: &str) -> Command {
        let mut cmd = command(root);
        cmd.args(["--key-field", "id", "--reset", "--report"])
            .arg(root.join("next.json"))
            .env("OMNIKV_REPLAY_FAILPOINT", point);
        cmd
    }

    fn assert_original(root: &Path) {
        let db = reopen(root);
        assert_eq!(
            db.find_local("real:old").unwrap().as_deref(),
            Some(r#"{"id":"old"}"#)
        );
        assert_eq!(db.find_local("real:new").unwrap(), None);
    }

    #[test]
    fn late_report_errors_preserve_previous_files() {
        for point in [
            "report_write",
            "report_sync",
            "report_publish",
            "directory_sync",
            "before_install",
        ] {
            let dir = prior_run();
            let root = dir.path();
            let old = contents(&root.join("db"));
            let output = reset(root, point).output().unwrap();
            let error = String::from_utf8_lossy(&output.stderr);
            assert!(!output.status.success() && output.stdout.is_empty());
            assert!(error.contains(&format!("replay::{point}")), "{error}");
            let published = matches!(point, "directory_sync" | "before_install");
            assert_eq!(root.join("next.json").exists(), published);
            assert_eq!(
                fs::read_dir(root).unwrap().count(),
                3 + usize::from(published)
            );
            assert_eq!(contents(&root.join("db")), old);
            assert_original(root);
        }
    }

    fn paused_reset(root: &Path, point: &str) -> std::process::Child {
        let mut child = reset(root, point)
            .stdin(Stdio::piped())
            .stderr(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut log = BufReader::new(child.stderr.take().unwrap());
        let mut line = String::new();
        loop {
            line.clear();
            assert_ne!(
                log.read_line(&mut line).unwrap(),
                0,
                "replay exited before {point}: {}",
                child.wait().unwrap()
            );
            if line.starts_with("paused at replay::") {
                break;
            }
        }
        child.stderr = Some(log.into_inner());
        child
    }

    #[cfg(windows)]
    #[test]
    fn reset_never_deletes_an_existing_sibling_lock_file() {
        let dir = prior_run();
        let root = dir.path();
        let lock = root.join("db.omnikv-replay.lock");
        fs::write(&lock, b"keep").unwrap();
        let output = command(root).arg("--reset").output().unwrap();
        assert!(!output.status.success());
        assert_eq!(fs::read(lock).unwrap(), b"keep");
        assert_original(root);
    }

    #[cfg(windows)]
    #[test]
    fn competing_reset_cannot_take_over_after_child_handles_close() {
        let dir = prior_run();
        let root = dir.path();
        let old = contents(&root.join("db"));
        let mut child = paused_reset(root, "wait_before_install");
        let other = command(root).arg("--reset").output().unwrap();
        assert!(!other.status.success());
        let error = String::from_utf8_lossy(&other.stderr);
        assert!(error.contains("cannot reserve replay workdir"), "{error}");
        assert_eq!(contents(&root.join("db")), old);
        child.stdin.take().unwrap().write_all(b"x").unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!root.join("db.omnikv-replay.lock").exists());
        assert_new(root);
    }

    #[test]
    fn racing_report_wins_without_replacing_the_database() {
        let dir = prior_run();
        let root = dir.path();
        let old = contents(&root.join("db"));
        let mut child = paused_reset(root, "wait_before_publish");
        let report = root.join("next.json");
        fs::File::create_new(&report)
            .unwrap()
            .write_all(b"other run")
            .unwrap();
        child.stdin.take().unwrap().write_all(b"x").unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(!output.status.success() && output.stdout.is_empty());
        assert_eq!(fs::read(report).unwrap(), b"other run");
        assert_eq!(contents(&root.join("db")), old);
        assert_eq!(fs::read_dir(root).unwrap().count(), 4);
        assert_original(root);
    }

    #[test]
    fn portable_install_restores_old_data_on_sync_or_rename_failure() {
        for failure in ["backup_sync", "install_rename"] {
            for rollback in ["", "rollback_sync", "rollback_rename"] {
                let dir = prior_run();
                let root = dir.path();
                let target = root.join("db");
                let saved = root.join("db.omnikv-replay.previous");
                let original = contents(&target);
                let mut points = format!("portable_swap,{failure}");
                if !rollback.is_empty() {
                    points.push(',');
                    points.push_str(rollback);
                }
                let output = reset(root, &points).output().unwrap();
                let error = String::from_utf8_lossy(&output.stderr);
                assert!(
                    !output.status.success() && output.stdout.is_empty(),
                    "{points}"
                );
                assert!(error.contains(&format!("replay::{failure}")), "{error}");
                if !rollback.is_empty() {
                    assert!(error.contains(&format!("replay::{rollback}")), "{error}");
                }
                if rollback == "rollback_rename" {
                    assert!(error.contains("Rollback failed"), "{error}");
                    assert!(error.contains(saved.to_str().unwrap()), "{error}");
                    assert!(!target.exists());
                    assert_eq!(contents(&saved), original);
                    fs::rename(&saved, &target).unwrap();
                } else {
                    assert!(error.contains("Previous directory restored"), "{error}");
                    assert!(error.contains(target.to_str().unwrap()), "{error}");
                    assert_eq!(
                        error.contains("Durability unknown"),
                        rollback == "rollback_sync"
                    );
                }
                assert!(!saved.exists());
                assert_eq!(contents(&target), original);
                assert_original(root);
            }
        }
    }

    #[test]
    fn interrupted_portable_install_requires_recovery_before_restart() {
        let dir = prior_run();
        let root = dir.path();
        let target = root.join("db");
        let old = contents(&target);
        let output = reset(root, "exit_between_renames").output().unwrap();
        assert_eq!(
            output.status.code(),
            Some(86),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!target.exists());
        let saved = root.join("db.omnikv-replay.previous");
        assert_eq!(contents(&saved), old);
        for args in [vec![], vec!["--reset"]] {
            let retry = command(root).args(args).output().unwrap();
            assert!(!retry.status.success());
            assert!(String::from_utf8_lossy(&retry.stderr).contains(saved.to_str().unwrap()));
            assert!(!target.exists());
            assert_eq!(contents(&saved), old);
        }
        fs::rename(&saved, &target).unwrap();
        assert_original(root);
        compacted_run(root, "recovered.json", 1);
        assert_new(root);
    }

    fn assert_new(root: &Path) {
        let db = reopen(root);
        assert_eq!(db.find_local("real:old").unwrap(), None);
        assert_eq!(
            db.find_local("real:new").unwrap().as_deref(),
            Some(r#"{"id":"new"}"#)
        );
    }

    #[test]
    fn cleanup_failures_identify_installed_store_and_remaining_files() {
        for (point, detail, removed) in [
            ("cleanup_first", "removing 0 of", Some(0)),
            ("cleanup_next", "removing 1 of", Some(1)),
            ("cleanup_dir", "cannot remove directory", None),
            ("cleanup_sync", "cleanup directory sync failed", None),
        ] {
            let dir = prior_run();
            let root = dir.path();
            let original = contents(&root.join("db"));
            let output = reset(root, point).output().unwrap();
            assert!(!output.status.success() && output.stdout.is_empty());
            let error = String::from_utf8_lossy(&output.stderr);
            assert!(
                error.contains("replacement installed") && error.contains(detail),
                "{error}"
            );
            assert!(error.contains(&format!("replay::{point}")), "{error}");
            let saved = root
                .read_dir()
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .find(|path| path.is_dir() && !path.ends_with("db"));
            if point == "cleanup_sync" {
                assert!(saved.is_none());
            } else {
                let saved = saved.unwrap();
                assert!(error.contains(saved.to_str().unwrap()), "{error}");
                let remaining = contents(&saved);
                assert_eq!(remaining.len(), removed.map_or(0, |n| original.len() - n));
                assert!(remaining.iter().all(|(k, v)| original.get(k) == Some(v)));
            }
            assert_new(root);
        }
    }

    #[test]
    fn failed_install_sync_retains_previous_files() {
        let dir = prior_run();
        let root = dir.path();
        let old = contents(&root.join("db"));
        let output = reset(root, "install_sync").output().unwrap();
        assert!(!output.status.success() && output.stdout.is_empty());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains("replay::install_sync"), "{error}");
        let saved = root
            .read_dir()
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.is_dir() && !p.ends_with("db"))
            .unwrap();
        assert!(error.contains(saved.to_str().unwrap()));
        assert_eq!(contents(&saved), old);
        assert_new(root);
    }
}
