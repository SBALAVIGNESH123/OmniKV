//! External OS Process-Kill Storage Crash-Recovery Oracle.
//!
//! Unlike in-process `drop(db)` tests, this suite spawns real OS child processes
//! executing sustained `OmniKV` storage workloads (multi-key batches, empty/small/
//! compressed values, deletes, L0/L1/L2 compaction, and heap GC) and kills them
//! abruptly with `Child::kill()` (`SIGKILL` on Unix, `TerminateProcess` on
//! Windows — zero Rust destructors run).
//!
//! Protocol between parent harness and child worker over stdout:
//! - Before calling `commit_batch`, the child prints `BEFORE <batch_id>` and
//!   flushes stdout.
//! - After `commit_batch` returns `Ok(commit_seq)`, the child prints
//!   `ACK <batch_id> <commit_seq>` and flushes stdout.
//! - Before invoking compaction or heap GC, the child prints `OP <stage>` and
//!   flushes stdout so the parent can deliver abrupt kills mid-compaction and
//!   mid-GC as well as mid-WAL-commit.
//!
//! After abrupt OS termination, the parent reopens the same database directory
//! and asserts:
//! 1. Recovery succeeds cleanly (OS kernel released `LOCK`, torn WAL healed).
//! 2. Zero acknowledged commits are lost.
//! 3. Any single in-flight batch at the moment of kill is either 100% present or
//!    0% present (strict batch atomicity — never half-applied).
//! 4. `find()` agrees with `scan()` across the entire keyspace.
//! 5. `reopened.snapshot() >= last_acked_commit_seq` and subsequent writes get
//!    strictly higher commit sequences (no `commit_marker_seq` regression).

mod common;

use common::{
    KEY_COUNT, compressed_val, key_name, normalize_model, open_db, read_db_state, small_val,
};
use omni_engine::WriteBatch;
use omni_engine::backup::{create_backup_with_wal, restore_backup};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{ChildStdout, Command, Stdio};
use tempfile::TempDir;

const KILL_CYCLES: usize = 12;

fn apply_deterministic_batch_ops(
    batch_id: usize,
    model: &mut BTreeMap<String, Option<String>>,
) -> WriteBatch {
    let mut batch = WriteBatch::new();
    let mut seen = BTreeSet::new();
    let mut x = (batch_id as u64)
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(0xD1B5_4A32_D192_ED03);
    let mut next_u64 = || {
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    };

    let op_count = 1 + usize::try_from(next_u64() % 4).expect("mod 4 fits usize");
    for idx in 0..op_count {
        let k_id = u8::try_from(next_u64() % u64::from(KEY_COUNT)).expect("key id fits u8");
        if !seen.insert(k_id) {
            continue;
        }
        let key = key_name(k_id);
        let tag = (next_u64() & 0xFF) as u8;
        match next_u64() % 4 {
            0 => {
                batch.set(&key, String::new()).expect("stage empty");
                model.insert(key, Some(String::new()));
            }
            1 => {
                let val = small_val(tag, batch_id * 10 + idx);
                batch.set(&key, val.clone()).expect("stage small");
                model.insert(key, Some(val));
            }
            2 => {
                let val = compressed_val(tag, 7, batch_id * 10 + idx);
                batch.set(&key, val.clone()).expect("stage compressed");
                model.insert(key, Some(val));
            }
            _ => {
                batch.delete(&key).expect("stage delete");
                model.insert(key, None);
            }
        }
    }
    batch
}

fn build_batch_only(batch_id: usize) -> WriteBatch {
    let mut scratch = BTreeMap::new();
    apply_deterministic_batch_ops(batch_id, &mut scratch)
}

fn emit_line(line: &str) {
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{line}").expect("write worker protocol line");
    stdout.flush().expect("flush worker protocol line");
}

#[cfg(feature = "failpoints")]
fn arm_pause_hook(point: &str) {
    let point_owned = point.to_string();
    let reg = omni_engine::failpoints::FailRegistry::new();
    reg.set_hook(point, move || {
        emit_line(&format!("PAUSED {point_owned}"));
        loop {
            std::thread::sleep(std::time::Duration::from_secs(60));
        }
    });
}

#[cfg(feature = "failpoints")]
fn maybe_arm_pause_hook(ready: bool, pause_point: Option<&str>) {
    if ready && let Some(point) = pause_point {
        arm_pause_hook(point);
    }
}

fn run_worker(
    db_dir: &Path,
    start_batch: usize,
    mode: &str,
    target_acks: usize,
    pause_point: Option<&str>,
) {
    let db = open_db(db_dir);
    let mut batch_id = start_batch;
    #[cfg(feature = "failpoints")]
    let mut acks_done = 0usize;

    loop {
        #[cfg(feature = "failpoints")]
        maybe_arm_pause_hook(mode == "wal" && acks_done >= target_acks, pause_point);
        #[cfg(not(feature = "failpoints"))]
        let _ = (target_acks, pause_point);

        let batch = build_batch_only(batch_id);
        emit_line(&format!("BEFORE {batch_id}"));
        let commit_seq = db.commit_batch(&batch).expect("worker commit_batch");
        emit_line(&format!("ACK {batch_id} {commit_seq}"));
        #[cfg(feature = "failpoints")]
        {
            acks_done += 1;
        }

        match mode {
            "wal" => {}
            "compact" => {
                if batch_id.is_multiple_of(3) {
                    #[cfg(feature = "failpoints")]
                    maybe_arm_pause_hook(acks_done >= target_acks, pause_point);
                    emit_line("OP compact");
                    db.compact_sstables().expect("worker flush L0");
                }
                if batch_id.is_multiple_of(6) {
                    #[cfg(feature = "failpoints")]
                    maybe_arm_pause_hook(acks_done >= target_acks, pause_point);
                    emit_line("OP compact");
                    db.compact_l0_to_l1().expect("worker L0->L1");
                }
                if batch_id.is_multiple_of(9) {
                    #[cfg(feature = "failpoints")]
                    maybe_arm_pause_hook(acks_done >= target_acks, pause_point);
                    emit_line("OP compact");
                    db.compact_l1_to_l2().expect("worker L1->L2");
                }
            }
            "gc" => {
                if batch_id.is_multiple_of(3) {
                    db.compact_sstables().expect("worker flush L0");
                }
                if batch_id.is_multiple_of(5) {
                    #[cfg(feature = "failpoints")]
                    maybe_arm_pause_hook(acks_done >= target_acks, pause_point);
                    emit_line("OP gc");
                    db.run_garbage_collection().expect("worker GC");
                }
                if batch_id.is_multiple_of(7) {
                    db.sync_all().expect("worker sync_all");
                }
            }
            other => panic!("unknown worker mode: {other}"),
        }

        batch_id += 1;
    }
}

/// Internal worker entrypoint invoked by the parent test via
/// `std::env::current_exe()`. No-op during normal test execution when
/// `OMNI_CRASH_WORKER` is unset.
#[test]
fn os_crash_worker_entry() {
    if std::env::var("OMNI_CRASH_WORKER").as_deref() != Ok("1") {
        return;
    }
    let dir = std::env::var("OMNI_CRASH_DIR").expect("OMNI_CRASH_DIR env");
    let start_batch: usize = std::env::var("OMNI_CRASH_START_BATCH")
        .expect("OMNI_CRASH_START_BATCH env")
        .parse()
        .expect("parse start batch");
    let mode = std::env::var("OMNI_CRASH_MODE").expect("OMNI_CRASH_MODE env");
    let target_acks: usize = std::env::var("OMNI_CRASH_TARGET_ACKS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(6);
    let pause_point = std::env::var("OMNI_CRASH_PAUSE_POINT").ok();
    run_worker(
        Path::new(&dir),
        start_batch,
        &mode,
        target_acks,
        pause_point.as_deref(),
    );
}

struct CrashCycleState {
    confirmed_model: BTreeMap<String, Option<String>>,
    next_batch_id: usize,
    last_acked_commit_seq: u64,
}

fn process_protocol_line(
    trimmed: &str,
    cycle: usize,
    state: &mut CrashCycleState,
    in_flight_batch: &mut Option<usize>,
    acks_this_cycle: &mut usize,
) -> Option<String> {
    if let Some(rest) = trimmed.strip_prefix("BEFORE ") {
        if let Ok(id) = rest.parse::<usize>() {
            *in_flight_batch = Some(id);
        }
        return None;
    }
    if let Some(rest) = trimmed.strip_prefix("ACK ") {
        let mut parts = rest.split_whitespace();
        if let (Some(id_s), Some(seq_s)) = (parts.next(), parts.next())
            && let (Ok(id), Ok(commit_seq)) = (id_s.parse::<usize>(), seq_s.parse::<u64>())
        {
            assert!(
                commit_seq > state.last_acked_commit_seq,
                "cycle {cycle}: worker commit_seq regressed ({commit_seq} <= {})",
                state.last_acked_commit_seq
            );
            let _ = apply_deterministic_batch_ops(id, &mut state.confirmed_model);
            state.last_acked_commit_seq = commit_seq;
            state.next_batch_id = state.next_batch_id.max(id + 1);
            *in_flight_batch = None;
            *acks_this_cycle += 1;
        }
        return None;
    }
    if let Some(rest) = trimmed.strip_prefix("PAUSED ") {
        return Some(format!("PAUSED:{rest}"));
    }
    trimmed.strip_prefix("OP ").map(ToOwned::to_owned)
}

fn drain_remaining_stdout(
    reader: &mut BufReader<ChildStdout>,
    cycle: usize,
    state: &mut CrashCycleState,
    in_flight_batch: &mut Option<usize>,
    acks_this_cycle: &mut usize,
) {
    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) | Err(_) => break,
            Ok(_) => {
                let _ = process_protocol_line(
                    line.trim(),
                    cycle,
                    state,
                    in_flight_batch,
                    acks_this_cycle,
                );
            }
        }
    }
}

fn target_pause_point_for_cycle(cycle: usize, mode: &str) -> &'static str {
    match mode {
        "wal" => {
            if cycle.is_multiple_of(2) {
                "heap::sync_data"
            } else {
                "wal::sync"
            }
        }
        "compact" | "gc" => {
            if cycle.is_multiple_of(2) {
                "manifest::before_rename"
            } else {
                "manifest::sync_dir_after_rename"
            }
        }
        _ => unreachable!(),
    }
}

fn run_single_os_kill_cycle(
    exe: &Path,
    db_dir: &Path,
    cycle: usize,
    mode: &str,
    state: &mut CrashCycleState,
) {
    let target_acks = 6 + (cycle % 5);
    let pause_point = target_pause_point_for_cycle(cycle, mode);
    let mut cmd = Command::new(exe);
    cmd.arg("--exact")
        .arg("os_crash_worker_entry")
        .arg("--nocapture")
        .env("OMNI_CRASH_WORKER", "1")
        .env("OMNI_CRASH_DIR", db_dir)
        .env("OMNI_CRASH_START_BATCH", state.next_batch_id.to_string())
        .env("OMNI_CRASH_MODE", mode)
        .env("OMNI_CRASH_TARGET_ACKS", target_acks.to_string())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    #[cfg(feature = "failpoints")]
    cmd.env("OMNI_CRASH_PAUSE_POINT", pause_point);
    #[cfg(not(feature = "failpoints"))]
    let _ = pause_point;

    let mut child = cmd.spawn().expect("spawn crash worker process");

    let stdout = child.stdout.take().expect("capture worker stdout");
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    let mut acks_this_cycle = 0usize;
    let mut in_flight_batch: Option<usize> = None;

    loop {
        line.clear();
        let n = reader.read_line(&mut line).expect("read worker line");
        assert!(
            n > 0,
            "cycle {cycle} ({mode}): worker exited unexpectedly before kill (acks={acks_this_cycle})"
        );
        let event = process_protocol_line(
            line.trim(),
            cycle,
            state,
            &mut in_flight_batch,
            &mut acks_this_cycle,
        );
        #[cfg(feature = "failpoints")]
        let ready_to_kill = event.as_deref() == Some(format!("PAUSED:{pause_point}").as_str());
        #[cfg(not(feature = "failpoints"))]
        let ready_to_kill = match mode {
            "wal" => acks_this_cycle >= target_acks && in_flight_batch.is_some(),
            "compact" => acks_this_cycle >= target_acks && event.as_deref() == Some("compact"),
            "gc" => acks_this_cycle >= target_acks && event.as_deref() == Some("gc"),
            _ => unreachable!(),
        };
        if ready_to_kill {
            break;
        }
    }

    // Abrupt OS termination (`SIGKILL` on Unix, `TerminateProcess` on Windows):
    // zero Rust destructors, zero BufWriter flushes, zero clean lock release.
    child.kill().expect("OS kill worker process");
    let _ = child.wait().expect("wait killed worker");

    drain_remaining_stdout(
        &mut reader,
        cycle,
        state,
        &mut in_flight_batch,
        &mut acks_this_cycle,
    );

    let reopened = open_db(db_dir);
    let recovered_state = read_db_state(&reopened);
    let expected_without_inflight = normalize_model(&state.confirmed_model);

    if recovered_state == expected_without_inflight {
        // Every acknowledged batch survived; any in-flight batch did not land
        // (or its partial tail was healed cleanly on reopen).
    } else if let Some(inflight_id) = in_flight_batch {
        // Only accept an additional batch when the worker actually emitted
        // `BEFORE <inflight_id>` prior to termination — never allow an
        // unstarted batch during `compact` or `gc`.
        let mut model_with_inflight = state.confirmed_model.clone();
        let _ = apply_deterministic_batch_ops(inflight_id, &mut model_with_inflight);
        let expected_with_inflight = normalize_model(&model_with_inflight);
        assert_eq!(
            recovered_state, expected_with_inflight,
            "cycle {cycle} ({mode}): recovered state after OS kill matched NEITHER acked model NOR acked+inflight({inflight_id})"
        );
        state.confirmed_model = model_with_inflight;
        state.next_batch_id = state.next_batch_id.max(inflight_id + 1);
    } else {
        panic!(
            "cycle {cycle} ({mode}): no batch was in flight, yet recovered state diverged from acked model!\nrecovered: {recovered_state:?}\nacked:     {expected_without_inflight:?}"
        );
    }
    if let Some(inflight_id) = in_flight_batch {
        state.next_batch_id = state.next_batch_id.max(inflight_id + 1);
    }

    assert!(
        reopened.snapshot() >= state.last_acked_commit_seq,
        "cycle {cycle} ({mode}): snapshot() regressed across OS kill ({} < {})",
        reopened.snapshot(),
        state.last_acked_commit_seq
    );
    assert!(
        reopened.get_seq() > state.last_acked_commit_seq,
        "cycle {cycle} ({mode}): global_seq failed to stay strictly above last_acked_commit_seq ({} <= {})",
        reopened.get_seq(),
        state.last_acked_commit_seq
    );
}

#[test]
fn external_os_process_kill_preserves_acknowledged_commits_atomicity_and_seq_monotonicity() {
    let dir = TempDir::new().expect("os crash db dir");
    let exe = std::env::current_exe().expect("current test binary path");

    let mut state = CrashCycleState {
        confirmed_model: BTreeMap::new(),
        next_batch_id: 1,
        last_acked_commit_seq: 0,
    };

    for cycle in 0..KILL_CYCLES {
        let mode = match cycle {
            0..=3 => "wal",
            4..=7 => "compact",
            _ => "gc",
        };
        run_single_os_kill_cycle(&exe, dir.path(), cycle, mode, &mut state);
    }

    // Final end-to-end compaction, GC, backup, atomic restore, and reopen check.
    let final_db = open_db(dir.path());
    final_db.compact_sstables().expect("final flush L0");
    final_db.compact_l0_to_l1().expect("final L0->L1");
    final_db.compact_l1_to_l2().expect("final L1->L2");
    final_db.run_garbage_collection().expect("final GC");
    assert_eq!(
        read_db_state(&final_db),
        normalize_model(&state.confirmed_model)
    );

    let backup_dir = TempDir::new().expect("final backup dir");
    let restore_dir = TempDir::new().expect("final restore dir");
    let archive = backup_dir.path().join("post_os_crash.tar.gz");
    create_backup_with_wal(
        &final_db,
        dir.path().join("manifest.json").to_str().expect("utf8"),
        dir.path().join("wal.bin").to_str().expect("utf8"),
        archive.to_str().expect("utf8"),
    )
    .expect("backup post-crash db");
    drop(final_db);

    restore_backup(
        archive.to_str().expect("utf8"),
        restore_dir.path().to_str().expect("utf8"),
    )
    .expect("restore post-crash db");
    let restored = open_db(restore_dir.path());
    assert_eq!(
        read_db_state(&restored),
        normalize_model(&state.confirmed_model)
    );
}
