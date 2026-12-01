//! Deterministic Faultable-Storage Simulator (`OMNI_SIM_SEED`).
//!
//! Runs seeded state-machine workloads against real `OmniKV` instances and forks
//! isolated crash/power-loss/corruption images at deterministic checkpoints:
//! - Multi-key batches with empty, small, compressed, far-future TTL, already-
//!   expired TTL, overwrite, and delete operations
//! - Active MVCC snapshot pinning across L0/L1/L2 compactions and heap GC
//! - Torn-tail WAL truncation crashes (verifying exact committed prefix atomicity
//!   and monotonic `commit_marker_seq` preservation)
//! - Unordered WAL-ahead-of-heap crashes (WAL intact while newly appended heap
//!   bytes are truncated or zeroed)
//! - Post-GC / pre-WAL-rotation crashes (stale pre-GC WAL retained alongside an
//!   advanced `manifest.wal_checkpoint_seq`)
//! - Corrupt, zeroed, or deleted `.bloom` sidecars (verifying v2 SHA-256 rebuild)
//! - Seeded single-bit-flip corruption fail-closed probes on live SSTables/heap
//! - Backup + atomic restore roundtrips
//! - Under `--features failpoints`, seeded fault schedules across WAL, heap,
//!   manifest, and backup-restore failpoints
//!
//! Reproducing any failure deterministically:
//! ```text
//! OMNI_SIM_SEED=<seed> cargo test -p omnikv-engine --test storage_simulator --locked -- --nocapture
//! ```

mod common;

use common::{
    KEY_COUNT, compressed_val, copy_isolated_db_dir, key_name, normalize_model, open_db,
    read_db_state, small_val,
};
use omni_engine::backup::{create_backup_with_wal, restore_backup};
use omni_engine::{Manifest, OmniKV, WriteBatch};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::sync::Arc;
use tempfile::TempDir;

const DEFAULT_SIM_SEEDS: u64 = 24;
const STEPS_PER_SEED: usize = 48;
const FAR_FUTURE_EXPIRY: u64 = u64::MAX / 2;
const ALREADY_EXPIRED_EXPIRY: u64 = 1;

/// Bit-exact `SplitMix64` PRNG so every `OMNI_SIM_SEED` replays identically across
/// Windows, Linux, and macOS regardless of external RNG crate changes.
struct SimRng {
    state: u64,
}

impl SimRng {
    const fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    const fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn range(&mut self, upper: usize) -> usize {
        if upper <= 1 {
            return 0;
        }
        usize::try_from(self.next_u64() % (upper as u64)).expect("modulo bounded by usize")
    }

    const fn next_u8(&mut self) -> u8 {
        (self.next_u64() & 0xFF) as u8
    }
}

fn selected_seeds(default_count: u64) -> Vec<u64> {
    if let Ok(raw) = std::env::var("OMNI_SIM_SEED") {
        let seed: u64 = raw
            .trim()
            .parse()
            .unwrap_or_else(|e| panic!("invalid OMNI_SIM_SEED='{raw}': {e}"));
        return vec![seed];
    }
    let count: u64 = std::env::var("OMNI_SIM_SEEDS")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(default_count);
    (0..count).collect()
}

fn read_state_at(db: &OmniKV, seq: u64) -> BTreeMap<String, Option<String>> {
    let mut state = BTreeMap::new();
    for id in 0..KEY_COUNT {
        let k = key_name(id);
        let val = db.find(&k, seq).expect("find snapshot key");
        if val.is_some() {
            state.insert(k, val);
        }
    }
    let scanned = db.scan("k00", "k99", seq).expect("scan snapshot db");
    let expected: Vec<(String, String)> = state
        .iter()
        .filter_map(|(k, v)| v.as_ref().map(|s| (k.clone(), s.clone())))
        .collect();
    assert_eq!(
        scanned, expected,
        "snapshot find() and scan() diverged at seq={seq}"
    );
    state
}

struct SimContext {
    seed: u64,
    dir: TempDir,
    db: Option<Arc<OmniKV>>,
    model: BTreeMap<String, Option<String>>,
    /// Exact sequence of committed model states since the last WAL clear/GC,
    /// used to verify torn-tail WAL recovery lands on an exact prefix.
    wal_prefixes: Vec<BTreeMap<String, Option<String>>>,
    /// Active pinned MVCC snapshots: `(read_seq, expected_normalized_state)`.
    pinned_snapshots: Vec<(u64, BTreeMap<String, Option<String>>)>,
    last_commit_seq: u64,
    trace: Vec<String>,
}

impl SimContext {
    fn new(seed: u64) -> Self {
        let dir = TempDir::new().expect("sim tempdir");
        let db = open_db(dir.path());
        Self {
            seed,
            dir,
            db: Some(db),
            model: BTreeMap::new(),
            wal_prefixes: vec![BTreeMap::new()],
            pinned_snapshots: Vec::new(),
            last_commit_seq: 0,
            trace: Vec::new(),
        }
    }

    const fn db(&self) -> &Arc<OmniKV> {
        self.db.as_ref().expect("sim db open")
    }

    fn repro(&self, step: usize) -> String {
        format!(
            "OMNI_SIM_SEED={} step={} (repro: OMNI_SIM_SEED={} cargo test -p omnikv-engine --test storage_simulator --locked -- --nocapture)\ntrace: {:?}",
            self.seed, step, self.seed, self.trace
        )
    }

    fn verify_live_and_snapshots(&self, step: usize) {
        let db = self.db();
        let actual = read_db_state(db);
        let expected = normalize_model(&self.model);
        assert_eq!(
            actual,
            expected,
            "live state diverged from model: {}",
            self.repro(step)
        );
        for (snap_seq, expected_snap) in &self.pinned_snapshots {
            let actual_snap = read_state_at(db, *snap_seq);
            assert_eq!(
                actual_snap,
                *expected_snap,
                "pinned MVCC snapshot seq={snap_seq} diverged: {}",
                self.repro(step)
            );
        }
    }

    fn apply_seeded_batch(&mut self, rng: &mut SimRng, step: usize) {
        let op_count = 1 + rng.range(4);
        let mut seen = BTreeSet::new();
        let mut batch = WriteBatch::new();
        let mut staged_model_updates: Vec<(String, Option<String>)> = Vec::new();
        let mut desc_parts = Vec::new();

        for idx in 0..op_count {
            let k_id = u8::try_from(rng.range(usize::from(KEY_COUNT))).expect("key id fits u8");
            if !seen.insert(k_id) {
                continue;
            }
            let key = key_name(k_id);
            let kind = rng.range(6);
            match kind {
                0 => {
                    batch.set(&key, String::new()).expect("stage empty");
                    staged_model_updates.push((key.clone(), Some(String::new())));
                    desc_parts.push(format!("{key}=empty"));
                }
                1 => {
                    let val = small_val(rng.next_u8(), step * 10 + idx);
                    batch.set(&key, val.clone()).expect("stage small");
                    staged_model_updates.push((key.clone(), Some(val)));
                    desc_parts.push(format!("{key}=small"));
                }
                2 => {
                    let val = compressed_val(
                        rng.next_u8(),
                        u8::try_from(6 + rng.range(4)).expect("u8"),
                        step * 10 + idx,
                    );
                    batch.set(&key, val.clone()).expect("stage compressed");
                    staged_model_updates.push((key.clone(), Some(val)));
                    desc_parts.push(format!("{key}=comp"));
                }
                3 => {
                    let val = small_val(rng.next_u8(), step * 10 + idx);
                    batch
                        .set_with_expiry(&key, val.clone(), FAR_FUTURE_EXPIRY)
                        .expect("stage future ttl");
                    staged_model_updates.push((key.clone(), Some(val)));
                    desc_parts.push(format!("{key}=ttl_live"));
                }
                4 => {
                    let val = small_val(rng.next_u8(), step * 10 + idx);
                    batch
                        .set_with_expiry(&key, val, ALREADY_EXPIRED_EXPIRY)
                        .expect("stage expired ttl");
                    // Already-expired version hides any older version and never resurrects it.
                    staged_model_updates.push((key.clone(), None));
                    desc_parts.push(format!("{key}=ttl_expired"));
                }
                _ => {
                    batch.delete(&key).expect("stage delete");
                    staged_model_updates.push((key.clone(), None));
                    desc_parts.push(format!("{key}=del"));
                }
            }
        }
        if batch.is_empty() {
            return;
        }
        let commit_seq = self
            .db()
            .commit_batch(&batch)
            .unwrap_or_else(|e| panic!("commit_batch failed ({e}): {}", self.repro(step)));
        assert!(
            commit_seq > self.last_commit_seq,
            "commit_seq did not strictly advance ({commit_seq} <= {}): {}",
            self.last_commit_seq,
            self.repro(step)
        );
        self.last_commit_seq = commit_seq;
        for (k, v) in staged_model_updates {
            self.model.insert(k, v);
        }
        self.wal_prefixes.push(normalize_model(&self.model));
        self.trace.push(format!(
            "batch({step}):[{}]->{commit_seq}",
            desc_parts.join(",")
        ));
    }

    fn clean_reopen(&mut self, step: usize) {
        self.pinned_snapshots.clear();
        self.db.take();
        let reopened = open_db(self.dir.path());
        assert!(
            reopened.snapshot() >= self.last_commit_seq,
            "reopen regressed snapshot() below last_commit_seq ({} < {}): {}",
            reopened.snapshot(),
            self.last_commit_seq,
            self.repro(step)
        );
        assert!(
            reopened.get_seq() > self.last_commit_seq,
            "reopen failed to advance global_seq past last_commit_seq ({} <= {}): {}",
            reopened.get_seq(),
            self.last_commit_seq,
            self.repro(step)
        );
        self.db = Some(reopened);
        self.trace.push(format!("reopen({step})"));
    }

    fn fork_torn_wal_crash(&self, rng: &mut SimRng, step: usize) {
        let wal_src = self.dir.path().join("wal.bin");
        let wal_len = fs::metadata(&wal_src).expect("wal meta").len();
        if wal_len == 0 {
            return;
        }
        let trial = TempDir::new().expect("torn wal fork");
        copy_isolated_db_dir(self.dir.path(), trial.path());
        let cut = 1 + rng.range(usize::try_from(wal_len).expect("wal len fits usize"));
        let wal_dst = trial.path().join("wal.bin");
        let f = fs::OpenOptions::new()
            .write(true)
            .open(&wal_dst)
            .expect("open forked wal");
        f.set_len(cut as u64).expect("truncate forked wal");
        drop(f);

        let recovered = open_db(trial.path());
        let state = read_db_state(&recovered);
        assert!(
            self.wal_prefixes.contains(&state),
            "torn WAL cut={cut}/{wal_len} recovered non-prefix state {state:?} (valid prefixes: {}): {}",
            self.wal_prefixes.len(),
            self.repro(step)
        );
        let mut post = WriteBatch::new();
        post.set("k09", format!("post_torn_{step}"))
            .expect("stage post-torn");
        recovered
            .commit_batch(&post)
            .expect("post-torn commit succeeds");
        recovered.compact_sstables().expect("post-torn flush");
    }

    fn fork_unordered_wal_ahead_of_heap(&mut self, rng: &mut SimRng, step: usize) {
        let pre_state = normalize_model(&self.model);
        let heap_path = self.db().load_roots().manifest.heap_path.clone();
        let heap_len_before = fs::metadata(&heap_path).expect("heap meta before").len();

        // Commit a guaranteed non-empty heap-backed batch so new heap bytes exist.
        let mut batch = WriteBatch::new();
        let val = compressed_val(rng.next_u8(), 7, step);
        batch
            .set("k00", val.clone())
            .expect("stage heap-backed batch");
        let commit_seq = self
            .db()
            .commit_batch(&batch)
            .expect("commit heap-backed batch");
        self.last_commit_seq = commit_seq;
        self.model.insert("k00".into(), Some(val));
        self.wal_prefixes.push(normalize_model(&self.model));

        let trial = TempDir::new().expect("heap-lag fork");
        copy_isolated_db_dir(self.dir.path(), trial.path());
        let forked_manifest = Manifest::load(
            trial
                .path()
                .join("manifest.json")
                .to_str()
                .expect("utf8 manifest"),
        )
        .expect("load forked manifest");
        let forked_heap = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&forked_manifest.heap_path)
            .expect("open forked heap");
        if rng.range(2) == 0 {
            forked_heap
                .set_len(heap_len_before)
                .expect("truncate heap behind wal");
        } else {
            use std::io::{Seek, SeekFrom, Write};
            let cur_len = forked_heap.metadata().expect("forked heap len").len();
            if cur_len > heap_len_before {
                let mut f = forked_heap;
                f.seek(SeekFrom::Start(heap_len_before))
                    .expect("seek heap tail");
                f.write_all(&vec![
                    0u8;
                    usize::try_from(cur_len - heap_len_before)
                        .expect("tail fits")
                ])
                .expect("zero heap tail");
            }
        }

        let recovered = open_db(trial.path());
        assert_eq!(
            read_db_state(&recovered),
            pre_state,
            "unordered WAL-ahead-of-heap crash must atomically drop heap-incomplete batch: {}",
            self.repro(step)
        );
    }

    fn fork_post_gc_stale_wal_crash(&self, pre_gc_wal_bytes: &[u8], step: usize) {
        let trial = TempDir::new().expect("post-gc stale wal fork");
        copy_isolated_db_dir(self.dir.path(), trial.path());
        fs::write(trial.path().join("wal.bin"), pre_gc_wal_bytes)
            .expect("restore stale pre-GC wal");
        let recovered = open_db(trial.path());
        assert_eq!(
            read_db_state(&recovered),
            normalize_model(&self.model),
            "post-GC crash before wal.clear() corrupted recovered state: {}",
            self.repro(step)
        );
    }

    fn fork_corrupt_bloom_recovery(&self, rng: &mut SimRng, step: usize) {
        let trial = TempDir::new().expect("bloom fault fork");
        copy_isolated_db_dir(self.dir.path(), trial.path());
        for entry in fs::read_dir(trial.path()).expect("read bloom fork dir") {
            let path = entry.expect("dir entry").path();
            if path
                .extension()
                .is_some_and(|e| e.eq_ignore_ascii_case("bloom"))
            {
                match rng.range(3) {
                    0 => fs::remove_file(&path).expect("delete bloom"),
                    1 => fs::write(&path, b"{corrupt_json").expect("corrupt bloom"),
                    _ => fs::write(&path, vec![0u8; 32]).expect("zero bloom"),
                }
            }
        }
        let recovered = open_db(trial.path());
        assert_eq!(
            read_db_state(&recovered),
            normalize_model(&self.model),
            "corrupt/deleted bloom sidecar recovery diverged: {}",
            self.repro(step)
        );
    }

    fn fork_bitflip_fail_closed(&self, rng: &mut SimRng, step: usize) {
        let trial = TempDir::new().expect("bitflip fork");
        copy_isolated_db_dir(self.dir.path(), trial.path());
        let manifest_path = trial.path().join("manifest.json");
        let manifest =
            Manifest::load(manifest_path.to_str().expect("utf8")).expect("load bitflip manifest");
        let mut tables: Vec<String> = Vec::new();
        tables.push(manifest.base_path.clone());
        tables.extend(manifest.sstables.iter().cloned());
        tables.extend(manifest.l1_sstables.iter().cloned());

        let victim = &tables[rng.range(tables.len())];
        let mut bytes = fs::read(victim).expect("read victim table");
        if bytes.is_empty() {
            return;
        }
        let pos = rng.range(bytes.len());
        bytes[pos] ^= 1u8 << (rng.next_u8() % 8);
        fs::write(victim, &bytes).expect("write bitflipped table");

        let open_res = OmniKV::open(
            manifest_path.to_str().expect("utf8"),
            trial.path().join("wal.bin").to_str().expect("utf8"),
        );
        assert!(
            open_res.is_err(),
            "single bit flip at byte {pos}/{} in '{victim}' must fail closed on open: {}",
            bytes.len(),
            self.repro(step)
        );
    }

    fn verify_backup_restore_roundtrip(&self, step: usize) {
        let archive_dir = TempDir::new().expect("sim backup archive dir");
        let restore_dir = TempDir::new().expect("sim restore dir");
        let archive = archive_dir.path().join("sim_backup.tar.gz");
        create_backup_with_wal(
            self.db(),
            self.dir
                .path()
                .join("manifest.json")
                .to_str()
                .expect("utf8"),
            self.dir.path().join("wal.bin").to_str().expect("utf8"),
            archive.to_str().expect("utf8"),
        )
        .unwrap_or_else(|e| panic!("backup failed ({e}): {}", self.repro(step)));

        restore_backup(
            archive.to_str().expect("utf8"),
            restore_dir.path().to_str().expect("utf8"),
        )
        .unwrap_or_else(|e| panic!("restore failed ({e}): {}", self.repro(step)));

        let restored = open_db(restore_dir.path());
        assert_eq!(
            read_db_state(&restored),
            normalize_model(&self.model),
            "restored backup diverged from live model: {}",
            self.repro(step)
        );
    }
}

fn run_single_seed(seed: u64) {
    let mut rng = SimRng::new(seed ^ 0x51A7_C0DE_1234_5678);
    let mut sim = SimContext::new(seed);

    for step in 0..STEPS_PER_SEED {
        let action = rng.range(100);
        match action {
            0..=44 => sim.apply_seeded_batch(&mut rng, step),
            45..=54 => {
                if sim.pinned_snapshots.len() < 3 {
                    let seq = sim.db().snapshot();
                    let expected = normalize_model(&sim.model);
                    sim.pinned_snapshots.push((seq, expected));
                    sim.trace.push(format!("snap_pin({step})->{seq}"));
                } else {
                    let (seq, _) = sim.pinned_snapshots.remove(0);
                    sim.db().unregister_snapshot(seq);
                    sim.trace.push(format!("snap_unpin({step})->{seq}"));
                }
            }
            55..=64 => {
                sim.db().compact_sstables().expect("sim flush L0");
                sim.wal_prefixes = vec![normalize_model(&sim.model)];
                sim.trace.push(format!("flush_l0({step})"));
            }
            65..=71 => {
                sim.db().compact_l0_to_l1().expect("sim L0->L1");
                sim.trace.push(format!("l0_to_l1({step})"));
            }
            72..=77 => {
                sim.db().compact_l1_to_l2().expect("sim L1->L2");
                sim.trace.push(format!("l1_to_l2({step})"));
            }
            78..=83 => {
                let pre_gc_wal = fs::read(sim.dir.path().join("wal.bin")).expect("read pre-GC wal");
                sim.db().run_garbage_collection().expect("sim GC");
                sim.wal_prefixes = vec![normalize_model(&sim.model)];
                sim.trace.push(format!("gc({step})"));
                if !pre_gc_wal.is_empty() {
                    sim.fork_post_gc_stale_wal_crash(&pre_gc_wal, step);
                }
            }
            84..=88 => sim.clean_reopen(step),
            89..=92 => sim.fork_torn_wal_crash(&mut rng, step),
            93..=95 => sim.fork_unordered_wal_ahead_of_heap(&mut rng, step),
            96..=97 => sim.fork_corrupt_bloom_recovery(&mut rng, step),
            98 => sim.fork_bitflip_fail_closed(&mut rng, step),
            _ => {
                sim.verify_backup_restore_roundtrip(step);
                // Backup flushes active memtable to L0, advancing the durable prefix baseline.
                sim.wal_prefixes = vec![normalize_model(&sim.model)];
                sim.trace.push(format!("backup_restore({step})"));
            }
        }
        sim.verify_live_and_snapshots(step);
    }

    // Release snapshots and verify final full compaction + GC + reopen.
    let remaining_snaps: Vec<u64> = sim.pinned_snapshots.drain(..).map(|(seq, _)| seq).collect();
    for seq in remaining_snaps {
        sim.db().unregister_snapshot(seq);
    }
    sim.clean_reopen(STEPS_PER_SEED);
    sim.verify_live_and_snapshots(STEPS_PER_SEED);
}

#[test]
fn deterministic_faultable_storage_simulator() {
    let seeds = selected_seeds(DEFAULT_SIM_SEEDS);
    for seed in seeds {
        run_single_seed(seed);
    }
}

#[cfg(feature = "failpoints")]
mod failpoint_sim {
    use super::*;
    use omni_engine::failpoints::FailRegistry;
    use std::sync::Mutex;

    static SIM_FAILPOINT_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn deterministic_failpoint_fault_schedule_simulator() {
        let _serial = SIM_FAILPOINT_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let registry = FailRegistry::new();
        registry.reset();

        let seeds = selected_seeds(12);
        let failpoints = [
            "wal::sync",
            "heap::sync_data",
            "heap::sync_all",
            "wal::rotate_sync",
            "manifest::before_rename",
            "manifest::sync_dir_after_rename",
        ];

        for seed in seeds {
            let mut rng = SimRng::new(seed ^ 0xFA11_9017_0000_0001);
            let mut sim = SimContext::new(seed);

            // Seed base + L0 + L1 + active memtable state deterministically.
            for step in 0..8 {
                sim.apply_seeded_batch(&mut rng, step);
                if step == 2 {
                    sim.db().compact_sstables().expect("seed L0");
                    sim.db().compact_l0_to_l1().expect("seed L1");
                } else if step == 5 {
                    sim.db().compact_sstables().expect("seed second L0");
                }
            }

            let fp = failpoints[rng.range(failpoints.len())];
            let expected_before = normalize_model(&sim.model);
            let seq_before = sim.last_commit_seq;

            registry.arm(fp);
            let op_res = match fp {
                "wal::sync" | "heap::sync_data" => {
                    let mut b = WriteBatch::new();
                    b.set("k09", format!("injected_{seed}")).expect("stage");
                    sim.db().commit_batch(&b).map(|_| ())
                }
                "heap::sync_all" => sim.db().sync_all(),
                "wal::rotate_sync" => sim.db().compact_sstables(),
                "manifest::before_rename" | "manifest::sync_dir_after_rename" => {
                    match rng.range(4) {
                        0 => sim.db().compact_sstables(),
                        1 => sim.db().compact_l0_to_l1(),
                        2 => sim.db().compact_l1_to_l2(),
                        _ => sim.db().run_garbage_collection(),
                    }
                }
                _ => unreachable!(),
            };
            registry.reset();

            assert!(
                op_res.is_err(),
                "OMNI_SIM_SEED={seed}: armed failpoint {fp} must surface error"
            );

            let expects_fence = matches!(
                fp,
                "wal::sync"
                    | "heap::sync_data"
                    | "heap::sync_all"
                    | "wal::rotate_sync"
                    | "manifest::sync_dir_after_rename"
            );
            assert_eq!(
                sim.db().is_write_fenced(),
                expects_fence,
                "OMNI_SIM_SEED={seed}: unexpected write_fenced state for {fp}"
            );

            sim.db.take();
            let reopened = open_db(sim.dir.path());
            assert_eq!(
                read_db_state(&reopened),
                expected_before,
                "OMNI_SIM_SEED={seed}: committed state lost or torn after {fp}"
            );
            assert!(
                reopened.snapshot() >= seq_before,
                "OMNI_SIM_SEED={seed}: snapshot regressed after {fp}"
            );
            let mut post = WriteBatch::new();
            post.set("k08", format!("recovered_{seed}"))
                .expect("stage post");
            let post_seq = reopened
                .commit_batch(&post)
                .expect("post-fault reopen commit succeeds");
            assert!(post_seq > seq_before);
        }
    }
}
