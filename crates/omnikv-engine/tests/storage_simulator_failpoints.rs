#![cfg(feature = "failpoints")]
//! Process-isolated deterministic failpoint fault-schedule simulator (`OMNI_SIM_SEED`).
//!
//! Kept in its own integration-test binary (matching `storage_oracle_failpoints.rs`)
//! so process-global `FailRegistry` hooks can never interfere with concurrent tests
//! in `storage_simulator.rs` even when run without `--test-threads=1`.
//!
//! Reproducing any failure deterministically:
//! ```text
//! OMNI_SIM_SEED=<seed> cargo test -p omnikv-engine --test storage_simulator_failpoints --features failpoints --locked -- --nocapture
//! ```

mod common;

use common::{
    KEY_COUNT, compressed_val, key_name, normalize_model, open_db, read_db_state, small_val,
};
use omni_engine::WriteBatch;
use omni_engine::failpoints::FailRegistry;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use tempfile::TempDir;

const FAR_FUTURE_EXPIRY: u64 = u64::MAX / 2;
const ALREADY_EXPIRED_EXPIRY: u64 = 1;

static SIM_FAILPOINT_LOCK: Mutex<()> = Mutex::new(());

/// Bit-exact `SplitMix64` PRNG matching `storage_simulator.rs`.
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

fn apply_seeded_batch(
    db: &omni_engine::OmniKV,
    model: &mut BTreeMap<String, Option<String>>,
    rng: &mut SimRng,
    step: usize,
) -> Option<u64> {
    let op_count = 1 + rng.range(4);
    let mut seen = BTreeSet::new();
    let mut batch = WriteBatch::new();
    let mut staged: Vec<(String, Option<String>)> = Vec::new();

    for idx in 0..op_count {
        let k_id = u8::try_from(rng.range(usize::from(KEY_COUNT))).expect("key id fits u8");
        if !seen.insert(k_id) {
            continue;
        }
        let key = key_name(k_id);
        match rng.range(6) {
            0 => {
                batch.set(&key, String::new()).expect("stage empty");
                staged.push((key, Some(String::new())));
            }
            1 => {
                let val = small_val(rng.next_u8(), step * 10 + idx);
                batch.set(&key, val.clone()).expect("stage small");
                staged.push((key, Some(val)));
            }
            2 => {
                let val = compressed_val(
                    rng.next_u8(),
                    u8::try_from(6 + rng.range(4)).expect("u8"),
                    step * 10 + idx,
                );
                batch.set(&key, val.clone()).expect("stage compressed");
                staged.push((key, Some(val)));
            }
            3 => {
                let val = small_val(rng.next_u8(), step * 10 + idx);
                batch
                    .set_with_expiry(&key, val.clone(), FAR_FUTURE_EXPIRY)
                    .expect("stage future ttl");
                staged.push((key, Some(val)));
            }
            4 => {
                let val = small_val(rng.next_u8(), step * 10 + idx);
                batch
                    .set_with_expiry(&key, val, ALREADY_EXPIRED_EXPIRY)
                    .expect("stage expired ttl");
                staged.push((key, None));
            }
            _ => {
                batch.delete(&key).expect("stage delete");
                staged.push((key, None));
            }
        }
    }
    if batch.is_empty() {
        return None;
    }
    let commit_seq = db.commit_batch(&batch).expect("seed commit_batch");
    for (k, v) in staged {
        model.insert(k, v);
    }
    Some(commit_seq)
}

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
        let dir = TempDir::new().expect("failpoint sim tempdir");
        let db = open_db(dir.path());
        let mut model = BTreeMap::new();
        let mut last_commit_seq = 0u64;

        // Seed base + L0 + L1 + active memtable state deterministically.
        for step in 0..8 {
            if let Some(seq) = apply_seeded_batch(&db, &mut model, &mut rng, step) {
                assert!(seq > last_commit_seq);
                last_commit_seq = seq;
            }
            if step == 2 {
                db.compact_sstables().expect("seed L0");
                db.compact_l0_to_l1().expect("seed L1");
            } else if step == 5 {
                db.compact_sstables().expect("seed second L0");
            }
        }

        let fp = failpoints[rng.range(failpoints.len())];
        let expected_before = normalize_model(&model);
        let seq_before = last_commit_seq;

        registry.arm(fp);
        let op_res = match fp {
            "wal::sync" | "heap::sync_data" => {
                let mut b = WriteBatch::new();
                b.set("k09", format!("injected_{seed}")).expect("stage");
                db.commit_batch(&b).map(|_| ())
            }
            "heap::sync_all" => db.sync_all(),
            "wal::rotate_sync" => db.compact_sstables(),
            "manifest::before_rename" | "manifest::sync_dir_after_rename" => match rng.range(4) {
                0 => db.compact_sstables(),
                1 => db.compact_l0_to_l1(),
                2 => db.compact_l1_to_l2(),
                _ => db.run_garbage_collection(),
            },
            _ => unreachable!(),
        };
        registry.reset();

        assert!(
            op_res.is_err(),
            "OMNI_SIM_SEED={seed}: armed failpoint {fp} must surface error (repro: OMNI_SIM_SEED={seed} cargo test -p omnikv-engine --test storage_simulator_failpoints --features failpoints --locked -- --nocapture)"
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
            db.is_write_fenced(),
            expects_fence,
            "OMNI_SIM_SEED={seed}: unexpected write_fenced state for {fp}"
        );

        drop(db);
        let reopened = open_db(dir.path());
        assert_eq!(
            read_db_state(&reopened),
            expected_before,
            "OMNI_SIM_SEED={seed}: committed state lost or torn after {fp}"
        );
        let snap = reopened.snapshot();
        assert!(
            snap >= seq_before,
            "OMNI_SIM_SEED={seed}: snapshot regressed after {fp} ({snap} < {seq_before})"
        );
        reopened.unregister_snapshot(snap);
        let mut post = WriteBatch::new();
        post.set("k08", format!("recovered_{seed}"))
            .expect("stage post");
        let post_seq = reopened
            .commit_batch(&post)
            .expect("post-fault reopen commit succeeds");
        assert!(post_seq > seq_before);
    }
}
