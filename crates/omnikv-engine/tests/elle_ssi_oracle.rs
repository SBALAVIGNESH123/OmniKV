//! Elle-Style Adya Direct Serialization Graph (DSG) Oracle & Strict-SSI Suite
//!
//! Independently verifies `OmniKV`'s transaction isolation using Adya's DSG
//! (`ww`, `wr`, `rw`, predicate-`rw`) plus real-time (`rt`) edges and Tarjan
//! SCC / cycle witness detection (Kingsbury & Alvaro, VLDB 2020 "Elle").
//!
//! Proves:
//! - Zero `G0` (dirty write), `G1a` (aborted read), `G1b` (intermediate read),
//!   `G1c` (circular info flow), `P4` (lost update), `G2-item` (2-, 3-, and
//!   4-cycle write skew — issue #132), `G2` (predicate & inclusive-endpoint
//!   phantoms), and Fekete's Read-Only Anomaly (with zero RO aborts).
//! - Full isolation across savepoint rollbacks, plain `commit_batch` writes,
//!   and 2PC prepared/committed transactions.
//! - Strict Serializability (`DSG ∪ RT` acyclic) under multi-threaded random
//!   Elle list-append and rw-register + range-scan workloads.

use omni_engine::dist_txn::{DistWrite, TwoPhaseParticipant, Vote};
use omni_engine::transaction::{TransactionManager, TxnState};
use omni_engine::{OmniKV, WriteBatch};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

fn create_test_db() -> (Arc<OmniKV>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let manifest = dir.path().join("manifest.json");
    let wal = dir.path().join("wal.bin");
    let db = OmniKV::open(
        manifest.to_str().expect("manifest path"),
        wal.to_str().expect("wal path"),
    )
    .expect("open db");
    (db, dir)
}

// ═══════════════════════════════════════════════════════════════════════════
// Adya DSG & Tarjan SCC / Cycle Witness Engine
// ═══════════════════════════════════════════════════════════════════════════

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum EdgeKind {
    Ww,
    Wr,
    Rw,
    PredRw,
    Rt,
}

#[derive(Debug, Clone)]
struct DsgGraph {
    nodes: BTreeSet<u64>,
    adj: BTreeMap<u64, Vec<(u64, EdgeKind, String)>>,
}

impl DsgGraph {
    const fn new() -> Self {
        Self {
            nodes: BTreeSet::new(),
            adj: BTreeMap::new(),
        }
    }

    fn add_node(&mut self, id: u64) {
        self.nodes.insert(id);
    }

    fn add_edge(&mut self, from: u64, to: u64, kind: EdgeKind, detail: String) {
        if from == to {
            return;
        }
        self.nodes.insert(from);
        self.nodes.insert(to);
        self.adj.entry(from).or_default().push((to, kind, detail));
    }

    /// Finds any directed cycle using Tarjan's SCC algorithm and extracts a
    /// concrete witness path `u -> v -> ... -> u` for diagnostics.
    fn find_cycle(&self) -> Option<Vec<(u64, EdgeKind, u64, String)>> {
        struct TarjanState {
            index: usize,
            indices: HashMap<u64, usize>,
            lowlink: HashMap<u64, usize>,
            stack: Vec<u64>,
            on_stack: HashSet<u64>,
            sccs: Vec<Vec<u64>>,
        }

        fn strongconnect(v: u64, graph: &DsgGraph, st: &mut TarjanState) {
            let idx = st.index;
            st.index += 1;
            st.indices.insert(v, idx);
            st.lowlink.insert(v, idx);
            st.stack.push(v);
            st.on_stack.insert(v);

            if let Some(neighbors) = graph.adj.get(&v) {
                for &(w, _, _) in neighbors {
                    if !st.indices.contains_key(&w) {
                        strongconnect(w, graph, st);
                        let lw = st.lowlink[&w];
                        let lv = st.lowlink[&v];
                        st.lowlink.insert(v, lv.min(lw));
                    } else if st.on_stack.contains(&w) {
                        let iw = st.indices[&w];
                        let lv = st.lowlink[&v];
                        st.lowlink.insert(v, lv.min(iw));
                    }
                }
            }

            if st.lowlink[&v] == st.indices[&v] {
                let mut scc = Vec::new();
                while let Some(w) = st.stack.pop() {
                    st.on_stack.remove(&w);
                    scc.push(w);
                    if w == v {
                        break;
                    }
                }
                if scc.len() > 1 {
                    st.sccs.push(scc);
                }
            }
        }

        let mut st = TarjanState {
            index: 0,
            indices: HashMap::new(),
            lowlink: HashMap::new(),
            stack: Vec::new(),
            on_stack: HashSet::new(),
            sccs: Vec::new(),
        };
        for &node in &self.nodes {
            if !st.indices.contains_key(&node) {
                strongconnect(node, self, &mut st);
            }
        }
        let scc = st.sccs.first()?;
        let scc_set: HashSet<u64> = scc.iter().copied().collect();
        let start = scc[0];
        let mut queue = std::collections::VecDeque::new();
        let mut parent: HashMap<u64, (u64, EdgeKind, String)> = HashMap::new();
        queue.push_back(start);

        while let Some(u) = queue.pop_front() {
            if let Some(edges) = self.adj.get(&u) {
                for (v, kind, detail) in edges {
                    if !scc_set.contains(v) {
                        continue;
                    }
                    if *v == start {
                        let mut cycle = vec![(u, *kind, *v, detail.clone())];
                        let mut cur = u;
                        while cur != start {
                            let (p, pk, pd) = &parent[&cur];
                            cycle.push((*p, *pk, cur, pd.clone()));
                            cur = *p;
                        }
                        cycle.reverse();
                        return Some(cycle);
                    }
                    if let std::collections::hash_map::Entry::Vacant(e) = parent.entry(*v) {
                        e.insert((u, *kind, detail.clone()));
                        queue.push_back(*v);
                    }
                }
            }
        }
        None
    }
}

type ObservedScan = (String, String, Vec<(String, Vec<u64>)>);

#[derive(Debug, Clone)]
struct ObservedAppendTxn {
    id: u64,
    start_tick: u64,
    end_tick: u64,
    reads: Vec<(String, Vec<u64>)>,
    scans: Vec<ObservedScan>,
    appends: Vec<(String, u64)>,
}

fn parse_list(val: Option<&str>) -> Vec<u64> {
    match val {
        None | Some("") => Vec::new(),
        Some(s) => s
            .split(',')
            .map(|tok| tok.parse::<u64>().expect("valid list element"))
            .collect(),
    }
}

fn encode_list(items: &[u64]) -> String {
    items
        .iter()
        .map(u64::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

/// Checks an Elle list-append history for `G1a`, `G1b`, lost updates,
/// version-prefix consistency, `DSG` cycles, and `DSG ∪ RT` (Strict
/// Serializability) cycles.
fn verify_elle_list_append_history(
    txns: &[ObservedAppendTxn],
    final_lists: &BTreeMap<String, Vec<u64>>,
) {
    let mut writer_of: HashMap<(String, u64), u64> = HashMap::new();
    let mut expected_elems: BTreeMap<String, HashSet<u64>> = BTreeMap::new();
    for t in txns {
        for (k, elem) in &t.appends {
            assert!(
                writer_of.insert((k.clone(), *elem), t.id).is_none(),
                "duplicate unique append element {elem} on {k}"
            );
            expected_elems.entry(k.clone()).or_default().insert(*elem);
        }
    }

    let all_keys: BTreeSet<&String> = final_lists.keys().chain(expected_elems.keys()).collect();
    for key in all_keys {
        let final_list = final_lists.get(key).cloned().unwrap_or_default();
        let final_set: HashSet<u64> = final_list.iter().copied().collect();
        let expected = expected_elems.get(key).cloned().unwrap_or_default();
        assert_eq!(
            final_list.len(),
            final_set.len(),
            "duplicate element in final list for {key}: {final_list:?}"
        );
        assert_eq!(
            final_set, expected,
            "lost or phantom/aborted append in final list for {key}: final={final_list:?}"
        );
    }

    let mut dsg = build_list_append_dsg(txns, final_lists, &writer_of);
    if let Some(cycle) = dsg.find_cycle() {
        panic!("SERIALIZABILITY VIOLATION (DSG cycle detected): {cycle:?}");
    }

    for a in txns {
        for b in txns {
            if a.end_tick < b.start_tick {
                dsg.add_edge(a.id, b.id, EdgeKind::Rt, "rt".into());
            }
        }
    }
    if let Some(cycle) = dsg.find_cycle() {
        panic!("STRICT SERIALIZABILITY VIOLATION (DSG ∪ RT cycle): {cycle:?}");
    }
}

fn build_list_append_dsg(
    txns: &[ObservedAppendTxn],
    final_lists: &BTreeMap<String, Vec<u64>>,
    writer_of: &HashMap<(String, u64), u64>,
) -> DsgGraph {
    let mut dsg = DsgGraph::new();
    for t in txns {
        dsg.add_node(t.id);
    }
    for (k, list) in final_lists {
        for pair in list.windows(2) {
            let u = writer_of[&(k.clone(), pair[0])];
            let v = writer_of[&(k.clone(), pair[1])];
            dsg.add_edge(
                u,
                v,
                EdgeKind::Ww,
                format!("{k}: {} -> {}", pair[0], pair[1]),
            );
        }
    }
    for t in txns {
        add_txn_read_and_scan_edges(&mut dsg, t, final_lists, writer_of);
    }
    dsg
}

fn add_txn_read_and_scan_edges(
    dsg: &mut DsgGraph,
    t: &ObservedAppendTxn,
    final_lists: &BTreeMap<String, Vec<u64>>,
    writer_of: &HashMap<(String, u64), u64>,
) {
    for (k, observed) in &t.reads {
        let final_list = final_lists.get(k).map_or(&[][..], Vec::as_slice);
        assert!(
            observed.len() <= final_list.len() && final_list[..observed.len()] == observed[..],
            "G1a/G1b/prefix violation on {k} in txn {}: observed={observed:?}, final={final_list:?}",
            t.id
        );
        if let Some(&last_elem) = observed.last() {
            dsg.add_edge(
                writer_of[&(k.clone(), last_elem)],
                t.id,
                EdgeKind::Wr,
                format!("{k}: saw {last_elem}"),
            );
        }
        if let Some(&next_elem) = final_list.get(observed.len()) {
            dsg.add_edge(
                t.id,
                writer_of[&(k.clone(), next_elem)],
                EdgeKind::Rw,
                format!("{k}: missed {next_elem}"),
            );
        }
    }
    for (start, end, rows) in &t.scans {
        let mut observed_map: BTreeMap<&str, &[u64]> = BTreeMap::new();
        for (k, v) in rows {
            assert!(
                k.as_str() >= start.as_str() && k.as_str() <= end.as_str(),
                "scan [{start},{end}] in txn {} returned out-of-range key {k}",
                t.id
            );
            assert!(
                final_lists.contains_key(k),
                "scan [{start},{end}] in txn {} returned unexpected foreign/aborted key {k}: {v:?}",
                t.id
            );
            assert!(
                !v.is_empty(),
                "scan [{start},{end}] in txn {} returned empty list for key {k}",
                t.id
            );
            assert!(
                observed_map.insert(k.as_str(), v.as_slice()).is_none(),
                "scan [{start},{end}] in txn {} returned duplicate key {k}",
                t.id
            );
        }
        for (k, final_list) in final_lists {
            if k.as_str() < start.as_str() || k.as_str() > end.as_str() {
                continue;
            }
            let observed = observed_map.get(k.as_str()).copied().unwrap_or(&[]);
            assert!(
                observed.len() <= final_list.len() && final_list[..observed.len()] == observed[..],
                "scan prefix violation on {k} in txn {}: observed={observed:?}, final={final_list:?}",
                t.id
            );
            if let Some(&last_elem) = observed.last() {
                dsg.add_edge(
                    writer_of[&(k.clone(), last_elem)],
                    t.id,
                    EdgeKind::Wr,
                    format!("scan {k}: {last_elem}"),
                );
            }
            if let Some(&next_elem) = final_list.get(observed.len()) {
                dsg.add_edge(
                    t.id,
                    writer_of[&(k.clone(), next_elem)],
                    EdgeKind::PredRw,
                    format!("scan [{start},{end}] missed {k}:{next_elem}"),
                );
            }
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// Self-Test: Prove the Elle DSG Oracle Catches Injected Cycles (Non-Vacuous!)
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn dsg_oracle_catches_injected_g0_g1c_g2_item_3cycle_and_fekete() {
    // 2-cycle write skew (G2-item): T1 -rw-> T2 -rw-> T1
    let mut g2 = DsgGraph::new();
    g2.add_edge(1, 2, EdgeKind::Rw, "x".into());
    g2.add_edge(2, 1, EdgeKind::Rw, "y".into());
    assert!(g2.find_cycle().is_some(), "must detect 2-cycle G2-item");

    // 3-cycle ring (issue #132): T1 -rw-> T2 -rw-> T3 -rw-> T1
    let mut g3 = DsgGraph::new();
    g3.add_edge(1, 2, EdgeKind::Rw, "a".into());
    g3.add_edge(2, 3, EdgeKind::Rw, "b".into());
    g3.add_edge(3, 1, EdgeKind::Rw, "c".into());
    let c3 = g3.find_cycle().expect("must detect 3-cycle");
    assert_eq!(c3.len(), 3);

    // Fekete Read-Only Anomaly: T1 -wr-> T_ro -rw-> T2 -rw-> T1
    let mut fekete = DsgGraph::new();
    fekete.add_edge(1, 3, EdgeKind::Wr, "x".into());
    fekete.add_edge(3, 2, EdgeKind::Rw, "y".into());
    fekete.add_edge(2, 1, EdgeKind::Rw, "x".into());
    assert!(fekete.find_cycle().is_some(), "must detect Fekete cycle");

    // Acyclic strict order must report None.
    let mut dag = DsgGraph::new();
    dag.add_edge(1, 2, EdgeKind::Ww, "x".into());
    dag.add_edge(2, 3, EdgeKind::Wr, "x".into());
    dag.add_edge(1, 3, EdgeKind::Rw, "y".into());
    assert!(dag.find_cycle().is_none(), "DAG must not report a cycle");
}

// ═══════════════════════════════════════════════════════════════════════════
// Deterministic Anomaly Tests (Issue #132, Fekete, Savepoints, Scans, Plain, 2PC)
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn elle_prevents_3txn_and_4txn_write_skew_rings_issue_132() {
    for ring_size in [3usize, 4usize] {
        // Test every cyclic commit starting offset (0..ring_size) in both forward
        // and reverse commit orders. No pair in the ring forms a 2-cycle (every
        // pair has at most one directed rw-edge). In reverse order
        // `T_{n-1} -> ... -> T_1 -> T_0`, the first `n - 1` transactions have
        // zero outgoing rw-edges to earlier committers and ALL commit; ONLY the
        // cycle-closing transaction `T_0` must abort with `SSI CONFLICT (RW)`.
        for reverse_order in [false, true] {
            for start_offset in 0..ring_size {
                let (db, _dir) = create_test_db();
                let tm = TransactionManager::new(db.clone());

                let mut seed = WriteBatch::new();
                for i in 0..ring_size {
                    seed.set(&format!("ring:{i}"), "0".into()).expect("seed");
                }
                db.commit_batch(&seed).expect("commit seed");

                let mut txns = Vec::new();
                for i in 0..ring_size {
                    let mut t = tm.begin();
                    assert_eq!(
                        tm.get(&mut t, &format!("ring:{i}"))
                            .expect("read")
                            .as_deref(),
                        Some("0")
                    );
                    tm.set(&mut t, &format!("ring:{}", (i + 1) % ring_size), "1".into())
                        .expect("write");
                    txns.push(t);
                }

                let mut committed_indices = Vec::new();
                let mut ssi_conflicts = 0usize;
                for step in 0..ring_size {
                    let idx = if reverse_order {
                        (start_offset + ring_size - step) % ring_size
                    } else {
                        (start_offset + step) % ring_size
                    };
                    match tm.commit(&mut txns[idx]) {
                        Ok(_) => committed_indices.push(idx),
                        Err(err) => {
                            assert!(
                                err.to_string().contains("SSI CONFLICT (RW)"),
                                "expected SSI CONFLICT (RW) breaking ring cycle, got: {err}"
                            );
                            ssi_conflicts += 1;
                        }
                    }
                }
                assert!(
                    committed_indices.len() < ring_size && ssi_conflicts >= 1,
                    "ISSUE #132 VIOLATION: ring_size={ring_size} reverse={reverse_order} offset={start_offset} committed={committed_indices:?}"
                );
                if reverse_order {
                    assert_eq!(
                        committed_indices.len(),
                        ring_size - 1,
                        "in reverse order, the first n-1 non-conflicting txns must all commit and only the closing txn must abort"
                    );
                    assert_eq!(ssi_conflicts, 1);
                }

                // Verify the committed subset's DSG is acyclic, whereas adding the
                // aborted txn(s) would complete an exact `ring_size`-cycle.
                let mut dsg_committed = DsgGraph::new();
                let committed_set: HashSet<usize> = committed_indices.iter().copied().collect();
                for &i in &committed_indices {
                    dsg_committed.add_node(i as u64);
                    let next = (i + 1) % ring_size;
                    if committed_set.contains(&next) {
                        dsg_committed.add_edge(
                            next as u64,
                            i as u64,
                            EdgeKind::Rw,
                            format!("ring:{next}"),
                        );
                    }
                }
                assert!(
                    dsg_committed.find_cycle().is_none(),
                    "committed ring subset must have zero DSG cycles"
                );
            }
        }
    }
}

#[test]
fn elle_prevents_fekete_read_only_anomaly_both_orderings_with_zero_ro_aborts() {
    for ro_commits_before_t2 in [true, false] {
        let (db, _dir) = create_test_db();
        let tm = TransactionManager::new(db.clone());

        let mut seed = WriteBatch::new();
        seed.set("fx", "0".into()).expect("seed fx");
        seed.set("fy", "0".into()).expect("seed fy");
        db.commit_batch(&seed).expect("commit seed");

        let mut t2 = tm.begin();
        assert_eq!(tm.get(&mut t2, "fx").expect("t2 fx").as_deref(), Some("0"));
        assert_eq!(tm.get(&mut t2, "fy").expect("t2 fy").as_deref(), Some("0"));
        tm.set(&mut t2, "fy", "20".into()).expect("t2 write fy");

        let mut t1 = tm.begin();
        assert_eq!(tm.get(&mut t1, "fx").expect("t1 fx").as_deref(), Some("0"));
        tm.set(&mut t1, "fx", "-11".into()).expect("t1 write fx");
        tm.commit(&mut t1).expect("t1 commits");

        let mut t_ro = tm.begin();
        assert_eq!(
            tm.get(&mut t_ro, "fx").expect("ro fx").as_deref(),
            Some("-11")
        );
        assert_eq!(
            tm.get(&mut t_ro, "fy").expect("ro fy").as_deref(),
            Some("0")
        );

        if ro_commits_before_t2 {
            tm.commit(&mut t_ro)
                .expect("read-only transaction must never abort");
            let err = tm
                .commit(&mut t2)
                .expect_err("T2 must abort to prevent Fekete cycle");
            assert!(err.to_string().contains("SSI CONFLICT"));
        } else {
            let err = tm
                .commit(&mut t2)
                .expect_err("T2 must abort before RO commits");
            assert!(err.to_string().contains("SSI CONFLICT"));
            tm.commit(&mut t_ro)
                .expect("read-only transaction must never abort");
        }
    }
}

#[test]
fn elle_prevents_inclusive_end_key_phantom_g2_via_tm_scan() {
    let (db, _dir) = create_test_db();
    let tm = TransactionManager::new(db.clone());

    let mut seed = WriteBatch::new();
    seed.set("item:01", "a".into()).expect("seed");
    db.commit_batch(&seed).expect("commit seed");

    // T1 scans inclusive [item:01, item:05] (seeing no item:05) and checks RYOW on exact end key.
    let mut t1 = tm.begin();
    let rows1 = tm.scan(&mut t1, "item:01", "item:05").expect("t1 scan");
    assert_eq!(rows1, vec![("item:01".into(), "a".into())]);
    tm.set(&mut t1, "other:1", "t1".into()).expect("t1 write");

    // T2 writes the EXACT inclusive end_key "item:05" and commits first.
    let mut t2 = tm.begin();
    tm.set(&mut t2, "item:05", "phantom".into())
        .expect("t2 write exact end_key");
    tm.commit(&mut t2).expect("t2 commits");

    // T1 MUST abort on inclusive end_key phantom!
    let err = tm
        .commit(&mut t1)
        .expect_err("write to exact inclusive end_key must trigger SSI range conflict");
    assert!(
        err.to_string().contains("SSI CONFLICT (RANGE)"),
        "expected RANGE conflict, got: {err}"
    );

    // Also verify RYOW overlay includes exact end_key inside TransactionManager::scan.
    let mut t3 = tm.begin();
    tm.set(&mut t3, "item:05", "ryow_end".into())
        .expect("t3 stage end_key");
    let rows3 = tm.scan(&mut t3, "item:01", "item:05").expect("t3 scan");
    assert!(
        rows3.contains(&("item:05".into(), "ryow_end".into())),
        "tm.scan must overlay staged write at exact inclusive end_key: {rows3:?}"
    );
    tm.commit(&mut t3).expect("t3 commits");
}

#[test]
fn elle_prevents_savepoint_rollback_write_skew_and_phantom() {
    let (db, _dir) = create_test_db();
    let tm = TransactionManager::new(db.clone());

    let mut seed = WriteBatch::new();
    seed.set("sp:x", "0".into()).expect("seed x");
    seed.set("sp:y", "0".into()).expect("seed y");
    db.commit_batch(&seed).expect("commit seed");

    // T1 creates savepoint, reads sp:x and scans [sp:a, sp:z], then rolls back savepoint.
    // Its read dependencies MUST survive ROLLBACK TO SAVEPOINT!
    let mut t1 = tm.begin();
    tm.savepoint(&mut t1, "s1").expect("savepoint");
    assert_eq!(
        tm.get(&mut t1, "sp:x").expect("read x").as_deref(),
        Some("0")
    );
    let _ = tm.scan(&mut t1, "sp:a", "sp:m").expect("scan range");
    tm.set(&mut t1, "sp:discarded", "no".into())
        .expect("temp write");
    tm.rollback_to_savepoint(&mut t1, "s1")
        .expect("rollback sp");
    assert!(!t1.write_set.contains_key("sp:discarded"));
    tm.set(&mut t1, "sp:y", "1".into()).expect("t1 write y");

    // T2 reads sp:y, writes sp:x, and commits.
    let mut t2 = tm.begin();
    assert_eq!(
        tm.get(&mut t2, "sp:y").expect("read y").as_deref(),
        Some("0")
    );
    tm.set(&mut t2, "sp:x", "1".into()).expect("t2 write x");
    tm.commit(&mut t2).expect("t2 commits");

    // T1 MUST abort because sp:x was read before rollback_to_savepoint.
    let err = tm
        .commit(&mut t1)
        .expect_err("savepoint rollback must not erase SSI read_set");
    assert!(
        err.to_string().contains("SSI CONFLICT"),
        "expected SSI CONFLICT, got: {err}"
    );

    // Same check for read_ranges surviving savepoint rollback.
    let mut t3 = tm.begin();
    tm.savepoint(&mut t3, "s2").expect("savepoint s2");
    let _ = tm.scan(&mut t3, "sp:p", "sp:r").expect("scan p..=r");
    tm.rollback_to_savepoint(&mut t3, "s2")
        .expect("rollback s2");
    tm.set(&mut t3, "sp:out", "1".into()).expect("t3 write");

    let mut t4 = tm.begin();
    tm.set(&mut t4, "sp:q", "phantom".into()).expect("t4 write");
    tm.commit(&mut t4).expect("t4 commits");

    let err2 = tm
        .commit(&mut t3)
        .expect_err("savepoint rollback must not erase SSI read_ranges");
    assert!(
        err2.to_string().contains("SSI CONFLICT (RANGE)"),
        "expected RANGE conflict, got: {err2}"
    );
}

#[test]
fn elle_savepoint_repeated_rollback_retains_target_and_preserves_ssi_reads() {
    let (db, _dir) = create_test_db();
    let tm = TransactionManager::new(db.clone());

    let mut seed = WriteBatch::new();
    seed.set("rsp:r1", "0".into()).expect("seed r1");
    seed.set("rsp:r2", "0".into()).expect("seed r2");
    db.commit_batch(&seed).expect("commit seed");

    // 1. Repeated ROLLBACK TO SAVEPOINT s1 succeeds, discards nested s2, rolls
    //    back writes made after each rollback, and preserves pre-s1 writes.
    let mut t1 = tm.begin();
    tm.set(&mut t1, "rsp:base", "keep".into())
        .expect("set base");
    tm.savepoint(&mut t1, "s1").expect("create s1");
    assert_eq!(
        tm.get(&mut t1, "rsp:r1").expect("read r1").as_deref(),
        Some("0")
    );
    tm.set(&mut t1, "rsp:wave1", "drop1".into())
        .expect("set wave1");
    tm.savepoint(&mut t1, "s2").expect("create nested s2");
    tm.set(&mut t1, "rsp:wave1b", "drop1b".into())
        .expect("set wave1b");

    tm.rollback_to_savepoint(&mut t1, "s1")
        .expect("first rollback to s1");
    assert!(
        tm.rollback_to_savepoint(&mut t1, "s2").is_err(),
        "nested savepoint s2 created after s1 must be discarded"
    );
    assert_eq!(tm.get(&mut t1, "rsp:wave1").expect("wave1 undone"), None);
    assert_eq!(
        tm.get(&mut t1, "rsp:base").expect("base intact").as_deref(),
        Some("keep")
    );

    assert_eq!(
        tm.get(&mut t1, "rsp:r2").expect("read r2").as_deref(),
        Some("0")
    );
    tm.set(&mut t1, "rsp:wave2", "drop2".into())
        .expect("set wave2");

    tm.rollback_to_savepoint(&mut t1, "s1")
        .expect("second rollback to retained savepoint s1 must succeed");
    assert_eq!(tm.get(&mut t1, "rsp:wave2").expect("wave2 undone"), None);
    tm.set(&mut t1, "rsp:final", "ok".into())
        .expect("set final");
    tm.commit(&mut t1)
        .expect("uncontended repeated-savepoint txn commits");

    let seq = db.get_seq();
    assert_eq!(
        db.find("rsp:base", seq).expect("find base").as_deref(),
        Some("keep")
    );
    assert_eq!(
        db.find("rsp:final", seq).expect("find final").as_deref(),
        Some("ok")
    );
    assert_eq!(db.find("rsp:wave1", seq).expect("find wave1"), None);
    assert_eq!(db.find("rsp:wave1b", seq).expect("find wave1b"), None);
    assert_eq!(db.find("rsp:wave2", seq).expect("find wave2"), None);

    // 2. Both reads before the 1st rollback (rsp:r1) and reads between the 1st
    //    and 2nd rollbacks (rsp:r2) remain SSI-tracked after repeated rollbacks.
    for (contended_key, out_key) in [("rsp:r1", "rsp:out1"), ("rsp:r2", "rsp:out2")] {
        let mut reader = tm.begin();
        tm.savepoint(&mut reader, "s1").expect("sp s1");
        let _ = tm.get(&mut reader, "rsp:r1").expect("read r1");
        tm.rollback_to_savepoint(&mut reader, "s1").expect("rb1");
        let _ = tm.get(&mut reader, "rsp:r2").expect("read r2");
        tm.rollback_to_savepoint(&mut reader, "s1").expect("rb2");
        tm.set(&mut reader, out_key, "1".into()).expect("set out");

        let mut writer = tm.begin();
        tm.set(&mut writer, contended_key, "bumped".into())
            .expect("bump");
        tm.commit(&mut writer).expect("writer commits");

        let err = tm
            .commit(&mut reader)
            .expect_err("SSI read must survive repeated ROLLBACK TO SAVEPOINT");
        assert!(
            err.to_string().contains("SSI CONFLICT"),
            "expected SSI CONFLICT for {contended_key}, got: {err}"
        );
    }
}

#[test]
fn elle_release_savepoint_discards_nested_savepoints_and_preserves_writes() {
    let (db, _dir) = create_test_db();
    let tm = TransactionManager::new(db.clone());

    // RELEASE SAVEPOINT s1 removes s1 AND all nested savepoints created
    // after s1 (SQL:2003 / PostgreSQL), while preserving staged writes.
    let mut t_rel = tm.begin();
    tm.set(&mut t_rel, "rsp:rel", "v0".into()).expect("set v0");
    tm.savepoint(&mut t_rel, "s1").expect("sp s1");
    tm.set(&mut t_rel, "rsp:rel", "v1".into()).expect("set v1");
    tm.savepoint(&mut t_rel, "s2").expect("sp s2");
    tm.set(&mut t_rel, "rsp:rel", "v2".into()).expect("set v2");
    tm.release_savepoint(&mut t_rel, "s1").expect("release s1");
    assert!(
        tm.rollback_to_savepoint(&mut t_rel, "s1").is_err(),
        "released savepoint s1 must no longer exist"
    );
    assert!(
        tm.rollback_to_savepoint(&mut t_rel, "s2").is_err(),
        "nested savepoint s2 created after released s1 must also be discarded"
    );
    tm.commit(&mut t_rel)
        .expect("released savepoint txn commits");
    assert_eq!(
        db.find("rsp:rel", db.get_seq())
            .expect("find rel")
            .as_deref(),
        Some("v2")
    );
}

#[test]
fn elle_prevents_mixed_ssi_and_plain_commit_batch_lost_update_and_write_skew() {
    let (db, _dir) = create_test_db();
    let tm = TransactionManager::new(db.clone());

    let mut seed = WriteBatch::new();
    seed.set("mix:x", "10".into()).expect("seed x");
    seed.set("mix:y", "10".into()).expect("seed y");
    db.commit_batch(&seed).expect("commit seed");

    // Case 1: Lost Update (WW) against plain commit_batch
    let mut txn_lost_update = tm.begin();
    assert_eq!(
        tm.get(&mut txn_lost_update, "mix:x")
            .expect("read")
            .as_deref(),
        Some("10")
    );
    tm.set(&mut txn_lost_update, "mix:x", "11".into())
        .expect("write");

    let mut plain1 = WriteBatch::new();
    plain1.set("mix:x", "20".into()).expect("plain x");
    db.commit_batch(&plain1).expect("commit plain1");

    let lost_update_err = tm
        .commit(&mut txn_lost_update)
        .expect_err("SSI txn must abort on WW conflict with plain commit_batch");
    assert!(
        lost_update_err.to_string().contains("SSI CONFLICT (WW)"),
        "got: {lost_update_err}"
    );

    // Case 2: Write Skew (RW) against plain commit_batch
    let mut txn_write_skew = tm.begin();
    assert_eq!(
        tm.get(&mut txn_write_skew, "mix:x")
            .expect("read")
            .as_deref(),
        Some("20")
    );
    tm.set(&mut txn_write_skew, "mix:y", "99".into())
        .expect("write y");

    let mut plain2 = WriteBatch::new();
    plain2.set("mix:x", "30".into()).expect("plain x2");
    db.commit_batch(&plain2).expect("commit plain2");

    let write_skew_err = tm
        .commit(&mut txn_write_skew)
        .expect_err("SSI txn must abort on RW conflict with plain commit_batch");
    assert!(
        write_skew_err.to_string().contains("SSI CONFLICT (RW)"),
        "got: {write_skew_err}"
    );

    // Case 3: Range Phantom against plain commit_batch
    let mut t_range = tm.begin();
    let _ = tm.scan(&mut t_range, "mix:a", "mix:m").expect("scan");
    tm.set(&mut t_range, "mix:z", "1".into()).expect("write z");

    let mut plain3 = WriteBatch::new();
    plain3.set("mix:m", "phantom".into()).expect("plain m");
    db.commit_batch(&plain3).expect("commit plain3");

    let err_range = tm
        .commit(&mut t_range)
        .expect_err("SSI txn must abort on RANGE conflict with plain commit_batch");
    assert!(
        err_range.to_string().contains("SSI CONFLICT (RANGE)"),
        "got: {err_range}"
    );
}

#[test]
fn elle_prevents_2pc_and_local_ssi_write_skew_in_all_three_interleavings() {
    let (db, _dir) = create_test_db();
    let tm = TransactionManager::new(db.clone());
    let participant = TwoPhaseParticipant::new(1, db.clone());

    let mut seed = WriteBatch::new();
    seed.set("d:x", "0".into()).expect("seed x");
    seed.set("d:y", "0".into()).expect("seed y");
    db.commit_batch(&seed).expect("commit seed");

    // Interleaving 1: 2PC PREPARED on d:x must block local SSI that READS d:x (and writes d:y).
    let mut t_read_prepared = tm.begin();
    assert_eq!(
        tm.get(&mut t_read_prepared, "d:x")
            .expect("read")
            .as_deref(),
        Some("0")
    );
    tm.set(&mut t_read_prepared, "d:y", "from_ssi".into())
        .expect("write y");

    let mut t_range_prepared = tm.begin();
    let _ = tm.scan(&mut t_range_prepared, "d:a", "d:x").expect("scan");
    tm.set(&mut t_range_prepared, "d:z", "from_ssi".into())
        .expect("write z");

    let tid1 = (1, 1);
    let w1 = vec![DistWrite {
        node_id: 1,
        key: "d:x".into(),
        value: Some("from_2pc".into()),
        ttl: 0,
    }];
    assert_eq!(participant.prepare(tid1, &w1).vote, Vote::Commit);

    let err1 = tm
        .commit(&mut t_read_prepared)
        .expect_err("local SSI reading 2PC-prepared key must abort");
    assert!(
        err1.to_string().contains("SSI CONFLICT (2PC)"),
        "got: {err1}"
    );

    let err1_range = tm
        .commit(&mut t_range_prepared)
        .expect_err("local SSI range covering 2PC-prepared key must abort");
    assert!(
        err1_range.to_string().contains("SSI CONFLICT (2PC)"),
        "got: {err1_range}"
    );
    participant.commit(tid1).expect("commit tid1");

    // Interleaving 2: Local SSI commits (reading d:y, writing d:x) BEFORE 2PC prepares at stale snapshot.
    let stale_2pc_snap = db.get_seq().saturating_sub(1);
    let mut t_local = tm.begin();
    assert_eq!(
        tm.get(&mut t_local, "d:y").expect("read y").as_deref(),
        Some("0")
    );
    tm.set(&mut t_local, "d:x", "local_wins".into())
        .expect("write x");
    tm.commit(&mut t_local).expect("local commits");

    let tid2 = (1, 2);
    let w2 = vec![DistWrite {
        node_id: 1,
        key: "d:y".into(),
        value: Some("2pc_skew".into()),
        ttl: 0,
    }];
    let prep2 = participant.prepare_with_snapshot(tid2, &w2, stale_2pc_snap);
    match prep2.vote {
        Vote::Abort(reason) => assert!(
            reason.contains("SSI CONFLICT (RW)"),
            "expected RW conflict on stale 2PC prepare, got: {reason}"
        ),
        Vote::Commit => panic!("2PC prepare must abort when concurrent committed SSI txn read d:y"),
    }
}

#[test]
fn elle_dropped_transaction_releases_snapshot_and_timeouts_report_only_expired() {
    let (db, _dir) = create_test_db();
    let tm = TransactionManager::with_timeout(db.clone(), Duration::from_millis(750));

    let mut seed = WriteBatch::new();
    seed.set("life:k", "0".into()).expect("seed");
    db.commit_batch(&seed).expect("commit seed");

    {
        let leaked = tm.begin();
        assert_eq!(tm.active_count(), 1);
        assert!(
            tm.check_timeouts().is_empty(),
            "fresh transaction must not be reported as timed out"
        );
        assert_eq!(leaked.state, TxnState::Active);
        // Drop without commit() or abort()!
    }
    assert_eq!(
        tm.active_count(),
        0,
        "dropping an active Transaction must remove it from active_txns"
    );

    // Committing new txns must now advance min_active_snapshot cleanly (no pinned leak).
    let mut t_after = tm.begin();
    tm.set(&mut t_after, "life:k", "1".into()).expect("write");
    let commit_seq = tm.commit(&mut t_after).expect("commit");
    assert_eq!(
        db.min_active_snapshot(),
        commit_seq,
        "min_active_snapshot must not stay pinned by dropped Transaction"
    );

    // Verify check_timeouts returns ONLY genuinely expired txns, and that
    // get()/scan() timeout aborts increment BOTH txns_timed_out and txns_aborted.
    let mut old_txn = tm.begin();
    let mut old_scan_txn = tm.begin();
    thread::sleep(Duration::from_millis(820));
    let fresh_txn = tm.begin();
    let timed_out = tm.check_timeouts();
    assert!(
        timed_out.contains(&old_txn.id) && timed_out.contains(&old_scan_txn.id),
        "expired txns must be reported in check_timeouts: {timed_out:?}"
    );
    assert!(
        !timed_out.contains(&fresh_txn.id),
        "fresh txn {} must NOT be reported in check_timeouts: {timed_out:?}",
        fresh_txn.id
    );
    assert!(tm.get(&mut old_txn, "life:k").is_err());
    assert!(tm.scan(&mut old_scan_txn, "a", "z").is_err());
    let snap = tm.metrics.snapshot();
    assert_eq!(snap.get("txns_timed_out").copied(), Some(2));
    assert_eq!(snap.get("txns_aborted").copied(), Some(2));
}

// ═══════════════════════════════════════════════════════════════════════════
// Randomized Multi-Threaded Jepsen Elle Workloads (0 DSG + RT Cycles)
// ═══════════════════════════════════════════════════════════════════════════

struct Lcg(u64);
impl Lcg {
    const fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 16
    }
    fn range(&mut self, upper: usize) -> usize {
        usize::try_from(self.next() % (upper as u64)).expect("remainder fits usize")
    }
}

#[allow(clippy::too_many_arguments)]
fn run_elle_append_worker(
    worker: u64,
    db: &Arc<OmniKV>,
    tm: &Arc<TransactionManager>,
    tick: &Arc<std::sync::atomic::AtomicU64>,
    next_elem: &Arc<std::sync::atomic::AtomicU64>,
    next_log_id: &Arc<std::sync::atomic::AtomicU64>,
    history: &Arc<Mutex<Vec<ObservedAppendTxn>>>,
    keys: &[String],
) {
    let mut rng = Lcg(0x000A_11CE_0000 ^ worker.wrapping_mul(0x9E37_79B9));
    for step in 0..45u64 {
        let start_tick = tick.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let mut txn = tm.begin();
        let mut reads = Vec::new();
        let mut scans = Vec::new();
        let mut appends = Vec::new();
        let mut written_keys = HashSet::new();

        let is_ro = step.is_multiple_of(5);
        let do_savepoint = !is_ro && step.is_multiple_of(7);
        if do_savepoint {
            tm.savepoint(&mut txn, "sp").expect("sp");
        }
        let ops = 2 + rng.range(3);
        for op_idx in 0..ops {
            let choice = rng.range(10);
            if choice < 2 {
                let a = rng.range(keys.len());
                let b = rng.range(keys.len());
                let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
                let raw = tm.scan(&mut txn, &keys[lo], &keys[hi]).expect("scan");
                if written_keys.is_empty() {
                    let parsed = raw
                        .into_iter()
                        .map(|(k, v)| (k, parse_list(Some(v.as_str()))))
                        .collect();
                    scans.push((keys[lo].clone(), keys[hi].clone(), parsed));
                }
            } else if is_ro || choice < 5 {
                let k = &keys[rng.range(keys.len())];
                let cur = parse_list(tm.get(&mut txn, k).expect("get").as_deref());
                if !written_keys.contains(k) {
                    reads.push((k.clone(), cur));
                }
            } else {
                let k = &keys[rng.range(keys.len())];
                if written_keys.contains(k) {
                    continue;
                }
                let mut cur =
                    parse_list(tm.get(&mut txn, k).expect("get before append").as_deref());
                reads.push((k.clone(), cur.clone()));
                let elem = next_elem.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                cur.push(elem);
                tm.set(&mut txn, k, encode_list(&cur)).expect("set append");
                written_keys.insert(k.clone());
                appends.push((k.clone(), elem));
            }
            if do_savepoint && op_idx == 1 {
                tm.rollback_to_savepoint(&mut txn, "sp").expect("rb sp");
                written_keys.clear();
                appends.clear();
            }
        }

        match tm.commit(&mut txn) {
            Ok(_) => {
                let end_tick = tick.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let id = next_log_id.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                history.lock().expect("history").push(ObservedAppendTxn {
                    id,
                    start_tick,
                    end_tick,
                    reads,
                    scans,
                    appends,
                });
            }
            Err(_) => {
                assert!(!is_ro, "read-only txn must never abort under Strict-SSI");
            }
        }

        if step.is_multiple_of(15) {
            let mut plain = WriteBatch::new();
            plain
                .set(&format!("plain_noise:{worker}"), step.to_string())
                .expect("plain");
            db.commit_batch(&plain).expect("commit plain noise");
        }
    }
}

#[test]
fn elle_list_append_multithreaded_strict_serializable() {
    let (db, _dir) = create_test_db();
    let tm = Arc::new(TransactionManager::new(db.clone()));
    let tick = Arc::new(std::sync::atomic::AtomicU64::new(1));
    let next_elem = Arc::new(std::sync::atomic::AtomicU64::new(1));
    let next_log_id = Arc::new(std::sync::atomic::AtomicU64::new(1));
    let history: Arc<Mutex<Vec<ObservedAppendTxn>>> = Arc::new(Mutex::new(Vec::new()));
    let keys: Arc<Vec<String>> = Arc::new((0..8).map(|i| format!("el:{i:02}")).collect());

    let handles: Vec<_> = (0..6u64)
        .map(|worker| {
            let db = db.clone();
            let tm = tm.clone();
            let tick = tick.clone();
            let next_elem = next_elem.clone();
            let next_log_id = next_log_id.clone();
            let history = history.clone();
            let keys = keys.clone();
            thread::spawn(move || {
                run_elle_append_worker(
                    worker,
                    &db,
                    &tm,
                    &tick,
                    &next_elem,
                    &next_log_id,
                    &history,
                    &keys,
                );
            })
        })
        .collect();

    for h in handles {
        h.join().expect("worker joined");
    }

    let final_seq = db.get_seq();
    let mut final_lists = BTreeMap::new();
    for k in keys.as_slice() {
        let list = parse_list(db.find(k, final_seq).expect("final read").as_deref());
        final_lists.insert(k.clone(), list);
    }

    let recorded = history.lock().expect("history").clone();
    assert!(
        recorded.len() >= 100,
        "expected substantial committed history, got {}",
        recorded.len()
    );
    verify_elle_list_append_history(&recorded, &final_lists);
}

type RwObs = (u64, u64, Option<String>);

fn run_mixed_ssi_worker(
    worker: u64,
    tm: &TransactionManager,
    rw_obs: &Mutex<Vec<RwObs>>,
    ww_obs: &Mutex<Vec<(u64, u64)>>,
) {
    for i in 0..18u64 {
        let mut last_err: Option<String> = None;
        for attempt in 0..512u32 {
            let mut txn = tm.begin();
            let read_seq = txn.read_seq;
            let observed_a = tm.get(&mut txn, "shared:a").expect("get a");
            let outcome = if i.is_multiple_of(3) {
                tm.set(&mut txn, "shared:ww", format!("ssi_{worker}_{i}"))
                    .expect("set ww");
                tm.commit(&mut txn).map(|cseq| {
                    ww_obs.lock().expect("ww obs").push((read_seq, cseq));
                })
            } else {
                tm.set(
                    &mut txn,
                    &format!("shared:b:{worker}"),
                    format!("ssi_{worker}_{i}"),
                )
                .expect("set private b");
                tm.commit(&mut txn).map(|cseq| {
                    rw_obs
                        .lock()
                        .expect("rw obs")
                        .push((read_seq, cseq, observed_a));
                })
            };
            match outcome {
                Ok(()) => {
                    last_err = None;
                    break;
                }
                Err(err) => {
                    let msg = err.to_string();
                    assert!(
                        msg.contains("SSI CONFLICT"),
                        "unexpected non-SSI commit error in mixed workload: {msg}"
                    );
                    last_err = Some(msg);
                    if attempt < 32 {
                        thread::yield_now();
                    } else {
                        thread::sleep(Duration::from_millis(1));
                    }
                }
            }
        }
        assert!(
            last_err.is_none(),
            "worker {worker} step {i} exhausted SSI retries: {last_err:?}"
        );
    }
}

#[test]
fn elle_mixed_ssi_and_plain_writers_zero_lost_updates_under_concurrency() {
    let (db, _dir) = create_test_db();
    let tm = Arc::new(TransactionManager::new(db.clone()));
    let mut seed = WriteBatch::new();
    seed.set("shared:a", "0".into()).expect("seed a");
    seed.set("shared:ww", "0".into()).expect("seed ww");
    db.commit_batch(&seed).expect("commit seed");

    let rw_obs: Arc<Mutex<Vec<RwObs>>> = Arc::new(Mutex::new(Vec::new()));
    let ww_obs: Arc<Mutex<Vec<(u64, u64)>>> = Arc::new(Mutex::new(Vec::new()));
    let plain_commits = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let mut handles = Vec::new();

    for worker in 0..4u64 {
        let (tm, rw_obs, ww_obs) = (tm.clone(), rw_obs.clone(), ww_obs.clone());
        handles.push(thread::spawn(move || {
            run_mixed_ssi_worker(worker, &tm, &rw_obs, &ww_obs);
        }));
    }

    for w in 0..2u64 {
        let (db, plain_commits) = (db.clone(), plain_commits.clone());
        handles.push(thread::spawn(move || {
            for i in 0..40u64 {
                let mut batch = WriteBatch::new();
                batch
                    .set("shared:a", format!("plain_{w}_{i}"))
                    .expect("plain set a");
                if i.is_multiple_of(2) {
                    batch
                        .set("shared:ww", format!("plain_ww_{w}_{i}"))
                        .expect("plain set ww");
                }
                db.commit_batch(&batch).expect("plain commit");
                plain_commits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        }));
    }

    for h in handles {
        h.join().expect("worker joined");
    }
    assert_eq!(plain_commits.load(std::sync::atomic::Ordering::SeqCst), 80);

    let rw_list = rw_obs.lock().expect("rw obs");
    assert_eq!(rw_list.len(), 48, "all 48 RW SSI operations must complete");
    for (read_seq, commit_seq, observed_a) in rw_list.iter() {
        let at_commit = db.find("shared:a", *commit_seq).expect("read at commit");
        assert_eq!(
            &at_commit, observed_a,
            "RW skew across plain write: read_seq={read_seq} saw {observed_a:?}, commit_seq={commit_seq} saw {at_commit:?}"
        );
    }
    drop(rw_list);

    let ww_list = ww_obs.lock().expect("ww obs");
    assert_eq!(ww_list.len(), 24, "all 24 WW SSI operations must complete");
    for (read_seq, commit_seq) in ww_list.iter() {
        let before = db
            .find("shared:ww", commit_seq.saturating_sub(2))
            .expect("pre-commit read");
        let at_read = db.find("shared:ww", *read_seq).expect("read_seq read");
        assert_eq!(
            before, at_read,
            "WW lost update across plain write: read_seq={read_seq} ({at_read:?}) vs commit_seq={commit_seq} ({before:?})"
        );
    }
    drop(ww_list);
}

#[test]
fn elle_raft_applied_plain_and_legacy_writes_abort_conflicting_ssi_txns() {
    use omni_engine::raft_command::RaftCommand;
    use omni_engine::raft_impl::TypeConfig;
    use omni_engine::raft_storage::OmniRaftStorage;
    use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId, RaftStorage};

    let (db, _dir) = create_test_db();
    let tm = TransactionManager::new(db.clone());
    let mut seed = WriteBatch::new();
    seed.set("rc:x", "0".into()).expect("seed x");
    seed.set("rc:y", "0".into()).expect("seed y");
    db.commit_batch(&seed).expect("commit seed");

    let mut txn_write_write = tm.begin();
    tm.set(&mut txn_write_write, "rc:x", "ssi_ww".into())
        .expect("stage ww");

    let mut txn_read_write = tm.begin();
    assert_eq!(
        tm.get(&mut txn_read_write, "rc:x")
            .expect("get x")
            .as_deref(),
        Some("0")
    );
    tm.set(&mut txn_read_write, "rc:out", "ssi_rw".into())
        .expect("stage rw");

    // Isolate the legacy SET to `rc:z` from the structured plain write to `rc:x`.
    let mut txn_range_scan = tm.begin();
    let _ = tm.scan(&mut txn_range_scan, "rc:z", "rc:z").expect("scan");
    tm.set(&mut txn_range_scan, "rc:out2", "ssi_range".into())
        .expect("stage range");

    let mut plain_batch = WriteBatch::new();
    plain_batch
        .set("rc:x", "from_raft_plain".into())
        .expect("stage plain");
    let plain_cmd = RaftCommand::from_batch(&plain_batch).unwrap();

    let mut raft_storage = OmniRaftStorage::new(db.clone());
    let leader = CommittedLeaderId::new(1, 1);
    let entries = [
        Entry::<TypeConfig> {
            log_id: LogId::new(leader, 1),
            payload: EntryPayload::Normal(plain_cmd.encode()),
        },
        Entry::<TypeConfig> {
            log_id: LogId::new(leader, 2),
            payload: EntryPayload::Normal("SET rc:z from_raft_legacy".into()),
        },
    ];
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("tokio rt");
    rt.block_on(raft_storage.apply_to_state_machine(&entries))
        .expect("raft apply");
    assert_eq!(
        db.find("rc:z", db.get_seq())
            .expect("verify legacy SET applied")
            .as_deref(),
        Some("from_raft_legacy")
    );

    let ww_conflict = tm
        .commit(&mut txn_write_write)
        .expect_err("Raft plain command must abort conflicting SSI WW commit");
    assert!(
        ww_conflict.to_string().contains("SSI CONFLICT (WW)"),
        "got: {ww_conflict}"
    );

    let rw_conflict = tm
        .commit(&mut txn_read_write)
        .expect_err("Raft plain command must abort conflicting SSI RW commit");
    assert!(
        rw_conflict.to_string().contains("SSI CONFLICT (RW)"),
        "got: {rw_conflict}"
    );

    let range_conflict = tm
        .commit(&mut txn_range_scan)
        .expect_err("Raft legacy SET inside inclusive scan must abort SSI RANGE commit");
    assert!(
        range_conflict.to_string().contains("SSI CONFLICT (RANGE)"),
        "got: {range_conflict}"
    );
}
