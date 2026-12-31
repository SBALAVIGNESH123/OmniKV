use super::{
    Fault, Links, Node, boot_with_routes, proxied, retry_until, start_write, tcp_cmd_role,
    write_index, write_with_index,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::TcpStream;
use tokio::runtime::Runtime;
use tokio::sync::Notify;

const KEY: &str = "history:version";

#[derive(Debug)]
struct Operation {
    node: u64,
    start: usize,
    end: usize,
    version: usize,
    write_index: Option<u64>,
}

impl Operation {
    const fn precedes(&self, other: &Self) -> bool {
        self.end < other.start
    }
}

// Each value identifies one write. Its acknowledged Raft index orders it
// even when another client receives a reply first.
fn violation(ops: &[Operation]) -> Option<&Operation> {
    let mut writes = BTreeMap::new();
    let mut indexes = BTreeSet::new();
    for op in ops {
        if let Some(index) = op.write_index
            && (index == 0
                || !indexes.insert(index)
                || writes.insert(op.version, (op, index)).is_some())
        {
            return Some(op);
        }
    }
    for op in ops {
        let Some((write, _)) = writes.get(&op.version) else {
            return Some(op);
        };
        if op.precedes(write) {
            return Some(op);
        }
    }
    ops.iter().find(|op| {
        ops.iter()
            .any(|prev| prev.precedes(op) && writes[&prev.version].1 > writes[&op.version].1)
    })
}

#[derive(Default)]
struct History {
    clock: AtomicUsize,
    ops: Mutex<Vec<Operation>>,
}

impl History {
    fn tick(&self) -> usize {
        self.clock.fetch_add(1, Ordering::SeqCst)
    }

    fn publish<'a>(&self, nodes: &[&'a Node], version: usize) -> &'a Node {
        let start = self.tick();
        let (leader, index) = write_with_index(nodes, KEY, &version.to_string());
        self.record_write(leader.id, start, version, index);
        leader
    }

    fn record_write(&self, node: u64, start: usize, version: usize, index: u64) {
        let end = self.tick();
        self.ops.lock().unwrap().push(Operation {
            node,
            start,
            end,
            version,
            write_index: Some(index),
        });
    }

    async fn finish_write(
        &self,
        stream: BufReader<TcpStream>,
        node: u64,
        start: usize,
        version: usize,
    ) -> u64 {
        let reply = stream
            .lines()
            .next_line()
            .await
            .unwrap()
            .expect("write reply");
        let index = write_index(&reply);
        self.record_write(node, start, version, index);
        index
    }

    fn publish_pair(
        &self,
        rt: &Runtime,
        links: &Links,
        leader: &Node,
        first: usize,
        second: usize,
    ) {
        let (proposed, mut gate) = tokio::sync::mpsc::channel(1);
        *links.fault.blocking_write() = Fault::DelayWrite {
            leader: leader.id,
            key: KEY,
            value: first.to_string(),
            proposed,
        };
        rt.block_on(async {
            tokio::time::timeout(Duration::from_secs(10), async {
                let port = leader.tcp_port();
                let a = self.tick();
                let mut one = start_write(port, &format!("SET {KEY} {first}")).await;
                let proposed_index = tokio::select! {
                    biased;
                    reply = one.fill_buf() => panic!("write returned before replication: {reply:?}"),
                    index = gate.recv() => index.expect("first proposal"),
                };
                let b = self.tick();
                let command = format!("SET {KEY} {second}");
                let two = tokio::select! {
                    biased;
                    reply = one.fill_buf() => panic!("write returned before release: {reply:?}"),
                    stream = start_write(port, &command) => stream,
                };
                gate.close();
                let (left, right) = tokio::join!(
                    self.finish_write(one, leader.id, a, first),
                    self.finish_write(two, leader.id, b, second),
                );
                assert_eq!(left, proposed_index);
                assert!(left < right, "expected ordered log positions, got {left} and {right}");
            }).await.expect("concurrent writes stalled");
        });
        *links.fault.blocking_write() = Fault::Healthy;
    }

    fn read(&self, node: &Node) -> Option<usize> {
        let start = self.tick();
        let reply = tcp_cmd_role(node.tcp_port(), "read", &format!("QGET {KEY}")).unwrap();
        let end = self.tick();
        if reply == "ERROR: QUORUM_UNAVAILABLE" {
            return None;
        }
        let version = reply
            .strip_prefix("OK: ")
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or_else(|| panic!("unexpected read on {}: {reply}", node.id));
        self.ops.lock().unwrap().push(Operation {
            node: node.id,
            start,
            end,
            version,
            write_index: None,
        });
        Some(version)
    }

    fn require_read(&self, node: &Node, expected: usize) {
        let observed = retry_until(Instant::now() + Duration::from_secs(10), || self.read(node));
        assert_eq!(observed, Some(expected), "node {}", node.id);
    }

    fn check(self) {
        let ops = self.ops.into_inner().unwrap();
        if let Some(read) = violation(&ops) {
            panic!(
                "inconsistent operation on {}: {read:?}, history: {ops:?}",
                read.node
            );
        }
    }
}

#[test]
fn history_rejects_stale_future_and_reversed_reads() {
    let op = |start, end, version, write_index| Operation {
        node: 1,
        start,
        end,
        version,
        write_index,
    };
    let mut ops = vec![
        op(0, 1, 1, Some(10)),
        op(2, 9, 2, Some(13)),
        op(3, 5, 2, None),
        op(4, 6, 1, None),
    ];
    assert!(violation(&ops).is_none());
    ops.push(op(7, 8, 1, None));
    assert_eq!(violation(&ops).unwrap().start, 7);
    ops.pop();
    ops.push(op(10, 11, 1, None));
    assert_eq!(violation(&ops).unwrap().start, 10);
    ops.pop();
    ops.push(op(10, 11, 3, None));
    assert_eq!(violation(&ops).unwrap().start, 10);
    ops.push(op(12, 13, 3, Some(18)));
    assert_eq!(violation(&ops).unwrap().start, 10);
}

#[test]
fn overlapping_writes_follow_log_order_not_reply_or_value_order() {
    let op = |start, end, version, write_index| Operation {
        node: 1,
        start,
        end,
        version,
        write_index,
    };
    let mut ops = vec![
        op(1, 7, 80, Some(11)),
        op(2, 3, 20, Some(12)),
        op(4, 5, 20, None),
    ];
    assert!(violation(&ops).is_none());
    ops[2].version = 80;
    assert_eq!(violation(&ops).unwrap().start, 4);
    ops.pop();
    for invalid in [
        op(8, 9, 30, Some(10)),
        op(8, 9, 30, Some(12)),
        op(8, 9, 20, Some(13)),
    ] {
        ops.push(invalid);
        assert_eq!(violation(&ops).unwrap().start, 8);
        ops.pop();
    }
}

fn hold_read<T>(
    links: &Links,
    history: &History,
    voter: &Node,
    during_read: impl FnOnce() -> T,
) -> (T, Option<usize>) {
    let (confirmed, ready) = mpsc::channel();
    let release = Arc::new(Notify::new());
    *links.fault.blocking_write() = Fault::HoldRead {
        reader: voter.id,
        confirmed,
        release: release.clone(),
    };
    std::thread::scope(|scope| {
        let pending = scope.spawn(|| history.read(voter));
        ready
            .recv_timeout(Duration::from_secs(5))
            .expect("no follower read-index reply");
        let result = during_read();
        release.notify_one();
        (result, pending.join().unwrap())
    })
}

#[test]
fn quorum_reads_across_repeated_elections() {
    let (nodes, (rt, links)) = boot_with_routes((100, 500, 1000), proxied);
    let all: Vec<_> = nodes.iter().collect();
    let history = History::default();
    let mut leader = history.publish(&all, 1);
    for node in &all {
        history.require_read(node, 1);
    }

    for version in [2, 5, 8] {
        let majority: Vec<_> = all.iter().copied().filter(|n| n.id != leader.id).collect();
        let (next, delayed) = hold_read(&links, &history, majority[0], || {
            *links.fault.blocking_write() = Fault::Isolate(leader.id);
            history.publish(&majority, version)
        });
        assert_ne!(leader.id, next.id);
        assert_eq!(delayed, None, "confirmation from a previous term");
        assert_eq!(history.read(leader), None, "isolated former leader");
        for node in &majority {
            history.require_read(node, version);
        }

        *links.fault.blocking_write() = Fault::Healthy;
        history.require_read(leader, version);
        let ((), concurrent) = hold_read(&links, &history, leader, || {
            history.publish_pair(&rt, &links, next, version + 2, version + 1);
            history.require_read(next, version + 1);
        });
        assert!(concurrent.is_some(), "healthy follower read failed");
        for node in &all {
            history.require_read(node, version + 1);
        }
        leader = next;
    }
    history.check();
}
