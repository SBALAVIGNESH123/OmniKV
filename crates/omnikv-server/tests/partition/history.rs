use super::{Fault, Links, Node, boot_with_routes, proxied, retry_until, tcp_cmd_role, write};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

const KEY: &str = "history:version";

#[derive(Debug)]
struct Operation {
    node: u64,
    start: usize,
    end: usize,
    version: usize,
    write: bool,
}

impl Operation {
    const fn precedes(&self, other: &Self) -> bool {
        self.end < other.start
    }
}

// One writer publishes unique versions in order. Overlapping reads can finish
// out of order, but a later read cannot go back behind a completed one.
fn violation(ops: &[Operation]) -> Option<&Operation> {
    ops.iter().filter(|op| !op.write).find(|read| {
        let visible = ops
            .iter()
            .any(|op| op.write && op.version == read.version && !read.precedes(op));
        !visible
            || ops
                .iter()
                .any(|op| op.precedes(read) && op.version > read.version)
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
        let leader = write(nodes, KEY, &version.to_string());
        let end = self.tick();
        self.ops.lock().unwrap().push(Operation {
            node: leader.id,
            start,
            end,
            version,
            write: true,
        });
        leader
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
            write: false,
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
                "inconsistent QGET on {}: {read:?}, history: {ops:?}",
                read.node
            );
        }
    }
}

#[test]
fn history_rejects_stale_future_and_reversed_reads() {
    let op = |start, end, version, write| Operation {
        node: 1,
        start,
        end,
        version,
        write,
    };
    let mut ops = vec![
        op(0, 1, 1, true),
        op(2, 9, 2, true),
        op(3, 5, 2, false),
        op(4, 6, 1, false),
    ];
    assert!(violation(&ops).is_none());
    ops.push(op(7, 8, 1, false));
    assert_eq!(violation(&ops).unwrap().start, 7);
    ops.pop();
    ops.push(op(10, 11, 1, false));
    assert_eq!(violation(&ops).unwrap().start, 10);
    ops.pop();
    ops.push(op(10, 11, 3, false));
    ops.push(op(12, 13, 3, true));
    assert_eq!(violation(&ops).unwrap().start, 10);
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
    let (nodes, (_rt, links)) = boot_with_routes((100, 500, 1000), proxied);
    let all: Vec<_> = nodes.iter().collect();
    let history = History::default();
    let mut leader = history.publish(&all, 1);
    for node in &all {
        history.require_read(node, 1);
    }

    for version in [2, 4, 6] {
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
        let (writer, concurrent) = hold_read(&links, &history, leader, || {
            let writer = history.publish(&[next], version + 1);
            history.require_read(writer, version + 1);
            writer
        });
        assert!(concurrent.is_some(), "healthy follower read failed");
        *links.fault.blocking_write() = Fault::Healthy;
        for node in &all {
            history.require_read(node, version + 1);
        }
        leader = writer;
    }
    history.check();
}
