use super::{
    Fault, Links, Node, UNANSWERED, assert_local, assert_pending, boot_with_routes, mpsc, proxied,
    replicated_without_reply, retry_until, start_write, tcp_cmd_role, wait_for_apply,
    write_with_index,
};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

#[derive(Clone, Copy)]
enum Replication {
    LeaderOnly,
    BothFollowers,
}

fn require_quorum_value(node: &Node, value: &str) {
    let command = format!("QGET {UNANSWERED}");
    let reply = retry_until(Instant::now() + Duration::from_secs(15), || {
        let result = tcp_cmd_role(node.tcp_port(), "read", &command).expect("quorum read");
        (result != "ERROR: QUORUM_UNAVAILABLE").then_some(result)
    });
    assert_eq!(reply, Some(format!("OK: {value}")), "voter {}", node.id);
}

fn overwrite_during_failover(replication: Replication) {
    let (nodes, (rt, links)) = boot_with_routes((100, 700, 1400), proxied);
    let all: Vec<_> = nodes.iter().collect();
    let (old, initial) = write_with_index(&all, UNANSWERED, "one");
    wait_for_apply(&all, UNANSWERED, "one");
    let majority: Vec<_> = all.iter().copied().filter(|n| n.id != old.id).collect();

    let (accepted, mut receipts) = mpsc::channel(16);
    let fault = links.inject(match replication {
        Replication::LeaderOnly => Fault::Isolate(old.id),
        Replication::BothFollowers => Fault::HoldAppendReplies {
            leader: old.id,
            accepted,
        },
    });
    let (pending, proposed, expected) = match replication {
        Replication::LeaderOnly => {
            let client = rt.block_on(async {
                tokio::time::timeout(
                    Duration::from_secs(5),
                    start_write(old.tcp_port(), &format!("SET {UNANSWERED} two")),
                )
                .await
                .unwrap()
            });
            let index = retry_until(Instant::now() + Duration::from_secs(5), || {
                let index = links.blocked_index.load(Ordering::Acquire);
                (index != 0).then_some(index)
            })
            .expect("isolated proposal never reached the proxy");
            (client, index, "one")
        }
        Replication::BothFollowers => {
            let (client, entry) = replicated_without_reply(old, &majority, &rt, &mut receipts);
            *links.fault.blocking_write() = Fault::Isolate(old.id);
            (client, entry.log_id.index, "two")
        }
    };
    drop(receipts);
    assert!(initial < proposed);
    assert_pending(&pending);
    assert_local(old, UNANSWERED, "OK: one");

    // Observe the outcome before a new write can hide it.
    for voter in &majority {
        require_quorum_value(voter, expected);
    }
    assert_pending(&pending);
    let (new, replacement) = write_with_index(&majority, UNANSWERED, "three");
    assert_ne!(old.id, new.id);
    assert!(proposed < replacement);
    for voter in &majority {
        require_quorum_value(voter, "three");
    }
    assert_eq!(
        tcp_cmd_role(old.tcp_port(), "read", &format!("QGET {UNANSWERED}")).unwrap(),
        "ERROR: QUORUM_UNAVAILABLE"
    );
    assert_pending(&pending);
    drop(pending);
    drop(fault);

    for node in &all {
        require_quorum_value(node, "three");
    }
    let (_, fence) = write_with_index(&all, "partition:fence", "after");
    assert!(replacement < fence);
    wait_for_apply(&all, "partition:fence", "after");
    for node in all {
        assert_local(node, UNANSWERED, "OK: three");
        require_quorum_value(node, "three");
    }
}

#[test]
fn unanswered_minority_write_cannot_replace_a_new_leaders_write() {
    overwrite_during_failover(Replication::LeaderOnly);
}

#[test]
fn unanswered_replicated_write_is_visible_before_a_new_leaders_overwrite() {
    overwrite_during_failover(Replication::BothFollowers);
}

#[test]
fn fault_scope_restores_healthy_links_on_unwind() {
    let links = Links::default();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _fault = links.inject(Fault::Paused);
        assert!(matches!(*links.fault.blocking_read(), Fault::Paused));
        panic!("injected failure");
    }));
    assert_eq!(
        result.unwrap_err().downcast_ref::<&str>(),
        Some(&"injected failure")
    );
    assert!(matches!(*links.fault.blocking_read(), Fault::Healthy));
}
