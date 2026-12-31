use axum::body::Bytes;
use omni_engine::config::{SCAN_MERGE_MIB, SCAN_RESERVATION_MIB};
use std::fmt::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[derive(Clone)]
pub struct ScanBudget(Arc<Pool>);

struct Pool {
    memory: Arc<Semaphore>,
    memory_mib: usize,
    slots: Arc<Semaphore>,
    capacity: usize,
    rest_rejections: Arc<AtomicU64>,
    tcp_rejections: Arc<AtomicU64>,
}

impl ScanBudget {
    #[cfg(test)]
    pub(crate) fn new(capacity: u16) -> Self {
        Self::with_memory(capacity, capacity * SCAN_RESERVATION_MIB)
    }

    pub(crate) fn with_memory(capacity: u16, memory_mib: u16) -> Self {
        let capacity = usize::from(capacity);
        let memory_mib = usize::from(memory_mib);
        Self(Arc::new(Pool {
            memory: Arc::new(Semaphore::new(memory_mib)),
            memory_mib,
            slots: Arc::new(Semaphore::new(capacity)),
            capacity,
            rest_rejections: Arc::default(),
            tcp_rejections: Arc::default(),
        }))
    }

    pub(crate) fn try_rest(&self) -> Option<ScanPermit> {
        self.acquire(&self.0.rest_rejections)
    }

    pub(crate) fn try_tcp(&self) -> Option<ScanPermit> {
        self.acquire(&self.0.tcp_rejections)
    }

    pub(crate) fn preflight_rest(&self) -> bool {
        self.preflight(&self.0.rest_rejections)
    }

    pub(crate) fn preflight_tcp(&self) -> bool {
        self.preflight(&self.0.tcp_rejections)
    }

    // Never hold scan memory while waiting on peers. Admission still needs a permit.
    fn preflight(&self, rejected: &AtomicU64) -> bool {
        if self.0.slots.available_permits() == 0
            || self.0.memory.available_permits() < usize::from(SCAN_RESERVATION_MIB)
        {
            rejected.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        true
    }

    fn acquire(&self, rejected: &Arc<AtomicU64>) -> Option<ScanPermit> {
        let reservation = self.0.slots.clone().try_acquire_owned().and_then(|slot| {
            let memory = self
                .0
                .memory
                .clone()
                .try_acquire_many_owned(u32::from(SCAN_RESERVATION_MIB))?;
            Ok(ScanPermit {
                slot,
                memory,
                rejected: rejected.clone(),
            })
        });
        match reservation {
            Ok(permit) => Some(permit),
            Err(_) => {
                rejected.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }

    pub(crate) fn in_flight(&self) -> usize {
        self.0.capacity - self.0.slots.available_permits()
    }

    pub(crate) fn append_metrics(&self, text: &mut String) {
        let pool = &self.0;
        let capacity = pool.capacity;
        let active = self.in_flight();
        let limit = pool.memory_mib as u64 * 1024 * 1024;
        let reserved = (pool.memory_mib - pool.memory.available_permits()) as u64 * 1024 * 1024;
        writeln!(
            text,
            "# HELP omnikv_scan_slots Shared REST and TCP scan capacity.\n\
             # TYPE omnikv_scan_slots gauge\n\
             omnikv_scan_slots {capacity}\n\
             # HELP omnikv_scan_in_flight Reserved scan slots including pending replies.\n\
             # TYPE omnikv_scan_in_flight gauge\n\
             omnikv_scan_in_flight {active}\n\
             # HELP omnikv_scan_memory_limit_bytes Scan reservation budget.\n\
             # TYPE omnikv_scan_memory_limit_bytes gauge\n\
             omnikv_scan_memory_limit_bytes {limit}\n\
             # HELP omnikv_scan_reserved_bytes Scan reservations including pending replies.\n\
             # TYPE omnikv_scan_reserved_bytes gauge\n\
             omnikv_scan_reserved_bytes {reserved}\n\
             # HELP omnikv_scan_rejections_total Scans refused because capacity was exhausted.\n\
             # TYPE omnikv_scan_rejections_total counter"
        )
        .unwrap();
        for (protocol, counter) in [
            ("rest", &pool.rest_rejections),
            ("tcp", &pool.tcp_rejections),
        ] {
            writeln!(
                text,
                "omnikv_scan_rejections_total{{protocol=\"{protocol}\"}} {}",
                counter.load(Ordering::Relaxed)
            )
            .unwrap();
        }
    }
}

pub struct ScanPermit {
    slot: OwnedSemaphorePermit,
    memory: OwnedSemaphorePermit,
    rejected: Arc<AtomicU64>,
}

struct Reply {
    bytes: Vec<u8>,
    _slot: OwnedSemaphorePermit,
    _memory: OwnedSemaphorePermit,
    _deadline: Option<tokio::sync::oneshot::Receiver<()>>,
}

impl AsRef<[u8]> for Reply {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl ScanPermit {
    pub(crate) fn http2_body(mut self, bytes: Vec<u8>) -> axum::body::Body {
        let credit = self.memory.split(1).expect("reserved HTTP/2 frame");
        crate::https::http2_body(self.attach(bytes, None), credit)
    }

    pub(crate) fn reserve_merge(&mut self, bytes: usize) -> bool {
        let extra = bytes
            .div_ceil(1024 * 1024)
            .saturating_sub(usize::from(SCAN_MERGE_MIB));
        if extra == 0 {
            return true;
        }
        if let Ok(n) = u32::try_from(extra)
            && let Ok(permit) = self.memory.semaphore().clone().try_acquire_many_owned(n)
        {
            self.memory.merge(permit);
            return true;
        }
        self.rejected.fetch_add(1, Ordering::Relaxed);
        false
    }

    // Hyper can retain the final frame after it drops the response body.
    pub(crate) fn attach(
        mut self,
        bytes: Vec<u8>,
        connection: Option<crate::https::ScanConnection>,
    ) -> Bytes {
        let retained = bytes.capacity().div_ceil(1024 * 1024);
        let memory = self
            .memory
            .split(retained)
            .expect("scan reply fits reservation");
        Bytes::from_owner(Reply {
            _deadline: connection.map(crate::https::ScanConnection::watch),
            bytes,
            _slot: self.slot,
            _memory: memory,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rest_contract_scan_preflight_checks_memory_and_slots_without_reserving() {
        let pool = ScanBudget::with_memory(2, SCAN_RESERVATION_MIB);
        assert!(pool.preflight_rest() && pool.preflight_tcp());
        assert_eq!(pool.in_flight(), 0);
        let active = pool.try_rest().unwrap();
        assert!(!pool.preflight_tcp());
        drop(active);
        let first = pool.try_tcp().unwrap().attach(Vec::new(), None);
        assert!(pool.preflight_rest());
        let second = pool.try_rest().unwrap().attach(Vec::new(), None);
        assert!(!pool.preflight_rest());
        drop((first, second));
        assert!(pool.preflight_tcp());
        assert_eq!(pool.0.rest_rejections.load(Ordering::Relaxed), 1);
        assert_eq!(pool.0.tcp_rejections.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn rest_contract_merge_top_up_does_not_wait_or_leak() {
        let pool = ScanBudget::with_memory(2, SCAN_RESERVATION_MIB + 1);
        let included = usize::from(SCAN_MERGE_MIB) * 1024 * 1024;
        let mut permit = pool.try_rest().unwrap();
        assert!(!permit.reserve_merge(usize::MAX));
        assert_eq!(pool.0.rest_rejections.load(Ordering::Relaxed), 1);
        drop(permit);
        let page = {
            let mut permit = pool.try_tcp().unwrap();
            assert!(permit.reserve_merge(included + 1));
            assert_eq!(pool.0.memory.available_permits(), 0);
            permit.attach(vec![0; 64], None)
        };
        assert_eq!(pool.0.memory.available_permits(), pool.0.memory_mib - 1);
        drop(page);
        assert_eq!(pool.0.memory.available_permits(), pool.0.memory_mib);
    }

    #[test]
    fn rest_contract_scan_decoding_and_reply_reservations_are_shared() {
        let pool = ScanBudget::with_memory(4, SCAN_RESERVATION_MIB + 1);
        let permit = pool.try_rest().unwrap();
        assert_eq!(
            permit.memory.num_permits(),
            usize::from(SCAN_RESERVATION_MIB)
        );
        assert_eq!(pool.0.memory.available_permits(), 1);
        assert!(pool.try_tcp().is_none());
        assert_eq!(pool.in_flight(), 1);
        drop(permit);
        let page = pool
            .try_rest()
            .unwrap()
            .attach(vec![0; 1024 * 1024 + 1], None);
        assert_eq!(pool.0.memory.available_permits(), pool.0.memory_mib - 2);
        assert!(pool.try_tcp().is_none());
        drop(page);
        let small = pool.try_tcp().unwrap().attach(vec![0; 128], None);
        let next = pool.try_rest().unwrap();
        assert_eq!(pool.0.memory.available_permits(), 0);
        drop((next, small));
        assert_eq!(pool.0.memory.available_permits(), pool.0.memory_mib);
        assert_eq!(pool.in_flight(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn rest_contract_http2_final_frame_can_outlive_the_body() {
        use http_body::Body;
        use std::{future::poll_fn, pin::Pin};

        let pool = ScanBudget::new(1);
        let mut body = pool.try_rest().unwrap().http2_body(vec![7; 64]);
        let last = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
            .await
            .unwrap()
            .unwrap();
        assert!(body.is_end_stream());
        assert!(
            poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
                .await
                .is_none()
        );
        assert_eq!(pool.in_flight(), 0);
        assert_eq!(pool.0.memory.available_permits(), pool.0.memory_mib - 1);
        drop(body);
        assert_eq!(pool.in_flight(), 0);
        tokio::time::sleep(crate::TCP_REPLY_TIMEOUT * 2).await;
        assert_eq!(last.data_ref().unwrap().as_ref(), &[7; 64]);
        assert_eq!(pool.0.memory.available_permits(), pool.0.memory_mib - 1);
        drop(last);
        assert_eq!(pool.0.memory.available_permits(), pool.0.memory_mib);
    }

    #[tokio::test(start_paused = true)]
    async fn rest_contract_http2_progress_does_not_extend_the_reply_deadline() {
        use http_body::Body;
        use std::{future::poll_fn, pin::Pin, task::Context, time::Duration};

        let pool = ScanBudget::new(1);
        let mut body = pool
            .try_rest()
            .unwrap()
            .http2_body(vec![7; 2 * 1024 * 1024]);
        let mut next = |cx: &mut Context<'_>| Pin::new(&mut body).poll_frame(cx);
        for _ in 0..5 {
            let frame = poll_fn(&mut next).await.unwrap().unwrap();
            assert_eq!(frame.data_ref().unwrap().len(), 16 * 1024);
            drop(frame);
            tokio::time::sleep(Duration::from_secs(59)).await;
        }
        let frame = poll_fn(&mut next).await.unwrap().unwrap();
        assert_eq!(frame.data_ref().unwrap().len(), 16 * 1024);
        assert_eq!(pool.in_flight(), 1);
        assert_eq!(pool.0.memory.available_permits(), pool.0.memory_mib - 3);
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert_eq!(pool.in_flight(), 0);
        assert_eq!(pool.0.memory.available_permits(), pool.0.memory_mib - 1);
        drop(frame);
        assert!(poll_fn(next).await.unwrap().is_err());
        assert_eq!(pool.0.memory.available_permits(), pool.0.memory_mib);
    }

    #[tokio::test]
    async fn rest_contract_detached_worker_keeps_memory_until_it_exits() {
        let pool = ScanBudget::with_memory(2, SCAN_RESERVATION_MIB);
        let permit = pool.try_rest().unwrap();
        let (started, running) = tokio::sync::oneshot::channel();
        let (finish, wait) = std::sync::mpsc::channel();
        let worker = tokio::task::spawn_blocking(move || {
            started.send(()).unwrap();
            wait.recv().unwrap();
            permit.attach(vec![0; 32], None)
        });
        running.await.unwrap();
        worker.abort();
        assert!(pool.try_tcp().is_none());
        finish.send(()).unwrap();
        drop(worker.await.unwrap());
        assert_eq!(pool.in_flight(), 0);
        assert!(pool.try_tcp().is_some());
    }
}
