use axum::body::Bytes;
use std::fmt::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[derive(Clone)]
pub struct ScanBudget(Arc<Pool>);

struct Pool {
    slots: Arc<Semaphore>,
    capacity: usize,
    rest_rejections: AtomicU64,
    tcp_rejections: AtomicU64,
}

impl ScanBudget {
    pub(crate) fn new(capacity: u16) -> Self {
        let capacity = usize::from(capacity);
        Self(Arc::new(Pool {
            slots: Arc::new(Semaphore::new(capacity)),
            capacity,
            rest_rejections: AtomicU64::new(0),
            tcp_rejections: AtomicU64::new(0),
        }))
    }

    pub(crate) fn try_rest(&self) -> Option<ScanPermit> {
        self.acquire(&self.0.rest_rejections)
    }

    pub(crate) fn try_tcp(&self) -> Option<ScanPermit> {
        self.acquire(&self.0.tcp_rejections)
    }

    fn acquire(&self, rejected: &AtomicU64) -> Option<ScanPermit> {
        match self.0.slots.clone().try_acquire_owned() {
            Ok(permit) => Some(ScanPermit(permit)),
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
        writeln!(
            text,
            "# HELP omnikv_scan_slots Shared REST and TCP scan capacity.\n\
             # TYPE omnikv_scan_slots gauge\n\
             omnikv_scan_slots {capacity}\n\
             # HELP omnikv_scan_in_flight Reserved scan slots including pending replies.\n\
             # TYPE omnikv_scan_in_flight gauge\n\
             omnikv_scan_in_flight {active}\n\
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

pub struct ScanPermit(OwnedSemaphorePermit);

struct Reply {
    bytes: Vec<u8>,
    _slot: OwnedSemaphorePermit,
    _deadline: Option<tokio::sync::oneshot::Receiver<()>>,
}

impl AsRef<[u8]> for Reply {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl ScanPermit {
    // Hyper can retain the final frame after it drops the response body.
    pub(crate) fn attach(
        self,
        bytes: Vec<u8>,
        connection: Option<crate::https::ScanConnection>,
    ) -> Bytes {
        Bytes::from_owner(Reply {
            _deadline: connection.map(crate::https::ScanConnection::watch),
            bytes,
            _slot: self.0,
        })
    }
}
