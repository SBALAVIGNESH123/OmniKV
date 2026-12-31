use omni_engine::{OmniError, OmniKV};
use std::sync::Arc;
use tokio::sync::{Semaphore, SemaphorePermit};

static SLOTS: Semaphore = Semaphore::const_new(32);

#[derive(Debug)]
pub enum Error {
    Busy,
    Storage(OmniError),
    Worker,
}

pub async fn lookup(db: &Arc<OmniKV>, key: &str) -> Result<Option<String>, Error> {
    lookup_with_slots(&SLOTS, db, key).await
}

async fn lookup_with_slots(
    slots: &'static Semaphore,
    db: &Arc<OmniKV>,
    key: &str,
) -> Result<Option<String>, Error> {
    let slot = slots.try_acquire().map_err(|_| Error::Busy)?;
    let db = db.clone();
    let key = key.to_owned();
    run(slot, move || db.find_local(&key)).await
}

async fn run(
    slot: SemaphorePermit<'static>,
    read: impl FnOnce() -> Result<Option<String>, OmniError> + Send + 'static,
) -> Result<Option<String>, Error> {
    tokio::task::spawn_blocking(move || {
        // Dropping the caller cannot cancel a running storage operation.
        let _slot = slot;
        read().map_err(Error::Storage)
    })
    .await
    .map_err(|err| {
        tracing::error!(%err, "point read worker failed");
        Error::Worker
    })?
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn queued_lookup_rejects_excess_work_without_blocking_the_runtime() {
        static ONE: Semaphore = Semaphore::const_new(1);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let db = OmniKV::open(
            &dir.path().join("manifest.json").to_string_lossy(),
            &dir.path().join("wal.bin").to_string_lossy(),
        )
        .unwrap();
        runtime.block_on(async {
            let (release, wait) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                wait.recv_timeout(Duration::from_secs(5)).unwrap();
            });
            let first = lookup_with_slots(&ONE, &db, "missing");
            tokio::pin!(first);
            tokio::select! {
                biased;
                result = &mut first => panic!("lookup bypassed the blocking pool: {result:?}"),
                () = std::future::ready(()) => {}
            }
            assert!(matches!(
                lookup_with_slots(&ONE, &db, "other").await,
                Err(Error::Busy)
            ));
            release.send(()).unwrap();
            blocker.await.unwrap();
            assert!(first.await.unwrap().is_none());
            assert!(
                lookup_with_slots(&ONE, &db, "other")
                    .await
                    .unwrap()
                    .is_none()
            );
        });
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancelled_read_keeps_its_slot_until_storage_returns() {
        static ONE: Semaphore = Semaphore::const_new(1);
        let (started, ready) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        let caller = std::thread::current().id();
        let task = tokio::spawn(run(ONE.try_acquire().unwrap(), move || {
            started.send(std::thread::current().id()).unwrap();
            wait.recv_timeout(Duration::from_secs(5)).unwrap();
            Ok(None)
        }));
        assert_ne!(ready.await.unwrap(), caller);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(ONE.try_acquire().is_err());
        release.send(()).unwrap();
        let recovered = tokio::time::timeout(Duration::from_secs(5), ONE.acquire())
            .await
            .unwrap()
            .unwrap();
        drop(recovered);
    }
}
