use axum::{
    Extension,
    body::{Body, Bytes},
};
use axum_server::accept::Accept;
use http_body::{Frame, SizeHint};
use std::future::{Ready, ready};
use std::io;
use std::net::{Shutdown, TcpStream};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, ready};
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::oneshot;
use tower::Layer;

#[derive(Clone)]
pub struct ScanConnection(Arc<TcpStream>);

// Hyper can stop polling a stream at zero flow-control credit. The deadline
// must be able to release the page independently of the last transport frame.
struct Page {
    bytes: Bytes,
    credit: Arc<OwnedSemaphorePermit>,
    _deadline: oneshot::Receiver<()>,
}

struct Http2Scan {
    page: Arc<Mutex<Option<Page>>>,
    remaining: usize,
    pending: Option<oneshot::Receiver<()>>,
}

struct Chunk {
    data: Vec<u8>,
    _credit: Arc<OwnedSemaphorePermit>,
    _sent: oneshot::Sender<()>,
}

impl AsRef<[u8]> for Chunk {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

pub fn http2_body(bytes: Bytes, credit: OwnedSemaphorePermit) -> Body {
    let remaining = bytes.len();
    let (mut tx, rx) = oneshot::channel();
    let page = Arc::new(Mutex::new(Some(Page {
        bytes,
        credit: Arc::new(credit),
        _deadline: rx,
    })));
    let weak = Arc::downgrade(&page);
    let deadline = tokio::time::Instant::now() + crate::TCP_REPLY_TIMEOUT;
    tokio::spawn(async move {
        if tokio::time::timeout_at(deadline, tx.closed())
            .await
            .is_err()
            && let Some(page) = weak.upgrade()
        {
            page.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
        }
    });
    Body::new(Http2Scan {
        page,
        remaining,
        pending: None,
    })
}

impl http_body::Body for Http2Scan {
    type Data = Bytes;
    type Error = io::Error;

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.remaining as u64)
    }

    fn is_end_stream(&self) -> bool {
        self.remaining == 0
    }

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
        if self.remaining == 0 {
            return Poll::Ready(None);
        }
        if let Some(sent) = &mut self.pending {
            let _ = ready!(Pin::new(sent).poll(cx));
        }
        let mut guard = self
            .page
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(page) = guard.as_mut() else {
            drop(guard);
            self.remaining = 0;
            return Poll::Ready(Some(Err(io::ErrorKind::TimedOut.into())));
        };
        let n = self.remaining.min(16 * 1024);
        let (tx, rx) = oneshot::channel();
        let chunk = Chunk {
            data: page.bytes.split_to(n).to_vec(),
            _credit: page.credit.clone(),
            _sent: tx,
        };
        if n == self.remaining {
            guard.take();
        }
        drop(guard);
        self.remaining -= n;
        self.pending = (self.remaining != 0).then_some(rx);
        Poll::Ready(Some(Ok(Frame::data(Bytes::from_owner(chunk)))))
    }
}

impl ScanConnection {
    pub fn watch(self) -> oneshot::Receiver<()> {
        let (mut tx, rx) = oneshot::channel();
        let deadline = tokio::time::Instant::now() + crate::TCP_REPLY_TIMEOUT;
        tokio::spawn(async move {
            if tokio::time::timeout_at(deadline, tx.closed())
                .await
                .is_err()
                && tx.send(()).is_ok()
            {
                tracing::warn!("Closing HTTPS connection with a stalled scan response");
                let _ = self.0.shutdown(Shutdown::Both);
            }
        });
        rx
    }
}

#[derive(Clone, Copy)]
pub struct ScanAcceptor;

impl<S> Accept<tokio::net::TcpStream, S> for ScanAcceptor {
    type Stream = tokio::net::TcpStream;
    type Service = <Extension<ScanConnection> as Layer<S>>::Service;
    type Future = Ready<io::Result<(Self::Stream, Self::Service)>>;

    fn accept(&self, stream: Self::Stream, service: S) -> Self::Future {
        ready((|| {
            let socket = stream.into_std()?;
            let conn = ScanConnection(Arc::new(socket.try_clone()?));
            Ok((
                Self::Stream::from_std(socket)?,
                Extension(conn).layer(service),
            ))
        })())
    }
}
