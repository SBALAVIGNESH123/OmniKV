use axum::Extension;
use axum_server::accept::Accept;
use std::future::{Ready, ready};
use std::io;
use std::net::{Shutdown, TcpStream};
use std::sync::Arc;
use tokio::sync::oneshot;
use tower::Layer;

#[derive(Clone)]
pub struct ScanConnection(Arc<TcpStream>);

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
