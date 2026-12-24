use crate::metrics_prometheus::RAFT_SNAPSHOT_BYTES;
use std::io::{self, Cursor, Seek, SeekFrom, Write};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncSeek, AsyncWrite, ReadBuf};

#[derive(PartialEq, Eq)]
struct Buffer(Vec<u8>);

impl Buffer {
    fn new(bytes: Vec<u8>) -> Self {
        RAFT_SNAPSHOT_BYTES.add(bytes.capacity() as i64);
        Self(bytes)
    }
}

impl Clone for Buffer {
    fn clone(&self) -> Self {
        Self::new(self.0.clone())
    }
}

impl Drop for Buffer {
    fn drop(&mut self) {
        RAFT_SNAPSHOT_BYTES.sub(self.0.capacity() as i64);
    }
}

/// Each reader has a private offset. Writes detach from any other readers.
#[derive(Clone, PartialEq, Eq)]
pub struct SnapshotData {
    bytes: Arc<Buffer>,
    position: u64,
}

impl std::fmt::Debug for SnapshotData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SnapshotData")
            .field("len", &self.bytes.0.len())
            .field("position", &self.position)
            .finish()
    }
}

impl SnapshotData {
    pub fn new(bytes: Vec<u8>) -> Self {
        Self {
            bytes: Arc::new(Buffer::new(bytes)),
            position: 0,
        }
    }

    pub fn get_ref(&self) -> &[u8] {
        &self.bytes.0
    }

    pub fn into_inner(self) -> Vec<u8> {
        match Arc::try_unwrap(self.bytes) {
            Ok(mut buf) => {
                let bytes = std::mem::take(&mut buf.0);
                RAFT_SNAPSHOT_BYTES.sub(bytes.capacity() as i64);
                bytes
            }
            Err(buf) => buf.0.clone(),
        }
    }

    pub(crate) fn rewind(&mut self) {
        self.position = 0;
    }
}

impl AsyncRead for SnapshotData {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let start = usize::try_from(self.position).unwrap_or(usize::MAX);
        let remaining = self.get_ref().get(start..).unwrap_or_default();
        let count = remaining.len().min(out.remaining());
        out.put_slice(&remaining[..count]);
        self.position += count as u64;
        Poll::Ready(Ok(()))
    }
}

impl AsyncSeek for SnapshotData {
    fn start_seek(mut self: Pin<&mut Self>, from: SeekFrom) -> io::Result<()> {
        let mut cursor = Cursor::new(self.get_ref());
        cursor.set_position(self.position);
        self.position = cursor.seek(from)?;
        Ok(())
    }

    fn poll_complete(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<u64>> {
        Poll::Ready(Ok(self.position))
    }
}

impl AsyncWrite for SnapshotData {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        input: &[u8],
    ) -> Poll<io::Result<usize>> {
        let offset = self.position;
        if offset > self.get_ref().len() as u64 {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "gap in snapshot stream",
            )));
        }
        let bytes = &mut Arc::make_mut(&mut self.bytes).0;
        let capacity = bytes.capacity();
        let mut cursor = Cursor::new(&mut *bytes);
        cursor.set_position(offset);
        let count = cursor.write(input)?;
        RAFT_SNAPSHOT_BYTES.add((bytes.capacity() - capacity) as i64);
        self.position += count as u64;
        Poll::Ready(Ok(count))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use super::{Arc, SeekFrom, SnapshotData};
    use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

    #[tokio::test]
    async fn readers_share_bytes_but_seek_and_write_independently() {
        let original = SnapshotData::new(vec![42; 4 * 1024 * 1024]);
        let retained = Arc::downgrade(&original.bytes);
        let mut readers = vec![original.clone(); 16];
        assert_eq!(retained.strong_count(), 17);
        drop(original);
        let mut first = readers.pop().unwrap();
        first.seek(SeekFrom::End(-1)).await.unwrap();
        assert_eq!(first.read_u8().await.unwrap(), 42);
        assert_eq!(first.read(&mut [0]).await.unwrap(), 0);
        assert_eq!(readers[0].stream_position().await.unwrap(), 0);
        assert_eq!(retained.strong_count(), 16);
        first.rewind();
        first.write_all(b"abc").await.unwrap();
        assert_eq!(&first.get_ref()[..3], b"abc");
        assert_eq!(readers[0].read_u8().await.unwrap(), 42);
        assert_eq!(retained.strong_count(), 15);
        drop(readers);
        assert!(retained.upgrade().is_none());
    }

    #[tokio::test]
    async fn receive_retries_overwrite_at_the_requested_offset() {
        let mut data = SnapshotData::new(Vec::new());
        data.write_all(b"first").await.unwrap();
        data.seek(SeekFrom::Start(3)).await.unwrap();
        data.write_all(b"st chunk").await.unwrap();
        assert!(data.seek(SeekFrom::Current(-12)).await.is_err());
        assert_eq!(data.stream_position().await.unwrap(), 11);
        data.seek(SeekFrom::Start(u64::MAX)).await.unwrap();
        assert!(data.write_all(b"gap").await.is_err());
        assert_eq!(data.into_inner(), b"first chunk");
    }
}
