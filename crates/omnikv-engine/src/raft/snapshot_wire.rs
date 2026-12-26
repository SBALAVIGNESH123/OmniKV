//! One JSON header line followed by exactly `len` unencoded snapshot bytes.

use crate::raft_impl::{OmniNode, TypeConfig};
use openraft::raft::InstallSnapshotRequest;
use serde::{Deserialize, Serialize};

pub const PATH: &str = "/raft/snapshot/v1";
pub const HEADER: &str = "x-omnikv-snapshot";
pub const VERSION: &str = "raw-v1";
pub const CHUNK_BYTES: usize = 256 * 1024;
pub const MAX_HEADER_BYTES: usize = 64 * 1024;
pub const MAX_FRAME_BYTES: usize = MAX_HEADER_BYTES + 1 + CHUNK_BYTES;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Header<M = openraft::SnapshotMeta<u64, OmniNode>> {
    vote: openraft::Vote<u64>,
    meta: M,
    offset: u64,
    done: bool,
    len: usize,
}

pub(super) fn encode(
    req: &InstallSnapshotRequest<TypeConfig>,
) -> serde_json::Result<Option<Vec<u8>>> {
    if !(1..=CHUNK_BYTES).contains(&req.data.len()) {
        return Ok(None);
    }
    let header = Header {
        vote: req.vote,
        meta: &req.meta,
        offset: req.offset,
        done: req.done,
        len: req.data.len(),
    };
    let mut body = Vec::with_capacity(req.data.len() + 512);
    serde_json::to_writer(&mut body, &header)?;
    if body.len() > MAX_HEADER_BYTES {
        return Ok(None);
    }
    body.push(b'\n');
    body.extend_from_slice(&req.data);
    Ok(Some(body))
}

pub fn decode(body: &[u8]) -> Option<InstallSnapshotRequest<TypeConfig>> {
    if body.len() > MAX_FRAME_BYTES {
        return None;
    }
    let end = body
        .iter()
        .take(MAX_HEADER_BYTES + 1)
        .position(|byte| *byte == b'\n')?;
    let header: Header = serde_json::from_slice(&body[..end]).ok()?;
    let data = &body[end + 1..];
    if data.len() != header.len || !(1..=CHUNK_BYTES).contains(&header.len) || header.offset == 0 {
        return None;
    }
    header.offset.checked_add(header.len as u64)?;
    Some(InstallSnapshotRequest {
        vote: header.vote,
        meta: header.meta,
        offset: header.offset,
        done: header.done,
        data: data.to_vec(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn valid_frames_round_trip_and_reject_extra_bytes(
            id in ".{0,80}", data in prop::collection::vec(any::<u8>(), 1..4096),
            offset in 1..=u64::MAX - 4096, done in any::<bool>(), extra in any::<u8>(),
        ) {
            let mut request = chunk(1);
            request.meta.snapshot_id = id;
            request.data = data;
            request.offset = offset;
            request.done = done;
            let mut frame = encode(&request).unwrap().unwrap();
            prop_assert_eq!(decode(&frame), Some(request));
            frame.push(extra);
            prop_assert!(decode(&frame).is_none());
        }
    }

    fn chunk(len: usize) -> InstallSnapshotRequest<TypeConfig> {
        InstallSnapshotRequest {
            vote: openraft::Vote::new_committed(4, 2),
            meta: openraft::SnapshotMeta {
                snapshot_id: "id\nwith newline".into(),
                ..Default::default()
            },
            offset: CHUNK_BYTES as u64,
            done: true,
            data: (0..=255).cycle().take(len).collect(),
        }
    }

    #[test]
    fn raw_frame_preserves_metadata_and_arbitrary_bytes() {
        let request = chunk(CHUNK_BYTES);
        let frame = encode(&request).unwrap().unwrap();
        assert!(frame.len() < request.data.len() + 512);
        assert_eq!(decode(&frame), Some(request));
    }

    #[test]
    fn malformed_continuations_are_rejected_before_installation() {
        let mut frame = encode(&chunk(10)).unwrap().unwrap();
        assert!(decode(&frame[..frame.len() - 1]).is_none());
        frame.push(0);
        assert!(decode(&frame).is_none());
        assert!(decode(b"no delimiter").is_none());
        assert!(decode(b"{}\nx").is_none());
        for len in [0, CHUNK_BYTES + 1] {
            let req = chunk(len);
            assert!(encode(&req).unwrap().is_none());
            let header = Header {
                vote: req.vote,
                meta: req.meta,
                offset: req.offset,
                done: true,
                len,
            };
            let mut body = serde_json::to_vec(&header).unwrap();
            body.push(b'\n');
            body.extend_from_slice(&req.data);
            assert!(decode(&body).is_none());
        }
        for offset in [0, u64::MAX] {
            let mut invalid = chunk(2);
            invalid.offset = offset;
            assert!(decode(&encode(&invalid).unwrap().unwrap()).is_none());
        }
    }

    #[test]
    fn raw_frame_limits_apply_to_header_and_payload_separately() {
        let mut req = chunk(CHUNK_BYTES);
        req.meta.snapshot_id.clear();
        let len = encode(&req).unwrap().unwrap().len() - CHUNK_BYTES - 1;
        req.meta.snapshot_id = "a".repeat(MAX_HEADER_BYTES - len);
        let frame = encode(&req).unwrap().unwrap();
        assert_eq!(frame.len(), MAX_FRAME_BYTES);
        assert_eq!(decode(&frame), Some(req.clone()));
        req.meta.snapshot_id.push('x');
        assert!(encode(&req).unwrap().is_none());

        let mut small = encode(&chunk(1)).unwrap().unwrap();
        small.splice(
            ..0,
            std::iter::repeat_n(b' ', MAX_HEADER_BYTES + 1 - (small.len() - 2)),
        );
        assert!(small.len() < MAX_FRAME_BYTES);
        assert!(decode(&small).is_none());
    }
}
