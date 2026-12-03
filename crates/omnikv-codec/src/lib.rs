//! Pure-Rust, zero-`unsafe` storage binary codec and framing validators shared
//! between `omnikv-engine` and bounded Kani formal verification harnesses.

#![forbid(unsafe_code)]

use std::ops::Range;

/// Maximum key size representable in `OmniRecord` (`u16` length prefix).
pub const MAX_KEY_SIZE: usize = u16::MAX as usize;
/// Maximum uncompressed value payload size (10 MiB).
pub const MAX_VALUE_SIZE: usize = 10 * 1024 * 1024;
/// Upper bound on on-disk encoded payload bytes (2× `MAX_VALUE_SIZE`).
pub const MAX_ENCODED_VALUE_SIZE: u64 = (MAX_VALUE_SIZE as u64).saturating_mul(2);
/// High-bit flag in `OmniRecord::length` indicating an uncompressed payload.
pub const UNCOMPRESSED_FLAG: u64 = 1 << 63;
/// Maximum number of records accepted in a single WAL batch.
pub const MAX_WAL_BATCH_RECORDS: usize = 100_000;
/// Minimum encoded byte length of a single `OmniRecord` (zero-length key).
pub const MIN_ENCODED_RECORD_BYTES: usize = 42;
/// 8-byte trailer magic for v2 `SSTables`.
pub const SSTABLE_FOOTER_MAGIC: &[u8; 8] = b"OMNIV2**";

/// Canonical 24-byte empty `OMNIV2**` `SSTable` image.
#[must_use]
pub const fn empty_sstable_bytes() -> [u8; 24] {
    let mut bytes = [0u8; 24];
    bytes[16] = b'O';
    bytes[17] = b'M';
    bytes[18] = b'N';
    bytes[19] = b'I';
    bytes[20] = b'V';
    bytes[21] = b'2';
    bytes[22] = b'*';
    bytes[23] = b'*';
    bytes
}

#[inline]
const fn ieee_crc32_step_bit(crc: u32) -> u32 {
    let mask = (crc & 1).wrapping_neg();
    (crc >> 1) ^ (0xEDB8_8320 & mask)
}

#[inline]
const fn ieee_crc32_step_byte(mut crc: u32, byte: u8) -> u32 {
    crc ^= byte as u32;
    // Fully unrolled 8-bit branchless GF(2) IEEE 802.3 CRC-32 step (polynomial
    // 0xEDB8_8320). Pure straight-line bitwise ops avoid both 256-entry lookup
    // multiplexers and inner loop unwinding in CBMC symbolic verification.
    crc = ieee_crc32_step_bit(crc);
    crc = ieee_crc32_step_bit(crc);
    crc = ieee_crc32_step_bit(crc);
    crc = ieee_crc32_step_bit(crc);
    crc = ieee_crc32_step_bit(crc);
    crc = ieee_crc32_step_bit(crc);
    crc = ieee_crc32_step_bit(crc);
    ieee_crc32_step_bit(crc)
}

/// Pure-Rust IEEE 802.3 CRC-32 reference implementation.
///
/// Used under `cfg(kani)` so symbolic model checking avoids CPUID/SIMD
/// intrinsics and table muxes, and cross-checked bit-for-bit against
/// `crc32fast` in unit tests.
#[must_use]
pub fn ieee_crc32_reference(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &byte in data {
        crc = ieee_crc32_step_byte(crc, byte);
    }
    !crc
}

/// Computes IEEE 802.3 CRC-32 over a sequence of byte slices.
#[cfg(not(kani))]
fn crc32_slices(slices: &[&[u8]]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    for slice in slices {
        hasher.update(slice);
    }
    hasher.finalize()
}

/// Computes IEEE 802.3 CRC-32 over a sequence of byte slices without SIMD/CPUID
/// intrinsics or 256-entry table multiplexers when running under Kani.
#[cfg(kani)]
fn crc32_slices(slices: &[&[u8]]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for slice in slices {
        for &byte in *slice {
            crc = ieee_crc32_step_byte(crc, byte);
        }
    }
    !crc
}

/// On-disk record framing used across both WAL batches and `SSTable` data blocks.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct OmniRecord {
    pub seq: u64,
    pub key: Vec<u8>,
    pub offset: u64,
    pub length: u64,
    pub crc32: u32,
    pub payload_crc32: u32,
    pub expiry: u64,
}

impl OmniRecord {
    /// Builds a record and computes its self-describing IEEE CRC-32 checksum.
    #[must_use]
    pub fn new(
        seq: u64,
        key: Vec<u8>,
        offset: u64,
        length: u64,
        payload_crc32: u32,
        expiry: u64,
    ) -> Self {
        let mut rec = Self {
            seq,
            key,
            offset,
            length,
            crc32: 0,
            payload_crc32,
            expiry,
        };
        rec.crc32 = rec.compute_crc();
        rec
    }

    /// Builds a record after checking that `key.len() <= MAX_KEY_SIZE`.
    ///
    /// # Errors
    ///
    /// Returns a static diagnostic if `key.len()` cannot fit in the `u16` wire
    /// length prefix.
    pub fn try_new(
        seq: u64,
        key: Vec<u8>,
        offset: u64,
        length: u64,
        payload_crc32: u32,
        expiry: u64,
    ) -> Result<Self, &'static str> {
        if key.len() > MAX_KEY_SIZE {
            return Err("OmniRecord key length exceeds MAX_KEY_SIZE (u16::MAX)");
        }
        Ok(Self::new(seq, key, offset, length, payload_crc32, expiry))
    }

    /// Computes the IEEE CRC-32 covering every metadata field and key byte.
    #[must_use]
    #[allow(clippy::cast_possible_truncation)]
    pub fn compute_crc(&self) -> u32 {
        let seq_bytes = self.seq.to_le_bytes();
        let key_len_bytes = (self.key.len() as u16).to_le_bytes();
        let offset_bytes = self.offset.to_le_bytes();
        let length_bytes = self.length.to_le_bytes();
        let payload_crc_bytes = self.payload_crc32.to_le_bytes();
        let expiry_bytes = self.expiry.to_le_bytes();
        crc32_slices(&[
            &seq_bytes,
            &key_len_bytes,
            &self.key,
            &offset_bytes,
            &length_bytes,
            &payload_crc_bytes,
            &expiry_bytes,
        ])
    }

    /// Returns `true` when the stored CRC-32 matches the recomputed checksum.
    #[must_use]
    pub fn is_valid(&self) -> bool {
        self.crc32 == self.compute_crc()
    }

    /// Checked serialization that rejects keys larger than [`MAX_KEY_SIZE`]
    /// before allocating or writing any bytes.
    ///
    /// Encoding for keys up to and including [`MAX_KEY_SIZE`] is byte-identical
    /// to [`Self::encode`].
    ///
    /// # Errors
    ///
    /// Returns a static diagnostic if `self.key.len() > MAX_KEY_SIZE`.
    pub fn try_encode(&self) -> Result<Vec<u8>, &'static str> {
        let key_len = u16::try_from(self.key.len())
            .map_err(|_| "OmniRecord key length exceeds MAX_KEY_SIZE (u16::MAX)")?;
        let mut buf = vec![0u8; MIN_ENCODED_RECORD_BYTES + self.key.len()];
        buf[0..8].copy_from_slice(&self.seq.to_le_bytes());
        buf[8..10].copy_from_slice(&key_len.to_le_bytes());
        let off = 10 + self.key.len();
        buf[10..off].copy_from_slice(&self.key);
        buf[off..off + 8].copy_from_slice(&self.offset.to_le_bytes());
        buf[off + 8..off + 16].copy_from_slice(&self.length.to_le_bytes());
        buf[off + 16..off + 20].copy_from_slice(&self.payload_crc32.to_le_bytes());
        buf[off + 20..off + 28].copy_from_slice(&self.expiry.to_le_bytes());
        buf[off + 28..off + 32].copy_from_slice(&self.crc32.to_le_bytes());
        Ok(buf)
    }

    /// Serializes this record into its canonical little-endian binary frame.
    ///
    /// Deprecated: prefer [`Self::try_encode`] so keys exceeding
    /// [`MAX_KEY_SIZE`] fail closed instead of silently truncating the 16-bit
    /// key length prefix.
    #[deprecated(
        note = "use try_encode() so keys exceeding MAX_KEY_SIZE fail closed instead of silently truncating"
    )]
    #[must_use]
    #[allow(clippy::cast_possible_truncation)]
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = vec![0u8; MIN_ENCODED_RECORD_BYTES + self.key.len()];
        buf[0..8].copy_from_slice(&self.seq.to_le_bytes());
        buf[8..10].copy_from_slice(&(self.key.len() as u16).to_le_bytes());
        let off = 10 + self.key.len();
        buf[10..off].copy_from_slice(&self.key);
        buf[off..off + 8].copy_from_slice(&self.offset.to_le_bytes());
        buf[off + 8..off + 16].copy_from_slice(&self.length.to_le_bytes());
        buf[off + 16..off + 20].copy_from_slice(&self.payload_crc32.to_le_bytes());
        buf[off + 20..off + 28].copy_from_slice(&self.expiry.to_le_bytes());
        buf[off + 28..off + 32].copy_from_slice(&self.crc32.to_le_bytes());
        buf
    }

    /// Decodes a single `OmniRecord` frame without verifying its CRC-32.
    ///
    /// Returns `Some((record, bytes_consumed))` if `buf` holds a complete frame,
    /// or `None` if truncated.
    #[must_use]
    pub fn decode_frame_unchecked(buf: &[u8]) -> Option<(Self, usize)> {
        if buf.len() < MIN_ENCODED_RECORD_BYTES {
            return None;
        }
        let key_len = usize::from(u16::from_le_bytes([buf[8], buf[9]]));
        let total_len = MIN_ENCODED_RECORD_BYTES.checked_add(key_len)?;
        if buf.len() < total_len {
            return None;
        }

        let seq = u64::from_le_bytes([
            buf[0], buf[1], buf[2], buf[3], buf[4], buf[5], buf[6], buf[7],
        ]);
        let key = buf[10..10 + key_len].to_vec();
        let off = 10 + key_len;
        let offset = u64::from_le_bytes([
            buf[off],
            buf[off + 1],
            buf[off + 2],
            buf[off + 3],
            buf[off + 4],
            buf[off + 5],
            buf[off + 6],
            buf[off + 7],
        ]);
        let length = u64::from_le_bytes([
            buf[off + 8],
            buf[off + 9],
            buf[off + 10],
            buf[off + 11],
            buf[off + 12],
            buf[off + 13],
            buf[off + 14],
            buf[off + 15],
        ]);
        let payload_crc32 =
            u32::from_le_bytes([buf[off + 16], buf[off + 17], buf[off + 18], buf[off + 19]]);
        let expiry = u64::from_le_bytes([
            buf[off + 20],
            buf[off + 21],
            buf[off + 22],
            buf[off + 23],
            buf[off + 24],
            buf[off + 25],
            buf[off + 26],
            buf[off + 27],
        ]);
        let crc32 =
            u32::from_le_bytes([buf[off + 28], buf[off + 29], buf[off + 30], buf[off + 31]]);
        let rec = Self {
            seq,
            key,
            offset,
            length,
            crc32,
            payload_crc32,
            expiry,
        };
        Some((rec, total_len))
    }

    /// Decodes a single `OmniRecord` frame and verifies its IEEE CRC-32 checksum.
    #[must_use]
    pub fn decode(buf: &[u8]) -> Option<(Self, usize)> {
        let (rec, total_len) = Self::decode_frame_unchecked(buf)?;
        if !rec.is_valid() {
            return None;
        }
        Some((rec, total_len))
    }
}

/// Validated `OMNIV2**` `SSTable` footer and sparse-index layout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedSstableLayout {
    pub data_end: usize,
    pub index_entries: Vec<(Range<usize>, usize)>,
}

/// Strictly validates an `OMNIV2**` `SSTable` trailer and sparse index.
///
/// Invokes `on_entry(key_range, block_offset, total_entries)` for each
/// validated sparse-index entry without forcing callers to allocate a `Vec`.
///
/// # Errors
///
/// Returns a static diagnostic describing the structural violation.
pub fn validate_strict_sstable_layout_with<FEntry>(
    data: &[u8],
    allow_legacy_zero_base: bool,
    mut on_entry: FEntry,
) -> Result<usize, &'static str>
where
    FEntry: FnMut(Range<usize>, usize, usize),
{
    let has_v2_magic = data.len() >= 16
        && u64::from_le_bytes([
            data[data.len() - 8],
            data[data.len() - 7],
            data[data.len() - 6],
            data[data.len() - 5],
            data[data.len() - 4],
            data[data.len() - 3],
            data[data.len() - 2],
            data[data.len() - 1],
        ]) == u64::from_le_bytes(*SSTABLE_FOOTER_MAGIC);
    if has_v2_magic {
        if data.len() < 24 {
            return Err("corrupt SSTable trailer: OMNIV2 file shorter than 24-byte minimum");
        }
        let footer_off = data.len() - 16;
        let index_offset_u64 = u64::from_le_bytes([
            data[footer_off],
            data[footer_off + 1],
            data[footer_off + 2],
            data[footer_off + 3],
            data[footer_off + 4],
            data[footer_off + 5],
            data[footer_off + 6],
            data[footer_off + 7],
        ]);
        let index_offset = usize::try_from(index_offset_u64)
            .map_err(|_| "corrupt SSTable trailer: OMNIV2 index offset overflow")?;
        if index_offset > data.len() - 24 {
            return Err("corrupt SSTable trailer: invalid OMNIV2 index offset");
        }

        let index_data = &data[index_offset..footer_off];
        let num_entries_u64 = u64::from_le_bytes([
            index_data[0],
            index_data[1],
            index_data[2],
            index_data[3],
            index_data[4],
            index_data[5],
            index_data[6],
            index_data[7],
        ]);
        let num_entries = usize::try_from(num_entries_u64)
            .map_err(|_| "corrupt SSTable sparse index: entry count overflow")?;

        if index_offset == 0 {
            if num_entries != 0 || data.len() != 24 {
                return Err("corrupt SSTable trailer: zero index offset on non-empty table");
            }
            return Ok(0);
        }
        if num_entries == 0 {
            return Err("corrupt SSTable sparse index: non-empty table has zero index entries");
        }

        // Each sparse index entry is at least 10 bytes (2-byte key_len + 8-byte offset).
        let max_possible_entries = (index_data.len() - 8) / 10;
        if num_entries > max_possible_entries {
            return Err("corrupt SSTable sparse index: declared entry count exceeds index bounds");
        }

        validate_sstable_sparse_index_with(
            data,
            index_offset,
            index_data,
            num_entries,
            &mut on_entry,
        )?;
        return Ok(index_offset);
    }

    if allow_legacy_zero_base && data.len() == 4096 && data.iter().all(|&b| b == 0) {
        return Ok(0);
    }

    Err("corrupt SSTable: missing OMNIV2** footer magic")
}

/// Strictly parses and validates an `OMNIV2**` `SSTable` trailer and sparse index.
///
/// Enforces:
/// - 24-byte minimum length when `OMNIV2**` magic is present.
/// - When `index_offset == 0`, requires `num_entries == 0 && data.len() == 24`.
/// - When `index_offset > 0`, requires `num_entries >= 1`, exact consumption of
///   `index_offset..data.len() - 16`, `entries[0].1 == 0`, strictly increasing
///   offsets `< index_offset`, and non-decreasing index keys.
/// - Accepts a 4096-byte all-zero placeholder only when `allow_legacy_zero_base`
///   is `true`.
///
/// # Errors
///
/// Returns a static diagnostic describing the structural violation.
pub fn parse_strict_sstable_layout(
    data: &[u8],
    allow_legacy_zero_base: bool,
) -> Result<ValidatedSstableLayout, &'static str> {
    let mut index_entries = Vec::new();
    let data_end = validate_strict_sstable_layout_with(
        data,
        allow_legacy_zero_base,
        |key_range, entry_offset, total_entries| {
            if index_entries.is_empty() {
                index_entries.reserve_exact(total_entries);
            }
            index_entries.push((key_range, entry_offset));
        },
    )?;
    Ok(ValidatedSstableLayout {
        data_end,
        index_entries,
    })
}

fn validate_sstable_sparse_index_with<FEntry>(
    data: &[u8],
    index_offset: usize,
    index_data: &[u8],
    num_entries: usize,
    on_entry: &mut FEntry,
) -> Result<(), &'static str>
where
    FEntry: FnMut(Range<usize>, usize, usize),
{
    let mut curr = 8usize;
    let mut prev_offset: Option<usize> = None;
    let mut prev_key: Option<&[u8]> = None;

    for i in 0..num_entries {
        if curr + 2 > index_data.len() {
            return Err("corrupt SSTable sparse index: truncated key length");
        }
        let key_len = usize::from(u16::from_le_bytes([index_data[curr], index_data[curr + 1]]));
        curr += 2;
        let Some(entry_end) = curr.checked_add(key_len).and_then(|v| v.checked_add(8)) else {
            return Err("corrupt SSTable sparse index: entry length overflow");
        };
        if entry_end > index_data.len() {
            return Err("corrupt SSTable sparse index: truncated entry");
        }
        let key_start = index_offset + curr;
        let key_end = key_start + key_len;
        let key = &data[key_start..key_end];
        curr += key_len;
        let entry_offset_u64 = u64::from_le_bytes([
            index_data[curr],
            index_data[curr + 1],
            index_data[curr + 2],
            index_data[curr + 3],
            index_data[curr + 4],
            index_data[curr + 5],
            index_data[curr + 6],
            index_data[curr + 7],
        ]);
        let entry_offset = usize::try_from(entry_offset_u64)
            .map_err(|_| "corrupt SSTable sparse index: block offset overflow")?;
        curr += 8;

        if entry_offset >= index_offset {
            return Err("corrupt SSTable sparse index: block offset outside data section");
        }
        if i == 0 {
            if entry_offset != 0 {
                return Err("corrupt SSTable sparse index: first block offset must be 0");
            }
        } else {
            if prev_offset.is_some_and(|prev| entry_offset <= prev) {
                return Err("corrupt SSTable sparse index: block offsets not strictly increasing");
            }
            if prev_key.is_some_and(|prev| key < prev) {
                return Err("corrupt SSTable sparse index: index keys out of order");
            }
        }
        prev_offset = Some(entry_offset);
        prev_key = Some(key);
        on_entry(key_start..key_end, entry_offset, num_entries);
    }

    if curr != index_data.len() {
        return Err("corrupt SSTable sparse index: trailing unparsed bytes");
    }

    Ok(())
}

/// Validated heap payload pointer classification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeapPointerSlice {
    /// Deletion tombstone (`length == 0`); no heap bytes referenced.
    Tombstone,
    /// Uncompressed empty string (`length == UNCOMPRESSED_FLAG`); no heap bytes referenced.
    EmptyUncompressed,
    /// Non-empty heap payload within `[offset, offset + raw_len) <= heap_len`.
    Range {
        offset: u64,
        raw_len: u64,
        is_uncompressed: bool,
    },
}

/// Validates a record's `(offset, length_with_flag)` heap pointer against `heap_len`.
///
/// # Errors
///
/// Returns a static diagnostic if the length violates encoding bounds or
/// overflows / exceeds `heap_len`.
pub const fn validate_heap_pointer_bounds(
    offset: u64,
    length_with_flag: u64,
    heap_len: u64,
) -> Result<HeapPointerSlice, &'static str> {
    if length_with_flag == 0 {
        return Ok(HeapPointerSlice::Tombstone);
    }
    let is_uncompressed = (length_with_flag & UNCOMPRESSED_FLAG) != 0;
    let raw_len = length_with_flag & !UNCOMPRESSED_FLAG;
    if is_uncompressed && raw_len == 0 {
        return Ok(HeapPointerSlice::EmptyUncompressed);
    }
    if !is_uncompressed && raw_len < 4 {
        return Err("corrupt heap record: missing LZ4 size prefix");
    }
    let max_len = if is_uncompressed {
        MAX_VALUE_SIZE as u64
    } else {
        MAX_ENCODED_VALUE_SIZE
    };
    if raw_len > max_len {
        return Err(if is_uncompressed {
            "corrupt heap record: uncompressed length exceeds maximum"
        } else {
            "corrupt heap record: encoded length exceeds maximum"
        });
    }
    let Some(end) = offset.checked_add(raw_len) else {
        return Err("corrupt heap pointer: offset + length overflow");
    };
    if end > heap_len {
        return Err("corrupt heap pointer: range exceeds heap file size");
    }
    Ok(HeapPointerSlice::Range {
        offset,
        raw_len,
        is_uncompressed,
    })
}

/// Checked MVCC sequence allocation for a batch of `num_records` records plus
/// its trailing `__COMMIT_MARKER__`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SeqAllocation {
    pub base_seq: u64,
    pub commit_marker_seq: u64,
    pub next_seq: u64,
}

/// Computes `(base_seq, commit_marker_seq, next_seq)` without overflowing `u64`.
#[must_use]
pub const fn checked_seq_allocation(cur_seq: u64, num_records: u64) -> Option<SeqAllocation> {
    let Some(delta) = num_records.checked_add(1) else {
        return None;
    };
    let Some(next_seq) = cur_seq.checked_add(delta) else {
        return None;
    };
    let commit_marker_seq = cur_seq + num_records;
    Some(SeqAllocation {
        base_seq: cur_seq,
        commit_marker_seq,
        next_seq,
    })
}

/// Parsed WAL batch framing header and safe preallocation bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalBatchHeader {
    pub record_count: usize,
    pub prealloc_capacity: usize,
}

/// Parses the 4-byte record-count header of a WAL batch and computes a safe
/// preallocation hint bounded by the physically remaining bytes in `buf`.
#[must_use]
pub const fn parse_wal_batch_header(buf: &[u8]) -> Option<WalBatchHeader> {
    if buf.len() < 4 {
        return None;
    }
    let count = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    if count == 0 || count > MAX_WAL_BATCH_RECORDS {
        return None;
    }
    let remaining = buf.len() - 4;
    let max_fit = remaining / MIN_ENCODED_RECORD_BYTES;
    let prealloc_capacity = if count < max_fit { count } else { max_fit };
    Some(WalBatchHeader {
        record_count: count,
        prealloc_capacity,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reference_crc32_matches_crc32fast_across_payloads() {
        let samples: [&[u8]; 5] = [
            b"",
            b"a",
            b"123456789",
            b"OmniKV deterministic storage codec proof",
            &[0xA5u8; 4096],
        ];
        for sample in samples {
            assert_eq!(ieee_crc32_reference(sample), crc32fast::hash(sample));
        }
    }

    #[test]
    fn omni_record_roundtrip_and_single_bit_flip_detection() {
        let rec = OmniRecord::new(
            42,
            b"alpha".to_vec(),
            128,
            64 | UNCOMPRESSED_FLAG,
            0x1234,
            999,
        );
        let encoded = rec.try_encode().expect("valid test key");
        assert_eq!(OmniRecord::decode(&encoded), Some((rec, encoded.len())));
        for prefix in 0..encoded.len() {
            assert_eq!(OmniRecord::decode(&encoded[..prefix]), None);
        }
        for byte_idx in 0..encoded.len() {
            for bit in 0..8u8 {
                let mut flipped = encoded.clone();
                flipped[byte_idx] ^= 1 << bit;
                assert_eq!(
                    OmniRecord::decode(&flipped),
                    None,
                    "single bit flip at byte {byte_idx} bit {bit} must fail CRC"
                );
            }
        }
        let empty_key = OmniRecord::new(1, Vec::new(), 0, UNCOMPRESSED_FLAG, 0, 0);
        let empty_encoded = empty_key.try_encode().expect("empty test key");
        assert_eq!(empty_encoded.len(), MIN_ENCODED_RECORD_BYTES);
        assert_eq!(
            OmniRecord::decode(&empty_encoded),
            Some((empty_key, MIN_ENCODED_RECORD_BYTES))
        );
    }

    fn build_v2_sstable(data_len: usize, entries: &[(&[u8], u64)]) -> Vec<u8> {
        let mut buf = vec![0x5Au8; data_len];
        let index_offset = buf.len() as u64;
        buf.extend_from_slice(&(entries.len() as u64).to_le_bytes());
        for (key, off) in entries {
            let key_len = u16::try_from(key.len()).expect("test key fits u16");
            buf.extend_from_slice(&key_len.to_le_bytes());
            buf.extend_from_slice(key);
            buf.extend_from_slice(&off.to_le_bytes());
        }
        buf.extend_from_slice(&index_offset.to_le_bytes());
        buf.extend_from_slice(SSTABLE_FOOTER_MAGIC);
        buf
    }

    #[test]
    fn sstable_layout_parser_validates_entries_ordering_and_legacy_zero_base() {
        // Valid multi-entry table (including equal adjacent keys, 0-byte key at
        // exact 10B/entry bound, 260B key exercising high byte of `key_len`,
        // and multi-byte offsets so every index byte is non-zero).
        let long_key = vec![b'k'; 260];
        let valid = build_v2_sstable(
            300,
            &[(b"", 0), (b"alpha", 1), (&long_key, 257), (&long_key, 299)],
        );
        let parsed = parse_strict_sstable_layout(&valid, false).expect("valid 4-entry table");
        assert_eq!(parsed.data_end, 300);
        assert_eq!(parsed.index_entries.len(), 4);
        assert_eq!(&valid[parsed.index_entries[0].0.clone()], b"");
        assert_eq!(parsed.index_entries[0].1, 0);
        assert_eq!(&valid[parsed.index_entries[1].0.clone()], b"alpha");
        assert_eq!(parsed.index_entries[1].1, 1);
        assert_eq!(
            &valid[parsed.index_entries[2].0.clone()],
            long_key.as_slice()
        );
        assert_eq!(parsed.index_entries[2].1, 257);
        assert_eq!(
            &valid[parsed.index_entries[3].0.clone()],
            long_key.as_slice()
        );
        assert_eq!(parsed.index_entries[3].1, 299);

        // Exact max_possible_entries density (0-byte keys -> 10 bytes per entry).
        let dense = build_v2_sstable(4, &[(b"", 0), (b"", 2)]);
        let dense_parsed = parse_strict_sstable_layout(&dense, false).expect("dense 0-byte keys");
        assert_eq!(dense_parsed.index_entries.len(), 2);

        // Non-zero bytes immediately preceding footer_off catch footer `+` -> `-` index mutants.
        let mut nonzero_before_footer = build_v2_sstable(300, &[(b"a", 0), (b"z", 299)]);
        let nbf_off = nonzero_before_footer.len() - 16;
        nonzero_before_footer[nbf_off - 6..nbf_off].fill(0xAA);
        assert!(parse_strict_sstable_layout(&nonzero_before_footer, false).is_err());

        // Short (<24B) table with valid footer magic, and missing magic.
        let mut short_magic = vec![0u8; 16];
        short_magic[8..16].copy_from_slice(SSTABLE_FOOTER_MAGIC);
        assert!(parse_strict_sstable_layout(&short_magic, false).is_err());
        assert!(parse_strict_sstable_layout(&[0u8; 24], false).is_err());

        // Zero index offset requires num_entries == 0 AND exact 24B length.
        let mut zero_nonzero_count = empty_sstable_bytes();
        zero_nonzero_count[0] = 1;
        assert!(parse_strict_sstable_layout(&zero_nonzero_count, false).is_err());
        let mut zero_extra_byte = vec![0u8; 25];
        zero_extra_byte[17..25].copy_from_slice(SSTABLE_FOOTER_MAGIC);
        assert!(parse_strict_sstable_layout(&zero_extra_byte, false).is_err());

        // Non-empty data section with zero entries or oversized entry count.
        assert!(parse_strict_sstable_layout(&build_v2_sstable(4, &[]), false).is_err());
        let mut bad_count = build_v2_sstable(4, &[(b"a", 0)]);
        bad_count[4..12].copy_from_slice(&2u64.to_le_bytes());
        let bad_count_err = parse_strict_sstable_layout(&bad_count, false)
            .expect_err("oversized entry count must fail pre-allocation bound");
        assert!(bad_count_err.contains("declared entry count exceeds index bounds"));

        // Truncated 1-byte remainder before key_len of second entry (curr + 2 > index_data.len()).
        // Use a 9-byte first key so 20 entry bytes remain after `num_entries`,
        // passing the `num_entries * 10` pre-allocation guard and reaching the
        // second entry's key-length parser directly.
        let mut trunc_second_keylen = build_v2_sstable(4, &[(b"123456789", 0), (b"b", 1)]);
        let cut = trunc_second_keylen.len() - 16;
        trunc_second_keylen.drain((cut - 10)..cut);
        let new_footer = trunc_second_keylen.len() - 16;
        trunc_second_keylen[new_footer..new_footer + 8].copy_from_slice(&4u64.to_le_bytes());
        let trunc_err = parse_strict_sstable_layout(&trunc_second_keylen, false)
            .expect_err("truncated second key length must fail closed");
        assert!(
            trunc_err.contains("truncated key length"),
            "expected truncated key length error, got: {trunc_err}"
        );

        // Every high byte in footer `index_offset` and entry `entry_offset` must be parsed.
        for shift in (8..64).step_by(8) {
            let mut bad_idx = valid.clone();
            let f_off = bad_idx.len() - 16;
            bad_idx[f_off..f_off + 8].copy_from_slice(&(1u64 << shift).to_le_bytes());
            assert!(parse_strict_sstable_layout(&bad_idx, false).is_err());

            let bad_entry = build_v2_sstable(4, &[(b"a", 0), (b"b", 1u64 << shift)]);
            assert!(parse_strict_sstable_layout(&bad_entry, false).is_err());
        }

        // First offset != 0, offset >= index_offset, non-increasing offsets, out-of-order keys.
        assert!(parse_strict_sstable_layout(&build_v2_sstable(10, &[(b"a", 1)]), false).is_err());
        assert!(parse_strict_sstable_layout(&build_v2_sstable(10, &[(b"a", 10)]), false).is_err());
        assert!(
            parse_strict_sstable_layout(&build_v2_sstable(10, &[(b"a", 0), (b"b", 0)]), false)
                .is_err()
        );
        assert!(
            parse_strict_sstable_layout(&build_v2_sstable(10, &[(b"b", 0), (b"a", 1)]), false)
                .is_err()
        );

        // Truncated sparse index and trailing unparsed bytes.
        let mut trailing = build_v2_sstable(4, &[(b"a", 0)]);
        let f_off = trailing.len() - 16;
        trailing.insert(f_off, 0xFF);
        assert!(parse_strict_sstable_layout(&trailing, false).is_err());
        let mut trunc_key = build_v2_sstable(4, &[(b"abcd", 0)]);
        trunc_key[12..14].copy_from_slice(&20u16.to_le_bytes());
        assert!(parse_strict_sstable_layout(&trunc_key, false).is_err());

        // Legacy 4096-byte zero base allowed iff `allow_legacy_zero_base && len == 4096 && all 0`.
        let zeros = vec![0u8; 4096];
        let legacy = parse_strict_sstable_layout(&zeros, true).expect("legacy zero base");
        assert_eq!(legacy.data_end, 0);
        assert!(parse_strict_sstable_layout(&zeros, false).is_err());
        assert!(parse_strict_sstable_layout(&vec![0u8; 4095], true).is_err());
        let mut nonzero = zeros;
        nonzero[4095] = 1;
        assert!(parse_strict_sstable_layout(&nonzero, true).is_err());
    }

    #[test]
    fn heap_pointer_and_wal_header_exact_boundaries() {
        assert_eq!(MAX_VALUE_SIZE, 10_485_760);
        assert_eq!(MAX_ENCODED_VALUE_SIZE, 20_971_520);

        // Compressed min (4B) and uncompressed 1B (<4B allowed when uncompressed).
        assert_eq!(
            validate_heap_pointer_bounds(10, 4, 14),
            Ok(HeapPointerSlice::Range {
                offset: 10,
                raw_len: 4,
                is_uncompressed: false,
            })
        );
        assert!(validate_heap_pointer_bounds(10, 4, 13).is_err());
        assert_eq!(
            validate_heap_pointer_bounds(0, 1 | UNCOMPRESSED_FLAG, 1),
            Ok(HeapPointerSlice::Range {
                offset: 0,
                raw_len: 1,
                is_uncompressed: true,
            })
        );
        let max_uncompressed = MAX_VALUE_SIZE as u64;
        assert!(
            validate_heap_pointer_bounds(0, max_uncompressed | UNCOMPRESSED_FLAG, max_uncompressed)
                .is_ok()
        );
        assert!(
            validate_heap_pointer_bounds(
                0,
                (max_uncompressed + 1) | UNCOMPRESSED_FLAG,
                max_uncompressed + 1
            )
            .is_err()
        );
        assert!(
            validate_heap_pointer_bounds(0, MAX_ENCODED_VALUE_SIZE, MAX_ENCODED_VALUE_SIZE).is_ok()
        );
        assert!(
            validate_heap_pointer_bounds(0, MAX_ENCODED_VALUE_SIZE + 1, MAX_ENCODED_VALUE_SIZE + 1)
                .is_err()
        );

        // WAL batch header exact boundaries.
        assert_eq!(parse_wal_batch_header(&[1, 0, 0]), None);
        assert_eq!(parse_wal_batch_header(&0u32.to_le_bytes()), None);
        assert_eq!(
            parse_wal_batch_header(
                &u32::try_from(MAX_WAL_BATCH_RECORDS + 1)
                    .expect("fits u32")
                    .to_le_bytes()
            ),
            None
        );
        let at_cap = parse_wal_batch_header(
            &u32::try_from(MAX_WAL_BATCH_RECORDS)
                .expect("fits u32")
                .to_le_bytes(),
        )
        .expect("exact MAX_WAL_BATCH_RECORDS header");
        assert_eq!(at_cap.record_count, MAX_WAL_BATCH_RECORDS);
        assert_eq!(at_cap.prealloc_capacity, 0);

        let mut almost_one_fit = vec![0u8; 4 + MIN_ENCODED_RECORD_BYTES - 1];
        almost_one_fit[0..4].copy_from_slice(&1u32.to_le_bytes());
        assert_eq!(
            parse_wal_batch_header(&almost_one_fit),
            Some(WalBatchHeader {
                record_count: 1,
                prealloc_capacity: 0,
            })
        );

        let mut two_fit = vec![0u8; 4 + 2 * MIN_ENCODED_RECORD_BYTES];
        two_fit[0..4].copy_from_slice(&1u32.to_le_bytes());
        assert_eq!(
            parse_wal_batch_header(&two_fit),
            Some(WalBatchHeader {
                record_count: 1,
                prealloc_capacity: 1,
            })
        );
        two_fit[0..4].copy_from_slice(&2u32.to_le_bytes());
        assert_eq!(
            parse_wal_batch_header(&two_fit),
            Some(WalBatchHeader {
                record_count: 2,
                prealloc_capacity: 2,
            })
        );
        two_fit[0..4].copy_from_slice(&5u32.to_le_bytes());
        assert_eq!(
            parse_wal_batch_header(&two_fit),
            Some(WalBatchHeader {
                record_count: 5,
                prealloc_capacity: 2,
            })
        );
    }

    #[test]
    fn empty_sstable_and_bounds_helpers_match_invariants() {
        let empty = empty_sstable_bytes();
        let layout = parse_strict_sstable_layout(&empty, false).expect("valid empty v2 table");
        assert_eq!(layout.data_end, 0);
        assert_eq!(layout.index_entries, Vec::new());

        assert_eq!(
            validate_heap_pointer_bounds(0, 0, 0),
            Ok(HeapPointerSlice::Tombstone)
        );
        assert_eq!(
            validate_heap_pointer_bounds(0, UNCOMPRESSED_FLAG, 0),
            Ok(HeapPointerSlice::EmptyUncompressed)
        );
        assert!(validate_heap_pointer_bounds(u64::MAX, 4 | UNCOMPRESSED_FLAG, u64::MAX).is_err());
        assert!(validate_heap_pointer_bounds(0, 3, 100).is_err());

        assert!(checked_seq_allocation(u64::MAX - 1, 1).is_none());
        let alloc = checked_seq_allocation(u64::MAX - 2, 1).expect("exact u64::MAX fit");
        assert_eq!(alloc.base_seq, u64::MAX - 2);
        assert_eq!(alloc.commit_marker_seq, u64::MAX - 1);
        assert_eq!(alloc.next_seq, u64::MAX);
    }
    #[test]
    fn try_encode_and_try_new_reject_oversized_keys_and_preserve_max_key_size() {
        let max_key = vec![b'x'; MAX_KEY_SIZE];
        let rec = OmniRecord::try_new(7, max_key, 64, 0x0C | UNCOMPRESSED_FLAG, 0xABCD, 0)
            .expect("MAX_KEY_SIZE key must be accepted");
        let checked = rec.try_encode().expect("MAX_KEY_SIZE try_encode succeeds");
        #[allow(deprecated)]
        let legacy = rec.encode();
        assert_eq!(checked, legacy);
        assert_eq!(OmniRecord::decode(&checked), Some((rec, checked.len())));

        let oversized_key = vec![b'y'; MAX_KEY_SIZE + 1];
        assert!(OmniRecord::try_new(8, oversized_key.clone(), 0, 0, 0, 0).is_err());
        let raw_oversized = OmniRecord {
            seq: 8,
            key: oversized_key,
            offset: 0,
            length: 0,
            crc32: 0,
            payload_crc32: 0,
            expiry: 0,
        };
        assert!(raw_oversized.try_encode().is_err());
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    fn verify_roundtrip_fixed_key<const K: usize>() {
        let raw_key: [u8; K] = kani::any();
        let rec = OmniRecord {
            seq: kani::any(),
            key: raw_key.to_vec(),
            offset: kani::any(),
            length: kani::any(),
            crc32: kani::any(),
            payload_crc32: kani::any(),
            expiry: kani::any(),
        };
        let encoded = match rec.try_encode() {
            Ok(bytes) => bytes,
            Err(_) => unreachable!("fixed key length K <= 8 must always fit MAX_KEY_SIZE"),
        };
        assert_eq!(encoded.len(), MIN_ENCODED_RECORD_BYTES + K);

        let decoded = OmniRecord::decode_frame_unchecked(&encoded);
        assert!(decoded.is_some());
        if let Some((out, consumed)) = decoded {
            assert_eq!(consumed, encoded.len());
            assert_eq!(out, rec);
        }

        // Any strict prefix is rejected.
        let prefix_len: usize = kani::any();
        kani::assume(prefix_len < encoded.len());
        assert!(OmniRecord::decode_frame_unchecked(&encoded[..prefix_len]).is_none());
    }

    #[kani::proof]
    #[kani::unwind(6)]
    fn proof_omni_record_encode_decode_roundtrip() {
        // Verify framing bijection for a symbolic non-empty key and every
        // unconstrained metadata field + strict truncation prefix.
        verify_roundtrip_fixed_key::<4>();
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn proof_omni_record_encode_decode_roundtrip_empty_key() {
        // Verify framing bijection at the zero-length key boundary.
        verify_roundtrip_fixed_key::<0>();
    }

    #[kani::proof]
    fn proof_crc32_gf2_linearity_and_single_bit_non_zero_syndrome() {
        // 1. Exact GF(2) linearity of the IEEE 802.3 CRC-32 byte step over all
        //    2^80 combinations of (crc1, crc2, b1, b2):
        //    step(c1 ^ c2, b1 ^ b2) == step(c1, b1) ^ step(c2, b2).
        let c1: u32 = kani::any();
        let c2: u32 = kani::any();
        let b1: u8 = kani::any();
        let b2: u8 = kani::any();
        assert_eq!(
            ieee_crc32_step_byte(c1 ^ c2, b1 ^ b2),
            ieee_crc32_step_byte(c1, b1) ^ ieee_crc32_step_byte(c2, b2)
        );

        // 2. Base case: injecting any single-bit error into a zero state
        //    produces a strictly non-zero syndrome.
        let bit_idx: u8 = kani::any();
        kani::assume(bit_idx < 8);
        assert_ne!(ieee_crc32_step_byte(0, 1u8 << bit_idx), 0);

        // 3. Inductive step: any non-zero syndrome remains strictly non-zero
        //    after stepping any subsequent zero-delta byte. Combined with (1)
        //    and (2), any single-bit flip in a payload of arbitrary length
        //    yields a non-zero CRC-32 difference.
        let state: u32 = kani::any();
        kani::assume(state != 0);
        assert_ne!(ieee_crc32_step_byte(state, 0), 0);
    }

    #[kani::proof]
    #[kani::unwind(12)]
    fn proof_omni_record_decode_frame_never_panics() {
        let len: usize = kani::any();
        kani::assume(len <= 50);
        let raw: [u8; 50] = kani::any();
        let slice = &raw[..len];

        if let Some((rec, consumed)) = OmniRecord::decode_frame_unchecked(slice) {
            assert_eq!(consumed, MIN_ENCODED_RECORD_BYTES + rec.key.len());
            assert!(consumed <= len);
        }
    }

    fn verify_sstable_layout_stream(slice: &[u8], allow_legacy: bool) {
        let mut entry_count = 0usize;
        let mut first_off: Option<usize> = None;
        let mut prev_off: Option<usize> = None;
        let mut prev_key: Option<Range<usize>> = None;
        let mut max_off = 0usize;

        if let Ok(data_end) =
            validate_strict_sstable_layout_with(slice, allow_legacy, |key_range, off, _total| {
                assert!(key_range.start <= key_range.end);
                assert!(key_range.end <= slice.len());
                if first_off.is_none() {
                    first_off = Some(off);
                }
                if let Some(p_off) = prev_off {
                    assert!(off > p_off);
                }
                let key_slice = &slice[key_range.clone()];
                if let Some(ref p_range) = prev_key {
                    assert!(key_slice >= &slice[p_range.clone()]);
                }
                prev_off = Some(off);
                prev_key = Some(key_range);
                if off > max_off {
                    max_off = off;
                }
                entry_count += 1;
            })
        {
            assert!(data_end <= slice.len());
            if data_end == 0 {
                assert_eq!(entry_count, 0);
            } else {
                assert!(entry_count >= 1);
                assert_eq!(first_off, Some(0));
                assert!(max_off < data_end);
            }
        }
    }

    #[kani::proof]
    #[kani::unwind(3)]
    fn proof_sstable_layout_parser_never_panics_and_enforces_invariants() {
        // Covers every truncated (<24B), empty (24B), corrupt, and 1-entry
        // OMNIV2** layout across all symbolic lengths `0..=36` and all bytes.
        let len: usize = kani::any();
        kani::assume(len <= 36);
        let raw: [u8; 36] = kani::any();
        let slice = &raw[..len];
        let allow_legacy: bool = kani::any();
        verify_sstable_layout_stream(slice, allow_legacy);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn proof_sstable_layout_parser_multi_entry_ordering() {
        // Covers 2-entry multi-block sparse indices (2B data + 8B count +
        // 2 * 11B entries + 16B footer = 48B) over fully symbolic bytes,
        // proving strictly increasing offsets and non-decreasing index keys.
        let mut raw: [u8; 48] = kani::any();
        raw[32..40].copy_from_slice(&2u64.to_le_bytes());
        raw[40..48].copy_from_slice(SSTABLE_FOOTER_MAGIC);
        verify_sstable_layout_stream(&raw, false);
    }

    #[kani::proof]
    fn proof_heap_pointer_bounds_never_overflows_or_reads_oob() {
        let offset: u64 = kani::any();
        let length_with_flag: u64 = kani::any();
        let heap_len: u64 = kani::any();

        match validate_heap_pointer_bounds(offset, length_with_flag, heap_len) {
            Ok(HeapPointerSlice::Tombstone) => {
                assert_eq!(length_with_flag, 0);
            }
            Ok(HeapPointerSlice::EmptyUncompressed) => {
                assert_eq!(length_with_flag, UNCOMPRESSED_FLAG);
            }
            Ok(HeapPointerSlice::Range {
                offset: out_off,
                raw_len,
                is_uncompressed,
            }) => {
                assert_eq!(out_off, offset);
                if is_uncompressed {
                    assert!(raw_len > 0);
                    assert!(raw_len <= MAX_VALUE_SIZE as u64);
                } else {
                    assert!(raw_len >= 4);
                    assert!(raw_len <= MAX_ENCODED_VALUE_SIZE);
                }
                let end = out_off.checked_add(raw_len);
                assert!(end.is_some());
                assert!(end.unwrap_or(u64::MAX) <= heap_len);
            }
            Err(_) => {}
        }
    }

    #[kani::proof]
    fn proof_seq_allocation_never_wraps_u64_max() {
        let cur_seq: u64 = kani::any();
        let num_records: u64 = kani::any();

        match checked_seq_allocation(cur_seq, num_records) {
            Some(alloc) => {
                assert_eq!(alloc.base_seq, cur_seq);
                assert!(alloc.commit_marker_seq >= alloc.base_seq);
                assert!(alloc.next_seq > alloc.commit_marker_seq);
                assert_eq!(alloc.commit_marker_seq - alloc.base_seq, num_records);
                assert_eq!(alloc.next_seq - alloc.commit_marker_seq, 1);
            }
            None => {
                let exact_fits = num_records
                    .checked_add(1)
                    .and_then(|d| cur_seq.checked_add(d))
                    .is_some();
                assert!(!exact_fits);
            }
        }
    }

    #[kani::proof]
    fn proof_wal_batch_header_never_panics_and_caps_prealloc() {
        let len: usize = kani::any();
        kani::assume(len <= 64);
        let raw: [u8; 64] = kani::any();
        let slice = &raw[..len];

        if let Some(header) = parse_wal_batch_header(slice) {
            assert!(len >= 4);
            assert!(header.record_count >= 1);
            assert!(header.record_count <= MAX_WAL_BATCH_RECORDS);
            assert!(header.prealloc_capacity <= header.record_count);
            assert!(header.prealloc_capacity <= (len - 4) / MIN_ENCODED_RECORD_BYTES);
        }
    }

    #[kani::proof]
    #[kani::unwind(16)]
    fn proof_omni_record_single_bit_flip_detected() {
        // End-to-end verification across all 46 * 8 = 368 bit positions of a
        // concrete framed `OmniRecord` (generalizing to arbitrary records via
        // `proof_crc32_gf2_linearity_and_single_bit_non_zero_syndrome`).
        let rec = OmniRecord::new(
            0x0123_4567_89AB_CDEF,
            vec![b'k', b'e', b'y', b'0'],
            0x1000,
            0x40 | UNCOMPRESSED_FLAG,
            0xDEAD_BEEF,
            0x0000_0001_0000_0000,
        );
        let mut encoded = rec.try_encode().expect("4-byte key fits MAX_KEY_SIZE");

        let byte_idx: usize = kani::any();
        let bit_idx: u8 = kani::any();
        kani::assume(byte_idx < encoded.len());
        kani::assume(bit_idx < 8);
        encoded[byte_idx] ^= 1u8 << bit_idx;
        // Any single bit flip either fails CRC-32 or alters `key_len` so the
        // frame no longer matches its exact byte boundary.
        assert!(!matches!(
            OmniRecord::decode(&encoded),
            Some((_, consumed)) if consumed == encoded.len()
        ));
    }
}
