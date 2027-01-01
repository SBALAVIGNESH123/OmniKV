use super::{Collision, Source};
use crc32fast::Hasher;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Seek, Write};

type Entry = (Box<[u8]>, u64);

const FAN_IN: usize = 8;
const SAMPLE_LIMIT: usize = 10;
const PREFIX_BYTES: usize = 256 * 1024;

pub struct KeyIndex {
    limit: usize,
    bytes: usize,
    prefix: Option<HashMap<Box<[u8]>, u64>>,
    entries: Vec<Entry>,
    runs: Vec<Run>,
}

impl KeyIndex {
    pub(super) fn new(limit: usize) -> Self {
        Self {
            limit,
            bytes: 0,
            prefix: Some(HashMap::new()),
            entries: Vec::new(),
            runs: Vec::new(),
        }
    }

    pub(super) fn push(&mut self, key: String, line: u64, source: &mut Source) -> io::Result<()> {
        let cost = size_of::<Entry>() + key.len();
        if let Some(seen) = &mut self.prefix {
            if let Some(&first) = seen.get(key.as_bytes()) {
                source.collision(first, line);
                return Ok(());
            }
            if self.bytes + cost <= self.limit.min(PREFIX_BYTES) {
                seen.insert(key.into_bytes().into_boxed_slice(), line);
                self.bytes += cost;
                return Ok(());
            }
            // Only first occurrences enter the sorter. Earlier duplicates are already counted.
            self.entries
                .extend(self.prefix.take().into_iter().flatten());
        }
        if self.bytes + cost > self.limit && !self.entries.is_empty() {
            self.spill(source)?;
        }
        self.entries
            .push((key.into_bytes().into_boxed_slice(), line));
        self.bytes += cost;
        Ok(())
    }

    fn spill(&mut self, source: &mut Source) -> io::Result<()> {
        self.entries.sort_unstable();
        let mut writer = RunWriter::new()?;
        // Eleven earlier copies guarantee ten earlier duplicates, even across runs.
        for (i, entry) in self.entries.iter().enumerate() {
            if i > SAMPLE_LIMIT && self.entries[i - SAMPLE_LIMIT - 1].0 == entry.0 {
                source.collisions += 1;
            } else {
                writer.append(entry)?;
            }
        }
        self.entries.clear();
        self.bytes = 0;

        // Merge equal-sized groups as they fill to limit open files.
        let mut run = writer.finish(1)?;
        while self.runs.len() >= FAN_IN - 1
            && self.runs[self.runs.len() - (FAN_IN - 1)].chunks == run.chunks
        {
            let chunks = run.chunks * FAN_IN as u64;
            let mut group = self.runs.split_off(self.runs.len() - (FAN_IN - 1));
            group.push(run);
            let mut merged = RunWriter::new()?;
            merge(group, |entry| merged.append(&entry))?;
            run = merged.finish(chunks)?;
        }
        self.runs.push(run);
        Ok(())
    }

    pub(super) fn finish(mut self, source: &mut Source) -> io::Result<()> {
        if !self.runs.is_empty() && !self.entries.is_empty() {
            self.spill(source)?;
        }
        let mut first: Option<Entry> = None;
        let visit = |entry: Entry| {
            if let Some((key, line)) = &first
                && key == &entry.0
            {
                source.collision(*line, entry.1);
            } else {
                first = Some(entry);
            }
            Ok(())
        };

        if self.runs.is_empty() {
            self.entries.sort_unstable();
            self.entries.into_iter().try_for_each(visit)?;
        } else {
            merge(self.runs, visit)?;
        }
        Ok(())
    }
}

impl Source {
    fn collision(&mut self, first_line: u64, duplicate_line: u64) {
        self.collisions += 1;
        let samples = &mut self.collision_samples;
        let pos = samples.partition_point(|s| s.duplicate_line < duplicate_line);
        if pos < SAMPLE_LIMIT {
            samples.insert(
                pos,
                Collision {
                    first_line,
                    duplicate_line,
                },
            );
            samples.truncate(SAMPLE_LIMIT);
        }
    }
}

struct Run {
    file: File,
    rows: u64,
    checksum: u32,
    chunks: u64,
}

impl Run {
    fn reader(self) -> RunReader {
        RunReader {
            input: BufReader::new(self.file),
            remaining: self.rows,
            expected: self.checksum,
            hash: Hasher::new(),
        }
    }
}

fn merge(runs: Vec<Run>, mut visit: impl FnMut(Entry) -> io::Result<()>) -> io::Result<()> {
    let mut readers: Vec<_> = runs.into_iter().map(Run::reader).collect();
    let mut heads = BinaryHeap::new();
    for (i, reader) in readers.iter_mut().enumerate() {
        if let Some(entry) = reader.next_entry()? {
            heads.push(Reverse((entry, i)));
        }
    }
    while let Some(Reverse((entry, i))) = heads.pop() {
        visit(entry)?;
        if let Some(next) = readers[i].next_entry()? {
            heads.push(Reverse((next, i)));
        }
    }
    Ok(())
}

struct RunWriter {
    output: BufWriter<File>,
    rows: u64,
    hash: Hasher,
}

impl RunWriter {
    fn new() -> io::Result<Self> {
        Ok(Self {
            output: BufWriter::new(tempfile::tempfile()?),
            rows: 0,
            hash: Hasher::new(),
        })
    }

    fn append(&mut self, (key, line): &Entry) -> io::Result<()> {
        let len = u16::try_from(key.len()).map_err(io::Error::other)?;
        for bytes in [&len.to_le_bytes()[..], &line.to_le_bytes(), key.as_ref()] {
            self.output.write_all(bytes)?;
            self.hash.update(bytes);
        }
        self.rows += 1;
        Ok(())
    }

    fn finish(self, chunks: u64) -> io::Result<Run> {
        let mut file = self
            .output
            .into_inner()
            .map_err(io::IntoInnerError::into_error)?;
        file.rewind()?;
        Ok(Run {
            file,
            rows: self.rows,
            checksum: self.hash.finalize(),
            chunks,
        })
    }
}

struct RunReader {
    input: BufReader<File>,
    remaining: u64,
    expected: u32,
    hash: Hasher,
}

impl RunReader {
    fn next_entry(&mut self) -> io::Result<Option<Entry>> {
        if self.remaining == 0 {
            if self.hash.clone().finalize() != self.expected || self.input.read(&mut [0])? != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "corrupt replay key run",
                ));
            }
            return Ok(None);
        }
        let mut len = [0; 2];
        let mut line = [0; 8];
        self.input.read_exact(&mut len)?;
        self.input.read_exact(&mut line)?;
        let mut key = vec![0; usize::from(u16::from_le_bytes(len))].into_boxed_slice();
        self.input.read_exact(&mut key)?;
        self.hash.update(&len);
        self.hash.update(&line);
        self.hash.update(&key);
        self.remaining -= 1;
        Ok(Some((key, u64::from_le_bytes(line))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::io::SeekFrom;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(96))]
        #[test]
        fn chunks_match_first_occurrence_oracle(
            keys in prop::collection::vec(".{0,36}", 1..50),
            choices in prop::collection::vec(0usize..500, 1..180),
            limit in 32usize..2048,
            frequent in 0usize..10,
        ) {
            let mut index = KeyIndex::new(limit);
            let mut seen = HashMap::new();
            let mut collisions = Vec::new();
            let mut source = Source::default();
            for (offset, choice) in choices.into_iter().enumerate() {
                let key = &keys[if choice % 10 < frequent { 0 } else { choice % keys.len() }];
                let line = offset as u64 + 1;
                index.push(key.clone(), line, &mut source)?;
                let first = *seen.entry(key).or_insert(line);
                if first != line {
                    collisions.push((first, line));
                }
            }
            index.finish(&mut source)?;
            prop_assert_eq!(source.collisions, collisions.len() as u64);
            let samples: Vec<_> = source.collision_samples.into_iter()
                .map(|s| (s.first_line, s.duplicate_line)).collect();
            collisions.truncate(10);
            prop_assert_eq!(samples, collisions);
        }
    }

    #[test]
    fn spill_counts_late_repeats_without_storing_unsampled_copies() -> io::Result<()> {
        let mut index = KeyIndex::new(32 * (size_of::<Entry>() + 4));
        let mut source = Source::default();
        for n in 1..=64 {
            index.push(format!("{n:04}"), n, &mut source)?;
        }
        for n in 65..=128 {
            index.push("0002".into(), n, &mut source)?;
        }
        assert_eq!(index.runs.len(), 3);
        assert_eq!(index.runs[2].rows, 11);
        index.finish(&mut source)?;
        assert_eq!(source.collisions, 64);
        for (i, sample) in source.collision_samples.iter().enumerate() {
            assert_eq!(
                (sample.first_line, sample.duplicate_line),
                (2, 65 + i as u64)
            );
        }
        assert_eq!(source.collision_samples.len(), 10);
        Ok(())
    }

    #[test]
    fn repeated_prefix_keys_keep_the_first_line_across_spills() -> io::Result<()> {
        let mut index = KeyIndex::new(2 * (size_of::<Entry>() + 1));
        let mut source = Source::default();
        for (n, key) in ["b", "b", "a", "b", "z", "a", "b", "z"].iter().enumerate() {
            index.push((*key).to_owned(), n as u64 + 1, &mut source)?;
        }
        assert!(!index.runs.is_empty());
        index.finish(&mut source)?;
        assert_eq!(source.collisions, 5);
        let pairs: Vec<_> = source
            .collision_samples
            .iter()
            .map(|s| (s.first_line, s.duplicate_line))
            .collect();
        assert_eq!(pairs, [(1, 2), (1, 4), (3, 6), (1, 7), (5, 8)]);
        Ok(())
    }

    #[test]
    fn matches_input_order_reference_across_multiple_merge_levels() -> io::Result<()> {
        let mut data = vec![String::new(), "a\0b".into(), "λ".into(), "z".repeat(65_535)];
        for i in 0..239 {
            data.push(format!("{:02}", (i * 83) % 67));
        }
        data.extend_from_within(0..4);
        for limit in [1, 257, 4096, 1024 * 1024] {
            let mut index = KeyIndex::new(limit);
            let mut seen = HashMap::new();
            let mut expected = Vec::new();
            let mut source = Source::default();
            for (n, key) in data.iter().enumerate() {
                let line = 3 * n as u64 + 1;
                index.push(key.clone(), line, &mut source)?;
                let first = *seen.entry(key).or_insert(line);
                if first != line {
                    expected.push((first, line));
                }
            }
            index.finish(&mut source)?;
            assert_eq!(source.collisions, expected.len() as u64);
            let samples: Vec<_> = source
                .collision_samples
                .iter()
                .map(|s| (s.first_line, s.duplicate_line))
                .collect();
            assert_eq!(samples, &expected[..10]);
        }
        Ok(())
    }

    #[test]
    fn corrupt_truncated_or_extended_runs_fail_verification() -> io::Result<()> {
        for change in ["truncate", "extend", "change"] {
            let mut index = KeyIndex::new(1);
            index.push("abc".into(), 1, &mut Source::default())?;
            index.spill(&mut Source::default())?;
            let file = &mut index.runs[0].file;
            match change {
                "truncate" => file.set_len(12)?,
                "extend" => file.set_len(14)?,
                _ => {
                    file.seek(SeekFrom::End(-1))?;
                    file.write_all(b"d")?;
                    file.rewind()?;
                }
            }
            assert!(index.finish(&mut Source::default()).is_err());
        }
        Ok(())
    }
}
