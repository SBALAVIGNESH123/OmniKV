use super::{Collision, Source};
use crc32fast::Hasher;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Seek, Write};

type Entry = (Box<[u8]>, u64);

const FAN_IN: usize = 8;

pub struct KeyIndex {
    limit: usize,
    bytes: usize,
    entries: Vec<Entry>,
    runs: Vec<Run>,
}

impl KeyIndex {
    pub(super) const fn new(limit: usize) -> Self {
        Self {
            limit,
            bytes: 0,
            entries: Vec::new(),
            runs: Vec::new(),
        }
    }

    pub(super) fn push(&mut self, key: String, line: u64) -> io::Result<()> {
        let cost = size_of::<Entry>() + key.len();
        if self.bytes + cost > self.limit && !self.entries.is_empty() {
            self.spill()?;
        }
        self.entries
            .push((key.into_bytes().into_boxed_slice(), line));
        self.bytes += cost;
        Ok(())
    }

    fn spill(&mut self) -> io::Result<()> {
        self.entries.sort_unstable();
        let mut writer = RunWriter::new()?;
        for entry in self.entries.drain(..) {
            writer.append(&entry)?;
        }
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
        let mut first: Option<Entry> = None;
        let visit = |entry: Entry| {
            if let Some((key, line)) = &first
                && key == &entry.0
            {
                source.collisions += 1;
                let samples = &mut source.collision_samples;
                let pos = samples.partition_point(|s| s.duplicate_line < entry.1);
                if pos < 10 {
                    samples.insert(
                        pos,
                        Collision {
                            first_line: *line,
                            duplicate_line: entry.1,
                        },
                    );
                    samples.truncate(10);
                }
            } else {
                first = Some(entry);
            }
            Ok(())
        };

        if self.runs.is_empty() {
            self.entries.sort_unstable();
            self.entries.into_iter().try_for_each(visit)?;
        } else {
            if !self.entries.is_empty() {
                self.spill()?;
            }
            merge(self.runs, visit)?;
        }
        Ok(())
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
    use std::collections::HashMap;
    use std::io::SeekFrom;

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
            for (n, key) in data.iter().enumerate() {
                let line = 3 * n as u64 + 1;
                index.push(key.clone(), line)?;
                let first = *seen.entry(key).or_insert(line);
                if first != line {
                    expected.push((first, line));
                }
            }
            let mut source = Source::default();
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
            let mut index = KeyIndex::new(256);
            index.push("abc".into(), 1)?;
            index.spill()?;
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
