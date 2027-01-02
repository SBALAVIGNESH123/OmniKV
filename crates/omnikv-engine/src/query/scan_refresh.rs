use super::{CachedSample, PREFIX_BYTES, PREFIX_ROWS, TAIL_BYTES, TAIL_ROWS, TableSample};
use crate::{OmniKV, SampleChange, catalog::TableDef, volcano::check_query_deadline};

pub(super) const MAX_TAIL_KEY: usize = 256;

#[derive(Debug, Default, PartialEq)]
pub(super) struct SampleKeys {
    pub prefix: Vec<String>,
    pub last: String,
}

impl CachedSample {
    pub(super) fn changes(&self, table: &TableDef, seq: u64) -> Option<Vec<SampleChange>> {
        if self.seq == seq {
            return Some(Vec::new());
        }
        // Only a head sample can rule out newer versions in immutable layers.
        if !self.at_head || self.seq > seq || self.revision != 0 {
            return None;
        }
        self.roots
            .upgrade()?
            .prefix_changes(&table.row_prefix(), self.seq, seq)
    }

    pub(super) fn refresh(
        self,
        db: &OmniKV,
        changes: Vec<SampleChange>,
    ) -> Result<Option<TableSample>, String> {
        let Some(roots) = self.roots.upgrade() else {
            return Ok(None);
        };
        let mut sample = self.sample;
        let Some(mut keys) = sample.keys.take() else {
            return Ok(None);
        };
        let mut bytes: usize = keys
            .prefix
            .iter()
            .zip(&sample.prefix)
            .map(|(key, value)| key.len() + value.len())
            .sum();

        let scan_error = |err| {
            format!(
                "storage statistics scan failed for table '{}': {err}",
                self.table
            )
        };
        let mut remaining = PREFIX_BYTES as u64;
        for change in &changes {
            check_query_deadline()?;
            if !change
                .fits_budget(&roots, &mut remaining)
                .map_err(scan_error)?
            {
                return Ok(None);
            }
        }
        for change in changes {
            check_query_deadline()?;
            let (key, value) = change.read(db, &roots).map_err(scan_error)?;
            if key.contains(char::REPLACEMENT_CHARACTER) {
                return Ok(None);
            }
            let has_tail = !keys.last.is_empty();
            if has_tail && keys.prefix.last().is_some_and(|end| &key > end) {
                if key.len() > MAX_TAIL_KEY {
                    return Ok(None);
                }
                if key > keys.last {
                    if let Some(value) = value {
                        sample.tail.push(value, &key);
                        keys.last = key;
                        sample.row_count += 1;
                    }
                    continue;
                }
                // Interior inserts/deletes shift ordinal priorities. A wider value
                // can also change which rows fit in the reservoir.
                let Some(value) = value else { return Ok(None) };
                if sample.tail.slots != TAIL_ROWS
                    || value.len() > TAIL_BYTES / TAIL_ROWS
                    || !db
                        .sample_row_existed(&roots, &key, self.seq)
                        .map_err(scan_error)?
                {
                    return Ok(None);
                }
                let mut rows = std::mem::take(&mut sample.tail.rows).into_vec();
                if let Some(row) = rows.iter_mut().find(|row| row.key == key) {
                    row.value = value;
                }
                sample.tail.rows = rows.into();
                continue;
            }

            sample.prefix_checked.set(false);
            match (keys.prefix.binary_search(&key), value) {
                (Ok(i), Some(value)) => {
                    bytes -= sample.prefix[i].len();
                    bytes += value.len();
                    sample.prefix[i] = value;
                }
                (Err(_), None) => continue,
                _ if has_tail => return Ok(None),
                (Ok(i), None) => {
                    bytes -= key.len() + sample.prefix[i].len();
                    keys.prefix.remove(i);
                    sample.prefix.remove(i);
                    sample.row_count -= 1;
                }
                (Err(i), Some(value)) => {
                    bytes += key.len() + value.len();
                    keys.prefix.insert(i, key);
                    sample.prefix.insert(i, value);
                    sample.row_count += 1;
                }
            }
            if bytes > super::PREFIX_AND_TAIL_KEYS || sample.prefix.len() > PREFIX_ROWS {
                return Ok(None);
            }
        }
        if !keys.last.is_empty() && sample.prefix.len() < PREFIX_ROWS && bytes < PREFIX_BYTES {
            return Ok(None);
        }
        sample.keys = Some(keys);
        Ok(sample.fits_cache(bytes).then_some(sample))
    }
}

#[cfg(test)]
mod tests {
    use super::super::{SampleCache, tests::sample_fixture};
    use super::*;
    use crate::WriteBatch;

    fn check_at(db: &OmniKV, table: &TableDef, cache: &SampleCache, seq: u64, refreshes: usize) {
        let (expected, _) = TableSample::read(table, db, seq, 128, true, true).unwrap();
        TableSample::load(table, db, seq, 128, Some(cache), true, |sample| {
            assert_eq!(sample.row_count, expected.row_count);
            assert_eq!(sample.prefix, expected.prefix);
            assert_eq!(sample.keys, expected.keys);
            assert_eq!(sample.tail.seen, expected.tail.seen);
            assert_eq!(sample.tail.slots, expected.tail.slots);
            assert_eq!(sample.tail.rows.as_slice(), expected.tail.rows.as_slice());
            sample.estimate(table, None, &[], true, None)
        })
        .unwrap();
        assert_eq!(cache.refreshes.get(), refreshes);
    }

    fn check(db: &std::sync::Arc<OmniKV>, table: &TableDef, cache: &SampleCache, refreshes: usize) {
        let pin = db.snapshot_guard();
        check_at(db, table, cache, pin.sequence(), refreshes);
    }

    #[test]
    fn changed_keys_use_latest_visible_version_in_key_order() {
        let (db, table, _dir) = sample_fixture();
        let prefix = table.row_prefix();
        let cache = SampleCache::default();
        check(&db, &table, &cache, 0);
        for id in [8, 2, 5, 1, 3] {
            let mut batch = WriteBatch::new();
            batch
                .set(&format!("{prefix}{id}"), format!(r#"{{"id":"{id}"}}"#))
                .unwrap();
            db.commit_batch(&batch).unwrap();
        }
        let pin = db.snapshot_guard();
        let mut batch = WriteBatch::new();
        batch.delete(&format!("{prefix}2")).unwrap();
        batch
            .set(&format!("{prefix}3"), r#"{"id":"changed"}"#.into())
            .unwrap();
        db.commit_batch(&batch).unwrap();
        check_at(&db, &table, &cache, pin.sequence(), 1);
        // A sample behind the head cannot certify a second forward refresh.
        check(&db, &table, &cache, 1);
        for value in [None, Some("a"), Some("b"), None] {
            let mut batch = WriteBatch::new();
            let key = format!("{prefix}1");
            if let Some(value) = value {
                batch.set(&key, format!(r#"{{"id":"{value}"}}"#)).unwrap();
            } else {
                batch.delete(&key).unwrap();
            }
            db.commit_batch(&batch).unwrap();
        }
        check(&db, &table, &cache, 2);
        check_at(&db, &table, &cache, pin.sequence(), 2);
    }

    #[test]
    fn refresh_matches_full_scan_across_mixed_commits_and_flushes() {
        use rand::{RngExt, SeedableRng, rngs::SmallRng};
        let (db, table, _dir) = sample_fixture();
        let cache = SampleCache::default();
        let mut rng = SmallRng::seed_from_u64(283);
        let mut refreshes = 0;
        check(&db, &table, &cache, refreshes);
        for i in 1..=60 {
            let mut batch = WriteBatch::new();
            for _ in 0..rng.random_range(1..=10) {
                let key = format!("{}{}", table.row_prefix(), rng.random_range(1..=75));
                if rng.random_bool(0.3) {
                    batch.delete(&key).unwrap();
                } else {
                    batch.set(&key, format!(r#"{{"id":"{i}"}}"#)).unwrap();
                }
            }
            db.commit_batch(&batch).unwrap();
            if i % 15 == 0 {
                db.compact_sstables().unwrap();
            } else {
                refreshes += 1;
            }
            check(&db, &table, &cache, refreshes);
        }
    }

    #[test]
    fn appends_and_replacements_preserve_tail_priorities() {
        let (db, table, _dir) = sample_fixture();
        let cache = SampleCache::default();
        let prefix = table.row_prefix();
        let mut batch = WriteBatch::new();
        for id in 10000..13000 {
            batch
                .set(&format!("{prefix}{id}"), format!(r#"{{"id":"{id}"}}"#))
                .unwrap();
        }
        db.commit_batch(&batch).unwrap();
        db.compact_sstables().unwrap();
        check(&db, &table, &cache, 0);
        let retained = cache.entries.borrow()[0]
            .sample
            .tail
            .rows
            .peek()
            .unwrap()
            .key
            .clone();
        let mut batch = WriteBatch::new();
        for key in [retained, format!("{prefix}10001"), format!("{prefix}12222")] {
            batch.set(&key, r#"{"id":"edited"}"#.into()).unwrap();
        }
        db.commit_batch(&batch).unwrap();
        check(&db, &table, &cache, 1);
        for round in 0..4 {
            let mut batch = WriteBatch::new();
            for j in (0..32).rev() {
                let id = 13000 + round * 32 + j;
                batch
                    .set(&format!("{prefix}{id}"), format!(r#"{{"id":"{id}"}}"#))
                    .unwrap();
            }
            db.commit_batch(&batch).unwrap();
            check(&db, &table, &cache, round + 2);
        }
        let mut batch = WriteBatch::new();
        batch
            .set(&format!("{prefix}12222a"), r#"{"id":"middle"}"#.into())
            .unwrap();
        db.commit_batch(&batch).unwrap();
        check(&db, &table, &cache, 5);
        let mut batch = WriteBatch::new();
        batch.delete(&format!("{prefix}12222")).unwrap();
        db.commit_batch(&batch).unwrap();
        check(&db, &table, &cache, 5);
        let mut batch = WriteBatch::new();
        batch
            .set(
                &format!("{prefix}11999"),
                format!(r#"{{"id":"{}"}}"#, "x".repeat(1000)),
            )
            .unwrap();
        db.commit_batch(&batch).unwrap();
        check(&db, &table, &cache, 5);
        let mut batch = WriteBatch::new();
        batch
            .set(
                &format!("{prefix}19999"),
                format!(r#"{{"id":"{}"}}"#, "y".repeat(2000)),
            )
            .unwrap();
        db.commit_batch(&batch).unwrap();
        check(&db, &table, &cache, 6);
        let mut batch = WriteBatch::new();
        batch.delete(&format!("{prefix}10003")).unwrap();
        db.commit_batch(&batch).unwrap();
        check(&db, &table, &cache, 6);
    }

    #[tokio::test]
    async fn installed_snapshot_replaces_cached_statistics() {
        use crate::raft_storage::OmniRaftStorage;
        use openraft::{
            CommittedLeaderId, Entry, EntryPayload, LogId, RaftSnapshotBuilder, RaftStorage,
        };

        let (db, table, _dir) = sample_fixture();
        let (src, _, _src_dir) = sample_fixture();
        let cache = SampleCache::default();
        check(&db, &table, &cache, 0);
        let mut batch = WriteBatch::new();
        batch
            .set(&format!("{}2", table.row_prefix()), r#"{"id":"2"}"#.into())
            .unwrap();
        src.commit_batch(&batch).unwrap();
        let mut source = OmniRaftStorage::new(src);
        source
            .apply_to_state_machine(&[Entry {
                log_id: LogId::new(CommittedLeaderId::new(1, 1), 1),
                payload: EntryPayload::Blank,
            }])
            .await
            .unwrap();
        let snapshot = source.build_snapshot().await.unwrap();
        let mut replica = OmniRaftStorage::new(db.clone());
        replica
            .install_snapshot(&snapshot.meta, snapshot.snapshot)
            .await
            .unwrap();
        check(&db, &table, &cache, 0);
        assert_eq!(cache.entries.borrow()[0].sample.row_count, 2);
        assert_eq!(cache.hits.get(), 0);
    }

    #[test]
    fn crossing_the_byte_threshold_preserves_the_prefix_boundary() {
        let (db, table, _dir) = sample_fixture();
        let cache = SampleCache::default();
        let prefix = table.row_prefix();
        let mut batch = WriteBatch::new();
        for i in 1000..1400 {
            batch
                .set(
                    &format!("{prefix}{i}"),
                    format!(r#"{{"id":"{}"}}"#, "x".repeat(1010)),
                )
                .unwrap();
        }
        db.commit_batch(&batch).unwrap();
        check(&db, &table, &cache, 0);
        let (end, grow) = {
            let entries = cache.entries.borrow();
            let sample = &entries[0].sample;
            let keys = &sample.keys.as_ref().unwrap().prefix;
            let bytes: usize = keys
                .iter()
                .zip(&sample.prefix)
                .map(|(k, v)| k.len() + v.len())
                .sum();
            assert!(bytes > PREFIX_BYTES);
            let end = keys.last().unwrap();
            let final_row = end.len() + sample.prefix.last().unwrap().len();
            (end.clone(), PREFIX_BYTES - (bytes - final_row))
        };
        check(&db, &table, &cache, 0);
        assert_eq!(cache.hits.get(), 1);

        let mut batch = WriteBatch::new();
        batch
            .set(&end, format!(r#"{{"id":"{}"}}"#, "y".repeat(1010)))
            .unwrap();
        db.commit_batch(&batch).unwrap();
        check(&db, &table, &cache, 1);

        // Growing an earlier row can move the last prefix row into the tail.
        let mut batch = WriteBatch::new();
        batch
            .set(
                &format!("{prefix}1000"),
                format!(r#"{{"id":"{}"}}"#, "z".repeat(1010 + grow)),
            )
            .unwrap();
        db.commit_batch(&batch).unwrap();
        check(&db, &table, &cache, 1);
        assert_ne!(
            cache.entries.borrow()[0]
                .sample
                .keys
                .as_ref()
                .unwrap()
                .prefix
                .last(),
            Some(&end)
        );
    }

    #[test]
    fn oversized_batches_and_ttl_use_a_full_scan() {
        let (db, table, _dir) = sample_fixture();
        let cache = SampleCache::default();
        let prefix = table.row_prefix();
        check(&db, &table, &cache, 0);
        let mut batch = WriteBatch::new();
        batch
            .set(
                &format!("{prefix}{}", "k".repeat(16384)),
                r#"{"id":"long"}"#.into(),
            )
            .unwrap();
        db.commit_batch(&batch).unwrap();
        check(&db, &table, &cache, 0);
        let mut batch = WriteBatch::new();
        for i in 10..43 {
            batch
                .set(&format!("{prefix}{i}"), r#"{"id":"a"}"#.into())
                .unwrap();
        }
        db.commit_batch(&batch).unwrap();
        check(&db, &table, &cache, 0);
        let mut batch = WriteBatch::new();
        batch
            .set_with_ttl(&format!("{prefix}1"), r#"{"id":"ttl"}"#.into(), 3600)
            .unwrap();
        db.commit_batch(&batch).unwrap();
        check(&db, &table, &cache, 0);
        check(&db, &table, &cache, 0);
        assert_eq!(cache.hits.get(), 0);
    }

    #[test]
    fn failed_evaluation_discards_the_whole_refresh() {
        let (db, table, _dir) = sample_fixture();
        let cache = SampleCache::default();
        check(&db, &table, &cache, 0);
        let key = format!("{}2", table.row_prefix());
        let mut batch = WriteBatch::new();
        batch
            .set(
                &format!("{}1", table.row_prefix()),
                r#"{"id":"edited"}"#.into(),
            )
            .unwrap();
        batch.set(&key, "broken".into()).unwrap();
        db.commit_batch(&batch).unwrap();
        let pin = db.snapshot_guard();
        let result = TableSample::load(
            &table,
            &db,
            pin.sequence(),
            128,
            Some(&cache),
            true,
            |sample| sample.estimate(&table, None, &[], false, None),
        );
        assert!(matches!(result, Err(e) if e.contains("row decode failed")));
        assert!(cache.entries.borrow().is_empty());

        let mut batch = WriteBatch::new();
        batch.delete(&key).unwrap();
        db.commit_batch(&batch).unwrap();
        check(&db, &table, &cache, 1);
    }

    #[test]
    fn active_version_limit_includes_unchanged_rows() {
        let (db, table, _dir) = sample_fixture();
        let cache = SampleCache::default();
        let prefix = table.row_prefix();
        let mut batch = WriteBatch::new();
        for i in 2..=1023 {
            batch
                .set(&format!("{prefix}{i}"), r#"{"id":"a"}"#.into())
                .unwrap();
        }
        db.commit_batch(&batch).unwrap();
        check(&db, &table, &cache, 0);
        for id in ["b", "c"] {
            let mut batch = WriteBatch::new();
            batch
                .set(&format!("{prefix}1"), format!(r#"{{"id":"{id}"}}"#))
                .unwrap();
            db.commit_batch(&batch).unwrap();
            check(&db, &table, &cache, 1);
        }
    }

    #[test]
    fn compressed_appends_share_one_decoded_value_budget() {
        let (db, table, _dir) = sample_fixture();
        let cache = SampleCache::default();
        let prefix = table.row_prefix();
        let mut batch = WriteBatch::new();
        for i in 10000..11001 {
            batch
                .set(&format!("{prefix}{i}"), r#"{"id":"a"}"#.into())
                .unwrap();
        }
        db.commit_batch(&batch).unwrap();
        db.compact_sstables().unwrap();
        check(&db, &table, &cache, 0);
        for (id, extra) in [(12000, 0), (13000, 1)] {
            let mut batch = WriteBatch::new();
            for (key, len) in [(id, PREFIX_BYTES / 2), (id + 1, PREFIX_BYTES / 2 + extra)] {
                let value = format!(r#"{{"id":"{}"}}"#, "x".repeat(len - 9));
                assert_eq!(value.len(), len);
                batch.set(&format!("{prefix}{key}"), value).unwrap();
            }
            db.commit_batch(&batch).unwrap();
            check(&db, &table, &cache, 1);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn snapshot_waits_for_reserved_rows_before_refreshing() {
        use std::time::{Duration, Instant};
        let (db, table, _dir) = sample_fixture();
        let cache = SampleCache::default();
        check(&db, &table, &cache, 0);
        let before = db.get_seq();
        let key = format!("{}2", table.row_prefix());
        let mut batch = WriteBatch::new();
        batch.set(&key, r#"{"id":"2"}"#.into()).unwrap();
        std::thread::scope(|scope| {
            let heap = db.heap_file.lock().unwrap();
            let writer = scope.spawn(|| db.commit_batch(&batch).unwrap());
            let deadline = Instant::now() + Duration::from_secs(10);
            while db.get_seq() == before {
                assert!(
                    Instant::now() < deadline,
                    "writer did not reserve a sequence"
                );
                std::thread::yield_now();
            }
            assert_eq!(db.find(&key, db.get_seq() - 1).unwrap(), None);

            let reader_db = db.clone();
            let reader = scope.spawn(move || {
                let pin = reader_db.snapshot_guard();
                check_at(&reader_db, &table, &cache, pin.sequence(), 1);
                assert_eq!(cache.entries.borrow()[0].sample.row_count, 2);
                pin.sequence()
            });
            // On Linux a queued exclusive snapshot blocks new transition readers.
            while db.transition_guard.try_read().is_ok() {
                assert!(
                    !reader.is_finished() && Instant::now() < deadline,
                    "snapshot did not queue"
                );
                std::thread::yield_now();
            }
            drop(heap);
            assert_eq!(writer.join().unwrap(), reader.join().unwrap());
        });
    }

    #[test]
    fn backfill_during_refresh_discards_the_patch_and_rereads() {
        let (db, table, _dir) = sample_fixture();
        let cache = SampleCache::default();
        check(&db, &table, &cache, 0);
        let key = format!("{}2", table.row_prefix());
        let mut batch = WriteBatch::new();
        batch.set(&key, r#"{"id":"2"}"#.into()).unwrap();
        db.commit_batch(&batch).unwrap();
        let pin = db.snapshot_guard();
        let seq = pin.sequence();
        let writer = db.clone();
        cache.before_admission.replace(Some(Box::new(move || {
            writer
                .try_insert_replica_record(key.into_bytes(), seq, 0, 0, 0, 0)
                .unwrap();
        })));
        let stats = TableSample::load(&table, &db, seq, 128, Some(&cache), true, |sample| {
            sample.estimate(&table, None, &[], false, None)
        })
        .unwrap();
        assert_eq!(stats.row_count, 1);
        assert_eq!(cache.refreshes.get(), 1);
        assert!(cache.entries.borrow().is_empty());
        check(&db, &table, &cache, 1);
    }
}
