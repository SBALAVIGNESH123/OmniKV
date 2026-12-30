use super::{EmbeddedError, MANIFEST_FILE, WAL_FILE, valid_name};
use crate::{MANIFEST_FORMAT_VERSION_EMBEDDED_NAMESPACES as FORMAT, OmniKV, WriteBatch};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

// Adjacent ranges. '!' cannot occur in a validated namespace.
pub(super) const LEGACY: &str = "__omnikv_ns:";
pub(super) const PREFIX: &str = "__omnikv_ns;";
pub(super) const RESERVED_END: &str = "__omnikv_ns<";
const READY: &str = "v2";
const MIGRATION_REQUIRED: &str = "legacy embedded namespaces require migration with open_upgrading or a plan (see docs/embedded-api.md)";

fn error(message: &str) -> EmbeddedError {
    EmbeddedError::Storage(message.into())
}

fn marker(db: &OmniKV) -> Result<Option<String>, EmbeddedError> {
    let Some((key, value)) = db.scan_prefix_limit(PREFIX, db.get_seq(), 1)?.pop() else {
        return Ok(None);
    };
    if db.load_roots().manifest.format_version < FORMAT || key != PREFIX {
        return Err(error("raw key conflicts with the embedded namespace range"));
    }
    Ok(Some(value))
}

pub(super) fn check_open(db: &OmniKV) -> Result<bool, EmbeddedError> {
    if !db.scan_prefix_limit(LEGACY, db.get_seq(), 1)?.is_empty() {
        return Err(error(MIGRATION_REQUIRED));
    }
    match marker(db)?.as_deref() {
        None => Ok(false),
        Some(READY) => Ok(true),
        Some(_) => Err(error(
            "incomplete or unknown embedded namespace format, check the migration plan",
        )),
    }
}

fn write_marker(db: &OmniKV, state: &str) -> Result<(), EmbeddedError> {
    let mut batch = WriteBatch::new();
    batch.set(PREFIX, state.into())?;
    db.require_manifest_version(FORMAT)?;
    db.commit_batch(&batch)?;
    Ok(())
}

pub(super) fn activate(db: &OmniKV) -> Result<(), EmbeddedError> {
    write_marker(db, READY)
}

/// Complete list of legacy namespaces and explicit (legacy suffix, owner) decisions.
#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct NamespacePlan {
    /// Every namespace used in this database, including retired names.
    pub namespaces: Vec<String>,
    /// Each suffix excludes the physical prefix `__omnikv_ns:`.
    #[serde(default)]
    pub owners: Vec<(String, String)>,
}

struct Owners<'a> {
    names: BTreeSet<&'a str>,
    decisions: BTreeMap<&'a str, &'a str>,
}

impl<'a> Owners<'a> {
    fn new(plan: &'a NamespacePlan) -> Result<Self, EmbeddedError> {
        let mut names = BTreeSet::new();
        for name in &plan.namespaces {
            if !valid_name(name) {
                return Err(EmbeddedError::InvalidNamespace(name.clone()));
            }
            if !names.insert(name.as_str()) {
                return Err(error("duplicate namespace in migration plan"));
            }
        }
        if names.is_empty() {
            return Err(error("migration requires a complete namespace list"));
        }
        let mut decisions = BTreeMap::new();
        for (suffix, owner) in &plan.owners {
            if !names.contains(owner.as_str()) || application_key(suffix, owner).is_none() {
                return Err(error("invalid owner in migration plan"));
            }
            if decisions.insert(suffix.as_str(), owner.as_str()).is_some() {
                return Err(error("duplicate ownership decision in migration plan"));
            }
        }
        Ok(Self { names, decisions })
    }

    fn destination(&self, source: &str) -> Result<String, EmbeddedError> {
        let suffix = source
            .strip_prefix(LEGACY)
            .ok_or_else(|| error("invalid legacy key"))?;
        if let Some(owner) = self.decisions.get(suffix)
            && let Some(key) = application_key(suffix, owner)
        {
            return Ok(format!("{PREFIX}{owner}!{key}"));
        }
        // An incomplete inventory must never make an ambiguous key look unique.
        let mut candidates = suffix
            .match_indices(':')
            .filter(|(i, _)| *i > 0 && *i + 1 < suffix.len())
            .map(|(i, _)| (&suffix[..i], &suffix[i + 1..]))
            .take_while(|(name, _)| valid_name(name));
        let Some((name, key)) = candidates.next() else {
            return Err(error(&format!(
                "no namespace matches legacy suffix {suffix:?}"
            )));
        };
        if candidates.next().is_some() {
            return Err(error(&format!(
                "ambiguous legacy suffix {suffix:?}, specify its owner"
            )));
        }
        if !self.names.is_empty() && !self.names.contains(name) {
            return Err(error(&format!("undeclared namespace {name:?}")));
        }
        Ok(format!("{PREFIX}{name}!{key}"))
    }
}

fn application_key<'a>(suffix: &'a str, name: &str) -> Option<&'a str> {
    suffix
        .strip_prefix(name)?
        .strip_prefix(':')
        .filter(|key| !key.is_empty())
}

fn open_existing(dir: &Path) -> Result<Arc<OmniKV>, EmbeddedError> {
    let manifest = dir.join(MANIFEST_FILE);
    if !manifest.is_file() {
        return Err(error("expected an existing embedded manifest.json"));
    }
    let wal = dir.join(WAL_FILE);
    Ok(OmniKV::open(
        manifest
            .to_str()
            .ok_or_else(|| error("invalid manifest path"))?,
        wal.to_str().ok_or_else(|| error("invalid WAL path"))?,
    )?)
}

pub(super) fn upgrade_unique(db: &Arc<OmniKV>, apply: bool) -> Result<usize, EmbeddedError> {
    let owners = Owners {
        names: BTreeSet::new(),
        decisions: BTreeMap::new(),
    };
    owners.run(db, "migrating:auto-v2", apply)
}

impl NamespacePlan {
    /// Restore a backup for inspection in a new directory. Never overwrite an existing path.
    pub fn stage_backup(
        archive: &Path,
        target: &Path,
        passphrase: Option<&str>,
    ) -> Result<(), EmbeddedError> {
        let archive = archive
            .to_str()
            .ok_or_else(|| error("invalid archive path"))?;
        let dir = target
            .to_str()
            .ok_or_else(|| error("invalid target path"))?;
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder
            .create(target)
            .map_err(|e| EmbeddedError::Io(format!("create fresh target: {e}")))?;
        let result = match passphrase {
            Some(pass) => super::restore_encrypted_backup(archive, dir, pass),
            None => super::restore_backup(archive, dir),
        };
        result.map_err(|err| {
            // Never recursively delete a published generation or another writer's files.
            match std::fs::remove_dir(target) {
                Ok(()) => EmbeddedError::Backup(err),
                Err(cleanup) => EmbeddedError::Backup(format!(
                    "{err}. Check {} before retrying ({cleanup})",
                    target.display()
                )),
            }
        })
    }

    /// Check or migrate a standalone store when every live legacy row has one valid split.
    /// Never run on a Raft replica, even when stopped.
    pub fn migrate_unique(dir: &Path, apply: bool) -> Result<usize, EmbeddedError> {
        upgrade_unique(&open_existing(dir)?, apply)
    }

    /// Export retained versions newest first. Stop at deletion, expiry or the readable floor.
    /// Output includes values. Discard partial output on error.
    pub fn export_history(
        dir: &Path,
        suffix: &str,
        mut out: impl Write,
    ) -> Result<usize, EmbeddedError> {
        let source = format!("{LEGACY}{suffix}");
        if source.len() > crate::MAX_KEY_SIZE
            || !suffix
                .match_indices(':')
                .any(|(i, _)| i + 1 < suffix.len() && valid_name(&suffix[..i]))
        {
            return Err(error("invalid legacy namespace suffix"));
        }
        let db = open_existing(dir)?;
        let floor = db.load_roots().manifest.read_seq_floor;
        let snapshot = db.local_snapshot_guard()?;
        let mut at = snapshot.sequence();
        let mut count = 0;
        while at >= floor {
            let Some((sequence, value, expires_at)) = db.find_version_with_expiry(&source, at)?
            else {
                break;
            };
            // The floor bounds the read request. Its visible row can be older.
            let row = serde_json::json!({
                "suffix": suffix, "sequence": sequence, "expires_at": expires_at, "value": value
            });
            serde_json::to_writer(&mut out, &row).map_err(|e| EmbeddedError::Io(e.to_string()))?;
            out.write_all(b"\n")
                .map_err(|e| EmbeddedError::Io(e.to_string()))?;
            count += 1;
            let Some(previous) = sequence.checked_sub(1) else {
                break;
            };
            at = previous;
        }
        out.flush().map_err(|e| EmbeddedError::Io(e.to_string()))?;
        Ok(count)
    }

    fn pending_marker(&self) -> Result<String, EmbeddedError> {
        use base64::{Engine, engine::general_purpose::STANDARD};
        use sha2::{Digest, Sha256};
        let bytes = serde_json::to_vec(self).map_err(|e| error(&e.to_string()))?;
        Ok(format!(
            "migrating:{}",
            STANDARD.encode(Sha256::digest(bytes))
        ))
    }

    /// Check every live legacy row. With `apply`, move rows in atomic batches.
    /// Only for standalone stores. Never run on a stopped or live Raft replica.
    /// Stop other users and back up the directory before applying. To resume
    /// an interrupted migration, supply the same plan, including list order.
    pub fn migrate(&self, dir: &Path, apply: bool) -> Result<usize, EmbeddedError> {
        let owners = Owners::new(self)?;
        owners.run(&open_existing(dir)?, &self.pending_marker()?, apply)
    }
}

impl Owners<'_> {
    fn run(&self, db: &Arc<OmniKV>, pending: &str, apply: bool) -> Result<usize, EmbeddedError> {
        super::require_standalone(db)?;
        let state = marker(db)?;
        if let Some(value) = &state
            && value != READY
            && value != pending
        {
            return Err(error(
                "different migration plan or unknown namespace format",
            ));
        }

        let snapshot = db.local_snapshot_guard()?;
        let seq = snapshot.sequence();
        let mut cursor = db.prefix_cursor(LEGACY, seq)?;
        let mut count = 0;
        while let Some((key, value, _)) = cursor.try_next_with_expiry(db)? {
            let dest = self.destination(&key)?;
            if value.len() > crate::MAX_VALUE_SIZE || dest.len() > crate::MAX_KEY_SIZE {
                return Err(error("legacy record exceeds the storage limits"));
            }
            if db.has_retained_version(&dest, seq)? {
                return Err(error(
                    "namespace migration conflicts with an existing destination version",
                ));
            }
            count += 1;
        }
        if !apply || (count == 0 && state.as_deref() != Some(pending)) {
            return Ok(count);
        }
        let trigger = db.compaction_policy()?.l0_compaction_trigger;
        if db.sstable_count() >= trigger {
            db.compact_l0_to_l1()?;
        }
        if state.as_deref() != Some(pending) {
            write_marker(db, pending)?;
            crate::failpoints::maybe_fail("namespaces::after_pending_marker")
                .map_err(|e| EmbeddedError::Io(e.to_string()))?;
        }
        cursor.reset();
        let commit = |batch: &WriteBatch| -> Result<(), EmbeddedError> {
            db.commit_batch(batch)?;
            crate::failpoints::maybe_fail("namespaces::after_batch_commit")
                .map_err(|e| EmbeddedError::Io(e.to_string()))
        };
        let mut batch = WriteBatch::new();
        let mut bytes = 0;
        while let Some((key, value, expiry)) = cursor.try_next_with_expiry(db)? {
            let dest = self.destination(&key)?;
            bytes += key.len() + dest.len() + value.len();
            batch.set_with_expiry(&dest, value, expiry)?;
            batch.delete(&key)?;
            if batch.op_count() >= 512 || bytes >= 8 * 1024 * 1024 {
                commit(&batch)?;
                batch = WriteBatch::new();
                bytes = 0;
                if db.memtable_size() >= 65_536 {
                    db.compact_sstables()?;
                    if db.sstable_count() >= trigger {
                        db.compact_l0_to_l1()?;
                    }
                }
            }
        }
        if !batch.is_empty() {
            commit(&batch)?;
        }
        drop(snapshot);
        if !db.scan_prefix_limit(LEGACY, db.get_seq(), 1)?.is_empty() {
            return Err(error("legacy rows remain, resume the migration"));
        }
        activate(db)?;
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owners_distinguish_separators_from_colons_inside_application_keys() {
        let mut plan = NamespacePlan {
            namespaces: vec!["a".into(), ":".into()],
            owners: vec![],
        };
        let inventory = Owners::new(&plan).unwrap();
        for (raw, dest) in [("a:x/y:k", "a!x/y:k"), ("a:k:", "a!k:"), ("::k", ":!k")] {
            assert_eq!(
                inventory.destination(&format!("{LEGACY}{raw}")).unwrap(),
                format!("{PREFIX}{dest}")
            );
        }
        for raw in ["a:x:k", "a::k", "b:k", "a:", ":", ":k", "a"] {
            assert!(inventory.destination(&format!("{LEGACY}{raw}")).is_err());
        }
        plan.owners.push(("a:x:k".into(), "a:x".into()));
        assert!(Owners::new(&plan).is_err());
        plan.namespaces.push("a:x".into());
        assert!(Owners::new(&plan).is_ok());
        plan.owners.push(("a:x:k".into(), "a".into()));
        assert!(Owners::new(&plan).is_err());
    }

    #[test]
    fn automatic_upgrade_resumes_only_its_own_batches() {
        let dir = tempfile::tempdir().unwrap();
        let db = OmniKV::open(
            dir.path().join(MANIFEST_FILE).to_str().unwrap(),
            dir.path().join(WAL_FILE).to_str().unwrap(),
        )
        .unwrap();
        write_marker(&db, "migrating:auto-v2").unwrap();
        let mut batch = WriteBatch::new();
        batch.set("__omnikv_ns;a!one", "first".into()).unwrap();
        batch.set("__omnikv_ns:a:two", "second".into()).unwrap();
        db.commit_batch(&batch).unwrap();
        drop(db);
        let manual = NamespacePlan {
            namespaces: vec!["a".into()],
            owners: vec![],
        };
        assert!(manual.migrate(dir.path(), true).is_err());
        assert_eq!(NamespacePlan::migrate_unique(dir.path(), true).unwrap(), 1);
        let db = open_existing(dir.path()).unwrap();
        assert!(check_open(&db).unwrap());
        assert_eq!(
            db.find_latest_internal("__omnikv_ns;a!one")
                .unwrap()
                .as_deref(),
            Some("first")
        );
        assert_eq!(
            db.find_latest_internal("__omnikv_ns;a!two")
                .unwrap()
                .as_deref(),
            Some("second")
        );
    }

    #[test]
    fn interrupted_migration_requires_the_same_plan_and_preserves_absolute_expiry() {
        let dir = tempfile::tempdir().unwrap();
        let open = || {
            OmniKV::open(
                dir.path().join(MANIFEST_FILE).to_str().unwrap(),
                dir.path().join(WAL_FILE).to_str().unwrap(),
            )
            .unwrap()
        };
        let plan = NamespacePlan {
            namespaces: vec!["a".into()],
            owners: vec![],
        };
        let db = open();
        write_marker(&db, &plan.pending_marker().unwrap()).unwrap();
        let mut batch = WriteBatch::new();
        batch.set("__omnikv_ns;a!moved", "ok".into()).unwrap();
        batch
            .set_with_expiry("__omnikv_ns:a:ttl", "live".into(), 4_102_444_800)
            .unwrap();
        db.commit_batch(&batch).unwrap();
        drop(db);
        let changed = NamespacePlan {
            namespaces: vec!["a".into(), "b".into()],
            owners: vec![],
        };
        assert!(changed.migrate(dir.path(), true).is_err());
        assert!(NamespacePlan::migrate_unique(dir.path(), true).is_err());
        assert_eq!(plan.migrate(dir.path(), true).unwrap(), 1);
        let db = open();
        let mut cursor = db.prefix_cursor("__omnikv_ns;a!", db.get_seq()).unwrap();
        assert_eq!(
            cursor.try_next_with_expiry(&db).unwrap(),
            Some(("__omnikv_ns;a!moved".into(), "ok".into(), 0))
        );
        assert_eq!(
            cursor.try_next_with_expiry(&db).unwrap(),
            Some(("__omnikv_ns;a!ttl".into(), "live".into(), 4_102_444_800))
        );
        drop(cursor);
        write_marker(&db, &plan.pending_marker().unwrap()).unwrap();
        assert!(check_open(&db).is_err());
        drop(db);
        assert_eq!(plan.migrate(dir.path(), true).unwrap(), 0);
        assert!(check_open(&open()).unwrap());
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn resume_after_committed_batch_exit() {
        const DIR: &str = "OMNIKV_NAMESPACE_CRASH_DIR";
        const EXIT: i32 = 73;
        const ROWS: usize = 257;
        let plan = NamespacePlan {
            namespaces: vec!["a".into()],
            owners: vec![],
        };
        if let Some(dir) = std::env::var_os(DIR) {
            let registry = crate::failpoints::FailRegistry::new();
            for point in [
                "namespaces::after_pending_marker",
                "namespaces::after_batch_commit",
            ] {
                registry.set_hook(point, || std::process::exit(EXIT));
            }
            plan.migrate(Path::new(&dir), true).unwrap();
            panic!("migration returned without hitting the failure point");
        }

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let db = OmniKV::open(
            path.join(MANIFEST_FILE).to_str().unwrap(),
            path.join(WAL_FILE).to_str().unwrap(),
        )
        .unwrap();
        let expiry = |i: usize| if i == 0 { 0 } else { 4_102_444_800 + i as u64 };
        let mut batch = WriteBatch::new();
        for i in 0..ROWS {
            batch
                .set_with_expiry(
                    &format!("{LEGACY}a:{i:03}"),
                    format!("value-{i}"),
                    expiry(i),
                )
                .unwrap();
        }
        db.commit_batch(&batch).unwrap();
        drop(db);

        let verify = |moved: usize, expected_marker: &str| {
            let db = open_existing(path).unwrap();
            assert_eq!(marker(&db).unwrap().as_deref(), Some(expected_marker));
            assert_eq!(check_open(&db).is_ok(), expected_marker == READY);
            let rows = db
                .scan_prefix_limit("__omnikv_ns", db.get_seq(), ROWS + 2)
                .unwrap();
            assert_eq!(rows.len(), ROWS + 1);
            let read = |key: &str| {
                db.find_version_with_expiry(key, db.get_seq())
                    .unwrap()
                    .map(|(_, value, expires)| (value, expires))
            };
            for i in 0..ROWS {
                let old = read(&format!("{LEGACY}a:{i:03}"));
                let new = read(&format!("{PREFIX}a!{i:03}"));
                let row = Some((format!("value-{i}"), expiry(i)));
                let expected = if i < moved { (None, row) } else { (row, None) };
                assert_eq!((old, new), expected, "row {i}");
            }
        };
        let changed = NamespacePlan {
            namespaces: vec!["a".into(), "b".into()],
            owners: vec![],
        };
        for moved in [0, 256, ROWS] {
            let mut child = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "embedded::namespaces::tests::resume_after_committed_batch_exit",
                ])
                .env(DIR, path)
                .spawn()
                .unwrap();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
            let status = loop {
                if let Some(status) = child.try_wait().unwrap() {
                    break status;
                }
                if std::time::Instant::now() >= deadline {
                    child.kill().unwrap();
                    child.wait().unwrap();
                    panic!("migration child timed out after {moved} rows");
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            };
            assert_eq!(status.code(), Some(EXIT));
            verify(moved, &plan.pending_marker().unwrap());
            assert!(
                changed
                    .migrate(path, true)
                    .unwrap_err()
                    .to_string()
                    .contains("different migration plan")
            );
        }
        assert_eq!(plan.migrate(path, true).unwrap(), 0);
        verify(ROWS, READY);
    }
}
