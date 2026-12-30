use super::{EmbeddedError, MANIFEST_FILE, WAL_FILE, valid_name};
use crate::{MANIFEST_FORMAT_VERSION_EMBEDDED_NAMESPACES as FORMAT, OmniKV, WriteBatch};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

// Adjacent ranges. '!' cannot occur in a validated namespace.
pub(super) const LEGACY: &str = "__omnikv_ns:";
pub(super) const PREFIX: &str = "__omnikv_ns;";
pub(super) const RESERVED_END: &str = "__omnikv_ns<";
const READY: &str = "v2";
const MIGRATION_REQUIRED: &str =
    "legacy embedded namespaces require offline migration (see docs/embedded-api.md)";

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
        if !self.names.contains(name) {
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

impl NamespacePlan {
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
    /// Stop other users and back up the directory before applying. To resume
    /// an interrupted migration, supply the same plan, including list order.
    pub fn migrate(&self, dir: &Path, apply: bool) -> Result<usize, EmbeddedError> {
        let owners = Owners::new(self)?;
        let manifest = dir.join(MANIFEST_FILE);
        if !manifest.is_file() {
            return Err(error("expected an existing embedded manifest.json"));
        }
        let wal = dir.join(WAL_FILE);
        let db = OmniKV::open(
            manifest
                .to_str()
                .ok_or_else(|| error("invalid manifest path"))?,
            wal.to_str().ok_or_else(|| error("invalid WAL path"))?,
        )?;
        let pending = self.pending_marker()?;
        let state = marker(&db)?;
        if let Some(value) = &state
            && value != READY
            && value != &pending
        {
            return Err(error(
                "different migration plan or unknown namespace format",
            ));
        }

        let snapshot = db.local_snapshot_guard()?;
        let seq = snapshot.sequence();
        let mut cursor = db.prefix_cursor(LEGACY, seq)?;
        let mut count = 0;
        while let Some((key, value, _)) = cursor.try_next_with_expiry(&db)? {
            let dest = owners.destination(&key)?;
            if value.len() > crate::MAX_VALUE_SIZE || dest.len() > crate::MAX_KEY_SIZE {
                return Err(error("legacy record exceeds the storage limits"));
            }
            if db.find(&dest, seq)?.is_some() {
                return Err(error(
                    "namespace migration would overwrite a live destination",
                ));
            }
            count += 1;
        }
        if !apply || (count == 0 && state.as_deref() != Some(&pending)) {
            return Ok(count);
        }
        let trigger = db.compaction_policy()?.l0_compaction_trigger;
        if db.sstable_count() >= trigger {
            db.compact_l0_to_l1()?;
        }
        if state.as_deref() != Some(&pending) {
            write_marker(&db, &pending)?;
        }
        cursor.reset();
        let mut batch = WriteBatch::new();
        let mut bytes = 0;
        while let Some((key, value, expiry)) = cursor.try_next_with_expiry(&db)? {
            let dest = owners.destination(&key)?;
            bytes += key.len() + dest.len() + value.len();
            batch.set_with_expiry(&dest, value, expiry)?;
            batch.delete(&key)?;
            if batch.op_count() >= 512 || bytes >= 8 * 1024 * 1024 {
                db.commit_batch(&batch)?;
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
            db.commit_batch(&batch)?;
        }
        drop(snapshot);
        if !db.scan_prefix_limit(LEGACY, db.get_seq(), 1)?.is_empty() {
            return Err(error("legacy rows remain, resume the migration"));
        }
        activate(&db)?;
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
}
