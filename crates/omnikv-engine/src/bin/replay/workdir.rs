use super::{DynError, make_error, parent_dir, path_str};
use omni_engine::Manifest;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use tempfile::TempDir;

const MARKER_FILE: &str = ".omnikv-real-data-replay";
const MARKER: &str = "created by OmniKV real_data_replay\n";

fn replay_file(name: &str) -> bool {
    if matches!(
        name,
        MARKER_FILE
            | "LOCK"
            | "data.wal"
            | "manifest.json"
            | "manifest.json_heap.bin"
            | "manifest.json_base.bin"
            | "manifest.json_base.bloom"
    ) {
        return true;
    }
    let Some((stem, extension)) = name.rsplit_once('.') else {
        return false;
    };
    let mut parts = stem.rsplitn(3, '_');
    let (Some(token), Some(timestamp), Some(prefix)) = (parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    token.parse::<u64>().is_ok()
        && timestamp.parse::<u128>().is_ok()
        && matches!(
            (prefix, extension),
            ("manifest.json_heap_compacted", "bin")
                | ("manifest.json_database_compacted", "bin" | "bloom")
                | (
                    "manifest.json_l0_0" | "manifest.json_l1" | "manifest.json_base",
                    "sst" | "bloom"
                )
        )
}

fn checked_files(dir: &Path) -> Result<Vec<PathBuf>, DynError> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        if !entry.file_type()?.is_file() || !name.to_str().is_some_and(replay_file) {
            return Err(make_error(format!(
                "unexpected workdir entry: {}",
                name.display()
            )));
        }
        files.push(entry.path());
    }
    Ok(files)
}

fn new_marker(dir: &Path) -> Result<File, DynError> {
    let mut file = File::create_new(dir.join(MARKER_FILE))?;
    fs2::FileExt::try_lock_exclusive(&file)?;
    file.write_all(MARKER.as_bytes())?;
    file.sync_all()?;
    Ok(file)
}

fn database_lock(dir: &Path) -> Result<File, DynError> {
    let lock = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join("LOCK"))?;
    fs2::FileExt::try_lock_exclusive(&lock)
        .map_err(|e| make_error(format!("cannot lock replay workdir: {e}")))?;
    Ok(lock)
}

pub struct Workspace<'a> {
    target: &'a Path,
    _marker: File,
    replacement: Option<Replacement>,
}

struct Replacement {
    _old_marker: File,
    _old_lock: File,
    stage: TempDir,
}

impl<'a> Workspace<'a> {
    pub(super) fn prepare(target: &'a Path, reset: bool) -> Result<Self, DynError> {
        fs::create_dir_all(target)?;
        if fs::read_dir(target)?.next().transpose()?.is_none() {
            return Ok(Self {
                target,
                _marker: new_marker(target)?,
                replacement: None,
            });
        }
        if !reset {
            return Err(make_error(
                "workdir is not empty, use a fresh directory or --reset",
            ));
        }
        let marker = target.join(MARKER_FILE);
        if marker.is_symlink() || !marker.is_file() {
            return Err(make_error("refusing to reset an unmarked workdir"));
        }
        let mut lease = File::options().read(true).write(true).open(marker)?;
        fs2::FileExt::try_lock_exclusive(&lease)?;
        let mut bytes = [0; MARKER.len()];
        if lease.metadata()?.len() != MARKER.len() as u64
            || lease.read_exact(&mut bytes).is_err()
            || bytes != MARKER.as_bytes()
        {
            return Err(make_error("invalid replay workdir marker"));
        }
        checked_files(target)?;
        let lock = database_lock(target)?;
        let mut builder = tempfile::Builder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            builder.permissions(fs::Permissions::from_mode(0o700));
        }
        let stage = builder
            .prefix(".omnikv-replay-")
            .tempdir_in(parent_dir(target))?;
        Ok(Self {
            target,
            _marker: new_marker(stage.path())?,
            replacement: Some(Replacement {
                _old_marker: lease,
                _old_lock: lock,
                stage,
            }),
        })
    }

    pub(super) fn path(&self) -> &Path {
        self.replacement
            .as_ref()
            .map_or(self.target, |r| r.stage.path())
    }

    pub(super) fn install(
        self,
        publish: impl FnOnce() -> Result<(), DynError>,
    ) -> Result<(), DynError> {
        let Some(previous) = self.replacement else {
            return publish();
        };
        let stage = previous.stage.path();
        let _lock = database_lock(stage)?;
        rebase_manifest(stage, self.target)?;
        sync_dir(stage)?;
        checked_files(self.target)?;
        publish()?;
        omni_engine::failpoints::maybe_fail("replay::before_install")?;

        // After the exchange the old database must survive a failed parent sync.
        let old = swap(previous.stage, self.target)?;
        omni_engine::failpoints::maybe_fail("replay::install_sync")
            .and_then(|()| sync_dir(parent_dir(self.target)))
            .map_err(|err| {
                make_error(format!(
                    "replacement installed but directory sync failed: {err}. Previous files at {}",
                    old.display()
                ))
            })?;
        for path in checked_files(&old)? {
            fs::remove_file(path)?;
        }
        fs::remove_dir(&old)?;
        sync_dir(parent_dir(self.target))?;
        Ok(())
    }
}

fn rebase_manifest(stage: &Path, target: &Path) -> Result<(), DynError> {
    let path = stage.join("manifest.json");
    let mut manifest = Manifest::load(path_str(&path)?)?;
    for name in [&mut manifest.heap_path, &mut manifest.base_path]
        .into_iter()
        .chain(&mut manifest.sstables)
        .chain(&mut manifest.l1_sstables)
        .chain(&mut manifest.wal_path)
    {
        let file = Path::new(name);
        if file.parent() != Some(stage) || !file.is_file() {
            return Err(make_error("unexpected staged manifest path"));
        }
        path_str(&target.join(file.file_name().ok_or("missing file name")?))?.clone_into(name);
    }
    manifest.save(path_str(&path)?)?;
    Ok(())
}

fn sync_dir(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    File::open(path)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

#[cfg(any(target_os = "linux", target_os = "android", target_vendor = "apple"))]
fn swap(stage: TempDir, target: &Path) -> Result<PathBuf, DynError> {
    use rustix::fs::{CWD, RenameFlags, renameat_with};
    renameat_with(CWD, stage.path(), CWD, target, RenameFlags::EXCHANGE)
        .map_err(|e| make_error(format!("cannot exchange replay directories: {e}")))?;
    Ok(stage.keep())
}

#[cfg(not(any(target_os = "linux", target_os = "android", target_vendor = "apple")))]
use portable_swap as swap;

#[cfg(any(
    test,
    not(any(target_os = "linux", target_os = "android", target_vendor = "apple"))
))]
fn portable_swap(stage: TempDir, target: &Path) -> Result<PathBuf, DynError> {
    let old = stage.path().with_extension("previous");
    if old.try_exists()? {
        return Err(make_error("backup path is occupied"));
    }
    fs::rename(target, &old)?;
    if let Err(err) = fs::rename(stage.path(), target) {
        fs::rename(&old, target).map_err(|restore| {
            make_error(format!(
                "install failed: {err}, rollback failed: {restore}. Previous files at {}",
                old.display()
            ))
        })?;
        return Err(err.into());
    }
    let _ = stage.keep();
    Ok(old)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn portable_install_restores_the_target_if_the_second_rename_fails() -> Result<(), DynError> {
        let root = tempfile::tempdir()?;
        let target = root.path().join("db");
        fs::create_dir(&target)?;
        fs::write(target.join("value"), "old")?;
        let missing = tempfile::tempdir_in(root.path())?;
        fs::remove_dir(missing.path())?;
        assert!(portable_swap(missing, &target).is_err());
        assert_eq!(fs::read_to_string(target.join("value"))?, "old");
        assert_eq!(fs::read_dir(root.path())?.count(), 1);

        let stage = tempfile::tempdir_in(root.path())?;
        fs::write(stage.path().join("value"), "new")?;
        let previous = portable_swap(stage, &target)?;
        assert_eq!(fs::read_to_string(target.join("value"))?, "new");
        assert_eq!(fs::read_to_string(previous.join("value"))?, "old");
        Ok(())
    }
}
