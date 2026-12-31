//! Real-data replay harness for `OmniKV`.
//!
//! This binary imports a JSONL export into a fresh `OmniKV` workdir, verifies
//! exact read-back, reopens the database, optionally runs compaction/GC, and
//! emits a machine-readable report. It is intentionally offline-first: run it
//! against copied or shadow data, never the only copy of critical production
//! data.

use crc32fast::Hasher;
use omni_engine::{OmniKV, WriteBatch};
use serde::Serialize;
use serde_json::Value;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read, Seek, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

#[path = "replay/key_index.rs"]
mod key_index;

type DynError = Box<dyn std::error::Error + Send + Sync + 'static>;

const MARKER_FILE: &str = ".omnikv-real-data-replay";
const MARKER: &str = "created by OmniKV real_data_replay\n";
const DEFAULT_BATCH_SIZE: usize = 1_000;
const DEFAULT_KEY_PREFIX: &str = "real:";
const MIB: usize = 1024 * 1024;

#[derive(Debug)]
struct Config {
    input: PathBuf,
    workdir: PathBuf,
    report: Option<PathBuf>,
    key_field: Option<String>,
    key_prefix: String,
    key_buffer_bytes: usize,
    batch_size: usize,
    compact: bool,
    reset: bool,
}

#[derive(Debug)]
struct ReplayRecord {
    line_number: u64,
    key: String,
    value: String,
}

#[derive(Debug, Serialize)]
struct ReplayReport {
    status: &'static str,
    input: String,
    workdir: String,
    key_mode: String,
    rows_imported: u64,
    #[serde(flatten)]
    source: Source,
    import_elapsed_ms: u128,
    verify_after_import: Option<VerifyReport>,
    verify_after_reopen: Option<VerifyReport>,
    verify_after_compaction: Option<VerifyReport>,
}

#[derive(Debug, Default, Serialize)]
struct Source {
    input_rows: u64,
    distinct_keys: u64,
    collisions: u64,
    collision_samples: Vec<Collision>,
    #[serde(rename = "source_checksum")]
    checksum: u64,
}

#[derive(Debug, Serialize)]
struct Collision {
    first_line: u64,
    duplicate_line: u64,
}

#[derive(Debug, Serialize)]
struct VerifyReport {
    phase: &'static str,
    rows_checked: u64,
    stored_rows: u64,
    checksum: u64,
    mismatches: u64,
    elapsed_ms: u128,
    samples: Vec<String>,
}

fn main() {
    if let Err(error) = run() {
        eprintln!("real_data_replay failed: {error}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), DynError> {
    let config = parse_args(std::env::args().skip(1))?;
    validate_paths(&config)?;
    let report_file = config.report.as_deref().map(prepare_report).transpose()?;
    let mut snapshot = snapshot_input(&config.input)?;
    let source = preflight(&config, &mut snapshot)?;
    let mut report = ReplayReport {
        status: "failed",
        input: config.input.display().to_string(),
        workdir: config.workdir.display().to_string(),
        key_mode: config.key_field.as_ref().map_or_else(
            || "line-number".to_string(),
            |field| format!("json-field:{field}"),
        ),
        rows_imported: 0,
        source,
        import_elapsed_ms: 0,
        verify_after_import: None,
        verify_after_reopen: None,
        verify_after_compaction: None,
    };

    if report.source.collisions == 0 && report.source.input_rows > 0 {
        replay(&config, &mut snapshot, &mut report)?;
    }
    let json = serde_json::to_string_pretty(&report)?;
    if let Some(publish) = report_file {
        publish(json.as_bytes())?;
    }
    println!("{json}");

    if report.source.collisions > 0 {
        Err(make_error(format!(
            "{} duplicate keys, no rows imported",
            report.source.collisions
        )))
    } else if report.source.input_rows == 0 {
        Err(make_error("input contains no JSON records"))
    } else if report.status == "passed" {
        Ok(())
    } else {
        Err(make_error("replay verification failed"))
    }
}

fn prepare_report(
    path: &Path,
) -> Result<impl FnOnce(&[u8]) -> Result<(), DynError> + '_, DynError> {
    let parent = parent_dir(path);
    #[cfg(unix)]
    let directory = File::open(parent)?;
    let file = tempfile::NamedTempFile::new_in(parent)
        .map_err(|e| make_error(format!("cannot stage report in {}: {e}", parent.display())))?;
    Ok(move |json: &[u8]| {
        publish_report(file, path, json, || {
            #[cfg(unix)]
            directory.sync_all()?;
            Ok(())
        })
    })
}

fn publish_report(
    mut file: tempfile::NamedTempFile,
    path: &Path,
    json: &[u8],
    sync_dir: impl FnOnce() -> std::io::Result<()>,
) -> Result<(), DynError> {
    file.write_all(json)?;
    file.as_file().sync_all()?;
    file.persist_noclobber(path)?;
    sync_dir().map_err(|err| {
        make_error(format!(
            "report published at {} but directory sync failed: {err}",
            path.display()
        ))
    })
}

fn replay(config: &Config, snapshot: &mut File, report: &mut ReplayReport) -> Result<(), DynError> {
    let _lease = prepare_workdir(&config.workdir, config.reset)?;
    let manifest = config.workdir.join("manifest.json");
    let wal = config.workdir.join("data.wal");
    let started = Instant::now();
    let db = OmniKV::open(path_str(&manifest)?, path_str(&wal)?)?;
    report.rows_imported = import_records(config, snapshot, &db)?;
    report.import_elapsed_ms = started.elapsed().as_millis();
    let imported = verify_records("after_import", config, snapshot, &db)?;
    drop(db);

    let db = OmniKV::open(path_str(&manifest)?, path_str(&wal)?)?;
    let reopened = verify_records("after_reopen", config, snapshot, &db)?;
    let compacted = if config.compact {
        db.compact_sstables()?;
        db.compact_l0_to_l1()?;
        db.compact_l1_to_l2()?;
        db.run_garbage_collection()?;
        Some(verify_records("after_compaction", config, snapshot, &db)?)
    } else {
        None
    };
    if report.rows_imported == report.source.input_rows
        && imported.matches(&report.source)
        && reopened.matches(&report.source)
        && compacted
            .as_ref()
            .is_none_or(|phase| phase.matches(&report.source))
    {
        report.status = "passed";
    }
    report.verify_after_import = Some(imported);
    report.verify_after_reopen = Some(reopened);
    report.verify_after_compaction = compacted;
    Ok(())
}

fn parse_args(args: impl Iterator<Item = String>) -> Result<Config, DynError> {
    let mut input = None;
    let mut workdir = PathBuf::from("target/omnikv-real-data-replay");
    let mut report = None;
    let mut key_field = None;
    let mut key_prefix = DEFAULT_KEY_PREFIX.to_string();
    let mut key_buffer_bytes = 16 * MIB;
    let mut batch_size = DEFAULT_BATCH_SIZE;
    let mut compact = true;
    let mut reset = false;

    let mut args = args.peekable();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                print_usage();
                std::process::exit(0);
            }
            "--input" => input = Some(PathBuf::from(take_value(&mut args, "--input")?)),
            "--workdir" => workdir = PathBuf::from(take_value(&mut args, "--workdir")?),
            "--report" => report = Some(PathBuf::from(take_value(&mut args, "--report")?)),
            "--key-field" => key_field = Some(take_value(&mut args, "--key-field")?),
            "--key-prefix" => key_prefix = take_value(&mut args, "--key-prefix")?,
            "--key-buffer-mib" => {
                let mib = take_value(&mut args, "--key-buffer-mib")?.parse::<usize>()?;
                if !(1..=1024).contains(&mib) {
                    return Err(make_error("--key-buffer-mib must be in 1..=1024"));
                }
                key_buffer_bytes = mib * MIB;
            }
            "--batch-size" => {
                let value = take_value(&mut args, "--batch-size")?;
                batch_size = value.parse::<usize>()?;
                if !(1..=WriteBatch::MAX_OPS).contains(&batch_size) {
                    return Err(make_error(format!(
                        "--batch-size must be in 1..={}",
                        WriteBatch::MAX_OPS
                    )));
                }
            }
            "--no-compact" => compact = false,
            "--reset" => reset = true,
            unknown => return Err(make_error(format!("unknown argument: {unknown}"))),
        }
    }

    let input = input.ok_or_else(|| make_error("--input is required"))?;
    Ok(Config {
        input,
        workdir,
        report,
        key_field,
        key_prefix,
        key_buffer_bytes,
        batch_size,
        compact,
        reset,
    })
}

fn take_value(
    args: &mut std::iter::Peekable<impl Iterator<Item = String>>,
    flag: &str,
) -> Result<String, DynError> {
    args.next()
        .filter(|value| !value.starts_with("--"))
        .ok_or_else(|| make_error(format!("{flag} requires a value")))
}

fn print_usage() {
    println!(
        "Usage: real_data_replay --input events.jsonl [--workdir target/omnikv-real-data-replay] [options]\n\
\n\
Options:\n\
  --input PATH        JSONL input file. Each non-empty line must be valid JSON.\n\
  --workdir PATH      Fresh OmniKV work directory for replay evidence.\n\
  --report PATH       Create a new JSON report outside the workdir.\n\
  --key-field FIELD   Use a top-level JSON field. Duplicate keys fail before import.\n\
  --key-prefix TEXT   Prefix generated keys. Default: real:\n\
  --key-buffer-mib N  Sort field keys in chunks of 1-1024 MiB. Default: 16.\n\
  --batch-size N      Commit every N records (1-10000). Default: 1000.\n\
  --no-compact        Skip compaction and heap-GC verification.\n\
  --reset             Reuse a previously harness-marked workdir.\n\
  --help              Show this help text.\n\n\
With --key-field, repeated keys would overwrite earlier rows. Replay stops before\n\
import and reports distinct_keys and collisions. Omit --key-field to keep each\n\
line as a separate row."
    );
}

fn parent_dir(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

fn validate_paths(config: &Config) -> Result<(), DynError> {
    let workdir = &config.workdir;
    if workdir.is_symlink() || workdir.file_name().is_none() {
        return Err(make_error(
            "use a dedicated replay directory, not a symlink or root",
        ));
    }
    let existing = workdir
        .try_exists()?
        .then(|| workdir.canonicalize())
        .transpose()?;
    if let Some(dir) = &existing
        && (config.input.canonicalize()?.starts_with(dir)
            || parent_dir(&config.input).canonicalize()?.starts_with(dir))
    {
        return Err(make_error("keep --input outside the replay workdir"));
    }
    if let Some(report) = &config.report {
        if report.try_exists()? || report.is_symlink() || report.file_name().is_none() {
            return Err(make_error("--report requires a new file"));
        }
        let parent = parent_dir(report).canonicalize()?;
        if existing.is_some_and(|dir| parent.starts_with(dir))
            || (parent_dir(workdir).try_exists()?
                && parent_dir(workdir).canonicalize()? == parent
                && workdir.file_name() == report.file_name())
        {
            return Err(make_error("keep --report outside the replay workdir"));
        }
    }
    Ok(())
}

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

// Hold the marker lock across the gap between closing and reopening the engine.
fn prepare_workdir(workdir: &Path, reset: bool) -> Result<File, DynError> {
    fs::create_dir_all(workdir)?;
    let marker = workdir.join(MARKER_FILE);
    if fs::read_dir(workdir)?.next().transpose()?.is_none() {
        let mut lease = File::create_new(marker)?;
        fs2::FileExt::try_lock_exclusive(&lease)?;
        lease.write_all(MARKER.as_bytes())?;
        return Ok(lease);
    }
    if !reset {
        return Err(make_error(
            "workdir is not empty, use a fresh directory or --reset",
        ));
    }
    if marker.is_symlink() || !marker.is_file() {
        return Err(make_error("refusing to reset an unmarked workdir"));
    }
    let mut lease = File::options().read(true).write(true).open(&marker)?;
    fs2::FileExt::try_lock_exclusive(&lease)?;
    let mut bytes = [0; MARKER.len()];
    if lease.metadata()?.len() != MARKER.len() as u64
        || lease.read_exact(&mut bytes).is_err()
        || bytes != MARKER.as_bytes()
    {
        return Err(make_error("invalid replay workdir marker"));
    }
    let entries = fs::read_dir(workdir)?.collect::<Result<Vec<_>, _>>()?;
    for entry in &entries {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if !entry.file_type()?.is_file() || !replay_file(&name) {
            return Err(make_error(format!("unexpected workdir entry: {name}")));
        }
    }
    let lock = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(workdir.join("LOCK"))?;
    fs2::FileExt::try_lock_exclusive(&lock)
        .map_err(|e| make_error(format!("cannot lock replay workdir: {e}")))?;
    for entry in entries {
        if entry.file_name() != "LOCK" && entry.file_name() != MARKER_FILE {
            fs::remove_file(entry.path())?;
        }
    }
    Ok(lease)
}

fn snapshot_input(path: &Path) -> Result<File, DynError> {
    if !path.metadata()?.is_file() {
        return Err(make_error("--input must be a regular JSONL file"));
    }
    let input = File::open(path)?;
    let metadata = input.metadata()?;
    let mut copy = tempfile::tempfile()?;
    let bytes = std::io::copy(&mut (&input).take(metadata.len()), &mut copy)?;
    let after = input.metadata()?;
    if bytes != metadata.len()
        || after.len() != bytes
        || metadata.modified().ok() != after.modified().ok()
    {
        return Err(make_error("input changed during capture"));
    }
    Ok(copy)
}

fn preflight(config: &Config, snapshot: &mut File) -> Result<Source, DynError> {
    let mut source = Source::default();
    let mut keys = key_index::KeyIndex::new(config.key_buffer_bytes);
    for record in records(config, snapshot)? {
        let record = record?;
        OmniKV::validate_client_key_bytes(record.key.as_bytes())
            .map_err(|e| make_error(format!("line {}: {e}", record.line_number)))?;
        source.input_rows += 1;
        update_checksum(&mut source.checksum, &record.key, &record.value);
        if config.key_field.is_some() {
            keys.push(record.key, record.line_number)?;
        }
    }
    keys.finish(&mut source)?;
    source.distinct_keys = source.input_rows - source.collisions;
    Ok(source)
}

fn import_records(config: &Config, snapshot: &mut File, db: &Arc<OmniKV>) -> Result<u64, DynError> {
    let mut batch = WriteBatch::new();
    let mut rows = 0;
    let mut bytes = 0;

    for record in records(config, snapshot)? {
        let record = record?;
        bytes += record.key.len() + record.value.len();
        batch.set(&record.key, record.value)?;
        rows += 1;

        if batch.op_count() >= config.batch_size || bytes >= 8 * 1024 * 1024 {
            db.commit_batch(&batch)?;
            batch = WriteBatch::new();
            bytes = 0;
        }
    }

    if !batch.is_empty() {
        db.commit_batch(&batch)?;
    }

    Ok(rows)
}

fn verify_records(
    phase: &'static str,
    config: &Config,
    snapshot: &mut File,
    db: &Arc<OmniKV>,
) -> Result<VerifyReport, DynError> {
    let started = Instant::now();
    let seq = db.get_seq();
    let mut rows = 0;
    let mut checksum = 0;
    let mut mismatches = 0;
    let mut samples = Vec::new();

    for record in records(config, snapshot)? {
        let record = record?;
        rows += 1;
        match db.find(&record.key, seq)? {
            Some(actual) if actual == record.value => {}
            Some(actual) => {
                mismatches += 1;
                push_sample(
                    &mut samples,
                    format!(
                        "line {} value mismatch: expected {} bytes, got {} bytes",
                        record.line_number,
                        record.value.len(),
                        actual.len()
                    ),
                );
            }
            None => {
                mismatches += 1;
                push_sample(&mut samples, format!("line {} missing", record.line_number));
            }
        }
    }

    let mut stored_rows = 0;
    let mut previous: Option<String> = None;
    let mut ordered = true;
    db.visit_local_scan("", None, usize::MAX, |key, value| {
        stored_rows += 1;
        update_checksum(&mut checksum, &key, &value);
        if previous.as_ref().is_some_and(|last| last >= &key) {
            ordered = false;
        }
        previous = Some(key);
        true
    })?;
    if !ordered {
        return Err(make_error(format!(
            "{phase}: scan returned duplicate or unordered keys"
        )));
    }
    if stored_rows != rows {
        push_sample(
            &mut samples,
            format!("expected {rows} rows, scanned {stored_rows}"),
        );
    }
    Ok(VerifyReport {
        phase,
        rows_checked: rows,
        stored_rows,
        checksum,
        mismatches,
        elapsed_ms: started.elapsed().as_millis(),
        samples,
    })
}

fn records(
    config: &Config,
    snapshot: &mut File,
) -> Result<impl Iterator<Item = Result<ReplayRecord, DynError>>, DynError> {
    snapshot.rewind()?;
    let mut reader = BufReader::new(snapshot);
    let mut line_number = 0;
    Ok(std::iter::from_fn(move || {
        loop {
            line_number += 1;
            let mut line = String::new();
            match reader
                .by_ref()
                .take(omnikv_codec::MAX_VALUE_SIZE as u64 + 3)
                .read_line(&mut line)
            {
                Ok(0) => return None,
                Ok(_) => {}
                Err(e) => return Some(Err(e.into())),
            }
            if line.ends_with('\n') {
                line.pop();
                if line.ends_with('\r') {
                    line.pop();
                }
            }
            match parse_record(line_number, line, config) {
                Ok(None) => {}
                result => return result.transpose(),
            }
        }
    }))
}

fn parse_record(
    line_number: u64,
    value: String,
    config: &Config,
) -> Result<Option<ReplayRecord>, DynError> {
    if value.len() > omnikv_codec::MAX_VALUE_SIZE {
        return Err(make_error(format!(
            "line {line_number} exceeds the value size limit"
        )));
    }
    if value.trim().is_empty() {
        return Ok(None);
    }

    let json: Value = serde_json::from_str(&value).map_err(|error| {
        make_error(format!("line {line_number}: invalid JSONL record: {error}"))
    })?;
    let key = derive_key(
        &json,
        line_number,
        config.key_field.as_deref(),
        &config.key_prefix,
    )
    .map_err(|e| make_error(format!("line {line_number}: {e}")))?;
    Ok(Some(ReplayRecord {
        line_number,
        key,
        value,
    }))
}

fn derive_key(
    json: &Value,
    line_number: u64,
    key_field: Option<&str>,
    key_prefix: &str,
) -> Result<String, DynError> {
    let suffix = if let Some(field) = key_field {
        let object = json
            .as_object()
            .ok_or_else(|| make_error(format!("--key-field {field} requires JSON object lines")))?;
        let value = object
            .get(field)
            .ok_or_else(|| make_error(format!("missing key field {field}")))?;
        json_value_to_key(value)?
    } else {
        format!("{line_number:020}")
    };
    Ok(format!("{key_prefix}{suffix}"))
}

fn json_value_to_key(value: &Value) -> Result<String, DynError> {
    match value {
        Value::String(text) => Ok(text.clone()),
        Value::Number(number) => Ok(number.to_string()),
        Value::Bool(flag) => Ok(flag.to_string()),
        Value::Null => Ok("null".to_string()),
        Value::Array(_) | Value::Object(_) => Ok(serde_json::to_string(value)?),
    }
}

fn update_checksum(checksum: &mut u64, key: &str, value: &str) {
    let mut hasher = Hasher::new();
    hasher.update(key.as_bytes());
    hasher.update(&[0]);
    hasher.update(value.as_bytes());
    *checksum = checksum.wrapping_add(u64::from(hasher.finalize()));
}

impl VerifyReport {
    const fn matches(&self, source: &Source) -> bool {
        self.mismatches == 0
            && self.rows_checked == source.input_rows
            && self.stored_rows == source.distinct_keys
            && self.checksum == source.checksum
    }
}

fn push_sample(samples: &mut Vec<String>, sample: String) {
    if samples.len() < 10 {
        samples.push(sample);
    }
}

fn path_str(path: &Path) -> Result<&str, DynError> {
    path.to_str()
        .ok_or_else(|| make_error(format!("path is not valid UTF-8: {}", path.display())))
}

fn make_error(message: impl Into<String>) -> DynError {
    std::io::Error::other(message.into()).into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn report_survives_directory_sync_failure_without_allowing_replacement() -> Result<(), DynError>
    {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("report.json");
        let temp = || tempfile::NamedTempFile::new_in(dir.path());
        let json = br#"{"status":"passed"}"#;
        let error = publish_report(temp()?, &path, json, || {
            assert_eq!(fs::read(&path)?, json);
            Err(std::io::Error::other("injected sync error"))
        })
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("directory sync failed: injected sync error")
        );
        assert!(
            publish_report(temp()?, &path, b"replacement", || panic!("unexpected sync")).is_err()
        );
        assert_eq!(fs::read(path)?, json);
        assert_eq!(fs::read_dir(dir.path())?.count(), 1);
        Ok(())
    }

    #[test]
    fn verification_checks_the_captured_source_and_all_stored_rows() -> Result<(), DynError> {
        let dir = tempfile::tempdir()?;
        let input = dir.path().join("input.jsonl");
        fs::write(&input, "42\n76")?;
        let config = parse_args(["--input".to_owned(), path_str(&input)?.to_owned()].into_iter())?;
        let mut snapshot = snapshot_input(&input)?;
        let source = preflight(&config, &mut snapshot)?;
        fs::write(&input, "0")?;
        let db = OmniKV::open(
            path_str(&dir.path().join("manifest.json"))?,
            path_str(&dir.path().join("data.wal"))?,
        )?;
        assert_eq!(import_records(&config, &mut snapshot, &db)?, 2);
        let mut check = || verify_records("test", &config, &mut snapshot, &db);
        assert!(check()?.matches(&source));

        let mut extra = WriteBatch::new();
        extra.set("outside-prefix", "42".into())?;
        db.commit_batch(&extra)?;
        let phase = check()?;
        assert_eq!(phase.mismatches, 0);
        assert_eq!(phase.stored_rows, 3);
        assert!(!phase.matches(&source));

        let mut replace = WriteBatch::new();
        replace.delete("real:00000000000000000001")?;
        replace.set("real:00000000000000000002", "77".into())?;
        db.commit_batch(&replace)?;
        let phase = check()?;
        assert_eq!(phase.stored_rows, 2);
        assert_eq!(phase.mismatches, 2);
        assert_ne!(phase.checksum, source.checksum);
        assert!(!phase.matches(&source));
        Ok(())
    }
}
