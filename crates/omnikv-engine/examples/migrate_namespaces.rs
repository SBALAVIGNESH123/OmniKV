use omni_engine::embedded::NamespacePlan;
use std::path::Path;

const USAGE: &str = "usage: migrate_namespaces DATA_DIR (PLAN.json | --auto) [--apply]
       migrate_namespaces --stage BACKUP NEW_DIR
       migrate_namespaces DATA_DIR --export-history LEGACY_SUFFIX NEW_FILE";

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let (dir, plan, apply) = match args.as_slice() {
        [flag, archive, target] if flag == "--stage" => {
            NamespacePlan::stage_backup(Path::new(archive), Path::new(target), None)?;
            println!("Backup restored for inspection. No namespace rows migrated.");
            return Ok(());
        }
        [dir, flag, suffix, path] if flag == "--export-history" => {
            let mut options = std::fs::OpenOptions::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let file = options.write(true).create_new(true).open(path)?;
            let count = NamespacePlan::export_history(
                Path::new(dir),
                suffix.to_str().ok_or("invalid suffix")?,
                std::io::BufWriter::new(file),
            )?;
            println!("Exported {count} retained versions. Ownership is unknown.");
            return Ok(());
        }
        [dir, plan] => (dir, plan, false),
        [dir, plan, flag] if flag == "--apply" => (dir, plan, true),
        _ => return Err(USAGE.into()),
    };
    let count = if plan == "--auto" {
        NamespacePlan::migrate_unique(Path::new(dir), apply)?
    } else {
        let plan: NamespacePlan = serde_json::from_slice(&std::fs::read(plan)?)?;
        plan.migrate(Path::new(dir), apply)?
    };
    let action = if apply { "Migrated" } else { "Checked" };
    println!("{action} {count} live legacy rows");
    Ok(())
}
