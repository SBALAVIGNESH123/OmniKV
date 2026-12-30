use omni_engine::embedded::NamespacePlan;
use std::path::Path;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let (dir, plan, apply) = match args.as_slice() {
        [dir, plan] => (dir, plan, false),
        [dir, plan, flag] if flag == "--apply" => (dir, plan, true),
        _ => return Err("usage: migrate_namespaces DATA_DIR PLAN.json [--apply]".into()),
    };
    let plan: NamespacePlan = serde_json::from_slice(&std::fs::read(plan)?)?;
    let count = plan.migrate(Path::new(dir), apply)?;
    let action = if apply { "Migrated" } else { "Checked" };
    println!("{action} {count} live legacy rows");
    Ok(())
}
