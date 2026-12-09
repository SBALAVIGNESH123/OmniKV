//! Panic policy audit — CI gate for bare `.unwrap()` in production source.
//!
//! This test scans production `src/` files and fails if bare `.unwrap()` appears
//! outside of approved locations.  See `docs/PANIC_POLICY.md` for the full policy.

use std::fs;
use std::path::Path;

/// Source files that must not contain bare `.unwrap()` without justification.
const PRODUCTION_FILES: &[&str] = &[
    "src/raft/raft_storage.rs",
    "src/query/catalog.rs",
    "src/query/optimizer.rs",
    "src/query/prepared.rs",
    "src/query/query.rs",
    "src/query/schema.rs",
    "src/query/secondary_index.rs",
    "src/query/sql.rs",
    "src/query/volcano.rs",
    "src/query/plan_exec.rs",
    "src/query/sql_exec.rs",
    "src/query/pgwire.rs",
    "src/storage/transaction.rs",
    "src/storage/core.rs",
    "src/storage/wal.rs",
    "src/storage/backup.rs",
    "src/raft/raft_network.rs",
    "../omnikv-codec/src/lib.rs",
];

/// Returns only the production portion of a source file (stopping at the
/// file-level `#[cfg(test)]` module, if present).
fn production_lines(content: &str) -> Vec<&str> {
    let mut out = Vec::new();
    for line in content.lines() {
        let trimmed = line.trim();
        if trimmed == "#[cfg(test)]" {
            break;
        }
        out.push(line);
    }
    out
}

/// Patterns that are allowed (preceded by a SAFETY comment or in an approved form).
fn is_allowed_unwrap(line: &str, prev_line: &str) -> bool {
    // Strip unwrap_or* variants first, then check for bare .unwrap()
    let stripped = line
        .replace(".unwrap_or_else", "")
        .replace(".unwrap_or_default", "")
        .replace(".unwrap_or", "");
    // unwrap_or / unwrap_or_default / unwrap_or_else are fine (when no bare unwrap remains)
    if !stripped.contains(".unwrap()") && line.contains(".unwrap_or") {
        return true;
    }
    // Lines preceded by a SAFETY comment
    if prev_line.trim().starts_with("// SAFETY:") {
        return true;
    }
    // expect() with a message is the required form — not a bare unwrap
    if !line.contains(".unwrap()") {
        return true;
    }
    false
}

#[test]
fn no_bare_unwrap_in_production_sources() {
    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    let mut violations: Vec<String> = Vec::new();

    for rel_path in PRODUCTION_FILES {
        let full_path = Path::new(manifest_dir).join(rel_path);
        let content = match fs::read_to_string(&full_path) {
            Ok(c) => c,
            Err(e) => {
                // File not found is a violation — production files must exist
                violations.push(format!("Cannot read {rel_path}: {e}"));
                continue;
            }
        };

        let lines = production_lines(&content);
        for (i, line) in lines.iter().enumerate() {
            let prev = if i > 0 { lines[i - 1] } else { "" };
            if line.contains(".unwrap()") && !is_allowed_unwrap(line, prev) {
                violations.push(format!(
                    "{}:{}: bare .unwrap() — use .expect(\"reason\") or propagate with ?\n  {}",
                    rel_path,
                    i + 1,
                    line.trim()
                ));
            }
        }
    }

    assert!(
        violations.is_empty(),
        "Panic policy violations found (see docs/PANIC_POLICY.md):\n\n{}",
        violations.join("\n")
    );
}

#[test]
fn lock_acquires_have_expect_messages() {
    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    let mut violations: Vec<String> = Vec::new();

    for rel_path in PRODUCTION_FILES {
        let full_path = Path::new(manifest_dir).join(rel_path);
        let Ok(content) = fs::read_to_string(&full_path) else {
            violations.push(format!(
                "{rel_path}: file missing or unreadable — cannot audit lock acquires"
            ));
            continue;
        };

        for (i, line) in production_lines(&content).iter().enumerate() {
            let stripped = line
                .replace(".unwrap_or_else", "")
                .replace(".unwrap_or_default", "")
                .replace(".unwrap_or", "");
            if stripped.contains(".lock().unwrap()")
                || stripped.contains(".read().unwrap()")
                || stripped.contains(".write().unwrap()")
            {
                violations.push(format!(
                    "{}:{}: lock acquire uses .unwrap() — use .expect(\"lock poisoned: ...\")\n  {}",
                    rel_path,
                    i + 1,
                    line.trim()
                ));
            }
        }
    }

    assert!(
        violations.is_empty(),
        "Lock acquire policy violations (see docs/PANIC_POLICY.md):\n\n{}",
        violations.join("\n")
    );
}

#[test]
fn panic_policy_doc_exists() {
    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    let doc_path = Path::new(manifest_dir).join("../../docs/PANIC_POLICY.md");
    assert!(doc_path.exists(), "docs/PANIC_POLICY.md must exist");
    let content = fs::read_to_string(&doc_path).unwrap();
    assert!(
        content.contains("Fatal Invariant"),
        "PANIC_POLICY.md must document Fatal Invariant category"
    );
    assert!(
        content.contains("Startup-Only"),
        "PANIC_POLICY.md must document Startup-Only category"
    );
}

#[test]
fn volcano_plan_compilation_has_no_expect_or_unwrap() {
    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    let volcano_path = Path::new(manifest_dir).join("src/query/volcano.rs");
    let content = fs::read_to_string(&volcano_path).expect("read src/query/volcano.rs");
    let lines: Vec<&str> = content.lines().collect();

    let fn_prefixes = [
        "pub fn try_compile_plan(",
        "pub fn try_compile_plan_with_scan(",
        "pub fn compile_plan(",
        "pub fn compile_plan_with_scan(",
    ];

    let mut checked_fns = 0usize;
    let mut violations = Vec::new();
    let mut i = 0usize;
    while i < lines.len() {
        let trimmed = lines[i].trim();
        if fn_prefixes.iter().any(|prefix| trimmed.starts_with(prefix)) {
            checked_fns += 1;
            let mut depth = 0i32;
            let mut saw_open = false;
            while i < lines.len() {
                let line = lines[i];
                let code = line.split("//").next().unwrap_or("");
                if code.contains(".expect(")
                    || code.contains(".unwrap()")
                    || code.contains("panic!(")
                    || code.contains("todo!(")
                    || code.contains("unimplemented!(")
                    || code.contains("unreachable!(")
                {
                    violations.push(format!("src/query/volcano.rs:{}: {}", i + 1, line.trim()));
                }
                let mut chars = code.chars().peekable();
                let mut in_string = false;
                let mut in_char = false;
                while let Some(ch) = chars.next() {
                    if in_string {
                        if ch == '\\' {
                            let _ = chars.next();
                        } else if ch == '"' {
                            in_string = false;
                        }
                    } else if in_char {
                        if ch == '\\' {
                            let _ = chars.next();
                        } else if ch == '\'' {
                            in_char = false;
                        }
                    } else if ch == '"' {
                        in_string = true;
                    } else if ch == '\'' && chars.peek().is_some_and(|&next| next != '\'') {
                        // Distinguish char literals like `'{'` from lifetimes like `'a`.
                        let mut lookahead = chars.clone();
                        if lookahead.next() == Some('\\') {
                            let _ = lookahead.next();
                        }
                        if lookahead.peek() == Some(&'\'') {
                            in_char = true;
                        }
                    } else if ch == '{' {
                        depth += 1;
                        saw_open = true;
                    } else if ch == '}' {
                        depth -= 1;
                    }
                }
                i += 1;
                if saw_open && depth == 0 {
                    break;
                }
            }
            continue;
        }
        i += 1;
    }

    assert_eq!(
        checked_fns,
        fn_prefixes.len(),
        "expected to audit all four volcano plan compilation entry points"
    );
    assert!(
        violations.is_empty(),
        "volcano plan compilation must return execution errors instead of panicking:\n{}",
        violations.join("\n")
    );
}
