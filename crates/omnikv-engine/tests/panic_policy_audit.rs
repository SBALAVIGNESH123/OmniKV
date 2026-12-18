//! Panic policy audit — CI gate for bare `.unwrap()` in production source.
//!
//! This test recursively scans all production `src/` files in `omnikv-engine`
//! and `omnikv-codec` and fails if bare `.unwrap()` appears outside approved
//! locations. See `docs/PANIC_POLICY.md` for the full policy.

use std::fs;
use std::path::Path;

/// Core production files that must always be present in recursive discovery.
const REQUIRED_PRODUCTION_FILES: &[&str] = &[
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
    "src/runtime/dist_txn.rs",
    "src/embedded.rs",
    "../omnikv-codec/src/lib.rs",
];

fn collect_rs_under(root: &Path, prefix: &str, out: &mut Vec<String>) {
    let entries = fs::read_dir(root)
        .unwrap_or_else(|e| panic!("failed to read source directory {}: {e}", root.display()));
    for entry in entries {
        let entry = entry.unwrap_or_else(|e| panic!("failed to read dir entry: {e}"));
        let path = entry.path();
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        let rel = format!("{prefix}/{name_str}");
        if path.is_dir() {
            collect_rs_under(&path, &rel, out);
        } else if path.extension().and_then(|s| s.to_str()) == Some("rs") {
            out.push(rel);
        }
    }
}

fn collect_production_files(manifest_dir: &Path) -> Vec<String> {
    let mut files = Vec::new();
    collect_rs_under(&manifest_dir.join("src"), "src", &mut files);
    collect_rs_under(
        &manifest_dir.join("../omnikv-codec/src"),
        "../omnikv-codec/src",
        &mut files,
    );
    files.sort();
    for required in REQUIRED_PRODUCTION_FILES {
        assert!(
            files.iter().any(|f| f == required),
            "required production file `{required}` missing from discovered sources"
        );
    }
    files
}

const fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn try_start_raw_string(bytes: &[u8], i: usize) -> Option<(usize, usize)> {
    if i > 0 && is_ident_byte(bytes[i - 1]) {
        return None;
    }
    let r_pos = if bytes[i] == b'r' {
        i
    } else if matches!(bytes[i], b'b' | b'c') && bytes.get(i + 1) == Some(&b'r') {
        i + 1
    } else {
        return None;
    };
    let mut hashes = 0usize;
    let mut j = r_pos + 1;
    while j < bytes.len() && bytes[j] == b'#' {
        hashes += 1;
        j += 1;
    }
    (bytes.get(j) == Some(&b'"')).then_some((hashes, j + 1))
}

fn try_consume_char_literal(src: &str, bytes: &[u8], i: usize) -> Option<usize> {
    let quote_pos = if bytes[i] == b'\'' {
        i
    } else if bytes[i] == b'b'
        && bytes.get(i + 1) == Some(&b'\'')
        && (i == 0 || !is_ident_byte(bytes[i - 1]))
    {
        i + 1
    } else {
        return None;
    };
    let mut j = quote_pos + 1;
    if j >= bytes.len() || bytes[j] == b'\n' {
        return None;
    }
    if bytes[j] == b'\\' {
        j = (j + 2).min(bytes.len());
        while j < bytes.len() && bytes[j] != b'\'' && bytes[j] != b'\n' {
            j += 1;
        }
    } else {
        let ch_len = src[j..].chars().next().map_or(1, char::len_utf8);
        j += ch_len;
    }
    (bytes.get(j) == Some(&b'\'')).then_some(j + 1)
}

#[derive(Clone, Copy)]
enum LexState {
    Code,
    BlockComment(usize),
    String,
    RawString(usize),
}

/// Strips comments, string literals (including multi-line normal/raw/byte/C
/// strings), and char/byte-char literals across an entire Rust source file
/// while preserving every `\n` line boundary verbatim.
fn strip_non_code_file(content: &str) -> String {
    let normalized = content.replace("\r\n", "\n");
    let bytes = normalized.as_bytes();
    let mut out = String::with_capacity(bytes.len());
    let mut state = LexState::Code;
    let mut i = 0usize;

    while i < bytes.len() {
        match state {
            LexState::BlockComment(depth) => {
                if bytes[i] == b'\n' {
                    out.push('\n');
                    i += 1;
                } else if bytes[i..].starts_with(b"/*") {
                    state = LexState::BlockComment(depth + 1);
                    out.push_str("  ");
                    i += 2;
                } else if bytes[i..].starts_with(b"*/") {
                    state = if depth == 1 {
                        LexState::Code
                    } else {
                        LexState::BlockComment(depth - 1)
                    };
                    out.push_str("  ");
                    i += 2;
                } else {
                    out.push(' ');
                    i += 1;
                }
            }
            LexState::String => {
                if bytes[i] == b'\n' {
                    out.push('\n');
                    i += 1;
                } else if bytes[i] == b'\\' {
                    out.push(' ');
                    i += 1;
                    if i < bytes.len() {
                        out.push(if bytes[i] == b'\n' { '\n' } else { ' ' });
                        i += 1;
                    }
                } else if bytes[i] == b'"' {
                    out.push('"');
                    state = LexState::Code;
                    i += 1;
                } else {
                    out.push(' ');
                    i += 1;
                }
            }
            LexState::RawString(hashes) => {
                if bytes[i] == b'\n' {
                    out.push('\n');
                    i += 1;
                } else if bytes[i] == b'"'
                    && i + hashes < bytes.len()
                    && bytes[i + 1..=i + hashes].iter().all(|&b| b == b'#')
                {
                    out.push('"');
                    state = LexState::Code;
                    i += hashes + 1;
                } else {
                    out.push(' ');
                    i += 1;
                }
            }
            LexState::Code => {
                if bytes[i..].starts_with(b"//") {
                    while i < bytes.len() && bytes[i] != b'\n' {
                        out.push(' ');
                        i += 1;
                    }
                } else if bytes[i..].starts_with(b"/*") {
                    state = LexState::BlockComment(1);
                    out.push_str("  ");
                    i += 2;
                } else if let Some((hashes, next_i)) = try_start_raw_string(bytes, i) {
                    out.push('"');
                    state = LexState::RawString(hashes);
                    i = next_i;
                } else if matches!(bytes[i], b'b' | b'c')
                    && bytes.get(i + 1) == Some(&b'"')
                    && (i == 0 || !is_ident_byte(bytes[i - 1]))
                {
                    out.push('"');
                    state = LexState::String;
                    i += 2;
                } else if bytes[i] == b'"' {
                    out.push('"');
                    state = LexState::String;
                    i += 1;
                } else if let Some(next_i) = try_consume_char_literal(&normalized, bytes, i) {
                    out.push_str("' '");
                    i = next_i;
                } else {
                    let ch = normalized[i..].chars().next().unwrap_or(' ');
                    out.push(ch);
                    i += ch.len_utf8();
                }
            }
        }
    }
    out
}

const fn skip_ws(bytes: &[u8], mut i: usize) -> usize {
    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    i
}

fn skip_outer_attr(bytes: &[u8], i: usize) -> Option<usize> {
    if !bytes[i..].starts_with(b"#[") {
        return None;
    }
    let mut depth = 0i32;
    let mut j = i + 1;
    while j < bytes.len() {
        match bytes[j] {
            b'[' => depth += 1,
            b']' => {
                depth -= 1;
                if depth == 0 {
                    return Some(j + 1);
                }
            }
            _ => {}
        }
        j += 1;
    }
    Some(bytes.len())
}

fn split_top_level_csv(s: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut depth = 0i32;
    let mut start = 0usize;
    for (idx, b) in s.bytes().enumerate() {
        match b {
            b'(' => depth += 1,
            b')' => depth -= 1,
            b',' if depth == 0 => {
                let piece = s[start..idx].trim();
                if !piece.is_empty() {
                    parts.push(piece);
                }
                start = idx + 1;
            }
            _ => {}
        }
    }
    let tail = s[start..].trim();
    if !tail.is_empty() {
        parts.push(tail);
    }
    parts
}

/// Evaluates whether a `cfg(...)` predicate guarantees `cfg(test)` is active
/// (e.g. `test`, `all(test, unix)` -> true; `any(test, unix)`, `not(test)` -> false).
fn cfg_pred_requires_test(pred: &str) -> bool {
    let p = pred.trim();
    if p == "test" {
        return true;
    }
    if let Some(inner) = p.strip_prefix("all(").and_then(|r| r.strip_suffix(')')) {
        return split_top_level_csv(inner)
            .into_iter()
            .any(cfg_pred_requires_test);
    }
    if let Some(inner) = p.strip_prefix("any(").and_then(|r| r.strip_suffix(')')) {
        let args = split_top_level_csv(inner);
        return !args.is_empty() && args.into_iter().all(cfg_pred_requires_test);
    }
    false
}

fn is_cfg_test_attr(bytes: &[u8], start: usize, end: usize) -> bool {
    let compact: String = bytes[start..end]
        .iter()
        .copied()
        .filter(|b| !b.is_ascii_whitespace())
        .map(char::from)
        .collect();
    let Some(inner) = compact
        .strip_prefix("#[cfg(")
        .and_then(|r| r.strip_suffix(")]"))
    else {
        return false;
    };
    cfg_pred_requires_test(inner)
}

fn read_ident(bytes: &[u8], i: usize) -> Option<(&str, usize)> {
    let start = skip_ws(bytes, i);
    if start >= bytes.len() || !(bytes[start].is_ascii_alphabetic() || bytes[start] == b'_') {
        return None;
    }
    let mut end = start + 1;
    while end < bytes.len() && is_ident_byte(bytes[end]) {
        end += 1;
    }
    std::str::from_utf8(&bytes[start..end])
        .ok()
        .map(|w| (w, end))
}

fn skip_balanced_parens(bytes: &[u8], i: usize) -> usize {
    let mut j = skip_ws(bytes, i);
    if bytes.get(j) != Some(&b'(') {
        return j;
    }
    let mut depth = 0i32;
    while j < bytes.len() {
        match bytes[j] {
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return j + 1;
                }
            }
            _ => {}
        }
        j += 1;
    }
    bytes.len()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum GuardedKind {
    SemiItem,
    BracedOrSemiItem,
    MemberOrStmt,
}

fn classify_guarded_syntax(bytes: &[u8], start: usize) -> GuardedKind {
    let mut i = start;
    let mut saw_extern = false;
    while let Some((word, next_i)) = read_ident(bytes, i) {
        i = next_i;
        match word {
            "pub" => {
                i = skip_balanced_parens(bytes, i);
            }
            "default" | "unsafe" | "async" => {}
            "extern" => {
                saw_extern = true;
                let k = skip_ws(bytes, i);
                if bytes.get(k) == Some(&b'"') {
                    let mut m = k + 1;
                    while m < bytes.len() && bytes[m] != b'"' {
                        m += 1;
                    }
                    i = (m + 1).min(bytes.len());
                }
            }
            "const" => {
                if let Some((next_w, _)) = read_ident(bytes, i)
                    && matches!(next_w, "fn" | "unsafe" | "extern")
                {
                    continue;
                }
                return GuardedKind::SemiItem;
            }
            "static" | "type" | "use" => return GuardedKind::SemiItem,
            "fn" | "mod" | "struct" | "enum" | "union" | "trait" | "impl" | "macro_rules" => {
                return GuardedKind::BracedOrSemiItem;
            }
            _ => {
                return if saw_extern {
                    GuardedKind::BracedOrSemiItem
                } else {
                    GuardedKind::MemberOrStmt
                };
            }
        }
    }
    if saw_extern {
        GuardedKind::BracedOrSemiItem
    } else {
        GuardedKind::MemberOrStmt
    }
}

fn find_guarded_item_end(bytes: &[u8], mut cur: usize) -> usize {
    loop {
        cur = skip_ws(bytes, cur);
        if let Some(attr_end) = skip_outer_attr(bytes, cur) {
            cur = attr_end;
        } else {
            break;
        }
    }
    let kind = classify_guarded_syntax(bytes, cur);
    let mut brace_depth = 0i32;
    let mut paren_depth = 0i32;
    let mut bracket_depth = 0i32;
    let mut angle_depth = 0i32;
    let mut saw_top_brace = false;

    while cur < bytes.len() {
        let at_top = brace_depth == 0 && paren_depth == 0 && bracket_depth == 0;
        if at_top && (bytes[cur..].starts_with(b"->") || bytes[cur..].starts_with(b"=>")) {
            cur += 2;
            continue;
        }
        match bytes[cur] {
            b'<' if at_top => angle_depth += 1,
            b'>' if at_top && angle_depth > 0 => angle_depth -= 1,
            b'{' => {
                if at_top && angle_depth == 0 {
                    saw_top_brace = true;
                }
                brace_depth += 1;
            }
            b'}' => {
                if kind == GuardedKind::MemberOrStmt && brace_depth == 0 {
                    return cur;
                }
                brace_depth -= 1;
                if kind == GuardedKind::BracedOrSemiItem
                    && saw_top_brace
                    && brace_depth == 0
                    && paren_depth == 0
                    && bracket_depth == 0
                    && angle_depth == 0
                {
                    return cur + 1;
                }
            }
            b'(' => paren_depth += 1,
            b')' => {
                if kind == GuardedKind::MemberOrStmt && paren_depth == 0 {
                    return cur;
                }
                paren_depth -= 1;
            }
            b'[' => bracket_depth += 1,
            b']' => {
                if kind == GuardedKind::MemberOrStmt && bracket_depth == 0 {
                    return cur;
                }
                bracket_depth -= 1;
            }
            b',' if kind == GuardedKind::MemberOrStmt && at_top && angle_depth == 0 => {
                return cur + 1;
            }
            b';' if at_top
                && angle_depth == 0
                && (kind != GuardedKind::BracedOrSemiItem || !saw_top_brace) =>
            {
                return cur + 1;
            }
            _ => {}
        }
        cur += 1;
    }
    bytes.len()
}

/// Blanks out every single Rust item or module guarded by `#[cfg(test)]`
/// (preserving `\n` line boundaries so line numbers stay exact) and resumes
/// auditing subsequent production code even on the same line.
fn mask_cfg_test_items(stripped: &str) -> String {
    let bytes = stripped.as_bytes();
    let mut out = bytes.to_vec();
    let mut i = 0usize;

    while i < bytes.len() {
        if let Some(attr_end) = skip_outer_attr(bytes, i) {
            if is_cfg_test_attr(bytes, i, attr_end) {
                let item_end = find_guarded_item_end(bytes, attr_end);
                for b in &mut out[i..item_end] {
                    if *b != b'\n' {
                        *b = b' ';
                    }
                }
                i = item_end;
            } else {
                i = attr_end;
            }
        } else {
            i += 1;
        }
    }
    String::from_utf8(out).expect("masking ASCII spans preserves UTF-8")
}

/// Returns `(1-based line_number, code_line, raw_line, prev_raw_line)` for every
/// line in `content`, where `code_line` has comments, strings, char literals,
/// and `#[cfg(test)]`-guarded items masked to spaces.
fn production_lines(content: &str) -> Vec<(usize, String, &str, &str)> {
    let raw_lines: Vec<&str> = content.lines().collect();
    let stripped = strip_non_code_file(content);
    let masked = mask_cfg_test_items(&stripped);
    let masked_lines: Vec<&str> = masked.split('\n').collect();

    raw_lines
        .iter()
        .enumerate()
        .map(|(idx, raw)| {
            let code = masked_lines.get(idx).copied().unwrap_or("").to_string();
            let prev = if idx > 0 { raw_lines[idx - 1] } else { "" };
            (idx + 1, code, *raw, prev)
        })
        .collect()
}

/// Detects an identifier-bounded macro invocation such as `panic!(...)`,
/// `panic ! (...)`, or multi-line `panic!\n(...)`, without matching
/// `my_panic!(...)` or text inside string literals/comments (when passed code
/// stripped by `strip_non_code_file`).
fn contains_macro_call(stripped_code: &str, macro_ident: &str) -> bool {
    let bytes = stripped_code.as_bytes();
    let needle = macro_ident.as_bytes();
    let mut pos = 0usize;
    while pos + needle.len() < bytes.len() {
        let Some(rel) = stripped_code[pos..].find(macro_ident) else {
            return false;
        };
        let start = pos + rel;
        let prev_is_ident = start > 0 && is_ident_byte(bytes[start - 1]);
        let after = start + needle.len();
        let next_is_ident = after < bytes.len() && is_ident_byte(bytes[after]);
        if !prev_is_ident && !next_is_ident {
            let bang_pos = skip_ws(bytes, after);
            if bang_pos < bytes.len() && bytes[bang_pos] == b'!' {
                let delim_pos = skip_ws(bytes, bang_pos + 1);
                if delim_pos < bytes.len() && matches!(bytes[delim_pos], b'(' | b'[' | b'{') {
                    return true;
                }
            }
        }
        pos = start + 1;
    }
    false
}

/// Patterns that are allowed (preceded by a SAFETY comment or in an approved form).
fn is_allowed_unwrap(code_line: &str, prev_raw_line: &str) -> bool {
    let stripped = code_line
        .replace(".unwrap_or_else", "")
        .replace(".unwrap_or_default", "")
        .replace(".unwrap_or", "");
    if !stripped.contains(".unwrap()") && code_line.contains(".unwrap_or") {
        return true;
    }
    if prev_raw_line.trim().starts_with("// SAFETY:") {
        return true;
    }
    if !code_line.contains(".unwrap()") {
        return true;
    }
    false
}

#[test]
fn no_bare_unwrap_in_production_sources() {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let files = collect_production_files(manifest_dir);
    let mut violations: Vec<String> = Vec::new();

    for rel_path in &files {
        let full_path = manifest_dir.join(rel_path);
        let content = match fs::read_to_string(&full_path) {
            Ok(c) => c,
            Err(e) => {
                violations.push(format!("Cannot read {rel_path}: {e}"));
                continue;
            }
        };

        for (line_num, code_line, raw_line, prev_raw) in production_lines(&content) {
            if code_line.contains(".unwrap()") && !is_allowed_unwrap(&code_line, prev_raw) {
                violations.push(format!(
                    "{}:{}: bare .unwrap() — use .expect(\"reason\") or propagate with ?\n  {}",
                    rel_path,
                    line_num,
                    raw_line.trim()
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
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let files = collect_production_files(manifest_dir);
    let mut violations: Vec<String> = Vec::new();

    for rel_path in &files {
        let full_path = manifest_dir.join(rel_path);
        let Ok(content) = fs::read_to_string(&full_path) else {
            violations.push(format!(
                "{rel_path}: file missing or unreadable — cannot audit lock acquires"
            ));
            continue;
        };

        for (line_num, code_line, raw_line, _) in production_lines(&content) {
            let stripped = code_line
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
                    line_num,
                    raw_line.trim()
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
    let raw_lines: Vec<&str> = content.lines().collect();
    let stripped = strip_non_code_file(&content);
    let code_lines: Vec<&str> = stripped.split('\n').collect();

    let fn_prefixes = [
        "pub fn try_compile_plan(",
        "pub fn try_compile_plan_with_scan(",
        "pub(crate) fn compile_node(",
        "pub fn compile_plan(",
        "pub fn compile_plan_with_scan(",
    ];

    let mut checked_fns = 0usize;
    let mut violations = Vec::new();
    let mut i = 0usize;
    while i < raw_lines.len() {
        let trimmed = raw_lines[i].trim();
        if fn_prefixes.iter().any(|prefix| trimmed.starts_with(prefix)) {
            checked_fns += 1;
            let fn_start_line = i + 1;
            let mut fn_stripped_body = String::new();
            let mut depth = 0i32;
            let mut saw_open = false;
            while i < raw_lines.len() {
                let line = raw_lines[i];
                let code = code_lines.get(i).copied().unwrap_or("");
                fn_stripped_body.push_str(code);
                fn_stripped_body.push('\n');
                if code.contains(".expect(") || code.contains(".unwrap()") {
                    violations.push(format!("src/query/volcano.rs:{}: {}", i + 1, line.trim()));
                }
                for ch in code.chars() {
                    if ch == '{' {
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
            for forbidden in ["panic", "todo", "unimplemented", "unreachable"] {
                if contains_macro_call(&fn_stripped_body, forbidden) {
                    violations.push(format!(
                        "src/query/volcano.rs:{fn_start_line}: forbidden `{forbidden}!` macro in plan compilation function"
                    ));
                }
            }
            continue;
        }
        i += 1;
    }

    assert_eq!(
        checked_fns,
        fn_prefixes.len(),
        "expected to audit all volcano plan compilation functions"
    );
    assert!(
        violations.is_empty(),
        "volcano plan compilation must return execution errors instead of panicking:\n{}",
        violations.join("\n")
    );
}

#[test]
fn production_lines_resumes_after_cfg_test_items_and_macro_scanner_ignores_strings() {
    let sample = r##"
pub fn before_test_item() -> i32 {
    let _multiline = r#"
#[cfg(test)]
Some(3).unwrap()
"#;
    Some(1).expect("ok")
}

#[cfg(test)] fn inline_test_fn() { Some(11).unwrap(); }

#[cfg(test)]
#[allow(dead_code)] pub(crate) fn attr_same_line_fn() -> i32 {
    Some(42).unwrap()
}

#[cfg(test)]
pub(crate) use std::collections::{HashMap, HashSet};

#[cfg(test)]
pub(crate) const BLOCK_C: usize = { 1 + 1 };

#[cfg(test)]
pub(crate) const fn test_only_const_fn() -> char {
    let _b = b'{';
    '\''
}

pub fn after_test_items() -> i32 {
    let _quote = '\'';
    Some(7).unwrap()
}

#[cfg(test)]
mod tests {
    #[test]
    fn t() {
        Some(9).unwrap();
    }
}
"##;

    let scanned = production_lines(sample);
    let unwrapped_lines: Vec<(usize, &str)> = scanned
        .iter()
        .filter(|(_, code, _, _)| code.contains(".unwrap()"))
        .map(|(n, _, raw, _)| (*n, *raw))
        .collect();
    assert_eq!(
        unwrapped_lines.len(),
        1,
        "only the production unwrap after all #[cfg(test)] items should be flagged: {unwrapped_lines:?}"
    );
    assert!(
        unwrapped_lines[0].1.contains("Some(7).unwrap()"),
        "expected production Some(7).unwrap(), got {:?}",
        unwrapped_lines[0]
    );
    assert_eq!(
        unwrapped_lines[0].0, 31,
        "exact 1-based line number must be preserved across multi-line strings and cfg(test) items"
    );

    let escaped_quote = strip_non_code_file(r#"let pair = ('\'', "panic!(not_code)");"#);
    assert!(!contains_macro_call(&escaped_quote, "panic"));
    let quoted = strip_non_code_file(r#"let msg = "never call panic!(boom) here";"#);
    assert!(!contains_macro_call(&quoted, "panic"));
    let custom = strip_non_code_file("my_panic!(123);");
    assert!(!contains_macro_call(&custom, "panic"));
    let real = strip_non_code_file("panic!(\"boom\");");
    assert!(contains_macro_call(&real, "panic"));
    let spaced = strip_non_code_file("unreachable! (\"bad\");");
    assert!(contains_macro_call(&spaced, "unreachable"));
    let space_before_bang = strip_non_code_file("panic ! (\"spaced\");");
    assert!(contains_macro_call(&space_before_bang, "panic"));
    let multiline_macro = strip_non_code_file("todo\n!\n(\"later\");");
    assert!(contains_macro_call(&multiline_macro, "todo"));
}

#[test]
fn cfg_compound_predicates_trailing_struct_fields_and_const_generic_impls() {
    let sample = r"
struct Holder {
    a: i32,
    #[cfg(test)]
    test_field_without_comma: Option<i32>
}

pub fn prod_after_trailing_cfg_field() -> i32 {
    Some(101).unwrap()
}

#[cfg(all(test, unix))]
mod unix_only_tests {
    fn t() { Some(202).unwrap(); }
}

#[cfg(any(test, unix))]
pub fn compiles_in_unix_prod() -> i32 {
    Some(303).unwrap()
}

#[cfg(test)]
impl<const N: usize> Trait<{ N + 1 }> for Holder {
    fn helper() {
        Some(404).unwrap();
    }
}

pub fn prod_after_const_generic_impl() -> i32 {
    Some(505).unwrap()
}
";

    let scanned = production_lines(sample);
    let flagged: Vec<&str> = scanned
        .iter()
        .filter(|(_, code, _, _)| code.contains(".unwrap()"))
        .map(|(_, _, raw, _)| raw.trim())
        .collect();
    assert_eq!(
        flagged,
        vec![
            "Some(101).unwrap()",
            "Some(303).unwrap()",
            "Some(505).unwrap()",
        ],
        "expected trailing-field prod fn, any(test, unix) fn, and post-impl prod fn to be audited while all(test, unix) and const-generic test impl are skipped: {flagged:?}"
    );
}
