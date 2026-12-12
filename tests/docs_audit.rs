#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::Duration;

use mpmc_queue::{CancelContext, MAX_QUEUE_MEMORY, Queue, QueueConfig, QueueError};

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(prefix: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = env::temp_dir().join(format!(
            "mpmc_queue_docs_audit_{prefix}_{}_{}",
            std::process::id(),
            id
        ));
        fs::create_dir_all(&dir).expect("create temp dir for docs_audit negative test");
        Self { path: dir }
    }

    fn write_file(&self, rel: &str, content: &str) -> PathBuf {
        let target = self.path.join(rel);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent).expect("create temp parent dirs");
        }
        fs::write(&target, content).expect("write temp fixture file");
        target
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

// ============================================================================
// Markdown parsing helpers (pure std, zero unsafe, zero external crates)
// ============================================================================

#[derive(Clone, Copy, Debug)]
struct FenceState {
    ch: char,
    len: usize,
}

/// Updates fenced code block state for a single line.
/// Returns `true` if this line is inside (or opens/closes) a fenced code block.
fn step_fence(fence: &mut Option<FenceState>, line: &str) -> bool {
    let trimmed = line.trim_start();
    if let Some(active) = *fence {
        let count = trimmed.chars().take_while(|&c| c == active.ch).count();
        if count >= active.len && trimmed[count..].trim().is_empty() {
            *fence = None;
        }
        return true;
    }

    let first = match trimmed.chars().next() {
        Some(c @ ('`' | '~')) => c,
        _ => return false,
    };
    let count = trimmed.chars().take_while(|&c| c == first).count();
    if count >= 3 {
        let rest = &trimmed[count..];
        // Backtick info strings cannot contain backticks (CommonMark §4.5);
        // prevents inline triple-backtick spans from opening a fence.
        if first == '`' && rest.contains('`') {
            return false;
        }
        *fence = Some(FenceState {
            ch: first,
            len: count,
        });
        return true;
    }
    false
}

/// Advances `idx` past an inline backtick code span starting at `chars[idx] == '`'`.
fn skip_backtick_span(chars: &[(usize, char)], mut idx: usize) -> usize {
    let mut open_len = 0usize;
    while idx < chars.len() && chars[idx].1 == '`' {
        open_len += 1;
        idx += 1;
    }
    let after_open = idx;
    while idx < chars.len() {
        if chars[idx].1 == '`' {
            let mut close_len = 0usize;
            while idx < chars.len() && chars[idx].1 == '`' {
                close_len += 1;
                idx += 1;
            }
            if close_len == open_len {
                return idx;
            }
        } else {
            idx += 1;
        }
    }
    after_open
}

/// Extracts all Markdown inline link targets `[label](target)` from a single
/// non-fenced line, skipping inline backticked code spans outside link labels.
fn extract_markdown_links(line: &str) -> Vec<String> {
    let chars: Vec<(usize, char)> = line.char_indices().collect();
    let mut links = Vec::new();
    let mut i = 0usize;

    while i < chars.len() {
        match chars[i].1 {
            '\\' => {
                i = (i + 2).min(chars.len());
            }
            '`' => {
                i = skip_backtick_span(&chars, i);
            }
            '[' => {
                let mut j = i + 1;
                let mut depth = 1usize;
                while j < chars.len() && depth > 0 {
                    match chars[j].1 {
                        '\\' => j = (j + 2).min(chars.len()),
                        '`' => j = skip_backtick_span(&chars, j),
                        '[' => {
                            depth += 1;
                            j += 1;
                        }
                        ']' => {
                            depth -= 1;
                            j += 1;
                        }
                        _ => j += 1,
                    }
                }
                if depth == 0
                    && j < chars.len()
                    && chars[j].1 == '('
                    && let Some((target, next_idx)) = parse_link_destination(line, &chars, j + 1)
                {
                    links.push(target);
                    i = next_idx;
                    continue;
                }
                i += 1;
            }
            _ => i += 1,
        }
    }
    links
}

/// Parses the destination inside `(...)` starting right after `(`.
/// Returns `(destination, index_after_closing_paren)`.
fn parse_link_destination(
    line: &str,
    chars: &[(usize, char)],
    mut idx: usize,
) -> Option<(String, usize)> {
    while idx < chars.len() && chars[idx].1.is_whitespace() {
        idx += 1;
    }
    if idx >= chars.len() {
        return None;
    }

    // Angle-bracketed destination: (<path/with spaces.md> "optional title")
    if chars[idx].1 == '<' {
        let start_byte = chars[idx].0 + 1;
        idx += 1;
        while idx < chars.len() && chars[idx].1 != '>' {
            if chars[idx].1 == '\\' && idx + 1 < chars.len() {
                idx += 2;
            } else {
                idx += 1;
            }
        }
        if idx >= chars.len() {
            return None;
        }
        let end_byte = chars[idx].0;
        let dest = line[start_byte..end_byte].trim().to_owned();
        idx += 1;
        while idx < chars.len() && chars[idx].1 != ')' {
            if chars[idx].1 == '\\' && idx + 1 < chars.len() {
                idx += 2;
            } else {
                idx += 1;
            }
        }
        if idx < chars.len() && chars[idx].1 == ')' {
            return Some((dest, idx + 1));
        }
        return None;
    }

    let start_byte = chars[idx].0;
    let mut paren_depth = 0usize;
    let mut dest_end_byte: Option<usize> = None;

    while idx < chars.len() {
        let (byte_pos, ch) = chars[idx];
        match ch {
            '\\' if idx + 1 < chars.len() => {
                idx += 2;
            }
            '(' => {
                paren_depth += 1;
                idx += 1;
            }
            ')' => {
                if paren_depth == 0 {
                    let end = dest_end_byte.unwrap_or(byte_pos);
                    return Some((line[start_byte..end].trim().to_owned(), idx + 1));
                }
                paren_depth -= 1;
                idx += 1;
            }
            c if c.is_whitespace() && paren_depth == 0 => {
                if dest_end_byte.is_none() {
                    dest_end_byte = Some(byte_pos);
                }
                idx += 1;
            }
            _ => idx += 1,
        }
    }
    None
}

/// Computes a GitHub-style heading anchor slug matching GitHub and Go's `githubSlug`.
fn github_heading_slug(heading: &str) -> String {
    let mut out = String::with_capacity(heading.len());
    for ch in heading.to_lowercase().chars() {
        if ch.is_alphanumeric() || ch == '-' || ch == '_' {
            out.push(ch);
        } else if ch == ' ' {
            out.push('-');
        }
    }
    out
}

/// Extracts all GitHub-style heading anchors from a Markdown document, applying
/// `-1`, `-2`, ... suffixes to duplicate headings.
fn extract_heading_slugs(content: &str) -> BTreeSet<String> {
    let mut slugs = BTreeSet::new();
    let mut counts: HashMap<String, usize> = HashMap::new();
    let mut fence = None;

    for line in content.lines() {
        if step_fence(&mut fence, line) {
            continue;
        }
        let trimmed = line.trim();
        let hashes = trimmed.chars().take_while(|&c| c == '#').count();
        if !(1..=6).contains(&hashes) {
            continue;
        }
        let after_hashes = &trimmed[hashes..];
        if !after_hashes.starts_with(' ') && !after_hashes.starts_with('\t') {
            continue;
        }
        let mut heading = after_hashes.trim();
        // Strip optional ATX closing hash sequence preceded by whitespace.
        let without_trailing_hashes = heading.trim_end_matches('#');
        if without_trailing_hashes.len() < heading.len()
            && (without_trailing_hashes.is_empty()
                || without_trailing_hashes.ends_with(' ')
                || without_trailing_hashes.ends_with('\t'))
        {
            heading = without_trailing_hashes.trim();
        }
        if heading.is_empty() {
            continue;
        }

        let base = github_heading_slug(heading);
        let count = counts.entry(base.clone()).or_insert(0);
        if *count == 0 {
            slugs.insert(base);
        } else {
            slugs.insert(format!("{base}-{}", *count));
        }
        *count += 1;
    }
    slugs
}

fn load_heading_slugs_cached(
    path: &Path,
    cache: &mut HashMap<PathBuf, BTreeSet<String>>,
) -> BTreeSet<String> {
    let key = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    if let Some(existing) = cache.get(&key) {
        return existing.clone();
    }
    let slugs = fs::read_to_string(&key)
        .map(|raw| extract_heading_slugs(&raw))
        .unwrap_or_default();
    cache.insert(key, slugs.clone());
    slugs
}

fn collect_markdown_files(root: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for rel in [
        "README.md",
        "CONTRIBUTING.md",
        "CHANGELOG.md",
        "AGENTS.md",
        "examples/README.md",
    ] {
        let p = root.join(rel);
        assert!(
            p.exists(),
            "expected repository markdown file {}",
            p.display()
        );
        files.push(p);
    }

    fn walk_md(dir: &Path, out: &mut Vec<PathBuf>) {
        let mut entries: Vec<_> = fs::read_dir(dir)
            .unwrap_or_else(|e| panic!("read_dir {}: {e}", dir.display()))
            .map(|res| res.expect("dir entry"))
            .collect();
        entries.sort_by_key(|e| e.path());
        for entry in entries {
            let path = entry.path();
            if path.is_dir() {
                if path.file_name().and_then(|n| n.to_str()) == Some("superpowers") {
                    continue;
                }
                walk_md(&path, out);
            } else if path.extension().and_then(|ext| ext.to_str()) == Some("md") {
                out.push(path);
            }
        }
    }

    walk_md(&root.join("docs"), &mut files);
    files.sort();
    files
}

fn audit_doc_links_and_anchors(
    doc_path: &Path,
    slug_cache: &mut HashMap<PathBuf, BTreeSet<String>>,
) -> Vec<String> {
    let raw = match fs::read_to_string(doc_path) {
        Ok(s) => s,
        Err(err) => return vec![format!("read {}: {err}", doc_path.display())],
    };

    let mut errs = Vec::new();
    let mut fence = None;
    let parent_dir = doc_path.parent().unwrap_or_else(|| Path::new("."));

    for (line_idx, line) in raw.lines().enumerate() {
        if step_fence(&mut fence, line) {
            continue;
        }
        let line_no = line_idx + 1;
        for target in extract_markdown_links(line) {
            if target.starts_with("http://")
                || target.starts_with("https://")
                || target.starts_with("mailto:")
            {
                continue;
            }
            if target.is_empty() {
                errs.push(format!(
                    "{}:{line_no}: empty link target",
                    doc_path.display()
                ));
                continue;
            }

            let (file_part, anchor_part) = match target.split_once('#') {
                Some((file, anchor)) => (file, Some(anchor)),
                None => (target.as_str(), None),
            };

            let target_path = if file_part.is_empty() {
                doc_path.to_path_buf()
            } else {
                let candidate = parent_dir.join(file_part);
                match fs::canonicalize(&candidate) {
                    Ok(canon) => canon,
                    Err(_) => {
                        errs.push(format!(
                            "{}:{line_no}: broken link `{target}` (resolved to {})",
                            doc_path.display(),
                            candidate.display()
                        ));
                        continue;
                    }
                }
            };

            if let Some(anchor) = anchor_part
                && !anchor.is_empty()
            {
                if !target_path.is_file() {
                    errs.push(format!(
                        "{}:{line_no}: anchor `#{anchor}` targets non-file {}",
                        doc_path.display(),
                        target_path.display()
                    ));
                    continue;
                }
                let slugs = load_heading_slugs_cached(&target_path, slug_cache);
                if !slugs.contains(anchor) {
                    errs.push(format!(
                        "{}:{line_no}: broken anchor `#{anchor}` in {}",
                        doc_path.display(),
                        target_path.display()
                    ));
                }
            }
        }
    }

    errs
}

// ============================================================================
// Prometheus 0.0.4 parsing & docs/OPERATIONS.md auditing helpers
// ============================================================================

#[derive(Debug, Clone, PartialEq, Eq)]
struct PrometheusFamily {
    kind: String,
    has_help: bool,
    sample_count: usize,
}

fn parse_prometheus_004(
    text: &str,
    expected_queue_label: &str,
) -> Result<BTreeMap<String, PrometheusFamily>, String> {
    let mut families: BTreeMap<String, PrometheusFamily> = BTreeMap::new();
    let expected_label_fragment = format!("queue=\"{expected_queue_label}\"");

    for (idx, raw_line) in text.lines().enumerate() {
        let line_no = idx + 1;
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        if let Some(rest) = line.strip_prefix("# HELP ") {
            let mut parts = rest.splitn(2, ' ');
            let name = parts.next().unwrap_or("");
            let help = parts.next().unwrap_or("").trim();
            if name.is_empty() || help.is_empty() {
                return Err(format!("line {line_no}: malformed # HELP line: {line}"));
            }
            let entry = families
                .entry(name.to_owned())
                .or_insert_with(|| PrometheusFamily {
                    kind: String::new(),
                    has_help: false,
                    sample_count: 0,
                });
            entry.has_help = true;
            continue;
        }
        if let Some(rest) = line.strip_prefix("# TYPE ") {
            let mut parts = rest.split_whitespace();
            let name = parts.next().unwrap_or("");
            let kind = parts.next().unwrap_or("");
            if name.is_empty() || !matches!(kind, "counter" | "gauge") || parts.next().is_some() {
                return Err(format!("line {line_no}: malformed # TYPE line: {line}"));
            }
            let entry = families
                .entry(name.to_owned())
                .or_insert_with(|| PrometheusFamily {
                    kind: String::new(),
                    has_help: false,
                    sample_count: 0,
                });
            if !entry.kind.is_empty() {
                return Err(format!(
                    "line {line_no}: duplicate # TYPE header for `{name}`"
                ));
            }
            entry.kind = kind.to_owned();
            continue;
        }
        if line.starts_with('#') {
            continue;
        }

        // Sample line: <metric_name>{<labels>} <value>
        let Some((metric_and_labels, value_str)) = line.rsplit_once(' ') else {
            return Err(format!("line {line_no}: malformed sample line: {line}"));
        };
        let value: f64 = value_str
            .parse()
            .map_err(|e| format!("line {line_no}: non-numeric value `{value_str}`: {e}"))?;
        if !value.is_finite() {
            return Err(format!(
                "line {line_no}: non-finite Prometheus sample value `{value_str}`"
            ));
        }

        let (name, labels) = match metric_and_labels.split_once('{') {
            Some((n, rest)) => (n, rest.strip_suffix('}').unwrap_or("")),
            None => (metric_and_labels, ""),
        };
        if !labels.contains(&expected_label_fragment) {
            return Err(format!(
                "line {line_no}: sample `{name}` missing label `{expected_label_fragment}`"
            ));
        }
        let Some(entry) = families.get_mut(name) else {
            return Err(format!(
                "line {line_no}: sample for undeclared metric `{name}`"
            ));
        };
        if entry.kind.is_empty() {
            return Err(format!(
                "line {line_no}: sample for `{name}` before # TYPE header"
            ));
        }
        entry.sample_count += 1;
    }

    if families.is_empty() {
        return Err("Prometheus output contained zero metric families".to_owned());
    }
    for (name, fam) in &families {
        if fam.kind.is_empty() {
            return Err(format!("metric `{name}` missing # TYPE header"));
        }
        if !fam.has_help {
            return Err(format!("metric `{name}` missing # HELP header"));
        }
        if fam.sample_count == 0 {
            return Err(format!("metric `{name}` had zero sample lines"));
        }
    }
    Ok(families)
}

fn is_prom_ident_char(ch: char) -> bool {
    ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_'
}

fn is_ident_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || ch == '_'
}

/// Extracts all inline backticked spans on a single non-fenced Markdown line.
fn extract_inline_code_spans(line: &str) -> Vec<&str> {
    let chars: Vec<(usize, char)> = line.char_indices().collect();
    let mut spans = Vec::new();
    let mut i = 0usize;

    while i < chars.len() {
        if chars[i].1 == '\\' {
            i = (i + 2).min(chars.len());
            continue;
        }
        if chars[i].1 == '`' {
            let mut open_len = 0usize;
            while i < chars.len() && chars[i].1 == '`' {
                open_len += 1;
                i += 1;
            }
            if i >= chars.len() {
                break;
            }
            let content_start = chars[i].0;
            let mut j = i;
            let mut found = None;
            while j < chars.len() {
                if chars[j].1 == '`' {
                    let close_start = chars[j].0;
                    let mut close_len = 0usize;
                    while j < chars.len() && chars[j].1 == '`' {
                        close_len += 1;
                        j += 1;
                    }
                    if close_len == open_len {
                        found = Some((close_start, j));
                        break;
                    }
                } else {
                    j += 1;
                }
            }
            if let Some((content_end, next_i)) = found {
                spans.push(&line[content_start..content_end]);
                i = next_i;
            }
        } else {
            i += 1;
        }
    }
    spans
}

/// Finds all `mpmc_queue_<ident>` metric tokens inside a code span.
fn extract_prom_tokens_from_span(span: &str) -> Vec<&str> {
    let prefix = "mpmc_queue_";
    let mut tokens = Vec::new();
    let mut offset = 0usize;

    while let Some(rel_pos) = span[offset..].find(prefix) {
        let start = offset + rel_pos;
        let preceded_by_ident = span[..start].chars().next_back().is_some_and(is_ident_char);
        let after_prefix = start + prefix.len();
        let mut end = after_prefix;
        for ch in span[after_prefix..].chars() {
            if is_prom_ident_char(ch) {
                end += ch.len_utf8();
            } else {
                break;
            }
        }
        if !preceded_by_ident && end > after_prefix {
            tokens.push(&span[start..end]);
        }
        offset = end.max(start + 1);
    }
    tokens
}

fn parse_pipe_table_cells(trimmed_line: &str) -> Option<Vec<&str>> {
    if !trimmed_line.starts_with('|') {
        return None;
    }
    let inner = trimmed_line.strip_prefix('|')?;
    let inner = inner.strip_suffix('|').unwrap_or(inner);
    let cells: Vec<&str> = inner.split('|').map(str::trim).collect();
    if cells.len() >= 2 { Some(cells) } else { None }
}

fn audit_prometheus_catalog(
    label: &str,
    content: &str,
    live: &BTreeMap<String, PrometheusFamily>,
) -> Vec<String> {
    let mut errs = Vec::new();
    let mut documented: BTreeMap<String, String> = BTreeMap::new();
    let mut fence = None;

    for (line_idx, line) in content.lines().enumerate() {
        if step_fence(&mut fence, line) {
            continue;
        }
        let line_no = line_idx + 1;
        let trimmed = line.trim();

        if let Some(cells) = parse_pipe_table_cells(trimmed)
            && let Some(metric) = cells[0].strip_prefix('`').and_then(|s| s.strip_suffix('`'))
            && let Some(suffix) = metric.strip_prefix("mpmc_queue_")
            && !suffix.is_empty()
            && suffix.chars().all(is_prom_ident_char)
        {
            let kind = cells[1];
            if documented
                .insert(metric.to_owned(), kind.to_owned())
                .is_some()
            {
                errs.push(format!(
                    "{label}:{line_no}: duplicate Prometheus catalog table row `{metric}`"
                ));
            }
        }

        for span in extract_inline_code_spans(line) {
            for tok in extract_prom_tokens_from_span(span) {
                if !live.contains_key(tok) {
                    errs.push(format!(
                        "{label}:{line_no}: unknown Prometheus metric reference `{tok}`"
                    ));
                }
            }
        }
    }

    for (name, family) in live {
        match documented.get(name) {
            None => errs.push(format!(
                "{label}: missing live Prometheus metric `{name}` ({})",
                family.kind
            )),
            Some(got_kind) if got_kind != &family.kind => errs.push(format!(
                "{label}: metric `{name}` documented as `{got_kind}`, want `{}`",
                family.kind
            )),
            Some(_) => {}
        }
    }
    for name in documented.keys() {
        if !live.contains_key(name) {
            errs.push(format!(
                "{label}: documented Prometheus metric `{name}` is not exported"
            ));
        }
    }

    errs
}

// ============================================================================
// Rust source lexical helpers (for qctl command match & lib.rs pub use)
// ============================================================================

/// Strips `//` line comments and `/* ... */` block comments from Rust source
/// while preserving string literals (`"..."`) verbatim.
fn strip_rust_comments(source: &str) -> String {
    let bytes = source.as_bytes();
    let mut out = String::with_capacity(source.len());
    let mut i = 0usize;

    while i < bytes.len() {
        if bytes[i] == b'"' {
            out.push('"');
            i += 1;
            while i < bytes.len() {
                let b = bytes[i];
                out.push(b as char);
                i += 1;
                if b == b'\\' && i < bytes.len() {
                    out.push(bytes[i] as char);
                    i += 1;
                } else if b == b'"' {
                    break;
                }
            }
            continue;
        }
        if bytes[i] == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if bytes[i] == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            let mut depth = 1usize;
            while i + 1 < bytes.len() && depth > 0 {
                if bytes[i] == b'/' && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            out.push(' ');
            continue;
        }
        // Safe to copy UTF-8 char at `i`.
        let ch = source[i..].chars().next().expect("valid char boundary");
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// Parses `src/bin/qctl.rs` and returns every string-literal command handled by
/// `match cmd { ... }` inside `fn run`.
fn load_qctl_commands(source: &str) -> Result<BTreeSet<String>, String> {
    let clean = strip_rust_comments(source);
    let run_pos = clean
        .find("fn run")
        .ok_or_else(|| "could not find `fn run` in src/bin/qctl.rs".to_owned())?;
    let after_run = &clean[run_pos..];
    let match_rel = after_run
        .find("match cmd")
        .ok_or_else(|| "could not find `match cmd` inside `fn run`".to_owned())?;
    let after_match = &after_run[match_rel + "match cmd".len()..];
    let open_brace_rel = after_match
        .find('{')
        .ok_or_else(|| "could not find `{` opening `match cmd`".to_owned())?;
    let body = &after_match[open_brace_rel + 1..];

    let bytes = body.as_bytes();
    let mut cmds = BTreeSet::new();
    let mut i = 0usize;

    loop {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() || bytes[i] == b'}' {
            break;
        }

        // Parse match arm pattern up to `=>`.
        let pat_start = i;
        let mut found_arrow = false;
        while i + 1 < bytes.len() {
            if bytes[i] == b'"' {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\\' && i + 1 < bytes.len() {
                        i += 2;
                    } else if bytes[i] == b'"' {
                        i += 1;
                        break;
                    } else {
                        i += 1;
                    }
                }
                continue;
            }
            if bytes[i] == b'=' && bytes[i + 1] == b'>' {
                found_arrow = true;
                break;
            }
            i += 1;
        }
        if !found_arrow {
            return Err("unexpected end of `match cmd` before `=>`".to_owned());
        }
        let pattern = &body[pat_start..i];
        extract_quoted_literals(pattern, &mut cmds)?;

        // Advance past `=>` and whitespace.
        i += 2;
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }

        // Skip arm body: either `{ ... }` block (with optional `,`) or expression up to `,` / `}`.
        if i < bytes.len() && bytes[i] == b'{' {
            i = skip_balanced_block(bytes, i, b'{', b'}')?;
            while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            if i < bytes.len() && bytes[i] == b',' {
                i += 1;
            }
        } else {
            let mut paren = 0usize;
            let mut bracket = 0usize;
            let mut brace = 0usize;
            while i < bytes.len() {
                match bytes[i] {
                    b'"' => {
                        i += 1;
                        while i < bytes.len() {
                            if bytes[i] == b'\\' && i + 1 < bytes.len() {
                                i += 2;
                            } else if bytes[i] == b'"' {
                                i += 1;
                                break;
                            } else {
                                i += 1;
                            }
                        }
                    }
                    b'(' => {
                        paren += 1;
                        i += 1;
                    }
                    b')' => {
                        paren = paren.saturating_sub(1);
                        i += 1;
                    }
                    b'[' => {
                        bracket += 1;
                        i += 1;
                    }
                    b']' => {
                        bracket = bracket.saturating_sub(1);
                        i += 1;
                    }
                    b'{' => {
                        brace += 1;
                        i += 1;
                    }
                    b'}' => {
                        if paren == 0 && bracket == 0 && brace == 0 {
                            break;
                        }
                        brace = brace.saturating_sub(1);
                        i += 1;
                    }
                    b',' if paren == 0 && bracket == 0 && brace == 0 => {
                        i += 1;
                        break;
                    }
                    _ => i += 1,
                }
            }
        }
    }

    if cmds.is_empty() {
        return Err("no commands extracted from `match cmd` in src/bin/qctl.rs".to_owned());
    }
    Ok(cmds)
}

fn extract_quoted_literals(pattern: &str, out: &mut BTreeSet<String>) -> Result<(), String> {
    let bytes = pattern.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'"' {
            i += 1;
            let mut lit = String::new();
            while i < bytes.len() && bytes[i] != b'"' {
                if bytes[i] == b'\\' && i + 1 < bytes.len() {
                    lit.push(bytes[i + 1] as char);
                    i += 2;
                } else {
                    let ch = pattern[i..].chars().next().expect("valid char");
                    lit.push(ch);
                    i += ch.len_utf8();
                }
            }
            if i >= bytes.len() {
                return Err(format!(
                    "unterminated string literal in pattern `{pattern}`"
                ));
            }
            i += 1;
            if !lit.is_empty() {
                out.insert(lit);
            }
        } else {
            i += 1;
        }
    }
    Ok(())
}

fn skip_balanced_block(bytes: &[u8], start: usize, open: u8, close: u8) -> Result<usize, String> {
    let mut i = start;
    let mut depth = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'"' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\\' && i + 1 < bytes.len() {
                    i += 2;
                } else if bytes[i] == b'"' {
                    i += 1;
                    break;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        if bytes[i] == open {
            depth += 1;
        } else if bytes[i] == close {
            depth -= 1;
            if depth == 0 {
                return Ok(i + 1);
            }
        }
        i += 1;
    }
    Err("unbalanced block in `match cmd`".to_owned())
}

fn audit_qctl_commands(label: &str, content: &str, cli_commands: &BTreeSet<String>) -> Vec<String> {
    let mut errs = Vec::new();
    let mut documented = BTreeSet::new();
    let mut in_command_section = false;
    let mut fence = None;

    for (line_idx, line) in content.lines().enumerate() {
        if step_fence(&mut fence, line) {
            continue;
        }
        let line_no = line_idx + 1;
        let trimmed = line.trim();
        if trimmed.starts_with("## ") {
            in_command_section = trimmed == "## Command Reference";
            continue;
        }
        if !in_command_section {
            continue;
        }
        if let Some(cells) = parse_pipe_table_cells(trimmed)
            && let Some(cmd_spec) = cells[0].strip_prefix('`').and_then(|s| s.strip_suffix('`'))
            && let Some(cmd) = cmd_spec.split_whitespace().next()
        {
            let is_cmd_token = !cmd.is_empty()
                && cmd
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-');
            if is_cmd_token && !documented.insert(cmd.to_owned()) {
                errs.push(format!("{label}:{line_no}: duplicate qctl command `{cmd}`"));
            }
        }
    }

    for cmd in cli_commands {
        if !documented.contains(cmd) {
            errs.push(format!("{label}: missing qctl command `{cmd}`"));
        }
    }
    for cmd in &documented {
        if !cli_commands.contains(cmd) {
            errs.push(format!(
                "{label}: documented qctl command `{cmd}` does not exist in src/bin/qctl.rs"
            ));
        }
    }

    errs
}

// ============================================================================
// src/lib.rs `pub use` re-export parser & docs/API.md audit helpers
// ============================================================================

fn load_lib_reexports(source: &str) -> Result<BTreeSet<String>, String> {
    let clean = strip_rust_comments(source);
    let mut exports = BTreeSet::new();
    let mut offset = 0usize;

    while let Some(rel) = clean[offset..].find("pub use ") {
        let start = offset + rel;
        let preceded_by_ident = clean[..start]
            .chars()
            .next_back()
            .is_some_and(is_ident_char);
        let after_kw = start + "pub use ".len();
        if preceded_by_ident {
            offset = after_kw;
            continue;
        }
        let Some(semi_rel) = clean[after_kw..].find(';') else {
            return Err("unterminated `pub use` statement in src/lib.rs".to_owned());
        };
        let tree = clean[after_kw..after_kw + semi_rel].trim();
        parse_use_tree(tree, &mut exports);
        offset = after_kw + semi_rel + 1;
    }

    if exports.is_empty() {
        return Err("no `pub use` re-exports parsed from src/lib.rs".to_owned());
    }
    Ok(exports)
}

fn parse_use_tree(tree: &str, out: &mut BTreeSet<String>) {
    for part in split_top_level_commas(tree) {
        let item = part.trim();
        if item.is_empty() {
            continue;
        }
        if let Some(open) = item.find('{')
            && let Some(close) = item.rfind('}')
        {
            parse_use_tree(&item[open + 1..close], out);
            continue;
        }
        let exported = if let Some((_, alias)) = item.split_once(" as ") {
            alias.trim()
        } else {
            item.rsplit("::").next().unwrap_or(item).trim()
        };
        if !exported.is_empty() && exported != "self" && exported != "*" {
            out.insert(exported.to_owned());
        }
    }
}

fn split_top_level_commas(input: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut depth = 0usize;
    let mut start = 0usize;
    for (idx, ch) in input.char_indices() {
        match ch {
            '{' => depth += 1,
            '}' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => {
                parts.push(&input[start..idx]);
                start = idx + 1;
            }
            _ => {}
        }
    }
    parts.push(&input[start..]);
    parts
}

/// Returns `true` if `ident` appears as a whole identifier in `haystack`
/// (neither preceded nor followed by `[A-Za-z0-9_]`).
fn contains_whole_ident(haystack: &str, ident: &str) -> bool {
    let mut offset = 0usize;
    while let Some(rel) = haystack[offset..].find(ident) {
        let start = offset + rel;
        let end = start + ident.len();
        let before_ok = !haystack[..start]
            .chars()
            .next_back()
            .is_some_and(is_ident_char);
        let after_ok = !haystack[end..].chars().next().is_some_and(is_ident_char);
        if before_ok && after_ok {
            return true;
        }
        offset = start + 1;
    }
    false
}

const STALE_API_IDENTIFIERS: &[&str] = &["dynamic_size_bytes", "prometheus_metrics", "SharedBytes"];

fn audit_api_doc(label: &str, api_md: &str, reexports: &BTreeSet<String>) -> Vec<String> {
    let mut errs = Vec::new();
    for sym in reexports {
        if !contains_whole_ident(api_md, sym) {
            errs.push(format!(
                "{label}: re-exported public item `{sym}` is not documented"
            ));
        }
    }
    for stale in STALE_API_IDENTIFIERS {
        if contains_whole_ident(api_md, stale) {
            errs.push(format!(
                "{label}: contains stale/removed identifier `{stale}`"
            ));
        }
    }
    errs
}

// ============================================================================
// Required audit tests
// ============================================================================

#[test]
fn docs_markdown_links_and_anchors_are_valid() {
    let root = repo_root();
    let md_files = collect_markdown_files(&root);
    assert!(
        md_files.len() >= 15,
        "expected full repository markdown set, found only {}",
        md_files.len()
    );

    let mut slug_cache: HashMap<PathBuf, BTreeSet<String>> = HashMap::new();
    let mut all_errors = Vec::new();

    for path in &md_files {
        let errs = audit_doc_links_and_anchors(path, &mut slug_cache);
        all_errors.extend(errs);
    }

    assert!(
        all_errors.is_empty(),
        "Markdown link/anchor audit failed with {} error(s):\n{}",
        all_errors.len(),
        all_errors.join("\n")
    );

    // Negative self-test: broken file link and broken #anchor must both be caught,
    // while links inside fenced code blocks or inline backtick spans must be ignored.
    let tmp = TempDirGuard::new("links");
    let _target = tmp.write_file(
        "TARGET.md",
        "# Target Heading\n\n## Duplicate\n\n## Duplicate\n",
    );
    let synthetic = tmp.write_file(
        "BROKEN.md",
        "\
# Sample

Valid links: [ok](TARGET.md#target-heading), [dup](TARGET.md#duplicate-1), [ext](https://example.com).
Ignored inline code: `[inline](NO_SUCH_INLINE.md#nope)`.

```markdown
[fenced](NO_SUCH_FENCE.md#nope)
```

~~~markdown
[tilde-fenced](NO_SUCH_TILDE.md#nope)
~~~

Broken file: [missing](NO_SUCH_FILE.md).
Broken anchor: [bad anchor](TARGET.md#nonexistent-heading).
",
    );

    let mut negative_cache = HashMap::new();
    let negative_errs = audit_doc_links_and_anchors(&synthetic, &mut negative_cache);
    assert_eq!(
        negative_errs.len(),
        2,
        "expected exactly 2 errors (broken file + broken anchor), got:\n{}",
        negative_errs.join("\n")
    );
    assert!(
        negative_errs.iter().any(|e| e.contains("NO_SUCH_FILE.md")),
        "expected broken file error, got: {negative_errs:?}"
    );
    assert!(
        negative_errs
            .iter()
            .any(|e| e.contains("#nonexistent-heading")),
        "expected broken anchor error, got: {negative_errs:?}"
    );
}

#[test]
fn docs_prometheus_catalog_matches_exporter() {
    let q = Queue::<String>::new("docs-audit");
    let prom_text = q.get_prometheus_metrics();
    q.close();

    let live = parse_prometheus_004(&prom_text, "docs-audit")
        .expect("live Prometheus 0.0.4 output must parse cleanly");
    assert_eq!(
        live.len(),
        22,
        "expected 22 exported Prometheus metric families, got {}",
        live.len()
    );

    let ops_path = repo_root().join("docs/OPERATIONS.md");
    let ops_content = fs::read_to_string(&ops_path).expect("read docs/OPERATIONS.md");
    let errs = audit_prometheus_catalog("docs/OPERATIONS.md", &ops_content, &live);
    assert!(
        errs.is_empty(),
        "Prometheus catalog audit failed for docs/OPERATIONS.md:\n{}",
        errs.join("\n")
    );

    // Negative self-tests: missing metric, phantom metric, type mismatch, duplicate, stale prose ref.
    let dequeued_row = "| `mpmc_queue_dequeued_total` | counter | Deprecated compatibility counter mirroring `mpmc_queue_dequeued_items_total`. |\n";
    assert!(
        ops_content.contains(dequeued_row),
        "expected docs/OPERATIONS.md to contain canonical dequeued_total row for negative self-test"
    );

    let missing_doc = ops_content.replacen(dequeued_row, "", 1);
    let missing_errs = audit_prometheus_catalog("synthetic_missing.md", &missing_doc, &live);
    assert!(
        missing_errs
            .iter()
            .any(|e| e.contains("missing live Prometheus metric `mpmc_queue_dequeued_total`")),
        "expected missing metric failure, got: {missing_errs:?}"
    );

    let phantom_doc = ops_content.replacen(
        dequeued_row,
        &format!("{dequeued_row}| `mpmc_queue_phantom_total` | counter | Phantom metric. |\n"),
        1,
    );
    let phantom_errs = audit_prometheus_catalog("synthetic_phantom.md", &phantom_doc, &live);
    assert!(
        phantom_errs
            .iter()
            .any(|e| e.contains("mpmc_queue_phantom_total")),
        "expected phantom metric failure, got: {phantom_errs:?}"
    );

    let bad_type_doc = ops_content.replacen(
        "| `mpmc_queue_depth` | gauge |",
        "| `mpmc_queue_depth` | counter |",
        1,
    );
    let bad_type_errs = audit_prometheus_catalog("synthetic_type.md", &bad_type_doc, &live);
    assert!(
        bad_type_errs
            .iter()
            .any(|e| e.contains("documented as `counter`, want `gauge`")),
        "expected type mismatch failure, got: {bad_type_errs:?}"
    );

    let stale_ref_doc = format!("{ops_content}\nSee `mpmc_queue_removed_metric`.\n");
    let stale_ref_errs = audit_prometheus_catalog("synthetic_stale.md", &stale_ref_doc, &live);
    assert!(
        stale_ref_errs
            .iter()
            .any(|e| e.contains("unknown Prometheus metric reference `mpmc_queue_removed_metric`")),
        "expected unknown token failure, got: {stale_ref_errs:?}"
    );
}

#[test]
fn docs_qctl_commands_match_cli() {
    let root = repo_root();
    let qctl_src = fs::read_to_string(root.join("src/bin/qctl.rs")).expect("read src/bin/qctl.rs");
    let cli_commands =
        load_qctl_commands(&qctl_src).expect("extract interactive commands from src/bin/qctl.rs");
    assert!(
        cli_commands.contains("exit") && cli_commands.contains("quit"),
        "expected multi-pattern `exit` | `quit` arm to be extracted, got: {cli_commands:?}"
    );

    let qctl_doc = fs::read_to_string(root.join("docs/QCTL.md")).expect("read docs/QCTL.md");
    let errs = audit_qctl_commands("docs/QCTL.md", &qctl_doc, &cli_commands);
    assert!(
        errs.is_empty(),
        "qctl command parity audit failed for docs/QCTL.md:\n{}",
        errs.join("\n")
    );

    // Negative self-tests: missing command and phantom command must both fail.
    let quit_line = qctl_doc
        .lines()
        .find(|line| line.trim_start().starts_with("| `quit` |"))
        .expect("expected `quit` row in docs/QCTL.md");
    let missing_doc = qctl_doc.replacen(&format!("{quit_line}\n"), "", 1);
    let missing_errs =
        audit_qctl_commands("synthetic_missing_qctl.md", &missing_doc, &cli_commands);
    assert!(
        missing_errs
            .iter()
            .any(|e| e.contains("missing qctl command `quit`")),
        "expected missing qctl command failure, got: {missing_errs:?}"
    );

    let phantom_doc = qctl_doc.replacen(
        &format!("{quit_line}\n"),
        &format!("{quit_line}\n| `purge` | None | Phantom command. |\n"),
        1,
    );
    let phantom_errs =
        audit_qctl_commands("synthetic_phantom_qctl.md", &phantom_doc, &cli_commands);
    assert!(
        phantom_errs
            .iter()
            .any(|e| e.contains("documented qctl command `purge` does not exist")),
        "expected phantom qctl command failure, got: {phantom_errs:?}"
    );
}

#[test]
fn docs_public_api_reference_and_workflows_match_crate() {
    let root = repo_root();

    // 1. Parse all `pub use` re-exports in src/lib.rs and verify docs/API.md documents every one
    //    without referencing stale/removed identifiers.
    let lib_src = fs::read_to_string(root.join("src/lib.rs")).expect("read src/lib.rs");
    let reexports = load_lib_reexports(&lib_src).expect("extract `pub use` items from src/lib.rs");
    assert!(
        reexports.len() >= 45,
        "expected full crate re-export set from src/lib.rs, found only {}",
        reexports.len()
    );

    let api_md = fs::read_to_string(root.join("docs/API.md")).expect("read docs/API.md");
    let api_errs = audit_api_doc("docs/API.md", &api_md, &reexports);
    assert!(
        api_errs.is_empty(),
        "API reference audit failed for docs/API.md:\n{}",
        api_errs.join("\n")
    );

    // Negative self-test on API doc auditor.
    let stale_api = format!(
        "{}\nCalls `prometheus_metrics()`, `dynamic_size_bytes`, and `SharedBytes`.\n",
        api_md.replace("WakeGuard", "RemovedGuard")
    );
    let stale_api_errs = audit_api_doc("synthetic_api.md", &stale_api, &reexports);
    assert!(
        stale_api_errs.len() >= 4,
        "expected missing re-export + 3 stale identifiers to be flagged, got: {stale_api_errs:?}"
    );

    // 2. Verify required repository documentation & ADR files exist and are non-empty,
    //    and no Markdown file links to `RELEASE_COMPATIBILITY.md`.
    let required_files = [
        "README.md",
        "docs/README.md",
        "CONTRIBUTING.md",
        "CHANGELOG.md",
        "LICENSE",
        "examples/README.md",
        "docs/architecture/consumer_tracking.md",
        "docs/architecture/expiration_workflow.md",
        "docs/architecture/lock_hierarchy.md",
        "docs/architecture/memory_layout.md",
        "docs/adr/0001-architecture-overview.md",
        "docs/adr/0002-chunked-list-data-structure.md",
        "docs/adr/0003-concurrency-and-lock-hierarchy.md",
        "docs/adr/0004-queuedata-ownership-contract.md",
        "docs/adr/0005-memory-estimation-strategy.md",
        "docs/adr/0006-consumer-registry-snapshots.md",
    ];
    for rel in required_files {
        let p = root.join(rel);
        let meta = fs::metadata(&p)
            .unwrap_or_else(|e| panic!("required file `{rel}` missing ({}): {e}", p.display()));
        assert!(meta.is_file(), "required path `{rel}` must be a file");
        assert!(meta.len() > 0, "required file `{rel}` must be non-empty");
    }

    for md_path in collect_markdown_files(&root) {
        let raw = fs::read_to_string(&md_path).expect("read markdown file");
        let mut fence = None;
        for (line_idx, line) in raw.lines().enumerate() {
            if step_fence(&mut fence, line) {
                continue;
            }
            for target in extract_markdown_links(line) {
                assert!(
                    !target.contains("RELEASE_COMPATIBILITY.md"),
                    "{}:{}: forbidden link to RELEASE_COMPATIBILITY.md: `{target}`",
                    md_path.display(),
                    line_idx + 1
                );
            }
        }
    }

    // 3. Fast end-to-end smoke test exercising the primary documented public API workflows.
    let q: Queue<String> = Queue::with_config(
        "docs-api-smoke",
        QueueConfig::new()
            .with_ttl(Duration::from_millis(35))
            .with_max_items(32)
            .with_max_memory(MAX_QUEUE_MEMORY)
            .with_expiration_check_interval(Duration::from_secs(60)),
    );

    let ctx = CancelContext::with_timeout(Duration::from_millis(250));
    q.enqueue_with_context(&ctx, "alpha".to_owned())
        .expect("enqueue_with_context");
    q.try_enqueue_batch(vec!["beta".to_owned(), "gamma".to_owned()])
        .expect("try_enqueue_batch");

    let consumer = q.try_add_consumer().expect("try_add_consumer");
    let slow_consumer = q.try_add_consumer().expect("second independent consumer");
    let notif_rx = slow_consumer.notification_channel();

    let ready = consumer.ready();
    assert!(
        ready.is_ready(),
        "consumer ready() should be true with backlog"
    );
    ready
        .wait_with_context(&ctx)
        .expect("ready.wait_with_context");

    let checkpoint = consumer.cursor().expect("cursor");
    assert!(checkpoint.is_issued());

    let first = consumer.try_read().expect("first try_read");
    assert_eq!(first.payload, "alpha");

    consumer
        .restore_cursor(&checkpoint)
        .expect("restore_cursor");
    let filtered = consumer
        .try_read_where(|item| item.payload == "gamma")
        .expect("try_read_where")
        .expect("matching item");
    assert_eq!(filtered.payload, "gamma");

    // ConsumerGroup workflow + grouped filter restriction.
    let group = q
        .try_add_consumer_group("workers")
        .expect("try_add_consumer_group");
    assert!(group.ready().is_ready());
    let member = group.add_consumer().expect("group.add_consumer");
    assert_eq!(
        member.try_read_where(|_| true).unwrap_err(),
        QueueError::FilterNotSupported
    );

    // Channel streaming via native_channel(ctx).
    let stream_rx = member.native_channel(CancelContext::with_timeout(Duration::from_millis(100)));
    let mut streamed = Vec::new();
    for _ in 0..3 {
        let item = stream_rx
            .recv_with_context(&ctx)
            .expect("native_channel recv_with_context")
            .expect("streamed item");
        streamed.push(item.payload);
    }
    assert_eq!(streamed, vec!["alpha", "beta", "gamma"]);
    drop(stream_rx);

    // Stats, metrics snapshot, and Prometheus exposition.
    let stats = q.get_queue_stats();
    assert_eq!(stats.name, "docs-api-smoke");
    assert_eq!(stats.total_items, 3);
    assert!(stats.consumer_count >= 3);

    let snap = q.get_metrics();
    assert_eq!(snap.enqueued_items, 3);
    assert!(
        snap.dequeued_items >= 5,
        "expected at least 5 delivered items (1 try_read + 1 try_read_where + 3 native_channel), got {}",
        snap.dequeued_items
    );

    let prom = q.get_prometheus_metrics();
    assert!(prom.contains("mpmc_queue_enqueued_items_total{queue=\"docs-api-smoke\"} 3\n"));

    // TTL expiration + NotificationReceiver gap delivery.
    thread::sleep(Duration::from_millis(50));
    let expired = q.force_expiration();
    assert_eq!(expired, 3, "expected all 3 items to expire");
    assert_eq!(
        notif_rx.try_recv().expect("expired notification"),
        3,
        "slow consumer should receive gap notification for 3 unread expired items"
    );

    // Clean shutdown and post-close contract.
    q.close();
    assert!(q.is_closed());
    assert!(q.done().is_done());
    assert!(matches!(
        q.try_add_consumer(),
        Err(QueueError::QueueClosed { .. })
    ));
}
