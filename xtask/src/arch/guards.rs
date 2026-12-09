use std::collections::BTreeSet;
use std::path::Path;

use super::lex::{
    collect_code_files, collect_rs_files, extract_top_level_use_statements, find_cmd_comments,
    find_python_comments, find_rust_comments, find_rust_unsafe_keyword_lines, find_toml_comments,
    is_rust_ident_continue, skip_block_comment, skip_line_comment, try_skip_char_literal,
    try_skip_rust_quoted_string, try_skip_rust_raw_string, CodeFileKind,
};
use super::{
    RUSTDOC_COMMENT_KIND, SYNC_DISCIPLINE_EXEMPT_FILES, SYNC_DISCIPLINE_FORBIDDEN,
    SYNC_DISCIPLINE_SRC_DIRS, UNSAFE_ALLOWED_CRATE_SRC_FILES,
};

pub(super) fn check_workspace_module_boundaries(repo_root: &Path) -> Vec<String> {
    let crates_dir = repo_root.join("crates");
    let entries = match std::fs::read_dir(&crates_dir) {
        Ok(entries) => entries,
        Err(err) => {
            return vec![format!(
                "未在 `{}` 中发现 `crates/` 目录（fail closed）: {err}",
                repo_root.display()
            )];
        }
    };

    let mut violations = Vec::new();
    let mut crate_src_dirs = Vec::new();
    for entry in entries {
        match entry {
            Ok(e) => {
                let src = e.path().join("src");
                if src.is_dir() {
                    crate_src_dirs.push(src);
                }
            }
            Err(err) => {
                violations.push(format!(
                    "读取 `{}` 目录项失败（fail closed）: {err}",
                    crates_dir.display()
                ));
            }
        }
    }
    crate_src_dirs.sort();

    if crate_src_dirs.is_empty() {
        violations.push(format!(
            "未在 `{}` 下发现任何 `<crate>/src` 目录（fail closed）",
            crates_dir.display()
        ));
        return violations;
    }

    for src_dir in crate_src_dirs {
        let (files, dir_errors) = collect_rs_files(&src_dir);
        violations.extend(dir_errors);
        if files.is_empty() {
            let rel_dir = src_dir
                .strip_prefix(repo_root)
                .unwrap_or(&src_dir)
                .to_string_lossy()
                .replace('\\', "/");
            violations.push(format!(
                "未在 `{rel_dir}` 中发现任何 `.rs` 源文件（fail closed）"
            ));
            continue;
        }

        for path in files {
            let Some(file_name) = path.file_name().and_then(|s| s.to_str()) else {
                continue;
            };
            let rel = path
                .strip_prefix(repo_root)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            if file_name == "tests.rs"
                || file_name.ends_with("_tests.rs")
                || rel.contains("/tests/")
            {
                continue;
            }
            let Ok(src) = std::fs::read_to_string(&path) else {
                violations.push(format!("{rel}: 无法读取源文件（fail closed）"));
                continue;
            };
            for (line_no, stmt) in extract_top_level_use_statements(&src) {
                if stmt.contains('*') {
                    violations.push(format!(
                        "{rel}:{line_no}: 模块边界规则禁止非测试模块顶层通配符导入 `{stmt}`"
                    ));
                }
            }
        }
    }
    violations
}

pub(crate) fn check_unsafe_boundaries_with_allowlist(
    repo_root: &Path,
    allowed_files: &BTreeSet<String>,
) -> Vec<String> {
    let crates_dir = repo_root.join("crates");
    let entries = match std::fs::read_dir(&crates_dir) {
        Ok(entries) => entries,
        Err(err) => {
            return vec![format!(
                "未在 `{}` 中发现 `crates/` 目录（fail closed）: {err}",
                repo_root.display()
            )];
        }
    };

    let mut violations = Vec::new();
    let mut crate_dirs = Vec::new();
    for entry in entries {
        match entry {
            Ok(e) if e.path().join("src").is_dir() => crate_dirs.push(e.path()),
            Ok(_) => {}
            Err(err) => violations.push(format!(
                "读取 `{}` 目录项失败（fail closed）: {err}",
                crates_dir.display()
            )),
        }
    }
    crate_dirs.sort();
    if crate_dirs.is_empty() {
        violations.push(format!(
            "未在 `{}` 下发现任何 `<crate>/src` 目录（fail closed）",
            crates_dir.display()
        ));
        return violations;
    }

    let mut seen_allowed = BTreeSet::new();
    for crate_dir in crate_dirs {
        let crate_dir_name = crate_dir.file_name().and_then(|s| s.to_str()).unwrap_or("");
        let src_dir = crate_dir.join("src");
        let (files, dir_errors) = collect_rs_files(&src_dir);
        violations.extend(dir_errors);
        if files.is_empty() {
            violations.push(format!(
                "未在 `crates/{crate_dir_name}/src` 中发现任何 `.rs` 源文件（fail closed）"
            ));
            continue;
        }

        let crate_has_allowlisted = files.iter().any(|p| {
            let rel = p
                .strip_prefix(repo_root)
                .unwrap_or(p)
                .to_string_lossy()
                .replace('\\', "/");
            allowed_files.contains(&rel)
        });
        if !crate_has_allowlisted {
            let lib_rs = src_dir.join("lib.rs");
            match std::fs::read_to_string(&lib_rs) {
                Ok(text) => {
                    let has_forbid = text
                        .lines()
                        .any(|line| line.trim() == "#![forbid(unsafe_code)]");
                    if !has_forbid {
                        violations.push(format!(
                            "crates/{crate_dir_name}/src/lib.rs: 零 unsafe crate 必须在 crate 根显式声明 `#![forbid(unsafe_code)]`"
                        ));
                    }
                }
                Err(err) => violations.push(format!(
                    "crates/{crate_dir_name}/src/lib.rs: 无法读取 crate 根以校验 `#![forbid(unsafe_code)]`（fail closed）: {err}"
                )),
            }
        }

        for path in files {
            let rel = path
                .strip_prefix(repo_root)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            let src = match std::fs::read_to_string(&path) {
                Ok(src) => src,
                Err(err) => {
                    violations.push(format!("{rel}: 无法读取源码文件（fail closed）: {err}"));
                    continue;
                }
            };
            let unsafe_lines = find_rust_unsafe_keyword_lines(&src);
            if !unsafe_lines.is_empty() {
                if allowed_files.contains(&rel) {
                    seen_allowed.insert(rel);
                } else {
                    for line_no in unsafe_lines {
                        violations.push(format!(
                            "{rel}:{line_no}: 未入白名单的 crate 生产源码禁止使用 `unsafe`"
                        ));
                    }
                }
            }
        }
    }

    for stale in allowed_files.difference(&seen_allowed) {
        violations.push(format!(
            "unsafe 白名单项已过期（文件缺失或不再包含 unsafe）: {stale}"
        ));
    }
    violations
}

pub(super) fn check_unsafe_boundaries(repo_root: &Path) -> Vec<String> {
    let allowed: BTreeSet<String> = UNSAFE_ALLOWED_CRATE_SRC_FILES
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    check_unsafe_boundaries_with_allowlist(repo_root, &allowed)
}

pub(crate) fn check_no_code_comments(repo_root: &Path) -> Vec<String> {
    let (files, mut violations) = collect_code_files(repo_root);
    if files.is_empty() {
        violations.push(format!(
            "未在 `{}` 下发现任何代码文件，无法执行无注释硬门禁（fail closed）",
            repo_root.display()
        ));
        return violations;
    }
    for (path, kind) in files {
        let rel = path
            .strip_prefix(repo_root)
            .unwrap_or(&path)
            .to_string_lossy()
            .replace('\\', "/");
        let src = match std::fs::read_to_string(&path) {
            Ok(src) => src,
            Err(err) => {
                violations.push(format!("{rel}: 无法读取源码文件（fail closed）: {err}"));
                continue;
            }
        };
        let found = match kind {
            CodeFileKind::Rust => find_rust_comments(&src),
            CodeFileKind::Python => find_python_comments(&src),
            CodeFileKind::Cmd => find_cmd_comments(&src),
            CodeFileKind::Toml => find_toml_comments(&src),
        };
        for (line_no, comment_kind) in found {
            if matches!(kind, CodeFileKind::Rust) && comment_kind == RUSTDOC_COMMENT_KIND {
                continue;
            }
            violations.push(format!(
                "{rel}:{line_no}: 代码硬门禁禁止代码注释（发现{comment_kind}；契约说明请写成 `///` / `//!` rustdoc）"
            ));
        }
    }
    violations
}

pub(super) fn mask_rust_non_code(src: &str) -> String {
    let src = src.strip_prefix('\u{FEFF}').unwrap_or(src);
    let bytes = src.as_bytes();
    let len = bytes.len();
    let mut out = bytes.to_vec();
    let mut i = 0usize;
    let mut line = 1usize;
    while i < len {
        let b = bytes[i];
        let next = if b == b'/' && i + 1 < len && bytes[i + 1] == b'/' {
            Some(skip_line_comment(bytes, i))
        } else if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            Some(skip_block_comment(bytes, i, &mut line))
        } else if let Some(n) = try_skip_rust_raw_string(bytes, i, &mut line) {
            Some(n)
        } else if let Some(n) = try_skip_rust_quoted_string(bytes, i, &mut line) {
            Some(n)
        } else if b == b'\'' {
            try_skip_char_literal(src, bytes, i)
        } else {
            None
        };
        match next {
            Some(end) => {
                for slot in out.iter_mut().take(end.min(len)).skip(i) {
                    if *slot != b'\n' {
                        *slot = b' ';
                    }
                }
                i = end.max(i + 1);
            }
            None => i += 1,
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub(super) fn production_region(masked: &str) -> &str {
    let lines: Vec<&str> = masked.split_inclusive('\n').collect();
    let mut offset = 0usize;
    for (idx, line) in lines.iter().enumerate() {
        if line.trim_start().starts_with("#[cfg(test)]") {
            let next = lines.get(idx + 1).map(|l| l.trim()).unwrap_or("");
            if !next.ends_with(';') {
                return &masked[..offset];
            }
        }
        offset += line.len();
    }
    masked
}

pub(super) fn test_region(masked: &str) -> &str {
    let prod = production_region(masked);
    &masked[prod.len()..]
}

pub(super) fn line_of(text: &str, offset: usize) -> usize {
    text[..offset].bytes().filter(|b| *b == b'\n').count() + 1
}

pub(super) fn is_word_at(text: &str, start: usize, word: &str) -> bool {
    let bytes = text.as_bytes();
    let end = start + word.len();
    text.get(start..end) == Some(word)
        && (start == 0 || !is_rust_ident_continue(bytes[start - 1]))
        && (end >= bytes.len() || !is_rust_ident_continue(bytes[end]))
}

pub(crate) fn find_std_sync_primitives(src: &str) -> Vec<(usize, String)> {
    let masked = mask_rust_non_code(src);
    let prod = production_region(&masked);
    let mut out = Vec::new();
    let prefix = "std::sync::";
    let mut search = 0usize;
    while let Some(pos) = prod[search..].find(prefix) {
        let at = search + pos;
        let after = at + prefix.len();
        search = after;
        if at > 0 && is_rust_ident_continue(prod.as_bytes()[at - 1]) {
            continue;
        }
        if prod[after..].starts_with('{') {
            let mut depth = 0usize;
            let mut top = String::new();
            for ch in prod[after..].chars() {
                match ch {
                    '{' => depth += 1,
                    '}' => {
                        depth -= 1;
                        if depth == 0 {
                            break;
                        }
                    }
                    _ if depth == 1 => top.push(ch),
                    _ => {}
                }
            }
            for item in top.split(',') {
                let name = item.split_whitespace().next().unwrap_or("");
                if SYNC_DISCIPLINE_FORBIDDEN.contains(&name) {
                    out.push((line_of(prod, at), name.to_string()));
                }
            }
        } else {
            for name in SYNC_DISCIPLINE_FORBIDDEN {
                if is_word_at(prod, after, name) {
                    out.push((line_of(prod, at), (*name).to_string()));
                }
            }
        }
    }
    out
}

pub(crate) fn check_sync_discipline_with(
    repo_root: &Path,
    src_dirs: &[&str],
    exempt: &[(&str, &str)],
) -> Vec<String> {
    let mut violations = Vec::new();
    let exempt_files: BTreeSet<&str> = exempt.iter().map(|(f, _)| *f).collect();
    let mut seen_exempt = BTreeSet::new();
    for dir in src_dirs {
        let src_dir = repo_root.join(dir);
        if !src_dir.is_dir() {
            violations.push(format!(
                "同步原语纪律：缺少受管源码目录 `{dir}`（fail closed）"
            ));
            continue;
        }
        let (files, errors) = collect_rs_files(&src_dir);
        violations.extend(errors);
        for path in files {
            let rel = path
                .strip_prefix(repo_root)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            let src = match std::fs::read_to_string(&path) {
                Ok(src) => src,
                Err(err) => {
                    violations.push(format!("{rel}: 无法读取源码文件（fail closed）: {err}"));
                    continue;
                }
            };
            let found = find_std_sync_primitives(&src);
            if exempt_files.contains(rel.as_str()) {
                if !found.is_empty() {
                    seen_exempt.insert(rel);
                }
                continue;
            }
            for (line_no, name) in found {
                violations.push(format!(
                    "{rel}:{line_no}: 内核与 T1 宿主代码禁止直接使用 `std::sync::{name}`，必须改用 `corin_core::sync`（毒化不传播 + 锁序检测，ADR 0016）"
                ));
            }
        }
    }
    for stale in exempt_files.iter().filter(|f| !seen_exempt.contains(**f)) {
        violations.push(format!(
            "同步原语纪律豁免项已过期（文件缺失或不再直接使用 std::sync 锁）: {stale}"
        ));
    }
    violations
}

pub(super) fn check_sync_discipline(repo_root: &Path) -> Vec<String> {
    check_sync_discipline_with(
        repo_root,
        SYNC_DISCIPLINE_SRC_DIRS,
        SYNC_DISCIPLINE_EXEMPT_FILES,
    )
}

pub(crate) fn check_crate_root_rustdoc(repo_root: &Path) -> Vec<String> {
    let crates_dir = repo_root.join("crates");
    let entries = match std::fs::read_dir(&crates_dir) {
        Ok(entries) => entries,
        Err(err) => {
            return vec![format!(
                "rustdoc 契约门禁：未在 `{}` 下发现 `crates/` 目录（fail closed）: {err}",
                repo_root.display()
            )];
        }
    };
    let mut violations = Vec::new();
    let mut checked = 0usize;
    let mut dirs = Vec::new();
    for entry in entries {
        match entry {
            Ok(e) if e.path().join("src/lib.rs").is_file() => dirs.push(e.path()),
            Ok(_) => {}
            Err(err) => violations.push(format!(
                "rustdoc 契约门禁：读取 `{}` 目录项失败（fail closed）: {err}",
                crates_dir.display()
            )),
        }
    }
    dirs.sort();
    for dir in dirs {
        checked += 1;
        let lib_rs = dir.join("src/lib.rs");
        let rel = lib_rs
            .strip_prefix(repo_root)
            .unwrap_or(&lib_rs)
            .to_string_lossy()
            .replace('\\', "/");
        match std::fs::read_to_string(&lib_rs) {
            Ok(src) => {
                let has_crate_doc = src.lines().any(|line| line.trim_start().starts_with("//!"));
                if !has_crate_doc {
                    violations.push(format!(
                        "{rel}: 每个库 crate 根必须提供 `//!` 级契约 rustdoc（ADR 0016）"
                    ));
                }
            }
            Err(err) => violations.push(format!(
                "{rel}: 无法读取 crate 根以校验 rustdoc（fail closed）: {err}"
            )),
        }
    }
    if checked == 0 {
        violations.push("rustdoc 契约门禁：未发现任何 `crates/*/src/lib.rs`（fail closed）".into());
    }
    violations
}

pub(crate) fn find_raw_catch_unwind(src: &str) -> Vec<usize> {
    let masked = mask_rust_non_code(src);
    let prod = production_region(&masked);
    let needle = "catch_unwind";
    let mut out = Vec::new();
    let mut search = 0usize;
    while let Some(pos) = prod[search..].find(needle) {
        let at = search + pos;
        search = at + needle.len();
        if is_word_at(prod, at, needle) {
            out.push(line_of(prod, at));
        }
    }
    out
}

pub(crate) fn check_foreign_boundary(repo_root: &Path) -> Vec<String> {
    let src_dir = repo_root.join("crates/core/src");
    if !src_dir.is_dir() {
        return vec!["外部代码边界：缺少 `crates/core/src`（fail closed）".to_string()];
    }
    let (files, mut violations) = collect_rs_files(&src_dir);
    for path in files {
        let rel = path
            .strip_prefix(repo_root)
            .unwrap_or(&path)
            .to_string_lossy()
            .replace('\\', "/");
        if SYNC_DISCIPLINE_EXEMPT_FILES
            .iter()
            .any(|(f, _)| *f == rel && rel.starts_with("crates/core/"))
        {
            continue;
        }
        let src = match std::fs::read_to_string(&path) {
            Ok(src) => src,
            Err(err) => {
                violations.push(format!("{rel}: 无法读取源码文件（fail closed）: {err}"));
                continue;
            }
        };
        for line_no in find_raw_catch_unwind(&src) {
            violations.push(format!(
                "{rel}:{line_no}: 内核调用外部代码必须经 `crate::sync::catch_foreign`（断言未持有内核锁再收敛 panic，ADR 0016），禁止裸 `catch_unwind`"
            ));
        }
    }
    violations
}

pub(crate) fn find_edge_triggered_test_signals(rel: &str, src: &str) -> Vec<usize> {
    let masked = mask_rust_non_code(src);
    let whole_file_is_test = rel.split('/').any(|seg| seg == "tests");
    let region_start = if whole_file_is_test {
        0
    } else {
        production_region(&masked).len()
    };
    let region = if whole_file_is_test {
        masked.as_str()
    } else {
        test_region(&masked)
    };
    let needle = "notify_waiters";
    let mut out = Vec::new();
    let mut search = 0usize;
    while let Some(pos) = region[search..].find(needle) {
        let at = search + pos;
        search = at + needle.len();
        if is_word_at(region, at, needle) {
            out.push(line_of(&masked, region_start + at));
        }
    }
    out
}

pub(crate) fn check_test_handshakes(repo_root: &Path) -> Vec<String> {
    let (files, mut violations) = collect_code_files(repo_root);
    for (path, kind) in files {
        if !matches!(kind, CodeFileKind::Rust) {
            continue;
        }
        let rel = path
            .strip_prefix(repo_root)
            .unwrap_or(&path)
            .to_string_lossy()
            .replace('\\', "/");
        if rel.starts_with("xtask/") {
            continue;
        }
        let src = match std::fs::read_to_string(&path) {
            Ok(src) => src,
            Err(err) => {
                violations.push(format!("{rel}: 无法读取源码文件（fail closed）: {err}"));
                continue;
            }
        };
        for line_no in find_edge_triggered_test_signals(&rel, &src) {
            violations.push(format!(
                "{rel}:{line_no}: 测试握手禁止使用边沿触发的 `notify_waiters`（等待者尚未登记时信号丢失）；单等待者用 `notify_one`，闸门/广播用电平触发的 Latch（ADR 0016）"
            ));
        }
    }
    violations
}
