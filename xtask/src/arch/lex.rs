use std::path::{Path, PathBuf};

use super::RUSTDOC_COMMENT_KIND;

pub(super) fn collect_rs_files(dir: &Path) -> (Vec<PathBuf>, Vec<String>) {
    let mut files = Vec::new();
    let mut errors = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(cur) = stack.pop() {
        let entries = match std::fs::read_dir(&cur) {
            Ok(entries) => entries,
            Err(err) => {
                errors.push(format!(
                    "无法读取目录 `{}`（fail closed）: {err}",
                    cur.display()
                ));
                continue;
            }
        };
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(err) => {
                    errors.push(format!(
                        "读取目录 `{}` 项失败（fail closed）: {err}",
                        cur.display()
                    ));
                    continue;
                }
            };
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.is_file() && path.extension().and_then(|s| s.to_str()) == Some("rs") {
                files.push(path);
            }
        }
    }
    files.sort();
    (files, errors)
}

pub(super) fn skip_line_comment(bytes: &[u8], mut i: usize) -> usize {
    i += 2;
    while i < bytes.len() && bytes[i] != b'\n' {
        i += 1;
    }
    i
}

pub(super) fn skip_block_comment(bytes: &[u8], mut i: usize, line: &mut usize) -> usize {
    i += 2;
    let mut comment_depth = 1usize;
    while i < bytes.len() && comment_depth > 0 {
        if bytes[i] == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            comment_depth += 1;
            i += 2;
        } else if bytes[i] == b'*' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
            comment_depth -= 1;
            i += 2;
        } else {
            if bytes[i] == b'\n' {
                *line += 1;
            }
            i += 1;
        }
    }
    i
}

pub(super) fn try_skip_raw_string(bytes: &[u8], i: usize, line: &mut usize) -> Option<usize> {
    let len = bytes.len();
    let b = bytes[i];
    let mut j = if b == b'r' {
        i + 1
    } else if b == b'b' && i + 1 < len && bytes[i + 1] == b'r' {
        i + 2
    } else {
        return None;
    };
    let mut hashes = 0usize;
    while j < len && bytes[j] == b'#' {
        hashes += 1;
        j += 1;
    }
    if j >= len || bytes[j] != b'"' {
        return None;
    }
    j += 1;
    while j < len {
        if bytes[j] == b'\n' {
            *line += 1;
        }
        if bytes[j] == b'"' {
            let mut k = 0usize;
            while k < hashes && j + 1 + k < len && bytes[j + 1 + k] == b'#' {
                k += 1;
            }
            if k == hashes {
                return Some(j + 1 + hashes);
            }
        }
        j += 1;
    }
    Some(j)
}

pub(super) fn skip_quoted_string(bytes: &[u8], mut i: usize, line: &mut usize) -> usize {
    let len = bytes.len();
    i += if bytes[i] == b'b' { 2 } else { 1 };
    while i < len {
        if bytes[i] == b'\\' {
            if i + 1 < len && bytes[i + 1] == b'\n' {
                *line += 1;
            }
            i += 2;
            continue;
        }
        if bytes[i] == b'\n' {
            *line += 1;
        }
        if bytes[i] == b'"' {
            i += 1;
            break;
        }
        i += 1;
    }
    i
}

pub(super) fn try_skip_char_literal(src: &str, bytes: &[u8], i: usize) -> Option<usize> {
    let len = bytes.len();
    if i + 2 < len && bytes[i + 1] == b'\\' {
        let mut j = i + 3;
        while j < len && j <= i + 11 {
            if bytes[j] == b'\'' {
                return Some(j + 1);
            }
            j += 1;
        }
        return None;
    }
    if i + 1 < len && bytes[i + 1] != b'\'' && bytes[i + 1] != b'\n' {
        let slice = &src[i + 1..];
        if let Some(ch) = slice.chars().next() {
            let after = i + 1 + ch.len_utf8();
            if after < len && bytes[after] == b'\'' {
                return Some(after + 1);
            }
        }
    }
    None
}

pub(super) fn skip_ws_and_comments(bytes: &[u8], mut i: usize, line: &mut usize) -> usize {
    let len = bytes.len();
    while i < len {
        if bytes[i].is_ascii_whitespace() {
            if bytes[i] == b'\n' {
                *line += 1;
            }
            i += 1;
        } else if bytes[i] == b'/' && i + 1 < len && bytes[i + 1] == b'/' {
            i = skip_line_comment(bytes, i);
        } else if bytes[i] == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            i = skip_block_comment(bytes, i, line);
        } else {
            break;
        }
    }
    i
}

pub(super) fn is_use_boundary(tail: &[u8]) -> bool {
    tail.first()
        .is_some_and(|c| c.is_ascii_whitespace() || *c == b':')
        || tail.starts_with(b"/*")
        || tail.starts_with(b"//")
}

pub(super) fn is_pub_boundary(tail: &[u8]) -> bool {
    tail.first()
        .is_some_and(|c| c.is_ascii_whitespace() || *c == b'(')
        || tail.starts_with(b"/*")
        || tail.starts_with(b"//")
}

pub(super) fn extract_top_level_use_statements(src: &str) -> Vec<(usize, String)> {
    let src = src.strip_prefix('\u{FEFF}').unwrap_or(src);
    let bytes = src.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut line = 1usize;
    let mut depth = 0usize;
    let mut stmt_start = true;
    let mut collecting: Option<(usize, String)> = None;
    let mut out = Vec::new();

    if bytes.starts_with(b"#!") {
        let mut s = 2usize;
        while s < len && matches!(bytes[s], b' ' | b'\t') {
            s += 1;
        }
        if s < len && bytes[s] != b'[' {
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
        }
    }

    let push_char = |collecting: &mut Option<(usize, String)>, ch: char| {
        if let Some((_, buf)) = collecting {
            buf.push(ch);
        }
    };

    while i < len {
        let b = bytes[i];

        if b == b'/' && i + 1 < len && bytes[i + 1] == b'/' {
            i = skip_line_comment(bytes, i);
            push_char(&mut collecting, ' ');
            continue;
        }

        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            i = skip_block_comment(bytes, i, &mut line);
            push_char(&mut collecting, ' ');
            continue;
        }

        if let Some(next_i) = try_skip_raw_string(bytes, i, &mut line) {
            i = next_i;
            stmt_start = false;
            continue;
        }

        if b == b'"' || (b == b'b' && i + 1 < len && bytes[i + 1] == b'"') {
            i = skip_quoted_string(bytes, i, &mut line);
            stmt_start = false;
            continue;
        }

        if b == b'\'' {
            if let Some(next_i) = try_skip_char_literal(src, bytes, i) {
                i = next_i;
                stmt_start = false;
                continue;
            }
            i += 1;
            stmt_start = false;
            continue;
        }

        if depth == 0 && stmt_start && collecting.is_none() && b == b'#' {
            let mut attr_start = i + 1;
            if attr_start < len && bytes[attr_start] == b'!' {
                attr_start += 1;
            }
            while attr_start < len && matches!(bytes[attr_start], b' ' | b'\t') {
                attr_start += 1;
            }
            if attr_start < len && bytes[attr_start] == b'[' {
                let mut attr_depth = 1usize;
                i = attr_start + 1;
                while i < len && attr_depth > 0 {
                    if bytes[i] == b'/' && i + 1 < len && bytes[i + 1] == b'/' {
                        i = skip_line_comment(bytes, i);
                        continue;
                    }
                    if bytes[i] == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
                        i = skip_block_comment(bytes, i, &mut line);
                        continue;
                    }
                    if let Some(next_i) = try_skip_raw_string(bytes, i, &mut line) {
                        i = next_i;
                        continue;
                    }
                    if bytes[i] == b'"' || (bytes[i] == b'b' && i + 1 < len && bytes[i + 1] == b'"')
                    {
                        i = skip_quoted_string(bytes, i, &mut line);
                        continue;
                    }
                    if bytes[i] == b'\'' {
                        if let Some(next_i) = try_skip_char_literal(src, bytes, i) {
                            i = next_i;
                            continue;
                        }
                    }
                    match bytes[i] {
                        b'[' => attr_depth += 1,
                        b']' => attr_depth -= 1,
                        b'\n' => line += 1,
                        _ => {}
                    }
                    i += 1;
                }
                continue;
            }
        }

        if depth == 0 && stmt_start && collecting.is_none() {
            if b.is_ascii_whitespace() {
                if b == b'\n' {
                    line += 1;
                }
                i += 1;
                continue;
            }
            let rest = &bytes[i..];
            if rest.starts_with(b"use") && is_use_boundary(&rest[3..]) {
                collecting = Some((line, String::from("use")));
                i += 3;
                stmt_start = false;
                continue;
            }
            if rest.starts_with(b"pub") && is_pub_boundary(&rest[3..]) {
                let mut l = line;
                let mut j = skip_ws_and_comments(bytes, i + 3, &mut l);
                if j < len && bytes[j] == b'(' {
                    let mut pdepth = 1usize;
                    j += 1;
                    while j < len && pdepth > 0 {
                        match bytes[j] {
                            b'(' => pdepth += 1,
                            b')' => pdepth -= 1,
                            b'\n' => l += 1,
                            _ => {}
                        }
                        j += 1;
                    }
                    j = skip_ws_and_comments(bytes, j, &mut l);
                }
                let tail = &bytes[j..];
                if tail.starts_with(b"use") && is_use_boundary(&tail[3..]) {
                    collecting = Some((line, String::from("use")));
                    line = l;
                    i = j + 3;
                    stmt_start = false;
                    continue;
                }
            }
        }

        let ch = src[i..].chars().next().unwrap();
        if ch == '\n' {
            line += 1;
        }
        match ch {
            '{' => {
                depth += 1;
                push_char(&mut collecting, ch);
                stmt_start = false;
            }
            '}' => {
                depth = depth.saturating_sub(1);
                push_char(&mut collecting, ch);
                if depth == 0 && collecting.is_none() {
                    stmt_start = true;
                }
            }
            ';' => {
                if depth == 0 {
                    if let Some((start_line, mut buf)) = collecting.take() {
                        buf.push(';');
                        let normalized = buf.split_whitespace().collect::<Vec<_>>().join(" ");
                        out.push((start_line, normalized));
                    }
                    stmt_start = true;
                } else {
                    push_char(&mut collecting, ch);
                }
            }
            _ => {
                if let Some((_, buf)) = collecting.as_mut() {
                    if ch.is_ascii_whitespace() {
                        if !buf.ends_with(' ') {
                            buf.push(' ');
                        }
                    } else {
                        buf.push(ch);
                    }
                } else if !ch.is_ascii_whitespace() {
                    stmt_start = false;
                }
            }
        }
        i += ch.len_utf8();
    }

    out
}

pub(super) fn is_rust_ident_continue(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

pub(super) fn try_skip_rust_raw_string(bytes: &[u8], i: usize, line: &mut usize) -> Option<usize> {
    if i > 0 && is_rust_ident_continue(bytes[i - 1]) {
        return None;
    }
    let len = bytes.len();
    let b = bytes[i];
    let mut j = if b == b'r' {
        i + 1
    } else if matches!(b, b'b' | b'c') && i + 1 < len && bytes[i + 1] == b'r' {
        i + 2
    } else {
        return None;
    };
    let mut hashes = 0usize;
    while j < len && bytes[j] == b'#' {
        hashes += 1;
        j += 1;
    }
    if j >= len || bytes[j] != b'"' {
        return None;
    }
    j += 1;
    while j < len {
        if bytes[j] == b'\n' {
            *line += 1;
        }
        if bytes[j] == b'"' {
            let mut k = 0usize;
            while k < hashes && j + 1 + k < len && bytes[j + 1 + k] == b'#' {
                k += 1;
            }
            if k == hashes {
                return Some(j + 1 + hashes);
            }
        }
        j += 1;
    }
    Some(j)
}

pub(super) fn try_skip_rust_quoted_string(
    bytes: &[u8],
    i: usize,
    line: &mut usize,
) -> Option<usize> {
    let len = bytes.len();
    let mut idx = if bytes[i] == b'"' {
        i + 1
    } else if matches!(bytes[i], b'b' | b'c')
        && (i == 0 || !is_rust_ident_continue(bytes[i - 1]))
        && i + 1 < len
        && bytes[i + 1] == b'"'
    {
        i + 2
    } else {
        return None;
    };
    while idx < len {
        if bytes[idx] == b'\\' {
            if idx + 1 < len && bytes[idx + 1] == b'\n' {
                *line += 1;
            }
            idx += 2;
            continue;
        }
        if bytes[idx] == b'\n' {
            *line += 1;
        }
        if bytes[idx] == b'"' {
            return Some(idx + 1);
        }
        idx += 1;
    }
    Some(idx)
}

pub(crate) fn find_rust_comments(src: &str) -> Vec<(usize, &'static str)> {
    let src = src.strip_prefix('\u{FEFF}').unwrap_or(src);
    let bytes = src.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut line = 1usize;
    let mut out = Vec::new();

    if bytes.starts_with(b"#!") {
        let mut s = 2usize;
        while s < len && matches!(bytes[s], b' ' | b'\t') {
            s += 1;
        }
        if s < len && bytes[s] != b'[' {
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
        }
    }

    while i < len {
        let b = bytes[i];
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'/' {
            let is_rustdoc = i + 2 < len
                && (bytes[i + 2] == b'!'
                    || (bytes[i + 2] == b'/' && !(i + 3 < len && bytes[i + 3] == b'/')));
            let kind = if is_rustdoc {
                RUSTDOC_COMMENT_KIND
            } else {
                "行注释"
            };
            out.push((line, kind));
            i = skip_line_comment(bytes, i);
            continue;
        }
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            let kind = if i + 2 < len && matches!(bytes[i + 2], b'*' | b'!') {
                "块文档注释"
            } else {
                "块注释"
            };
            out.push((line, kind));
            i = skip_block_comment(bytes, i, &mut line);
            continue;
        }
        if let Some(next_i) = try_skip_rust_raw_string(bytes, i, &mut line) {
            i = next_i;
            continue;
        }
        if let Some(next_i) = try_skip_rust_quoted_string(bytes, i, &mut line) {
            i = next_i;
            continue;
        }
        if b == b'b'
            && (i == 0 || !is_rust_ident_continue(bytes[i - 1]))
            && i + 1 < len
            && bytes[i + 1] == b'\''
        {
            if let Some(next_i) = try_skip_char_literal(src, bytes, i + 1) {
                i = next_i;
                continue;
            }
        }
        if b == b'\'' {
            if let Some(next_i) = try_skip_char_literal(src, bytes, i) {
                i = next_i;
                continue;
            }
        }
        if b == b'\n' {
            line += 1;
        }
        i += 1;
    }
    out
}

pub(super) fn try_python_string_start(bytes: &[u8], i: usize) -> Option<(usize, u8, bool)> {
    let len = bytes.len();
    let quote_pos = if matches!(bytes[i], b'\'' | b'"') {
        i
    } else if (i == 0 || !is_rust_ident_continue(bytes[i - 1]))
        && matches!(bytes[i].to_ascii_lowercase(), b'r' | b'u' | b'b' | b'f')
    {
        if i + 1 < len && matches!(bytes[i + 1], b'\'' | b'"') {
            i + 1
        } else if i + 2 < len
            && matches!(bytes[i + 1].to_ascii_lowercase(), b'r' | b'b' | b'f')
            && !bytes[i].eq_ignore_ascii_case(&bytes[i + 1])
            && matches!(bytes[i + 2], b'\'' | b'"')
        {
            i + 2
        } else {
            return None;
        }
    } else {
        return None;
    };
    let q = bytes[quote_pos];
    let triple = quote_pos + 2 < len && bytes[quote_pos + 1] == q && bytes[quote_pos + 2] == q;
    let body_start = quote_pos + if triple { 3 } else { 1 };
    Some((body_start, q, triple))
}

pub(crate) fn find_python_comments(src: &str) -> Vec<(usize, &'static str)> {
    let src = src.strip_prefix('\u{FEFF}').unwrap_or(src);
    let bytes = src.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut line = 1usize;
    let mut at_line_start = true;
    let mut out = Vec::new();

    if bytes.starts_with(b"#!") {
        while i < len && bytes[i] != b'\n' {
            i += 1;
        }
    }

    while i < len {
        let b = bytes[i];
        if b == b'#' {
            out.push((line, "Python 行注释"));
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if let Some((mut j, q, triple)) = try_python_string_start(bytes, i) {
            let start_line = line;
            let was_line_start = at_line_start;
            while j < len {
                if bytes[j] == b'\\' {
                    if j + 1 < len && bytes[j + 1] == b'\n' {
                        line += 1;
                    }
                    j += 2;
                    continue;
                }
                if triple {
                    if j + 2 < len && bytes[j] == q && bytes[j + 1] == q && bytes[j + 2] == q {
                        j += 3;
                        break;
                    }
                } else if bytes[j] == q {
                    j += 1;
                    break;
                }
                if bytes[j] == b'\n' {
                    line += 1;
                }
                j += 1;
            }
            if was_line_start && triple {
                let mut tail = j;
                while tail < len && matches!(bytes[tail], b' ' | b'\t' | b'\r' | b';') {
                    tail += 1;
                }
                if tail >= len || bytes[tail] == b'\n' {
                    out.push((start_line, "Python 文档字符串注释"));
                }
            }
            at_line_start = false;
            i = j;
            continue;
        }
        if b == b'\n' {
            line += 1;
            at_line_start = true;
        } else if !matches!(b, b' ' | b'\t' | b'\r') {
            at_line_start = false;
        }
        i += 1;
    }
    out
}

pub(crate) fn find_cmd_comments(src: &str) -> Vec<(usize, &'static str)> {
    let src = src.strip_prefix('\u{FEFF}').unwrap_or(src);
    let mut out = Vec::new();
    for (idx, raw_line) in src.lines().enumerate() {
        let trimmed = raw_line.trim_start();
        if trimmed.starts_with("::") {
            out.push((idx + 1, "批处理注释 (::)"));
        } else if trimmed.len() >= 3
            && trimmed[..3].eq_ignore_ascii_case("rem")
            && (trimmed.len() == 3 || trimmed.as_bytes()[3].is_ascii_whitespace())
        {
            out.push((idx + 1, "批处理注释 (rem)"));
        }
    }
    out
}

pub(crate) fn find_toml_comments(src: &str) -> Vec<(usize, &'static str)> {
    let src = src.strip_prefix('\u{FEFF}').unwrap_or(src);
    let bytes = src.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut line = 1usize;
    let mut out = Vec::new();

    while i < len {
        let b = bytes[i];
        if b == b'#' {
            out.push((line, "TOML 注释"));
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'"' {
            let triple = i + 2 < len && bytes[i + 1] == b'"' && bytes[i + 2] == b'"';
            i += if triple { 3 } else { 1 };
            while i < len {
                if bytes[i] == b'\\' {
                    if i + 1 < len && bytes[i + 1] == b'\n' {
                        line += 1;
                    }
                    i += 2;
                    continue;
                }
                if triple {
                    if i + 2 < len
                        && bytes[i] == b'"'
                        && bytes[i + 1] == b'"'
                        && bytes[i + 2] == b'"'
                    {
                        i += 3;
                        break;
                    }
                } else if bytes[i] == b'"' {
                    i += 1;
                    break;
                }
                if bytes[i] == b'\n' {
                    line += 1;
                }
                i += 1;
            }
            continue;
        }
        if b == b'\'' {
            let triple = i + 2 < len && bytes[i + 1] == b'\'' && bytes[i + 2] == b'\'';
            i += if triple { 3 } else { 1 };
            while i < len {
                if triple {
                    if i + 2 < len
                        && bytes[i] == b'\''
                        && bytes[i + 1] == b'\''
                        && bytes[i + 2] == b'\''
                    {
                        i += 3;
                        break;
                    }
                } else if bytes[i] == b'\'' {
                    i += 1;
                    break;
                }
                if bytes[i] == b'\n' {
                    line += 1;
                }
                i += 1;
            }
            continue;
        }
        if b == b'\n' {
            line += 1;
        }
        i += 1;
    }
    out
}

#[derive(Clone, Copy)]
pub(super) enum CodeFileKind {
    Rust,
    Python,
    Cmd,
    Toml,
}

pub(super) fn classify_code_file(path: &Path) -> Option<CodeFileKind> {
    let name = path.file_name()?.to_str()?;
    if name.ends_with(".rs") || name.ends_with(".rs.in") {
        Some(CodeFileKind::Rust)
    } else if name.ends_with(".py") {
        Some(CodeFileKind::Python)
    } else if name.ends_with(".cmd") || name.ends_with(".bat") {
        Some(CodeFileKind::Cmd)
    } else if name.ends_with(".toml") || name.ends_with(".toml.in") {
        Some(CodeFileKind::Toml)
    } else {
        None
    }
}

pub(super) fn collect_code_files(root: &Path) -> (Vec<(PathBuf, CodeFileKind)>, Vec<String>) {
    let mut out = Vec::new();
    let mut errors = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(err) => {
                errors.push(format!(
                    "读取目录 `{}` 失败（fail closed）: {err}",
                    dir.display()
                ));
                continue;
            }
        };
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(err) => {
                    errors.push(format!(
                        "读取 `{}` 目录项失败（fail closed）: {err}",
                        dir.display()
                    ));
                    continue;
                }
            };
            let path = entry.path();
            let file_type = match entry.file_type() {
                Ok(ft) => ft,
                Err(err) => {
                    errors.push(format!(
                        "读取 `{}` 文件类型失败（fail closed）: {err}",
                        path.display()
                    ));
                    continue;
                }
            };
            if file_type.is_symlink() {
                continue;
            }
            if file_type.is_dir() {
                let name = path.file_name().and_then(|s| s.to_str()).unwrap_or("");
                if matches!(
                    name,
                    ".git" | "target" | ".cargo-home" | ".idea" | "node_modules"
                ) {
                    continue;
                }
                stack.push(path);
            } else if file_type.is_file() {
                if let Some(kind) = classify_code_file(&path) {
                    out.push((path, kind));
                }
            }
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    (out, errors)
}

pub(crate) fn find_rust_unsafe_keyword_lines(src: &str) -> Vec<usize> {
    let src = src.strip_prefix('\u{FEFF}').unwrap_or(src);
    let bytes = src.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut line = 1usize;
    let mut out = Vec::new();

    if bytes.starts_with(b"#!") {
        let mut s = 2usize;
        while s < len && matches!(bytes[s], b' ' | b'\t') {
            s += 1;
        }
        if s < len && bytes[s] != b'[' {
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
        }
    }

    while i < len {
        let b = bytes[i];
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'/' {
            i = skip_line_comment(bytes, i);
            continue;
        }
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            i = skip_block_comment(bytes, i, &mut line);
            continue;
        }
        if let Some(next_i) = try_skip_rust_raw_string(bytes, i, &mut line) {
            i = next_i;
            continue;
        }
        if let Some(next_i) = try_skip_rust_quoted_string(bytes, i, &mut line) {
            i = next_i;
            continue;
        }
        if b == b'b'
            && (i == 0 || !is_rust_ident_continue(bytes[i - 1]))
            && i + 1 < len
            && bytes[i + 1] == b'\''
        {
            if let Some(next_i) = try_skip_char_literal(src, bytes, i + 1) {
                i = next_i;
                continue;
            }
        }
        if b == b'\'' {
            if let Some(next_i) = try_skip_char_literal(src, bytes, i) {
                i = next_i;
                continue;
            }
        }
        if b == b'u'
            && (i == 0 || (!is_rust_ident_continue(bytes[i - 1]) && bytes[i - 1] != b'#'))
            && bytes[i..].starts_with(b"unsafe")
            && (i + 6 >= len || !is_rust_ident_continue(bytes[i + 6]))
        {
            out.push(line);
            i += 6;
            continue;
        }
        if b == b'\n' {
            line += 1;
        }
        i += 1;
    }
    out
}
