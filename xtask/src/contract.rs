pub const STATUSES: [&str; 4] = ["保证", "待验证", "声明", "非目标"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    pub line: usize,
    pub guarantee: String,
    pub status: String,
    pub evidence: String,
}

pub fn parse_index(text: &str) -> Result<Vec<Row>, String> {
    let mut in_section = false;
    let mut header_seen = false;
    let mut in_fence = false;
    let mut rows = Vec::new();

    let mut fenced = false;
    let mut sections = Vec::new();
    for (index, raw) in text.lines().enumerate() {
        let line = raw.trim();
        if line.starts_with("```") || line.starts_with("~~~") {
            fenced = !fenced;
            continue;
        }
        if !fenced && line == "## 保证索引" {
            sections.push(index + 1);
        }
    }
    if sections.len() > 1 {
        return Err(format!("第 {} 行：重复的 `## 保证索引` 一节", sections[1]));
    }

    for (index, raw) in text.lines().enumerate() {
        let line_no = index + 1;
        let line = raw.trim();

        if line.starts_with("```") || line.starts_with("~~~") {
            in_fence = !in_fence;
            continue;
        }
        if !in_section {
            if !in_fence && line == "## 保证索引" {
                in_section = true;
            }
            continue;
        }
        if in_fence {
            continue;
        }

        if line == "## 保证索引" {
            return Err(format!("第 {line_no} 行：重复的 `## 保证索引` 一节"));
        }
        if line.starts_with('#') {
            break;
        }
        if !line.starts_with('|') {
            continue;
        }

        let cells = split_row(line);
        if !header_seen {
            let expected = ["保证", "状态", "证据", "备注"];
            if cells.len() != expected.len()
                || !cells
                    .iter()
                    .map(String::as_str)
                    .eq(expected.iter().copied())
            {
                return Err(format!(
                    "第 {line_no} 行：保证索引表头必须是 `| 保证 | 状态 | 证据 | 备注 |`，实际 {cells:?}"
                ));
            }
            header_seen = true;
            continue;
        }
        if cells
            .iter()
            .all(|cell| cell.is_empty() || is_separator(cell))
        {
            continue;
        }
        if cells.len() != 4 {
            return Err(format!(
                "第 {line_no} 行：保证索引必须是四列（保证 / 状态 / 证据 / 备注），实际 {} 列",
                cells.len()
            ));
        }
        rows.push(Row {
            line: line_no,
            guarantee: cells[0].clone(),
            status: cells[1].clone(),
            evidence: cells[2].clone(),
        });
    }

    if !in_section {
        return Err("缺少 `## 保证索引` 一节".to_string());
    }
    if !header_seen {
        return Err("保证索引缺少表头 `| 保证 | 状态 | 证据 | 备注 |`".to_string());
    }
    if rows.is_empty() {
        return Err("保证索引为空".to_string());
    }
    Ok(rows)
}

pub(crate) fn split_row(line: &str) -> Vec<String> {
    let mut cells = Vec::new();
    let mut current = String::new();
    let mut in_code = false;
    let mut chars = line.chars().peekable();

    while let Some(ch) = chars.next() {
        match ch {
            '\\' if chars.peek() == Some(&'|') => {
                current.push('|');
                chars.next();
            }
            '`' => {
                in_code = !in_code;
                current.push(ch);
            }
            '|' if !in_code => {
                cells.push(current.trim().to_string());
                current.clear();
            }
            _ => current.push(ch),
        }
    }
    cells.push(current.trim().to_string());

    if cells.first().is_some_and(|cell| cell.is_empty()) {
        cells.remove(0);
    }
    if cells.last().is_some_and(|cell| cell.is_empty()) {
        cells.pop();
    }
    cells
}

pub fn validate_rows(rows: &[Row], exists: impl Fn(&str, &str) -> bool) -> Vec<String> {
    let mut violations = Vec::new();

    for row in rows {
        if !STATUSES.contains(&row.status.as_str()) {
            violations.push(format!(
                "第 {} 行：未知状态 \"{}\"（允许：{}）",
                row.line,
                row.status,
                STATUSES.join(" / ")
            ));
        }
        if row.guarantee.trim().is_empty() {
            violations.push(format!("第 {} 行：保证文本为空", row.line));
        }

        let references = backticked(&row.evidence);
        if row.status == "保证" && references.is_empty() {
            violations.push(format!(
                "第 {} 行：状态为“保证”但没有证据；请给出 `path::test`，或改成待验证 / 声明 / 非目标",
                row.line
            ));
        }
        for reference in references {
            if row.status != "保证" && !reference.contains("::") {
                continue;
            }
            let Some((path, name)) = reference.rsplit_once("::") else {
                violations.push(format!(
                    "第 {} 行：证据 `{reference}` 必须是 `path::test` 形式",
                    row.line
                ));
                continue;
            };
            if !exists(path, name) {
                violations.push(format!(
                    "第 {} 行：证据指向不存在的测试 `{reference}`",
                    row.line
                ));
            }
        }
    }

    violations
}

pub fn check_contract(text: &str) -> Vec<String> {
    match parse_index(text) {
        Ok(rows) => validate_rows(&rows, test_exists),
        Err(err) => vec![err],
    }
}

pub fn default_contract_path() -> std::path::PathBuf {
    repo_root().join("docs").join("support-contract.md")
}

pub fn check_path(path: &std::path::Path) -> Vec<String> {
    match std::fs::read_to_string(path) {
        Ok(text) => check_contract(&text),
        Err(err) => vec![format!("读取 {} 失败: {err}", path.display())],
    }
}

fn is_separator(cell: &str) -> bool {
    !cell.is_empty() && cell.chars().all(|ch| ch == '-' || ch == ':')
}

fn backticked(text: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut rest = text;
    while let Some(start) = rest.find('`') {
        rest = &rest[start + 1..];
        let Some(end) = rest.find('`') else {
            break;
        };
        out.push(&rest[..end]);
        rest = &rest[end + 1..];
    }
    out
}

fn repo_root() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask 必须位于仓库子目录")
        .to_path_buf()
}

fn test_exists(path: &str, name: &str) -> bool {
    test_exists_at(&repo_root(), path, name)
}

pub fn test_exists_at(root: &std::path::Path, path: &str, name: &str) -> bool {
    let normalized = path.replace('\\', "/");
    if normalized.is_empty() || normalized.starts_with('/') || normalized.contains(':') {
        return false;
    }
    let candidate = std::path::Path::new(&normalized);
    if candidate.components().any(|component| {
        matches!(
            component,
            std::path::Component::ParentDir
                | std::path::Component::RootDir
                | std::path::Component::Prefix(_)
        )
    }) {
        return false;
    }

    let Ok(text) = std::fs::read_to_string(root.join(candidate)) else {
        return false;
    };
    let lines: Vec<&str> = text.lines().collect();
    let sync = format!("fn {name}(");
    let asynchronous = format!("async fn {name}(");

    for (index, line) in lines.iter().enumerate() {
        let trimmed = line.trim_start();
        if !(trimmed.starts_with(&sync) || trimmed.starts_with(&asynchronous)) {
            continue;
        }

        let mut saw_test = false;
        let mut saw_ignore = false;
        for previous in lines[..index].iter().rev().take(8) {
            let previous = previous.trim();
            if previous.is_empty() {
                break;
            }
            if previous.starts_with("///") || previous.starts_with("//") {
                continue;
            }
            if previous.starts_with("#[") {
                if previous == "#[test]"
                    || previous.starts_with("#[test(")
                    || previous.contains("::test")
                {
                    saw_test = true;
                }
                if is_ignore_attr(previous) {
                    saw_ignore = true;
                }
                continue;
            }
            break;
        }
        if saw_test && !saw_ignore {
            return true;
        }
    }
    false
}

fn is_ignore_attr(attr: &str) -> bool {
    let Some(inner) = attr.strip_prefix("#[").and_then(|s| s.strip_suffix(']')) else {
        return false;
    };
    let head = inner
        .trim()
        .split(|c: char| c.is_whitespace() || c == '(' || c == '=')
        .next()
        .unwrap_or("");
    head == "ignore" || head.ends_with("::ignore")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn index(rows: &str) -> String {
        format!("## 保证索引\n\n| 保证 | 状态 | 证据 | 备注 |\n|---|---|---|---|\n{rows}\n")
    }

    fn row(guarantee: &str, status: &str, evidence: &str) -> String {
        format!("| {guarantee} | {status} | {evidence} | — |")
    }

    fn fixture(tag: &str) -> PathBuf {
        let root =
            std::env::temp_dir().join(format!("corin-contract-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("src")).unwrap();
        std::fs::write(
            root.join("src/lib.rs"),
            r#"
#[test]
fn real_test() {}

fn helper() {}

#[ignore]
#[test]
fn ignored_test() {}

// fn commented_test() {}

#[tokio::test]
async fn async_test() {}
"#,
        )
        .unwrap();
        std::fs::write(root.join("outside.rs"), "#[test]\nfn real_test() {}\n").unwrap();
        root
    }

    #[test]
    fn parses_four_columns() {
        let text = index(&row("A", "保证", "`p.rs::t`"));
        let rows = parse_index(&text).expect("表应当可解析");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].guarantee, "A");
        assert_eq!(rows[0].status, "保证");
        assert_eq!(rows[0].evidence, "`p.rs::t`");
    }

    #[test]
    fn rejects_a_missing_section() {
        assert!(parse_index("没有索引").is_err());
    }

    #[test]
    fn rejects_an_empty_index() {
        let text = "## 保证索引\n\n| 保证 | 状态 | 证据 | 备注 |\n|---|---|---|---|\n";
        let err = parse_index(text).unwrap_err();
        assert!(err.contains("空"), "{err}");
    }

    #[test]
    fn rejects_a_malformed_header() {
        let text =
            "## 保证索引\n\n| 保证 | 状态 | 证据 |\n|---|---|---|\n| A | 保证 | `p.rs::t` |\n";
        let err = parse_index(text).unwrap_err();
        assert!(err.contains("表头"), "{err}");
    }

    #[test]
    fn rejects_wrong_column_count() {
        let text = index(&format!(
            "{}\n| 只有三列 | 保证 | `p.rs::t` |",
            row("A", "保证", "`p.rs::t`")
        ));
        let err = parse_index(&text).unwrap_err();
        assert!(err.contains("四列"), "{err}");
    }

    #[test]
    fn keeps_a_data_row_whose_guarantee_is_the_word_baozheng() {
        let text = index(&row("保证", "保证", "`p.rs::t`"));
        let rows = parse_index(&text).unwrap();
        assert_eq!(rows.len(), 1, "{rows:?}");
    }

    #[test]
    fn ignores_tables_inside_code_fences() {
        let text = "## 保证索引\n\n| 保证 | 状态 | 证据 | 备注 |\n|---|---|---|---|\n\
                    | A | 保证 | `p.rs::t` | — |\n\n```md\n| B | 待验证 | — | — |\n```\n";
        let rows = parse_index(text).unwrap();
        assert_eq!(rows.len(), 1, "{rows:?}");
    }

    #[test]
    fn fenced_example_before_the_real_section_is_ignored() {
        let text = "```md\n## 保证索引\n\n| 保证 | 状态 | 证据 | 备注 |\n|---|---|---|---|\n\
                    | EXAMPLE | 保证 | `p.rs::t` | — |\n```\n\n\
                    ## 保证索引\n\n| 保证 | 状态 | 证据 | 备注 |\n|---|---|---|---|\n\
                    | A | 保证 | `p.rs::t` | — |\n";
        let rows = parse_index(text).unwrap();
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].guarantee, "A");
    }

    #[test]
    fn accepts_escaped_pipes_and_pipes_inside_code() {
        let text = index("| a \\| b | 保证 | `p.rs::t` | 见 `x | y` |");
        let rows = parse_index(&text).unwrap();
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].guarantee, "a | b");
        assert_eq!(rows[0].evidence, "`p.rs::t`");
    }

    #[test]
    fn rejects_a_duplicate_section() {
        let text = format!(
            "{}{}",
            index(&row("A", "保证", "`p.rs::t`")),
            "## 保证索引\n"
        );
        let err = parse_index(&text).unwrap_err();
        assert!(err.contains("重复"), "{err}");
    }

    #[test]
    fn rejects_a_duplicate_section_after_another_heading() {
        let text = format!(
            "{}## 其他\n\n## 保证索引\n",
            index(&row("A", "保证", "`p.rs::t`"))
        );
        let err = parse_index(&text).unwrap_err();
        assert!(err.contains("重复"), "{err}");
    }

    #[test]
    fn rejects_a_guarantee_without_evidence() {
        let rows = parse_index(&index(&row("A", "保证", "—"))).unwrap();
        let violations = validate_rows(&rows, |_, _| true);
        assert_eq!(violations.len(), 1, "{violations:?}");
        assert!(violations[0].contains("没有证据"), "{violations:?}");
    }

    #[test]
    fn rejects_a_missing_test() {
        let rows = parse_index(&index(&row("A", "保证", "`p.rs::t`"))).unwrap();
        let violations = validate_rows(&rows, |_, _| false);
        assert_eq!(violations.len(), 1, "{violations:?}");
        assert!(violations[0].contains("不存在的测试"), "{violations:?}");
    }

    #[test]
    fn rejects_an_unknown_status() {
        let rows = parse_index(&index(&row("A", "大概", "—"))).unwrap();
        let violations = validate_rows(&rows, |_, _| true);
        assert_eq!(violations.len(), 1, "{violations:?}");
        assert!(violations[0].contains("大概"), "{violations:?}");
    }

    #[test]
    fn accepts_a_non_guarantee_with_a_path_reference() {
        let rows = parse_index(&index("| A | 非目标 | `docs/x.md` | — |")).unwrap();
        assert!(validate_rows(&rows, |_, _| true).is_empty());
    }

    #[test]
    fn test_exists_requires_a_real_test() {
        let root = fixture("exists");
        assert!(test_exists_at(&root, "src/lib.rs", "real_test"));
        assert!(!test_exists_at(&root, "src/lib.rs", "helper"));
        assert!(!test_exists_at(&root, "src/lib.rs", "ignored_test"));
        assert!(!test_exists_at(&root, "src/lib.rs", "commented_test"));
        assert!(test_exists_at(&root, "src/lib.rs", "async_test"));
        assert!(!test_exists_at(&root, "src/lib.rs", "missing"));
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn test_exists_rejects_paths_outside_the_repo() {
        let root = fixture("escape");
        assert!(!test_exists_at(&root, "../outside.rs", "real_test"));
        assert!(!test_exists_at(&root, "src/../../outside.rs", "real_test"));
        let absolute = root.join("outside.rs");
        assert!(!test_exists_at(
            &root,
            absolute.to_str().unwrap(),
            "real_test"
        ));
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn normalizes_windows_separators() {
        let root = fixture("separators");
        assert!(test_exists_at(&root, "src\\lib.rs", "real_test"));
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn checks_the_real_support_contract() {
        let text = include_str!("../../docs/support-contract.md");
        let rows = parse_index(text).expect("支持契约必须包含保证索引");
        assert_eq!(rows.len(), 38, "索引行数变化必须是一次有意的编辑");
        assert_eq!(
            rows.iter().filter(|row| row.status == "保证").count(),
            30,
            "保证数量变化必须是一次有意的编辑"
        );
        let allow_list = rows
            .iter()
            .find(|row| row.guarantee.contains("方法白名单"))
            .expect("方法白名单行必须存在");
        assert_eq!(allow_list.status, "保证");
        assert!(allow_list
            .evidence
            .contains("method_allow_list_enforces_host_bound_identity_and_declared_injects"));
        assert_eq!(check_contract(text), Vec::<String>::new());
    }

    #[test]
    fn r3_p2_rejects_ignore_with_reason_string() {
        let root =
            std::env::temp_dir().join(format!("corin-contract-ignore-eq-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("src")).unwrap();
        std::fs::write(
            root.join("src/lib.rs"),
            r#"
#[test]
#[ignore = "slow soak"]
fn ignored_with_eq() {}

#[ignore = "reason before test"]
#[tokio::test]
async fn ignored_before_test() {}
"#,
        )
        .unwrap();
        assert!(
            !test_exists_at(&root, "src/lib.rs", "ignored_with_eq"),
            "#[ignore = \"...\"] 测试不得作为活跃保证证据放行"
        );
        assert!(
            !test_exists_at(&root, "src/lib.rs", "ignored_before_test"),
            "前置 #[ignore = \"...\"] 测试不得作为活跃保证证据放行"
        );
        let _ = std::fs::remove_dir_all(root);
    }
}
