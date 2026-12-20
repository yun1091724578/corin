use std::collections::HashMap;
use std::path::{Path, PathBuf};

struct PublicItem {
    item: &'static str,
    kind: &'static str,
    source: &'static str,
    marker: &'static str,
}

mod items;
use items::PUBLIC_ITEMS;

fn unique_marker(source: &str, marker: &str) -> Result<(), String> {
    let count = source.match_indices(marker).count();
    if count == 1 {
        Ok(())
    } else {
        Err(format!(
            "marker `{marker}` 命中 {count} 次（必须恰好 1 次）"
        ))
    }
}

fn read(root: &Path, source: &str) -> Result<String, String> {
    let direct = root.join(source);
    if direct.is_file() {
        return std::fs::read_to_string(&direct)
            .map(|text| text.replace("\r\n", "\n"))
            .map_err(|err| format!("读取 {source} 失败: {err}"));
    }
    if let Some(stem) = source.strip_suffix(".rs") {
        let dir = root.join(stem);
        if dir.is_dir() {
            let mut entries: Vec<_> = std::fs::read_dir(&dir)
                .map_err(|err| format!("读取模块目录 {stem} 失败: {err}"))?
                .filter_map(|e| e.ok())
                .map(|e| e.path())
                .filter(|p| {
                    p.is_file()
                        && p.extension().and_then(|s| s.to_str()) == Some("rs")
                        && p.file_name().and_then(|s| s.to_str()) != Some("tests.rs")
                })
                .collect();
            entries.sort();
            let mut combined = String::new();
            for path in entries {
                let text = std::fs::read_to_string(&path)
                    .map_err(|err| format!("读取 {} 失败: {err}", path.display()))?;
                combined.push_str(&text.replace("\r\n", "\n"));
                combined.push('\n');
            }
            if !combined.is_empty() {
                return Ok(combined);
            }
        }
    }
    Err(format!("读取 {source} 失败: 文件与同名模块目录均不存在"))
}

fn source_text<'a>(
    root: &Path,
    cache: &'a mut HashMap<&'static str, String>,
    source: &'static str,
) -> Result<&'a str, String> {
    if !cache.contains_key(source) {
        cache.insert(source, read(root, source)?);
    }
    Ok(cache.get(source).expect("刚插入").as_str())
}

pub fn render(root: &Path) -> Result<String, String> {
    let mut cache: HashMap<&'static str, String> = HashMap::new();
    let mut out = String::new();
    out.push_str("# 契约公开面清单（受控子集）\n\n");
    out.push_str(
        "> 由 `cargo xtask inventory --write` 生成；`cargo xtask inventory --check` 在 CI 比对。\n",
    );
    out.push_str(
        "> 范围：`corin-core` / `corin-macros` / `corin-process` / `corin` / `corin-sandbox` 的受控公开入口（`ErrorPayload` 字段见 `crates/core/src/error.rs`）。**不是**所有 crate 的 `pub`。\n",
    );
    out.push_str("> 新增/删除受控入口必须同步本文件。\n\n");

    out.push_str("## 核心 / 宏 / T3 载体公开入口（受控子集）\n\n");
    out.push_str("| 项 | 形态 | 位置 |\n|---|---|---|\n");
    for item in PUBLIC_ITEMS {
        let text = source_text(root, &mut cache, item.source)?;
        unique_marker(text, item.marker)
            .map_err(|err| format!("{}（{}）：{err}", item.item, item.kind))?;
        out.push_str(&format!(
            "| `{}` | {} | `{}` |\n",
            item.item, item.kind, item.source
        ));
    }

    Ok(out)
}

pub fn default_path() -> PathBuf {
    repo_root().join("docs").join("api-inventory.md")
}

pub fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask 的上一级是仓库根")
        .to_path_buf()
}

pub fn check_path(path: &Path) -> Vec<String> {
    let actual = match std::fs::read_to_string(path) {
        Ok(text) => text.replace("\r\n", "\n"),
        Err(err) => return vec![format!("读取 {} 失败: {err}", path.display())],
    };
    let expected = match render(&repo_root()) {
        Ok(text) => text,
        Err(err) => return vec![err],
    };
    if actual == expected {
        Vec::new()
    } else {
        vec![format!(
            "{} 与源码不一致；运行 `cargo xtask inventory --write` 重新生成",
            path.display()
        )]
    }
}

pub fn write_path(path: &Path) -> Result<(), String> {
    let expected = render(&repo_root())?;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|err| format!("创建 {} 失败: {err}", parent.display()))?;
    }
    std::fs::write(path, expected).map_err(|err| format!("写入 {} 失败: {err}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_normalizes_crlf_before_marker_matching() {
        let dir = std::env::temp_dir().join(format!("corin-inventory-crlf-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("创建临时目录");
        std::fs::write(dir.join("source.rs"), "first\r\nsecond\r\n").expect("写临时源码");
        let text = read(&dir, "source.rs").expect("读取临时源码");
        assert_eq!(text, "first\nsecond\n");
        assert!(
            unique_marker(&text, "first\nsecond").is_ok(),
            "CRLF 源码归一化后必须能匹配多行 marker"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn real_catalog_counts_are_pinned() {
        assert_eq!(PUBLIC_ITEMS.len(), 183, "受控公开入口数量漂移");
    }

    #[test]
    fn renders_the_real_catalog() {
        let text = render(&repo_root()).expect("真实源码必须能生成清单");
        for expected in [
            "`service`",
            "`service_impl`",
            "`Context`",
            "`CallContext`",
            "`CallOptions`",
            "`Context::call_iface_with`",
            "`Context::spawn_scoped`",
            "`Plugin::optional_inject`",
            "`ManagedStreamSink`",
            "`StreamSink::fail_with_trailing_payload`",
            "`ErrorPayload::detail_as`",
            "`classify_error_code`",
            "`ReloadDeferred`",
            "`LifecyclePolicy`",
            "`CloseReport`",
            "`MethodAllowList`",
            "`CallerIdentity`",
            "`StreamSink::fail_error`",
            "`ErrorPayload`",
            "`ProcessPlugin`",
            "`serve_service`",
        ] {
            assert!(text.contains(expected), "清单缺少 {expected}");
        }
    }

    #[test]
    fn marker_must_be_unique() {
        let source = "pub fn foo(...)\npub fn foo_bar(...)";
        assert!(unique_marker(source, "pub fn foo(").is_ok());
        assert!(
            unique_marker(source, "pub fn foo").is_err(),
            "同前缀的兄弟函数必须让 marker 失败"
        );
        assert!(
            unique_marker(source, "pub fn nope(").is_err(),
            "缺失的 marker 必须失败"
        );
    }
}
