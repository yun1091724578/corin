use crate::dyn_value::Config;
use crate::{BoxFuture, Ctx, Plugin, PluginKey, Result};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

#[derive(Debug)]
pub struct VolatileRef {
    snapshot: Mutex<Config>,
}

impl VolatileRef {
    pub fn new(value: Config) -> Arc<Self> {
        Arc::new(Self {
            snapshot: Mutex::new(value),
        })
    }

    pub fn get(&self) -> Config {
        self.snapshot.lock().unwrap().clone()
    }

    pub fn commit(&self, value: Config) {
        *self.snapshot.lock().unwrap() = value;
    }
}

pub fn split_path(path: &str) -> Vec<String> {
    path.split('.')
        .filter(|segment| !segment.is_empty())
        .map(String::from)
        .collect()
}

pub fn path_value<'a>(config: &'a Config, path: &[String]) -> Option<&'a Config> {
    let mut cursor = config;
    for segment in path {
        cursor = cursor.get(segment.as_str())?;
    }
    Some(cursor)
}

pub fn validate_volatile_paths(paths: &[String]) -> std::result::Result<(), String> {
    let mut seen: Vec<Vec<String>> = Vec::new();
    for path in paths {
        if path.split('.').any(|segment| segment.is_empty()) {
            return Err(format!("volatile 路径不能含空段（收到 \"{path}\"）"));
        }
        if path.contains('[') || path.contains(']') {
            return Err(format!("volatile 路径暂不支持数组下标（收到 \"{path}\"）"));
        }
        let segments = split_path(path);
        if segments.is_empty() {
            return Err(format!("volatile 路径不能为空（收到 \"{path}\"）"));
        }
        let nested = seen.iter().any(|known| {
            known.len() <= segments.len() && known.iter().zip(&segments).all(|(a, b)| a == b)
                || segments.len() <= known.len() && segments.iter().zip(known).all(|(a, b)| a == b)
        });
        if nested {
            return Err(format!(
                "volatile 路径不能互相嵌套（\"{path}\" 与已声明的某条重叠）"
            ));
        }
        seen.push(segments);
    }
    Ok(())
}

pub fn without_volatile(config: &Config, paths: &[Vec<String>]) -> Config {
    fn is_volatile_path(paths: &[Vec<String>], prefix: &[String]) -> bool {
        paths
            .iter()
            .any(|path| path.len() == prefix.len() && path.as_slice() == prefix)
    }

    fn walk(value: &Config, paths: &[Vec<String>], prefix: &mut Vec<String>) -> Config {
        match value {
            Config::Object(object) => {
                let mut out = serde_json::Map::with_capacity(object.len());
                for (key, item) in object {
                    prefix.push(key.clone());
                    if !is_volatile_path(paths, prefix) {
                        out.insert(key.clone(), walk(item, paths, prefix));
                    }
                    prefix.pop();
                }
                Config::Object(out)
            }
            Config::Array(list) => Config::Array(list.clone()),
            other => other.clone(),
        }
    }
    walk(config, paths, &mut Vec::new())
}

pub fn equal_except_volatile(left: &Config, right: &Config, paths: &[Vec<String>]) -> bool {
    without_volatile(left, paths) == without_volatile(right, paths)
}

pub fn declare_volatile(inner: Arc<dyn Plugin>, paths: &[&str]) -> Arc<dyn Plugin> {
    Arc::new(VolatilePlugin {
        inner,
        paths: paths.iter().map(|path| (*path).to_string()).collect(),
    })
}

struct VolatilePlugin {
    inner: Arc<dyn Plugin>,
    paths: Vec<String>,
}

impl Plugin for VolatilePlugin {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn version(&self) -> Option<&str> {
        self.inner.version()
    }

    fn key(&self) -> PluginKey {
        self.inner.key()
    }

    fn inject(&self) -> crate::Inject {
        self.inner.inject()
    }

    fn optional_inject(&self) -> Vec<String> {
        self.inner.optional_inject()
    }

    fn validate(&self, raw: Config) -> std::result::Result<Config, crate::ValidationError> {
        self.inner.validate(raw)
    }

    fn config_schema(&self) -> Option<String> {
        self.inner.config_schema()
    }

    fn provision(&self) -> Vec<String> {
        self.inner.provision()
    }

    fn apply(&self, ctx: Ctx, config: Config) -> BoxFuture<Result<()>> {
        self.inner.apply(ctx, config)
    }

    fn volatile_paths(&self) -> Vec<String> {
        self.paths.clone()
    }

    fn apply_volatile(&self, ctx: &Ctx, values: &[(String, Config)]) -> Result<()> {
        self.inner.apply_volatile(ctx, values)
    }
}

pub type VolatileValues = Vec<(String, Config)>;

pub fn values_at(config: &Config, paths: &[String]) -> VolatileValues {
    paths
        .iter()
        .filter_map(|path| {
            path_value(config, &split_path(path)).map(|value| (path.clone(), value.clone()))
        })
        .collect()
}

pub fn diff_volatile_values(old: &Config, new: &Config, paths: &[String]) -> VolatileValues {
    let mut out = Vec::new();
    for path in paths {
        let segs = split_path(path);
        match path_value(new, &segs) {
            Some(value) => out.push((path.clone(), value.clone())),
            None if path_value(old, &segs).is_some() => {
                out.push((path.clone(), Config::Null));
            }
            None => {}
        }
    }
    out
}

pub(crate) type VolatileTable = HashMap<Box<str>, Arc<VolatileRef>>;
