use crate::Ctx;
use crate::Fiber;
use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};

static TOPOLOGY: RwLock<()> = RwLock::new(());

pub type ScopePredicate = Arc<dyn Fn(&Ctx) -> bool + Send + Sync>;

pub struct ScopeAnchor {
    uid: u64,
    fiber: Option<Weak<Fiber>>,
    parent: Mutex<Option<Arc<ScopeAnchor>>>,
    predicate: ScopePredicate,
}

fn next_scope_uid() -> u64 {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    SEQ.fetch_add(1, Ordering::SeqCst) + 1
}

impl ScopeAnchor {
    pub(crate) fn new(fiber: Option<Weak<Fiber>>, predicate: ScopePredicate) -> Arc<Self> {
        Arc::new(Self {
            uid: next_scope_uid(),
            fiber,
            parent: Mutex::new(None),
            predicate,
        })
    }

    pub fn uid(&self) -> u64 {
        self.uid
    }

    pub fn fiber(&self) -> Option<Arc<Fiber>> {
        self.fiber.as_ref().and_then(Weak::upgrade)
    }

    pub fn predicate(&self) -> &ScopePredicate {
        &self.predicate
    }

    pub fn is_ancestor_or_self_of(self: &Arc<Self>, other: &Arc<ScopeAnchor>) -> bool {
        let _topology = TOPOLOGY
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.is_ancestor_or_self_locked(other)
    }

    fn is_ancestor_or_self_locked(self: &Arc<Self>, other: &Arc<ScopeAnchor>) -> bool {
        let mut cursor = Some(other.clone());
        let mut inline = [0u64; 16];
        let mut inline_len = 0usize;
        let mut overflow: Option<HashSet<u64>> = None;
        while let Some(node) = cursor {
            if node.uid == self.uid {
                return true;
            }
            if let Some(visited) = overflow.as_mut() {
                if !visited.insert(node.uid) {
                    return false;
                }
            } else if inline[..inline_len].contains(&node.uid) {
                return false;
            } else if inline_len < inline.len() {
                inline[inline_len] = node.uid;
                inline_len += 1;
            } else {
                let mut set: HashSet<u64> = inline.into_iter().collect();
                if !set.insert(node.uid) {
                    return false;
                }
                overflow = Some(set);
            }
            cursor = node.parent.lock().unwrap().clone();
        }
        false
    }

    pub fn parent(&self) -> Option<Arc<ScopeAnchor>> {
        self.parent.lock().unwrap().clone()
    }

    pub fn bind_parent(
        self: &Arc<Self>,
        parent: &Arc<ScopeAnchor>,
    ) -> std::result::Result<(), String> {
        let old_parent = {
            let _topology = TOPOLOGY
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if self.uid == parent.uid || self.is_ancestor_or_self_locked(parent) {
                return Err(format!(
                    "绑定作用域父键会成环：{} 自己（或它的后代）不能当它的父",
                    self.uid
                ));
            }
            self.parent.lock().unwrap().replace(parent.clone())
        };
        drop(old_parent);
        Ok(())
    }
}

impl std::fmt::Debug for ScopeAnchor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScopeAnchor")
            .field("uid", &self.uid)
            .field("fiber_alive", &self.fiber().is_some())
            .field("parent", &self.parent().map(|p| p.uid))
            .finish()
    }
}

pub fn allows(
    dispatch: Option<&Arc<ScopeAnchor>>,
    global: bool,
    hook_scope: Option<&Arc<ScopeAnchor>>,
    hook_ctx: &Ctx,
) -> bool {
    if global {
        return true;
    }
    let Some(scope) = dispatch else {
        return true;
    };
    if hook_scope.is_none() {
        return true;
    }
    (scope.predicate())(hook_ctx)
}
