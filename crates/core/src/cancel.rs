//! 协作取消令牌：一次派发或生命周期的撤销句柄。
//!
//! 语义：
//! - `clone` 是**共享**的：克隆体与原体指向同一枚令牌；
//! - [`CancelToken::cancel`] **幂等**，并迭代级联取消全部派生子令牌（防环、防栈溢出）；
//! - [`CancelToken::cancelled`] 挂起直到取消；**已取消时立即就绪**。
//!
//! 引用拓扑：父节点仅弱引用子节点（丢弃子令牌即可回收），子节点强引用其父节点。
//! 因此只要叶子令牌仍存活，其到根的整条祖先链就存活，中间令牌句柄被释放不会切断取消传播；
//! 令牌取消后立即释放对祖先的强引用。
//!
//! 内核本身不因取消而强杀阻塞系统调用，而是将令牌随 `CallContext` / `Call` 传给提供者与载体层协作结算。

use crate::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};

/// 协作式取消令牌（共享、幂等、可级联）。
#[derive(Clone, Default)]
pub struct CancelToken {
    inner: Arc<Inner>,
}

#[derive(Default)]
struct Inner {
    cancelled: AtomicBool,
    notify: tokio::sync::Notify,
    children: Mutex<Vec<Weak<Inner>>>,
    /// Strong upward links keep every ancestor alive while this token is alive, so dropping an
    /// intermediate token handle never breaks cascade from the root.
    parents: Mutex<Vec<Arc<Inner>>>,
}

impl CancelToken {
    /// 创建一枚未取消的新令牌。
    pub fn new() -> Self {
        Self::default()
    }

    /// 构造一枚初始即为“已取消”态的令牌（用于已关闭/已处置上下文的 fail-closed 路径）。
    pub fn already_cancelled() -> Self {
        Self {
            inner: Arc::new(Inner {
                cancelled: AtomicBool::new(true),
                notify: tokio::sync::Notify::new(),
                children: Mutex::new(Vec::new()),
                parents: Mutex::new(Vec::new()),
            }),
        }
    }

    /// 派生一枚子令牌：父取消时自动级联取消子令牌；取消子令牌不影响父令牌。
    pub fn child(&self) -> Self {
        let child = Self::new();
        self.link_child(&child);
        child
    }

    /// 构造一枚聚合令牌：任一父令牌取消（或已取消）时自动取消该聚合令牌。
    ///
    /// 相比在热点循环中对多枚令牌反复 `select_all`，调用方只需等待这一枚聚合令牌。
    pub fn link_all<'a>(parents: impl IntoIterator<Item = &'a CancelToken>) -> Self {
        let combined = Self::new();
        for parent in parents {
            parent.link_child(&combined);
            if combined.is_cancelled() {
                break;
            }
        }
        combined
    }

    fn link_child(&self, child: &CancelToken) {
        if Arc::ptr_eq(&self.inner, &child.inner) {
            return;
        }
        if self.is_cancelled() {
            child.cancel();
            return;
        }
        let already = {
            let mut guard = self.inner.children.lock();
            if self.is_cancelled() {
                true
            } else {
                if guard.len() == guard.capacity() && !guard.is_empty() {
                    guard.retain(|w| w.strong_count() > 0);
                }
                guard.push(Arc::downgrade(&child.inner));
                false
            }
        };
        if already {
            child.cancel();
        } else {
            child.inner.parents.lock().push(Arc::clone(&self.inner));
        }
    }

    /// 撤销本次派发，并迭代级联撤销所有派生子令牌。**幂等**且防环、防栈溢出。
    pub fn cancel(&self) {
        let mut stack = vec![Arc::clone(&self.inner)];
        while let Some(node) = stack.pop() {
            if node.cancelled.swap(true, Ordering::SeqCst) {
                continue;
            }
            let children = {
                let mut guard = node.children.lock();
                std::mem::take(&mut *guard)
            };
            drop(std::mem::take(&mut *node.parents.lock()));
            node.notify.notify_waiters();
            for weak in children {
                if let Some(child) = weak.upgrade() {
                    stack.push(child);
                }
            }
        }
    }

    /// 返回令牌当前是否已取消。
    pub fn is_cancelled(&self) -> bool {
        self.inner.cancelled.load(Ordering::SeqCst)
    }

    /// 挂起直到取消；已取消时立即返回。
    pub async fn cancelled(&self) {
        loop {
            let notified = self.inner.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_cancelled() {
                return;
            }
            notified.await;
        }
    }
}

impl std::fmt::Debug for CancelToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CancelToken")
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn root_cancel_reaches_leaf_after_intermediate_handles_are_dropped() {
        let root = CancelToken::new();
        let leaf = root.child().child();
        let combined_leaf = CancelToken::link_all([&root.child()]).child();
        root.cancel();
        assert!(leaf.is_cancelled(), "grandchild must observe root cancel");
        assert!(
            combined_leaf.is_cancelled(),
            "link_all descendant must observe root cancel"
        );
    }

    #[test]
    fn dropping_a_child_does_not_leak_it_through_parent() {
        let root = CancelToken::new();
        let child = root.child();
        let weak = Arc::downgrade(&child.inner);
        drop(child);
        assert!(
            weak.upgrade().is_none(),
            "parent must only hold weak links to children"
        );
    }

    #[test]
    fn cancelled_token_releases_its_ancestors() {
        let root = CancelToken::new();
        let weak_root = Arc::downgrade(&root.inner);
        let leaf = root.child();
        leaf.cancel();
        drop(root);
        assert!(
            weak_root.upgrade().is_none(),
            "cancelled leaf must not pin its ancestors"
        );
    }
}
