use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};

#[derive(Clone, Default)]
pub struct CancelToken {
    inner: Arc<Inner>,
}

#[derive(Default)]
struct Inner {
    cancelled: AtomicBool,
    notify: tokio::sync::Notify,
    children: Mutex<Vec<Weak<Inner>>>,
}

impl CancelToken {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn already_cancelled() -> Self {
        Self {
            inner: Arc::new(Inner {
                cancelled: AtomicBool::new(true),
                notify: tokio::sync::Notify::new(),
                children: Mutex::new(Vec::new()),
            }),
        }
    }

    pub fn child(&self) -> Self {
        let child = Self::new();
        self.link_child(&child);
        child
    }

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
            let mut guard = self
                .inner
                .children
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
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
        }
    }

    pub fn cancel(&self) {
        let mut stack = vec![Arc::clone(&self.inner)];
        while let Some(node) = stack.pop() {
            if node.cancelled.swap(true, Ordering::SeqCst) {
                continue;
            }
            let children = {
                let mut guard = node
                    .children
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                std::mem::take(&mut *guard)
            };
            node.notify.notify_waiters();
            for weak in children {
                if let Some(child) = weak.upgrade() {
                    stack.push(child);
                }
            }
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.inner.cancelled.load(Ordering::SeqCst)
    }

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
