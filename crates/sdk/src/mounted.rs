//! Generation-scoped publication for host control-plane inspection.
use corin_core::{sync::Mutex, CancelToken, Ctx, Disposable};
use std::sync::Arc;

struct Entry<T> {
    value: Arc<T>,
    generation: CancelToken,
}

/// A control-plane snapshot of one plugin instance. Use a generated Client for
/// service calls. A snapshot already handed out is not a revocable capability.
pub struct Mounted<T>(Arc<Mutex<Option<Arc<Entry<T>>>>>);

impl<T> Default for Mounted<T> {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(None)))
    }
}

impl<T> Clone for Mounted<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T: Send + Sync + 'static> Mounted<T> {
    /// Publish inside an effect registration. A late disposer only retires its
    /// own publication, including when a new generation reuses the same Arc.
    pub fn publish(&self, ctx: &Ctx, value: Arc<T>) -> corin_core::Result<()> {
        let slot = self.clone();
        ctx.try_effect(move |ctx| {
            let entry = Arc::new(Entry {
                value,
                generation: ctx.generation_cancel_token(),
            });
            let old = slot.0.lock().replace(entry.clone());
            drop(old);
            Disposable::sync(move || {
                let mut current = slot.0.lock();
                let retired = current.take_if(|v| Arc::ptr_eq(v, &entry));
                drop(current);
                drop(retired);
            })
        })?;
        Ok(())
    }

    /// Returns None as soon as the owning generation is cancelled.
    pub fn current(&self) -> Option<Arc<T>> {
        self.0
            .lock()
            .as_ref()
            .filter(|e| !e.generation.is_cancelled())
            .map(|e| e.value.clone())
    }
}
