//! 面向 Corin 宿主与插件的统一阻塞 I/O 卸载边界。

use crate::CancelToken;
use std::fmt;

/// [`run_blocking_io`] 的错误类型，区分启动前取消、在途取消与任务执行失败。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BlockingError {
    CancelledBeforeStart(String),
    CancelledInFlight(String),
    Failed(String),
}

impl fmt::Display for BlockingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CancelledBeforeStart(m) | Self::CancelledInFlight(m) | Self::Failed(m) => {
                f.write_str(m)
            }
        }
    }
}

impl std::error::Error for BlockingError {}

/// 将同步文件系统或 OS 子进程操作卸载到 Tokio blocking 线程池，并在派发前与等待期间遵守协作取消。
pub async fn run_blocking_io<T, F>(
    cancel: CancelToken,
    op: F,
) -> std::result::Result<T, BlockingError>
where
    T: Send + 'static,
    F: FnOnce(&CancelToken) -> T + Send + 'static,
{
    if cancel.is_cancelled() {
        return Err(BlockingError::CancelledBeforeStart(
            "blocking operation cancelled before start".to_string(),
        ));
    }
    let task_cancel = cancel.clone();
    let mut handle = tokio::task::spawn_blocking(move || op(&task_cancel));
    tokio::select! {
        biased;
        joined = &mut handle => joined.map_err(|e| {
            BlockingError::Failed(format!("blocking I/O task panicked or aborted: {e}"))
        }),
        _ = cancel.cancelled() => {
            handle.abort();
            Err(BlockingError::CancelledInFlight("blocking operation cancelled".to_string()))
        }
    }
}

#[derive(Default)]
struct Activity {
    cleanup: Option<Box<dyn Send + Sync>>,
    closed: bool,
    pending: usize,
}

#[derive(Clone)]
pub(crate) struct BlockingGroup(tokio::sync::watch::Sender<Activity>);

impl Default for BlockingGroup {
    fn default() -> Self {
        Self(tokio::sync::watch::channel(Activity::default()).0)
    }
}

tokio::task_local! {
    static OWNER: Option<BlockingGroup>;
}

pub(crate) fn scope<F: std::future::Future>(
    owner: Option<BlockingGroup>,
    task: F,
) -> impl std::future::Future<Output = F::Output> {
    OWNER.scope(owner, task)
}

impl BlockingGroup {
    fn reserve(&self) -> Result<Reservation, BlockingError> {
        if !self.0.send_if_modified(|s| {
            if s.closed {
                return false;
            }
            s.pending += 1;
            true
        }) {
            return Err(BlockingError::CancelledBeforeStart(
                "owner generation closed".into(),
            ));
        }
        Ok(Reservation {
            group: self.clone(),
        })
    }

    /// Keep the owner's RAII guard alive without coupling the executor to Fiber.
    pub(crate) fn track_until_idle(&self, guard: impl Send + Sync + 'static) {
        let mut guard: Option<Box<dyn Send + Sync>> = Some(Box::new(guard));
        self.0.send_modify(|s| {
            if s.pending > 0 && s.cleanup.is_none() {
                s.cleanup = guard.take();
            }
        });
    }

    pub(crate) async fn drain(&self, deadline: Option<tokio::time::Instant>) -> usize {
        let mut rx = self.0.subscribe();
        self.0.send_modify(|state| state.closed = true);
        let wait = rx.wait_for(|state| state.pending == 0);
        if let Some(at) = deadline.filter(|_| tokio::runtime::Handle::try_current().is_ok()) {
            let _ = tokio::time::timeout_at(at, wait).await;
        } else {
            let _ = wait.await;
        }
        self.0.borrow().pending
    }
}

struct Reservation {
    group: BlockingGroup,
}
impl Drop for Reservation {
    fn drop(&mut self) {
        let mut cleanup = None;
        self.group.0.send_modify(|state| {
            state.pending -= 1;
            if state.pending == 0 {
                cleanup = state.cleanup.take();
            }
        });
        drop(cleanup);
    }
}

/// Run side-effecting blocking work within the current service or scoped task's
/// generation. Cancellation stops waiting, but unloading drains the real work up
/// to the host's drain timeout. Detached calls without a Fiber use ordinary
/// blocking semantics. The closure is still responsible for commit safety.
pub async fn run_tracked_blocking_io<T, F>(cancel: CancelToken, op: F) -> Result<T, BlockingError>
where
    T: Send + 'static,
    F: FnOnce(&CancelToken) -> T + Send + 'static,
{
    let reservation = OWNER
        .try_with(Clone::clone)
        .ok()
        .flatten()
        .map(|g| g.reserve())
        .transpose()?;
    run_blocking_io(cancel, move |token| {
        let _pending = reservation;
        op(token)
    })
    .await
}
