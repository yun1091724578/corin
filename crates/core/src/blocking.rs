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
