//! 内核同步原语纪律（ADR 0016）。
//!
//! `corin` 的 T1 组件与宿主基础设施共享同一个进程，内核已经在插件边界用
//! `catch_unwind` 把单个插件的 panic 收敛成结构化错误。如果内核自己的锁沿用
//! `std::sync::Mutex` 的“毒化”语义，一次被收敛的 panic 会让之后所有触碰同一把锁的
//! 无关插件连锁 panic，把局部故障放大成整个宿主故障。本模块把这类问题收口为两条
//! 机制保证：
//!
//! 1. **毒化不传播**：[`Mutex`] 与 [`RwLock`] 在持锁线程 panic 后仍返回守卫。
//!    这一选择成立的前提是内核不变量：**内核从不在持有内核锁时调用插件回调**，
//!    因此持锁区间内只有内核自身的短临界区，panic 不会留下“半写入”的插件状态。
//! 2. **锁序反转与同锁类嵌套可检测**：在 `debug_assertions` 构建或启用 `lock-audit`
//!    特性时（支持 `--release --features lock-audit` 优化态审计），每把锁按其构造位置归入一个
//!    “锁类”，运行期记录“持有 A 时获取 B”的有向边；一旦新边与既有路径构成环
//!    （典型 ABBA），立即 panic 并给出两端构造位置与完整路径。默认发布构建不携带任何检测状态，
//!    `lock` 与 `std` 版本零额外开销。
//! 3. **同锁类嵌套默认禁止、显式单调秩校验**：普通 [`Mutex::lock`] 若在当前线程已持有同锁类
//!    时再次获取，会直接报错（防自锁与隐式同类 ABBA）；确需父子/多实例嵌套时必须显式使用
//!    [`Mutex::lock_ranked`]，检测器强制校验 `inner_rank > outer_rank` 严格单调递增。

use std::fmt;
use std::ops::{Deref, DerefMut};
use std::sync::{PoisonError, TryLockError};

/// 毒化不传播、并在调试构建中参与锁序检测的互斥锁。
///
/// 语义与 `std::sync::Mutex` 相同，区别只有两点：[`Mutex::lock`] 直接返回守卫
/// （持锁线程曾 panic 也不例外），以及调试构建下的锁序反转检测。
pub struct Mutex<T: ?Sized> {
    #[cfg(any(debug_assertions, feature = "lock-audit"))]
    class: order::Class,
    inner: std::sync::Mutex<T>,
}

/// [`Mutex::lock`] 返回的守卫；离开作用域即释放锁。
pub struct MutexGuard<'a, T: ?Sized + 'a> {
    guard: std::sync::MutexGuard<'a, T>,
    #[cfg(any(debug_assertions, feature = "lock-audit"))]
    _held: order::Held,
}

impl<T> Mutex<T> {
    /// 创建互斥锁；调用位置即该锁的锁类（调试构建用于锁序检测）。
    #[track_caller]
    pub fn new(value: T) -> Self {
        Self {
            #[cfg(any(debug_assertions, feature = "lock-audit"))]
            class: order::Class::at(std::panic::Location::caller()),
            inner: std::sync::Mutex::new(value),
        }
    }

    /// 供 `static` 使用的常量构造；每个实例自成一个锁类。
    pub const fn const_new(value: T) -> Self {
        Self {
            #[cfg(any(debug_assertions, feature = "lock-audit"))]
            class: order::Class::unsited(),
            inner: std::sync::Mutex::new(value),
        }
    }

    /// 取出内部值；毒化状态被忽略。
    pub fn into_inner(self) -> T {
        self.inner
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl<T: ?Sized> Mutex<T> {
    /// 获取锁并返回守卫；从不因毒化失败。
    ///
    /// 在调试构建或 `lock-audit` 特性下，若本次获取构成跨锁类环或无序同锁类嵌套，会在阻塞之前 panic。
    pub fn lock(&self) -> MutexGuard<'_, T> {
        #[cfg(any(debug_assertions, feature = "lock-audit"))]
        let held = self.class.acquire(None);
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        MutexGuard {
            guard,
            #[cfg(any(debug_assertions, feature = "lock-audit"))]
            _held: held,
        }
    }

    /// 以显式单调秩获取锁，用于合法的同锁类嵌套（如按层级或单调 ID 从外向内加锁）。
    ///
    /// 在调试构建或 `lock-audit` 特性下，强制要求同锁类嵌套满足 `inner_rank > outer_rank`，
    /// 否则立即 panic（捕获自锁与逆序嵌套）。默认发布构建与 [`Mutex::lock`] 完全等价。
    pub fn lock_ranked(&self, rank: u64) -> MutexGuard<'_, T> {
        #[cfg(any(debug_assertions, feature = "lock-audit"))]
        let held = self.class.acquire(Some(rank));
        #[cfg(not(any(debug_assertions, feature = "lock-audit")))]
        let _ = rank;
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        MutexGuard {
            guard,
            #[cfg(any(debug_assertions, feature = "lock-audit"))]
            _held: held,
        }
    }

    /// 尝试不阻塞地获取锁；锁已被占用时返回 `None`，毒化不视为失败。
    ///
    /// 非阻塞获取不会形成死锁边，因此不记录加锁顺序；持有期间的后续获取仍会计入。
    pub fn try_lock(&self) -> Option<MutexGuard<'_, T>> {
        let guard = match self.inner.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(TryLockError::WouldBlock) => return None,
        };
        Some(MutexGuard {
            guard,
            #[cfg(any(debug_assertions, feature = "lock-audit"))]
            _held: self.class.hold(),
        })
    }

    /// 通过独占引用直接访问内部值；毒化状态被忽略。
    pub fn get_mut(&mut self) -> &mut T {
        self.inner.get_mut().unwrap_or_else(PoisonError::into_inner)
    }
}

impl<T: Default> Default for Mutex<T> {
    #[track_caller]
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for Mutex<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut d = f.debug_struct("Mutex");
        match self.inner.try_lock() {
            Ok(guard) => d.field("data", &&*guard),
            Err(TryLockError::Poisoned(poisoned)) => d.field("data", &&*poisoned.into_inner()),
            Err(TryLockError::WouldBlock) => d.field("data", &format_args!("<locked>")),
        };
        d.finish_non_exhaustive()
    }
}

impl<T: ?Sized> Deref for MutexGuard<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.guard
    }
}

impl<T: ?Sized> DerefMut for MutexGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.guard
    }
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for MutexGuard<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

/// 与 [`Mutex`] 配套的条件变量；等待期间释放、唤醒后重新获取锁，从不因毒化失败。
#[derive(Default)]
pub struct Condvar {
    inner: std::sync::Condvar,
}

impl Condvar {
    /// 创建条件变量。
    pub const fn new() -> Self {
        Self {
            inner: std::sync::Condvar::new(),
        }
    }

    /// 释放守卫对应的锁并阻塞，直到被唤醒后重新持锁返回。
    pub fn wait<'a, T>(&self, guard: MutexGuard<'a, T>) -> MutexGuard<'a, T> {
        let MutexGuard {
            guard,
            #[cfg(any(debug_assertions, feature = "lock-audit"))]
            _held,
        } = guard;
        let guard = self
            .inner
            .wait(guard)
            .unwrap_or_else(PoisonError::into_inner);
        MutexGuard {
            guard,
            #[cfg(any(debug_assertions, feature = "lock-audit"))]
            _held,
        }
    }

    /// 同 [`Condvar::wait`]，但最多等待 `timeout`；返回值同时给出是否超时。
    pub fn wait_timeout<'a, T>(
        &self,
        guard: MutexGuard<'a, T>,
        timeout: std::time::Duration,
    ) -> (MutexGuard<'a, T>, std::sync::WaitTimeoutResult) {
        let MutexGuard {
            guard,
            #[cfg(any(debug_assertions, feature = "lock-audit"))]
            _held,
        } = guard;
        let (guard, result) = self
            .inner
            .wait_timeout(guard, timeout)
            .unwrap_or_else(PoisonError::into_inner);
        (
            MutexGuard {
                guard,
                #[cfg(any(debug_assertions, feature = "lock-audit"))]
                _held,
            },
            result,
        )
    }

    /// 唤醒一个等待者。
    pub fn notify_one(&self) {
        self.inner.notify_one();
    }

    /// 唤醒全部等待者。
    pub fn notify_all(&self) {
        self.inner.notify_all();
    }
}

impl fmt::Debug for Condvar {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Condvar").finish_non_exhaustive()
    }
}

/// 毒化不传播、并在调试构建中参与锁序检测的读写锁。
///
/// 锁序检测对读、写一视同仁：读锁同样可能参与死锁环（写者饥饿时）。
pub struct RwLock<T: ?Sized> {
    #[cfg(any(debug_assertions, feature = "lock-audit"))]
    class: order::Class,
    inner: std::sync::RwLock<T>,
}

/// [`RwLock::read`] 返回的共享守卫。
pub struct RwLockReadGuard<'a, T: ?Sized + 'a> {
    guard: std::sync::RwLockReadGuard<'a, T>,
    #[cfg(any(debug_assertions, feature = "lock-audit"))]
    _held: order::Held,
}

/// [`RwLock::write`] 返回的独占守卫。
pub struct RwLockWriteGuard<'a, T: ?Sized + 'a> {
    guard: std::sync::RwLockWriteGuard<'a, T>,
    #[cfg(any(debug_assertions, feature = "lock-audit"))]
    _held: order::Held,
}

impl<T> RwLock<T> {
    /// 创建读写锁；调用位置即该锁的锁类。
    #[track_caller]
    pub fn new(value: T) -> Self {
        Self {
            #[cfg(any(debug_assertions, feature = "lock-audit"))]
            class: order::Class::at(std::panic::Location::caller()),
            inner: std::sync::RwLock::new(value),
        }
    }

    /// 供 `static` 使用的常量构造；每个实例自成一个锁类。
    pub const fn const_new(value: T) -> Self {
        Self {
            #[cfg(any(debug_assertions, feature = "lock-audit"))]
            class: order::Class::unsited(),
            inner: std::sync::RwLock::new(value),
        }
    }

    /// 取出内部值；毒化状态被忽略。
    pub fn into_inner(self) -> T {
        self.inner
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl<T: ?Sized> RwLock<T> {
    /// 获取共享读锁；从不因毒化失败。
    pub fn read(&self) -> RwLockReadGuard<'_, T> {
        #[cfg(any(debug_assertions, feature = "lock-audit"))]
        let held = self.class.acquire(None);
        let guard = self.inner.read().unwrap_or_else(PoisonError::into_inner);
        RwLockReadGuard {
            guard,
            #[cfg(any(debug_assertions, feature = "lock-audit"))]
            _held: held,
        }
    }

    /// 获取独占写锁；从不因毒化失败。
    pub fn write(&self) -> RwLockWriteGuard<'_, T> {
        #[cfg(any(debug_assertions, feature = "lock-audit"))]
        let held = self.class.acquire(None);
        let guard = self.inner.write().unwrap_or_else(PoisonError::into_inner);
        RwLockWriteGuard {
            guard,
            #[cfg(any(debug_assertions, feature = "lock-audit"))]
            _held: held,
        }
    }

    /// 通过独占引用直接访问内部值；毒化状态被忽略。
    pub fn get_mut(&mut self) -> &mut T {
        self.inner.get_mut().unwrap_or_else(PoisonError::into_inner)
    }
}

impl<T: Default> Default for RwLock<T> {
    #[track_caller]
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T: ?Sized + fmt::Debug> fmt::Debug for RwLock<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut d = f.debug_struct("RwLock");
        match self.inner.try_read() {
            Ok(guard) => d.field("data", &&*guard),
            Err(TryLockError::Poisoned(poisoned)) => d.field("data", &&*poisoned.into_inner()),
            Err(TryLockError::WouldBlock) => d.field("data", &format_args!("<locked>")),
        };
        d.finish_non_exhaustive()
    }
}

impl<T: ?Sized> Deref for RwLockReadGuard<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.guard
    }
}

impl<T: ?Sized> Deref for RwLockWriteGuard<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.guard
    }
}

impl<T: ?Sized> DerefMut for RwLockWriteGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.guard
    }
}

/// 内核调用外部代码（插件回调、宿主钩子、提供者服务、disposer 等）的唯一入口：
/// 调试构建中先断言当前线程未持有任何内核锁，再用 `catch_unwind` 收敛外部 panic。
///
/// 这把 ADR 0016 的前提“内核从不在持有内核锁时调用外部代码”从约定变成机制：
/// 任何违反都会在测试中以带锁位置的 panic 暴露，而不是在生产中留下半写入状态。
#[track_caller]
pub(crate) fn catch_foreign<R>(f: impl FnOnce() -> R) -> std::thread::Result<R> {
    enter_foreign();
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(f))
}

/// 标记“即将同步调用外部代码，且其 panic 按原样传播”的边界；
/// 调试构建或 `lock-audit` 特性下断言当前线程未持有内核锁。
#[track_caller]
pub(crate) fn enter_foreign() {
    #[cfg(any(debug_assertions, feature = "lock-audit"))]
    order::assert_no_kernel_locks(std::panic::Location::caller());
}

/// 托管外部回调列表的内核原语（ADR 0016）：
///
/// 通过类型封装把“先快照释放锁、再经 [`enter_foreign`] 调用外部代码”变成唯一合法路径，
/// 避免调用方直接操作裸 `Mutex<Vec<(u64, Fn)>>` 时遗漏边界断言或持锁调用。
pub(crate) struct ForeignList<T> {
    has_any: std::sync::atomic::AtomicBool,
    items: Mutex<Vec<(u64, T)>>,
}

impl<T> ForeignList<T> {
    #[track_caller]
    pub(crate) fn new() -> Self {
        Self {
            has_any: std::sync::atomic::AtomicBool::new(false),
            items: Mutex::new(Vec::new()),
        }
    }

    pub(crate) fn push(&self, sn: u64, item: T) {
        let mut guard = self.items.lock();
        guard.push((sn, item));
        self.has_any
            .store(true, std::sync::atomic::Ordering::Release);
    }

    pub(crate) fn remove_by_sn(&self, sn: u64) -> Vec<(u64, T)> {
        let mut guard = self.items.lock();
        let mut removed = Vec::new();
        let mut i = 0;
        while i < guard.len() {
            if guard[i].0 == sn {
                removed.push(guard.remove(i));
            } else {
                i += 1;
            }
        }
        self.has_any
            .store(!guard.is_empty(), std::sync::atomic::Ordering::Release);
        removed
    }

    pub(crate) fn take_all(&self) -> Vec<(u64, T)> {
        let mut guard = self.items.lock();
        let old = std::mem::take(&mut *guard);
        self.has_any
            .store(false, std::sync::atomic::Ordering::Release);
        old
    }
}

impl<T: Clone> ForeignList<T> {
    #[track_caller]
    pub(crate) fn snapshot(&self) -> Vec<T> {
        if !self.has_any.load(std::sync::atomic::Ordering::Acquire) {
            return Vec::new();
        }
        let items: Vec<T> = self
            .items
            .lock()
            .iter()
            .map(|(_, item)| item.clone())
            .collect();
        if !items.is_empty() {
            enter_foreign();
        }
        items
    }

    #[track_caller]
    pub(crate) fn for_each(&self, mut f: impl FnMut(&T)) {
        for item in self.snapshot() {
            enter_foreign();
            f(&item);
        }
    }

    #[track_caller]
    pub(crate) fn find_map<R>(&self, mut f: impl FnMut(&T) -> Option<R>) -> Option<R> {
        for item in self.snapshot() {
            enter_foreign();
            if let Some(res) = f(&item) {
                return Some(res);
            }
        }
        None
    }
}

#[cfg(any(debug_assertions, feature = "lock-audit"))]
mod order {
    use std::cell::RefCell;
    use std::collections::{HashMap, HashSet, VecDeque};
    use std::panic::Location;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Mutex as StdMutex, OnceLock, PoisonError};

    pub(super) struct Class {
        site: Option<&'static Location<'static>>,
        id: AtomicUsize,
    }

    pub(super) struct Held {
        id: usize,
        rank: Option<u64>,
    }

    #[derive(Default)]
    struct Graph {
        sites: Vec<Option<&'static Location<'static>>>,
        kernel: Vec<bool>,
        by_site: HashMap<(&'static str, u32, u32), usize>,
        edges: HashMap<usize, HashSet<usize>>,
    }

    thread_local! {
        static HELD: RefCell<Vec<(usize, Option<u64>)>> = const { RefCell::new(Vec::new()) };
        static SEEN: RefCell<HashSet<(usize, usize)>> = RefCell::new(HashSet::new());
    }

    fn graph() -> &'static StdMutex<Graph> {
        static GRAPH: OnceLock<StdMutex<Graph>> = OnceLock::new();
        GRAPH.get_or_init(|| StdMutex::new(Graph::default()))
    }

    fn kernel_src_dir() -> &'static str {
        let me = file!();
        me.strip_suffix("sync.rs").unwrap_or(me)
    }

    impl Graph {
        fn intern(&mut self, site: Option<&'static Location<'static>>) -> usize {
            if let Some(loc) = site {
                let key = (loc.file(), loc.line(), loc.column());
                if let Some(id) = self.by_site.get(&key) {
                    return *id;
                }
                self.sites.push(site);
                self.kernel.push(loc.file().starts_with(kernel_src_dir()));
                let id = self.sites.len();
                self.by_site.insert(key, id);
                id
            } else {
                self.sites.push(None);
                self.kernel.push(false);
                self.sites.len()
            }
        }

        fn is_kernel(&self, id: usize) -> bool {
            self.kernel.get(id - 1).copied().unwrap_or(false)
        }

        fn describe(&self, id: usize) -> String {
            match self.sites.get(id - 1).copied().flatten() {
                Some(loc) => format!("{}:{}:{}", loc.file(), loc.line(), loc.column()),
                None => format!("<static lock #{id}>"),
            }
        }

        fn path(&self, from: usize, to: usize) -> Option<Vec<usize>> {
            let mut prev: HashMap<usize, usize> = HashMap::new();
            let mut queue = VecDeque::from([from]);
            let mut visited = HashSet::from([from]);
            while let Some(node) = queue.pop_front() {
                if node == to {
                    let mut path = vec![to];
                    let mut cur = to;
                    while let Some(p) = prev.get(&cur) {
                        path.push(*p);
                        cur = *p;
                    }
                    path.reverse();
                    return Some(path);
                }
                for next in self.edges.get(&node).into_iter().flatten() {
                    if visited.insert(*next) {
                        prev.insert(*next, node);
                        queue.push_back(*next);
                    }
                }
            }
            None
        }
    }

    impl Class {
        pub(super) const fn at(site: &'static Location<'static>) -> Self {
            Self {
                site: Some(site),
                id: AtomicUsize::new(0),
            }
        }

        pub(super) const fn unsited() -> Self {
            Self {
                site: None,
                id: AtomicUsize::new(0),
            }
        }

        fn id(&self) -> usize {
            let cached = self.id.load(Ordering::Acquire);
            if cached != 0 {
                return cached;
            }
            let assigned = graph()
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .intern(self.site);
            match self
                .id
                .compare_exchange(0, assigned, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => assigned,
                Err(existing) => existing,
            }
        }

        pub(super) fn acquire(&self, rank: Option<u64>) -> Held {
            let id = self.id();
            let held: Vec<(usize, Option<u64>)> =
                HELD.try_with(|h| h.borrow().clone()).unwrap_or_default();
            for (outer, outer_rank) in held {
                if outer != id {
                    record_edge(outer, id);
                } else {
                    let valid = matches!((outer_rank, rank), (Some(o), Some(i)) if i > o);
                    if !valid {
                        let desc = {
                            let g = graph().lock().unwrap_or_else(PoisonError::into_inner);
                            g.describe(id)
                        };
                        report(format!(
                            "corin 同锁类非法嵌套（潜在自锁或同类 ABBA）：锁类 {desc} 外层秩 {outer_rank:?}，内层秩 {rank:?}（必须通过 lock_ranked 保证 inner_rank > outer_rank）"
                        ));
                    }
                }
            }
            self.push(id, rank)
        }

        pub(super) fn hold(&self) -> Held {
            let id = self.id();
            self.push(id, None)
        }

        fn push(&self, id: usize, rank: Option<u64>) -> Held {
            let _ = HELD.try_with(|h| h.borrow_mut().push((id, rank)));
            Held { id, rank }
        }
    }

    fn report(message: String) {
        if std::thread::panicking() {
            eprintln!("{message}");
        } else {
            panic!("{message}");
        }
    }

    fn record_edge(outer: usize, inner: usize) {
        let fresh = SEEN
            .try_with(|s| s.borrow_mut().insert((outer, inner)))
            .unwrap_or(true);
        if !fresh {
            return;
        }
        let violation = {
            let mut g = graph().lock().unwrap_or_else(PoisonError::into_inner);
            match g.path(inner, outer) {
                Some(cycle) => {
                    let chain = cycle
                        .iter()
                        .map(|id| g.describe(*id))
                        .collect::<Vec<_>>()
                        .join(" -> ");
                    Some(format!(
                        "corin 锁序反转（潜在死锁）：持有 {} 时获取 {}，但已观测到反向加锁路径 {}",
                        g.describe(outer),
                        g.describe(inner),
                        chain
                    ))
                }
                None => {
                    g.edges.entry(outer).or_default().insert(inner);
                    None
                }
            }
        };
        if let Some(message) = violation {
            report(message);
        }
    }

    pub(super) fn assert_no_kernel_locks(site: &'static Location<'static>) {
        let held: Vec<(usize, Option<u64>)> =
            HELD.try_with(|h| h.borrow().clone()).unwrap_or_default();
        if held.is_empty() {
            return;
        }
        let offending = {
            let g = graph().lock().unwrap_or_else(PoisonError::into_inner);
            held.iter()
                .filter(|(id, _)| g.is_kernel(*id))
                .map(|(id, _)| g.describe(*id))
                .collect::<Vec<_>>()
        };
        if !offending.is_empty() {
            report(format!(
                "corin 内核不变量被破坏：在 {}:{}:{} 进入外部代码时仍持有内核锁 [{}]",
                site.file(),
                site.line(),
                site.column(),
                offending.join(", ")
            ));
        }
    }

    impl Drop for Held {
        fn drop(&mut self) {
            let entry = (self.id, self.rank);
            let _ = HELD.try_with(|h| {
                let mut h = h.borrow_mut();
                if let Some(pos) = h.iter().rposition(|x| *x == entry) {
                    h.remove(pos);
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn foreign_code_runs_and_contains_panics_when_no_kernel_lock_is_held() {
        let state = Mutex::new(1);
        let snapshot = *state.lock();
        assert_eq!(catch_foreign(|| snapshot + 1).ok(), Some(2));
        assert!(catch_foreign(|| panic!("plugin panic")).is_err());
        enter_foreign();
    }

    #[cfg(any(debug_assertions, feature = "lock-audit"))]
    #[test]
    fn entering_foreign_code_while_holding_a_kernel_lock_is_reported() {
        let state = Mutex::new(());
        let violation = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = state.lock();
            enter_foreign();
        }));
        let payload =
            violation.expect_err("holding a kernel lock across foreign code must be rejected");
        let message = payload
            .downcast_ref::<String>()
            .cloned()
            .unwrap_or_default();
        assert!(
            message.contains("内核不变量"),
            "unexpected message: {message}"
        );
        assert!(
            message.contains("sync.rs"),
            "lock site must be reported: {message}"
        );
    }
}
