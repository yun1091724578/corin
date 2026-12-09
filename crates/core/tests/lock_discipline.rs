use corin_core::sync::{Condvar, Mutex, RwLock};
use corin_core::App;
use std::sync::Arc;
use std::time::Duration;

#[test]
fn poisoned_kernel_locks_keep_serving_after_a_contained_panic() {
    let mutex = Arc::new(Mutex::new(vec![1]));
    let rw = Arc::new(RwLock::new(10));
    let m = mutex.clone();
    let r = rw.clone();
    let joined = std::thread::spawn(move || {
        let _g = m.lock();
        let _w = r.write();
        panic!("plugin panic while a kernel lock is held");
    })
    .join();
    assert!(joined.is_err());

    mutex.lock().push(2);
    assert_eq!(*mutex.lock(), vec![1, 2]);
    *rw.write() += 1;
    assert_eq!(*rw.read(), 11);
    assert!(mutex.try_lock().is_some());
}

#[test]
fn condvar_wait_round_trips_kernel_guards() {
    let pair = Arc::new((Mutex::new(false), Condvar::new()));
    let p = pair.clone();
    let waker = std::thread::spawn(move || {
        *p.0.lock() = true;
        p.1.notify_all();
    });
    let mut ready = pair.0.lock();
    while !*ready {
        let (next, timeout) = pair.1.wait_timeout(ready, Duration::from_secs(5));
        ready = next;
        assert!(!timeout.timed_out(), "condvar wake-up lost");
    }
    drop(ready);
    waker.join().unwrap();
}

#[cfg(any(debug_assertions, feature = "lock-audit"))]
#[test]
fn lock_order_inversion_is_reported_before_it_can_deadlock() {
    let a = Mutex::new(());
    let b = Mutex::new(());
    {
        let _a = a.lock();
        let _b = b.lock();
    }
    let inverted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _b = b.lock();
        let _a = a.lock();
    }));
    let payload = inverted.expect_err("ABBA acquisition must be rejected in debug builds");
    let message = payload
        .downcast_ref::<String>()
        .cloned()
        .unwrap_or_default();
    assert!(
        message.contains("锁序反转"),
        "unexpected panic message: {message}"
    );
    assert!(
        message.contains("lock_discipline.rs"),
        "both lock classes must be located: {message}"
    );

    let _ = a.lock();
    let _ = b.lock();
}

#[cfg(any(debug_assertions, feature = "lock-audit"))]
#[test]
fn consistent_nesting_and_ranked_same_class_nesting_are_checked() {
    let outer = Mutex::new(());
    let inner = Mutex::new(());
    for _ in 0..3 {
        let _o = outer.lock();
        let _i = inner.lock();
    }
    let siblings: Vec<Mutex<u8>> = (0..2).map(Mutex::new).collect();
    {
        let _first = siblings[0].lock_ranked(1);
        let _second = siblings[1].lock_ranked(2);
    }
    let unranked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _first = siblings[0].lock();
        let _second = siblings[1].lock();
    }));
    assert!(
        unranked.is_err(),
        "unranked same-class nesting must be rejected"
    );
    let inverted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _first = siblings[1].lock_ranked(2);
        let _second = siblings[0].lock_ranked(1);
    }));
    assert!(
        inverted.is_err(),
        "non-monotonic ranked same-class nesting must be rejected"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn host_auth_hook_replacement_and_disposal_race_without_deadlock() {
    let app = Arc::new(App::new());
    let mut tasks = Vec::new();
    for worker in 0..4 {
        let app = app.clone();
        tasks.push(tokio::task::spawn_blocking(move || {
            for i in 0..200 {
                if worker % 2 == 0 {
                    app.set_call_auth_hook(Some(Arc::new(|_, _, _| Ok(()))));
                    if i % 3 == 0 {
                        app.set_call_auth_hook(None);
                    }
                } else {
                    let handle = app.add_call_auth_hook(Arc::new(|_, _, _| Ok(())));
                    futures_lite_block_on(handle.run());
                }
            }
        }));
    }
    tokio::time::timeout(Duration::from_secs(20), async {
        for task in tasks {
            task.await.unwrap();
        }
    })
    .await
    .expect("auth hook replacement and disposal must not deadlock");
    app.set_call_auth_hook(None);
}

fn futures_lite_block_on<F: std::future::Future>(fut: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("current-thread runtime")
        .block_on(fut)
}
