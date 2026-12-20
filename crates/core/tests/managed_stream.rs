use corin_core::{ErrorPayload, PushOutcome, StreamObserver, StreamOutcome, StreamSink};
use serde_json::json;
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct Observer(Mutex<Vec<Vec<u64>>>);

impl StreamObserver for Observer {
    fn credit_available(&self, _: u64, _: usize) {
        panic!("a terminal slot must not grant credit")
    }

    fn finished(&self, _: &StreamOutcome, waiting: Vec<u64>) {
        self.0.lock().unwrap().push(waiting);
    }
}

#[tokio::test]
async fn full_window_keeps_order_and_wakes_pending_sender() {
    let (sink, mut rx) = StreamSink::new(1);
    let observer = Arc::new(Observer::default());
    sink.observe(observer.clone());
    let owner = sink.clone().into_managed(ErrorPayload::new("aborted"));
    assert_eq!(owner.send(json!(1)).await, PushOutcome::Sent);
    assert_eq!(sink.push_awaiting(json!(2), 17), PushOutcome::Pending);
    let pending = sink.send(json!(3));
    tokio::pin!(pending);
    tokio::select! {
        biased;
        _ = &mut pending => panic!("full window must block"),
        _ = std::future::ready(()) => {}
    }
    let err = ErrorPayload::new("failed")
        .with_code("external")
        .with_detail(json!({"reason":42}));
    assert_eq!(
        owner.fail_with_trailing_payload(json!(4), err.clone()),
        PushOutcome::Sent
    );
    assert_eq!(sink.close(), PushOutcome::Gone);
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(1), pending)
            .await
            .unwrap(),
        PushOutcome::Gone
    );
    assert_eq!(rx.next().await.unwrap(), Some(json!(1)));
    assert_eq!(rx.next().await.unwrap(), Some(json!(4)));
    let fault = rx.next().await.unwrap_err();
    assert_eq!(
        fault.downcast_ref::<ErrorPayload>().unwrap().to_json(),
        err.to_json()
    );
    assert_eq!(*observer.0.lock().unwrap(), vec![vec![17]]);
}

#[tokio::test]
async fn drop_before_poll_and_unwind_use_caller_supplied_causes() {
    for unwind in [false, true] {
        let (sink, mut rx) = StreamSink::new(1);
        let owner = sink
            .into_managed(ErrorPayload::new("cancel"))
            .with_panic_payload(ErrorPayload::new("panic"));
        owner.send(json!("accepted")).await;
        if unwind {
            assert!(
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                    let _producer = owner;
                    panic!("test");
                }))
                .is_err()
            );
        } else {
            drop(async move { owner.close() });
        }
        assert_eq!(rx.next().await.unwrap(), Some(json!("accepted")));
        let fault = rx.next().await.unwrap_err();
        assert_eq!(
            fault.downcast_ref::<ErrorPayload>().unwrap().error,
            if unwind { "panic" } else { "cancel" }
        );
    }
}

#[tokio::test]
async fn reader_drop_and_success_win_over_late_fallback() {
    let (sink, rx) = StreamSink::new(1);
    let observer = Arc::new(Observer::default());
    sink.observe(observer.clone());
    let owner = sink.into_managed(ErrorPayload::new("cancel"));
    drop(rx);
    assert_eq!(
        owner.fail_after_drain_payload(ErrorPayload::new("late")),
        PushOutcome::Gone
    );
    assert_eq!(observer.0.lock().unwrap().len(), 1);

    let (sink, mut rx) = StreamSink::new(1);
    assert_eq!(
        sink.into_managed(ErrorPayload::new("cancel")).close(),
        PushOutcome::Sent
    );
    assert_eq!(rx.next().await.unwrap(), None);
}

#[tokio::test]
async fn concurrent_close_cannot_split_frame_from_failure() {
    for _ in 0..32 {
        let (sink, mut rx) = StreamSink::new(1);
        let owner = sink.clone().into_managed(ErrorPayload::new("cancel"));
        let (closed, failed) = std::thread::scope(|scope| {
            let other = scope.spawn(|| sink.close());
            let failed = owner.fail_with_trailing_payload(json!(7), ErrorPayload::new("failed"));
            (other.join().unwrap(), failed)
        });
        match (closed, failed) {
            (PushOutcome::Sent, PushOutcome::Gone) => assert_eq!(rx.next().await.unwrap(), None),
            (PushOutcome::Gone, PushOutcome::Sent) => {
                assert_eq!(rx.next().await.unwrap(), Some(json!(7)));
                assert!(rx.next().await.is_err());
            }
            _ => panic!("exactly one settlement must win"),
        }
    }
}

#[test]
fn typed_detail_preserves_wire_fields_and_rejects_invalid_values() {
    #[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq)]
    struct Detail<'a> {
        kind: &'a str,
    }
    let detail = Detail { kind: "busy" };
    let old = ErrorPayload::new("later")
        .with_code("custom")
        .with_category("future")
        .with_retry("backoff")
        .with_certainty("no")
        .with_detail(json!({"kind":"busy"}));
    let typed = old.clone().try_with_detail(&detail).unwrap();
    assert_eq!(typed.to_json(), old.to_json());
    let decoded = ErrorPayload::from_json(&old.to_json()).unwrap();
    assert_eq!(decoded.detail_as::<Detail>().unwrap(), detail);
    for raw in [json!({"error":"x"}), json!({"error":"x","detail":null})] {
        let p = ErrorPayload::from_json(&raw.to_string()).unwrap();
        assert_eq!(p.detail_as::<Option<Detail>>().unwrap(), None);
        assert!(p.detail_as::<Detail>().is_err());
    }
    assert!(typed
        .with_detail(json!({"kind":4}))
        .detail_as::<Detail>()
        .is_err());
    assert!(old
        .try_with_detail(std::collections::BTreeMap::from([((1, 2), 3)]))
        .is_err());
}
