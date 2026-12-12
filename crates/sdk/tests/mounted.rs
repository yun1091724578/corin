use corin::{core::App, Mounted};
use std::sync::Arc;

#[tokio::test]
async fn publication_identity_is_independent_of_value_identity() {
    let old = App::new();
    let new = App::new();
    let slot = Mounted::default();
    let svc = Arc::new(42u32);
    slot.publish(&old.root, svc.clone()).unwrap();
    slot.publish(&new.root, svc).unwrap();
    old.close().await;
    assert_eq!(slot.current().as_deref(), Some(&42));
    new.close().await;
    assert!(slot.current().is_none());
}
