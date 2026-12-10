use corin_rsi::{
    reconcile_router_weights, ApprovalDecision, ApprovalPolicy, ApprovalRequest, AuditLedger,
    DecisionKind, DesiredSpec, LineageRecord, ReconcileOutcome, VariantSpec, VersionRouter,
};

#[test]
fn audit_ledger_persists_and_replays_candidate_lineage() {
    let dir = std::env::temp_dir().join(format!(
        "corin-rsi-audit-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let ledger_path = dir.join("lineage.jsonl");
    let ledger = AuditLedger::open(&ledger_path).expect("open ledger");
    let r1 = LineageRecord {
        ts_ms: 1_000,
        candidate_version: "v2".into(),
        candidate_sha256: "aaa".into(),
        parent_baseline_sha256: "000".into(),
        decision: DecisionKind::Rollback,
        reason: "p95 regression".into(),
    };
    let r2 = LineageRecord {
        ts_ms: 2_000,
        candidate_version: "v3".into(),
        candidate_sha256: "bbb".into(),
        parent_baseline_sha256: "000".into(),
        decision: DecisionKind::Promote,
        reason: "canary clean".into(),
    };
    ledger.append(&r1).expect("append r1");
    ledger.append(&r2).expect("append r2");

    let reopened = AuditLedger::open(&ledger_path).expect("reopen ledger");
    let records = reopened.read_all().expect("read records");
    assert_eq!(records, vec![r1, r2]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn approval_policy_fails_closed_on_deny_and_panic() {
    let req = ApprovalRequest {
        candidate_version: "v3".into(),
        candidate_sha256: "bbb".into(),
        baseline_sha256: "aaa".into(),
        summary: "canary ok".into(),
    };
    assert_eq!(
        ApprovalPolicy::AutoApprove.evaluate(&req),
        ApprovalDecision::Approved
    );
    assert!(matches!(
        ApprovalPolicy::DenyAll.evaluate(&req),
        ApprovalDecision::Denied(_)
    ));

    let panicking = ApprovalPolicy::custom(|_| panic!("approval backend crashed"));
    match panicking.evaluate(&req) {
        ApprovalDecision::Denied(reason) => assert!(reason.contains("fail-closed")),
        ApprovalDecision::Approved => panic!("panicking approval hook must fail-closed"),
    }

    let selective = ApprovalPolicy::custom(|r| {
        if r.candidate_version == "v3" {
            ApprovalDecision::Approved
        } else {
            ApprovalDecision::Denied("unapproved version".into())
        }
    });
    assert_eq!(selective.evaluate(&req), ApprovalDecision::Approved);
}

#[test]
fn reconcile_router_weights_is_declarative_and_aborts_atomically_on_invalid_spec() {
    let router = VersionRouter::new();
    let v1_spec = DesiredSpec {
        variants: vec![VariantSpec {
            version: "v1".into(),
            service_key: "solver@v1".into(),
            weight: 100,
        }],
    };
    let r1 = reconcile_router_weights(&router, &v1_spec);
    assert_eq!(r1.outcome, ReconcileOutcome::Replaced);
    assert_eq!(r1.updated, vec!["v1".to_string()]);
    assert!(r1.drained.is_empty());

    let r2 = reconcile_router_weights(&router, &v1_spec);
    assert_eq!(r2.outcome, ReconcileOutcome::Skipped);
    assert!(r2.updated.is_empty());
    assert!(r2.drained.is_empty());

    let bad_zero = DesiredSpec {
        variants: vec![VariantSpec {
            version: "v2".into(),
            service_key: "solver@v2".into(),
            weight: 0,
        }],
    };
    let r3 = reconcile_router_weights(&router, &bad_zero);
    assert_eq!(r3.outcome, ReconcileOutcome::Aborted);
    assert_eq!(router.weights().get("v1").copied(), Some(100));
    assert!(!router.weights().contains_key("v2"));

    let bad_dup = DesiredSpec {
        variants: vec![
            VariantSpec {
                version: "v2".into(),
                service_key: "solver@v2".into(),
                weight: 50,
            },
            VariantSpec {
                version: "v2".into(),
                service_key: "solver@v2b".into(),
                weight: 50,
            },
        ],
    };
    let r4 = reconcile_router_weights(&router, &bad_dup);
    assert_eq!(r4.outcome, ReconcileOutcome::Aborted);
    assert_eq!(router.weights().get("v1").copied(), Some(100));

    let promote_v2 = DesiredSpec {
        variants: vec![VariantSpec {
            version: "v2".into(),
            service_key: "solver@v2".into(),
            weight: 100,
        }],
    };
    let r5 = reconcile_router_weights(&router, &promote_v2);
    assert_eq!(r5.outcome, ReconcileOutcome::Replaced);
    assert_eq!(r5.updated, vec!["v2".to_string()]);
    assert_eq!(r5.drained, vec!["v1".to_string()]);
    assert_eq!(router.weights().get("v1").copied(), Some(0));
    assert_eq!(router.weights().get("v2").copied(), Some(100));
}

#[test]
fn reconcile_detects_service_key_change_and_retargets_new_leases() {
    let router = VersionRouter::new();
    let spec = |key: &str| DesiredSpec {
        variants: vec![VariantSpec {
            version: "v1".into(),
            service_key: key.into(),
            weight: 100,
        }],
    };
    assert_eq!(
        reconcile_router_weights(&router, &spec("old")).outcome,
        ReconcileOutcome::Replaced
    );
    let report = reconcile_router_weights(&router, &spec("new"));
    assert_eq!(report.outcome, ReconcileOutcome::Replaced);
    assert_eq!(report.updated, vec!["v1".to_string()]);
    let lease = router.acquire("s").unwrap();
    assert_eq!(lease.service_key(), "new");
}

#[tokio::test]
async fn reconcile_drains_removed_versions_with_router_drain_semantics() {
    let router = VersionRouter::new();
    let only = |version: &str| DesiredSpec {
        variants: vec![VariantSpec {
            version: version.into(),
            service_key: format!("solver@{version}"),
            weight: 100,
        }],
    };
    reconcile_router_weights(&router, &only("v1"));
    let old = router.acquire("pinned").unwrap();
    assert_eq!(old.version(), "v1");

    let report = reconcile_router_weights(&router, &only("v2"));
    assert_eq!(report.drained, vec!["v1".to_string()]);
    assert_eq!(
        reconcile_router_weights(&router, &only("v2")).outcome,
        ReconcileOutcome::Skipped,
        "re-applying the same manifest must be idempotent"
    );

    let waiter = {
        let router = router.clone();
        tokio::spawn(async move { router.wait_drained("v1").await })
    };
    tokio::task::yield_now().await;
    assert!(!waiter.is_finished(), "must wait for in-flight v1 lease");
    drop(old);
    tokio::time::timeout(std::time::Duration::from_secs(2), waiter)
        .await
        .expect("reported drained version must be waitable")
        .unwrap()
        .unwrap();

    let next = router.acquire("pinned").unwrap();
    assert_eq!(
        next.version(),
        "v2",
        "session pinned to a drained version must move to the new version"
    );
}
