#![cfg(windows)]
use corin_process::{sandbox::launch_managed, JobLimits, SandboxPolicy};
use corin_sandbox::OfflineSandbox;
use std::{
    fs,
    io::Read,
    net::{TcpListener, TcpStream},
    path::Path,
    process::Command,
    time::{Duration, Instant},
};

#[test]
fn payload() {
    if !Path::new("probe-address").exists()
        || !std::env::current_exe()
            .unwrap()
            .ends_with("sandbox-fixture.exe")
    {
        return;
    }
    assert!(std::env::var_os("CORIN_TEST_HOST_SECRET").is_none());
    assert_eq!(fs::read_to_string("allowed.txt").unwrap(), "input");
    let temp = std::env::temp_dir().join("test.tmp");
    fs::write(&temp, "temporary").unwrap();
    fs::remove_file(temp).unwrap();
    fs::write("result.txt", "ok").unwrap();
    assert_eq!(
        fs::read("../identity").unwrap_err().kind(),
        std::io::ErrorKind::PermissionDenied
    );
    assert!(fs::write("../bin/unauthorized.txt", "bad").is_err());
    let addr = fs::read_to_string("probe-address")
        .unwrap()
        .parse()
        .unwrap();
    assert!(TcpStream::connect_timeout(&addr, Duration::from_secs(2)).is_err());
    let status = Command::new(std::env::var_os("ComSpec").unwrap())
        .args(["/d", "/c", "echo child>child.txt"])
        .status()
        .unwrap();
    assert!(status.success());
}

#[test]
fn native_boundary_enforces_offline_workspace_and_inheritance() {
    let dir = std::env::temp_dir().join(format!(
        "corin-offline-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let home = OfflineSandbox::initialize(&dir).unwrap();
    assert!(OfflineSandbox::initialize(&dir).is_err());
    assert!(OfflineSandbox::open(&dir).is_err());
    let exe = home.bin().join("sandbox-fixture.exe");
    fs::copy(std::env::current_exe().unwrap(), &exe).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    TcpStream::connect(addr).unwrap();
    listener.accept().unwrap();
    fs::write(home.workspace().join("probe-address"), addr.to_string()).unwrap();
    fs::write(home.workspace().join("allowed.txt"), "input").unwrap();
    let mut cmd = Command::new(&exe);
    cmd.current_dir(home.workspace())
        .args(["--exact", "payload", "--nocapture"])
        .env("CORIN_TEST_HOST_SECRET", "test");
    assert!(launch_managed(
        &mut cmd,
        &home,
        &SandboxPolicy::default(),
        JobLimits::default()
    )
    .is_err());
    assert!(!home.workspace().join("result.txt").exists());
    let mut outside = Command::new(std::env::current_exe().unwrap());
    outside.current_dir(home.workspace());
    assert!(launch_managed(&mut outside, &home, &home.policy(), JobLimits::default()).is_err());
    let pending = corin_process::ProcessLauncher::spawn_managed(
        &home,
        &mut cmd,
        &home.policy(),
        JobLimits::default(),
    )
    .unwrap()
    .0;
    drop(pending);
    assert!(!home.workspace().join("result.txt").exists());
    let (mut child, caps) =
        launch_managed(&mut cmd, &home, &home.policy(), JobLimits::default()).unwrap();
    assert!(caps.process_tree_isolated && caps.network_isolated && caps.fs_isolated);
    let (_, out, err) = child.take_stdio();
    let until = Instant::now() + Duration::from_secs(12);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < until);
        std::thread::sleep(Duration::from_millis(10));
    };
    let mut log = String::new();
    out.unwrap().read_to_string(&mut log).unwrap();
    err.unwrap().read_to_string(&mut log).unwrap();
    assert!(status.success(), "{status}: {log}");
    assert_eq!(
        fs::read_to_string(home.workspace().join("result.txt")).unwrap(),
        "ok"
    );
    assert!(home.workspace().join("child.txt").exists());
    assert!(!home.bin().join("unauthorized.txt").exists());
    drop(home);
    let reopened = OfflineSandbox::open(&dir).unwrap();
    assert_eq!(
        fs::read_to_string(reopened.workspace().join("result.txt")).unwrap(),
        "ok"
    );
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn profile_holder() {
    let Some(dir) = std::env::var_os("CORIN_TEST_HOLDER") else {
        return;
    };
    let home = OfflineSandbox::open(Path::new(&dir)).unwrap();
    fs::write(home.workspace().join("ready"), "ok").unwrap();
    std::thread::sleep(Duration::from_secs(30));
}

#[test]
fn recovers_after_forced_host_exit_without_stealing_live_profile() {
    let root = std::env::temp_dir().join(format!(
        "corin-reopen-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    drop(OfflineSandbox::initialize(&root).unwrap());
    let mut host = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "profile_holder"])
        .env("CORIN_TEST_HOLDER", &root)
        .spawn()
        .unwrap();
    let ready = root.join("work/ready");
    let deadline = Instant::now() + Duration::from_secs(12);
    while !ready.exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(25));
    }
    let busy = OfflineSandbox::open(&root).is_err();
    host.kill().unwrap();
    host.wait().unwrap();
    assert!(busy && ready.exists());
    let home = OfflineSandbox::open(&root).unwrap();
    assert_eq!(
        fs::read_to_string(home.workspace().join("ready")).unwrap(),
        "ok"
    );
    drop(home);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn maintenance_never_touches_profile_state_and_hands_over_the_same_lease() {
    use corin_sandbox::WorkspaceLease;
    let root = std::env::temp_dir().join(format!(
        "corin-maintenance-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let lease = WorkspaceLease::provision(&root).unwrap();
    assert!(OfflineSandbox::open(&root).is_err());
    drop(lease);
    let record = root.join("profile.lease");
    let alias = root.join("alias");
    fs::hard_link(&record, &alias).unwrap();
    assert!(WorkspaceLease::acquire(&root).is_err());
    fs::remove_file(&alias).unwrap();
    fs::write(&record, b"unrelated record").unwrap();
    drop(WorkspaceLease::acquire(&root).unwrap());
    assert_eq!(fs::read(&record).unwrap(), b"unrelated record");
    let home = WorkspaceLease::acquire(&root)
        .unwrap()
        .into_sandbox()
        .unwrap();
    assert!(WorkspaceLease::acquire(&root).is_err());
    drop(home);
    assert!(fs::read(&record).unwrap().is_empty());
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn intent_is_not_ownership_and_stale_records_can_reopen() {
    use corin_sandbox::WorkspaceLease;
    let root = std::env::temp_dir().join(format!("corin-intent-{}", std::process::id()));
    let other = root.with_extension("other");
    drop(WorkspaceLease::provision(&root).unwrap());
    drop(WorkspaceLease::provision(&other).unwrap());
    let id = fs::read_to_string(root.join("identity")).unwrap();
    fs::write(other.join("identity"), &id).unwrap();
    let record = root.join("profile.lease");
    fs::write(
        &record,
        format!("corin-v2\n{id}\n{}\n{}", root.display(), "a".repeat(32)),
    )
    .unwrap();
    let live = OfflineSandbox::open(&root).unwrap();
    for _ in 0..2 {
        assert!(OfflineSandbox::open(&other).is_err());
    }
    drop(live);
    drop(OfflineSandbox::open(&root).unwrap());
    fs::remove_dir_all(&other).unwrap();
    fs::remove_dir_all(&root).unwrap();
}
