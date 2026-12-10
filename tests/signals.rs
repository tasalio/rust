//! A handler the app installed before `init` is the one that runs: the SDK installs nothing over it.
#![cfg(unix)]

use std::os::unix::process::ExitStatusExt;

unsafe extern "C" {
    fn signal(signum: i32, handler: usize) -> usize;
    fn raise(signum: i32) -> i32;
    fn _exit(code: i32) -> !;
}

extern "C" fn the_apps_own(_: i32) {
    // SAFETY: `_exit` is async-signal-safe.
    unsafe { _exit(7) }
}

#[test]
fn the_apps_own_handler_is_left_alone() {
    if std::env::var("TASALIO_SIGNAL_CHILD").is_ok() {
        // SAFETY: installs a handler that only calls `_exit`, then raises the signal in this process.
        unsafe { signal(15, the_apps_own as extern "C" fn(i32) as *const () as usize) };
        let _guard = tasalio::init(
            tasalio::Options::new().key("tsl_sk_test").host("http://127.0.0.1:9").default_integrations(false),
        );
        unsafe { raise(15) };
        std::thread::sleep(std::time::Duration::from_secs(5));
        std::process::exit(1);
    }
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "the_apps_own_handler_is_left_alone", "--test-threads=1"])
        .env("TASALIO_SIGNAL_CHILD", "1")
        .status()
        .unwrap();
    assert_eq!((status.code(), status.signal()), (Some(7), None), "the app's handler did not run");
}
