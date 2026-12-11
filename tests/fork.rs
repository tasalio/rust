//! After a fork the child starts its own sender with an empty queue (SPEC 16.3); the parent
//! keeps its own. Linux only: on macOS std parks a thread on a libdispatch semaphore, which does
//! not survive a fork, so a thread that waited before the fork traps when it waits in the child.
#![cfg(target_os = "linux")]

mod common;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tasalio::{Client, HttpRequest, HttpResponse, Options};

unsafe extern "C" {
    fn fork() -> i32;
    fn waitpid(pid: i32, status: *mut i32, options: i32) -> i32;
    fn _exit(code: i32) -> !;
}

#[test]
fn a_forked_child_sends_its_own_records_only() {
    let bodies: Arc<Mutex<String>> = Arc::default();
    let seen = bodies.clone();
    let client =
        Client::new(Options::new().key("tsl_sk_test").host("http://ingest.test").flush_interval_ms(60_000).transport(
            move |req: HttpRequest| {
                seen.lock().unwrap().push_str(&common::text(&req.body));
                HttpResponse { status: 202, ..Default::default() }
            },
        ));
    assert!(client.flush(Some(Duration::from_secs(5))));
    client.track("in_parent", ());
    // SAFETY: the child only uses the client, then leaves with _exit.
    let pid = unsafe { fork() };
    assert!(pid >= 0);
    if pid == 0 {
        client.track("in_child", ());
        let flushed = client.flush(Some(Duration::from_secs(5)));
        let sent = bodies.lock().unwrap().clone();
        let ok = flushed && sent.contains("in_child") && !sent.contains("in_parent");
        unsafe { _exit(if ok { 0 } else { 1 }) }
    }
    let mut status = 0;
    assert_eq!(unsafe { waitpid(pid, &mut status, 0) }, pid);
    assert_eq!(status, 0, "the child sent the parent's records, or not its own");
    assert!(client.flush(Some(Duration::from_secs(5))));
    let sent = bodies.lock().unwrap().clone();
    assert!(sent.contains("in_parent") && !sent.contains("in_child"));
}

#[test]
fn a_closed_client_stays_closed_in_a_forked_child() {
    let bodies: Arc<Mutex<String>> = Arc::default();
    let seen = bodies.clone();
    let client =
        Client::new(Options::new().key("tsl_sk_test").host("http://ingest.test").transport(move |req: HttpRequest| {
            seen.lock().unwrap().push_str(&common::text(&req.body));
            HttpResponse { status: 202, ..Default::default() }
        }));
    assert!(client.close(Some(Duration::from_secs(5))));
    // SAFETY: the child only uses the client, then leaves with _exit.
    let pid = unsafe { fork() };
    assert!(pid >= 0);
    if pid == 0 {
        client.track("in_child", ());
        client.flush(Some(Duration::from_secs(1)));
        let ok = !bodies.lock().unwrap().contains("in_child");
        unsafe { _exit(if ok { 0 } else { 1 }) }
    }
    let mut status = 0;
    assert_eq!(unsafe { waitpid(pid, &mut status, 0) }, pid);
    assert_eq!(status, 0, "the closed client sent from the child");
}
