//! A second `init` returns the first client, and only the first guard closes it. One test, since
//! the global client is process-wide.

mod common;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tasalio::{HttpRequest, HttpResponse, Level, Options};

#[test]
fn only_the_first_guard_closes_the_global_client() {
    let bodies: Arc<Mutex<String>> = Arc::default();
    let seen = bodies.clone();
    let first = tasalio::init(
        Options::new().key("tsl_sk_test").host("http://ingest.test").flush_interval_ms(60_000).transport(
            move |req: HttpRequest| {
                seen.lock().unwrap().push_str(&common::text(&req.body));
                HttpResponse { status: 202, ..Default::default() }
            },
        ),
    );

    let second = tasalio::init(Options::new().enabled(false));
    second.track("through_the_second_guard", ());
    drop(second);

    first.track("after_the_second_guard", ());
    assert!(tasalio::client().capture_message("still open", Level::Error).is_some());
    assert!(first.flush(Some(Duration::from_secs(5))));
    let sent = bodies.lock().unwrap().clone();
    assert!(sent.contains("through_the_second_guard") && sent.contains("after_the_second_guard"), "{sent}");

    drop(first);
    assert!(tasalio::client().capture_message("closed", Level::Error).is_none());
}
