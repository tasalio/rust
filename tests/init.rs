//! A second `init` returns the first client, and only the first guard closes it; once it is
//! closed, `init` builds a new one. One test, since the global client is process-wide.

mod common;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tasalio::{HttpRequest, HttpResponse, Level, Options};

fn options(bodies: &Arc<Mutex<String>>) -> Options {
    let seen = bodies.clone();
    Options::new().key("tsl_sk_test").host("http://ingest.test").flush_interval_ms(60_000).transport(
        move |req: HttpRequest| {
            seen.lock().unwrap().push_str(&common::text(&req.body));
            HttpResponse { status: 202, ..Default::default() }
        },
    )
}

#[test]
fn the_global_client_has_one_owner_and_init_replaces_a_closed_one() {
    let bodies: Arc<Mutex<String>> = Arc::default();
    let first = tasalio::init(options(&bodies));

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

    let later: Arc<Mutex<String>> = Arc::default();
    let third = tasalio::init(options(&later));
    tasalio::client().track("after_a_new_init", ());
    assert!(third.flush(Some(Duration::from_secs(5))));
    assert!(later.lock().unwrap().contains("after_a_new_init"));
    drop(third);
    assert!(tasalio::client().capture_message("closed again", Level::Error).is_none());
}

#[test]
fn heartbeats_all_reads_as_the_default_without_a_warning() {
    // SAFETY: the one test here that reads TASALIO_HEARTBEATS; the other never checks in.
    unsafe { std::env::set_var("TASALIO_HEARTBEATS", "all") };
    for (environment, sent) in [("production", true), ("development", false)] {
        let (bodies, logged): (Arc<Mutex<String>>, Arc<Mutex<Vec<Level>>>) = Default::default();
        let seen = logged.clone();
        let client = tasalio::Client::new(
            options(&bodies).environment(environment).logger(move |level, _: &str| seen.lock().unwrap().push(level)),
        );
        client.check_in("nightly-sync", tasalio::CheckIn::Ok, None);
        assert!(client.flush(Some(Duration::from_secs(5))));
        assert_eq!(bodies.lock().unwrap().contains("nightly-sync"), sent, "{environment}");
        assert!(!logged.lock().unwrap().contains(&Level::Warn), "{environment}");
    }
    unsafe { std::env::remove_var("TASALIO_HEARTBEATS") };
}
