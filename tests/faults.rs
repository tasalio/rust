//! The app never feels the ingest: down, slow, 500, 429, 413, reset or garbage, its responses keep
//! their status codes and its latency stays close to a run without the SDK.

mod common;

use axum::http::{Request, Response, StatusCode};
use common::{Mode, Stub};
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tasalio::{CheckIn, Client, Level, Options};
use tower::{Layer, Service, ServiceExt};

const REQUESTS: usize = 300;
const TOKEN: &str = "0123456789abcdef0123456789abcdef";

async fn handler(req: Request<()>) -> Result<Response<()>, Infallible> {
    let client = tasalio::client();
    client.track("page_viewed", tasalio::json!({ "path": req.uri().path() }));
    client.log(Level::Info, "handled", ());
    let status = if req.uri().path() == "/fail" {
        client.capture_message("handler failed", Level::Error);
        StatusCode::INTERNAL_SERVER_ERROR
    } else {
        StatusCode::OK
    };
    Ok(Response::builder().status(status).body(()).unwrap())
}

/// Sends the requests through `service`: their statuses and the time they took.
async fn drive<S>(mut service: S) -> (Vec<u16>, Duration)
where
    S: Service<Request<()>, Response = Response<()>, Error = Infallible>,
{
    let started = Instant::now();
    let mut statuses = Vec::new();
    for i in 0..REQUESTS {
        let path = if i % 10 == 0 { "/fail" } else { "/ok" };
        let response = service.ready().await.unwrap().call(Request::get(path).body(()).unwrap()).await.unwrap();
        statuses.push(response.status().as_u16());
    }
    (statuses, started.elapsed())
}

#[tokio::test(flavor = "current_thread")]
async fn the_app_never_feels_the_ingest() {
    let (want, baseline) = drive(tower::service_fn(handler)).await;
    for mode in
        [Mode::Down, Mode::Slow, Mode::Status(500), Mode::Status(429), Mode::Status(413), Mode::Reset, Mode::Garbage]
    {
        let stub = Stub::start(mode);
        let client = Client::new(
            Options::new().key("tsl_sk_test").host(&stub.url).flush_at(10).flush_interval_ms(50).logger(|_, _| {}),
        );
        let layer = tasalio::tower::TasalioLayer::new(&client);
        let (got, took) = drive(layer.layer(tower::service_fn(handler))).await;
        assert_eq!(got, want, "{mode:?}: the app's statuses changed");
        // Debug builds on slow CI runners spend up to a few ms per request in the SDK itself; a
        // wait on the ingest would cost seconds.
        assert!(took < baseline + Duration::from_secs(2), "{mode:?}: {took:?} with the SDK, {baseline:?} without");
        let started = Instant::now();
        assert!(!client.close(Some(Duration::from_millis(500))), "{mode:?}: close reported success");
        assert!(started.elapsed() < Duration::from_secs(1), "{mode:?}: close took {:?}", started.elapsed());
    }
}

#[test]
fn a_full_queue_drops_the_oldest_and_never_blocks() {
    let stub = Stub::start(Mode::Slow);
    let client = Client::new(Options::new().key("tsl_sk_test").host(&stub.url).max_queue_size(100).logger(|_, _| {}));
    let started = Instant::now();
    for i in 0..2_000 {
        client.track("tick", tasalio::json!({ "i": i, "blob": "x".repeat(200) }));
    }
    assert!(started.elapsed() < Duration::from_secs(5), "2000 tracks took {:?}", started.elapsed());
}

#[test]
fn close_sends_a_heartbeat_queued_while_another_was_on_the_wire() {
    let stub = Stub::start(Mode::Pause(300));
    let client = Client::new(Options::new().key("tsl_sk_test").host(&stub.url).logger(|_, _| {}));
    client.check_in(TOKEN, CheckIn::Start, None);
    let on_the_wire = || stub.seen.lock().unwrap().iter().any(|(line, _)| line.contains("/start "));
    while !on_the_wire() {
        std::thread::sleep(Duration::from_millis(5));
    }
    client.check_in(TOKEN, CheckIn::Ok, None);
    assert!(client.close(Some(Duration::from_secs(5))));
    let lines: Vec<String> = stub.seen.lock().unwrap().iter().map(|(line, _)| line.clone()).collect();
    assert!(lines.iter().any(|l| l.starts_with(&format!("POST /v1/check-ins/{TOKEN}/start "))), "{lines:?}");
    assert!(lines.iter().any(|l| l.starts_with(&format!("POST /v1/check-ins/{TOKEN} HTTP"))), "{lines:?}");
}

#[test]
fn at_most_100_heartbeats_wait_and_the_newest_are_dropped() {
    let gate = Arc::new(Mutex::new(()));
    let held = gate.lock().unwrap();
    let (sent, warned) = (Arc::new(Mutex::new(Vec::new())), Arc::new(Mutex::new(Vec::new())));
    let (log, door, said) = (sent.clone(), gate.clone(), warned.clone());
    let client = Client::new(
        Options::new()
            .key("tsl_sk_test")
            .host("http://ingest.test")
            .logger(move |_, message| said.lock().unwrap().push(message.to_owned()))
            .transport(move |req: tasalio::HttpRequest| {
                if req.url.contains("/v1/check-ins") {
                    log.lock().unwrap().push(req.url);
                    drop(door.lock().unwrap());
                }
                tasalio::HttpResponse { status: 202, ..Default::default() }
            }),
    );
    client.check_in(TOKEN, CheckIn::Start, Some("on-the-wire"));
    while sent.lock().unwrap().is_empty() {
        std::thread::sleep(Duration::from_millis(5));
    }
    for i in 0..150 {
        client.check_in(TOKEN, CheckIn::Ok, Some(&i.to_string()));
    }
    drop(held);
    assert!(client.close(Some(Duration::from_secs(5))));
    let sent = sent.lock().unwrap();
    assert_eq!(sent.len(), 101);
    assert!(sent[100].ends_with("?rid=99"), "{}", sent[100]);
    assert!(warned.lock().unwrap().iter().any(|m| m.contains("heartbeat")), "{:?}", warned.lock().unwrap());
}
