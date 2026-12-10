//! Sends never wait on the app's runtime: flush works from inside a current-thread runtime, and
//! the transports can be made outside one.

mod common;

use common::{Mode, Stub};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tasalio::{Client, Options, Value};

fn hyper_client() -> hyper_util::client::legacy::Client<
    hyper_util::client::legacy::connect::HttpConnector,
    http_body_util::Full<hyper::body::Bytes>,
> {
    hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
        .build(hyper_util::client::legacy::connect::HttpConnector::new())
}

fn sends(client: &Client, stub: &Stub) {
    client.track("signed_up", ());
    assert!(client.flush(Some(Duration::from_secs(5))), "flush from the runtime's own thread");
    assert!(stub.bodies().contains("signed_up"));
    let seen = stub.seen.lock().unwrap();
    assert!(seen.iter().all(|(line, _)| line.ends_with("HTTP/1.1 Bearer tsl_sk_test")), "{seen:?}");
}

#[tokio::test(flavor = "current_thread")]
async fn hyper_flushes_inside_a_current_thread_runtime() {
    let stub = Stub::start(Mode::Accept);
    let client = Client::new(
        Options::new().key("tsl_sk_test").host(&stub.url).transport(tasalio::hyper::transport(hyper_client())),
    );
    sends(&client, &stub);
    assert!(client.close(None));
}

#[tokio::test(flavor = "current_thread")]
async fn reqwest_flushes_inside_a_current_thread_runtime() {
    let stub = Stub::start(Mode::Accept);
    let client = Client::new(Options::new().key("tsl_sk_test").host(&stub.url));
    sends(&client, &stub);
}

#[tokio::test(flavor = "current_thread")]
async fn an_apps_reqwest_client_is_built_on_the_sdks_thread() {
    let stub = Stub::start(Mode::Accept);
    let client = Client::new(
        Options::new()
            .key("tsl_sk_test")
            .host(&stub.url)
            .reqwest_client(|| reqwest::blocking::Client::builder().user_agent("app/1").build()),
    );
    sends(&client, &stub);
}

#[test]
fn hyper_transport_outside_any_runtime() {
    let stub = Stub::start(Mode::Accept);
    let client = Client::new(
        Options::new().key("tsl_sk_test").host(&stub.url).transport(tasalio::hyper::transport(hyper_client())),
    );
    sends(&client, &stub);
}

#[test]
fn hyper_transport_outlives_the_runtime_it_was_made_in() {
    let stub = Stub::start(Mode::Accept);
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let transport = runtime.block_on(async { tasalio::hyper::transport(hyper_client()) });
    drop(runtime);
    let client = Client::new(Options::new().key("tsl_sk_test").host(&stub.url).transport(transport));
    sends(&client, &stub);
}

#[test]
fn reqwest_without_tls_says_so_and_stops() {
    let said = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let log = said.clone();
    let client = Client::new(
        Options::new()
            .key("tsl_sk_test")
            .host("https://127.0.0.1:9")
            .logger(move |level, message| log.lock().unwrap().push(format!("{level}: {message}"))),
    );
    client.track("signed_up", ());
    assert!(!client.flush(Some(Duration::from_secs(5))));
    let said = said.lock().unwrap().join("\n");
    assert!(said.contains("error: reqwest was built without TLS"), "{said}");
    assert!(!said.contains("gave up"), "{said}");
}

/// Every `fault` row of responses.json, played to both built-in transports: no answer within the
/// request's one deadline is a failure, and a kept-alive connection that ends before a response
/// byte costs one resend on a new connection, at once.
#[test]
fn the_socket_faults_of_the_responses_fixture() {
    const DEADLINE: Duration = Duration::from_millis(400);
    let fixture: Value = include_str!("../spec/fixtures/responses.json").parse().unwrap();
    let rows: Vec<&Value> = fixture["cases"].as_array().unwrap().iter().filter(|c| !c["fault"].is_null()).collect();
    assert!(rows.len() >= 7, "{} fault rows", rows.len());
    for row in rows {
        for transport in ["reqwest", "hyper"] {
            let fault = row["fault"].as_str().unwrap();
            let modes = match fault {
                "hang" => vec![Mode::Slow],
                "drip" => vec![Mode::Drip(100)],
                "headers-then-stall" => vec![Mode::Stall],
                "reset" => vec![Mode::Reset],
                "garbage" => vec![Mode::Garbage],
                "slow-accept" => vec![Mode::SlowAccept(5_000)],
                "close-idle-sockets" => vec![Mode::CloseIdle(50), Mode::CloseReused],
                other => panic!("no stub mode for the fault {other}"),
            };
            for mode in modes {
                let stub = Stub::start(mode);
                let options = Options::new()
                    .key("tsl_sk_test")
                    .host(&stub.url)
                    .request_timeout_ms(DEADLINE.as_millis() as u64)
                    .logger(|_, _| {});
                let client = Client::new(match transport {
                    "hyper" => options.transport(tasalio::hyper::transport(hyper_client())),
                    _ => options,
                });
                let what = format!("{fault} over {transport} ({mode:?})");
                let flush = || {
                    client.track("signed_up", ());
                    let started = Instant::now();
                    let accepted = client.flush(Some(Duration::from_secs(5)));
                    (accepted, started.elapsed())
                };
                if row["wait"] == 0 {
                    assert!(flush().0, "{what}: the first request");
                    std::thread::sleep(Duration::from_millis(150));
                    let (accepted, took) = flush();
                    assert!(accepted, "{what}: the request after the connection was closed");
                    assert!(took < DEADLINE, "{what}: resent at once, not after {took:?}");
                    let batches =
                        stub.seen.lock().unwrap().iter().filter(|(line, _)| line.contains("/v1/batch")).count();
                    // The config fetch is the first request on the first connection, so with
                    // `CloseReused` each batch is refused once and sent again.
                    let want = if matches!(mode, Mode::CloseReused) { 4 } else { 2 };
                    assert_eq!(batches, want, "{what}: one resend on a new connection");
                    assert!(stub.connections.load(Ordering::Relaxed) >= 2, "{what}: a new connection");
                } else {
                    let (accepted, took) = flush();
                    assert!(!accepted, "{what}: counted as accepted");
                    assert!(took < DEADLINE * 3, "{what}: one deadline for the whole request, took {took:?}");
                }
                client.close(Some(Duration::from_millis(100)));
            }
        }
    }
}
