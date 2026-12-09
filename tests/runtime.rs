//! Sends never wait on the app's runtime: flush works from inside a current-thread runtime, and
//! the transports can be made outside one.

mod common;

use common::{Mode, Stub};
use std::time::Duration;
use tasalio::{Client, Options};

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
