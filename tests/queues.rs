//! The queue's bounds and the flush that is awaited: bytes are freed from spans first and errors
//! last, a request holds at most `max_batch_size` records and half that after no answer, and
//! `flush_async` leaves the runtime's thread free.

use std::io::Read;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tasalio::{Client, HttpRequest, HttpResponse, Level, Options, Value, json};

/// A request's path and its body, gunzipped.
fn read(request: &HttpRequest) -> (String, Value) {
    let mut text = String::new();
    if flate2::read::GzDecoder::new(&request.body[..]).read_to_string(&mut text).is_err() {
        text = String::from_utf8_lossy(&request.body).into_owned();
    }
    let path = request.url.trim_start_matches("http://ingest.test").split('?').next().unwrap_or("").to_owned();
    (path, text.parse().unwrap_or(Value::Null))
}

fn options() -> Options {
    Options::new().key("tsl_sk_test").host("http://ingest.test").flush_at(1_000_000).flush_interval_ms(3_600_000)
}

const ACCEPTED: HttpResponse = HttpResponse { status: 202, headers: Vec::new(), body: Vec::new() };

#[test]
fn bytes_are_freed_from_spans_first_then_logs_and_never_from_an_error() {
    let sent = Arc::new(Mutex::new(Vec::new()));
    let gate = Arc::new(Mutex::new(()));
    let held = gate.lock().unwrap();
    let (seen, door) = (sent.clone(), gate.clone());
    let client =
        Client::new(options().max_queue_bytes(16 << 10).logger(|_, _| {}).transport(move |request: HttpRequest| {
            drop(door.lock().unwrap());
            seen.lock().unwrap().push(read(&request));
            ACCEPTED
        }));
    let blob = "x".repeat(200);
    client.capture_message("the ledger is closed", Level::Error);
    for i in 0..5 {
        client.track("checkout", json!({ "step": i, "note": blob }));
    }
    for i in 0..10 {
        client.start_span_with("query", json!({ "step": i, "note": blob }), || ());
    }
    for i in 0..60 {
        client.log(Level::Info, "paid", json!({ "order": i, "note": blob }));
    }
    drop(held);
    // The error's own bytes pushed out a log after the flush was asked, so its answer is false.
    client.flush(Some(Duration::from_secs(5)));
    let sent = sent.lock().unwrap();
    let count = |path: &str, pointer: &dyn Fn(&Value) -> usize| -> usize {
        sent.iter().filter(|(p, _)| p == path).map(|(_, body)| pointer(body)).sum()
    };
    let list = |key: &'static str| move |body: &Value| body[key].as_array().map_or(0, Vec::len);
    let otlp = |outer: &'static str, inner: &'static str, records: &'static str| {
        move |body: &Value| body[outer][0][inner][0][records].as_array().map_or(0, Vec::len)
    };
    assert_eq!(count("/v1/errors", &list("errors")), 1, "the error stays");
    assert_eq!(count("/v1/batch", &list("batch")), 5, "logs and spans never push out an event");
    assert_eq!(count("/v1/traces", &otlp("resourceSpans", "scopeSpans", "spans")), 0, "every span goes before a log");
    let logs = count("/v1/logs", &otlp("resourceLogs", "scopeLogs", "logRecords"));
    assert!((1..60).contains(&logs), "{logs} of 60 logs were sent");
    let discarded: Vec<Value> = sent
        .iter()
        .flat_map(|(_, body)| body["client_report"]["discarded"].as_array().cloned().unwrap_or_default())
        .collect();
    let dropped = |category: &str| {
        let of = discarded.iter().filter(|d| d["reason"] == "queue_overflow" && d["category"] == category);
        of.map(|d| d["quantity"].as_u64().unwrap()).sum::<u64>()
    };
    assert_eq!((dropped("span"), dropped("log")), (10, 60 - logs as u64), "{discarded:?}");
}

#[test]
fn a_request_holds_max_batch_size_records_and_half_after_no_answer() {
    let sizes = Arc::new(Mutex::new(Vec::new()));
    let seen = sizes.clone();
    let client = Client::new(options().max_batch_size(10).logger(|_, _| {}).transport(move |request: HttpRequest| {
        let (path, body) = read(&request);
        if path != "/v1/batch" {
            return ACCEPTED;
        }
        let mut sizes = seen.lock().unwrap();
        sizes.push(body["batch"].as_array().map_or(0, Vec::len));
        if sizes.len() == 1 { HttpResponse::default() } else { ACCEPTED }
    }));
    for i in 0..25 {
        client.track("checkout", json!({ "step": i }));
    }
    assert!(!client.flush(Some(Duration::from_secs(5))), "the first request got no answer");
    client.__advance(Duration::from_secs(120));
    assert!(client.flush(Some(Duration::from_secs(5))));
    let sizes = sizes.lock().unwrap();
    assert_eq!(sizes[..2], [10, 5], "{sizes:?}");
    assert_eq!(sizes[1..].iter().sum::<usize>(), 25, "{sizes:?}");
    assert_eq!(sizes[2], 10, "an accepted request brings the size back: {sizes:?}");
}

#[tokio::test(flavor = "current_thread")]
async fn flush_async_leaves_the_runtime_free() {
    let client = Client::new(options().transport(|_| {
        std::thread::sleep(Duration::from_millis(150));
        ACCEPTED
    }));
    assert!(client.flush_async(None).await, "nothing queued");
    client.track("checkout", ());
    let ticks = Arc::new(AtomicUsize::new(0));
    let counted = ticks.clone();
    let ticker = tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(10)).await;
            counted.fetch_add(1, Ordering::Relaxed);
        }
    });
    assert!(client.flush_async(Some(Duration::from_secs(5))).await);
    assert!(ticks.load(Ordering::Relaxed) >= 5, "the runtime stood still while the flush went on");
    client.track("checkout", ());
    let started = Instant::now();
    assert!(!client.flush_async(Some(Duration::from_millis(20))).await, "a flush past its timeout");
    assert!(started.elapsed() < Duration::from_millis(140), "the timeout was not kept: {:?}", started.elapsed());
    ticker.abort();
}
