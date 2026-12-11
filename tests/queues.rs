//! The queue's bounds and the flush that is awaited: bytes are freed from spans first and errors
//! last, a request holds at most `max_batch_size` records and half that after no answer, and
//! `flush_async` leaves the runtime's thread free; the first send waits for config at most two seconds.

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

#[test]
fn an_outage_spends_no_attempts_and_an_otlp_retry_never_blocks_the_sender() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let seen = calls.clone();
    let client = Client::new(options().logger(|_, _| {}).transport(move |request: HttpRequest| {
        let (path, _) = read(&request);
        let mut calls = seen.lock().unwrap();
        calls.push(path.clone());
        let tries = calls.iter().filter(|p| **p == path).count();
        match path.as_str() {
            "/v1/batch" if tries <= 5 => HttpResponse::default(),
            "/v1/logs" if tries == 1 => {
                HttpResponse { status: 503, headers: vec![("Retry-After".into(), "30".into())], body: Vec::new() }
            }
            _ => ACCEPTED,
        }
    }));
    client.track("checkout", ());
    for _ in 0..5 {
        assert!(!client.flush(Some(Duration::from_secs(5))));
    }
    assert!(client.flush(Some(Duration::from_secs(5))), "the event outlived five requests with no answer");

    client.log(Level::Info, "paid", ());
    let started = Instant::now();
    assert!(!client.flush(Some(Duration::from_secs(5))));
    assert!(started.elapsed() < Duration::from_secs(1), "the sender slept on a retry: {:?}", started.elapsed());
    client.__advance(Duration::from_secs(5));
    client.flush(Some(Duration::from_secs(5)));
    assert_eq!(calls.lock().unwrap().iter().filter(|p| *p == "/v1/logs").count(), 1, "Retry-After was cut short");
    client.__advance(Duration::from_secs(30));
    assert!(client.flush(Some(Duration::from_secs(5))));
}

#[test]
fn an_event_never_pushes_out_an_error_and_a_record_without_room_is_not_queued() {
    let errors = Arc::new(AtomicUsize::new(0));
    let seen = errors.clone();
    let client = Client::new(options().max_queue_size(1).logger(|_, _| {}).transport(move |request: HttpRequest| {
        let (path, body) = read(&request);
        if path == "/v1/errors" {
            seen.fetch_add(body["errors"].as_array().map_or(0, Vec::len), Ordering::Relaxed);
        }
        ACCEPTED
    }));
    client.capture_message("the ledger is closed", Level::Error);
    client.track("checkout", ());
    client.flush(Some(Duration::from_secs(5)));
    assert_eq!(errors.load(Ordering::Relaxed), 1);

    let full = Client::new(options().max_queue_bytes(64).before_send(Some).logger(|_, _| {}).transport(|_| ACCEPTED));
    assert_eq!(full.capture_message(&"x".repeat(200), Level::Error), None);
}

#[test]
fn the_first_send_waits_two_seconds_for_config_and_a_late_config_still_applies() {
    let waits = Arc::new(Mutex::new(Vec::new()));
    let batches = Arc::new(AtomicUsize::new(0));
    let (seen, sent) = (waits.clone(), batches.clone());
    let client = Client::new(options().logger(|_, _| {}).transport(move |request: HttpRequest| {
        let (path, _) = read(&request);
        if path == "/v1/config" {
            let mut waits = seen.lock().unwrap();
            waits.push(request.timeout);
            if waits.len() == 1 {
                drop(waits);
                std::thread::sleep(request.timeout);
                return HttpResponse::default();
            }
            return HttpResponse {
                status: 200,
                headers: Vec::new(),
                body: br#"{"services":{"events":false}}"#.to_vec(),
            };
        }
        if path == "/v1/batch" {
            sent.fetch_add(1, Ordering::Relaxed);
        }
        ACCEPTED
    }));
    let started = Instant::now();
    client.track("checkout", ());
    assert!(client.flush(Some(Duration::from_secs(5))));
    assert!(started.elapsed() < Duration::from_secs(4), "{:?}", started.elapsed());
    assert_eq!(*waits.lock().unwrap(), [Duration::from_secs(2)]);
    assert_eq!(batches.load(Ordering::Relaxed), 1);

    client.__advance(Duration::from_secs(61));
    // The pass the clock wakes asks for the config after it answers its flushes.
    client.flush(Some(Duration::from_secs(5)));
    client.flush(Some(Duration::from_secs(5)));
    assert_eq!(waits.lock().unwrap().len(), 2);
    client.track("checkout", ());
    client.flush(Some(Duration::from_secs(5)));
    assert_eq!(batches.load(Ordering::Relaxed), 1, "the late config turned events off");
}
