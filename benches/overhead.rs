//! What the SDK costs the app, against the budgets of SPEC section 27:
//! `cargo bench --bench overhead --all-features`. Plain std timing and a counting allocator, so
//! it needs no benchmark crate; the README quotes its output.
//!
//! `-- --json <file>` writes the measures, and `-- --base <file>` compares with a run of the base
//! branch. A counter (bytes and allocations per call, queue size, requests, connections) fails
//! past its budget or past the base plus 10%; a timing fails at twice the base.

use std::alloc::{GlobalAlloc, Layout, System};
use std::future::Future;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicIsize, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tasalio::{Client, HttpResponse, Level, Map, Options, Value, json};
use tower::{Layer, Service, ServiceExt};
use tracing_subscriber::layer::SubscriberExt;

struct Counting;
static HELD: AtomicIsize = AtomicIsize::new(0);
static BYTES: AtomicUsize = AtomicUsize::new(0);
static CALLS: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        HELD.fetch_add(layout.size() as isize, Ordering::Relaxed);
        BYTES.fetch_add(layout.size(), Ordering::Relaxed);
        CALLS.fetch_add(1, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        HELD.fetch_sub(layout.size() as isize, Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// One number of the run. A counter is the same on every run; a timing is not.
struct Measure {
    name: &'static str,
    value: f64,
    unit: &'static str,
    counter: bool,
    budget: Option<f64>,
}

#[derive(Default)]
struct Report(Vec<Measure>);

impl Report {
    fn timing(&mut self, name: &'static str, micros: f64, budget: Option<f64>) {
        self.0.push(Measure { name, value: micros, unit: "µs", counter: false, budget });
    }

    fn counter(&mut self, name: &'static str, value: f64, unit: &'static str, budget: Option<f64>) {
        self.0.push(Measure { name, value, unit, counter: true, budget });
    }

    /// Times `f` over `n` calls after a warm-up, and counts what one call allocates.
    fn per_call(&mut self, name: &'static str, n: u32, budget: Option<f64>, mut f: impl FnMut(u32)) -> (f64, f64) {
        for i in 0..n / 10 {
            f(i);
        }
        let (bytes, calls) = (BYTES.load(Ordering::Relaxed), CALLS.load(Ordering::Relaxed));
        let started = Instant::now();
        for i in 0..n {
            f(i);
        }
        let micros = started.elapsed().as_secs_f64() * 1e6 / f64::from(n);
        self.timing(name, micros, budget);
        let per = |total: usize| total as f64 / f64::from(n);
        (per(BYTES.load(Ordering::Relaxed) - bytes), per(CALLS.load(Ordering::Relaxed) - calls))
    }
}

fn client(attach_stacktrace: bool) -> Client {
    Client::new(
        Options::new()
            .key("tsl_sk_bench")
            .host("http://ingest.test")
            .flush_at(1_000_000)
            .flush_interval_ms(3_600_000)
            .max_logs_per_second(0)
            .attach_stacktrace(attach_stacktrace)
            .transport(|_| HttpResponse { status: 202, ..Default::default() }),
    )
}

fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    loop {
        if let std::task::Poll::Ready(out) = future.as_mut().poll(&mut cx) {
            return out;
        }
    }
}

/// An ingest on a local port that accepts everything: the requests it got and the connections opened.
fn ingest() -> (String, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (batches, connections) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (seen, opened) = (batches.clone(), connections.clone());
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            opened.fetch_add(1, Ordering::Relaxed);
            let seen = seen.clone();
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut out = &stream;
                loop {
                    let (mut line, mut length) = (String::new(), 0);
                    if reader.read_line(&mut line).unwrap_or(0) == 0 {
                        return;
                    }
                    loop {
                        let mut header = String::new();
                        if reader.read_line(&mut header).unwrap_or(0) == 0 {
                            return;
                        }
                        if header == "\r\n" {
                            break;
                        }
                        if let Some(value) = header.to_ascii_lowercase().strip_prefix("content-length:") {
                            length = value.trim().parse().unwrap_or(0);
                        }
                    }
                    if reader.read_exact(&mut vec![0; length]).is_err() {
                        return;
                    }
                    let status = if line.starts_with("POST /v1/batch") {
                        seen.fetch_add(1, Ordering::Relaxed);
                        202
                    } else {
                        404
                    };
                    let answer = format!(
                        "HTTP/1.1 {status} X\r\ncontent-length: 2\r\ncontent-type: application/json\r\n\r\n{{}}"
                    );
                    if out.write_all(answer.as_bytes()).is_err() {
                        return;
                    }
                }
            });
        }
    });
    (url, batches, connections)
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    sorted[((sorted.len() - 1) as f64 * p) as usize]
}

fn measure() -> Report {
    let mut report = Report::default();
    let c = client(false);
    let (bytes, allocations) = report.per_call("track", 20_000, Some(10.0), |i| {
        c.track("checkout", json!({ "plan": "pro", "step": i }));
    });
    report.counter("track, allocated", bytes, "B", Some(4096.0));
    report.counter("track, allocations", allocations, "", None);
    report.per_call("log", 20_000, None, |i| c.log(Level::Info, "paid", json!({ "order": i })));
    report.per_call("capture_message, first of its kind", 2_000, Some(100.0), |i| {
        c.capture_message(&format!("boom {i}"), Level::Error);
    });
    report.per_call("capture_message, deduplicated", 20_000, Some(5.0), |_| {
        c.capture_message("boom again", Level::Error);
    });
    let stacks = client(true);
    report.per_call("capture_message, attach_stacktrace", 2_000, None, |i| {
        stacks.capture_message(&format!("boom {i}"), Level::Error);
    });
    let subscriber = tracing_subscriber::registry().with(tasalio::tracing::layer(&c));
    tracing::subscriber::with_default(subscriber, || {
        report.per_call("tracing info! inside a span", 20_000, None, |i| {
            tracing::info_span!("job", i).in_scope(|| tracing::info!(i, "step"));
        });
    });
    report.per_call("poll a future, bare", 100_000, None, |_| block_on(async {}));
    report.per_call("poll a future in its own scope", 100_000, None, |_| block_on(c.enter_scope_async(async {})));

    let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let handler = tower::service_fn(|_: axum::http::Request<()>| async {
        Ok::<_, std::convert::Infallible>(axum::http::Response::new(()))
    });
    let request = || axum::http::Request::get("/users/7").body(()).unwrap();
    let mut bare = handler;
    let mut layered = tasalio::tower::TasalioLayer::new(&c).layer(handler);
    let timed = |service: &mut dyn FnMut()| {
        for _ in 0..2_000 {
            service();
        }
        let (bytes, calls) = (BYTES.load(Ordering::Relaxed), CALLS.load(Ordering::Relaxed));
        let mut samples = Vec::with_capacity(20_000);
        let reserved = (BYTES.load(Ordering::Relaxed) - bytes, CALLS.load(Ordering::Relaxed) - calls);
        for _ in 0..20_000 {
            let started = Instant::now();
            service();
            samples.push(started.elapsed().as_secs_f64() * 1e6);
        }
        let per = |total: usize, own: usize| (total - own) as f64 / 20_000.0;
        let allocated = per(BYTES.load(Ordering::Relaxed) - bytes, reserved.0);
        let allocations = per(CALLS.load(Ordering::Relaxed) - calls, reserved.1);
        samples.sort_by(f64::total_cmp);
        (samples, allocated, allocations)
    };
    let (plain, plain_bytes, plain_allocations) = timed(&mut || {
        runtime.block_on(async { bare.ready().await.unwrap().call(request()).await.unwrap() });
    });
    let (wrapped, wrapped_bytes, wrapped_allocations) = timed(&mut || {
        runtime.block_on(async { layered.ready().await.unwrap().call(request()).await.unwrap() });
    });
    let base = percentile(&plain, 0.5);
    report.timing("request through TasalioLayer, added p50", percentile(&wrapped, 0.5) - base, Some(20.0));
    report.timing("request through TasalioLayer, added p99", percentile(&wrapped, 0.99) - base, Some(100.0));
    report.counter("request through TasalioLayer, allocated", wrapped_bytes - plain_bytes, "B", Some(8192.0));
    report.counter("request through TasalioLayer, allocations", wrapped_allocations - plain_allocations, "", None);

    let full = client(false);
    full.track("warm", ());
    assert!(full.flush(Some(Duration::from_secs(30))));
    // Four strings of 200 bytes: a property is cut at 255, and the record is 1 KiB on the wire.
    let blob = "x".repeat(200);
    let before = HELD.load(Ordering::Relaxed);
    for i in 0..1000 {
        full.track("checkout", json!({ "step": i, "a": blob, "b": blob, "c": blob, "d": blob }));
    }
    let held = HELD.load(Ordering::Relaxed) - before;
    report.counter("queue at 1,000 records of 1 KiB", held as f64 / 1024.0, "KiB", Some(2048.0));
    let started = Instant::now();
    assert!(full.flush(Some(Duration::from_secs(30))));
    report.timing("send path per 1 KiB record (sender thread)", started.elapsed().as_secs_f64() * 1e6 / 1000.0, None);
    for i in 0..1000 {
        full.track("checkout", json!({ "plan": "pro", "step": i, "path": "/checkout/payment" }));
    }
    let started = Instant::now();
    assert!(full.flush(Some(Duration::from_secs(30))));
    report.timing("send path per record (sender thread)", started.elapsed().as_secs_f64() * 1e6 / 1000.0, Some(5.0));

    let (url, batches, connections) = ingest();
    let wired =
        Client::new(Options::new().key("tsl_sk_bench").host(url).flush_at(1_000_000).flush_interval_ms(3_600_000));
    for round in 0..10 {
        for i in 0..100 {
            wired.track("checkout", json!({ "plan": "pro", "step": round * 100 + i }));
        }
        assert!(wired.flush(Some(Duration::from_secs(30))));
    }
    report.counter("requests for 1,000 events in 10 flushes", batches.load(Ordering::Relaxed) as f64, "", Some(10.0));
    report.counter("connections opened for them", connections.load(Ordering::Relaxed) as f64, "", Some(1.0));
    report
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let path = |flag: &str| args.iter().position(|a| a == flag).and_then(|i| args.get(i + 1));
    let base: Option<Value> = path("--base").map(|p| std::fs::read_to_string(p).unwrap().parse().unwrap());
    let report = measure();
    let (mut out, mut failures) = (Map::new(), Vec::new());
    for m in &report.0 {
        let was = base.as_ref().and_then(|b| b[m.name].as_f64());
        let budget = m.budget.map(|b| format!("  budget {b}")).unwrap_or_default();
        let before = was.map(|w| format!("  base {w:.2}")).unwrap_or_default();
        println!("{:<46} {:>9.2} {:<3}{budget}{before}", m.name, m.value, m.unit);
        out.insert(m.name.to_owned(), json!(m.value));
        if m.counter {
            if m.budget.is_some_and(|b| m.value > b) {
                failures.push(format!(
                    "{}: {:.2} {} is past its budget of {}",
                    m.name,
                    m.value,
                    m.unit,
                    m.budget.unwrap()
                ));
            }
            if was.is_some_and(|w| m.value > w * 1.1 + 0.5) {
                failures.push(format!(
                    "{}: {:.2} {} is more than 10% over the base's {:.2}",
                    m.name,
                    m.value,
                    m.unit,
                    was.unwrap()
                ));
            }
        } else if was.is_some_and(|w| m.value > w.max(0.05) * 2.0) {
            failures.push(format!("{}: {:.2} µs is more than twice the base's {:.2}", m.name, m.value, was.unwrap()));
        }
    }
    if let Some(file) = path("--json") {
        std::fs::write(file, Value::Object(out).to_string()).unwrap();
    }
    if !failures.is_empty() {
        eprintln!("\n{}", failures.join("\n"));
        std::process::exit(1);
    }
}
