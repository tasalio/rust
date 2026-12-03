//! What the SDK costs the app: `cargo bench --bench overhead --all-features`. Plain std timing,
//! so it needs no benchmark crate; the README quotes its output.

use std::alloc::{GlobalAlloc, Layout, System};
use std::future::Future;
use std::sync::atomic::{AtomicIsize, Ordering};
use std::time::{Duration, Instant};
use tasalio::{Client, HttpResponse, Level, Options};
use tower::{Layer, Service, ServiceExt};
use tracing_subscriber::layer::SubscriberExt;

struct Counting;
static HELD: AtomicIsize = AtomicIsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        HELD.fetch_add(layout.size() as isize, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        HELD.fetch_sub(layout.size() as isize, Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn client(attach_stacktrace: bool) -> Client {
    Client::new(
        Options::new()
            .key("tsl_sk_bench")
            .host("http://ingest.test")
            .flush_at(1_000_000)
            .flush_interval_ms(3_600_000)
            .max_queue_size(1000)
            .attach_stacktrace(attach_stacktrace)
            .transport(|_| HttpResponse { status: 202, ..Default::default() }),
    )
}

fn per_call(name: &str, n: u32, mut f: impl FnMut(u32)) {
    for i in 0..n / 10 {
        f(i);
    }
    let started = Instant::now();
    for i in 0..n {
        f(i);
    }
    println!("{name:<44} {:>8.2} µs", started.elapsed().as_secs_f64() * 1e6 / f64::from(n));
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

fn main() {
    let c = client(false);
    per_call("track", 20_000, |i| c.track("checkout", tasalio::json!({ "plan": "pro", "step": i })));
    per_call("log", 20_000, |i| c.log(Level::Info, "paid", tasalio::json!({ "order": i })));
    per_call("capture_message, no stack (default)", 2_000, |i| {
        c.capture_message(&format!("boom {i}"), Level::Error);
    });
    let stacks = client(true);
    per_call("capture_message, attach_stacktrace", 2_000, |i| {
        stacks.capture_message(&format!("boom {i}"), Level::Error);
    });
    let subscriber = tracing_subscriber::registry().with(tasalio::tracing::layer(&c));
    tracing::subscriber::with_default(subscriber, || {
        per_call("tracing info! inside a span", 20_000, |i| {
            tracing::info_span!("job", i).in_scope(|| tracing::info!(i, "step"));
        });
    });
    per_call("poll a future, bare", 100_000, |_| block_on(async {}));
    per_call("poll a future in its own scope", 100_000, |_| block_on(c.enter_scope_async(async {})));

    let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let handler = tower::service_fn(|_: axum::http::Request<()>| async {
        Ok::<_, std::convert::Infallible>(axum::http::Response::new(()))
    });
    let request = || axum::http::Request::get("/users/7").body(()).unwrap();
    let mut bare = handler;
    let mut layered = tasalio::tower::TasalioLayer::new(&c).layer(handler);
    per_call("request, bare tower service", 20_000, |_| {
        runtime.block_on(async { bare.ready().await.unwrap().call(request()).await.unwrap() });
    });
    per_call("request through TasalioLayer", 20_000, |_| {
        runtime.block_on(async { layered.ready().await.unwrap().call(request()).await.unwrap() });
    });

    let full = client(false);
    let before = HELD.load(Ordering::Relaxed);
    for i in 0..1000 {
        full.track("checkout", tasalio::json!({ "plan": "pro", "step": i, "path": "/checkout/payment" }));
        full.log(Level::Info, "paid", tasalio::json!({ "order": i, "path": "/checkout/payment" }));
    }
    full.start_span("warm", || ());
    let held = HELD.load(Ordering::Relaxed) - before;
    println!("{:<44} {:>8.0} KiB", "queue at its cap (1000 events + 1000 logs)", held as f64 / 1024.0);
    let started = Instant::now();
    assert!(full.flush(Some(Duration::from_secs(30))));
    let per_record = started.elapsed().as_secs_f64() * 1e6 / 2000.0;
    println!("{:<44} {:>8.2} µs", "send path per record (sender thread)", per_record);
}
