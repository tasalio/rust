//! The panic hook: reports and flushes before the process can die, never deadlocks, and leaves
//! the SDK's own threads alone. One test, since the hook and the global client are process-wide.

mod common;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tasalio::{HttpRequest, HttpResponse, Options, Value};

struct PanicsWhenShown;

impl fmt::Display for PanicsWhenShown {
    fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
        panic!("display boom")
    }
}

fn worker_boom() {
    panic!("worker boom")
}

#[test]
fn panic_hook() {
    let errors: Arc<Mutex<Vec<Value>>> = Arc::default();
    let hook_threads: Arc<Mutex<Vec<String>>> = Arc::default();
    let (sent, threads) = (errors.clone(), hook_threads.clone());
    let _tasalio = tasalio::init(
        Options::new()
            .key("tsl_sk_test")
            .host("http://ingest.test")
            .flush_interval_ms(60_000)
            .shutdown_timeout_ms(3_000)
            .before_send_log(|_| panic!("hook boom"))
            .before_send(move |error| {
                threads.lock().unwrap().push(std::thread::current().name().unwrap_or("").to_owned());
                Some(error)
            })
            .transport(move |req: HttpRequest| {
                let body = common::text(&req.body);
                if body.contains("transport_boom") {
                    panic!("transport boom");
                }
                if body.contains("slow_event") {
                    std::thread::sleep(Duration::from_secs(2));
                }
                if req.url.ends_with("/v1/errors") {
                    let body: Value = body.parse().unwrap();
                    sent.lock().unwrap().extend(body["errors"].as_array().unwrap().iter().cloned());
                }
                HttpResponse { status: 202, ..Default::default() }
            }),
    );
    let values = || -> Vec<String> {
        errors.lock().unwrap().iter().map(|e| e["exceptions"][0]["value"].as_str().unwrap().to_owned()).collect()
    };

    let _ = std::thread::spawn(worker_boom).join();
    assert_eq!(values(), ["worker boom"], "the hook flushes before it returns");
    let error = errors.lock().unwrap()[0].clone();
    assert_eq!((error["level"].as_str(), error["mechanism"]["handled"].as_bool()), (Some("fatal"), Some(false)));
    let stack = error["exceptions"][0]["stack"].as_array().unwrap().clone();
    assert!(
        stack.iter().any(|f| f["in_app"] == true && f["file"].as_str().is_some_and(|f| f.ends_with("panic.rs"))),
        "{stack:?}"
    );
    assert_eq!(*hook_threads.lock().unwrap(), ["tasalio-sender"], "before_send runs on the sender thread");

    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = std::thread::spawn(|| tasalio::client().set_tag("bad", PanicsWhenShown)).join();
        tx.send(()).unwrap();
    });
    rx.recv_timeout(Duration::from_secs(10)).expect("a panic inside set_tag's Display deadlocked");
    assert_eq!(values(), ["worker boom", "display boom"]);

    tasalio::client().track("transport_boom", ());
    tasalio::client().flush(Some(Duration::from_secs(2)));
    assert_eq!(values(), ["worker boom", "display boom"], "the sender's own panic is not the app's");

    tasalio::client().log(tasalio::Level::Error, "logged", ());
    tasalio::client().flush(Some(Duration::from_secs(2)));
    assert_eq!(values(), ["worker boom", "display boom"], "a hook's panic is not the app's");

    tasalio::client().track("slow_event", ());
    let started = std::time::Instant::now();
    let _ = std::thread::spawn(worker_boom).join();
    assert!(started.elapsed() < Duration::from_secs(1), "a repeat that is not sent flushed: {:?}", started.elapsed());
}
