//! Trace ids for log lines, the `tracing` layer's switches and `otel.*` fields, span attributes and
//! a trace carried into a job.

use std::io::Read;
use std::sync::{Arc, Mutex};
use tasalio::{Client, HttpResponse, Options, Value, json};
use tracing_subscriber::{filter::LevelFilter, prelude::*};

#[derive(Clone, Default)]
struct Sent {
    spans: Arc<Mutex<Vec<Value>>>,
    logs: Arc<Mutex<Vec<Value>>>,
    errors: Arc<Mutex<Vec<Value>>>,
    /// Spans as they left: redaction runs after the hooks the other lists are filled by.
    wire: Arc<Mutex<Vec<Value>>>,
}

impl Sent {
    fn spans(&self) -> Vec<Value> {
        self.spans.lock().unwrap().clone()
    }

    fn sent_span(&self, client: &Client, name: &str) -> Value {
        assert!(client.flush(None));
        let wire = self.wire.lock().unwrap();
        wire.iter().find(|s| s["name"] == json!(name)).cloned().unwrap_or_else(|| panic!("no span {name} was sent"))
    }

    fn span(&self, name: &str) -> Value {
        self.spans().into_iter().find(|s| s["name"] == json!(name)).unwrap_or_else(|| panic!("no span {name}"))
    }
}

fn client() -> (Client, Sent) {
    let sent = Sent::default();
    let keep = |list: &Arc<Mutex<Vec<Value>>>| {
        let list = list.clone();
        move |record: Value| {
            list.lock().unwrap().push(record.clone());
            Some(record)
        }
    };
    let options = Options::new()
        .key("tsl_sk_test")
        .host("http://ingest.test")
        .transport({
            let wire = sent.wire.clone();
            move |request| {
                let mut body = String::new();
                let _ = flate2::read::GzDecoder::new(&request.body[..]).read_to_string(&mut body);
                let body: Value = body.parse().unwrap_or_default();
                for resource in body["resourceSpans"].as_array().into_iter().flatten() {
                    for scope in resource["scopeSpans"].as_array().into_iter().flatten() {
                        wire.lock().unwrap().extend(scope["spans"].as_array().cloned().unwrap_or_default());
                    }
                }
                HttpResponse { status: 202, ..Default::default() }
            }
        })
        .before_send_span(keep(&sent.spans))
        .before_send_log(keep(&sent.logs))
        .before_send(keep(&sent.errors));
    (Client::new(options), sent)
}

fn attribute(span: &Value, key: &str) -> Option<Value> {
    span["attributes"].as_array().unwrap().iter().find(|a| a["key"] == json!(key)).map(|a| a["value"].clone())
}

fn ids(span: &Value) -> (Option<String>, Option<String>) {
    (span["traceId"].as_str().map(Into::into), span["spanId"].as_str().map(Into::into))
}

#[test]
fn trace_ids_name_the_active_span() {
    let (client, sent) = client();
    assert_eq!(client.trace_ids(), (None, None));
    let subscriber = tracing_subscriber::registry().with(tasalio::tracing::layer(&client));
    let inside = tracing::subscriber::with_default(subscriber, || {
        tracing::info_span!("request").in_scope(|| client.trace_ids())
    });
    assert_eq!(inside, ids(&sent.span("request")));
}

#[test]
fn the_layer_can_leave_logs_and_breadcrumbs_to_others() {
    let (client, sent) = client();
    let layer = tasalio::tracing::layer(&client).logs(false).breadcrumbs(false);
    tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
        tracing::info_span!("request").in_scope(|| {
            tracing::info!("hello");
            tracing::error!(error = &std::io::Error::other("disk full") as &dyn std::error::Error, "upload failed");
        });
    });
    assert!(client.flush(None));
    assert!(sent.logs.lock().unwrap().is_empty());
    let errors = sent.errors.lock().unwrap();
    let [error] = &errors[..] else { panic!("{errors:?}") };
    assert_eq!(error["breadcrumbs"], json!([]));
    assert_eq!(sent.span("request")["status"]["code"], json!(2));
}

#[test]
fn otel_fields_set_name_kind_and_status() {
    let (client, sent) = client();
    tracing::subscriber::with_default(tracing_subscriber::registry().with(tasalio::tracing::layer(&client)), || {
        let request = tracing::info_span!(
            "request",
            otel.name = "GET /users/{id}",
            otel.kind = "Server",
            otel.status_code = tracing::field::Empty
        );
        request.in_scope(|| ());
        request.record("otel.status_code", "ERROR");
        drop(request);
        let job = tracing::info_span!(
            "job",
            otel.name = tracing::field::Empty,
            otel.kind = "consumer",
            otel.status_code = "ok"
        );
        job.record("otel.name", "send_receipt");
        job.in_scope(|| tracing::error!("retrying"));
    });
    let request = sent.span("GET /users/{id}");
    assert_eq!((&request["kind"], &request["status"]["code"]), (&json!(2), &json!(2)));
    let job = sent.span("send_receipt");
    assert_eq!((&job["kind"], &job["status"]["code"]), (&json!(5), &json!(1)));
    assert!(sent.spans().iter().all(|s| !s["attributes"].to_string().contains("otel.")));
}

#[test]
fn spans_below_info_follow_the_subscribers_filter() {
    let (client, sent) = client();
    let run = |filter: LevelFilter| {
        let layer = tasalio::tracing::layer(&client).with_filter(filter);
        tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
            tracing::info_span!("request").in_scope(|| tracing::debug_span!("query").in_scope(|| ()));
        });
    };
    run(LevelFilter::DEBUG);
    let query = sent.span("query");
    assert_eq!(query["parentSpanId"], sent.span("request")["spanId"]);
    sent.spans.lock().unwrap().clear();
    run(LevelFilter::INFO);
    assert_eq!(sent.spans().len(), 1);
}

#[tokio::test]
async fn start_span_takes_attributes() {
    let (client, sent) = client();
    client.start_span_with("work", json!({ "queue": "mail", "password": "hunter2" }), || ());
    client.start_span_async_with("async work", json!({ "attempt": 2 }), async {}).await;
    let work = sent.sent_span(&client, "work");
    assert_eq!(attribute(&work, "queue"), Some(json!({ "stringValue": "mail" })));
    assert_eq!(attribute(&work, "password"), Some(json!({ "stringValue": "[Filtered]" })));
    assert_eq!(attribute(&sent.span("async work"), "attempt"), Some(json!({ "intValue": "2" })));
}

#[tokio::test]
async fn a_job_continues_the_trace_it_was_handed() {
    let (client, sent) = client();
    assert_eq!(client.traceparent(), None);
    let traceparent = client.start_span("request", || client.traceparent()).unwrap();
    client.continue_trace(&traceparent, || client.start_span("job", || ()));
    let inner = client.clone();
    client.continue_trace_async(&traceparent, async move { inner.start_span_async("async job", async {}).await }).await;
    client.continue_trace("not a traceparent", || client.start_span("fresh", || ()));
    let request = sent.span("request");
    assert_eq!(
        traceparent,
        format!("00-{}-{}-01", request["traceId"].as_str().unwrap(), request["spanId"].as_str().unwrap())
    );
    for job in [sent.span("job"), sent.span("async job")] {
        assert_eq!((&job["traceId"], &job["parentSpanId"]), (&request["traceId"], &request["spanId"]));
    }
    assert_ne!(sent.span("fresh")["traceId"], request["traceId"]);
}

#[test]
fn a_span_keeps_its_own_identity_and_filters_the_rest() {
    let (client, sent) = client();
    let subscriber = tracing_subscriber::registry().with(tasalio::tracing::layer(&client));
    tracing::subscriber::with_default(subscriber, || {
        let span =
            tracing::info_span!("job", user.id = "u1", session.id = "s1", device.id = "d1", session.token = "t1");
        span.in_scope(|| ());
    });
    client.with_scope(|| {
        client.set_user(Some("scoped"));
        client.start_span_with("step", json!({ "session.id": "s2", "user.id": "own", "api_key": "k" }), || ())
    });
    let (job, step) = (sent.sent_span(&client, "job"), sent.sent_span(&client, "step"));
    let values = |span: &Value, key: &str| -> Vec<Value> {
        span["attributes"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|a| a["key"] == json!(key))
            .map(|a| a["value"].clone())
            .collect()
    };
    for (key, want) in [("user.id", "u1"), ("session.id", "s1"), ("device.id", "d1"), ("session.token", "[Filtered]")] {
        assert_eq!(values(&job, key), vec![json!({ "stringValue": want })], "{key}");
    }
    assert_eq!(values(&step, "session.id"), vec![json!({ "stringValue": "s2" })]);
    assert_eq!(values(&step, "user.id"), vec![json!({ "stringValue": "own" })]);
    assert_eq!(attribute(&step, "api_key"), Some(json!({ "stringValue": "[Filtered]" })));
}

#[test]
fn span_urls_lose_token_segments_and_queries() {
    let (client, sent) = client();
    let url = "https://x.test/reset/abcdef0123456789abcdef?token=secret123&card=4111111111111111";
    tracing::subscriber::with_default(tracing_subscriber::registry().with(tasalio::tracing::layer(&client)), || {
        tracing::info_span!("fetch", url.full = url, http.url = url, http.target = "/reset/abcdef0123456789abcdef?a=1")
            .in_scope(|| ());
    });
    client.start_span_with(
        "GET",
        json!({ "url.full": url, "url.path": "/reset/abcdef0123456789abcdef", "url.query": "token=secret123&card=4111111111111111" }),
        || (),
    );
    let (fetch, get) = (sent.sent_span(&client, "fetch"), sent.sent_span(&client, "GET"));
    for (span, key, want) in [
        (&fetch, "url.full", "https://x.test/reset/*"),
        (&fetch, "http.url", "https://x.test/reset/*"),
        (&fetch, "http.target", "/reset/*"),
        (&get, "url.full", "https://x.test/reset/*"),
        (&get, "url.path", "/reset/*"),
        (&get, "url.query", "token=[Filtered]&card=[Filtered]"),
    ] {
        assert_eq!(attribute(span, key), Some(json!({ "stringValue": want })), "{key}");
    }
}

#[test]
fn only_the_sdks_own_target_is_left_out_and_an_inert_client_formats_nothing() {
    let (client, sent) = client();
    tracing::subscriber::with_default(tracing_subscriber::registry().with(tasalio::tracing::layer(&client)), || {
        tracing::info!(target: "tasalio_shop", "an app crate");
        tracing::info!(target: "tasalio", "the SDK's own line");
    });
    assert!(client.flush(None));
    let bodies: Vec<Value> = sent.logs.lock().unwrap().iter().map(|l| l["body"]["stringValue"].clone()).collect();
    assert_eq!(bodies, [json!("an app crate")]);

    struct Counted(Arc<Mutex<u32>>);
    impl std::fmt::Debug for Counted {
        fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            *self.0.lock().unwrap() += 1;
            Ok(())
        }
    }
    let formatted = Arc::new(Mutex::new(0));
    let inert = Client::new(Options::new().enabled(false));
    tracing::subscriber::with_default(tracing_subscriber::registry().with(tasalio::tracing::layer(&inert)), || {
        tracing::error!(field = ?Counted(formatted.clone()), "boom");
    });
    assert_eq!(*formatted.lock().unwrap(), 0);
}
