//! `traces_sampler`: asked once per root span with its name and attributes; a parent's decision wins.

use axum::http::Request;
use std::sync::{Arc, Mutex};
use tasalio::{Client, HttpResponse, Options, Value, json};
use tower::ServiceExt;
use tracing_subscriber::prelude::*;

type Asked = Arc<Mutex<Vec<(String, Value)>>>;
type Sent = Arc<Mutex<Vec<Value>>>;

/// Ingest routes and the `skipped` span at 0, everything else at 1.
fn client() -> (Client, Asked, Sent) {
    let (asked, sent) = (Asked::default(), Sent::default());
    let (a, s) = (asked.clone(), sent.clone());
    let options = Options::new()
        .key("tsl_sk_test")
        .host("http://ingest.test")
        .transport(|_| HttpResponse { status: 202, ..Default::default() })
        .traces_sampler(move |ctx| {
            a.lock().unwrap().push((ctx.name.to_owned(), Value::Object(ctx.attributes.clone())));
            let route = ctx.attributes.get("http.route").and_then(|r| r.as_str()).unwrap_or("");
            if route.starts_with("/v1/") || ctx.name == "skipped" { 0.0 } else { 1.0 }
        })
        .before_send_span(move |span| {
            s.lock().unwrap().push(span.clone());
            Some(span)
        });
    (Client::new(options), asked, sent)
}

fn names(sent: &Sent) -> Vec<String> {
    sent.lock().unwrap().iter().map(|s| s["name"].as_str().unwrap().to_owned()).collect()
}

#[tokio::test]
async fn requests_are_sampled_by_route() {
    let (client, asked, sent) = client();
    let inner = client.clone();
    let handler = move || {
        let client = inner.clone();
        async move { client.start_span("query", || ()) }
    };
    let app = axum::Router::new()
        .route("/v1/batch", axum::routing::post(handler.clone()))
        .route("/api/graphql", axum::routing::post(handler))
        .layer(tasalio::tower::TasalioLayer::new(&client));
    for (path, traceparent) in
        [("/v1/batch", None), ("/api/graphql", None), ("/v1/batch", Some("01")), ("/api/graphql", Some("00"))]
    {
        let mut req = Request::post(path);
        if let Some(flags) = traceparent {
            req = req.header("traceparent", format!("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-{flags}"));
        }
        app.clone().oneshot(req.body(axum::body::Body::empty()).unwrap()).await.unwrap();
    }
    let attributes = |route: &str| json!({ "http.request.method": "POST", "http.route": route, "url.path": route });
    assert_eq!(
        *asked.lock().unwrap(),
        [
            ("POST /v1/batch".to_owned(), attributes("/v1/batch")),
            ("POST /api/graphql".to_owned(), attributes("/api/graphql"))
        ]
    );
    assert_eq!(names(&sent), ["query", "POST /api/graphql", "query", "POST /v1/batch"]);
}

#[test]
fn tracing_root_spans_are_sampled_by_name_and_fields() {
    let (client, asked, sent) = client();
    tracing::subscriber::with_default(tracing_subscriber::registry().with(tasalio::tracing::layer(&client)), || {
        tracing::info_span!("job", queue = "mail").in_scope(|| {
            tracing::info_span!("step").in_scope(|| ());
        });
        tracing::info_span!("skipped").in_scope(|| tracing::info_span!("step").in_scope(|| ()));
    });
    assert_eq!(
        *asked.lock().unwrap(),
        [("job".to_owned(), json!({ "queue": "mail" })), ("skipped".to_owned(), json!({}))]
    );
    assert_eq!(names(&sent), ["step", "job"]);
}

#[test]
fn start_span_inside_a_tracing_span_is_its_child() {
    let (client, asked, sent) = client();
    tracing::subscriber::with_default(tracing_subscriber::registry().with(tasalio::tracing::layer(&client)), || {
        tracing::info_span!("job").in_scope(|| client.start_span("work", || ()));
    });
    assert_eq!(*asked.lock().unwrap(), [("job".to_owned(), json!({}))]);
    let sent = sent.lock().unwrap();
    let [work, job] = &sent[..] else { panic!("{sent:?}") };
    assert_eq!((&work["name"], &job["name"]), (&json!("work"), &json!("job")));
    assert_eq!(work["traceId"], job["traceId"]);
    assert_eq!(work["parentSpanId"], job["spanId"]);
}
