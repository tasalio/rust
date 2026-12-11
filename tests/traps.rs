//! The framework traps of SPEC 13.1, for every adapter this crate has: the final status is the
//! one reported, a failure seen twice is sent once, a request body is never touched, and the
//! handler is wrapped once, so 2,000 requests run at one stack depth.

use axum::http::{Request, Response, StatusCode};
use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tasalio::{Client, HttpResponse, Options, Value, json};
use tower::{Service, ServiceBuilder, ServiceExt};
use tracing_subscriber::prelude::*;

#[derive(Clone, Default)]
struct Sent {
    spans: Arc<Mutex<Vec<Value>>>,
    errors: Arc<Mutex<Vec<Value>>>,
}

impl Sent {
    fn statuses(&self) -> Vec<Value> {
        let status = |span: &Value| {
            let attributes = span["attributes"].as_array().unwrap();
            attributes.iter().find(|a| a["key"] == "http.response.status_code").map(|a| a["value"]["intValue"].clone())
        };
        self.spans.lock().unwrap().iter().filter_map(status).collect()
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
        .transport(|_| HttpResponse { status: 202, ..Default::default() })
        .before_send_span(keep(&sent.spans))
        .before_send(keep(&sent.errors));
    (Client::new(options), sent)
}

/// How deep the stack is where this is called: the address of a local.
#[inline(never)]
fn depth() -> usize {
    let here = 0u8;
    std::hint::black_box(&raw const here) as usize
}

#[derive(Debug)]
struct Failed;

impl std::fmt::Display for Failed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the ledger is closed")
    }
}

impl std::error::Error for Failed {}

#[tokio::test(flavor = "current_thread")]
async fn tower_reports_the_final_status_and_never_touches_the_body() {
    let (client, sent) = client();
    let handler = |req: Request<Vec<u8>>| async move {
        assert_eq!(req.into_body(), b"{\"amount\":12}", "the handler got another body than the one sent");
        Ok::<_, Infallible>(Response::new(()))
    };
    let mut service = ServiceBuilder::new()
        .layer(tasalio::tower::TasalioLayer::new(&client))
        .map_response(|mut response: Response<()>| {
            *response.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
            response
        })
        .service_fn(handler);
    let request = Request::post("/pay").body(b"{\"amount\":12}".to_vec()).unwrap();
    let response = service.ready().await.unwrap().call(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(sent.statuses(), vec![json!("503")], "the status the handler set first was reported");
}

#[tokio::test(flavor = "current_thread")]
async fn tower_runs_2000_requests_at_one_stack_depth() {
    let (client, _) = client();
    let depths = Arc::new(Mutex::new(Vec::new()));
    let seen = depths.clone();
    let handler = move |_: Request<()>| {
        seen.lock().unwrap().push(depth());
        async { Ok::<_, Infallible>(Response::new(())) }
    };
    let mut service = ServiceBuilder::new().layer(tasalio::tower::TasalioLayer::new(&client)).service_fn(handler);
    for _ in 0..2_000 {
        service.ready().await.unwrap().call(Request::get("/ok").body(()).unwrap()).await.unwrap();
    }
    let depths = depths.lock().unwrap();
    assert_eq!(depths.len(), 2_000);
    assert!(depths.iter().all(|d| *d == depths[0]), "the stack grew from {:#x} to {:#x}", depths[0], depths[1_999]);
}

#[test]
fn a_failure_the_logger_and_the_handler_both_report_is_sent_once() {
    let (client, sent) = client();
    let subscriber = tracing_subscriber::registry().with(tasalio::tracing::layer(&client));
    tracing::subscriber::with_default(subscriber, || {
        let failure = Failed;
        tracing::error!(error = &failure as &dyn std::error::Error, "payment failed");
        client.capture_error(&failure);
    });
    assert!(client.flush(None));
    let errors = sent.errors.lock().unwrap();
    assert_eq!(errors.len(), 1, "{:?}", errors.iter().map(|e| e["exceptions"][0].to_string()).collect::<Vec<_>>());
}

#[test]
fn actix_reports_the_final_status_once_and_leaves_the_body() {
    use actix_web::{App, HttpResponse as Answer, test, web};
    let (client, sent) = client();
    let calls = Arc::new(AtomicUsize::new(0));
    let depths = Arc::new(Mutex::new(Vec::new()));
    let (counted, seen) = (calls.clone(), depths.clone());
    actix_web::rt::System::new().block_on(async {
        let app = App::new()
            .wrap(tasalio::actix::Tasalio::new(&client))
            .route(
                "/pay",
                web::post().to(move |body: web::Bytes| {
                    counted.fetch_add(1, Ordering::Relaxed);
                    assert_eq!(&body[..], b"{\"amount\":12}", "the handler got another body than the one sent");
                    async { Answer::Accepted().finish() }
                }),
            )
            .route(
                "/fail",
                web::get().to(|| async { Err::<Answer, _>(actix_web::error::ErrorInternalServerError(Failed)) }),
            )
            .route(
                "/ok",
                web::get().to(move || {
                    seen.lock().unwrap().push(depth());
                    async { Answer::Ok().finish() }
                }),
            );
        let app = test::init_service(app).await;
        let paid = test::TestRequest::post().uri("/pay").set_payload("{\"amount\":12}").to_request();
        assert_eq!(test::call_service(&app, paid).await.status().as_u16(), 202);
        let failed = test::TestRequest::get().uri("/fail").to_request();
        assert_eq!(test::call_service(&app, failed).await.status().as_u16(), 500);
        for _ in 0..2_000 {
            test::call_service(&app, test::TestRequest::get().uri("/ok").to_request()).await;
        }
    });
    assert!(client.flush(None));
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    let statuses = sent.statuses();
    assert_eq!(statuses[..2], [json!("202"), json!("500")]);
    assert_eq!(sent.errors.lock().unwrap().len(), 1, "the failed request is one error");
    let depths = depths.lock().unwrap();
    assert!(depths.iter().all(|d| *d == depths[0]), "the stack grew from {:#x} to {:#x}", depths[0], depths[1_999]);
}

#[tokio::test(flavor = "current_thread")]
async fn a_crawlers_request_makes_no_trace_and_keeps_its_errors() {
    let (client, sent) = client();
    let inner = client.clone();
    let handler = move |req: Request<()>| {
        let failure = format!("{} failed", req.uri().path());
        inner.start_span("query", || inner.capture_message(&failure, tasalio::Level::Error));
        async { Ok::<_, Infallible>(Response::new(())) }
    };
    let mut service = ServiceBuilder::new().layer(tasalio::tower::TasalioLayer::new(&client)).service_fn(handler);
    for (path, agent) in [("/health", "Mozilla/5.0 (compatible; tasalio-uptime/1.0)"), ("/home", "Firefox/140.0")] {
        let request = Request::get(path).header("user-agent", agent).body(()).unwrap();
        service.ready().await.unwrap().call(request).await.unwrap();
    }
    let names: Vec<Value> = sent.spans.lock().unwrap().iter().map(|span| span["name"].clone()).collect();
    assert_eq!(names, [json!("query"), json!("GET")], "only the browser's request is traced");
    assert_eq!(sent.errors.lock().unwrap().len(), 2, "a crawler's error is still captured");
}

#[tokio::test(flavor = "current_thread")]
async fn tower_reports_a_5xx_no_error_of_the_request_explains() {
    let (client, sent) = client();
    let handler = |req: Request<()>| async move {
        if req.uri().path() == "/explained" {
            tasalio::client().capture_error(&Failed);
        }
        let mut response = Response::new(());
        *response.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
        Ok::<_, Infallible>(response)
    };
    let mut service = ServiceBuilder::new().layer(tasalio::tower::TasalioLayer::new(&client)).service_fn(handler);
    for path in ["/plain", "/explained"] {
        service.ready().await.unwrap().call(Request::get(path).body(()).unwrap()).await.unwrap();
    }
    let errors = sent.errors.lock().unwrap();
    let values: Vec<&Value> = errors.iter().map(|e| &e["exceptions"][0]["value"]).collect();
    assert_eq!(values, [&json!("GET /plain answered 500"), &json!("the ledger is closed")]);
    assert_eq!(errors[0]["mechanism"], json!({ "type": "framework", "handled": false, "synthetic": true }));
}

#[tokio::test(flavor = "current_thread")]
async fn spans_under_a_trace_layer_outside_ours_join_the_requests_trace() {
    use tracing::Instrument;
    let (client, sent) = client();
    let _subscriber = tracing_subscriber::registry().with(tasalio::tracing::layer(&client)).set_default();
    let handler = |_: Request<()>| async {
        tracing::info_span!("query").in_scope(|| ());
        Ok::<_, Infallible>(Response::new(()))
    };
    let inner = ServiceBuilder::new().layer(tasalio::tower::TasalioLayer::new(&client)).service_fn(handler);
    // What tower-http's TraceLayer does: a span begun before the request's scope, around it.
    let mut service = tower::service_fn(move |req: Request<()>| {
        let span = tracing::info_span!("http");
        let call = span.in_scope(|| inner.clone().oneshot(req));
        call.instrument(span)
    });
    let traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let request = Request::get("/ok").header("traceparent", traceparent).body(()).unwrap();
    service.ready().await.unwrap().call(request).await.unwrap();
    let spans = sent.spans.lock().unwrap();
    let query = spans.iter().find(|s| s["name"] == "query").unwrap();
    let server = spans.iter().find(|s| s["name"] == "GET").unwrap();
    assert_eq!(query["traceId"], "4bf92f3577b34da6a3ce929d0e0e4736");
    assert_eq!(query["parentSpanId"], server["spanId"]);
}
