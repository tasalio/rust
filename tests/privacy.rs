//! What leaves about a request: seven safe headers, the route or a reduced path, and outgoing
//! URLs without userinfo or tokens (SPEC section 19).

use axum::http::Request;
use std::sync::{Arc, Mutex};
use tasalio::{Client, HttpResponse, Options, Value, json};
use tower::ServiceExt;

type List = Arc<Mutex<Vec<Value>>>;

fn client(pii: bool) -> (Client, List, List) {
    let (errors, spans) = (List::default(), List::default());
    let keep = |list: &List| {
        let list = list.clone();
        move |record: Value| {
            list.lock().unwrap().push(record.clone());
            Some(record)
        }
    };
    let options = Options::new()
        .key("tsl_sk_test")
        .host("http://ingest.test")
        .send_default_pii(pii)
        .transport(|_| HttpResponse { status: 202, ..Default::default() })
        .before_send(keep(&errors))
        .before_send_span(keep(&spans));
    (Client::new(options), errors, spans)
}

/// The error a handler captured and the request's SERVER span.
async fn request(pii: bool, path: &str) -> (Value, Value) {
    let (client, errors, spans) = client(pii);
    let inner = client.clone();
    let handler = move || {
        let client = inner.clone();
        async move {
            client.capture_message("boom", tasalio::Level::Error);
        }
    };
    let app = axum::Router::new()
        .route("/users/{id}", axum::routing::get(handler.clone()))
        .fallback(handler)
        .layer(tasalio::tower::TasalioLayer::new(&client));
    let req = Request::get(path)
        .header("user-agent", "Mozilla/5.0")
        .header("referer", "https://app.example.com/invoices/48213?token=abc")
        .header("authorization", "Bearer eyJhbGciOi")
        .header("x-api-key", "k_live_1")
        .header("x-shopify-access-token", "shpat_1")
        .header("cf-connecting-ip", "203.0.113.7")
        .header("x-request-id", "req-1");
    app.oneshot(req.body(axum::body::Body::empty()).unwrap()).await.unwrap();
    assert!(client.flush(None));
    let error = errors.lock().unwrap().pop().unwrap();
    let span = spans.lock().unwrap().pop().unwrap();
    (error, span)
}

fn url_path(span: &Value) -> Value {
    let attributes = span["attributes"].as_array().unwrap();
    attributes.iter().find(|a| a["key"] == json!("url.path")).unwrap()["value"]["stringValue"].clone()
}

#[tokio::test]
async fn only_safe_headers_and_the_route_leave_by_default() {
    let (error, span) = request(false, "/users/48213?token=abc").await;
    assert_eq!(
        error["request"],
        json!({
            "method": "GET",
            "url": "/users/{id}",
            "headers": { "user-agent": "Mozilla/5.0", "referer": "https://app.example.com/invoices/*" },
        })
    );
    assert_eq!(url_path(&span), json!("/users/{id}"));
}

#[tokio::test]
async fn a_path_without_a_route_is_reduced() {
    let (error, span) = request(false, "/files/3f2504e0-4f89-11d3-9a0c-0305e82c3301/download").await;
    assert_eq!(error["request"]["url"], json!("/files/*/download"));
    assert_eq!(url_path(&span), json!("/files/*/download"));
}

#[tokio::test]
async fn send_default_pii_sends_the_rest_with_secrets_filtered() {
    let (error, _) = request(true, "/users/48213").await;
    assert_eq!(
        error["request"]["headers"],
        json!({
            "user-agent": "Mozilla/5.0",
            "referer": "https://app.example.com/invoices/*",
            "authorization": "[Filtered]",
            "x-api-key": "[Filtered]",
            "x-shopify-access-token": "[Filtered]",
            "cf-connecting-ip": "203.0.113.7",
            "x-request-id": "req-1",
        })
    );
}

#[test]
fn outgoing_urls_lose_userinfo_and_tokens() {
    let (client, _, spans) = client(false);
    let url = "https://bot:pw@api.telegram.org/bot123456:AAHdqTcvCH1vGWJxfSeofSAs0K5PALDsaw/sendMessage?chat_id=1";
    client.outgoing("POST", url).finish(Some(200));
    let span = spans.lock().unwrap().pop().unwrap();
    let full = span["attributes"].as_array().unwrap().iter().find(|a| a["key"] == json!("url.full")).cloned();
    assert_eq!(full.unwrap()["value"]["stringValue"], json!("https://api.telegram.org/*/sendMessage"));
}
