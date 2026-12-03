//! Sends through the hyper client your app already has, with its connector and so its TLS.
//! Requests run on your Tokio runtime, driven from the SDK's sender thread.
//!
//! ```no_run
//! # #[tokio::main] async fn main() {
//! // your connector, e.g. hyper-rustls's HttpsConnector for https
//! let connector = hyper_util::client::legacy::connect::HttpConnector::new();
//! let http = hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new()).build(connector);
//! let _tasalio = tasalio::init(tasalio::Options {
//!     transport: Some(tasalio::hyper::transport(http)),
//!     ..Default::default()
//! });
//! # }
//! ```

use crate::{HttpRequest, HttpResponse, Transport};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Bytes;
use hyper_util::client::legacy::{Client, connect::Connect};
use std::sync::Arc;

/// A transport over `client`. Call it inside the Tokio runtime the requests should run on; it
/// panics outside one.
pub fn transport<C: Connect + Clone + Send + Sync + 'static>(client: Client<C, Full<Bytes>>) -> Transport {
    let runtime = tokio::runtime::Handle::current();
    Arc::new(move |req: HttpRequest| {
        let mut builder = hyper::Request::builder().method(req.method).uri(&req.url);
        for (k, v) in &req.headers {
            builder = builder.header(*k, v);
        }
        let Ok(request) = builder.body(Full::new(Bytes::from(req.body))) else { return HttpResponse::default() };
        let call = async {
            let resp = client.request(request).await.ok()?;
            let status = resp.status().as_u16();
            let headers = resp
                .headers()
                .iter()
                .filter_map(|(k, v)| Some((k.as_str().to_owned(), v.to_str().ok()?.to_owned())))
                .collect();
            let body = Limited::new(resp.into_body(), 1 << 20).collect().await.ok()?.to_bytes().to_vec();
            Some(HttpResponse { status, headers, body })
        };
        runtime.block_on(async { tokio::time::timeout(req.timeout, call).await.ok().flatten().unwrap_or_default() })
    })
}
