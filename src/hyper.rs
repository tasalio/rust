//! Sends through the hyper client your app already has, with its connector and so its TLS.
//! Requests run on a small Tokio runtime of the SDK's own, on its own thread, so they never
//! wait on your runtime, and work the same before, inside and after it.
//!
//! ```no_run
//! // your connector, e.g. hyper-rustls's HttpsConnector for https
//! let connector = hyper_util::client::legacy::connect::HttpConnector::new();
//! let http = hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new()).build(connector);
//! let _tasalio = tasalio::init(tasalio::Options::new().transport(tasalio::hyper::transport(http)));
//! ```

use crate::{HttpRequest, HttpResponse, util};
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Bytes;
use hyper_util::client::legacy::{Client, connect::Connect};
use std::sync::Mutex;
use std::sync::mpsc::sync_channel;
use tokio::runtime::Handle;

/// A transport over `client`, for [`Options::transport`](crate::Options::transport). Callable
/// anywhere: inside or outside a Tokio runtime.
pub fn transport<C: Connect + Clone + Send + Sync + 'static>(
    client: Client<C, Full<Bytes>>,
) -> impl Fn(HttpRequest) -> HttpResponse + Send + Sync + 'static {
    let runtime = Mutex::new(None);
    move |req: HttpRequest| {
        let Some(runtime) = util::per_process(&runtime, start) else { return HttpResponse::default() };
        let mut builder = hyper::Request::builder().method(req.method).uri(&req.url);
        for (k, v) in &req.headers {
            builder = builder.header(*k, v);
        }
        let Ok(request) = builder.body(Full::new(Bytes::from(req.body))) else { return HttpResponse::default() };
        let client = client.clone();
        let call = async move {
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
        let (tx, rx) = sync_channel(1);
        runtime.spawn(async move {
            let _ = tx.send(tokio::time::timeout(req.timeout, call).await.ok().flatten().unwrap_or_default());
        });
        rx.recv_timeout(req.timeout + std::time::Duration::from_secs(1)).unwrap_or_default()
    }
}

/// A current-thread runtime driven by a thread of its own for the life of the process.
fn start() -> Option<Handle> {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().ok()?;
    let handle = runtime.handle().clone();
    std::thread::Builder::new()
        .name("tasalio-hyper".into())
        .spawn(move || {
            crate::scope::mark_sdk_thread();
            runtime.block_on(std::future::pending::<()>());
        })
        .ok()?;
    Some(handle)
}
