//! Tower middleware for Axum, Tonic and any `http` service: each request is a unit of work
//! with its own scope, identity from `baggage` or the `tsl_*` cookies, and a `SERVER` span. A
//! 5xx answer for which no error was reported in the request is reported as `HttpError`.
//!
//! ```no_run
//! # async fn run() {
//! let tasalio = tasalio::init(tasalio::Options::default());
//! let app: axum::Router = axum::Router::new()
//!     .route("/users/{id}", axum::routing::get(|| async { "ok" }))
//!     .layer(tasalio::tower::TasalioLayer::new(&tasalio));
//! # }
//! ```

use crate::Client;
use http::{Request, Response};
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

#[derive(Clone, Debug)]
pub struct TasalioLayer {
    client: Client,
}

impl TasalioLayer {
    pub fn new(client: &Client) -> Self {
        TasalioLayer { client: client.clone() }
    }
}

impl<S> tower_layer::Layer<S> for TasalioLayer {
    type Service = TasalioService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        TasalioService { inner, client: self.client.clone() }
    }
}

#[derive(Clone, Debug)]
pub struct TasalioService<S> {
    inner: S,
    client: Client,
}

impl<S, B, R> tower_service::Service<Request<B>> for TasalioService<S>
where
    S: tower_service::Service<Request<B>, Response = Response<R>>,
    S::Future: Send + 'static,
{
    type Response = Response<R>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Response<R>, S::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: Request<B>) -> Self::Future {
        let mut headers: Vec<(String, String)> = req
            .headers()
            .iter()
            .filter_map(|(k, v)| Some((k.as_str().to_owned(), v.to_str().ok()?.to_owned())))
            .collect();
        if let (Some(host), false) = (req.uri().host(), req.headers().contains_key(http::header::HOST)) {
            headers.push(("host".into(), host.to_owned()));
        }
        let mut unit = self.client.request(req.method().as_str(), route(&req).as_deref(), req.uri().path(), &headers);
        let future = unit.bind(unit.run(|| self.inner.call(req)));
        Box::pin(async move {
            let result = future.await;
            unit.finish(result.as_ref().ok().map(|r| r.status().as_u16()));
            unit.report_status();
            result
        })
    }
}

#[cfg(feature = "axum")]
fn route<B>(req: &Request<B>) -> Option<String> {
    req.extensions().get::<axum::extract::MatchedPath>().map(|p| p.as_str().to_owned())
}

#[cfg(not(feature = "axum"))]
fn route<B>(_: &Request<B>) -> Option<String> {
    None
}
