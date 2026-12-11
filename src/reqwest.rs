//! `reqwest-middleware` middleware: a `CLIENT` span per request, and `traceparent` and
//! `baggage` to the hosts in `trace_propagation_targets`.
//!
//! ```no_run
//! let tasalio = tasalio::init(tasalio::Options::default());
//! let http = reqwest_middleware::ClientBuilder::new(reqwest::Client::new())
//!     .with(tasalio::reqwest::TasalioMiddleware::new(&tasalio))
//!     .build();
//! ```

use crate::Client;
use reqwest::header::HeaderValue;
use reqwest_middleware::{Middleware, Next, Result};
use std::future::Future;
use std::pin::Pin;

#[derive(Clone, Debug)]
pub struct TasalioMiddleware {
    client: Client,
}

impl TasalioMiddleware {
    pub fn new(client: &Client) -> Self {
        TasalioMiddleware { client: client.clone() }
    }
}

impl Middleware for TasalioMiddleware {
    fn handle<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        mut req: reqwest::Request,
        extensions: &'life1 mut http::Extensions,
        next: Next<'life2>,
    ) -> Pin<Box<dyn Future<Output = Result<reqwest::Response>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        let outgoing = self.client.outgoing(req.method().as_str(), req.url().as_str());
        let app = req.headers().iter().filter_map(|(k, v)| Some((k.as_str(), v.to_str().ok()?)));
        for (name, value) in outgoing.headers_with(app) {
            if let Ok(value) = HeaderValue::from_str(&value) {
                req.headers_mut().insert(name, value);
            }
        }
        Box::pin(async move {
            let response = next.run(req, extensions).await;
            outgoing.finish(response.as_ref().ok().map(|r| r.status().as_u16()));
            response
        })
    }
}
