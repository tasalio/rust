//! Actix Web middleware: each request is a unit of work with its own scope, identity from
//! `baggage` or the `tsl_*` cookies, and a `SERVER` span. A 5xx that carries an
//! `actix_web::Error` is captured as an error.
//!
//! ```no_run
//! # async fn run() -> std::io::Result<()> {
//! let tasalio = tasalio::init(tasalio::Options::default());
//! let client = tasalio.0.clone();
//! actix_web::HttpServer::new(move || actix_web::App::new().wrap(tasalio::actix::Tasalio::new(&client)))
//!     .bind(("127.0.0.1", 8080))?
//!     .run()
//!     .await
//! # }
//! ```

use crate::client::{Captured, Stack};
use crate::{CallOptions, Client, error};
use actix_web::Error;
use actix_web::dev::{Service, ServiceRequest, ServiceResponse, Transform, forward_ready};
use std::future::{Future, Ready, ready};
use std::pin::Pin;
use std::rc::Rc;

#[derive(Clone, Debug)]
pub struct Tasalio {
    client: Client,
}

impl Tasalio {
    pub fn new(client: &Client) -> Self {
        Tasalio { client: client.clone() }
    }
}

impl<S, B> Transform<S, ServiceRequest> for Tasalio
where
    S: Service<ServiceRequest, Response = ServiceResponse<B>, Error = Error> + 'static,
    B: 'static,
{
    type Response = ServiceResponse<B>;
    type Error = Error;
    type Transform = TasalioMiddleware<S>;
    type InitError = ();
    type Future = Ready<Result<Self::Transform, ()>>;

    fn new_transform(&self, service: S) -> Self::Future {
        ready(Ok(TasalioMiddleware { service: Rc::new(service), client: self.client.clone() }))
    }
}

#[derive(Debug)]
pub struct TasalioMiddleware<S> {
    service: Rc<S>,
    client: Client,
}

impl<S, B> Service<ServiceRequest> for TasalioMiddleware<S>
where
    S: Service<ServiceRequest, Response = ServiceResponse<B>, Error = Error> + 'static,
    B: 'static,
{
    type Response = ServiceResponse<B>;
    type Error = Error;
    type Future = Pin<Box<dyn Future<Output = Result<ServiceResponse<B>, Error>>>>;

    forward_ready!(service);

    fn call(&self, req: ServiceRequest) -> Self::Future {
        let headers: Vec<(String, String)> = req
            .headers()
            .iter()
            .filter_map(|(k, v)| Some((k.as_str().to_owned(), v.to_str().ok()?.to_owned())))
            .collect();
        let mut unit = self.client.request(req.method().as_str(), req.match_pattern().as_deref(), req.path(), &headers);
        let future = unit.bind(unit.run(|| self.service.call(req)));
        let client = self.client.clone();
        Box::pin(async move {
            let result = future.await;
            let (status, failure) = match &result {
                Ok(res) => (res.status(), res.response().error()),
                Err(e) => (e.as_response_error().status_code(), Some(e)),
            };
            unit.finish(Some(status.as_u16()));
            if let Some(e) = failure.filter(|_| status.is_server_error()) {
                let call = CallOptions { handled: Some(false), ..CallOptions::default() };
                let exception = error::exception(&error::type_from_debug(&format!("{e:?}")), &e.to_string());
                unit.run(|| client.capture(Captured::new(vec![exception], Stack::None, "framework"), &call));
            }
            result
        })
    }
}
