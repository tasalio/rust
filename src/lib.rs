#![doc = include_str!("../README.md")]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![allow(clippy::needless_doctest_main)]

mod client;
mod error;
mod json;
mod options;
mod pattern;
mod redact;
mod scope;
#[cfg(tasalio_signals)]
mod signals;
mod trace;
mod transport;
mod util;

#[cfg(feature = "actix")]
pub mod actix;
#[cfg(feature = "hyper")]
pub mod hyper;
#[cfg(feature = "reqwest-middleware")]
pub mod reqwest;
#[cfg(feature = "tokio-cron-scheduler")]
pub mod scheduler;
#[cfg(feature = "tower")]
pub mod tower;
#[cfg(feature = "tracing")]
pub mod tracing;

pub use client::{CallOptions, CheckIn, CheckInOptions, Client, Heartbeat, Monitor, Outgoing};
#[doc(hidden)]
pub use json::__json;
pub use json::{Map, ParseError, ToJson, Value};
pub use options::{Level, Options, SamplingContext};
pub use scope::ScopeFuture;
pub use transport::{HttpRequest, HttpResponse};

use client::{Captured, Stack};
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock, RwLock};

/// This crate's version, sent as `$lib_version`.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
/// The SDK spec version this crate implements.
pub const SPEC: &str = "1.6.0";

static GLOBAL: RwLock<Option<Client>> = RwLock::new(None);

fn global() -> Option<Client> {
    GLOBAL.read().unwrap_or_else(|e| e.into_inner()).clone()
}

/// Closes its client when dropped, so a `main` that returns or panics sends what is queued.
/// Keep it alive for the life of the program: `let _tasalio = tasalio::init(..);`.
/// The guard of a second [`init`] closes nothing: the client belongs to the first.
#[must_use = "dropping the guard closes the client at once; bind it: let _tasalio = tasalio::init(..)"]
#[derive(Debug)]
pub struct Guard(pub Client, bool);

impl std::ops::Deref for Guard {
    type Target = Client;
    fn deref(&self) -> &Client {
        &self.0
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        if self.1 {
            self.0.close(None);
        }
    }
}

/// Builds the global client, reachable with [`client()`], and installs the panic hook and, on
/// Linux, macOS and FreeBSD, the `SIGTERM` and `SIGINT` flush (`Options::handle_signals`).
/// A second call warns and returns the first client, in a guard that does not close it. Once
/// that client is closed, a call builds a new one.
pub fn init(options: Options) -> Guard {
    static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());
    let _init = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(first) = global().filter(|client| !client.is_closed()) {
        first.inner.diag.log(Level::Warn, "second_init", "tasalio::init was called twice; the first client is kept");
        return Guard(first, false);
    }
    let client = Client::new(options);
    if client.inner.config.opts.default_integrations {
        install_panic_hook();
    }
    #[cfg(tasalio_signals)]
    if client.inner.config.handle_signals && client.shared().is_some() {
        signals::watch(&client);
    }
    *GLOBAL.write().unwrap_or_else(|e| e.into_inner()) = Some(client.clone());
    Guard(client, true)
}

/// The client of the current unit of work, else the global one. Before [`init`] it returns an
/// inert client and warns once.
pub fn client() -> Client {
    if let Some(client) = scope::last_client() {
        return client;
    }
    if let Some(client) = global() {
        return client;
    }
    static WARNED: AtomicBool = AtomicBool::new(false);
    static INERT: OnceLock<Client> = OnceLock::new();
    let inert = INERT.get_or_init(|| Client::new(Options::new().enabled(false)));
    if !WARNED.swap(true, Ordering::Relaxed) {
        options::Diag::new(None, false).log(
            Level::Warn,
            "before_init",
            "tasalio was called before tasalio::init; nothing is sent",
        );
    }
    inert.clone()
}

/// Carries the current scope into a future you spawn: `tokio::spawn(tasalio::bind(job))`.
pub fn bind<F: Future>(future: F) -> ScopeFuture<F> {
    ScopeFuture::new(scope::current(), future)
}

/// Your crate's `name@version`, for [`Options::release`].
#[macro_export]
macro_rules! release {
    () => {
        concat!(env!("CARGO_PKG_NAME"), "@", env!("CARGO_PKG_VERSION"))
    };
}

/// Reports panics to the clients of the current unit of work (else the global client), then
/// runs the previous hook. Installed once per process, by [`init`].
pub fn install_panic_hook() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            report_panic(info);
            previous(info);
        }));
    });
}

/// Reports the panic to each client, then flushes within `shutdown_timeout_ms`, as the process
/// may be about to die. Panics on the SDK's own threads, and in the app's hooks, logger and
/// transport, which the SDK catches, are not the app's and are skipped. A repeat that is not
/// sent flushes nothing. The stack is resolved, and `before_send` and the SDK's log lines run,
/// on the sender thread.
fn report_panic(info: &std::panic::PanicHookInfo<'_>) {
    if scope::on_sdk_thread() || scope::in_callback() || scope::set_panic_hook(true) {
        return;
    }
    let message = error::panic_message(info.payload());
    let mut clients: Vec<Client> = scope::current().into_iter().map(|e| e.client).collect();
    if clients.is_empty() {
        clients.extend(global());
    }
    let call = CallOptions { handled: Some(false), ..CallOptions::default() };
    for client in clients {
        let mut exception = error::exception("panic", &message);
        let mut error = Captured::new(Vec::new(), Stack::Owned(std::backtrace::Backtrace::force_capture()), "panic");
        if let Some(at) = info.location() {
            exception["stack"] =
                json!([{ "file": at.file(), "line": at.line(), "col": at.column().saturating_sub(1), "in_app": true }]);
            error = error.at(at);
        }
        error.exceptions.push(exception);
        error.level = "fatal";
        if client.capture(error, &call).is_some() {
            client.flush(None);
        }
    }
    scope::set_panic_hook(false);
}

#[cfg(test)]
mod tests {
    #[test]
    fn spec_is_the_vendored_version() {
        let manifest: crate::Value = include_str!("../tasalio-spec.json").parse().unwrap();
        assert_eq!(super::SPEC, include_str!("../spec/VERSION").trim());
        assert_eq!(manifest["spec"].as_str(), Some(super::SPEC));
    }
}
