#![doc = include_str!("../README.md")]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![allow(clippy::needless_doctest_main)]

mod client;
mod error;
mod json;
mod options;
mod scope;
mod trace;
mod transport;
mod util;

#[cfg(feature = "actix")]
pub mod actix;
#[cfg(feature = "hyper")]
pub mod hyper;
#[cfg(feature = "reqwest-middleware")]
pub mod reqwest;
#[cfg(feature = "tower")]
pub mod tower;
#[cfg(feature = "tracing")]
pub mod tracing;

pub use client::{CallOptions, CheckIn, Client, Outgoing};
pub use json::{Map, ParseError, ToJson, Value};
pub use options::{Level, Options};
pub use scope::ScopeFuture;
pub use transport::{HttpRequest, HttpResponse};

use client::{Captured, Stack};
use std::future::Future;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

/// This crate's version, sent as `$lib_version`.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
/// The SDK spec version this crate implements.
pub const SPEC: &str = "1.0.0";

static GLOBAL: OnceLock<Client> = OnceLock::new();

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

/// Builds the global client, reachable with [`client()`], and installs the panic hook.
/// A second call warns and returns the first client, in a guard that does not close it.
pub fn init(options: Options) -> Guard {
    let mut fresh = false;
    let client = GLOBAL.get_or_init(|| {
        fresh = true;
        Client::new(options)
    });
    if !fresh {
        client.inner.diag.log(Level::Warn, "second_init", "tasalio::init was called twice; the first client is kept");
    } else if client.inner.config.opts.default_integrations {
        install_panic_hook();
    }
    Guard(client.clone(), fresh)
}

/// The client of the current unit of work, else the global one. Before [`init`] it returns an
/// inert client and warns once.
pub fn client() -> Client {
    if let Some(client) = scope::last_client() {
        return client;
    }
    if let Some(client) = GLOBAL.get() {
        return client.clone();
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
/// may be about to die. Panics on the SDK's own threads are not the app's and are skipped. The
/// stack is resolved, and `before_send` and the SDK's log lines run, on the sender thread.
fn report_panic(info: &std::panic::PanicHookInfo<'_>) {
    if scope::on_sdk_thread() || scope::set_panic_hook(true) {
        return;
    }
    let message = error::panic_message(info.payload());
    let mut clients: Vec<Client> = scope::current().into_iter().map(|e| e.client).collect();
    if clients.is_empty() {
        clients.extend(GLOBAL.get().cloned());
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
        client.capture(error, &call);
        client.flush(None);
    }
    scope::set_panic_hook(false);
}
