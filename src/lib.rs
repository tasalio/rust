#![doc = include_str!("../README.md")]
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
pub use options::{Hook, Level, Logger, Options, Transport};
pub use scope::ScopeFuture;
pub use transport::{HttpRequest, HttpResponse};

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
#[must_use = "dropping the guard closes the client at once; bind it: let _tasalio = tasalio::init(..)"]
#[derive(Debug)]
pub struct Guard(pub Client);

impl std::ops::Deref for Guard {
    type Target = Client;
    fn deref(&self) -> &Client {
        &self.0
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        self.0.close(None);
    }
}

/// Builds the global client, reachable with [`client()`], and installs the panic hook.
/// A second call warns and returns the first client.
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
    Guard(client.clone())
}

/// The client of the current unit of work, else the global one. Before [`init`] it returns an
/// inert client and warns once.
pub fn client() -> Client {
    if let Some(entry) = scope::current().pop() {
        return entry.client;
    }
    if let Some(client) = GLOBAL.get() {
        return client.clone();
    }
    static WARNED: AtomicBool = AtomicBool::new(false);
    static INERT: OnceLock<Client> = OnceLock::new();
    let inert = INERT.get_or_init(|| Client::new(Options { enabled: Some(false), ..Options::default() }));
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

fn report_panic(info: &std::panic::PanicHookInfo<'_>) {
    thread_local!(static INSIDE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) });
    if INSIDE.try_with(|i| i.replace(true)).unwrap_or(true) {
        return;
    }
    let message = error::panic_message(info.payload());
    let mut frames = error::frames(&std::backtrace::Backtrace::force_capture());
    if frames.is_empty() {
        if let Some(at) = info.location() {
            frames.push(crate::json!({ "file": at.file(), "line": at.line(), "col": at.column().saturating_sub(1), "in_app": true }));
        }
    }
    let mut clients: Vec<Client> = scope::current().into_iter().map(|e| e.client).collect();
    if clients.is_empty() {
        clients.extend(GLOBAL.get().cloned());
    }
    let call = CallOptions { handled: Some(false), ..CallOptions::default() };
    for client in clients {
        client.capture(vec![error::exception("panic", &message, frames.clone())], "fatal", "panic", false, &call);
        if cfg!(panic = "abort") {
            client.flush(None);
        }
    }
    let _ = INSIDE.try_with(|i| i.set(false));
}
