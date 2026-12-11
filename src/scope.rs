//! Where the active scope lives: a thread-local stack of entries, one per client, that
//! [`ScopeFuture`] swaps in around every poll. That works under any executor without depending
//! on one: tokio, actix's runtime, or plain threads.

use crate::Client;
use crate::{Map, Value};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

#[derive(Clone, Default)]
pub(crate) struct Scope {
    pub user_id: Option<String>,
    pub device_id: Option<String>,
    pub session_id: Option<String>,
    pub tags: BTreeMap<String, String>,
    pub context: Map<String, Value>,
    pub registered: Map<String, Value>,
    pub breadcrumbs: VecDeque<Value>,
    pub request: Option<Value>,
    pub route: Option<String>,
    /// An error was reported in this unit of work, so its 5xx answer is explained.
    pub reported: bool,
}

impl Scope {
    /// What a new unit of work starts from: the process-wide annotations, never an actor.
    pub(crate) fn fresh(&self) -> Scope {
        Scope {
            tags: self.tags.clone(),
            context: self.context.clone(),
            registered: self.registered.clone(),
            ..Scope::default()
        }
    }
}

#[derive(Clone)]
pub(crate) struct Trace {
    pub trace_id: String,
    pub sampled: bool,
    /// The caller's span from an incoming `traceparent`.
    pub remote_parent: Option<String>,
    /// Spans ended in this trace, for the 1,000-span cap.
    pub spans: Arc<AtomicUsize>,
}

#[derive(Clone)]
pub(crate) struct Entry {
    pub client: Client,
    pub scope: Arc<Mutex<Scope>>,
    pub trace: Option<Trace>,
    /// The active span: the parent of the next one.
    pub span: Option<String>,
}

thread_local! {
    static CTX: RefCell<Vec<Entry>> = const { RefCell::new(Vec::new()) };
    static SDK_THREAD: Cell<bool> = const { Cell::new(false) };
    static PANIC_HOOK: Cell<bool> = const { Cell::new(false) };
    static CALLBACK: Cell<u32> = const { Cell::new(0) };
    static LOGGING: Cell<bool> = const { Cell::new(false) };
}

/// Runs the app's own code on the SDK's behalf: a `before*` hook, the logger or the transport.
/// What it calls on the SDK meanwhile is queued and never re-enters: see [`in_callback`].
pub(crate) fn callback<R>(f: impl FnOnce() -> R) -> R {
    struct Leave;
    impl Drop for Leave {
        fn drop(&mut self) {
            let _ = CALLBACK.try_with(|depth| depth.set(depth.get().saturating_sub(1)));
        }
    }
    let _ = CALLBACK.try_with(|depth| depth.set(depth.get() + 1));
    let _leave = Leave;
    f()
}

/// Inside a hook, the logger or the transport.
pub(crate) fn in_callback() -> bool {
    CALLBACK.try_with(|depth| depth.get() > 0).unwrap_or(true)
}

/// Runs the logger with one of the SDK's own messages, which is not the app's log line.
pub(crate) fn logging<R>(f: impl FnOnce() -> R) -> R {
    struct Leave(bool);
    impl Drop for Leave {
        fn drop(&mut self) {
            let _ = LOGGING.try_with(|l| l.set(self.0));
        }
    }
    let _leave = Leave(LOGGING.try_with(|l| l.replace(true)).unwrap_or(true));
    callback(f)
}

pub(crate) fn in_logger() -> bool {
    LOGGING.try_with(Cell::get).unwrap_or(true)
}

/// Marks this thread as the SDK's own: its panics and `tracing` events are not the app's.
pub(crate) fn mark_sdk_thread() {
    let _ = SDK_THREAD.try_with(|t| t.set(true));
}

pub(crate) fn on_sdk_thread() -> bool {
    SDK_THREAD.try_with(Cell::get).unwrap_or(true)
}

/// Sets whether this thread is inside the panic hook; returns the previous state.
pub(crate) fn set_panic_hook(inside: bool) -> bool {
    PANIC_HOOK.try_with(|p| p.replace(inside)).unwrap_or(true)
}

pub(crate) fn in_panic_hook() -> bool {
    PANIC_HOOK.try_with(Cell::get).unwrap_or(true)
}

pub(crate) fn current() -> Vec<Entry> {
    CTX.try_with(|c| c.try_borrow().map(|v| v.clone()).unwrap_or_default()).unwrap_or_default()
}

pub(crate) fn last_client() -> Option<Client> {
    CTX.try_with(|c| c.borrow().last().map(|e| e.client.clone())).ok().flatten()
}

pub(crate) fn entry(client: &Client) -> Option<Entry> {
    CTX.try_with(|c| c.borrow().iter().find(|e| e.client.same(client)).cloned()).ok().flatten()
}

/// Changes this client's entry in place, for the rest of the current unit of work.
pub(crate) fn update(client: &Client, f: impl FnOnce(&mut Entry)) -> bool {
    CTX.try_with(|c| c.borrow_mut().iter_mut().find(|e| e.client.same(client)).map(f).is_some()).unwrap_or(false)
}

/// The current context with this client's entry replaced.
pub(crate) fn with_entry(entry: Entry) -> Vec<Entry> {
    let mut ctx = current();
    ctx.retain(|e| !e.client.same(&entry.client));
    ctx.push(entry);
    ctx
}

struct Restore(Option<Vec<Entry>>);

impl Drop for Restore {
    fn drop(&mut self) {
        if let Some(previous) = self.0.take() {
            let _ = CTX.try_with(|c| *c.borrow_mut() = previous);
        }
    }
}

/// Makes `ctx` the current context; returns the one it replaced.
pub(crate) fn replace(ctx: Vec<Entry>) -> Option<Vec<Entry>> {
    CTX.try_with(|c| std::mem::replace(&mut *c.borrow_mut(), ctx)).ok()
}

/// Runs `f` with `ctx` active; the previous context comes back even when `f` panics.
pub(crate) fn run<R>(ctx: Vec<Entry>, f: impl FnOnce() -> R) -> R {
    let _restore = Restore(replace(ctx));
    f()
}

/// A future that runs with its own scope on every poll. Made by [`bind`](crate::bind) and the
/// `*_async` scope methods.
pub struct ScopeFuture<F> {
    ctx: Vec<Entry>,
    future: Pin<Box<F>>,
}

impl<F> ScopeFuture<F> {
    pub(crate) fn new(ctx: Vec<Entry>, future: F) -> Self {
        ScopeFuture { ctx, future: Box::pin(future) }
    }
}

impl<F: Future> Future for ScopeFuture<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let this = self.get_mut();
        let ctx = std::mem::take(&mut this.ctx);
        let mut restore = Restore(replace(ctx));
        let poll = this.future.as_mut().poll(cx);
        // Changes made during the poll (a span started, identity adopted) stay with this future.
        if let Some(previous) = restore.0.take() {
            this.ctx = replace(previous).unwrap_or_default();
        }
        poll
    }
}
