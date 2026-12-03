//! Where the active scope lives: a thread-local stack of entries, one per client, that
//! [`ScopeFuture`] swaps in around every poll. That works under any executor without depending
//! on one: tokio, actix's runtime, or plain threads.

use crate::Client;
use serde_json::{Map, Value};
use std::cell::RefCell;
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
}

pub(crate) fn current() -> Vec<Entry> {
    CTX.try_with(|c| c.borrow().clone()).unwrap_or_default()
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

/// Runs `f` with `ctx` active; the previous context comes back even when `f` panics.
pub(crate) fn run<R>(ctx: Vec<Entry>, f: impl FnOnce() -> R) -> R {
    let previous = CTX.try_with(|c| std::mem::replace(&mut *c.borrow_mut(), ctx)).ok();
    let _restore = Restore(previous);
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
        let previous = CTX.try_with(|c| std::mem::replace(&mut *c.borrow_mut(), ctx)).ok();
        let restore = Restore(previous);
        let poll = this.future.as_mut().poll(cx);
        // Changes made during the poll (a span started, identity adopted) stay with this future.
        this.ctx = current();
        drop(restore);
        poll
    }
}
