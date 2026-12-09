//! A `tracing-subscriber` layer: events at `INFO` and above become OTLP logs and breadcrumbs,
//! spans become traces, and an `ERROR` event with an error field is also captured as an error.
//!
//! ```no_run
//! use tracing_subscriber::prelude::*;
//! let tasalio = tasalio::init(tasalio::Options::default());
//! tracing_subscriber::registry().with(tasalio::tracing::layer(&tasalio)).init();
//! tracing::error!(error = &std::io::Error::other("disk full") as &dyn std::error::Error, "upload failed");
//! ```

use crate::client::{Captured, Stack};
use crate::scope::{self, Entry};
use crate::trace::{INTERNAL, SpanData};
use crate::{CallOptions, Client, Level, error, util};
use crate::{Map, Value, json};
use ::tracing::field::{Field, Visit};
use ::tracing::{Event, Subscriber, span};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::registry::LookupSpan;

thread_local! {
    /// The contexts an entered span replaced on this thread, restored when it exits.
    static ENTERED: std::cell::RefCell<Vec<Vec<Entry>>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// The layer for `client`. Events and spans below `INFO` are not sent.
pub fn layer(client: &Client) -> TasalioLayer {
    TasalioLayer { client: client.clone() }
}

#[derive(Clone, Debug)]
pub struct TasalioLayer {
    client: Client,
}

#[derive(Default)]
struct Fields {
    message: Option<String>,
    attributes: Map<String, Value>,
    error: Option<Vec<Value>>,
    error_text: Option<String>,
}

impl Fields {
    fn put(&mut self, field: &Field, value: Value) {
        let name = field.name();
        if name == "message" {
            self.message = value.as_str().map(str::to_owned).or_else(|| Some(value.to_string()));
            return;
        }
        if matches!(name, "error" | "exception" | "err") && self.error_text.is_none() {
            self.error_text = value.as_str().map(str::to_owned);
        }
        self.attributes.insert(name.to_owned(), value);
    }
}

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.put(field, json!(util::truncate(value, 2048)));
    }
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.put(field, json!(value));
    }
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.put(field, json!(value));
    }
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.put(field, json!(value));
    }
    fn record_bool(&mut self, field: &Field, value: bool) {
        self.put(field, json!(value));
    }
    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.error.get_or_insert_with(|| error::exceptions(value));
        self.put(field, json!(util::truncate(&value.to_string(), 2048)));
    }
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.put(field, json!(util::truncate(&format!("{value:?}"), 2048)));
    }
}

/// The SDK's own threads (hyper and reqwest log there) and the panic hook, which must not
/// feed back into the SDK.
fn ours() -> bool {
    crate::scope::on_sdk_thread() || crate::scope::in_panic_hook()
}

fn level(level: &::tracing::Level) -> Level {
    match *level {
        ::tracing::Level::ERROR => Level::Error,
        ::tracing::Level::WARN => Level::Warn,
        ::tracing::Level::INFO => Level::Info,
        ::tracing::Level::DEBUG => Level::Debug,
        _ => Level::Trace,
    }
}

impl TasalioLayer {
    fn scrubbed(&self, attributes: Map<String, Value>) -> Map<String, Value> {
        util::properties(Value::Object(attributes), &self.client.inner.config.opts.redacted_keys)
    }
}

impl<S> Layer<S> for TasalioLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &span::Attributes<'_>, id: &span::Id, ctx: Context<'_, S>) {
        if level(attrs.metadata().level()) < Level::Info || ours() {
            return;
        }
        let Some(span) = ctx.span(id) else { return };
        let name = attrs.metadata().name().to_owned();
        let parent = span
            .scope()
            .skip(1)
            .find_map(|p| p.extensions().get::<SpanData>().map(|d| d.child(name.clone(), INTERNAL)));
        let live = self.client.live_for("traces").is_some();
        let fields = || {
            let mut fields = Fields::default();
            if live {
                attrs.record(&mut fields);
            }
            self.scrubbed(fields.attributes)
        };
        let mut data = match parent {
            Some(child) if child.sampled => SpanData { attributes: fields(), ..child },
            Some(child) => child,
            None => self.client.begin_span(name, INTERNAL, fields),
        };
        data.sampled &= live;
        span.extensions_mut().insert(data);
    }

    fn on_enter(&self, id: &span::Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(id) else { return };
        let Some(entered) = span.extensions().get::<SpanData>().map(|d| self.client.span_ctx(d)) else { return };
        let previous = scope::replace(entered).unwrap_or_default();
        let _ = ENTERED.try_with(|e| e.borrow_mut().push(previous));
    }

    fn on_exit(&self, id: &span::Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(id) else { return };
        if span.extensions().get::<SpanData>().is_some()
            && let Some(previous) = ENTERED.try_with(|e| e.borrow_mut().pop()).ok().flatten()
        {
            scope::replace(previous);
        }
    }

    fn on_record(&self, id: &span::Id, values: &span::Record<'_>, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(id) else { return };
        if !span.extensions().get::<SpanData>().is_some_and(|d| d.sampled) {
            return;
        }
        let mut fields = Fields::default();
        values.record(&mut fields);
        let scrubbed = self.scrubbed(fields.attributes);
        if let Some(data) = span.extensions_mut().get_mut::<SpanData>() {
            data.attributes.extend(scrubbed);
        }
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let meta = event.metadata();
        let level = level(meta.level());
        if level < Level::Info || meta.target().starts_with("tasalio") || ours() {
            return;
        }
        let mut fields = Fields::default();
        event.record(&mut fields);
        let message = fields.message.clone().unwrap_or_default();
        let span = ctx.event_span(event);
        let ids = span.as_ref().and_then(|s| {
            let mut ext = s.extensions_mut();
            let data = ext.get_mut::<SpanData>()?;
            data.error |= level >= Level::Error;
            Some((Some(data.trace_id.clone()), Some(data.span_id.clone())))
        });
        let client = &self.client;
        let (trace_id, span_id) = ids.unwrap_or_else(|| client.trace_ids());
        client.log_record(level, &message, self.scrubbed(fields.attributes), trace_id, span_id);
        client.add_breadcrumb(json!({ "category": meta.target(), "message": message, "level": level.as_str() }));
        if level >= Level::Error {
            let exceptions = match (fields.error, fields.error_text) {
                (Some(exceptions), _) => Some(exceptions),
                (None, Some(text)) => Some(vec![error::exception(&error::type_from_debug(&text), &text)]),
                _ => None,
            };
            if let Some(exceptions) = exceptions {
                let mut error = Captured::new(exceptions, Stack::Here, "logger");
                error.at = format!("{}:{}", meta.file().unwrap_or(meta.target()), meta.line().unwrap_or(0));
                client.capture(error, &CallOptions::default());
            }
        }
    }

    fn on_close(&self, id: span::Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(&id) else { return };
        let data = span.extensions_mut().remove::<SpanData>();
        if let Some(data) = data {
            self.client.end_span(data);
        }
    }
}
