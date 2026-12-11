//! A `tracing-subscriber` layer: events at `log_level` and above become OTLP logs, those at
//! `INFO` and above breadcrumbs, spans become traces, and an `ERROR` event with an error field
//! is also captured as an error. An event without a message sends its fields as the body.
//! `otel.name`, `otel.kind` and `otel.status_code` on a span set its name, kind and status, as in
//! `tracing-opentelemetry`.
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

/// A field is cut to its own limit once it is redacted; until then it is kept this long.
const LONGEST: usize = 16_384 + crate::redact::SLACK;

thread_local! {
    /// The contexts an entered span replaced on this thread, restored when it exits.
    static ENTERED: std::cell::RefCell<Vec<Vec<Entry>>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// The layer for `client`. Events below `Options::log_level` are not sent; spans of every level
/// are, as far as the subscriber's filter lets them through and the trace is sampled.
pub fn layer(client: &Client) -> TasalioLayer {
    TasalioLayer { client: client.clone(), logs: true, breadcrumbs: true }
}

#[derive(Clone, Debug)]
pub struct TasalioLayer {
    client: Client,
    logs: bool,
    breadcrumbs: bool,
}

impl TasalioLayer {
    /// Whether events become log records; on by default. Turn it off when logs leave another
    /// way, such as stdout and a log shipper. Spans and errors are still sent.
    pub fn logs(self, on: bool) -> Self {
        TasalioLayer { logs: on, ..self }
    }

    /// Whether events become breadcrumbs on the next error; on by default.
    pub fn breadcrumbs(self, on: bool) -> Self {
        TasalioLayer { breadcrumbs: on, ..self }
    }
}

#[derive(Default)]
struct Fields {
    message: Option<String>,
    attributes: Map<String, Value>,
    /// The error field's cause chain, and where the error value lives.
    error: Option<(Vec<Value>, usize)>,
    error_text: Option<String>,
    name: Option<String>,
    kind: Option<u8>,
    status: Option<String>,
}

impl Fields {
    fn put(&mut self, field: &Field, value: Value) {
        let text = || value.as_str().map(str::to_owned);
        match field.name() {
            "message" => self.message = text().or_else(|| Some(value.to_string())),
            "otel.name" => self.name = text(),
            "otel.kind" => self.kind = value.as_str().and_then(kind),
            "otel.status_code" => self.status = text(),
            name => {
                if matches!(name, "error" | "exception" | "err") && self.error_text.is_none() {
                    self.error_text = text();
                }
                self.attributes.insert(name.to_owned(), value);
            }
        }
    }
}

/// An `otel.kind` as OTLP's span kind.
fn kind(name: &str) -> Option<u8> {
    let kinds = ["internal", "server", "client", "producer", "consumer"];
    kinds.iter().position(|k| k.eq_ignore_ascii_case(name)).map(|i| i as u8 + 1)
}

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.put(field, json!(util::truncate(value, LONGEST)));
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
        self.error.get_or_insert_with(|| (error::exceptions(value), std::ptr::from_ref(value).cast::<()>() as usize));
        self.put(field, json!(util::truncate(&value.to_string(), LONGEST)));
    }
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.put(field, json!(util::truncate(&format!("{value:?}"), LONGEST)));
    }
}

/// The SDK's own threads (hyper and reqwest log there), its own messages on their way through
/// the app's logger, and the panic hook: none of them feed back into the SDK.
fn ours() -> bool {
    crate::scope::on_sdk_thread() || crate::scope::in_logger() || crate::scope::in_panic_hook()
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

/// A span from another trace than the current unit of work's, such as tower-http's `TraceLayer`
/// span begun before the request's scope: the unit of work's trace wins.
fn foreign(client: &Client, data: &SpanData) -> bool {
    scope::entry(client).and_then(|e| e.trace).is_some_and(|t| t.trace_id != data.trace_id)
}

impl TasalioLayer {
    fn apply(&self, fields: Fields, data: &mut SpanData) {
        data.attributes.extend(fields.attributes);
        if let Some(name) = fields.name {
            data.name = name;
        }
        if let Some(kind) = fields.kind {
            data.kind = kind;
        }
        if let Some(code) = fields.status {
            data.error = code.eq_ignore_ascii_case("error");
            data.ok = code.eq_ignore_ascii_case("ok");
        }
    }
}

impl<S> Layer<S> for TasalioLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &span::Attributes<'_>, id: &span::Id, ctx: Context<'_, S>) {
        if ours() || self.client.live().is_none() {
            return;
        }
        let Some(span) = ctx.span(id) else { return };
        let parent = span.scope().skip(1).find_map(|p| p.extensions().get::<SpanData>().map(SpanData::child));
        let parent = parent.filter(|p| !foreign(&self.client, p));
        let live = self.client.live_for("traces").is_some();
        let mut fields = Fields::default();
        if live && parent.as_ref().is_none_or(|p| p.sampled) {
            attrs.record(&mut fields);
        }
        let name = fields.name.take().unwrap_or_else(|| attrs.metadata().name().to_owned());
        let mut data = match parent {
            Some(child) => SpanData { name, ..child },
            None => self.client.begin_span(name, INTERNAL, || std::mem::take(&mut fields.attributes)),
        };
        data.sampled &= live;
        if data.sampled {
            self.apply(fields, &mut data);
        }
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
        if let Some(data) = span.extensions_mut().get_mut::<SpanData>() {
            self.apply(fields, data);
        }
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let meta = event.metadata();
        let level = level(meta.level());
        let client = &self.client;
        let logs = self.logs && client.logs_at(level);
        let breadcrumbs = self.breadcrumbs && level >= Level::Info;
        // The SDK's own lines go out under the target `tasalio`.
        if (level < Level::Error && !logs && !breadcrumbs) || meta.target() == "tasalio" || ours() {
            return;
        }
        if client.live().is_none() {
            return;
        }
        let mut fields = Fields::default();
        event.record(&mut fields);
        let span = ctx.event_span(event);
        let ids = span.as_ref().and_then(|s| {
            let mut ext = s.extensions_mut();
            let data = ext.get_mut::<SpanData>()?;
            data.error |= level >= Level::Error && !data.ok;
            (!foreign(client, data)).then(|| (Some(data.trace_id.clone()), Some(data.span_id.clone())))
        });
        let (trace_id, span_id) = ids.unwrap_or_else(|| client.trace_ids());
        let mut attributes = fields.attributes;
        let first = fields.error.as_ref().and_then(|(chain, _)| chain.first());
        let message = match (fields.message, first) {
            (Some(message), _) => Some(message),
            (None, Some(first)) => {
                let (kind, value) = (first["type"].as_str().unwrap_or("Error"), first["value"].as_str().unwrap_or(""));
                Some(crate::client::exception_attributes(&mut attributes, kind, value))
            }
            (None, None) => None,
        };
        if breadcrumbs {
            let message = message.clone().unwrap_or_else(|| Value::Object(attributes.clone()).to_string());
            client.add_breadcrumb(json!({ "category": meta.target(), "message": message, "level": level.as_str() }));
        }
        if logs {
            if let Some(file) = meta.file() {
                attributes.insert("code.file.path".into(), json!(file));
            }
            if let Some(line) = meta.line() {
                attributes.insert("code.line.number".into(), json!(line));
            }
            client.log_record(level, message, attributes, trace_id, span_id, Some(meta.target()));
        }
        if level >= Level::Error {
            let exceptions = match (fields.error, fields.error_text) {
                (Some((exceptions, object)), _) => Some((exceptions, Some(object))),
                (None, Some(text)) => Some((vec![error::exception(&error::type_from_debug(&text), &text)], None)),
                _ => None,
            };
            if let Some((exceptions, object)) = exceptions {
                let mut error = Captured::new(exceptions, Stack::Here, "logger");
                error.object = object;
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
