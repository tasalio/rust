//! The small tracer: W3C headers in and out, spans and log records as OTLP/JSON.

use crate::json::Quoted;
use crate::util;
use crate::{Map, Value, json};
use std::fmt::Write;
use std::time::Instant;

pub(crate) const SERVER: u8 = 2;
pub(crate) const CLIENT: u8 = 3;
pub(crate) const INTERNAL: u8 = 1;

/// `00-<trace>-<span>-<flags>`: (trace id, parent span id, sampled).
pub(crate) fn parse_traceparent(header: &str) -> Option<(String, String, bool)> {
    let parts: Vec<&str> = header.trim().split('-').collect();
    let [version, trace, span, flags, ..] = parts.as_slice() else { return None };
    let hex =
        |s: &str, n: usize| s.len() == n && s.bytes().all(|b| b.is_ascii_hexdigit()) && s.bytes().any(|b| b != b'0');
    if version.len() != 2 || *version == "ff" || !hex(trace, 32) || !hex(span, 16) || flags.len() != 2 {
        return None;
    }
    let flags = u8::from_str_radix(flags, 16).ok()?;
    Some((trace.to_lowercase(), span.to_lowercase(), flags & 1 == 1))
}

pub(crate) fn traceparent(trace_id: &str, span_id: &str, sampled: bool) -> String {
    format!("00-{trace_id}-{span_id}-{}", if sampled { "01" } else { "00" })
}

/// `tasalio.device_id` and `tasalio.session_id` from a `baggage` header, still unvalidated.
pub(crate) fn parse_baggage(header: &str) -> (Option<String>, Option<String>) {
    (baggage_member(header, "tasalio.device_id"), baggage_member(header, "tasalio.session_id"))
}

/// The last value of the `name` member of a `baggage` header, still unvalidated.
pub(crate) fn baggage_member(header: &str, name: &str) -> Option<String> {
    header.split(',').rev().find_map(|member| {
        let (key, value) = member.split(';').next()?.split_once('=')?;
        (key.trim() == name).then(|| util::percent_decode(value.trim()))
    })
}

/// `tsl_did` and the session part of `tsl_ses` from a `Cookie` header.
pub(crate) fn parse_cookies(header: &str) -> (Option<String>, Option<String>) {
    let mut out = (None, None);
    for pair in header.split(';') {
        let Some((name, value)) = pair.split_once('=') else { continue };
        let value = util::percent_decode(value.trim());
        match name.trim() {
            "tsl_did" => out.0 = Some(value),
            "tsl_ses" => out.1 = value.split('.').next().map(str::to_owned),
            _ => {}
        }
    }
    out
}

pub(crate) fn host_of(url: &str) -> &str {
    let rest = url.split_once("://").map_or(url, |(_, r)| r);
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    let authority = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    if authority.starts_with('[') {
        return authority.split(']').next().map_or(authority, |h| &authority[..h.len() + 1]);
    }
    authority.split(':').next().unwrap_or(authority)
}

pub(crate) fn without_query(url: &str) -> &str {
    url.split(['?', '#']).next().unwrap_or(url)
}

/// A path without its query, with ids, emails and token-like segments as `*` (SPEC section 19).
pub(crate) fn reduce_path(path: &str) -> String {
    let segments = without_query(path).split('/').map(|segment| {
        let s = util::percent_decode(segment);
        let long = s.chars().count() >= 16;
        let id = (!s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
            || s.contains('@')
            || (long
                && (s.bytes().any(|b| b.is_ascii_digit()) || s.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-')));
        if id { "*" } else { segment }
    });
    segments.collect::<Vec<_>>().join("/")
}

/// A URL without userinfo, query and fragment, its path reduced.
pub(crate) fn reduce_url(url: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else { return reduce_path(url) };
    let (authority, path) = rest.split_at(rest.find(['/', '?', '#']).unwrap_or(rest.len()));
    let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    format!("{scheme}://{host}{}", reduce_path(path))
}

/// One OTLP `KeyValue`.
pub(crate) fn attribute(key: &str, value: &Value) -> Value {
    let value = match value {
        Value::String(s) => json!({ "stringValue": s }),
        Value::Bool(b) => json!({ "boolValue": b }),
        Value::Int(n) => json!({ "intValue": n.to_string() }),
        Value::Float(n) => json!({ "doubleValue": n }),
        Value::Null => json!({ "stringValue": "" }),
        other => json!({ "stringValue": other.to_string() }),
    };
    json!({ "key": key, "value": value })
}

pub(crate) fn attributes(map: &Map<String, Value>) -> Value {
    Value::Array(map.iter().map(|(k, v)| attribute(k, v)).collect())
}

/// One attribute as the JSON text [`attribute`] builds.
fn write_attribute(out: &mut String, key: &str, value: &Value) {
    let _ = write!(out, "{{\"key\":{},\"value\":", Quoted(key));
    let _ = match value {
        Value::String(s) => write!(out, "{{\"stringValue\":{}}}}}", Quoted(s)),
        Value::Bool(b) => write!(out, "{{\"boolValue\":{b}}}}}"),
        Value::Int(n) => write!(out, "{{\"intValue\":\"{n}\"}}}}"),
        other => write!(out, "{}}}", attribute(key, other)["value"]),
    };
}

pub(crate) struct SpanData {
    pub trace_id: String,
    pub span_id: String,
    pub parent: Option<String>,
    pub name: String,
    pub kind: u8,
    pub start: u128,
    /// The same moment on the monotonic clock: a duration never follows the wall clock's steps.
    pub began: Instant,
    pub attributes: Map<String, Value>,
    pub sampled: bool,
    pub error: bool,
    pub ok: bool,
    pub trace: Option<crate::scope::Trace>,
}

impl SpanData {
    #[cfg(feature = "tracing")]
    pub(crate) fn child(&self) -> SpanData {
        SpanData {
            trace_id: self.trace_id.clone(),
            span_id: util::hex_id(8),
            parent: Some(self.span_id.clone()),
            name: String::new(),
            kind: INTERNAL,
            start: util::now_nanos(),
            began: Instant::now(),
            attributes: Map::new(),
            sampled: self.sampled,
            error: false,
            ok: false,
            trace: self.trace.clone(),
        }
    }

    fn end(&self) -> u128 {
        self.start + self.began.elapsed().as_nanos()
    }

    /// The JSON text of [`to_otlp`](Self::to_otlp) with `more` string attributes after the span's
    /// own, written without the tree: a request's span costs a few allocations, not one a field.
    pub(crate) fn otlp_text(&self, more: &[(&str, String)]) -> String {
        let mut out = String::with_capacity(512);
        out.push_str("{\"attributes\":[");
        for (key, value) in &self.attributes {
            write_attribute(&mut out, key, value);
            out.push(',');
        }
        for (key, value) in more {
            let _ = write!(out, "{{\"key\":{},\"value\":{{\"stringValue\":{}}}}},", Quoted(key), Quoted(value));
        }
        if out.ends_with(',') {
            out.pop();
        }
        let _ = write!(
            out,
            "],\"endTimeUnixNano\":\"{}\",\"kind\":{},\"name\":{},",
            self.end(),
            self.kind,
            Quoted(&self.name)
        );
        if let Some(parent) = &self.parent {
            let _ = write!(out, "\"parentSpanId\":{},", Quoted(parent));
        }
        let code = if self.error {
            2
        } else if self.ok {
            1
        } else {
            0
        };
        let _ = write!(
            out,
            "\"spanId\":{},\"startTimeUnixNano\":\"{}\",\"status\":{{\"code\":{code}}},\"traceId\":{}}}",
            Quoted(&self.span_id),
            self.start,
            Quoted(&self.trace_id)
        );
        out
    }

    pub(crate) fn to_otlp(&self) -> Value {
        let mut span = json!({
            "traceId": self.trace_id,
            "spanId": self.span_id,
            "name": self.name,
            "kind": self.kind,
            "startTimeUnixNano": self.start.to_string(),
            "endTimeUnixNano": self.end().to_string(),
            "attributes": attributes(&self.attributes),
            "status": { "code": if self.error { 2 } else if self.ok { 1 } else { 0 } },
        });
        if let Some(parent) = &self.parent {
            span["parentSpanId"] = json!(parent);
        }
        span
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_span_written_as_text_is_the_span_built_as_a_tree() {
        let mut span = SpanData {
            trace_id: "4bf92f3577b34da6a3ce929d0e0e4736".into(),
            span_id: "00f067aa0ba902b7".into(),
            parent: Some("b7ad6b7169203331".into()),
            name: "GET /users/{id} \"quoted\"".into(),
            kind: SERVER,
            start: 1_700_000_000_000_000_000,
            began: Instant::now(),
            attributes: Map::new(),
            sampled: true,
            error: true,
            ok: false,
            trace: None,
        };
        let attributes = json!({ "s": "a\"b\n", "i": -3, "t": true, "f": 1.5, "n": null, "list": [1, "two"] });
        span.attributes = attributes.as_object().unwrap().clone();
        let parse = |text: String| text.parse::<Value>().unwrap();
        let (mut text, mut tree) = (parse(span.otlp_text(&[])), span.to_otlp());
        for value in [&mut text, &mut tree] {
            value["endTimeUnixNano"] = Value::Null;
        }
        assert_eq!(text, tree);
        span.parent = None;
        let more = [("user.id", "u1".to_owned())];
        let with = parse(span.otlp_text(&more));
        assert_eq!(with["attributes"].as_array().unwrap().last(), Some(&attribute("user.id", &json!("u1"))));
        assert!(with.get("parentSpanId").is_none());
    }

    #[test]
    fn headers() {
        let tp = parse_traceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01").unwrap();
        assert_eq!(tp, ("4bf92f3577b34da6a3ce929d0e0e4736".into(), "00f067aa0ba902b7".into(), true));
        assert!(parse_traceparent("00-00000000000000000000000000000000-00f067aa0ba902b7-01").is_none());
        assert_eq!(parse_baggage("other=1, tasalio.device_id=d%207;p=1"), (Some("d 7".into()), None));
        assert_eq!(parse_cookies("a=b; tsl_ses=s-9.1.2"), (None, Some("s-9".into())));
        assert_eq!(host_of("https://user@api.internal:8443/x?y"), "api.internal");
    }

    #[test]
    fn privacy_fixture() {
        let cases: Value = include_str!("../spec/fixtures/privacy.json").parse().unwrap();
        for case in cases["cases"].as_array().unwrap() {
            let (input, out) = (case["in"].as_str(), case["out"].as_str());
            match case["kind"].as_str() {
                Some("path") => assert_eq!(Some(reduce_path(input.unwrap()).as_str()), out, "{}", case["name"]),
                Some("url") => assert_eq!(Some(reduce_url(input.unwrap()).as_str()), out, "{}", case["name"]),
                _ => {}
            }
        }
    }
}
