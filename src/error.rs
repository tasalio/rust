//! Exceptions from Rust errors and panics: the `source()` chain thrown-first, frames crash-last.

use crate::util::truncate;
use serde_json::{Value, json};
use std::backtrace::Backtrace;
use std::collections::HashMap;
use std::error::Error;

const MAX_EXCEPTIONS: usize = 5;
const MAX_FRAMES: usize = 50;

/// Frames that belong to the panic and capture machinery, skipped from the crash end.
const MACHINERY: [&str; 14] = [
    "std::",
    "core::",
    "alloc::",
    "rust_begin_unwind",
    "rust_panic",
    "__rust",
    "tasalio::",
    "tracing::",
    "tracing_core::",
    "tracing_subscriber::",
    "anyhow::",
    "eyre::",
    "_rust_begin",
    "backtrace::",
];

/// Crates whose frames are not the app's when there is no file path to tell.
const NOT_APP: [&str; 16] = [
    "std::",
    "core::",
    "alloc::",
    "tokio::",
    "hyper::",
    "hyper_util::",
    "h2::",
    "tower::",
    "axum::",
    "actix_",
    "futures",
    "tracing",
    "tasalio::",
    "__rust",
    "rust_",
    "_start",
];

/// The type a `dyn Error` was made from, read off its `Debug` output: `ParseIntError { kind: .. }`
/// is `ParseIntError`. A `Debug` that starts with no identifier gives `Error`.
pub(crate) fn type_name(err: &dyn Error) -> String {
    type_from_debug(&format!("{err:?}"))
}

pub(crate) fn type_from_debug(debug: &str) -> String {
    let name: String = debug.chars().take_while(|c| c.is_alphanumeric() || *c == '_').collect();
    let rest = &debug[name.len()..];
    if name.is_empty()
        || !(rest.is_empty() || rest.starts_with([' ', '(', '{']))
        || name.chars().next().is_some_and(|c| c.is_ascii_digit())
    {
        "Error".into()
    } else {
        truncate(&name, 256)
    }
}

/// The exception chain of an error, the thrown one first; `frames` go on the first.
pub(crate) fn exceptions(err: &dyn Error, frames: Vec<Value>) -> Vec<Value> {
    let mut out = Vec::new();
    let mut current: Option<&dyn Error> = Some(err);
    while let Some(e) = current.take() {
        if out.len() == MAX_EXCEPTIONS {
            break;
        }
        out.push(exception(&type_name(e), &e.to_string(), Vec::new()));
        current = e.source();
    }
    if let Some(first) = out.first_mut() {
        first["stack"] = Value::Array(frames);
    }
    out
}

pub(crate) fn exception(kind: &str, value: &str, frames: Vec<Value>) -> Value {
    json!({ "type": truncate(kind, 256), "value": truncate(value, 8192), "stack": frames })
}

/// Frames of a captured backtrace, crash-last, without the panic and capture machinery.
pub(crate) fn frames(backtrace: &Backtrace) -> Vec<Value> {
    parse(&backtrace.to_string())
}

/// Parses std's backtrace text (`  3: crate::f\n      at ./src/main.rs:4:5`). Frames come innermost
/// first; the wire wants them crash-last, columns 0-based.
pub(crate) fn parse(text: &str) -> Vec<Value> {
    let mut raw: Vec<(String, Option<Location>)> = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if let Some(location) = line.strip_prefix("at ") {
            if let Some(last) = raw.last_mut().filter(|f| f.1.is_none()) {
                last.1 = parse_location(location);
            }
        } else if let Some((index, function)) = line.split_once(": ") {
            if index.chars().all(|c| c.is_ascii_digit()) && !index.is_empty() {
                raw.push((function.trim().to_owned(), None));
            }
        }
    }
    let skip = raw
        .iter()
        .take_while(|(f, at)| machinery(f) || at.as_ref().is_some_and(|(file, ..)| file.contains("/tracing-")))
        .count();
    let mut files: HashMap<String, Option<Vec<String>>> = HashMap::new();
    let mut frames: Vec<Value> = raw[skip..]
        .iter()
        .take(MAX_FRAMES)
        .map(|(function, location)| {
            let function = strip_hash(function);
            let mut frame = json!({ "function": truncate(function, 512) });
            match location {
                Some((file, line, col)) => {
                    let in_app = in_app_file(file);
                    frame["file"] = json!(truncate(file, 512));
                    frame["line"] = json!(line);
                    if let Some(col) = col {
                        frame["col"] = json!(col.saturating_sub(1));
                    }
                    frame["in_app"] = json!(in_app && !NOT_APP.iter().any(|p| function.starts_with(p)));
                    if in_app {
                        add_source(&mut frame, file, *line, &mut files);
                    }
                }
                None => {
                    frame["in_app"] = json!(!NOT_APP.iter().any(|p| function.trim_start_matches('<').starts_with(p)))
                }
            }
            frame
        })
        .collect();
    frames.reverse();
    frames
}

fn machinery(function: &str) -> bool {
    let f = function.trim_start_matches('<');
    MACHINERY.iter().any(|p| f.starts_with(p)) || f.starts_with("<tasalio::") || f.contains(" as tasalio::")
}

fn strip_hash(function: &str) -> &str {
    match function.rsplit_once("::h") {
        Some((head, hash)) if hash.len() == 16 && hash.bytes().all(|b| b.is_ascii_hexdigit()) => head,
        _ => function,
    }
}

/// File, line and, when known, column.
type Location = (String, u64, Option<u64>);

fn parse_location(location: &str) -> Option<Location> {
    let (rest, last) = location.rsplit_once(':')?;
    let last: u64 = last.parse().ok()?;
    match rest.rsplit_once(':').and_then(|(file, line)| Some((file, line.parse::<u64>().ok()?))) {
        Some((file, line)) => Some((file.to_owned(), line, Some(last))),
        None => Some((rest.to_owned(), last, None)),
    }
}

fn in_app_file(file: &str) -> bool {
    !(file.starts_with("/rustc/")
        || file.contains("/.cargo/registry/")
        || file.contains("/.cargo/git/")
        || file.contains("/rustlib/")
        || file.contains("\\.cargo\\registry\\"))
}

fn add_source(frame: &mut Value, file: &str, line: u64, files: &mut HashMap<String, Option<Vec<String>>>) {
    let lines = files.entry(file.to_owned()).or_insert_with(|| {
        let meta = std::fs::metadata(file).ok()?;
        if meta.len() > 1 << 20 {
            return None;
        }
        Some(std::fs::read_to_string(file).ok()?.lines().map(|l| truncate(l, 512)).collect())
    });
    let Some(lines) = lines else { return };
    let index = (line as usize).wrapping_sub(1);
    let Some(current) = lines.get(index) else { return };
    frame["context_line"] = json!(current);
    frame["pre_context"] = json!(lines[index.saturating_sub(5)..index]);
    frame["post_context"] = json!(lines[index + 1..(index + 6).min(lines.len())]);
}

/// The panic message, whatever was passed to `panic!`.
pub(crate) fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|s| (*s).to_owned())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "Box<dyn Any>".into())
}

#[cfg(feature = "eyre")]
/// The backtrace text a `Debug` report carries after `Stack backtrace:` (eyre's default handler).
pub(crate) fn backtrace_in(report: &str) -> Option<&str> {
    report.split_once("Stack backtrace:").map(|(_, rest)| rest)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_std_backtrace_crash_last() {
        let text = "   0: rust_begin_unwind\n             at /rustc/abc/library/std/src/panicking.rs:665:5\n   1: core::panicking::panic_fmt\n   2: app::handler::h0123456789abcdef\n             at ./src/missing.rs:12:9\n   3: tokio::runtime::task\n             at /Users/x/.cargo/registry/src/tokio-1/src/rt.rs:3:1\n   4: app::main\n";
        let frames = parse(text);
        assert_eq!(frames.len(), 3);
        assert_eq!(frames[0]["function"], "app::main");
        assert_eq!(frames[1]["in_app"], false);
        assert_eq!(frames[2]["function"], "app::handler");
        assert_eq!(frames[2]["col"], 8);
        assert_eq!(frames[2]["in_app"], true);
    }

    #[test]
    fn type_from_debug() {
        let e = "x".parse::<i32>().unwrap_err();
        assert_eq!(type_name(&e), "ParseIntError");
        let io = std::io::Error::other("boom");
        assert_eq!(type_name(&io), "Custom");
    }
}
