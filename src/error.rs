//! Exceptions from Rust errors and panics: the `source()` chain thrown-first, frames crash-last.

use crate::Options;
use crate::util::truncate;
use crate::{Value, json};
use std::backtrace::Backtrace;
use std::collections::HashMap;
use std::error::Error;
use std::sync::{Arc, Mutex};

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

/// Crates and runtime symbols whose frames are not the app's when there is no file path to tell.
const NOT_APP: [&str; 26] = [
    "std::",
    "core::",
    "alloc::",
    "tokio::",
    "hyper::",
    "hyper_util::",
    "h2::",
    "tower::",
    "axum::",
    "actix_web::",
    "actix_http::",
    "actix_server::",
    "actix_service::",
    "actix_rt::",
    "futures::",
    "futures_util::",
    "futures_core::",
    "futures_executor::",
    "tracing::",
    "tracing_core::",
    "tracing_subscriber::",
    "tasalio::",
    "__rust",
    "rust_begin_unwind",
    "rust_panic",
    "_start",
];

/// The type a `dyn Error` was made from, read off its `Debug` output: `ParseIntError { kind: .. }`
/// is `ParseIntError`. A `Debug` that starts with no identifier gives `Error`. An `io::Error`
/// is named by the error it wraps, else by its kind (`NotFound`).
pub(crate) fn type_name(err: &(dyn Error + 'static)) -> String {
    if let Some(io) = err.downcast_ref::<std::io::Error>() {
        let inner = io.get_ref().map(|inner| type_name(inner)).filter(|name| name != "Error");
        return inner.unwrap_or_else(|| format!("{:?}", io.kind()));
    }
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

/// The exception chain of an error, the thrown one first.
pub(crate) fn exceptions(err: &(dyn Error + 'static)) -> Vec<Value> {
    let mut out = Vec::new();
    let mut current: Option<&(dyn Error + 'static)> = Some(err);
    while let Some(e) = current.take() {
        if out.len() == MAX_EXCEPTIONS {
            break;
        }
        out.push(exception(&type_name(e), &e.to_string()));
        current = e.source();
    }
    out
}

pub(crate) fn exception(kind: &str, value: &str) -> Value {
    json!({ "type": truncate(kind, 256), "value": truncate(value, 8192 + crate::redact::SLACK), "stack": [] })
}

/// Frames of a captured backtrace, crash-last, without the panic and capture machinery.
pub(crate) fn frames(backtrace: &Backtrace, opts: &Options) -> Vec<Value> {
    parse(&backtrace.to_string(), opts)
}

/// Parses std's backtrace text (`  3: crate::f\n      at ./src/main.rs:4:5`). Frames come innermost
/// first; the wire wants them crash-last, columns 0-based. Source lines go on the crashing frame
/// and the deepest in-app one, the two the server keeps them for.
pub(crate) fn parse(text: &str, opts: &Options) -> Vec<Value> {
    let mut raw: Vec<(String, Option<Location>)> = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if let Some(location) = line.strip_prefix("at ") {
            if let Some(last) = raw.last_mut().filter(|f| f.1.is_none()) {
                last.1 = parse_location(location);
            }
        } else if let Some((index, function)) = line.split_once(": ")
            && index.chars().all(|c| c.is_ascii_digit())
            && !index.is_empty()
        {
            raw.push((function.trim().to_owned(), None));
        }
    }
    let skip = raw
        .iter()
        .take_while(|(f, at)| machinery(f) || at.as_ref().is_some_and(|(file, ..)| file.contains("/tracing-")))
        .count();
    let mut deepest_app = true;
    let mut frames: Vec<Value> = raw[skip..]
        .iter()
        .take(MAX_FRAMES)
        .enumerate()
        .map(|(i, (function, location))| {
            let function = strip_hash(function);
            let path = function.trim_start_matches('<');
            let listed = |list: &[String]| list.iter().any(|p| !p.is_empty() && path.starts_with(p.as_str()));
            let guess = location.as_ref().is_none_or(|(file, ..)| in_app_file(file))
                && !NOT_APP.iter().any(|p| path.starts_with(p));
            let in_app = listed(&opts.in_app_include) || (guess && !listed(&opts.in_app_exclude));
            let mut frame = json!({ "function": truncate(function, 512), "in_app": in_app });
            if let Some((file, line, col)) = location {
                frame["file"] = json!(truncate(file, 512));
                frame["line"] = json!(line);
                if let Some(col) = col {
                    frame["col"] = json!(col.saturating_sub(1));
                }
                if i == 0 || (in_app && deepest_app) {
                    add_source(&mut frame, file, *line, opts.source_context_lines);
                }
            }
            deepest_app &= !in_app;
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

/// Not the toolchain's sources, nor a dependency under any `CARGO_HOME` (`~/.cargo`, or
/// `/usr/local/cargo` in the official Docker images).
fn in_app_file(file: &str) -> bool {
    let file = file.replace('\\', "/");
    !(file.starts_with("/rustc/")
        || file.contains("/registry/src/")
        || file.contains("/git/checkouts/")
        || file.contains("/rustlib/"))
}

pub(crate) const MAX_LINE: usize = 256;

type Lines = Option<Arc<Vec<String>>>;

/// Source files read so far, process-wide; at most 64, then it starts over.
static FILES: Mutex<Option<HashMap<String, Lines>>> = Mutex::new(None);

fn add_source(frame: &mut Value, file: &str, line: u64, around: usize) {
    if around == 0 {
        return;
    }
    let lines = {
        let mut files = FILES.lock().unwrap_or_else(|e| e.into_inner());
        let files = files.get_or_insert_with(HashMap::new);
        if files.len() >= 64 && !files.contains_key(file) {
            files.clear();
        }
        files
            .entry(file.to_owned())
            .or_insert_with(|| {
                // A FIFO would block the read: regular files only, and none over 2 MB.
                let meta = std::fs::metadata(file).ok()?;
                if !meta.is_file() || meta.len() > 2 << 20 {
                    return None;
                }
                let cut = |l: &str| truncate(l, MAX_LINE + crate::redact::SLACK);
                Some(Arc::new(std::fs::read_to_string(file).ok()?.lines().map(cut).collect()))
            })
            .clone()
    };
    let Some(lines) = lines else { return };
    let index = (line as usize).wrapping_sub(1);
    let Some(current) = lines.get(index) else { return };
    frame["context_line"] = json!(current);
    frame["pre_context"] = json!(&lines[index.saturating_sub(around)..index]);
    frame["post_context"] = json!(&lines[index + 1..(index + 1 + around).min(lines.len())]);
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
        let frames = parse(text, &Options::default());
        assert_eq!(frames.len(), 3);
        assert_eq!(frames[0]["function"], "app::main");
        assert_eq!(frames[1]["in_app"], false);
        assert_eq!(frames[2]["function"], "app::handler");
        assert_eq!(frames[2]["col"], 8);
        assert_eq!(frames[2]["in_app"], true);
    }

    #[cfg(feature = "anyhow")]
    #[test]
    fn anyhow_messages_are_errors() {
        let err = anyhow::anyhow!("boom").context("while saving");
        let names: Vec<String> = exceptions(err.as_ref()).iter().map(|e| e["type"].to_string()).collect();
        assert_eq!(names, [r#""Error""#, r#""Error""#]);
    }

    #[test]
    fn in_app_knows_any_cargo_home_and_only_whole_crate_names() {
        let text = "   0: tokio::rt\n             at /usr/local/cargo/registry/src/index.crates.io-1949cf8c6b5b557f/tokio-1.0/src/rt.rs:3:1\n   1: dep::f\n             at C:\\Users\\x\\.cargo\\git\\checkouts\\dep-1\\src\\lib.rs:1:1\n   2: futures_app::run\n   3: tracing_setup::init\n   4: rust_service::main\n   5: futures_util::poll\n";
        let in_app: Vec<bool> = parse(text, &Options::default()).iter().map(|f| f["in_app"] == true).collect();
        assert_eq!(in_app, [false, true, true, true, false, false]);
    }

    #[test]
    fn in_app_include_and_exclude() {
        let text = "   0: vendored::call\n             at ./src/vendored.rs:1:1\n   1: tokio::spawn\n   2: app::main\n             at ./src/main.rs:2:1\n";
        let opts = Options::new().in_app_include(["tokio::"]).in_app_exclude(["vendored::"]);
        let in_app: Vec<bool> = parse(text, &opts).iter().map(|f| f["in_app"] == true).collect();
        assert_eq!(in_app, [true, true, false]);
    }

    #[test]
    fn type_from_debug() {
        let e = "x".parse::<i32>().unwrap_err();
        assert_eq!(type_name(&e), "ParseIntError");
        let io = std::io::Error::other("boom");
        assert_eq!(type_name(&io), "Other");
        let missing = std::fs::read("/nonexistent/tasalio").unwrap_err();
        assert_eq!(type_name(&missing), "NotFound");
        let wrapped = std::io::Error::other(e);
        assert_eq!(type_name(&wrapped), "ParseIntError");
    }
}
