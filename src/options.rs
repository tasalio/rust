use crate::transport::{HttpRequest, HttpResponse};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

/// A `before*` hook: gets the record as JSON, returns it (changed or not), or `None` to drop it.
pub type Hook = Arc<dyn Fn(Value) -> Option<Value> + Send + Sync>;

/// Where the SDK writes its own messages.
pub type Logger = Arc<dyn Fn(Level, &str) + Send + Sync>;

/// Replaces the HTTP client: one request in, one response out (status 0 for no answer). For tests.
pub type Transport = Arc<dyn Fn(HttpRequest) -> HttpResponse + Send + Sync>;

/// Severity of a log record, an error, or one of the SDK's own messages.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    Trace,
    Debug,
    Info,
    Warn,
    Error,
    Fatal,
}

impl Level {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Level::Trace => "trace",
            Level::Debug => "debug",
            Level::Info => "info",
            Level::Warn => "warn",
            Level::Error => "error",
            Level::Fatal => "fatal",
        }
    }

    pub(crate) fn severity(self) -> u8 {
        match self {
            Level::Trace => 1,
            Level::Debug => 5,
            Level::Info => 9,
            Level::Warn => 13,
            Level::Error => 17,
            Level::Fatal => 21,
        }
    }

    pub(crate) fn error_level(self) -> &'static str {
        match self {
            Level::Fatal => "fatal",
            Level::Error => "error",
            Level::Warn => "warning",
            _ => "info",
        }
    }
}

impl fmt::Display for Level {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Every option of the spec. Fields left `None` are read from their `TASALIO_*` environment
/// variable, then fall back to the default; a value set here always wins.
#[derive(Clone)]
pub struct Options {
    /// The project's secret key, `tsl_sk_…` (`TASALIO_KEY`). Without one the client is inert.
    pub key: Option<String>,
    /// Ingest address (`TASALIO_HOST`), default `https://in.tasalio.com`.
    pub host: Option<String>,
    /// `false` makes the client inert without a word (`TASALIO_ENABLED`).
    pub enabled: Option<bool>,
    /// Log every drop, hold and response (`TASALIO_DEBUG`).
    pub debug: Option<bool>,
    /// `TASALIO_RELEASE`, else the platform's commit variable. See [`release!`](crate::release).
    pub release: Option<String>,
    /// `TASALIO_ENVIRONMENT`, default `production`.
    pub environment: Option<String>,
    /// `service.name` on logs and spans (`TASALIO_SERVICE`), default the executable's name.
    pub service: Option<String>,
    pub errors: bool,
    pub events: bool,
    pub logs: bool,
    pub traces: bool,
    /// Random per occurrence, default 1.
    pub error_sample_rate: Option<f64>,
    /// Deterministic per person, default 1.
    pub event_sample_rate: Option<f64>,
    /// Decided at the root by trace id (`TASALIO_TRACES_SAMPLE_RATE`), default 1.
    pub traces_sample_rate: Option<f64>,
    /// Queued items that trigger a send, default 100.
    pub flush_at: usize,
    pub flush_interval_ms: u64,
    pub max_queue_size: usize,
    pub request_timeout_ms: u64,
    /// The whole budget of `close()`, default 2000.
    pub shutdown_timeout_ms: u64,
    /// Send request headers that identify a person (cookies, `Authorization`, client IPs).
    pub send_default_pii: bool,
    /// Added to the built-in list of keys whose values become `[Filtered]`.
    pub redacted_keys: Vec<String>,
    /// Errors whose type or message contains one of these are not sent.
    pub ignore_errors: Vec<String>,
    pub before_send: Option<Hook>,
    pub before_track: Option<Hook>,
    pub before_breadcrumb: Option<Hook>,
    pub before_send_log: Option<Hook>,
    pub before_send_span: Option<Hook>,
    /// `false` skips the panic hook, the only default integration.
    pub default_integrations: bool,
    /// Hosts (and their subdomains) whose outgoing requests get `traceparent` and `baggage`.
    pub trace_propagation_targets: Vec<String>,
    /// Tags on every error, re-applied by `reset()`.
    pub tags: BTreeMap<String, String>,
    pub logger: Option<Logger>,
    pub transport: Option<Transport>,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            key: None,
            host: None,
            enabled: None,
            debug: None,
            release: None,
            environment: None,
            service: None,
            errors: true,
            events: true,
            logs: true,
            traces: true,
            error_sample_rate: None,
            event_sample_rate: None,
            traces_sample_rate: None,
            flush_at: 100,
            flush_interval_ms: 5000,
            max_queue_size: 1000,
            request_timeout_ms: 10_000,
            shutdown_timeout_ms: 2000,
            send_default_pii: false,
            redacted_keys: Vec::new(),
            ignore_errors: Vec::new(),
            before_send: None,
            before_track: None,
            before_breadcrumb: None,
            before_send_log: None,
            before_send_span: None,
            default_integrations: true,
            trace_propagation_targets: Vec::new(),
            tags: BTreeMap::new(),
            logger: None,
            transport: None,
        }
    }
}

impl fmt::Debug for Options {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Options")
            .field("key", &self.key.as_ref().map(|_| "***"))
            .field("host", &self.host)
            .field("release", &self.release)
            .field("environment", &self.environment)
            .field("service", &self.service)
            .finish_non_exhaustive()
    }
}

const PLATFORM_RELEASE: [&str; 8] = [
    "VERCEL_GIT_COMMIT_SHA",
    "CF_PAGES_COMMIT_SHA",
    "RENDER_GIT_COMMIT",
    "RAILWAY_GIT_COMMIT_SHA",
    "FLY_IMAGE_REF",
    "HEROKU_SLUG_COMMIT",
    "GITHUB_SHA",
    "CI_COMMIT_SHA",
];

/// Options with every default and env var applied.
pub(crate) struct Config {
    pub key: String,
    pub host: String,
    pub enabled: bool,
    pub debug: bool,
    pub release: String,
    pub environment: String,
    pub service: String,
    pub traces_sample_rate: Option<f64>,
    pub opts: Options,
    /// Problems found while resolving, logged once the logger exists.
    pub warnings: Vec<String>,
}

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().map(|v| v.trim().to_owned()).filter(|v| !v.is_empty())
}

impl Config {
    pub(crate) fn resolve(mut opts: Options) -> Config {
        let mut warnings = Vec::new();
        for (name, rate) in [
            ("error_sample_rate", &mut opts.error_sample_rate),
            ("event_sample_rate", &mut opts.event_sample_rate),
            ("traces_sample_rate", &mut opts.traces_sample_rate),
        ] {
            if rate.is_some_and(|r| !(0.0..=1.0).contains(&r)) {
                warnings.push(format!("{name} must be a number from 0 to 1; using 1"));
                *rate = None;
            }
        }
        let mut flag = |name: &str, set: Option<bool>, default: bool| {
            set.or_else(|| {
                let raw = env(name)?;
                match raw.to_lowercase().as_str() {
                    "1" | "true" | "yes" | "on" => Some(true),
                    "0" | "false" | "no" | "off" => Some(false),
                    _ => {
                        warnings.push(format!("{name}={raw} is not a boolean; using {default}"));
                        None
                    }
                }
            })
            .unwrap_or(default)
        };
        let enabled = flag("TASALIO_ENABLED", opts.enabled, true);
        let debug = flag("TASALIO_DEBUG", opts.debug, false);
        let traces_sample_rate = opts.traces_sample_rate.or_else(|| {
            let raw = env("TASALIO_TRACES_SAMPLE_RATE")?;
            let rate = raw.parse::<f64>().ok().filter(|r| (0.0..=1.0).contains(r));
            if rate.is_none() {
                warnings.push(format!("TASALIO_TRACES_SAMPLE_RATE={raw} is not a number from 0 to 1; using 1"));
            }
            rate
        });
        let release = opts
            .release
            .clone()
            .or_else(|| env("TASALIO_RELEASE"))
            .or_else(|| PLATFORM_RELEASE.iter().find_map(|n| env(n)))
            .unwrap_or_default();
        let service = opts.service.clone().or_else(|| env("TASALIO_SERVICE")).unwrap_or_else(|| {
            std::env::current_exe()
                .ok()
                .and_then(|p| p.file_stem().map(|s| s.to_string_lossy().into_owned()))
                .unwrap_or_else(|| "rust".into())
        });
        Config {
            key: opts.key.clone().or_else(|| env("TASALIO_KEY")).unwrap_or_default(),
            host: opts
                .host
                .clone()
                .or_else(|| env("TASALIO_HOST"))
                .unwrap_or_else(|| "https://in.tasalio.com".into())
                .trim_end_matches('/')
                .to_owned(),
            enabled,
            debug,
            release,
            environment: opts
                .environment
                .clone()
                .or_else(|| env("TASALIO_ENVIRONMENT"))
                .unwrap_or_else(|| "production".into()),
            service,
            traces_sample_rate,
            opts,
            warnings,
        }
    }
}

/// The SDK's own messages: through the app's logger, rate-limited to one line per cause a minute,
/// and never able to fail into the caller.
pub(crate) struct Diag {
    logger: Option<Logger>,
    debug: bool,
    seen: std::sync::Mutex<std::collections::HashMap<&'static str, std::time::Instant>>,
}

impl Diag {
    pub(crate) fn new(logger: Option<Logger>, debug: bool) -> Diag {
        Diag { logger, debug, seen: Default::default() }
    }

    /// `cause` groups repeats: the same cause logs at most once a minute unless `debug` is on.
    pub(crate) fn log(&self, level: Level, cause: &'static str, message: &str) {
        if level < Level::Warn && !self.debug {
            return;
        }
        if !self.debug {
            let mut seen = self.seen.lock().unwrap_or_else(|e| e.into_inner());
            let now = std::time::Instant::now();
            if seen.get(cause).is_some_and(|at| now.duration_since(*at).as_secs() < 60) {
                return;
            }
            seen.insert(cause, now);
        }
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match &self.logger {
            Some(logger) => logger(level, message),
            None => default_log(level, message),
        }));
    }

    pub(crate) fn debug(&self, message: &str) {
        if self.debug {
            self.log(Level::Debug, "debug", message);
        }
    }
}

#[cfg(feature = "tracing")]
fn default_log(level: Level, message: &str) {
    match level {
        Level::Trace | Level::Debug => ::tracing::debug!(target: "tasalio", "{message}"),
        Level::Info => ::tracing::info!(target: "tasalio", "{message}"),
        Level::Warn => ::tracing::warn!(target: "tasalio", "{message}"),
        Level::Error | Level::Fatal => ::tracing::error!(target: "tasalio", "{message}"),
    }
}

#[cfg(not(feature = "tracing"))]
fn default_log(level: Level, message: &str) {
    eprintln!("[tasalio] {level}: {message}");
}
