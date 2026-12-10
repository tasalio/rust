use crate::transport::{HttpRequest, HttpResponse};
use crate::{Map, Value};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

/// A `before*` hook: gets the record as JSON, returns it (changed or not), or `None` to drop it.
pub(crate) type Hook = Arc<dyn Fn(Value) -> Option<Value> + Send + Sync>;
pub(crate) type Sampler = Arc<dyn Fn(&SamplingContext) -> f64 + Send + Sync>;
pub(crate) type Logger = Arc<dyn Fn(Level, &str) + Send + Sync>;
pub(crate) type Transport = Arc<dyn Fn(HttpRequest) -> HttpResponse + Send + Sync>;
#[cfg(feature = "reqwest")]
pub(crate) type ReqwestClient = Arc<dyn Fn() -> ::reqwest::Result<::reqwest::blocking::Client> + Send + Sync>;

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

/// What [`Options::traces_sampler`] knows about a root span when it starts: its name and its
/// attributes, such as `http.request.method`, `http.route` and `url.path` on a request, or the
/// fields of a `tracing` span.
#[derive(Debug)]
#[non_exhaustive]
pub struct SamplingContext<'a> {
    pub name: &'a str,
    pub attributes: &'a Map<String, Value>,
}

/// Every option of the spec, set with builder methods:
/// `Options::new().key("tsl_sk_...").release(tasalio::release!())`.
///
/// Options left unset are read from their `TASALIO_*` environment variable, then fall back to the
/// default; a value set here always wins.
#[derive(Clone)]
pub struct Options {
    pub(crate) key: Option<String>,
    pub(crate) host: Option<String>,
    pub(crate) enabled: Option<bool>,
    pub(crate) debug: Option<bool>,
    pub(crate) release: Option<String>,
    pub(crate) environment: Option<String>,
    pub(crate) service: Option<String>,
    pub(crate) errors: bool,
    pub(crate) events: bool,
    pub(crate) logs: bool,
    pub(crate) traces: bool,
    pub(crate) error_sample_rate: Option<f64>,
    pub(crate) event_sample_rate: Option<f64>,
    pub(crate) traces_sample_rate: Option<f64>,
    pub(crate) traces_sampler: Option<Sampler>,
    pub(crate) flush_at: usize,
    pub(crate) flush_interval_ms: u64,
    pub(crate) max_queue_size: usize,
    pub(crate) max_queue_bytes: usize,
    pub(crate) max_batch_size: usize,
    pub(crate) request_timeout_ms: u64,
    pub(crate) shutdown_timeout_ms: u64,
    pub(crate) handle_signals: Option<bool>,
    pub(crate) heartbeats: Option<bool>,
    pub(crate) log_level: Option<Option<Level>>,
    pub(crate) max_logs_per_second: Option<u32>,
    pub(crate) max_errors_per_minute: u32,
    pub(crate) source_context_lines: usize,
    pub(crate) server_name: Option<String>,
    pub(crate) redact_values: Vec<String>,
    pub(crate) redact_env_values: bool,
    pub(crate) request_headers: Vec<String>,
    pub(crate) send_default_pii: bool,
    pub(crate) attach_stacktrace: bool,
    pub(crate) in_app_include: Vec<String>,
    pub(crate) in_app_exclude: Vec<String>,
    pub(crate) redacted_keys: Vec<String>,
    pub(crate) ignore_errors: Vec<String>,
    pub(crate) before_send: Option<Hook>,
    pub(crate) before_track: Option<Hook>,
    pub(crate) before_breadcrumb: Option<Hook>,
    pub(crate) before_send_log: Option<Hook>,
    pub(crate) before_send_span: Option<Hook>,
    pub(crate) default_integrations: bool,
    pub(crate) trace_propagation_targets: Vec<String>,
    pub(crate) tags: BTreeMap<String, String>,
    pub(crate) logger: Option<Logger>,
    pub(crate) transport: Option<Transport>,
    #[cfg(feature = "reqwest")]
    pub(crate) reqwest_client: Option<ReqwestClient>,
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
            traces_sampler: None,
            flush_at: 100,
            flush_interval_ms: 5000,
            max_queue_size: 10_000,
            max_queue_bytes: 16 << 20,
            max_batch_size: 1000,
            request_timeout_ms: 10_000,
            shutdown_timeout_ms: 2000,
            handle_signals: None,
            heartbeats: None,
            log_level: None,
            max_logs_per_second: None,
            max_errors_per_minute: 100,
            source_context_lines: 5,
            server_name: None,
            redact_values: Vec::new(),
            redact_env_values: true,
            request_headers: Vec::new(),
            send_default_pii: false,
            attach_stacktrace: false,
            in_app_include: Vec::new(),
            in_app_exclude: Vec::new(),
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
            #[cfg(feature = "reqwest")]
            reqwest_client: None,
        }
    }
}

fn strings(items: impl IntoIterator<Item = impl Into<String>>) -> Vec<String> {
    items.into_iter().map(Into::into).collect()
}

macro_rules! setters {
    ($($(#[$doc:meta])* $name:ident($v:ident: $t:ty) = $e:expr;)*) => {
        impl Options {
            $($(#[$doc])* pub fn $name(mut self, $v: $t) -> Self { self.$name = $e; self })*
        }
    };
}

setters! {
    /// The project's secret key, `tsl_sk_…` (`TASALIO_KEY`). Without one the client is inert.
    key(v: impl Into<String>) = Some(v.into());
    /// Ingest address (`TASALIO_HOST`), default `https://in.tasalio.com`.
    host(v: impl Into<String>) = Some(v.into());
    /// `false` makes the client inert without a word (`TASALIO_ENABLED`).
    enabled(v: bool) = Some(v);
    /// Logs every drop, hold and response (`TASALIO_DEBUG`).
    debug(v: bool) = Some(v);
    /// `TASALIO_RELEASE`, else the platform's or CI's commit variable. See [`release!`](crate::release).
    release(v: impl Into<String>) = Some(v.into());
    /// `TASALIO_ENVIRONMENT`, default `production`.
    environment(v: impl Into<String>) = Some(v.into());
    /// `service.name` on logs and spans (`TASALIO_SERVICE`), default the executable's name.
    service(v: impl Into<String>) = Some(v.into());
    /// `false` sends no errors.
    errors(v: bool) = v;
    /// `false` sends no events.
    events(v: bool) = v;
    /// `false` sends no logs.
    logs(v: bool) = v;
    /// `false` sends no spans.
    traces(v: bool) = v;
    /// Random per occurrence, from 0 to 1, default 1.
    error_sample_rate(v: f64) = Some(v);
    /// Deterministic per person, from 0 to 1, default 1.
    event_sample_rate(v: f64) = Some(v);
    /// Decided at the root by trace id (`TASALIO_TRACES_SAMPLE_RATE`), default 1.
    traces_sample_rate(v: f64) = Some(v);
    /// The rate, from 0 to 1, for each root span without an incoming `traceparent`, in place of
    /// `traces_sample_rate`; still decided by trace id. Child spans follow their root.
    traces_sampler(f: impl Fn(&SamplingContext) -> f64 + Send + Sync + 'static) = Some(Arc::new(f));
    /// Queued records that trigger a send, default 100.
    flush_at(v: usize) = v;
    /// Default 5000.
    flush_interval_ms(v: u64) = v;
    /// Records kept while the host is down, default 10000: one cap for events, identifies and
    /// errors, and the same cap again for logs and spans, which never push the others out.
    max_queue_size(v: usize) = v;
    /// Bytes kept across every queue, default 16 MiB; the oldest span goes first, then the
    /// oldest log, then the oldest event, an error last.
    max_queue_bytes(v: usize) = v;
    /// Records in one request, default 1000. Halves after a timeout or a reset, down to 1, and
    /// returns after an accepted request.
    max_batch_size(v: usize) = v;
    /// One deadline per request, from name resolution to the last byte of the answer, default 10000.
    request_timeout_ms(v: u64) = v;
    /// The whole budget of `close()`, and of the flush after a panic or a signal, default 2000.
    shutdown_timeout_ms(v: u64) = v;
    /// `false` leaves `SIGTERM` and `SIGINT` alone (`TASALIO_HANDLE_SIGNALS`); call `close()`
    /// yourself. Default `true`: [`init`](crate::init) flushes on either, then lets the signal
    /// do what it would have done. Unix only.
    handle_signals(v: bool) = Some(v);
    /// Whether heartbeats are sent (`TASALIO_HEARTBEATS`). Default `true`, and `false` when the
    /// environment is `development`, `dev`, `local`, `test` or `testing`. `TASALIO_HEARTBEATS=all`
    /// reads as the default: only the jobs you name check in.
    heartbeats(v: bool) = Some(v);
    /// The lowest level sent as a log record, whatever logger it came through
    /// (`TASALIO_LOG_LEVEL`), default `Level::Info`. `None` sends no logs.
    log_level(v: impl Into<Option<Level>>) = Some(v.into());
    /// Log records admitted a second (`TASALIO_MAX_LOGS_PER_SECOND`), default 1000, after a
    /// burst of ten times that; the newest beyond it are dropped and counted. 0 turns the limit off.
    max_logs_per_second(v: u32) = Some(v);
    /// Occurrences of one error sent a minute, default 100.
    max_errors_per_minute(v: u32) = v;
    /// Lines of source sent around a frame, default 5; 0 sends none.
    source_context_lines(v: usize) = v;
    /// Sent as `host.name`. The machine's own name is never read.
    server_name(v: impl Into<String>) = Some(v.into());
    /// Secrets, of 8 bytes or more, replaced with `[Filtered]` in every string sent. The key
    /// is always one of them.
    redact_values(v: impl IntoIterator<Item = impl Into<String>>) = strings(v);
    /// `false` stops reading the environment for secrets. Default `true`: the value of every
    /// variable whose name matches the redaction list is treated like `redact_values`, but for
    /// `PWD` and `OLDPWD`.
    redact_env_values(v: bool) = v;
    /// Request headers sent with an error beside the seven safe ones. A sensitive name still
    /// sends `[Filtered]`, and a client address still needs `send_default_pii`.
    request_headers(v: impl IntoIterator<Item = impl Into<String>>) = strings(v);
    /// Keeps request headers that identify a person (cookies, `Authorization`, client IPs).
    send_default_pii(v: bool) = v;
    /// Captures a stack for `capture_error`, `capture_message` and tracing `ERROR` events.
    /// Default `false`: panics always carry their stack, anyhow and eyre errors the backtrace
    /// they captured.
    attach_stacktrace(v: bool) = v;
    /// Function path prefixes that are your code, such as `my_app::`. Wins over `in_app_exclude`.
    in_app_include(v: impl IntoIterator<Item = impl Into<String>>) = strings(v);
    /// Function path prefixes that are not your code, such as `my_vendored_sdk::`.
    in_app_exclude(v: impl IntoIterator<Item = impl Into<String>>) = strings(v);
    /// Added to the built-in list of keys whose values become `[Filtered]`: words (`plan code`
    /// matches `planCode` and `plan_code`), or a pattern written `/…/i`.
    redacted_keys(v: impl IntoIterator<Item = impl Into<String>>) = strings(v);
    /// Errors whose type or message contains one of these are not sent.
    ignore_errors(v: impl IntoIterator<Item = impl Into<String>>) = strings(v);
    /// Changes an error (as JSON) or drops it with `None`.
    before_send(f: impl Fn(Value) -> Option<Value> + Send + Sync + 'static) = Some(Arc::new(f));
    /// Changes an event or drops it with `None`.
    before_track(f: impl Fn(Value) -> Option<Value> + Send + Sync + 'static) = Some(Arc::new(f));
    /// Changes a breadcrumb or drops it with `None`.
    before_breadcrumb(f: impl Fn(Value) -> Option<Value> + Send + Sync + 'static) = Some(Arc::new(f));
    /// Changes an OTLP log record or drops it with `None`.
    before_send_log(f: impl Fn(Value) -> Option<Value> + Send + Sync + 'static) = Some(Arc::new(f));
    /// Changes an OTLP span or drops it with `None`.
    before_send_span(f: impl Fn(Value) -> Option<Value> + Send + Sync + 'static) = Some(Arc::new(f));
    /// `false` skips the panic hook, the only default integration.
    default_integrations(v: bool) = v;
    /// Hosts (and their subdomains) whose outgoing requests get `traceparent` and `baggage`.
    trace_propagation_targets(v: impl IntoIterator<Item = impl Into<String>>) = strings(v);
    /// Where the SDK writes its own messages; default `tracing` (target `tasalio`) once it has a
    /// subscriber, else stderr.
    logger(f: impl Fn(Level, &str) + Send + Sync + 'static) = Some(Arc::new(f));
    /// Replaces the HTTP client: one request in, one response out (status 0 for no answer).
    /// [`hyper::transport`](crate::hyper::transport) makes one from your hyper client.
    transport(f: impl Fn(HttpRequest) -> HttpResponse + Send + Sync + 'static) = Some(Arc::new(f));
}

impl Options {
    pub fn new() -> Options {
        Options::default()
    }

    /// A tag on every error, re-applied by `reset()`.
    pub fn tag(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.tags.insert(key.into(), value.into());
        self
    }

    /// Sends with your configured reqwest blocking client, so its root certificates, proxy and
    /// TLS settings apply. The function runs once, on the SDK's own thread, so it may build the
    /// client even when you call this inside an async runtime. Default headers and cookies you
    /// set on that client go to Tasalio too.
    ///
    /// ```no_run
    /// let options = tasalio::Options::new().reqwest_client(|| {
    ///     reqwest::blocking::Client::builder().timeout(std::time::Duration::from_secs(5)).build()
    /// });
    /// ```
    #[cfg(feature = "reqwest")]
    pub fn reqwest_client(
        mut self,
        f: impl Fn() -> ::reqwest::Result<::reqwest::blocking::Client> + Send + Sync + 'static,
    ) -> Self {
        self.reqwest_client = Some(Arc::new(f));
        self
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

/// SPEC section 23, in order. `GITHUB_SHA` stands for the pull request's head commit first.
const RELEASE_VARS: [&str; 30] = [
    "TASALIO_RELEASE",
    "VERCEL_GIT_COMMIT_SHA",
    "CF_PAGES_COMMIT_SHA",
    "RENDER_GIT_COMMIT",
    "RAILWAY_GIT_COMMIT_SHA",
    "HEROKU_SLUG_COMMIT",
    "HEROKU_BUILD_COMMIT",
    "SOURCE_VERSION",
    "KAMAL_VERSION",
    "FORGE_DEPLOY_COMMIT",
    "LARAVEL_CLOUD_DEPLOY_UUID",
    "VAPOR_COMMIT_HASH",
    "GITHUB_SHA",
    "CI_MERGE_REQUEST_SOURCE_BRANCH_SHA",
    "CI_COMMIT_SHA",
    "BITBUCKET_COMMIT",
    "CIRCLE_SHA1",
    "BUILD_SOURCEVERSION",
    "CODEBUILD_RESOLVED_SOURCE_VERSION",
    "AWS_COMMIT_ID",
    "BUILDKITE_COMMIT",
    "DRONE_COMMIT_SHA",
    "SEMAPHORE_GIT_SHA",
    "CIRRUS_CHANGE_IN_REPO",
    "CM_COMMIT",
    "GIT_CLONE_COMMIT_HASH",
    "TRAVIS_PULL_REQUEST_SHA",
    "COMMIT_REF",
    "GIT_COMMIT",
    "BUILD_VCS_NUMBER",
];

pub(crate) fn detect_release(env: impl Fn(&str) -> Option<String>) -> Option<String> {
    RELEASE_VARS.iter().find_map(|name| {
        let value = if *name == "GITHUB_SHA" { pull_request_head(&env).or_else(|| env(name)) } else { env(name) };
        value.filter(|v| v != name && !unexpanded(v))
    })
}

/// `$NAME` or `${NAME}`: a template the deploy never filled in.
fn unexpanded(value: &str) -> bool {
    let name = value.strip_prefix("${").and_then(|v| v.strip_suffix('}')).or_else(|| value.strip_prefix('$'));
    name.is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'))
}

/// On a GitHub Actions pull request, `GITHUB_SHA` is a merge commit; the head is in the event file.
fn pull_request_head(env: impl Fn(&str) -> Option<String>) -> Option<String> {
    if !env("GITHUB_EVENT_NAME")?.starts_with("pull_request") {
        return None;
    }
    let event = Value::parse(&std::fs::read(env("GITHUB_EVENT_PATH")?).ok()?)?;
    event.pointer("/pull_request/head/sha")?.as_str().map(str::to_owned)
}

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
    #[cfg(tasalio_signals)]
    pub handle_signals: bool,
    pub heartbeats: bool,
    /// `None` sends no logs.
    pub log_level: Option<Level>,
    pub max_logs_per_second: u32,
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
        #[cfg(tasalio_signals)]
        let handle_signals = flag("TASALIO_HANDLE_SIGNALS", opts.handle_signals, true);
        let environment =
            opts.environment.clone().or_else(|| env("TASALIO_ENVIRONMENT")).unwrap_or_else(|| "production".into());
        let local = ["development", "dev", "local", "test", "testing"].contains(&environment.to_lowercase().as_str());
        // `all` adds every scheduled job, and a job here checks in only when made with a name.
        let all = opts.heartbeats.is_none() && env("TASALIO_HEARTBEATS").is_some_and(|v| v.eq_ignore_ascii_case("all"));
        let heartbeats = if all { !local } else { flag("TASALIO_HEARTBEATS", opts.heartbeats, !local) };
        #[cfg(not(tasalio_signals))]
        if opts.handle_signals == Some(true) {
            warnings.push("handle_signals has no effect on this platform; call close() before the process ends".into());
        }
        let log_level = opts.log_level.unwrap_or_else(|| {
            let Some(raw) = env("TASALIO_LOG_LEVEL") else { return Some(Level::Info) };
            let level = match raw.to_lowercase().as_str() {
                "off" => return None,
                "trace" => Level::Trace,
                "debug" => Level::Debug,
                "info" => Level::Info,
                "warn" | "warning" => Level::Warn,
                "error" => Level::Error,
                "fatal" => Level::Fatal,
                _ => {
                    warnings.push(format!("TASALIO_LOG_LEVEL={raw} is not a level; using info"));
                    Level::Info
                }
            };
            Some(level)
        });
        let max_logs_per_second = opts.max_logs_per_second.unwrap_or_else(|| {
            let Some(raw) = env("TASALIO_MAX_LOGS_PER_SECOND") else { return 1000 };
            raw.parse().unwrap_or_else(|_| {
                warnings.push(format!("TASALIO_MAX_LOGS_PER_SECOND={raw} is not a whole number; using 1000"));
                1000
            })
        });
        let traces_sample_rate = opts.traces_sample_rate.or_else(|| {
            let raw = env("TASALIO_TRACES_SAMPLE_RATE")?;
            let rate = raw.parse::<f64>().ok().filter(|r| (0.0..=1.0).contains(r));
            if rate.is_none() {
                warnings.push(format!("TASALIO_TRACES_SAMPLE_RATE={raw} is not a number from 0 to 1; using 1"));
            }
            rate
        });
        let release = opts.release.clone().or_else(|| detect_release(env)).unwrap_or_default();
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
            environment,
            service,
            traces_sample_rate,
            #[cfg(tasalio_signals)]
            handle_signals,
            heartbeats,
            log_level,
            max_logs_per_second,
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
    /// Lines from the panic hook, written later by the sender thread.
    later: std::sync::Mutex<Vec<(Level, String)>>,
}

impl Diag {
    pub(crate) fn new(logger: Option<Logger>, debug: bool) -> Diag {
        Diag { logger, debug, seen: Default::default(), later: Default::default() }
    }

    pub(crate) fn write_later(&self) {
        let lines = std::mem::take(&mut *self.later.lock().unwrap_or_else(|e| e.into_inner()));
        for (level, message) in lines {
            self.write(level, &message);
        }
    }

    /// A logger that calls back into the SDK is not written to again from inside itself.
    fn write(&self, level: Level, message: &str) {
        if crate::scope::in_logger() {
            return;
        }
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            crate::scope::logging(|| match &self.logger {
                Some(logger) => logger(level, message),
                None => default_log(level, message),
            })
        }));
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
        if crate::scope::in_panic_hook() {
            let mut later = self.later.lock().unwrap_or_else(|e| e.into_inner());
            if later.len() < 20 {
                later.push((level, message.to_owned()));
            }
            return;
        }
        self.write(level, message);
    }

    pub(crate) fn debug(&self, message: &str) {
        if self.debug {
            self.log(Level::Debug, "debug", message);
        }
    }
}

#[cfg(feature = "tracing")]
fn no_subscriber() -> bool {
    ::tracing::dispatcher::get_default(|d| d.is::<::tracing::subscriber::NoSubscriber>())
}

/// Until the app has a subscriber, tracing drops the line: `init` runs first, and that is when a
/// missing key is reported.
#[cfg(feature = "tracing")]
fn default_log(level: Level, message: &str) {
    if no_subscriber() {
        return eprintln!("[tasalio] {level}: {message}");
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "tracing")]
    #[test]
    fn own_messages_go_to_stderr_until_tracing_has_a_subscriber() {
        assert!(no_subscriber());
        ::tracing::subscriber::with_default(tracing_subscriber::registry(), || assert!(!no_subscriber()));
    }

    #[test]
    fn release_follows_the_spec_order() {
        let from = |vars: &'static [(&str, &str)]| {
            detect_release(move |name| vars.iter().find(|v| v.0 == name).map(|v| v.1.to_owned()))
        };
        assert_eq!(from(&[("GITHUB_SHA", "merge"), ("HEROKU_BUILD_COMMIT", "heroku")]).as_deref(), Some("heroku"));
        assert_eq!(from(&[("CIRCLE_SHA1", "$CIRCLE_SHA1"), ("GIT_COMMIT", "abc")]).as_deref(), Some("abc"));
        assert_eq!(from(&[("FLY_IMAGE_REF", "registry.fly.io/app:tag")]), None);
        let event = std::env::temp_dir().join(format!("tasalio-event-{}.json", std::process::id()));
        std::fs::write(&event, r#"{"pull_request":{"head":{"sha":"head"}}}"#).unwrap();
        let path: &'static str = Box::leak(event.to_string_lossy().into_owned().into_boxed_str());
        let vars: &'static [(&str, &str)] = Box::leak(Box::new([
            ("GITHUB_SHA", "merge"),
            ("GITHUB_EVENT_NAME", "pull_request_target"),
            ("GITHUB_EVENT_PATH", path),
        ]));
        assert_eq!(from(vars).as_deref(), Some("head"));
        let _ = std::fs::remove_file(event);
    }

    #[test]
    fn release_fixture() {
        let fixture: Value = include_str!("../spec/fixtures/release.json").parse().unwrap();
        let cases = fixture["cases"].as_array().unwrap();
        assert!(cases.len() >= 15);
        for case in cases {
            let vars = case["env"].as_object().cloned().unwrap_or_default();
            let read = |name: &str| {
                vars.get(name).and_then(Value::as_str).map(|v| v.trim().to_owned()).filter(|v| !v.is_empty())
            };
            let option = case["options"]["release"].as_str().map(str::to_owned);
            let release = option.or_else(|| detect_release(read));
            assert_eq!(release.as_deref(), case["release"].as_str(), "{}", case["name"]);
        }
    }

    #[test]
    fn the_readme_lists_every_option() {
        let readme = include_str!("../README.md");
        let source = include_str!("options.rs").split("#[cfg(test)]").next().unwrap();
        for line in source.lines().map(str::trim) {
            let setter = line.split_once("(v: ").or(line.split_once("(f: ")).filter(|_| line.ends_with(';'));
            let method = line.strip_prefix("pub fn ").and_then(|l| l.split_once("(mut self"));
            if let Some((name, _)) = setter.or(method) {
                assert!(readme.contains(&format!("`{name}`")), "the README's options table misses `{name}`");
            }
        }
    }
}
