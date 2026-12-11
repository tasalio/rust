use crate::error;
use crate::options::{Config, Diag, Level, Options, SamplingContext};
use crate::redact::{MASK, Redactor, SLACK};
use crate::scope::{self, Entry, Scope, ScopeFuture, Trace};
use crate::trace::{self, SpanData};
use crate::transport::{Flushing, HttpRequest, Kind, Sender, Shared};
use crate::util::{self, valid_id};
use crate::{Map, ToJson, Value, json};
use std::backtrace::Backtrace;
use std::collections::{BTreeMap, VecDeque};
use std::fmt::Display;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

const DENY: [&str; 5] = [
    "ResizeObserver loop limit exceeded",
    "ResizeObserver loop completed with undelivered notifications",
    "Script error.",
    "Non-Error promise rejection captured",
    "Non-Error exception captured",
];
const CANONICAL_TRAITS: [&str; 5] = ["$email", "$name", "$username", "$avatar", "$created"];
const MAX_SPANS_PER_TRACE: usize = 1000;
const MAX_BREADCRUMBS: usize = 50;
const MAX_CRUMB_BYTES: usize = 1024;
const MAX_TAG_BYTES: usize = 200;
const MAX_MESSAGE_BYTES: usize = 8192;
const MAX_SOURCE_LINE_BYTES: usize = 256;

/// Per-call additions for one capture, event or identify:
/// `CallOptions::new().user_id("42").tag("plan", "pro")`.
#[derive(Clone, Debug, Default)]
pub struct CallOptions {
    pub(crate) user_id: Option<String>,
    pub(crate) device_id: Option<String>,
    pub(crate) handled: Option<bool>,
    pub(crate) tags: BTreeMap<String, String>,
    pub(crate) context: Option<Value>,
    pub(crate) fingerprint: Vec<String>,
    pub(crate) event_id: Option<String>,
    pub(crate) timestamp: Option<std::time::SystemTime>,
}

impl CallOptions {
    pub fn new() -> CallOptions {
        CallOptions::default()
    }

    /// This call's user only; an invalid one refuses an event and strips identity from an error.
    pub fn user_id(mut self, id: impl Into<String>) -> Self {
        self.user_id = Some(id.into());
        self
    }

    pub fn device_id(mut self, id: impl Into<String>) -> Self {
        self.device_id = Some(id.into());
        self
    }

    /// `false` marks an error the app did not handle.
    pub fn handled(mut self, handled: bool) -> Self {
        self.handled = Some(handled);
        self
    }

    pub fn tag(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.tags.insert(key.into(), value.into());
        self
    }

    /// Merged into the error's context.
    pub fn context(mut self, context: impl ToJson) -> Self {
        self.context = Some(context.into_json());
        self
    }

    /// Your own idempotency key for this event or error, sent as given: a retry of the same
    /// work with the same id is stored once.
    pub fn event_id(mut self, id: impl Into<String>) -> Self {
        self.event_id = Some(id.into());
        self
    }

    /// When it happened, in place of now.
    pub fn timestamp(mut self, at: std::time::SystemTime) -> Self {
        self.timestamp = Some(at);
        self
    }

    /// Set only to group on purpose; never per occurrence.
    pub fn fingerprint(mut self, parts: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.fingerprint = parts.into_iter().map(Into::into).collect();
        self
    }
}

/// A heartbeat signal (api.md section 18.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckIn {
    Start,
    Ok,
    Fail,
    /// The job's exit code; 0 is success. Build it with `From<i32>` or `From<ExitStatus>`, which
    /// send a code outside 0–255 or a kill by signal as `Fail`; `as u8` would wrap 256 to success.
    Exit(u8),
}

impl From<i32> for CheckIn {
    fn from(code: i32) -> CheckIn {
        u8::try_from(code).map_or(CheckIn::Fail, CheckIn::Exit)
    }
}

impl From<std::process::ExitStatus> for CheckIn {
    fn from(status: std::process::ExitStatus) -> CheckIn {
        status.code().map_or(CheckIn::Fail, CheckIn::from)
    }
}

/// A heartbeat's schedule, sent with a check-in to create the heartbeat when its handle is new,
/// or to update it: `Monitor::schedule("0 3 * * *").timezone("Europe/Amsterdam").grace(10)`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Monitor {
    name: Option<String>,
    schedule: Option<String>,
    interval_seconds: Option<u64>,
    timezone: Option<String>,
    grace: Option<u32>,
}

impl Monitor {
    /// A job that runs on a cron expression.
    pub fn schedule(cron: impl Into<String>) -> Monitor {
        Monitor { schedule: Some(cron.into()), ..Monitor::default() }
    }

    /// A job that runs every `interval`.
    pub fn interval(interval: Duration) -> Monitor {
        Monitor { interval_seconds: Some(interval.as_secs()), ..Monitor::default() }
    }

    /// The name shown in Tasalio; the handle when left out.
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// The IANA timezone the cron expression is read in.
    pub fn timezone(mut self, timezone: impl Into<String>) -> Self {
        self.timezone = Some(timezone.into());
        self
    }

    /// Minutes a run may be late before the heartbeat is down.
    pub fn grace(mut self, minutes: u32) -> Self {
        self.grace = Some(minutes);
        self
    }

    fn json(&self) -> Value {
        let mut monitor = Map::new();
        let fields = [
            ("name", self.name.as_ref().map(|v| json!(v))),
            ("schedule", self.schedule.as_ref().map(|v| json!(v))),
            ("interval_seconds", self.interval_seconds.map(|v| json!(v))),
            ("timezone", self.timezone.as_ref().map(|v| json!(v))),
            ("grace", self.grace.map(|v| json!(v))),
        ];
        monitor.extend(fields.into_iter().filter_map(|(key, value)| Some((key.to_owned(), value?))));
        Value::Object(monitor)
    }
}

/// What a check-in carries beside its status:
/// `CheckInOptions::new().run_id("run-1").monitor(Monitor::schedule("0 3 * * *"))`.
#[derive(Clone, Debug, Default)]
pub struct CheckInOptions {
    run_id: Option<String>,
    duration: Option<Duration>,
    output: Option<String>,
    monitor: Option<Monitor>,
    event_id: Option<String>,
}

impl CheckInOptions {
    pub fn new() -> CheckInOptions {
        CheckInOptions::default()
    }

    /// Pairs a start with its finish: letters, digits and `-`, up to 36.
    pub fn run_id(mut self, id: impl Into<String>) -> Self {
        self.run_id = Some(id.into());
        self
    }

    /// How long the run took; left out, the server measures from the start.
    pub fn duration(mut self, duration: Duration) -> Self {
        self.duration = Some(duration);
        self
    }

    /// The run's log, shown on a failure. Its last 10,000 bytes are sent, redacted.
    pub fn output(mut self, output: impl Into<String>) -> Self {
        self.output = Some(output.into());
        self
    }

    pub fn monitor(mut self, monitor: Monitor) -> Self {
        self.monitor = Some(monitor);
        self
    }
}

/// A heartbeat from [`Client::start_heartbeat`], pinged on a timer for as long as it lives.
#[derive(Clone, Debug)]
pub struct Heartbeat {
    client: Client,
    handle: String,
}

impl Heartbeat {
    /// Says the work loop is alive. Once called, a ping goes out only when it was called again
    /// since the last one, so a loop that hangs stops the pings.
    pub fn tick(&self) {
        if let Some(shared) = self.client.shared() {
            shared.tick_beat(&self.handle);
        }
    }

    /// Stops the pings. Nothing more is sent for this heartbeat.
    pub fn stop(&self) {
        if let Some(shared) = self.client.shared() {
            shared.stop_beat(&self.handle);
        }
    }
}

const MAX_OUTPUT_BYTES: usize = 10_000;
const MIN_BEAT: Duration = Duration::from_secs(30);

/// Exactly 32 lowercase hex characters is a heartbeat's token; anything else is a handle.
fn is_token(monitor: &str) -> bool {
    monitor.len() == 32 && monitor.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// The last `max` bytes of `text`, from a whole character.
fn tail(text: &str, max: usize) -> &str {
    let mut start = text.len().saturating_sub(max);
    while !text.is_char_boundary(start) {
        start += 1;
    }
    &text[start..]
}

pub(crate) struct Inner {
    pub(crate) config: Config,
    pub(crate) diag: Arc<Diag>,
    /// The sender and the process it was started in; a forked child starts its own.
    sender: Option<Mutex<(u32, Arc<Shared>)>>,
    pub(crate) root: Arc<Mutex<Scope>>,
    otlp: bool,
    pub(crate) redactor: Redactor,
    seen: Mutex<VecDeque<(String, Instant)>>,
    /// The error valve: each shape, when its minute started and how many it has sent in it.
    valve: Mutex<VecDeque<(String, Instant, u32)>>,
    /// Log records that may still be sent, and when that was last counted.
    log_bucket: Mutex<(f64, Instant)>,
    closed: Mutex<Option<bool>>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        if let Some(sender) = &self.sender {
            lock(sender).1.flush(Duration::ZERO, true);
        }
    }
}

/// A Tasalio client. Cheap to clone; every clone is the same client.
#[derive(Clone)]
pub struct Client {
    pub(crate) inner: Arc<Inner>,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client").field("enabled", &self.inner.sender.is_some()).finish_non_exhaustive()
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Runs a `before*` hook. A hook that panics or returns something that is not a record drops
/// only that record. A record made from inside a hook is queued as it is: the hook is not run
/// on it, so a hook that captures cannot recurse.
fn hook(diag: &Diag, hook: &Option<crate::options::Hook>, record: Value) -> Option<Value> {
    let Some(hook) = hook.as_ref().filter(|_| !scope::in_callback()) else {
        return Some(record);
    };
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| scope::callback(|| hook(record)))) {
        Ok(Some(v)) if v.is_object() => Some(v),
        Ok(Some(_)) => {
            diag.log(Level::Warn, "hook_shape", "a before* hook returned something that is not a record; dropped");
            None
        }
        Ok(None) => None,
        Err(_) => {
            diag.log(Level::Warn, "hook_panic", "a before* hook panicked; that record was dropped");
            None
        }
    }
}

fn semver(v: &str) -> Vec<u64> {
    v.split(['.', '-', '+']).take(3).map(|p| p.parse().unwrap_or(0)).collect()
}

impl Client {
    /// A client that sends nothing until it is given a key. Never panics, whatever the options.
    pub fn new(options: Options) -> Client {
        let config = Config::resolve(options);
        let diag = Arc::new(Diag::new(config.opts.logger.clone(), config.debug));
        for warning in &config.warnings {
            diag.log(Level::Warn, "options", warning);
        }
        let otlp = !config.key.starts_with("tsl_pk_");
        let (mut redactor, refused) = Redactor::new(&config.opts.redacted_keys);
        for entry in refused {
            diag.log(
                Level::Warn,
                "redacted_keys",
                &format!("redacted_keys entry {entry} is a pattern with lookaround, a backreference or a Unicode class, which cannot run here; it is ignored"),
            );
        }
        let mut secrets = config.opts.redact_values.clone();
        secrets.push(config.key.clone());
        if config.opts.redact_env_values {
            secrets.extend(std::env::vars_os().filter_map(|(name, value)| {
                let (name, value) = (name.to_str()?, value.into_string().ok()?);
                // The working directory matches `pwd`, and filtering it would blank every stack path.
                let secret = value.len() >= 12
                    && !value.bytes().all(|b| b.is_ascii_digit())
                    && !matches!(name, "PWD" | "OLDPWD");
                (secret && redactor.key(name)).then_some(value)
            }));
        }
        redactor.add_values(secrets);
        #[cfg(feature = "reqwest")]
        let sender =
            config.opts.transport.clone().or_else(|| {
                Some(crate::transport::reqwest_transport(config.opts.reqwest_client.clone(), diag.clone()))
            });
        #[cfg(not(feature = "reqwest"))]
        let sender = config.opts.transport.clone();
        let shared = if !config.enabled {
            None
        } else if config.key.is_empty() {
            diag.log(Level::Error, "no_key", "no key: set TASALIO_KEY or Options::key to the project's secret key (tsl_sk_...); nothing will be sent");
            None
        } else if let Some(transport) = sender {
            if !otlp {
                diag.log(Level::Warn, "public_key", "a public key (tsl_pk_...) sends errors and events only; logs and traces need the project's secret key (tsl_sk_...)");
            }
            let mut context = json!({ "$lib": "tasalio-rust", "$lib_version": crate::VERSION, "$spec": crate::SPEC, "environment": config.environment, "$os": util::os_name() });
            if !config.release.is_empty() {
                context["release"] = json!(config.release);
            }
            let os_version = util::os_version();
            if let Some(version) = &os_version {
                context["$os_version"] = json!(version);
            }
            let mut resource = Map::new();
            resource.insert("service.name".into(), json!(config.service));
            if !config.release.is_empty() {
                resource.insert("service.version".into(), json!(config.release));
            }
            resource.insert("deployment.environment.name".into(), json!(config.environment));
            resource.insert("telemetry.sdk.name".into(), json!("tasalio-rust"));
            resource.insert("telemetry.sdk.version".into(), json!(crate::VERSION));
            resource.insert("telemetry.sdk.language".into(), json!("rust"));
            resource.insert("os.type".into(), json!(util::os_type()));
            if let Some(version) = os_version {
                resource.insert("os.version".into(), json!(version));
            }
            resource.insert("host.arch".into(), json!(util::host_arch()));
            resource.insert("process.runtime.name".into(), json!("rustc"));
            resource.insert("process.runtime.version".into(), json!(env!("TASALIO_RUSTC_VERSION")));
            if let Some(name) = &config.opts.server_name {
                resource.insert("host.name".into(), json!(name));
            }
            let opts = &config.opts;
            let shared = Shared::start(
                Sender {
                    host: config.host.clone(),
                    key: config.key.clone(),
                    transport,
                    timeout: Duration::from_millis(opts.request_timeout_ms),
                    flush_at: opts.flush_at.max(1),
                    interval: Duration::from_millis(opts.flush_interval_ms.max(10)),
                    max_queue: opts.max_queue_size.max(1),
                    max_queue_bytes: opts.max_queue_bytes.max(1),
                    max_batch: opts.max_batch_size.max(1),
                    context: context.to_string(),
                    resource,
                    diag: diag.clone(),
                },
                None,
            );
            Some(Mutex::new((std::process::id(), shared)))
        } else {
            diag.log(Level::Error, "no_transport", "no HTTP client: turn on the reqwest feature, or set Options::transport (tasalio::hyper::transport with the hyper feature); nothing will be sent");
            None
        };
        let root = Scope { tags: config.opts.tags.clone(), ..Scope::default() };
        let log_burst = config.max_logs_per_second;
        Client {
            inner: Arc::new(Inner {
                config,
                diag,
                sender: shared,
                root: Arc::new(Mutex::new(root)),
                otlp,
                redactor,
                seen: Mutex::default(),
                valve: Mutex::default(),
                log_bucket: Mutex::new((f64::from(log_burst) * 10.0, Instant::now())),
                closed: Mutex::default(),
            }),
        }
    }

    pub(crate) fn same(&self, other: &Client) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    fn opts(&self) -> &Options {
        &self.inner.config.opts
    }

    /// The sender of this process: after a fork the child of an open client starts a new one
    /// with an empty queue, and the parent keeps its own. A lock another thread held at the fork
    /// is never released in the child, so the child only tries the parent's.
    pub(crate) fn shared(&self) -> Option<Arc<Shared>> {
        let mut slot = lock(self.inner.sender.as_ref()?);
        let pid = std::process::id();
        if slot.0 != pid {
            if self.is_closed() {
                return None;
            }
            let remote = slot.1.remote.try_read().map_or(None, |r| r.clone());
            let child = Shared::start(slot.1.cfg.clone(), Some(remote));
            std::mem::forget(std::mem::replace(&mut *slot, (pid, child)));
        }
        Some(slot.1.clone())
    }

    fn remote(shared: &Shared, key: &str) -> Value {
        let remote = shared.remote.read().unwrap_or_else(|e| e.into_inner());
        remote.as_ref().map_or(Value::Null, |r| r.pointer(key).cloned().unwrap_or(Value::Null))
    }

    /// The sender, unless the client is inert: disabled, without a key, or turned off by the server.
    pub(crate) fn live(&self) -> Option<Arc<Shared>> {
        let shared = self.shared()?;
        if Self::remote(&shared, "/enabled") == json!(false) {
            return None;
        }
        if let Some(min) = Self::remote(&shared, "/min_sdk_version/tasalio-rust").as_str()
            && semver(crate::VERSION) < semver(min)
        {
            self.inner.diag.log(
                Level::Warn,
                "min_sdk",
                &format!("the server needs tasalio {min} or later; this {} sends nothing", crate::VERSION),
            );
            return None;
        }
        Some(shared)
    }

    /// The sender when `product` is on, here and on the server.
    pub(crate) fn live_for(&self, product: &str) -> Option<Arc<Shared>> {
        let shared = self.live()?;
        let local = match product {
            "errors" => self.opts().errors,
            "events" => self.opts().events,
            "logs" => self.opts().logs && self.inner.otlp,
            _ => self.opts().traces && self.inner.otlp,
        };
        (local && Self::remote(&shared, &format!("/services/{product}")) != json!(false)).then_some(shared)
    }

    /// The code's rate, lowered (never raised) by the server's.
    fn rate(&self, shared: Option<&Shared>, local: Option<f64>, key: &str) -> f64 {
        let remote = shared.and_then(|s| Self::remote(s, key).as_f64()).filter(|r| (0.0..=1.0).contains(r));
        match (local, remote) {
            (Some(l), Some(r)) => l.min(r),
            (Some(l), None) => l,
            (None, Some(r)) => r,
            (None, None) => 1.0,
        }
    }

    fn scope(&self) -> Arc<Mutex<Scope>> {
        scope::entry(self).map_or_else(|| self.inner.root.clone(), |e| e.scope)
    }

    /// Reads the current scope without copying it. Inside the panic hook it waits at most
    /// 50 ms for the lock, then reads an empty scope, so a panic raised under it cannot deadlock.
    fn read<R>(&self, f: impl FnOnce(&Scope) -> R) -> R {
        let scope = self.scope();
        if scope::in_panic_hook() {
            for _ in 0..50 {
                match scope.try_lock() {
                    Ok(guard) => return f(&guard),
                    Err(std::sync::TryLockError::Poisoned(p)) => return f(&p.into_inner()),
                    Err(std::sync::TryLockError::WouldBlock) => std::thread::sleep(Duration::from_millis(1)),
                }
            }
            return f(&Scope::default());
        }
        f(&lock(&scope))
    }

    fn push(&self, shared: &Shared, kind: Kind, record: Value) -> bool {
        if shared.push(kind, record.to_string()) {
            return true;
        }
        self.dropped();
        false
    }

    fn dropped(&self) {
        self.inner.diag.log(Level::Warn, "dropped", "a record was dropped: the client is closed, or its queue is full");
    }

    fn invalid(&self, kind: Kind, message: &str) {
        self.inner.diag.log(Level::Warn, "invalid", message);
        if let Some(shared) = self.shared() {
            shared.record("invalid", kind.category(), 1);
        }
    }

    /// The trace id and active span id of the current unit of work, for log lines written
    /// elsewhere, such as JSON on stdout. Both are `None` outside a unit of work.
    pub fn trace_ids(&self) -> (Option<String>, Option<String>) {
        let Some(entry) = scope::entry(self) else { return (None, None) };
        let trace = entry.trace.as_ref();
        (trace.map(|t| t.trace_id.clone()), entry.span.or_else(|| trace.and_then(|t| t.remote_parent.clone())))
    }

    // ---- errors ----

    /// Sends an error and its `source()` chain. Returns the event id, or `None` when dropped.
    #[track_caller]
    pub fn capture_error(&self, err: &(dyn std::error::Error + 'static)) -> Option<String> {
        self.capture_error_with(err, &CallOptions::default())
    }

    #[track_caller]
    pub fn capture_error_with(&self, err: &(dyn std::error::Error + 'static), call: &CallOptions) -> Option<String> {
        let error = Captured::new(error::exceptions(err), Stack::Here, "manual").of(err);
        self.capture(error.at(std::panic::Location::caller()), call)
    }

    /// Sends a message as an error.
    #[track_caller]
    pub fn capture_message(&self, message: &str, level: Level) -> Option<String> {
        self.capture_message_with(message, level, &CallOptions::default())
    }

    #[track_caller]
    pub fn capture_message_with(&self, message: &str, level: Level, call: &CallOptions) -> Option<String> {
        let mut error = Captured::new(vec![error::exception("Message", message)], Stack::Here, "manual");
        (error.level, error.synthetic) = (level.error_level(), true);
        self.capture(error.at(std::panic::Location::caller()), call)
    }

    /// Sends an `anyhow::Error` with its chain and the backtrace it captured, if any.
    #[cfg(feature = "anyhow")]
    #[track_caller]
    pub fn capture_anyhow(&self, err: &anyhow::Error) -> Option<String> {
        let stack = match err.backtrace().status() {
            std::backtrace::BacktraceStatus::Captured => Stack::Borrowed(err.backtrace()),
            _ => Stack::None,
        };
        let chain: &(dyn std::error::Error + 'static) = err.as_ref();
        let error = Captured::new(error::exceptions(chain), stack, "manual");
        self.capture(error.at(std::panic::Location::caller()), &CallOptions::default())
    }

    /// Sends an `eyre::Report` with its chain and the backtrace its handler captured, if any.
    #[cfg(feature = "eyre")]
    #[track_caller]
    pub fn capture_eyre(&self, report: &eyre::Report) -> Option<String> {
        let debug = format!("{report:?}");
        let stack = error::backtrace_in(&debug).map_or(Stack::None, |text| Stack::Text(text.to_owned()));
        let chain: &(dyn std::error::Error + 'static) = report.as_ref();
        let error = Captured::new(error::exceptions(chain), stack, "manual");
        self.capture(error.at(std::panic::Location::caller()), &CallOptions::default())
    }

    /// Every check runs before the stack is captured or resolved. The resolution and
    /// `before_send` run on the sender thread when nothing waits for the hook's answer: always
    /// for a panic, else when there is no `before_send`.
    pub(crate) fn capture(&self, error: Captured<'_>, call: &CallOptions) -> Option<String> {
        let shared = self.live_for("errors")?;
        if let Ok(mut scope) = self.scope().try_lock() {
            scope.reported = true;
        }
        let diag = &self.inner.diag;
        let opts = self.opts();
        let explicit = call.user_id.as_deref().map(valid_id);
        if explicit == Some(None) {
            diag.log(
                Level::Warn,
                "invalid_user",
                "an explicit user id is not a valid id; the error is sent without identity",
            );
        }
        let device = call.device_id.as_deref().and_then(valid_id);
        let (user, device, session) = self.read(|scope| match explicit {
            Some(None) => (None, None, None),
            Some(Some(user)) => (Some(user), device.or(scope.device_id.clone()), scope.session_id.clone()),
            None => (scope.user_id.clone(), device.or(scope.device_id.clone()), scope.session_id.clone()),
        });
        let first = error.exceptions.first().cloned().unwrap_or(Value::Null);
        let (kind, value) = (first["type"].as_str().unwrap_or(""), first["value"].as_str().unwrap_or(""));
        if DENY.iter().any(|d| value.contains(d))
            || opts
                .ignore_errors
                .iter()
                .any(|i| !i.is_empty() && (kind.contains(i.as_str()) || value.contains(i.as_str())))
        {
            diag.debug(&format!("dropped as known noise or ignore_errors: {value}"));
            shared.record("event_processor", "error", 1);
            return None;
        }
        // One shape is one place, or one error value: the logger and a handler report the same
        // object from two places.
        let shape = |place: &str| format!("{kind}|{value}|{place}|{user:?}|{device:?}");
        let shapes = [Some(shape(&error.at)), error.object.map(|object| shape(&format!("@{object:x}")))];
        {
            let mut seen = lock(&self.inner.seen);
            let now = Instant::now();
            seen.retain(|(_, at)| now.duration_since(*at) < Duration::from_secs(5));
            if seen.iter().any(|(s, _)| shapes.iter().flatten().any(|shape| shape == s)) {
                drop(seen);
                diag.debug("dropped a repeat of the same error within 5 seconds");
                shared.record("deduplicated", "error", 1);
                return None;
            }
            seen.extend(shapes.into_iter().flatten().map(|shape| (shape, now)));
            while seen.len() > 40 {
                seen.pop_front();
            }
        }
        if !self.admit(format!("{kind}|{value}|{}", error.at)) {
            diag.log(
                Level::Warn,
                "error_valve",
                &format!(
                    "{kind} was sent {} times in a minute; the rest are dropped until the minute ends",
                    opts.max_errors_per_minute
                ),
            );
            shared.record("ratelimit", "error", 1);
            return None;
        }
        if util::random_f64() >= self.rate(Some(&shared), opts.error_sample_rate, "/error_sample_rate") {
            shared.record("sample_rate", "error", 1);
            return None;
        }
        let frames = match error.stack {
            Stack::Here if opts.attach_stacktrace => Frames::Trace(Backtrace::force_capture()),
            Stack::Here | Stack::None => Frames::Ready(Vec::new()),
            Stack::Owned(trace) => Frames::Trace(trace),
            Stack::Borrowed(trace) => Frames::Ready(error::frames(trace, opts)),
            Stack::Text(text) => Frames::Text(text),
        };
        let (tags, context, breadcrumbs, request) = self.read(|scope| {
            let mut tags = scope.tags.clone();
            tags.extend(call.tags.clone());
            let mut context = scope.context.clone();
            if let Some(Value::Object(extra)) = &call.context {
                context.extend(extra.clone());
            }
            if let Some(route) = &scope.route {
                context.insert("$route".into(), json!(route));
            }
            (tags, context, json!(scope.breadcrumbs), scope.request.clone())
        });
        let tags: Map<String, Value> =
            tags.into_iter().take(32).map(|(k, v)| (util::truncate(&k, 32), Value::String(v))).collect();
        let context = util::properties(Value::Object(context), util::MAX_STRING_BYTES);
        let (trace_id, span_id) = self.trace_ids();
        let event_id = call.event_id.clone().unwrap_or_else(util::uuid);
        let handled = call.handled.unwrap_or(error.mechanism == "manual" || error.mechanism == "logger");
        let mut item = json!({
            "event_id": event_id,
            "timestamp": timestamp(call),
            "level": error.level,
            "environment": self.inner.config.environment,
            "exceptions": error.exceptions,
            "mechanism": { "type": error.mechanism, "handled": handled, "synthetic": error.synthetic },
            "breadcrumbs": breadcrumbs,
            "tags": tags,
            "context": context,
        });
        let fields = [
            ("release", Some(self.inner.config.release.clone()).filter(|r| !r.is_empty())),
            ("user_id", user),
            ("device_id", device),
            ("session_id", session),
            ("trace_id", trace_id),
            ("span_id", span_id),
        ];
        for (key, value) in fields {
            if let Some(value) = value {
                item[key] = json!(value);
            }
        }
        if let Some(request) = request {
            item["request"] = request;
        }
        if !call.fingerprint.is_empty() {
            item["fingerprint"] =
                json!(call.fingerprint.iter().take(8).map(|f| util::truncate(f, 128)).collect::<Vec<_>>());
        }
        let client = self.clone();
        let finish = move || {
            let opts = client.opts();
            let frames = frames.resolve(opts);
            if let Some(first) = item["exceptions"].as_array_mut().and_then(|e| e.first_mut())
                && !frames.is_empty()
            {
                first["stack"] = Value::Array(frames);
            }
            let item = hook(&client.inner.diag, &opts.before_send, item);
            if item.is_none() {
                client.shared().inspect(|s| s.record("before_send", "error", 1));
            }
            item.map(|mut item| {
                client.finish_error(&mut item);
                item.to_string()
            })
        };
        let queued = if scope::in_panic_hook() || opts.before_send.is_none() {
            shared.push_later(Kind::Error, Box::new(finish))
        } else {
            let json = finish()?;
            shared.push(Kind::Error, json)
        };
        if !queued {
            self.dropped();
        }
        queued.then_some(event_id)
    }

    /// The error valve: at most `max_errors_per_minute` of one shape a minute, over the 50
    /// shapes seen last.
    fn admit(&self, shape: String) -> bool {
        let max = self.opts().max_errors_per_minute;
        let mut valve = lock(&self.inner.valve);
        let now = Instant::now();
        let mut entry = match valve.iter().position(|(seen, ..)| *seen == shape) {
            Some(i) => valve.remove(i).unwrap_or((shape, now, 0)),
            None => (shape, now, 0),
        };
        if now.duration_since(entry.1) >= Duration::from_secs(60) {
            (entry.1, entry.2) = (now, 0);
        }
        entry.2 += 1;
        let admitted = max == 0 || entry.2 <= max;
        valve.push_back(entry);
        if valve.len() > 50 {
            valve.pop_front();
        }
        admitted
    }

    /// Redaction, after `before_send` so a hook cannot bring a secret back: messages, source
    /// lines, tags, context, breadcrumbs and the request. Types, files and functions are left alone.
    fn finish_error(&self, item: &mut Value) {
        let redactor = &self.inner.redactor;
        let Some(item) = item.as_object_mut() else { return };
        for exception in item.get_mut("exceptions").and_then(Value::as_array_mut).into_iter().flatten() {
            let Some(exception) = exception.as_object_mut() else { continue };
            if let Some(Value::String(value)) = exception.get_mut("value") {
                redactor.cut(value, MAX_MESSAGE_BYTES);
            }
            for frame in exception.get_mut("stack").and_then(Value::as_array_mut).into_iter().flatten() {
                let Some(frame) = frame.as_object_mut() else { continue };
                for lines in ["context_line", "pre_context", "post_context"] {
                    if let Some(lines) = frame.get_mut(lines) {
                        redactor.finish(lines, MAX_SOURCE_LINE_BYTES);
                    }
                }
            }
        }
        let limits = [
            ("tags", MAX_TAG_BYTES),
            ("context", util::MAX_STRING_BYTES),
            ("breadcrumbs", MAX_CRUMB_BYTES),
            ("request", 1024),
        ];
        for (key, max) in limits {
            if let Some(value) = item.get_mut(key) {
                redactor.finish(value, max);
            }
        }
    }

    // ---- events and identity ----

    /// Sends an event. Names starting with `$` are reserved for the SDK.
    pub fn track(&self, name: &str, properties: impl ToJson) {
        self.track_with(name, properties, &CallOptions::default());
    }

    pub fn track_with(&self, name: &str, properties: impl ToJson, call: &CallOptions) {
        let Some(shared) = self.live_for("events") else { return };
        if name.is_empty() || name.starts_with('$') {
            return self.invalid(
                Kind::Event,
                &format!("event name {name:?} is empty or reserved ($ names are the SDK's); not sent"),
            );
        }
        let (user, device) = (call.user_id.as_deref().map(valid_id), call.device_id.as_deref().map(valid_id));
        if user == Some(None) {
            return self.invalid(Kind::Event, "an explicit user id is not a valid id; the event is not sent");
        }
        if device == Some(None) {
            return self.invalid(Kind::Event, "an explicit device id is not a valid id; the event is not sent");
        }
        let opts = self.opts();
        let properties = util::properties(properties.into_json(), util::MAX_STRING_BYTES);
        let (user, device, session, mut payload) = self.read(|scope| {
            let mut payload = scope.registered.clone();
            payload.extend(properties);
            if let Some(route) = &scope.route {
                payload.insert("$route".into(), json!(route));
            }
            (
                user.unwrap_or_else(|| scope.user_id.clone()),
                device.unwrap_or_else(|| scope.device_id.clone()),
                scope.session_id.clone(),
                payload,
            )
        });
        while payload.len() > util::MAX_PROPERTIES {
            payload.pop_last();
        }
        let event_id = call.event_id.clone().unwrap_or_else(util::uuid);
        let mut item = json!({ "name": name, "event_id": event_id, "timestamp": timestamp(call), "payload": payload });
        let (trace_id, span_id) = self.trace_ids();
        let ids = [("user_id", &user), ("device_id", &device), ("session_id", &session)];
        for (key, value) in ids.into_iter().chain([("trace_id", &trace_id), ("span_id", &span_id)]) {
            if let Some(value) = value {
                item[key] = json!(value);
            }
        }
        let Some(mut item) = hook(&self.inner.diag, &opts.before_track, item).filter(|i| i["name"].is_string()) else {
            shared.record("before_send", "event", 1);
            return;
        };
        if let Some(payload) = item.as_object_mut().and_then(|i| i.get_mut("payload")) {
            if opts.before_track.is_some() {
                *payload = Value::Object(util::properties(std::mem::take(payload), util::MAX_STRING_BYTES));
            }
            self.inner.redactor.finish(payload, util::MAX_STRING_BYTES);
        }
        let unit = user.or(device);
        let sample = unit.map_or_else(util::random_f64, |u| util::sample_hash(&u));
        if sample >= self.rate(Some(&shared), opts.event_sample_rate, "/event_sample_rate") {
            shared.record("sample_rate", "event", 1);
            return;
        }
        self.push(&shared, Kind::Event, item);
    }

    /// Links the current device to `user_id`, makes it the scope's user, and sets traits.
    pub fn identify(&self, user_id: &str, set: impl ToJson, set_once: impl ToJson) {
        self.identify_with(user_id, set, set_once, &CallOptions::default());
    }

    pub fn identify_with(&self, user_id: &str, set: impl ToJson, set_once: impl ToJson, call: &CallOptions) {
        let Some(user) = valid_id(user_id) else {
            return self.invalid(Kind::Identify, &format!("identify: {user_id:?} is not a valid user id"));
        };
        let device = call.device_id.as_deref().and_then(valid_id);
        let device = {
            let scope = self.scope();
            let mut scope = lock(&scope);
            scope.user_id = Some(user.clone());
            device.or_else(|| scope.device_id.clone())
        };
        self.send_traits(user, device, set.into_json(), set_once.into_json(), Vec::new());
    }

    /// Changes the current user's traits.
    pub fn set_traits(&self, set: impl ToJson, set_once: impl ToJson) {
        match self.read(|s| (s.user_id.clone(), s.device_id.clone())) {
            (Some(user), device) => self.send_traits(user, device, set.into_json(), set_once.into_json(), Vec::new()),
            (None, _) => self.invalid(Kind::Identify, "set_traits needs a user; call identify or set_user first"),
        }
    }

    pub fn unset_traits(&self, keys: &[&str]) {
        let unset = keys.iter().map(|k| k.to_string()).collect();
        match self.read(|s| (s.user_id.clone(), s.device_id.clone())) {
            (Some(user), device) => self.send_traits(user, device, Value::Null, Value::Null, unset),
            (None, _) => self.invalid(Kind::Identify, "unset_traits needs a user; call identify or set_user first"),
        }
    }

    fn send_traits(&self, user: String, device: Option<String>, set: Value, set_once: Value, unset: Vec<String>) {
        let Some(shared) = self.live() else { return };
        let (mut set, mut set_once, unset, drops) = traits(&set, &set_once, &unset);
        self.inner.redactor.finish_map(&mut set, 255);
        self.inner.redactor.finish_map(&mut set_once, 255);
        for (key, code) in drops {
            self.inner.diag.log(Level::Warn, "trait", &format!("trait {key:?} dropped ({code})"));
        }
        let mut item = json!({ "user_id": user, "timestamp": util::iso8601(util::now_ms()) });
        if let Some(device) = device {
            item["device_id"] = json!(device);
        }
        for (key, value) in [("$set", Value::Object(set)), ("$set_once", Value::Object(set_once))] {
            if value.as_object().is_some_and(|m| !m.is_empty()) {
                item[key] = value;
            }
        }
        if !unset.is_empty() {
            item["$unset"] = json!(unset);
        }
        self.push(&shared, Kind::Identify, item);
    }

    // ---- scope ----

    /// Sets (or with `None` clears) the user on the current scope. The device stays.
    pub fn set_user(&self, user_id: Option<&str>) {
        match user_id.map(valid_id) {
            Some(None) => self.inner.diag.log(Level::Warn, "invalid_user", "set_user: not a valid user id; ignored"),
            user => lock(&self.scope()).user_id = user.flatten(),
        }
    }

    /// Clears the whole current scope, registered properties included, then re-applies `tags`.
    pub fn reset(&self) {
        *lock(&self.scope()) = Scope { tags: self.opts().tags.clone(), ..Scope::default() };
    }

    pub fn set_tag(&self, key: &str, value: impl Display) {
        let value = value.to_string();
        lock(&self.scope()).tags.insert(key.to_owned(), value);
    }

    pub fn set_tags<K: Display, V: Display>(&self, tags: impl IntoIterator<Item = (K, V)>) {
        let tags: Vec<(String, String)> = tags.into_iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        lock(&self.scope()).tags.extend(tags);
    }

    /// Error context under `name`. Never added to events.
    pub fn set_context(&self, name: &str, value: impl ToJson) {
        let mut value = value.into_json();
        if !util::bound(&mut value, util::MAX_DEPTH, util::MAX_STRING_BYTES + SLACK, util::MAX_PROPERTIES) {
            value = Value::Null;
        }
        lock(&self.scope()).context.insert(name.to_owned(), value);
    }

    /// Properties added to every event from this scope. Never added to errors.
    pub fn register(&self, properties: impl ToJson) {
        let props = util::properties(properties.into_json(), util::MAX_STRING_BYTES);
        lock(&self.scope()).registered.extend(props);
    }

    pub fn unregister(&self, key: &str) {
        lock(&self.scope()).registered.remove(key);
    }

    /// Records a step for the next error: `{"category", "message", "level", "data"}`.
    pub fn add_breadcrumb(&self, crumb: impl ToJson) {
        let mut crumb = crumb.into_json();
        util::bound(&mut crumb, 3, MAX_CRUMB_BYTES + SLACK, 50);
        let Value::Object(mut crumb) = crumb else { return };
        crumb.entry("timestamp".into()).or_insert_with(|| json!(util::iso8601(util::now_ms())));
        let Some(mut crumb) = hook(&self.inner.diag, &self.opts().before_breadcrumb, Value::Object(crumb)) else {
            return;
        };
        util::bound(&mut crumb, 3, MAX_CRUMB_BYTES + SLACK, 50);
        self.inner.redactor.finish(&mut crumb, MAX_CRUMB_BYTES);
        let scope = self.scope();
        let mut scope = lock(&scope);
        scope.breadcrumbs.push_back(crumb);
        while scope.breadcrumbs.len() > MAX_BREADCRUMBS {
            scope.breadcrumbs.pop_front();
        }
    }

    fn forked(&self) -> Entry {
        match scope::entry(self) {
            Some(entry) => Entry { scope: Arc::new(Mutex::new(lock(&entry.scope).clone())), ..entry },
            None => Entry {
                client: self.clone(),
                scope: Arc::new(Mutex::new(lock(&self.inner.root).clone())),
                trace: None,
                span: None,
            },
        }
    }

    fn fresh(&self) -> Entry {
        let scope = lock(&self.inner.root).fresh();
        Entry {
            client: self.clone(),
            scope: Arc::new(Mutex::new(scope)),
            trace: Some(self.new_trace(None)),
            span: None,
        }
    }

    /// Runs `f` in a copy of the current scope. Returns what `f` returns; its panic passes through.
    pub fn with_scope<R>(&self, f: impl FnOnce() -> R) -> R {
        scope::run(scope::with_entry(self.forked()), f)
    }

    /// The async form of [`with_scope`](Self::with_scope).
    pub fn with_scope_async<F: Future>(&self, future: F) -> ScopeFuture<F> {
        ScopeFuture::new(scope::with_entry(self.forked()), future)
    }

    /// Runs `f` as a new unit of work: a fresh scope (no user, device or breadcrumbs from
    /// before) and a new trace id. Use it around each job.
    pub fn enter_scope<R>(&self, f: impl FnOnce() -> R) -> R {
        scope::run(scope::with_entry(self.fresh()), f)
    }

    /// The async form of [`enter_scope`](Self::enter_scope).
    pub fn enter_scope_async<F: Future>(&self, future: F) -> ScopeFuture<F> {
        ScopeFuture::new(scope::with_entry(self.fresh()), future)
    }

    /// Adopts the trace (`traceparent`) and the device and session (`baggage`, else the
    /// `tsl_did` and `tsl_ses` cookies) of an incoming request into the current scope.
    pub fn scope_from_headers<'a>(&self, headers: impl IntoIterator<Item = (&'a str, &'a str)>) {
        let (mut traceparent, mut baggage, mut cookie) = (None, Vec::new(), Vec::new());
        for (name, value) in headers {
            match name.to_ascii_lowercase().as_str() {
                "traceparent" => traceparent = Some(value),
                "baggage" => baggage.push(value),
                "cookie" => cookie.push(value),
                _ => {}
            }
        }
        let (b_device, b_session) = trace::parse_baggage(&baggage.join(","));
        let (c_device, c_session) = trace::parse_cookies(&cookie.join(";"));
        let checked = |id: Option<String>, what: &str| {
            let id = id?;
            let valid = valid_id(&id);
            if valid.is_none() {
                self.inner.diag.log(
                    Level::Warn,
                    "invalid_propagated",
                    &format!("ignored a propagated {what} that is not a valid id"),
                );
            }
            valid
        };
        let device = checked(b_device, "device id").or_else(|| checked(c_device, "device id"));
        let session = checked(b_session, "session id").or_else(|| checked(c_session, "session id"));
        {
            let scope = self.scope();
            let mut scope = lock(&scope);
            if device.is_some() {
                scope.device_id = device;
            }
            if session.is_some() {
                scope.session_id = session;
            }
        }
        let incoming = traceparent.and_then(trace::parse_traceparent);
        let has_trace = scope::entry(self).is_some_and(|e| e.trace.is_some());
        if incoming.is_some() || !has_trace {
            let trace = self.new_trace(incoming);
            scope::update(self, |e| e.trace = Some(trace));
        }
    }

    // ---- traces ----

    fn new_trace(&self, incoming: Option<(String, String, bool)>) -> Trace {
        let spans = Arc::new(AtomicUsize::new(0));
        match incoming {
            Some((trace_id, parent, sampled)) => Trace { trace_id, sampled, remote_parent: Some(parent), spans },
            None => {
                let trace_id = util::hex_id(16);
                let sampled = self.trace_sampled(&trace_id, self.inner.config.traces_sample_rate);
                Trace { sampled, trace_id, remote_parent: None, spans }
            }
        }
    }

    fn trace_sampled(&self, trace_id: &str, rate: Option<f64>) -> bool {
        util::sample_hash(trace_id) < self.rate(self.shared().as_deref(), rate, "/traces_sample_rate")
    }

    pub(crate) fn begin_span(
        &self,
        name: String,
        kind: u8,
        attributes: impl FnOnce() -> Map<String, Value>,
    ) -> SpanData {
        let entry = scope::entry(self);
        let (mut trace, parent) = match entry.and_then(|e| Some((e.trace?, e.span))) {
            Some((trace, span)) => {
                let parent = span.or_else(|| trace.remote_parent.clone());
                (trace, parent)
            }
            None => (self.new_trace(None), None),
        };
        let sampler = self.opts().traces_sampler.as_ref().filter(|_| parent.is_none());
        let attributes = if sampler.is_some() || trace.sampled { attributes() } else { Map::new() };
        if let Some(sampler) = sampler {
            let rate = sampler(&SamplingContext { name: &name, attributes: &attributes }).clamp(0.0, 1.0);
            trace.sampled = self.trace_sampled(&trace.trace_id, Some(rate));
        }
        SpanData {
            trace_id: trace.trace_id.clone(),
            span_id: util::hex_id(8),
            parent,
            name,
            kind,
            start: util::now_nanos(),
            began: Instant::now(),
            attributes,
            sampled: trace.sampled,
            error: false,
            ok: false,
            trace: Some(trace),
        }
    }

    /// The context in which `span` is the active span.
    pub(crate) fn span_ctx(&self, span: &SpanData) -> Vec<Entry> {
        let entry = scope::entry(self).unwrap_or_else(|| Entry {
            client: self.clone(),
            scope: self.inner.root.clone(),
            trace: None,
            span: None,
        });
        scope::with_entry(Entry { trace: span.trace.clone(), span: Some(span.span_id.clone()), ..entry })
    }

    pub(crate) fn end_span(&self, span: SpanData) {
        if !span.sampled {
            return;
        }
        let Some(shared) = self.live_for("traces") else { return };
        if span.trace.as_ref().is_some_and(|t| t.spans.fetch_add(1, Ordering::Relaxed) >= MAX_SPANS_PER_TRACE) {
            shared.record("queue_overflow", "span", 1);
            return;
        }
        if self.opts().before_send_span.is_none() {
            let mut span = span;
            self.inner.redactor.finish_span(&mut span.name, &mut span.attributes);
            let ids = self.read(|s| [s.user_id.clone(), s.session_id.clone(), s.device_id.clone()]);
            let room = crate::redact::limits().attributes.saturating_sub(span.attributes.len());
            let more: Vec<(&str, String)> = util::IDENTITY_ATTRIBUTES
                .into_iter()
                .zip(ids)
                .filter_map(|(key, id)| Some((key, id?)))
                .filter(|(key, _)| !span.attributes.contains_key(*key))
                .take(room)
                .collect();
            if !shared.push(Kind::Span, span.otlp_text(&more)) {
                self.dropped();
            }
            return;
        }
        let mut record = span.to_otlp();
        if let Some(attributes) = record["attributes"].as_array_mut() {
            let own: Vec<Value> = attributes.iter().map(|a| a["key"].clone()).collect();
            attributes.extend(self.identity_attributes().into_iter().filter(|a| !own.contains(&a["key"])));
        }
        if let Some(mut record) = hook(&self.inner.diag, &self.opts().before_send_span, record) {
            self.inner.redactor.finish_otlp(&mut record);
            self.push(&shared, Kind::Span, record);
        }
    }

    fn identity_attributes(&self) -> Vec<Value> {
        let ids = self.read(|s| [s.user_id.clone(), s.session_id.clone(), s.device_id.clone()]);
        util::IDENTITY_ATTRIBUTES
            .into_iter()
            .zip(ids)
            .filter_map(|(k, v)| Some(trace::attribute(k, &json!(v?))))
            .collect()
    }

    /// A span around `f`, a child of the active span. Returns what `f` returns.
    pub fn start_span<R>(&self, name: &str, f: impl FnOnce() -> R) -> R {
        self.start_span_with(name, (), f)
    }

    /// [`start_span`](Self::start_span) with attributes, which `traces_sampler` sees on a root span.
    pub fn start_span_with<R>(&self, name: &str, attributes: impl ToJson, f: impl FnOnce() -> R) -> R {
        let span = self.own_span(name, attributes);
        let ctx = self.span_ctx(&span);
        scope::run(ctx, move || {
            let _guard = SpanGuard { client: self.clone(), span: Some(span) };
            f()
        })
    }

    /// The async form of [`start_span`](Self::start_span).
    pub fn start_span_async<F: Future>(&self, name: &str, future: F) -> ScopeFuture<impl Future<Output = F::Output>> {
        self.start_span_async_with(name, (), future)
    }

    /// The async form of [`start_span_with`](Self::start_span_with).
    pub fn start_span_async_with<F: Future>(
        &self,
        name: &str,
        attributes: impl ToJson,
        future: F,
    ) -> ScopeFuture<impl Future<Output = F::Output>> {
        let span = self.own_span(name, attributes);
        let ctx = self.span_ctx(&span);
        let guard = SpanGuard { client: self.clone(), span: Some(span) };
        ScopeFuture::new(ctx, async move {
            let _guard = guard;
            future.await
        })
    }

    fn own_span(&self, name: &str, attributes: impl ToJson) -> SpanData {
        self.begin_span(name.to_owned(), trace::INTERNAL, || attribute_map(attributes.into_json()))
    }

    /// The `traceparent` of the active span, for work that goes on elsewhere, such as a queued
    /// job, to pass to [`continue_trace`](Self::continue_trace). `None` outside a unit of work.
    pub fn traceparent(&self) -> Option<String> {
        let entry = scope::entry(self)?;
        let trace = entry.trace?;
        let span = entry.span.or(trace.remote_parent).unwrap_or_else(|| util::hex_id(8));
        Some(trace::traceparent(&trace.trace_id, &span, trace.sampled))
    }

    /// Runs `f` as a new unit of work, like [`enter_scope`](Self::enter_scope), in the trace of
    /// `traceparent`: its spans are children of that span and follow its sampling. An invalid
    /// `traceparent` starts a new trace.
    pub fn continue_trace<R>(&self, traceparent: &str, f: impl FnOnce() -> R) -> R {
        scope::run(self.continued(traceparent), f)
    }

    /// The async form of [`continue_trace`](Self::continue_trace).
    pub fn continue_trace_async<F: Future>(&self, traceparent: &str, future: F) -> ScopeFuture<F> {
        ScopeFuture::new(self.continued(traceparent), future)
    }

    fn continued(&self, traceparent: &str) -> Vec<Entry> {
        let fresh = self.fresh();
        let trace = trace::parse_traceparent(traceparent).map(|incoming| self.new_trace(Some(incoming)));
        scope::with_entry(Entry { trace: trace.or(fresh.trace), ..fresh })
    }

    /// Starts a `CLIENT` span for an outgoing request made with any HTTP client. Add
    /// [`Outgoing::headers`] to the request, then call [`Outgoing::finish`] with the status.
    pub fn outgoing(&self, method: &str, url: &str) -> Outgoing {
        let (method, host) = (method.to_uppercase(), trace::host_of(url).to_lowercase());
        let span = self.begin_span(method.clone(), trace::CLIENT, || {
            let attributes =
                [("http.request.method", &*method), ("url.full", &trace::reduce_url(url)), ("server.address", &host)];
            attributes.into_iter().map(|(k, v)| (k.to_owned(), json!(v))).collect()
        });
        let targeted = self.opts().trace_propagation_targets.iter().any(|t| {
            let t = t.trim().to_lowercase();
            !t.is_empty() && (host == t || host.ends_with(&format!(".{t}")))
        });
        let mut headers = Vec::new();
        if targeted {
            headers.push(("traceparent", trace::traceparent(&span.trace_id, &span.span_id, span.sampled)));
            headers.extend(self.baggage(false).map(|b| ("baggage", b)));
        }
        Outgoing { headers, guard: SpanGuard { client: self.clone(), span: Some(span) } }
    }

    /// The scope's `tasalio.*` baggage members, the user's too for a job; `None` without identity.
    fn baggage(&self, with_user: bool) -> Option<String> {
        let ids = self.read(|s| {
            [
                ("tasalio.device_id", s.device_id.clone()),
                ("tasalio.session_id", s.session_id.clone()),
                ("tasalio.user_id", s.user_id.clone().filter(|_| with_user)),
            ]
        });
        let members: Vec<String> =
            ids.into_iter().filter_map(|(k, v)| Some(format!("{k}={}", util::percent_encode(&v?)))).collect();
        (!members.is_empty()).then(|| members.join(","))
    }

    /// The `traceparent` and `baggage` (device, session and user) of the current unit of work,
    /// to store with a queued job and hand to [`continue_from_headers`](Self::continue_from_headers).
    pub fn propagation_headers(&self) -> Vec<(&'static str, String)> {
        let traceparent = self.traceparent().map(|t| ("traceparent", t));
        traceparent.into_iter().chain(self.baggage(true).map(|b| ("baggage", b))).collect()
    }

    /// Runs `f` as a new unit of work, like [`enter_scope`](Self::enter_scope), in the trace and
    /// with the identity of `headers` from [`propagation_headers`](Self::propagation_headers).
    pub fn continue_from_headers<'a, R>(
        &self,
        headers: impl IntoIterator<Item = (&'a str, &'a str)>,
        f: impl FnOnce() -> R,
    ) -> R {
        scope::run(self.resumed(headers), f)
    }

    /// The async form of [`continue_from_headers`](Self::continue_from_headers).
    pub fn continue_from_headers_async<'a, F: Future>(
        &self,
        headers: impl IntoIterator<Item = (&'a str, &'a str)>,
        future: F,
    ) -> ScopeFuture<F> {
        ScopeFuture::new(self.resumed(headers), future)
    }

    fn resumed<'a>(&self, headers: impl IntoIterator<Item = (&'a str, &'a str)>) -> Vec<Entry> {
        let headers: Vec<(&str, &str)> = headers.into_iter().collect();
        scope::run(scope::with_entry(Entry { trace: None, ..self.fresh() }), || {
            self.scope_from_headers(headers.iter().copied());
            let baggage = headers.iter().filter(|(k, _)| k.eq_ignore_ascii_case("baggage")).map(|(_, v)| *v);
            let user = trace::baggage_member(&baggage.collect::<Vec<_>>().join(","), "tasalio.user_id");
            if let Some(user) = user.as_deref().and_then(valid_id) {
                lock(&self.scope()).user_id = Some(user);
            }
            scope::current()
        })
    }

    /// Opens a request's unit of work: a fresh scope from the headers and a `SERVER` span.
    #[allow(dead_code)]
    pub(crate) fn request(
        &self,
        method: &str,
        route: Option<&str>,
        path: &str,
        headers: &[(String, String)],
    ) -> RequestUnit {
        scope::run(scope::with_entry(Entry { trace: None, ..self.fresh() }), || {
            self.scope_from_headers(headers.iter().map(|(k, v)| (k.as_str(), v.as_str())));
            let kept = request_headers(headers, self.opts(), &self.inner.redactor);
            let path = route.map_or_else(|| trace::reduce_path(path), str::to_owned);
            let path = util::truncate(&path, 1024);
            {
                let scope = self.scope();
                let mut scope = lock(&scope);
                scope.request = Some(json!({ "method": method, "url": path, "headers": kept }));
                scope.route = route.map(str::to_owned);
            }
            let name = route.map_or_else(|| method.to_owned(), |r| format!("{method} {r}"));
            let host = headers.iter().find(|(k, _)| k.eq_ignore_ascii_case("host")).map(|(_, h)| trace::host_of(h));
            let span = self.begin_span(name, trace::SERVER, || {
                let attributes = [
                    ("http.request.method", Some(method)),
                    ("http.route", route),
                    ("url.path", Some(path.as_str())),
                    ("server.address", host),
                ];
                attributes.into_iter().filter_map(|(k, v)| Some((k.to_owned(), json!(v?)))).collect()
            });
            let mut span = span;
            if headers.iter().any(|(k, v)| k.eq_ignore_ascii_case("user-agent") && is_bot(v)) {
                span.sampled = false;
                if let Some(trace) = &mut span.trace {
                    trace.sampled = false;
                }
            }
            RequestUnit { ctx: self.span_ctx(&span), client: self.clone(), span: Some(span), status: None }
        })
    }

    // ---- logs ----

    /// A log record with the current trace and identity. A string is the body; an object as the
    /// message becomes attributes, with its JSON as the body.
    pub fn log(&self, level: Level, message: impl ToJson, attributes: impl ToJson) {
        if !self.logs_at(level) {
            return;
        }
        let mut attributes = attribute_map(attributes.into_json());
        let message = match message.into_json() {
            Value::String(text) => Some(text),
            Value::Null => Some(String::new()),
            Value::Object(map) => {
                attributes.extend(attribute_map(Value::Object(map)));
                None
            }
            other => Some(other.to_string()),
        };
        let (trace_id, span_id) = self.trace_ids();
        self.log_record(level, message, attributes, trace_id, span_id, None);
    }

    /// A log record for an error: the body is its type and message, and `exception.type` and
    /// `exception.message` are set. It is not captured as an error; `capture_error` does that.
    pub fn log_error(&self, level: Level, err: &(dyn std::error::Error + 'static), attributes: impl ToJson) {
        if !self.logs_at(level) {
            return;
        }
        let mut attributes = attribute_map(attributes.into_json());
        let body = exception_attributes(&mut attributes, &error::type_name(err), &err.to_string());
        let (trace_id, span_id) = self.trace_ids();
        self.log_record(level, Some(body), attributes, trace_id, span_id, None);
    }

    /// Whether a record at `level` passes `log_level`, for every way a log comes in.
    pub(crate) fn logs_at(&self, level: Level) -> bool {
        self.inner.config.log_level.is_some_and(|floor| level >= floor)
    }

    /// `max_logs_per_second`: a bucket of ten seconds' worth, refilled at the rate.
    fn log_admitted(&self) -> bool {
        let rate = f64::from(self.inner.config.max_logs_per_second);
        if rate == 0.0 {
            return true;
        }
        let mut bucket = lock(&self.inner.log_bucket);
        let now = Instant::now();
        bucket.0 = (bucket.0 + now.duration_since(bucket.1).as_secs_f64() * rate).min(rate * 10.0);
        bucket.1 = now;
        let admitted = bucket.0 >= 1.0;
        if admitted {
            bucket.0 -= 1.0;
        }
        admitted
    }

    /// `message` `None` is a record without one: the body is its attributes as JSON, redacted.
    pub(crate) fn log_record(
        &self,
        level: Level,
        message: Option<String>,
        attributes: Map<String, Value>,
        trace_id: Option<String>,
        span_id: Option<String>,
        logger: Option<&str>,
    ) {
        if !self.logs_at(level) {
            return;
        }
        let Some(shared) = self.live_for("logs") else { return };
        if !self.log_admitted() {
            shared.record("ratelimit", "log", 1);
            return self.inner.diag.log(
                Level::Warn,
                "log_rate",
                &format!(
                    "more than {} log records a second; the newest are dropped (max_logs_per_second)",
                    self.inner.config.max_logs_per_second
                ),
            );
        }
        let limits = crate::redact::limits();
        let body = message.map_or_else(
            || {
                let mut shown = attributes.clone();
                self.inner.redactor.finish_map(&mut shown, limits.value);
                Value::Object(shown).to_string()
            },
            |text| util::truncate(&text, limits.body + SLACK),
        );
        let now = util::now_nanos().to_string();
        let mut list = trace::attributes(&attributes);
        if let Some(list) = list.as_array_mut() {
            let own: Vec<Value> = list.iter().map(|a| a["key"].clone()).collect();
            list.extend(self.identity_attributes().into_iter().filter(|a| !own.contains(&a["key"])));
        }
        let mut record = json!({
            "timeUnixNano": now,
            "observedTimeUnixNano": now,
            "severityNumber": level.severity(),
            "severityText": level.as_str(),
            "body": { "stringValue": body },
            "attributes": list,
        });
        if let Some(trace_id) = trace_id {
            record["traceId"] = json!(trace_id);
        }
        if let Some(span_id) = span_id {
            record["spanId"] = json!(span_id);
        }
        if let Some(mut record) = hook(&self.inner.diag, &self.opts().before_send_log, record) {
            self.inner.redactor.finish_otlp(&mut record);
            if !shared.push_log(record.to_string(), logger) {
                self.dropped();
            }
        }
    }

    // ---- heartbeats ----

    /// Reports a heartbeat by its handle (`nightly-sync`), or by its 32-character token.
    /// `run_id` pairs a start with its finish. Never blocks the job.
    pub fn check_in(&self, handle: &str, status: CheckIn, run_id: Option<&str>) {
        let options = CheckInOptions { run_id: run_id.map(str::to_owned), ..CheckInOptions::default() };
        self.check_in_with(handle, status, &options);
    }

    /// [`check_in`](Self::check_in) with the run's duration and output, and the monitor config
    /// that creates or updates the heartbeat.
    pub fn check_in_with(&self, handle: &str, status: CheckIn, options: &CheckInOptions) {
        if let Some((shared, request)) = self.ping(handle, status, options) {
            shared.ping(handle, request);
        }
    }

    /// The request for one check-in, unless heartbeats are off or this one cannot be sent.
    fn ping(&self, handle: &str, status: CheckIn, options: &CheckInOptions) -> Option<(Arc<Shared>, HttpRequest)> {
        if !self.inner.config.heartbeats {
            return None;
        }
        let shared = self.live()?;
        let diag = &self.inner.diag;
        if handle.is_empty() {
            diag.log(Level::Warn, "heartbeat_handle", "check_in: the handle is empty; nothing sent");
            return None;
        }
        let output = options.output.as_deref().map(|output| {
            let mut output = tail(output, MAX_OUTPUT_BYTES + SLACK).to_owned();
            self.inner.redactor.string(&mut output);
            tail(&output, MAX_OUTPUT_BYTES).to_owned()
        });
        let timeout = Duration::from_millis(self.opts().request_timeout_ms);
        let host = &self.inner.config.host;
        if is_token(handle) {
            let signal = match status {
                CheckIn::Ok | CheckIn::Exit(0) => String::new(),
                CheckIn::Start => "/start".into(),
                CheckIn::Fail => "/fail".into(),
                CheckIn::Exit(code) => format!("/{code}"),
            };
            let query =
                options.run_id.as_ref().map(|r| format!("?rid={}", util::percent_encode(r))).unwrap_or_default();
            let request = HttpRequest {
                method: "POST",
                url: format!("{host}/v1/check-ins/{handle}{signal}{query}"),
                headers: vec![("Content-Type", "text/plain".into())],
                body: output.unwrap_or_default().into_bytes(),
                timeout,
            };
            return Some((shared, request));
        }
        if !self.inner.otlp {
            diag.log(
                Level::Warn,
                "heartbeat_key",
                "a check-in by handle needs the project's secret key (tsl_sk_...); nothing sent",
            );
            return None;
        }
        let (status, code) = match status {
            CheckIn::Start => ("start", None),
            CheckIn::Ok | CheckIn::Exit(0) => ("ok", None),
            CheckIn::Fail => ("fail", None),
            CheckIn::Exit(code) => ("fail", Some(code)),
        };
        let (trace_id, span_id) = self.trace_ids();
        let release = Some(&self.inner.config.release).filter(|r| !r.is_empty());
        let mut body = json!({ "handle": handle, "status": status, "environment": self.inner.config.environment });
        let fields = [
            ("runId", options.run_id.as_ref().map(|v| json!(v))),
            ("durationMs", options.duration.map(|d| json!(d.as_millis() as u64))),
            ("exitCode", code.map(|c| json!(c))),
            ("output", output.map(|o| json!(o))),
            ("release", release.map(|r| json!(r))),
            ("traceId", trace_id.map(|t| json!(t))),
            ("spanId", span_id.map(|s| json!(s))),
            ("eventId", options.event_id.as_ref().map(|e| json!(e))),
            ("monitor", options.monitor.as_ref().map(Monitor::json)),
        ];
        for (key, value) in fields {
            if let Some(value) = value {
                body[key] = value;
            }
        }
        let request = HttpRequest {
            method: "POST",
            url: format!("{host}/v1/check-ins"),
            headers: vec![
                ("Content-Type", "application/json".into()),
                ("Authorization", format!("Bearer {}", self.inner.config.key)),
            ],
            body: body.to_string().into_bytes(),
            timeout,
        };
        Some((shared, request))
    }

    /// Runs `job` as a unit of work between a `start` and an `ok`, or a `fail` with the error's
    /// type and message. The error is captured once, tagged `heartbeat.handle` and
    /// `heartbeat.run_id`, and returned as it was; a panic is reported as a failure and passes
    /// through. The check-ins never wait on the network.
    pub fn with_heartbeat<T, E: Display>(&self, handle: &str, job: impl FnOnce() -> Result<T, E>) -> Result<T, E> {
        self.beat(handle, None, job)
    }

    /// [`with_heartbeat`](Self::with_heartbeat), sending `monitor` with the start, so the
    /// heartbeat exists from the job's first run and follows its schedule when that changes.
    pub fn with_heartbeat_monitor<T, E: Display>(
        &self,
        handle: &str,
        monitor: &Monitor,
        job: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, E> {
        self.beat(handle, Some(monitor), job)
    }

    fn beat<T, E: Display>(
        &self,
        handle: &str,
        monitor: Option<&Monitor>,
        job: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, E> {
        self.enter_scope(|| {
            let mut beat = Beat::start(self, handle, monitor);
            let result = job();
            beat.finish(result.as_ref().err());
            result
        })
    }

    /// The async form of [`with_heartbeat`](Self::with_heartbeat), for scheduled tasks.
    pub fn heartbeat<T, E: Display>(
        &self,
        handle: &str,
        job: impl Future<Output = Result<T, E>>,
    ) -> impl Future<Output = Result<T, E>> {
        self.beat_async(handle.to_owned(), None, job)
    }

    /// The async form of [`with_heartbeat_monitor`](Self::with_heartbeat_monitor).
    pub fn heartbeat_monitor<T, E: Display>(
        &self,
        handle: &str,
        monitor: &Monitor,
        job: impl Future<Output = Result<T, E>>,
    ) -> impl Future<Output = Result<T, E>> {
        self.beat_async(handle.to_owned(), Some(monitor.clone()), job)
    }

    fn beat_async<T, E: Display>(
        &self,
        handle: String,
        monitor: Option<Monitor>,
        job: impl Future<Output = Result<T, E>>,
    ) -> impl Future<Output = Result<T, E>> {
        let client = self.clone();
        self.enter_scope_async(async move {
            let mut beat = Beat::start(&client, &handle, monitor.as_ref());
            let result = job.await;
            beat.finish(result.as_ref().err());
            result
        })
    }

    /// Pings `handle` now and then every `interval` (a minute when `None`, never under 30
    /// seconds) until [`Heartbeat::stop`] or `close()`, for a worker that has no runs to report.
    /// Call [`Heartbeat::tick`] from the work loop and a loop that hangs stops the pings. The
    /// timer never keeps the process alive, and asking twice for one handle gives the same heartbeat.
    pub fn start_heartbeat(&self, handle: &str, interval: Option<Duration>) -> Heartbeat {
        let interval = interval.unwrap_or(Duration::from_secs(60)).max(MIN_BEAT);
        if let Some((shared, request)) = self.ping(handle, CheckIn::Ok, &CheckInOptions::default()) {
            shared.start_beat(handle, request, interval);
        }
        Heartbeat { client: self.clone(), handle: handle.to_owned() }
    }

    // ---- lifecycle ----

    /// Sends what is queued and waits up to `timeout` (default `shutdown_timeout_ms`). True when
    /// every record and heartbeat queued at the call was accepted. Called from a `before*` hook,
    /// the logger or the transport it returns `false` at once. In async code use
    /// [`flush_async`](Self::flush_async): this one blocks the thread.
    pub fn flush(&self, timeout: Option<Duration>) -> bool {
        if scope::in_callback() || scope::on_sdk_thread() {
            return false;
        }
        match self.live() {
            Some(shared) => {
                shared.flush(timeout.unwrap_or(Duration::from_millis(self.opts().shutdown_timeout_ms)), false)
            }
            None => self.shared().is_none_or(|s| !s.is_stopped()),
        }
    }

    /// [`flush`](Self::flush) to await: the sending starts at the call, and no thread of the
    /// runtime is blocked while it goes on. Resolves to `false` once `timeout` has passed.
    pub fn flush_async(&self, timeout: Option<Duration>) -> impl Future<Output = bool> + Send + 'static + use<> {
        let timeout = timeout.unwrap_or(Duration::from_millis(self.opts().shutdown_timeout_ms));
        if scope::in_callback() || scope::on_sdk_thread() {
            return Flushing::answered(false);
        }
        match self.live() {
            Some(shared) => shared.flush_async(timeout),
            None => Flushing::answered(self.shared().is_none_or(|s| !s.is_stopped())),
        }
    }

    /// Moves the sender's clock forward, for tests of holds, retries and heartbeats.
    #[doc(hidden)]
    pub fn __advance(&self, by: Duration) {
        if let Some(shared) = self.shared() {
            shared.advance(by);
        }
    }

    /// A close under way counts: it holds the lock through the final flush.
    pub(crate) fn is_closed(&self) -> bool {
        !matches!(self.inner.closed.try_lock().as_deref(), Ok(None))
    }

    /// Final flush, then stops for good. Every call returns the first call's outcome.
    pub fn close(&self, timeout: Option<Duration>) -> bool {
        if scope::in_callback() || scope::on_sdk_thread() {
            return false;
        }
        let mut closed = lock(&self.inner.closed);
        if let Some(outcome) = *closed {
            return outcome;
        }
        let budget = timeout.unwrap_or(Duration::from_millis(self.opts().shutdown_timeout_ms));
        let outcome = match self.shared() {
            Some(shared) if self.live().is_some() => shared.flush(budget, true),
            Some(shared) => {
                shared.flush(Duration::ZERO, true);
                true
            }
            None => true,
        };
        *closed = Some(outcome);
        outcome
    }
}

/// Where an error's frames come from. Resolved only once the error is going to be sent.
#[allow(dead_code)] // each variant has its feature
pub(crate) enum Stack<'a> {
    None,
    /// Here, when `attach_stacktrace` is on.
    Here,
    Owned(Backtrace),
    Borrowed(&'a Backtrace),
    Text(String),
}

enum Frames {
    Ready(Vec<Value>),
    Trace(Backtrace),
    Text(String),
}

impl Frames {
    fn resolve(self, opts: &Options) -> Vec<Value> {
        match self {
            Frames::Ready(frames) => frames,
            Frames::Trace(trace) => error::frames(&trace, opts),
            Frames::Text(text) => error::parse(&text, opts),
        }
    }
}

/// An error on its way to [`Client::capture`].
pub(crate) struct Captured<'a> {
    pub exceptions: Vec<Value>,
    pub stack: Stack<'a>,
    /// Where it was raised (`file:line`), which tells repeats apart before any stack is taken.
    pub at: String,
    pub level: &'static str,
    pub mechanism: &'static str,
    pub synthetic: bool,
    /// Where the error value lives: one failure seen by the logger and by a handler is one object.
    pub object: Option<usize>,
}

impl<'a> Captured<'a> {
    pub(crate) fn new(exceptions: Vec<Value>, stack: Stack<'a>, mechanism: &'static str) -> Self {
        Captured { exceptions, stack, at: String::new(), level: "error", mechanism, synthetic: false, object: None }
    }

    pub(crate) fn of(mut self, err: &dyn std::error::Error) -> Self {
        self.object = Some(std::ptr::from_ref(err).cast::<()>() as usize);
        self
    }

    pub(crate) fn at(mut self, at: &std::panic::Location<'_>) -> Self {
        self.at = format!("{}:{}", at.file(), at.line());
        self
    }
}

/// Ends a span when dropped; a panic on the way marks it an error.
pub(crate) struct SpanGuard {
    pub(crate) client: Client,
    pub(crate) span: Option<SpanData>,
}

impl Drop for SpanGuard {
    fn drop(&mut self) {
        if let Some(mut span) = self.span.take() {
            span.error |= std::thread::panicking();
            self.client.end_span(span);
        }
    }
}

/// An outgoing request's span and the headers to send with it.
pub struct Outgoing {
    headers: Vec<(&'static str, String)>,
    guard: SpanGuard,
}

impl Outgoing {
    /// `traceparent` and `baggage`, when the host is in `trace_propagation_targets`.
    pub fn headers(&self) -> &[(&'static str, String)] {
        &self.headers
    }

    /// [`headers`](Self::headers) for a request that already carries `app`'s headers, each to
    /// set in place of the request's own: a `traceparent` the app set is kept, and a `baggage`
    /// the app set keeps its members and gains Tasalio's once.
    pub fn headers_with<'a>(&self, app: impl IntoIterator<Item = (&'a str, &'a str)>) -> Vec<(&'static str, String)> {
        let (mut traceparent, mut baggage) = (false, Vec::new());
        for (name, value) in app {
            if name.eq_ignore_ascii_case("traceparent") {
                traceparent = true;
            } else if name.eq_ignore_ascii_case("baggage") {
                let own = |m: &&str| m.trim_start().starts_with("tasalio.");
                baggage.extend(value.split(',').filter(|m| !m.trim().is_empty() && !own(m)).map(str::trim));
            }
        }
        let mut headers = Vec::new();
        for (name, value) in &self.headers {
            match *name {
                "traceparent" if traceparent => {}
                "baggage" => {
                    baggage.push(value);
                    headers.push(("baggage", baggage.join(",")));
                }
                _ => headers.push((*name, value.clone())),
            }
        }
        headers
    }

    /// Ends the span with the response status, or `None` when no response came.
    pub fn finish(mut self, status: Option<u16>) {
        if let Some(span) = self.guard.span.as_mut() {
            if let Some(status) = status {
                span.attributes.insert("http.response.status_code".into(), json!(status));
            }
            span.error = status.is_none_or(|s| s >= 400);
        }
    }
}

/// A request's unit of work, shared by the framework adapters. Ends the request span when dropped.
#[allow(dead_code)]
pub(crate) struct RequestUnit {
    ctx: Vec<Entry>,
    client: Client,
    span: Option<SpanData>,
    status: Option<u16>,
}

#[allow(dead_code)]
impl RequestUnit {
    pub(crate) fn run<R>(&self, f: impl FnOnce() -> R) -> R {
        scope::run(self.ctx.clone(), f)
    }

    pub(crate) fn bind<F: Future>(&self, future: F) -> ScopeFuture<F> {
        ScopeFuture::new(self.ctx.clone(), future)
    }

    /// The response status, or `None` when there was none; the span ends when the unit drops.
    pub(crate) fn finish(&mut self, status: Option<u16>) {
        self.status = status;
    }

    /// Reports a 5xx answer no error of the request explains, as the framework's: axum turns a
    /// handler's error into a response and keeps nothing else of it.
    pub(crate) fn report_status(&self) {
        let Some(status) = self.status.filter(|s| *s >= 500) else { return };
        self.run(|| {
            let request = self.client.read(|s| (!s.reported).then(|| s.request.clone()).flatten());
            let Some(request) = request else { return };
            let at = format!("{} {}", request["method"].as_str().unwrap_or(""), request["url"].as_str().unwrap_or(""));
            let exception = error::exception("HttpError", &format!("{at} answered {status}"));
            let mut error = Captured::new(vec![exception], Stack::None, "framework");
            (error.at, error.synthetic) = (at, true);
            self.client.capture(error, &CallOptions { handled: Some(false), ..CallOptions::default() });
        });
    }
}

impl Drop for RequestUnit {
    fn drop(&mut self) {
        let Some(mut span) = self.span.take() else { return };
        if let Some(status) = self.status {
            span.attributes.insert("http.response.status_code".into(), json!(status));
        }
        span.error = self.status.is_none_or(|s| s >= 500);
        let client = self.client.clone();
        scope::run(self.ctx.clone(), || client.end_span(span));
    }
}

/// One run of a job between its `start` and its finish.
struct Beat {
    client: Client,
    handle: String,
    run: String,
    started: Instant,
    done: bool,
}

impl Beat {
    fn start(client: &Client, handle: &str, monitor: Option<&Monitor>) -> Beat {
        let run = util::uuid();
        client.set_tag("heartbeat.handle", handle);
        client.set_tag("heartbeat.run_id", &run);
        let options = CheckInOptions { run_id: Some(run.clone()), monitor: monitor.cloned(), ..Default::default() };
        client.check_in_with(handle, CheckIn::Start, &options);
        Beat { client: client.clone(), handle: handle.to_owned(), run, started: Instant::now(), done: false }
    }

    fn finish<E: Display>(&mut self, failure: Option<&E>) {
        self.done = true;
        let mut options = CheckInOptions::new().run_id(&self.run).duration(self.started.elapsed());
        let Some(failure) = failure else {
            return self.client.check_in_with(&self.handle, CheckIn::Ok, &options);
        };
        let name = util::short_type_name::<E>();
        let message = failure.to_string();
        let error = Captured::new(vec![error::exception(name, &message)], Stack::Here, "manual");
        options.event_id = self.client.capture(error, &CallOptions::default());
        options.output = Some(format!("{name}: {message}"));
        self.client.check_in_with(&self.handle, CheckIn::Fail, &options);
    }
}

impl Drop for Beat {
    fn drop(&mut self) {
        if !self.done {
            let why =
                if std::thread::panicking() { "the job panicked" } else { "the job was cancelled before it finished" };
            let options = CheckInOptions::new().run_id(&self.run).duration(self.started.elapsed()).output(why);
            self.client.check_in_with(&self.handle, CheckIn::Fail, &options);
        }
    }
}

/// A crawler, a headless browser or an uptime probe: its requests make no trace.
fn is_bot(user_agent: &str) -> bool {
    static BOTS: OnceLock<Vec<String>> = OnceLock::new();
    let bots = BOTS.get_or_init(|| {
        let contract: Value = include_str!("../spec/contracts/bot-user-agents.json").parse().unwrap_or_default();
        contract["substrings"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_lowercase)
            .collect()
    });
    let user_agent = user_agent.to_lowercase();
    bots.iter().any(|bot| user_agent.contains(bot))
}

const SAFE_HEADERS: [&str; 7] =
    ["accept", "accept-language", "content-length", "content-type", "host", "referer", "user-agent"];
const SENSITIVE_HEADER_TERMS: [&str; 19] = [
    "auth",
    "token",
    "secret",
    "password",
    "passwd",
    "pwd",
    "key",
    "jwt",
    "bearer",
    "sso",
    "saml",
    "csrf",
    "xsrf",
    "credential",
    "session",
    "sid",
    "identity",
    "signature",
    "cookie",
];

/// The request headers SPEC section 19 lets out: the seven safe ones and those `request_headers`
/// names, or with `send_default_pii` every one. A sensitive name sends `[Filtered]`, a header
/// that carries the client's address needs `send_default_pii`, and every value passes redaction.
fn request_headers(headers: &[(String, String)], opts: &Options, redactor: &Redactor) -> Map<String, Value> {
    let pii = opts.send_default_pii;
    let named = |name: &str| opts.request_headers.iter().any(|h| h.eq_ignore_ascii_case(name));
    let address = |name: &str| name.contains("forwarded") || name.ends_with("-ip") || name.contains("-ip-");
    let headers = headers.iter().map(|(k, v)| (k, k.to_lowercase(), v));
    let sent = headers
        .filter(|(_, name, _)| pii || SAFE_HEADERS.contains(&name.as_str()) || (named(name) && !address(name)))
        .take(50);
    sent.map(|(key, name, value)| {
        let mut value = match name.as_str() {
            "referer" => trace::reduce_url(value),
            name if SENSITIVE_HEADER_TERMS.iter().any(|t| name.contains(t)) || redactor.key(key) => MASK.into(),
            _ => value.clone(),
        };
        redactor.cut(&mut value, 1024);
        (util::truncate(key, 128), Value::String(value))
    })
    .collect()
}

/// OTLP attributes as a bounded object; a value is cut to its own limit once it is redacted.
pub(crate) fn attribute_map(mut value: Value) -> Map<String, Value> {
    let longest = crate::redact::limits().long_value + SLACK;
    util::bound(&mut value, crate::redact::limits().depth, longest, crate::redact::limits().attributes);
    match value {
        Value::Object(map) => map,
        _ => Map::new(),
    }
}

/// Sets `exception.type` and `exception.message`, and returns the body for that error.
pub(crate) fn exception_attributes(attributes: &mut Map<String, Value>, kind: &str, message: &str) -> String {
    attributes.insert("exception.type".into(), json!(kind));
    attributes.insert("exception.message".into(), json!(message));
    format!("{kind}: {message}")
}

fn timestamp(call: &CallOptions) -> String {
    let at = call.timestamp.and_then(|at| at.duration_since(std::time::UNIX_EPOCH).ok());
    util::iso8601(at.map_or_else(util::now_ms, |d| d.as_millis() as u64))
}

/// Normalises trait operations as `fixtures/traits.json` says: `(set, set_once, unset, drops)`.
#[allow(clippy::type_complexity)]
pub(crate) fn traits(
    set: &Value,
    set_once: &Value,
    unset: &[String],
) -> (Map<String, Value>, Map<String, Value>, Vec<String>, Vec<(String, &'static str)>) {
    let mut drops = Vec::new();
    let mut clean = |ops: &Value| -> Map<String, Value> {
        let mut out = Map::new();
        for (key, value) in ops.as_object().into_iter().flatten() {
            let lower = key.to_lowercase();
            let canonical = match lower.as_str() {
                "email" | "name" | "username" | "avatar" | "created" => format!("${lower}"),
                "createdat" => "$created".into(),
                _ => key.clone(),
            };
            let code = if canonical.starts_with('$') && !CANONICAL_TRAITS.contains(&canonical.as_str()) {
                Some("reserved_key")
            } else if canonical.len() > 128 {
                Some("key_too_large")
            } else {
                match value {
                    Value::String(s) if s.len() > 255 => Some("value_too_large"),
                    Value::String(_) | Value::Int(_) | Value::Float(_) | Value::Bool(_) => None,
                    _ => Some("invalid_type"),
                }
            };
            match code {
                Some(code) => drops.push((key.clone(), code)),
                None => {
                    out.insert(canonical, value.clone());
                }
            }
        }
        out
    };
    let set = clean(set);
    let mut set_once = clean(set_once);
    set_once.retain(|key, _| {
        let keep = !set.contains_key(key);
        if !keep {
            drops.push((key.clone(), "conflicting_op"));
        }
        keep
    });
    let mut kept = Vec::new();
    for key in unset {
        if key.is_empty() {
            drops.push((String::new(), "invalid_type"));
        } else if set.contains_key(key) || set_once.contains_key(key) {
            drops.push((key.clone(), "conflicting_op"));
        } else {
            kept.push(key.clone());
        }
    }
    (set, set_once, kept, drops)
}

#[cfg(test)]
mod tests {
    use super::*;

    const TOKEN: &str = "0123456789abcdef0123456789abcdef";

    #[test]
    fn the_error_valve_caps_one_shape_a_minute() {
        let client = Client::new(Options::new().max_errors_per_minute(2));
        let admitted = |shape: &str| client.admit(shape.to_owned());
        assert!(admitted("a") && admitted("a") && !admitted("a"));
        assert!(admitted("b"));
        for other in 0..50 {
            admitted(&format!("shape {other}"));
        }
        assert!(admitted("a"), "a shape forgotten starts over");
    }

    #[test]
    fn output_keeps_its_tail_on_a_character() {
        assert_eq!(tail("héllo", 4), "llo");
        assert_eq!(tail("abc", 10), "abc");
        assert!(is_token(TOKEN) && !is_token("nightly-sync") && !is_token(&TOKEN.to_uppercase()));
    }

    #[test]
    fn every_request_names_the_sdk() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = seen.clone();
        let client = Client::new(Options::new().key("tsl_sk_test").host("http://ingest.test").transport(
            move |req: HttpRequest| {
                let agent = req.headers.iter().find(|h| h.0 == "User-Agent").map(|h| h.1.clone());
                lock(&log).push((req.url, agent));
                crate::HttpResponse { status: 202, ..Default::default() }
            },
        ));
        client.track("signed_up", ());
        client.capture_message("boom", Level::Error);
        client.log(Level::Info, "hello", ());
        client.start_span("work", || ());
        client.check_in("nightly", CheckIn::Ok, None);
        client.check_in(TOKEN, CheckIn::Ok, None);
        assert!(client.flush(Some(Duration::from_secs(5))));
        let seen = lock(&seen);
        let by_token = format!("/v1/check-ins/{TOKEN}");
        for path in ["/v1/config", "/v1/batch", "/v1/errors", "/v1/logs", "/v1/traces", "/v1/check-ins", &by_token] {
            assert!(seen.iter().any(|(url, _)| url.ends_with(path)), "{path}");
        }
        let want = format!("tasalio-rust/{}", crate::VERSION);
        assert!(seen.iter().all(|(_, agent)| agent.as_deref() == Some(want.as_str())), "{seen:?}");
    }

    #[test]
    fn privacy_fixture_headers() {
        let cases: Value = include_str!("../spec/fixtures/privacy.json").parse().unwrap();
        for case in cases["cases"].as_array().unwrap().iter().filter(|c| c["kind"] == json!("headers")) {
            let Value::Object(input) = &case["in"] else { panic!() };
            let headers: Vec<(String, String)> =
                input.iter().map(|(k, v)| (k.clone(), v.as_str().unwrap().to_owned())).collect();
            let strings = |v: &Value| -> Vec<String> {
                v.as_array().into_iter().flatten().map(|k| k.as_str().unwrap().to_owned()).collect()
            };
            let (redactor, _) = Redactor::new(&strings(&case["redactedKeys"]));
            let opts = Options::new()
                .send_default_pii(case["sendDefaultPii"] == json!(true))
                .request_headers(strings(&case["requestHeaders"]));
            let sent = request_headers(&headers, &opts, &redactor);
            assert_eq!(Value::Object(sent), case["out"], "{}", case["name"]);
        }
    }

    #[test]
    fn the_key_goes_as_a_bearer_token_and_check_ins_carry_none() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = seen.clone();
        let client = Client::new(Options::new().key("tsl_sk_test").host("http://ingest.test").transport(
            move |req: HttpRequest| {
                let auth = req.headers.iter().find(|h| h.0.eq_ignore_ascii_case("authorization")).map(|h| h.1.clone());
                lock(&log).push((req.url, auth));
                crate::HttpResponse { status: 202, ..Default::default() }
            },
        ));
        client.track("signed_up", ());
        client.log(Level::Info, "hello", ());
        client.check_in("nightly", CheckIn::Start, Some("run-1"));
        client.check_in(TOKEN, CheckIn::Start, Some("run-1"));
        assert!(client.flush(Some(Duration::from_secs(5))));
        let seen = lock(&seen);
        let by_token = format!("/v1/check-ins/{TOKEN}/start?rid=run-1");
        for path in ["/v1/config", "/v1/batch", "/v1/logs", "/v1/check-ins", &by_token] {
            assert!(seen.iter().any(|(url, _)| url.ends_with(path)), "{path}");
        }
        for (url, auth) in seen.iter() {
            let want = (!url.contains("/v1/check-ins/")).then(|| "Bearer tsl_sk_test".to_owned());
            assert_eq!(auth, &want, "{url}");
        }
    }

    #[test]
    fn exit_codes_outside_a_byte_and_signals_are_failures() {
        assert_eq!(CheckIn::from(0), CheckIn::Exit(0));
        assert_eq!(CheckIn::from(3), CheckIn::Exit(3));
        assert_eq!(CheckIn::from(256), CheckIn::Fail);
        assert_eq!(CheckIn::from(-1), CheckIn::Fail);
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(CheckIn::from(std::process::ExitStatus::from_raw(3 << 8)), CheckIn::Exit(3));
            assert_eq!(CheckIn::from(std::process::ExitStatus::from_raw(9)), CheckIn::Fail);
        }
        #[cfg(windows)]
        {
            use std::os::windows::process::ExitStatusExt;
            assert_eq!(CheckIn::from(std::process::ExitStatus::from_raw(3)), CheckIn::Exit(3));
            assert_eq!(CheckIn::from(std::process::ExitStatus::from_raw(256)), CheckIn::Fail);
        }
    }

    #[test]
    fn stacks_only_when_asked() {
        let stacks = |attach: bool| {
            let errors = Arc::new(Mutex::new(Vec::new()));
            let seen = errors.clone();
            let client = Client::new(
                Options::new().key("tsl_sk_test").host("http://ingest.test").attach_stacktrace(attach).transport(
                    move |req: HttpRequest| {
                        if req.url.ends_with("/v1/errors") {
                            let body: Value = crate::transport::body_text(&req.body).parse().unwrap();
                            lock(&seen).push(body["errors"][0]["exceptions"][0]["stack"].clone());
                        }
                        crate::HttpResponse { status: 202, ..Default::default() }
                    },
                ),
            );
            client.capture_error(&std::io::Error::other("boom"));
            assert!(client.flush(Some(Duration::from_secs(5))));
            let stack = lock(&errors).pop().unwrap();
            stack.as_array().unwrap().len()
        };
        assert_eq!(stacks(false), 0);
        assert!(stacks(true) > 0);
    }

    #[test]
    fn traits_fixture() {
        let cases: Value = include_str!("../spec/fixtures/traits.json").parse().unwrap();
        let expand = |v: &Value| -> Value {
            let text = v.to_string().replace("<<256 x>>", &"x".repeat(256)).replace("<<255 x>>", &"x".repeat(255));
            text.replace("<<255 x quoted>>", &format!("\\\"{}\\\"", "x".repeat(255))).parse().unwrap()
        };
        for case in cases["cases"].as_array().unwrap() {
            let input = &expand(&case["in"]);
            let unset: Vec<String> = input["$unset"]
                .as_array()
                .map(|a| a.iter().map(|k| k.as_str().unwrap_or("").to_owned()).collect())
                .unwrap_or_default();
            let (set, set_once, unset, drops) = traits(&input["$set"], &input["$set_once"], &unset);
            let encode =
                |m: Map<String, Value>| -> Value { m.into_iter().map(|(k, v)| (k, json!(v.to_string()))).collect() };
            let out = expand(&case["out"]);
            let name = &case["name"];
            assert_eq!(encode(set), out["set"], "{name}");
            assert_eq!(encode(set_once), out["setOnce"], "{name}");
            assert_eq!(json!(unset), out["unset"], "{name}");
            let mut got: Vec<Value> =
                drops.into_iter().map(|(key, code)| json!({ "key": key, "code": code })).collect();
            let mut want = out["drops"].as_array().unwrap().clone();
            got.sort_by_key(|v| v.to_string());
            want.sort_by_key(|v| v.to_string());
            assert_eq!(got, want, "{name}");
        }
    }

    #[test]
    fn sampling_fixture() {
        let cases: Value = include_str!("../spec/fixtures/sampling.json").parse().unwrap();
        for case in cases["cases"].as_array().unwrap() {
            let unit = case["unit"].as_str().unwrap();
            assert!((util::sample_hash(unit) - case["hash"].as_f64().unwrap()).abs() < 1e-12, "{unit}");
        }
    }

    #[test]
    fn a_job_carries_the_trace_and_identity_and_repeated_headers_are_joined() {
        let client = Client::new(Options::new().key("tsl_sk_test").transport(|_| crate::HttpResponse::default()));
        let headers = client.enter_scope(|| {
            client.scope_from_headers([
                ("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
                ("baggage", "vendor=1"),
                ("baggage", "tasalio.device_id=d1"),
                ("cookie", "a=1"),
                ("cookie", "tsl_ses=s1.1.2"),
            ]);
            client.set_user(Some("u1"));
            client.propagation_headers()
        });
        let resumed = client.continue_from_headers(headers.iter().map(|(k, v)| (*k, v.as_str())), || {
            let ids = client.read(|s| [s.user_id.clone(), s.device_id.clone(), s.session_id.clone()]);
            (client.trace_ids().0, ids)
        });
        let some = |s: &str| Some(s.to_owned());
        assert_eq!(resumed, (some("4bf92f3577b34da6a3ce929d0e0e4736"), [some("u1"), some("d1"), some("s1")]));
    }

    #[test]
    fn a_public_key_sends_no_otlp() {
        let client = Client::new(Options::new().key("tsl_pk_test").transport(|_| crate::HttpResponse::default()));
        assert!(client.live_for("logs").is_none() && client.live_for("traces").is_none());
        assert!(client.live_for("events").is_some());
    }

    #[test]
    fn a_later_config_restores_the_codes_own_values() {
        let client = Client::new(Options::new().key("tsl_sk_test").transport(|_| crate::HttpResponse::default()));
        let shared = client.shared().unwrap();
        let set = |config: Value| *shared.remote.write().unwrap() = Some(config);
        set(json!({ "services": { "logs": false }, "traces_sample_rate": 0.1 }));
        assert!(client.live_for("logs").is_none());
        assert_eq!(client.rate(Some(&shared), Some(0.5), "/traces_sample_rate"), 0.1);
        set(json!({ "traces_sample_rate": 0.9 }));
        assert!(client.live_for("logs").is_some());
        assert_eq!(client.rate(Some(&shared), Some(0.5), "/traces_sample_rate"), 0.5);
    }
}
