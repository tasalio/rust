use crate::error;
use crate::options::{Config, Diag, Level, Options, SamplingContext};
use crate::scope::{self, Entry, Scope, ScopeFuture, Trace};
use crate::trace::{self, SpanData};
use crate::transport::{HttpRequest, Kind, Sender, Shared};
use crate::util::{self, valid_id};
use crate::{Map, ToJson, Value, json};
use std::backtrace::Backtrace;
use std::collections::{BTreeMap, VecDeque};
use std::fmt::Display;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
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

pub(crate) struct Inner {
    pub(crate) config: Config,
    pub(crate) diag: Arc<Diag>,
    /// The sender and the process it was started in; a forked child starts its own.
    sender: Option<Mutex<(u32, Arc<Shared>)>>,
    pub(crate) root: Arc<Mutex<Scope>>,
    otlp: bool,
    seen: Mutex<VecDeque<(String, Instant)>>,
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

/// Runs a `before*` hook. A hook that panics or returns something that is not a record drops only that record.
fn hook(diag: &Diag, hook: &Option<crate::options::Hook>, record: Value) -> Option<Value> {
    let Some(hook) = hook else { return Some(record) };
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| hook(record))) {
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
                    context: context.to_string(),
                    resource: json!({ "attributes": trace::attributes(&resource) }).to_string(),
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
        Client {
            inner: Arc::new(Inner {
                config,
                diag,
                sender: shared,
                root: Arc::new(Mutex::new(root)),
                otlp,
                seen: Mutex::default(),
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

    /// The sender of this process: after a fork the child starts a new one with an empty queue,
    /// and the parent keeps its own.
    pub(crate) fn shared(&self) -> Option<Arc<Shared>> {
        let mut slot = lock(self.inner.sender.as_ref()?);
        let pid = std::process::id();
        if slot.0 != pid {
            let remote = slot.1.remote.read().unwrap_or_else(|e| e.into_inner()).clone();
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
    fn live(&self) -> Option<Arc<Shared>> {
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
        self.inner.diag.log(Level::Warn, "closed", "the client is closed or stopped; a record was dropped");
        false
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
        let error = Captured::new(error::exceptions(err), Stack::Here, "manual");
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
        let shape = format!("{kind}|{value}|{}|{user:?}|{device:?}", error.at);
        {
            let mut seen = lock(&self.inner.seen);
            let now = Instant::now();
            seen.retain(|(_, at)| now.duration_since(*at) < Duration::from_secs(5));
            if seen.iter().any(|(s, _)| *s == shape) {
                drop(seen);
                diag.debug("dropped a repeat of the same error within 5 seconds");
                shared.record("deduplicated", "error", 1);
                return None;
            }
            seen.push_back((shape, now));
            if seen.len() > 20 {
                seen.pop_front();
            }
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
        let tags: Map<String, Value> = tags
            .into_iter()
            .take(32)
            .map(|(k, v)| {
                let v =
                    if util::redacted(&k, &opts.redacted_keys) { "[Filtered]".into() } else { util::truncate(&v, 200) };
                (util::truncate(&k, 32), json!(v))
            })
            .collect();
        let context = util::properties(Value::Object(context), &opts.redacted_keys);
        let (trace_id, span_id) = self.trace_ids();
        let event_id = util::uuid();
        let handled = call.handled.unwrap_or(error.mechanism == "manual" || error.mechanism == "logger");
        let mut item = json!({
            "event_id": event_id,
            "timestamp": util::iso8601(util::now_ms()),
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
            item.map(|i| i.to_string())
        };
        let queued = if scope::in_panic_hook() || opts.before_send.is_none() {
            shared.push_later(Kind::Error, Box::new(finish))
        } else {
            let json = finish()?;
            shared.push(Kind::Error, json)
        };
        if !queued {
            diag.log(Level::Warn, "closed", "the client is closed or stopped; a record was dropped");
        }
        queued.then_some(event_id)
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
        let properties = util::properties(properties.into_json(), &opts.redacted_keys);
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
        let mut item = json!({ "name": name, "event_id": util::uuid(), "timestamp": util::iso8601(util::now_ms()), "payload": payload });
        for (key, value) in [("user_id", &user), ("device_id", &device), ("session_id", &session)] {
            if let Some(value) = value {
                item[key] = json!(value);
            }
        }
        let Some(item) = hook(&self.inner.diag, &opts.before_track, item).filter(|i| i["name"].is_string()) else {
            shared.record("before_send", "event", 1);
            return;
        };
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
        for (key, value) in set.iter_mut().chain(set_once.iter_mut()) {
            if util::redacted(key, &self.opts().redacted_keys) {
                *value = json!("[Filtered]");
            }
        }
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
        let value = util::bounded(&value.into_json(), util::MAX_DEPTH, util::MAX_STRING_BYTES, util::MAX_PROPERTIES);
        lock(&self.scope()).context.insert(name.to_owned(), value.unwrap_or(Value::Null));
    }

    /// Properties added to every event from this scope. Never added to errors.
    pub fn register(&self, properties: impl ToJson) {
        let props = util::properties(properties.into_json(), &self.opts().redacted_keys);
        lock(&self.scope()).registered.extend(props);
    }

    pub fn unregister(&self, key: &str) {
        lock(&self.scope()).registered.remove(key);
    }

    /// Records a step for the next error: `{"category", "message", "level", "data"}`.
    pub fn add_breadcrumb(&self, crumb: impl ToJson) {
        let Some(Value::Object(mut crumb)) = util::bounded(&crumb.into_json(), 3, 1024, 50) else { return };
        crumb.entry("timestamp".into()).or_insert_with(|| json!(util::iso8601(util::now_ms())));
        let mut crumb = Value::Object(crumb);
        util::scrub(&mut crumb, &self.opts().redacted_keys);
        let Some(crumb) = hook(&self.inner.diag, &self.opts().before_breadcrumb, crumb) else { return };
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
        let (mut traceparent, mut baggage, mut cookie) = (None, None, None);
        for (name, value) in headers {
            match name.to_ascii_lowercase().as_str() {
                "traceparent" => traceparent = Some(value),
                "baggage" => baggage = Some(value),
                "cookie" => cookie = Some(value),
                _ => {}
            }
        }
        let (b_device, b_session) = baggage.map(trace::parse_baggage).unwrap_or_default();
        let (c_device, c_session) = cookie.map(trace::parse_cookies).unwrap_or_default();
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
        let mut record = span.to_otlp(util::now_nanos());
        if let Some(attributes) = record["attributes"].as_array_mut() {
            let own: Vec<Value> = attributes.iter().map(|a| a["key"].clone()).collect();
            attributes.extend(self.identity_attributes().into_iter().filter(|a| !own.contains(&a["key"])));
        }
        if let Some(record) = hook(&self.inner.diag, &self.opts().before_send_span, record) {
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
        let redacted = &self.opts().redacted_keys;
        self.begin_span(name.to_owned(), trace::INTERNAL, || util::span_attributes(attributes.into_json(), redacted))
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
        let (method, host) = (method.to_uppercase(), trace::host_of(url).to_owned());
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
            let (device, session) = self.read(|s| (s.device_id.clone(), s.session_id.clone()));
            let baggage: Vec<String> = [("tasalio.device_id", device), ("tasalio.session_id", session)]
                .into_iter()
                .filter_map(|(k, v)| Some(format!("{k}={}", util::percent_encode(&v?))))
                .collect();
            if !baggage.is_empty() {
                headers.push(("baggage", baggage.join(",")));
            }
        }
        Outgoing { headers, guard: SpanGuard { client: self.clone(), span: Some(span) } }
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
            let kept = request_headers(headers, self.opts().send_default_pii, &self.opts().redacted_keys);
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
            RequestUnit { ctx: self.span_ctx(&span), client: self.clone(), span: Some(span), status: None }
        })
    }

    // ---- logs ----

    /// A log record with the current trace and identity.
    pub fn log(&self, level: Level, message: &str, attributes: impl ToJson) {
        let attributes = util::properties(attributes.into_json(), &self.opts().redacted_keys);
        let (trace_id, span_id) = self.trace_ids();
        self.log_record(level, message, attributes, trace_id, span_id);
    }

    pub(crate) fn log_record(
        &self,
        level: Level,
        message: &str,
        attributes: Map<String, Value>,
        trace_id: Option<String>,
        span_id: Option<String>,
    ) {
        let Some(shared) = self.live_for("logs") else { return };
        let now = util::now_nanos().to_string();
        let mut list = trace::attributes(&attributes);
        if let Some(list) = list.as_array_mut() {
            list.extend(self.identity_attributes());
        }
        let mut record = json!({
            "timeUnixNano": now,
            "observedTimeUnixNano": now,
            "severityNumber": level.severity(),
            "severityText": level.as_str(),
            "body": { "stringValue": util::truncate(message, 32 * 1024) },
            "attributes": list,
        });
        if let Some(trace_id) = trace_id {
            record["traceId"] = json!(trace_id);
        }
        if let Some(span_id) = span_id {
            record["spanId"] = json!(span_id);
        }
        if let Some(record) = hook(&self.inner.diag, &self.opts().before_send_log, record) {
            self.push(&shared, Kind::Log, record);
        }
    }

    // ---- heartbeats ----

    /// Reports a heartbeat. `run_id` pairs a start with its finish. Never blocks the job.
    pub fn check_in(&self, token: &str, status: CheckIn, run_id: Option<&str>) {
        self.ping(token, status, run_id, String::new());
    }

    fn ping(&self, token: &str, status: CheckIn, run_id: Option<&str>, body: String) {
        let Some(shared) = self.live() else { return };
        if token.is_empty() || !token.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b)) {
            return self.inner.diag.log(
                Level::Warn,
                "heartbeat_token",
                "check_in: the token is empty or not URL-safe; nothing sent",
            );
        }
        let signal = match status {
            CheckIn::Ok => String::new(),
            CheckIn::Start => "/start".into(),
            CheckIn::Fail => "/fail".into(),
            CheckIn::Exit(code) => format!("/{code}"),
        };
        let query = run_id.map(|r| format!("?rid={}", util::percent_encode(r))).unwrap_or_default();
        shared.ping(HttpRequest {
            method: "POST",
            url: format!("{}/v1/check-ins/{token}{signal}{query}", self.inner.config.host),
            headers: vec![("Content-Type", "text/plain".into())],
            body: util::truncate(&body, 10_000).into_bytes(),
            timeout: Duration::from_millis(self.opts().request_timeout_ms),
        });
    }

    /// Sends `start`, runs `job`, then `ok`, or `fail` with the error's message. Returns what
    /// `job` returns; a panic is reported as a failure and passes through.
    pub fn with_heartbeat<T, E: Display>(&self, token: &str, job: impl FnOnce() -> Result<T, E>) -> Result<T, E> {
        let mut beat = Beat::start(self, token);
        let result = job();
        beat.finish(result.as_ref().err().map(|e| e.to_string()));
        result
    }

    /// The async form of [`with_heartbeat`](Self::with_heartbeat), for scheduled tasks.
    pub async fn heartbeat<T, E: Display>(&self, token: &str, job: impl Future<Output = Result<T, E>>) -> Result<T, E> {
        let mut beat = Beat::start(self, token);
        let result = job.await;
        beat.finish(result.as_ref().err().map(|e| e.to_string()));
        result
    }

    // ---- lifecycle ----

    /// Sends what is queued and waits up to `timeout` (default `shutdown_timeout_ms`). True when
    /// every record queued at the call was accepted.
    pub fn flush(&self, timeout: Option<Duration>) -> bool {
        match self.live() {
            Some(shared) => {
                shared.flush(timeout.unwrap_or(Duration::from_millis(self.opts().shutdown_timeout_ms)), false)
            }
            None => self.shared().is_none_or(|s| !s.is_stopped()),
        }
    }

    /// A close under way counts: it holds the lock through the final flush.
    pub(crate) fn is_closed(&self) -> bool {
        !matches!(self.inner.closed.try_lock().as_deref(), Ok(None))
    }

    /// Final flush, then stops for good. Every call returns the first call's outcome.
    pub fn close(&self, timeout: Option<Duration>) -> bool {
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
}

impl<'a> Captured<'a> {
    pub(crate) fn new(exceptions: Vec<Value>, stack: Stack<'a>, mechanism: &'static str) -> Self {
        Captured { exceptions, stack, at: String::new(), level: "error", mechanism, synthetic: false }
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

struct Beat {
    client: Client,
    token: String,
    run: String,
    done: bool,
}

impl Beat {
    fn start(client: &Client, token: &str) -> Beat {
        let run = util::uuid();
        client.check_in(token, CheckIn::Start, Some(&run));
        Beat { client: client.clone(), token: token.to_owned(), run, done: false }
    }

    fn finish(&mut self, failure: Option<String>) {
        self.done = true;
        match failure {
            None => self.client.check_in(&self.token, CheckIn::Ok, Some(&self.run)),
            Some(message) => self.client.ping(&self.token, CheckIn::Fail, Some(&self.run), message),
        }
    }
}

impl Drop for Beat {
    fn drop(&mut self) {
        if !self.done {
            let why =
                if std::thread::panicking() { "the job panicked" } else { "the job was cancelled before it finished" };
            self.client.ping(&self.token, CheckIn::Fail, Some(&self.run), why.into());
        }
    }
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

/// The request headers SPEC section 19 lets out: seven safe ones, or with `send_default_pii`
/// every one, sensitive names filtered.
fn request_headers(headers: &[(String, String)], pii: bool, redacted: &[String]) -> Map<String, Value> {
    let headers = headers.iter().map(|(k, v)| (k, k.to_lowercase(), v));
    let sent = headers.filter(|(_, name, _)| pii || SAFE_HEADERS.contains(&name.as_str())).take(50);
    sent.map(|(key, name, value)| {
        let value = match name.as_str() {
            "referer" => trace::reduce_url(value),
            name if SENSITIVE_HEADER_TERMS.iter().any(|t| name.contains(t)) || util::redacted(key, redacted) => {
                "[Filtered]".into()
            }
            _ => value.clone(),
        };
        (util::truncate(key, 128), json!(util::truncate(&value, 1024)))
    })
    .collect()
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
        assert!(client.flush(Some(Duration::from_secs(5))));
        let seen = lock(&seen);
        for path in ["/v1/config", "/v1/batch", "/v1/errors", "/v1/logs", "/v1/traces", "/v1/check-ins/nightly"] {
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
            let redacted: Vec<String> = case["redactedKeys"]
                .as_array()
                .map(|a| a.iter().map(|k| k.as_str().unwrap().to_owned()).collect())
                .unwrap_or_default();
            let sent = request_headers(&headers, case["sendDefaultPii"] == json!(true), &redacted);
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
        assert!(client.flush(Some(Duration::from_secs(5))));
        let seen = lock(&seen);
        for path in ["/v1/config", "/v1/batch", "/v1/logs", "/v1/check-ins/nightly/start"] {
            assert!(seen.iter().any(|(url, _)| url.contains(path)), "{path}");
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
}
