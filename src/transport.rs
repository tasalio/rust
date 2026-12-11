//! The background sender: four queues and the heartbeat pings, one thread, and the response
//! table of spec section 15.

use crate::options::{Diag, Level, Transport};
use crate::util;
use crate::{Map, Value};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, Weak};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

/// One HTTP request the SDK wants made.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct HttpRequest {
    pub method: &'static str,
    pub url: String,
    pub headers: Vec<(&'static str, String)>,
    pub body: Vec<u8>,
    /// One deadline for the whole request, body included.
    pub timeout: Duration,
}

/// The answer. `status` 0 means none came (network failure or timeout).
#[derive(Clone, Debug, Default)]
pub struct HttpResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl HttpResponse {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }
}

/// `tasalio-rust/<version>`, on every request this crate makes.
pub(crate) const USER_AGENT: &str = concat!("tasalio-rust/", env!("CARGO_PKG_VERSION"));

/// Set when reqwest answered an `https` URL with "scheme is not http": it was built without TLS.
static NO_TLS: AtomicBool = AtomicBool::new(false);
/// Set once an ingest host refuses gzip; everything after goes plain.
static PLAIN: AtomicBool = AtomicBool::new(false);

/// Sends with reqwest's blocking client (yours, when `make` is given), built on the sender
/// thread at the first request and again in a forked child.
#[cfg(feature = "reqwest")]
pub(crate) fn reqwest_transport(make: Option<crate::options::ReqwestClient>, diag: Arc<Diag>) -> Transport {
    use std::io::Read;
    let client = Mutex::new(None);
    let warm = AtomicBool::new(false);
    Arc::new(move |req: HttpRequest| {
        let client = util::per_process(&client, || {
            let built = match &make {
                Some(make) => make(),
                None => ::reqwest::blocking::Client::builder().redirect(::reqwest::redirect::Policy::none()).build(),
            };
            built
                .inspect_err(|e| {
                    diag.log(
                        Level::Error,
                        "reqwest_client",
                        &format!("could not build the reqwest client ({e}); nothing is sent"),
                    )
                })
                .ok()
        });
        let Some(client) = client else { return HttpResponse::default() };
        let started = Instant::now();
        let send = |body: Vec<u8>, timeout: Duration| {
            let mut builder = if req.method == "GET" { client.get(&req.url) } else { client.post(&req.url).body(body) };
            for (k, v) in &req.headers {
                builder = builder.header(*k, v);
            }
            builder.timeout(timeout).send()
        };
        // An answered request leaves a kept-alive connection behind. When the next request on it
        // ends before a response byte, it goes again once, on a new connection, in the same deadline.
        let mut again = warm.swap(false, Ordering::Relaxed).then(|| req.body.clone());
        let mut sent = send(req.body, req.timeout);
        if let (Err(e), Some(body)) = (&sent, again.take())
            && !e.is_timeout()
            && !e.is_connect()
            && let Some(left) = req.timeout.checked_sub(started.elapsed())
        {
            sent = send(body, left);
        }
        let resp = match sent {
            Ok(resp) => resp,
            Err(e) => {
                let mut source: Option<&dyn std::error::Error> = Some(&e);
                while let Some(err) = source {
                    if err.to_string().contains("scheme is not http") && req.url.starts_with("https:") {
                        NO_TLS.store(true, Ordering::Relaxed);
                    }
                    source = err.source();
                }
                return HttpResponse::default();
            }
        };
        // An app's own client may follow redirects; where it ended is not ingest's answer.
        let redirected = ::reqwest::Url::parse(&req.url).is_ok_and(|url| *resp.url() != url);
        let status = if redirected { 300 } else { resp.status().as_u16() };
        let headers = resp
            .headers()
            .iter()
            .filter_map(|(k, v)| Some((k.as_str().to_owned(), v.to_str().ok()?.to_owned())))
            .collect();
        let mut body = Vec::new();
        if resp.take(1 << 20).read_to_end(&mut body).is_err() {
            return HttpResponse::default();
        }
        warm.store(true, Ordering::Relaxed);
        HttpResponse { status, headers, body }
    })
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Kind {
    Event,
    Identify,
    Error,
    Log,
    Span,
}

impl Kind {
    pub(crate) fn category(self) -> &'static str {
        match self {
            Kind::Event => "event",
            Kind::Identify => "identify",
            Kind::Error => "error",
            Kind::Log => "log",
            Kind::Span => "span",
        }
    }

    fn endpoint(self) -> usize {
        match self {
            Kind::Event | Kind::Identify => BATCH,
            Kind::Error => ERRORS,
            Kind::Log => LOGS,
            Kind::Span => TRACES,
        }
    }
}

const BATCH: usize = 0;
const ERRORS: usize = 1;
const LOGS: usize = 2;
const TRACES: usize = 3;
const PATHS: [&str; 4] = ["/v1/batch", "/v1/errors", "/v1/logs", "/v1/traces"];
const CATEGORIES: [&[&str]; 4] = [&["event", "identify"], &["error"], &["log"], &["span"]];
const MAX_ITEMS: [usize; 4] = [1000, 50, 1000, 1000];
const MAX_BODY_BYTES: usize = 5_242_880;
/// The longest a `Retry-After` or `X-RateLimit-Categories` may hold; only a monthly cap holds longer.
const MAX_HOLD: u64 = 3600;
const MONTHLY_HOLD: u64 = 21_600;
/// How long to leave alone a host that answered with a page instead of ingest's JSON.
const NETWORK_HOLD: u64 = 300;
const MAX_PINGS: usize = 100;
const MAX_PING_ATTEMPTS: u32 = 3;
const MAX_ATTEMPTS: u32 = 10;
/// The most the first send waits for /v1/config; one that got no answer is asked again a minute later.
const CONFIG_WAIT: Duration = Duration::from_secs(2);
const CONFIG_RETRY: Duration = Duration::from_secs(60);

/// Work left for the sender thread: stack resolution and `before_send`. `None` drops the record.
pub(crate) type Later = Box<dyn FnOnce() -> Option<String> + Send>;

struct Entry {
    seq: u64,
    kind: Kind,
    json: String,
    attempts: u32,
    later: Option<Later>,
    /// The logger a log record came through, its OTLP scope.
    logger: Option<Box<str>>,
}

/// One heartbeat ping. They leave in the order they were made: a finish never passes its start.
struct Ping {
    seq: u64,
    /// The handle or token, to stop pinging one the server does not know.
    monitor: String,
    request: HttpRequest,
    attempts: u32,
}

/// A heartbeat from `start_heartbeat`: pinged when due, and once it was ever ticked, only when
/// ticked since the last ping.
struct Beat {
    monitor: String,
    request: HttpRequest,
    interval: Duration,
    due: Instant,
    ticked: Option<bool>,
}

/// A flush's answer, for a thread that waits and for a future that is polled.
#[derive(Default)]
pub(crate) struct Answer {
    done: Mutex<(Option<bool>, Option<Waker>)>,
    arrived: Condvar,
}

impl Answer {
    fn resolve(&self, value: bool) {
        let mut done = self.done.lock().unwrap_or_else(|e| e.into_inner());
        if done.0.is_none() {
            done.0 = Some(value);
            self.arrived.notify_all();
            if let Some(waker) = done.1.take() {
                waker.wake();
            }
        }
    }

    fn wait(&self, timeout: Duration) -> bool {
        let done = self.done.lock().unwrap_or_else(|e| e.into_inner());
        let (done, _) =
            self.arrived.wait_timeout_while(done, timeout, |d| d.0.is_none()).unwrap_or_else(|e| e.into_inner());
        done.0.unwrap_or(false)
    }
}

/// A flush that is awaited: `false` once `timeout` passes, without a thread blocked meanwhile.
pub(crate) struct Flushing(Arc<Answer>);

impl Flushing {
    fn new(answer: Arc<Answer>, timeout: Duration) -> Flushing {
        timer().schedule(Instant::now() + timeout, &answer);
        Flushing(answer)
    }

    pub(crate) fn answered(value: bool) -> Flushing {
        let answer = Arc::new(Answer::default());
        answer.resolve(value);
        Flushing(answer)
    }
}

impl Future for Flushing {
    type Output = bool;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<bool> {
        let mut done = self.0.done.lock().unwrap_or_else(|e| e.into_inner());
        match done.0 {
            Some(value) => Poll::Ready(value),
            None => {
                done.1 = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }
}

/// One thread for the whole process answers the awaited flushes that ran out of time. It starts
/// with the first of them and sleeps while there is none.
struct Timer {
    due: Mutex<Vec<(Instant, Weak<Answer>)>>,
    wake: Condvar,
}

fn timer() -> Arc<Timer> {
    static TIMER: Mutex<Option<(u32, Arc<Timer>)>> = Mutex::new(None);
    let made = util::per_process(&TIMER, || {
        let timer = Arc::new(Timer { due: Mutex::default(), wake: Condvar::new() });
        let worker = timer.clone();
        let spawned = std::thread::Builder::new().name("tasalio-timer".into()).spawn(move || {
            crate::scope::mark_sdk_thread();
            worker.run()
        });
        spawned.ok().map(|_| timer)
    });
    made.unwrap_or_else(|| Arc::new(Timer { due: Mutex::default(), wake: Condvar::new() }))
}

impl Timer {
    fn schedule(&self, at: Instant, answer: &Arc<Answer>) {
        self.due.lock().unwrap_or_else(|e| e.into_inner()).push((at, Arc::downgrade(answer)));
        self.wake.notify_one();
    }

    fn run(&self) {
        let mut due = self.due.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            let now = Instant::now();
            due.retain(|(at, answer)| match answer.upgrade() {
                Some(answer) if *at <= now => {
                    answer.resolve(false);
                    false
                }
                Some(_) => true,
                None => false,
            });
            due = match due.iter().map(|(at, _)| *at).min() {
                Some(next) => {
                    let left = next.saturating_duration_since(now);
                    self.wake.wait_timeout(due, left).unwrap_or_else(|e| e.into_inner()).0
                }
                None => self.wake.wait(due).unwrap_or_else(|e| e.into_inner()),
            };
        }
    }
}

struct Flush {
    lower: u64,
    upto: u64,
    /// Pings made before the flush, which it waits for.
    pings: u64,
    failed: bool,
    /// The sender has gone over the queues since the flush was asked for.
    passed: bool,
    answer: Arc<Answer>,
}

struct Hold {
    until: Instant,
    strikes: u32,
    /// Set by the local schedule alone: a flush the app asks for tries again at once.
    local: bool,
}

/// What sending cost, for `client_report.overhead`.
#[derive(Default)]
struct Overhead {
    queue_high_water: usize,
    requests: u64,
    bytes_raw: u64,
    bytes_sent: u64,
}

#[derive(Default)]
struct State {
    queues: [VecDeque<Entry>; 4],
    /// Bytes queued, as serialised.
    bytes: usize,
    pings: VecDeque<Ping>,
    ping_seq: u64,
    /// When the ping at the front is tried again.
    ping_retry: Option<Instant>,
    /// Handles and tokens the server answered 404 for.
    gone: HashSet<String>,
    refused_config: HashSet<String>,
    beats: Vec<Beat>,
    next_seq: u64,
    /// The lowest seq of the chunk being sent, which is out of its queue meanwhile.
    sending: Option<u64>,
    reports: BTreeMap<(&'static str, &'static str), u64>,
    overhead: Overhead,
    flushes: Vec<Flush>,
    holds: HashMap<&'static str, Hold>,
    /// When the first hold ends, so what it kept goes then rather than at the next interval.
    retry_at: Option<Instant>,
    /// When a config fetch that got no answer is tried again.
    config_at: Option<Instant>,
    /// Passes the sender has made, which a test's `advance` waits on.
    passes: u64,
    /// Records in one request per endpoint, halved after a timeout or a reset.
    batch: [Option<usize>; 4],
    /// Quick retries an OTLP endpoint has spent on its chunk; a flush waits for them.
    quick: [u32; 4],
    /// Added to the clock, by the tests.
    skew: Duration,
    stopped: bool,
    closing: bool,
    exited: bool,
}

impl State {
    fn now(&self) -> Instant {
        Instant::now() + self.skew
    }

    fn held(&self, endpoint: usize) -> bool {
        let now = self.now();
        CATEGORIES[endpoint].iter().any(|c| self.holds.get(c).is_some_and(|hold| hold.until > now))
    }

    /// Holds the categories; an active longer hold is kept. `seconds` is the server's wait. A
    /// retry has a `floor`, in seconds, under the local schedule, and never waits less than it.
    fn hold(&mut self, categories: &[&'static str], seconds: u64, floor: Option<u64>) {
        let now = self.now();
        for category in categories {
            let (until, strikes) = self.holds.get(category).map_or((now, 0), |hold| (hold.until, hold.strikes));
            let server = Duration::from_secs(seconds.min(MONTHLY_HOLD));
            let local = schedule(strikes + 1).max(Duration::from_secs(floor.unwrap_or(0)));
            let wait = match floor {
                Some(_) => server.max(local),
                None if seconds > 0 => server,
                None => local,
            };
            let hold =
                Hold { until: until.max(now + wait), strikes: strikes + 1, local: floor.is_some() && seconds == 0 };
            self.retry_at = Some(self.retry_at.map_or(hold.until, |at| at.min(hold.until)));
            self.holds.insert(category, hold);
        }
    }

    /// Records that left without being stored: counted, and every flush that answers for them fails.
    fn discard(&mut self, entries: impl IntoIterator<Item = Entry>, reason: &'static str) {
        for entry in entries {
            self.record(reason, entry.kind.category(), 1);
            for flush in self.flushes.iter_mut().filter(|f| (f.lower..f.upto).contains(&entry.seq)) {
                flush.failed = true;
            }
        }
    }

    fn pop(&mut self, endpoint: usize) -> Option<Entry> {
        let entry = self.queues[endpoint].pop_front()?;
        self.bytes -= entry.json.len();
        Some(entry)
    }

    fn requeue(&mut self, endpoint: usize, chunk: Vec<Entry>) {
        for entry in chunk.into_iter().rev() {
            self.bytes += entry.json.len();
            self.queues[endpoint].push_front(entry);
        }
    }

    /// Drops the oldest of `endpoint`, counted as an overflow. False when it is empty.
    fn evict(&mut self, endpoint: usize) -> bool {
        let Some(old) = self.pop(endpoint) else { return false };
        self.discard([old], "queue_overflow");
        true
    }

    /// Makes room for `size` more bytes of `kind`: the oldest span goes first, then the oldest
    /// log, then the oldest event, an error only when nothing else is left. A log or a span never
    /// pushes out anything else. False when there is no room to make.
    fn make_room(&mut self, kind: Kind, size: usize, max_bytes: usize) -> bool {
        let telemetry = kind.endpoint() >= LOGS;
        while self.bytes + size > max_bytes {
            let freed = self.evict(TRACES)
                || self.evict(LOGS)
                || (!telemetry && (self.evict(BATCH) || (kind == Kind::Error && self.evict(ERRORS))));
            if !freed {
                return false;
            }
        }
        true
    }

    fn record(&mut self, reason: &'static str, category: &'static str, quantity: u64) {
        if quantity > 0 {
            *self.reports.entry((reason, category)).or_default() += quantity;
        }
    }

    /// Queues the pings of the heartbeats that are due.
    fn beat(&mut self) {
        let now = self.now();
        let mut due = Vec::new();
        for beat in self.beats.iter_mut().filter(|b| b.due <= now) {
            if beat.ticked != Some(false) {
                due.push((beat.monitor.clone(), beat.request.clone()));
            }
            beat.ticked = beat.ticked.map(|_| false);
            beat.due = now + beat.interval;
        }
        for (monitor, request) in due {
            self.ping(monitor, request);
        }
    }

    /// False when 100 pings already wait: the newest is dropped, since dropping the oldest would
    /// send finishes whose start was lost.
    fn ping(&mut self, monitor: String, request: HttpRequest) -> bool {
        if self.pings.len() >= MAX_PINGS {
            return false;
        }
        self.ping_seq += 1;
        self.pings.push_back(Ping { seq: self.ping_seq, monitor, request, attempts: 0 });
        true
    }
}

/// 3 s, 6 s, 12 s … capped at 30 minutes, each ±50%.
fn schedule(strikes: u32) -> Duration {
    let raw = (3000u64 << strikes.saturating_sub(1).min(20)).min(1_800_000) as f64;
    Duration::from_millis((raw * (0.5 + util::random_f64())).max(1500.0) as u64)
}

#[derive(Clone)]
pub(crate) struct Sender {
    pub(crate) host: String,
    pub(crate) key: String,
    pub(crate) transport: Transport,
    pub(crate) timeout: Duration,
    pub(crate) flush_at: usize,
    pub(crate) interval: Duration,
    pub(crate) max_queue: usize,
    pub(crate) max_queue_bytes: usize,
    pub(crate) max_batch: usize,
    /// Request-level `context` for /v1/batch and /v1/errors, as JSON.
    pub(crate) context: String,
    /// The OTLP resource; the sender adds its own `process.pid`.
    pub(crate) resource: Map<String, Value>,
    pub(crate) diag: Arc<Diag>,
}

pub(crate) struct Shared {
    state: Mutex<State>,
    wake: Condvar,
    pub(crate) cfg: Sender,
    resource: String,
    pub(crate) remote: std::sync::RwLock<Option<Value>>,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Starts the sender thread. Remote config is fetched first on it, so `init` never waits;
    /// a forked child passes the parent's instead.
    pub(crate) fn start(cfg: Sender, remote: Option<Option<Value>>) -> Arc<Shared> {
        let fetch_config = remote.is_none();
        let remote = std::sync::RwLock::new(remote.flatten());
        let mut resource = cfg.resource.clone();
        resource.insert("process.pid".into(), crate::json!(std::process::id()));
        let resource = crate::json!({ "attributes": crate::trace::attributes(&resource) }).to_string();
        let shared = Arc::new(Shared { state: Mutex::default(), wake: Condvar::new(), cfg, resource, remote });
        let worker = Arc::clone(&shared);
        let spawned = std::thread::Builder::new().name("tasalio-sender".into()).spawn(move || {
            crate::scope::mark_sdk_thread();
            if fetch_config {
                worker.fetch_config();
            }
            worker.run();
        });
        if spawned.is_err() {
            shared.cfg.diag.log(Level::Error, "thread", "could not start the sender thread; nothing will be sent");
            shared.lock().stopped = true;
        }
        shared
    }

    pub(crate) fn is_stopped(&self) -> bool {
        let st = self.lock();
        st.stopped || st.closing
    }

    /// Queues one serialised record. False when the sender has stopped or is closing, or the
    /// record found no room.
    pub(crate) fn push(&self, kind: Kind, json: String) -> bool {
        self.enqueue(kind, json, None, None)
    }

    /// Queues a log record that came through `logger`.
    pub(crate) fn push_log(&self, json: String, logger: Option<&str>) -> bool {
        self.enqueue(Kind::Log, json, None, logger.map(Box::from))
    }

    /// Queues a record the sender thread finishes before sending it.
    pub(crate) fn push_later(&self, kind: Kind, later: Later) -> bool {
        self.enqueue(kind, String::new(), Some(later), None)
    }

    fn enqueue(&self, kind: Kind, json: String, later: Option<Later>, logger: Option<Box<str>>) -> bool {
        let mut st = self.lock();
        if st.stopped || st.closing {
            return false;
        }
        let endpoint = kind.endpoint();
        let seq = st.next_seq;
        st.next_seq += 1;
        // Logs and spans share one cap, events, identifies and errors another: neither pushes the other out.
        // An event or identify never pushes out an error.
        let (first, second) = if endpoint >= LOGS { (TRACES, LOGS) } else { (BATCH, ERRORS) };
        while st.queues[first].len() + st.queues[second].len() >= self.cfg.max_queue {
            if !(st.evict(first) || (kind == Kind::Error && st.evict(second))) {
                st.record("queue_overflow", kind.category(), 1);
                return false;
            }
        }
        if !st.make_room(kind, json.len(), self.cfg.max_queue_bytes) {
            st.record("queue_overflow", kind.category(), 1);
            return false;
        }
        st.bytes += json.len();
        st.queues[endpoint].push_back(Entry { seq, kind, json, attempts: 0, later, logger });
        let queued = st.queues.iter().map(VecDeque::len).sum();
        st.overhead.queue_high_water = st.overhead.queue_high_water.max(queued);
        if st.queues[endpoint].len() >= self.cfg.flush_at {
            self.wake.notify_one();
        }
        true
    }

    /// Queues a heartbeat ping for `monitor`, a handle or a token.
    pub(crate) fn ping(&self, monitor: &str, request: HttpRequest) {
        let mut st = self.lock();
        if st.closing || st.stopped || st.gone.contains(monitor) {
            return;
        }
        if !st.ping(monitor.to_owned(), request) {
            drop(st);
            return self.cfg.diag.log(
                Level::Warn,
                "heartbeat_full",
                &format!("a heartbeat ping was dropped: {MAX_PINGS} are already waiting to be sent"),
            );
        }
        self.wake.notify_one();
    }

    /// Starts pinging `monitor` every `interval`, the first time at once. False when it already is.
    pub(crate) fn start_beat(&self, monitor: &str, request: HttpRequest, interval: Duration) -> bool {
        let mut st = self.lock();
        if st.closing || st.stopped || st.beats.iter().any(|b| b.monitor == monitor) {
            return false;
        }
        let due = st.now();
        st.beats.push(Beat { monitor: monitor.to_owned(), request, interval, due, ticked: None });
        st.beat();
        self.wake.notify_one();
        true
    }

    pub(crate) fn tick_beat(&self, monitor: &str) {
        if let Some(beat) = self.lock().beats.iter_mut().find(|b| b.monitor == monitor) {
            beat.ticked = Some(true);
        }
    }

    pub(crate) fn stop_beat(&self, monitor: &str) {
        self.lock().beats.retain(|b| b.monitor != monitor);
    }

    /// Moves the sender's clock forward, for the tests: holds, retries and heartbeats run on it.
    pub(crate) fn advance(&self, by: Duration) {
        let mut st = self.lock();
        let target = st.skew + by;
        while let Some(due) = st.beats.iter().map(|b| b.due).min().filter(|due| *due <= Instant::now() + target) {
            st.skew = st.skew.max(due.saturating_duration_since(Instant::now()));
            st.beat();
        }
        st.skew = target;
        self.wake.notify_all();
        let (pass, now) = (st.passes, st.now());
        let deadline = Instant::now() + Duration::from_secs(3);
        while st.retry_at.is_some_and(|at| at <= now) && st.passes == pass && Instant::now() < deadline {
            st = self.wake.wait_timeout(st, Duration::from_millis(10)).unwrap_or_else(|e| e.into_inner()).0;
        }
    }

    pub(crate) fn record(&self, reason: &'static str, category: &'static str, quantity: u64) {
        self.lock().record(reason, category, quantity);
    }

    /// Asks for what is queued now to be sent. `Err` is the answer when the sender has exited.
    fn ask(&self, close: bool) -> Result<Arc<Answer>, bool> {
        let mut st = self.lock();
        if st.exited {
            return Err(!st.stopped && st.queues.iter().all(VecDeque::is_empty));
        }
        // What only the local schedule holds is tried again at once; a wait the server set stays.
        let now = st.now();
        st.holds.values_mut().filter(|hold| hold.local).for_each(|hold| hold.until = now);
        let upto = st.next_seq;
        let lower = st.queues.iter().filter_map(|q| q.front().map(|e| e.seq)).chain(st.sending).min().unwrap_or(upto);
        let answer = Arc::new(Answer::default());
        let pings = st.ping_seq + 1;
        st.flushes.push(Flush { lower, upto, pings, failed: false, passed: false, answer: answer.clone() });
        st.closing |= close;
        self.wake.notify_one();
        Ok(answer)
    }

    /// True when every record queued at the call was accepted within `timeout`.
    pub(crate) fn flush(&self, timeout: Duration, close: bool) -> bool {
        match self.ask(close) {
            Ok(answer) => answer.wait(timeout),
            Err(outcome) => outcome,
        }
    }

    /// [`flush`](Self::flush) for async code: nothing waits on a thread.
    pub(crate) fn flush_async(&self, timeout: Duration) -> Flushing {
        match self.ask(false) {
            Ok(answer) => Flushing::new(answer, timeout),
            Err(outcome) => Flushing::answered(outcome),
        }
    }

    fn run(&self) {
        let mut tick = self.lock().now();
        loop {
            let (closing, bound, retry, config) = {
                let mut st = self.lock();
                loop {
                    let now = st.now();
                    let full = st.queues.iter().any(|q| q.len() >= self.cfg.flush_at);
                    let ping = (!st.pings.is_empty()).then(|| st.ping_retry.unwrap_or(now));
                    let beat = st.beats.iter().map(|b| b.due).min();
                    let next = [ping, beat, st.retry_at, st.config_at, Some(tick + self.cfg.interval)]
                        .into_iter()
                        .flatten()
                        .min();
                    let left = next.map_or(Duration::ZERO, |at| at.saturating_duration_since(now));
                    if st.flushes.iter().any(|f| !f.passed) || st.closing || full || left.is_zero() {
                        break;
                    }
                    st = self.wake.wait_timeout(st, left).unwrap_or_else(|e| e.into_inner()).0;
                }
                st.beat();
                st.flushes.iter_mut().for_each(|f| f.passed = true);
                let now = st.now();
                let retry = st.retry_at.take_if(|at| *at <= now).is_some();
                let config = st.config_at.take_if(|at| *at <= now).is_some();
                (st.closing, st.next_seq, retry, config)
            };
            self.cfg.diag.write_later();
            self.finish_later();
            self.send_pings(closing);
            let (now, asked) = {
                let st = self.lock();
                (st.now(), !st.flushes.is_empty())
            };
            let mut sent_batch = false;
            if now >= tick + self.cfg.interval || asked || closing || retry || self.full() {
                tick = now;
                for endpoint in [ERRORS, BATCH, LOGS, TRACES] {
                    sent_batch |= self.drain(endpoint, bound) && endpoint <= ERRORS;
                }
                if !sent_batch {
                    self.send_report();
                }
            }
            let mut st = self.lock();
            st.passes += 1;
            self.wake.notify_all();
            // What was queued while this pass was sending goes out before the sender exits.
            if st.closing && !closing {
                continue;
            }
            let waiting = st.pings.front().map_or(u64::MAX, |p| p.seq);
            let quick = st.quick.iter().any(|q| *q > 0);
            let (ready, later): (Vec<Flush>, Vec<Flush>) = std::mem::take(&mut st.flushes)
                .into_iter()
                .partition(|f| f.passed && (closing || (waiting >= f.pings && !quick)));
            st.flushes = later;
            for flush in ready {
                let pending = st.queues.iter().flatten().any(|e| (flush.lower..flush.upto).contains(&e.seq));
                flush.answer.resolve(!flush.failed && !pending && !st.stopped && waiting >= flush.pings);
            }
            if st.closing {
                for endpoint in 0..4 {
                    let left = std::mem::take(&mut st.queues[endpoint]);
                    st.discard(left, "send_error");
                }
                st.bytes = 0;
                st.beats.clear();
                st.pings.clear();
                for flush in std::mem::take(&mut st.flushes) {
                    flush.answer.resolve(!flush.failed && !st.stopped);
                }
                st.exited = true;
                return;
            }
            drop(st);
            if config {
                self.fetch_config();
            }
        }
    }

    fn full(&self) -> bool {
        self.lock().queues.iter().any(|q| q.len() >= self.cfg.flush_at)
    }

    /// Runs the work queued with [`push_later`](Self::push_later), outside the lock.
    fn finish_later(&self) {
        let jobs: Vec<(u64, Later)> =
            self.lock().queues[ERRORS].iter_mut().filter_map(|e| Some((e.seq, e.later.take()?))).collect();
        for (seq, job) in jobs {
            let json = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job)).ok().flatten();
            let mut st = self.lock();
            let room =
                json.as_ref().is_some_and(|json| st.make_room(Kind::Error, json.len(), self.cfg.max_queue_bytes));
            let Some(at) = st.queues[ERRORS].iter().position(|e| e.seq == seq) else { continue };
            match json {
                Some(json) if room => {
                    st.bytes += json.len();
                    st.queues[ERRORS][at].json = json;
                }
                Some(_) => {
                    let dropped = st.queues[ERRORS].remove(at);
                    st.discard(dropped, "queue_overflow");
                }
                None => {
                    st.queues[ERRORS].remove(at);
                }
            }
        }
    }

    /// Sends what is queued for one endpoint below `bound`. True when a request was made.
    fn drain(&self, endpoint: usize, bound: u64) -> bool {
        let mut split = usize::MAX;
        let mut sent = false;
        loop {
            let chunk: Vec<Entry> = {
                let mut st = self.lock();
                if st.stopped || st.held(endpoint) {
                    break;
                }
                let limit = st.batch[endpoint].unwrap_or(self.cfg.max_batch).min(MAX_ITEMS[endpoint]).min(split).max(1);
                let (mut chunk, mut bytes) = (Vec::new(), 0);
                while let Some(e) = st.queues[endpoint].front() {
                    let size = e.json.len() + 1;
                    if e.seq >= bound || e.later.is_some() || chunk.len() == limit {
                        break;
                    }
                    if !chunk.is_empty() && bytes + size > MAX_BODY_BYTES {
                        break;
                    }
                    bytes += size;
                    chunk.extend(st.pop(endpoint));
                }
                st.sending = chunk.first().map(|e| e.seq);
                chunk
            };
            if chunk.is_empty() {
                break;
            }
            sent = true;
            let outcome = self.send_chunk(endpoint, chunk);
            self.lock().sending = None;
            match outcome {
                Outcome::Done => split = usize::MAX,
                Outcome::Split(n) => split = n,
                Outcome::Stop => break,
            }
        }
        sent
    }

    fn send_report(&self) {
        let st = self.lock();
        if st.reports.is_empty() || st.stopped || st.held(BATCH) {
            return;
        }
        drop(st);
        let (body, taken) = self.body(BATCH, &[]);
        if (200..300).contains(&self.post(BATCH, body).status) {
            self.commit(&taken);
        }
    }

    fn commit(&self, taken: &[((&'static str, &'static str), u64)]) {
        let mut st = self.lock();
        for (key, quantity) in taken {
            if let Some(count) = st.reports.get_mut(key) {
                *count = count.saturating_sub(*quantity);
                if *count == 0 {
                    st.reports.remove(key);
                }
            }
        }
    }

    #[allow(clippy::type_complexity)]
    fn body(&self, endpoint: usize, chunk: &[Entry]) -> (String, Vec<((&'static str, &'static str), u64)>) {
        let size = chunk.iter().map(|c| c.json.len() + 1).sum::<usize>() + self.cfg.context.len() + 256;
        let mut body = String::with_capacity(size);
        let join = |body: &mut String, kinds: &[Kind]| {
            let mut first = true;
            for entry in chunk.iter().filter(|c| kinds.contains(&c.kind)) {
                if !std::mem::take(&mut first) {
                    body.push(',');
                }
                body.push_str(&entry.json);
            }
        };
        let resource = &self.resource;
        let own = format!(r#"{{"name":"tasalio-rust","version":"{}"}}"#, crate::VERSION);
        match endpoint {
            LOGS => {
                body.push_str(&format!(r#"{{"resourceLogs":[{{"resource":{resource},"scopeLogs":["#));
                for (i, group) in chunk.chunk_by(|a, b| a.logger == b.logger).enumerate() {
                    let scope = match &group[0].logger {
                        Some(logger) => format!(r#"{{"name":{}}}"#, Value::String(logger.to_string())),
                        None => own.clone(),
                    };
                    body.push_str(&format!(r#"{}{{"scope":{scope},"logRecords":["#, if i > 0 { "," } else { "" }));
                    for (j, entry) in group.iter().enumerate() {
                        if j > 0 {
                            body.push(',');
                        }
                        body.push_str(&entry.json);
                    }
                    body.push_str("]}");
                }
                body.push_str("]}]}");
                return (body, Vec::new());
            }
            TRACES => {
                body.push_str(&format!(
                    r#"{{"resourceSpans":[{{"resource":{resource},"scopeSpans":[{{"scope":{own},"spans":["#
                ));
                join(&mut body, &[Kind::Span]);
                body.push_str("]}]}]}");
                return (body, Vec::new());
            }
            _ => {}
        }
        if endpoint == ERRORS {
            body.push_str(r#"{"errors":["#);
            join(&mut body, &[Kind::Error]);
            body.push(']');
        } else {
            body.push_str(r#"{"batch":["#);
            join(&mut body, &[Kind::Event]);
            body.push(']');
            if chunk.iter().any(|c| c.kind == Kind::Identify) {
                body.push_str(r#","identify":["#);
                join(&mut body, &[Kind::Identify]);
                body.push(']');
            }
        }
        body.push_str(&format!(r#","sent_at":"{}","context":{}"#, util::iso8601(util::now_ms()), self.cfg.context));
        let st = self.lock();
        let taken: Vec<_> = st.reports.iter().map(|(k, v)| (*k, *v)).collect();
        if !taken.is_empty() {
            let discarded: Vec<Value> = taken
                .iter()
                .map(|((reason, category), quantity)| {
                    crate::json!({"reason": reason, "category": category, "quantity": quantity})
                })
                .collect();
            let cost = &st.overhead;
            let overhead = crate::json!({
                "queue_high_water": cost.queue_high_water,
                "requests": cost.requests,
                "bytes_raw": cost.bytes_raw,
                "bytes_sent": cost.bytes_sent,
            });
            body.push_str(&format!(
                r#","client_report":{{"discarded":{},"overhead":{overhead}}}"#,
                Value::Array(discarded)
            ));
        }
        body.push('}');
        (body, taken)
    }

    /// One deadline covers the request from here: compressing it counts.
    fn post(&self, endpoint: usize, body: String) -> HttpResponse {
        let started = Instant::now();
        let mut headers = vec![
            ("Content-Type", "application/json".to_owned()),
            ("Authorization", format!("Bearer {}", self.cfg.key)),
        ];
        let raw = body.len() as u64;
        let body = if body.len() > 1024 && !PLAIN.load(Ordering::Relaxed) {
            headers.push(("Content-Encoding", "gzip".to_owned()));
            let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            let _ = std::io::Write::write_all(&mut gz, body.as_bytes());
            gz.finish().unwrap_or_default()
        } else {
            body.into_bytes()
        };
        {
            let mut st = self.lock();
            st.overhead.requests += 1;
            st.overhead.bytes_raw += raw;
            st.overhead.bytes_sent += body.len() as u64;
        }
        self.call(HttpRequest {
            method: "POST",
            url: format!("{}{}", self.cfg.host, PATHS[endpoint]),
            headers,
            body,
            timeout: self.cfg.timeout.saturating_sub(started.elapsed()),
        })
    }

    fn call(&self, mut request: HttpRequest) -> HttpResponse {
        request.headers.push(("User-Agent", USER_AGENT.to_owned()));
        let transport = &self.cfg.transport;
        let response =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| crate::scope::callback(|| transport(request))));
        let response = response.unwrap_or_else(|_| {
            self.cfg.diag.log(Level::Warn, "transport", "the transport panicked; treated as no answer");
            HttpResponse::default()
        });
        self.cfg.diag.debug(&format!("ingest answered {}", response.status));
        if response.status == 0 && NO_TLS.load(Ordering::Relaxed) {
            self.stop(
                true,
                "reqwest was built without TLS, so the https ingest cannot be reached: turn on one of reqwest's TLS features (`default-tls`, `rustls` or `native-tls`), or use the hyper feature with a TLS connector; nothing will be sent",
            );
        }
        response
    }

    /// Stops sending for good, after a refused key, a redirect or a missing TLS backend.
    fn stop(&self, discard: bool, message: &str) {
        let mut st = self.lock();
        if st.stopped {
            return;
        }
        st.stopped = true;
        st.beats.clear();
        st.pings.clear();
        if discard {
            for endpoint in 0..4 {
                let all = std::mem::take(&mut st.queues[endpoint]);
                st.discard(all, "send_error");
            }
            st.bytes = 0;
        }
        drop(st);
        self.cfg.diag.log(Level::Error, "shutdown", message);
    }

    fn send_chunk(&self, endpoint: usize, mut chunk: Vec<Entry>) -> Outcome {
        let (body, taken) = self.body(endpoint, &chunk);
        let diag = &self.cfg.diag;
        loop {
            let response = self.post(endpoint, body.clone());
            if response.status == 400
                && body.len() > 1024
                && String::from_utf8_lossy(&response.body).to_ascii_lowercase().contains("gzip")
                && !PLAIN.swap(true, Ordering::Relaxed)
            {
                diag.log(Level::Warn, "gzip", "the ingest host refused gzip; sending plain from now on");
                continue;
            }
            let decision = decide(endpoint, &response);
            let status = response.status;
            let mut st = self.lock();
            match decision {
                Decision::Accept(json) => {
                    for category in CATEGORIES[endpoint] {
                        st.holds.remove(category);
                    }
                    st.batch[endpoint] = None;
                    st.quick[endpoint] = 0;
                    let refused = rejected(endpoint, &chunk, &json);
                    st.discard(chunk.into_iter().filter(|e| refused.contains(&e.seq)), "invalid");
                    drop(st);
                    self.commit(&taken);
                    for line in diagnostics(&json) {
                        diag.log(Level::Warn, "server_diagnostics", &line);
                    }
                    return Outcome::Done;
                }
                Decision::Shutdown(code) => {
                    let redirect = code == "redirect";
                    if redirect {
                        st.requeue(endpoint, chunk);
                    } else {
                        st.discard(chunk, "send_error");
                    }
                    drop(st);
                    let message = if redirect {
                        format!(
                            "the ingest host answered with a redirect ({status}); it was not followed, and nothing more will be sent. Point host at the ingest address itself"
                        )
                    } else {
                        format!("the key was refused ({status} {code}); nothing more will be sent")
                    };
                    self.stop(!redirect, &message);
                    return Outcome::Stop;
                }
                Decision::Split if chunk.len() == 1 => {
                    st.discard(chunk, "invalid");
                    drop(st);
                    diag.log(Level::Warn, "too_large", "dropped one record the server refused as too large");
                    return Outcome::Done;
                }
                Decision::Split => {
                    let half = (chunk.len() / 2).max(1);
                    st.requeue(endpoint, chunk);
                    return Outcome::Split(half);
                }
                Decision::Hold { wait, categories, billing } => {
                    st.hold(&categories, wait, None);
                    st.requeue(endpoint, chunk);
                    drop(st);
                    if billing {
                        diag.log(
                            Level::Error,
                            "billing",
                            "the monthly cap was reached; sending pauses, checking again at most every six hours",
                        );
                    } else if status == 403 {
                        diag.log(
                            Level::Warn,
                            "otlp_refused",
                            &format!("{} was refused (403); logs and spans wait an hour", PATHS[endpoint]),
                        );
                    } else {
                        diag.debug(&format!("rate limited on {}; holding {}", PATHS[endpoint], categories.join(", ")));
                    }
                    return Outcome::Stop;
                }
                Decision::NotIngest => {
                    st.hold(CATEGORIES[endpoint], NETWORK_HOLD, None);
                    st.requeue(endpoint, chunk);
                    drop(st);
                    diag.log(
                        Level::Warn,
                        "not_ingest",
                        &format!(
                            "{} was answered by something that is not ingest ({status}), a captive portal or a proxy; what is queued is kept and tried again in five minutes",
                            PATHS[endpoint]
                        ),
                    );
                    return Outcome::Stop;
                }
                Decision::Retry { wait: 0, .. } if endpoint >= LOGS && st.quick[endpoint] < 2 && !st.closing => {
                    st.quick[endpoint] += 1;
                    let until = st.now() + Duration::from_millis(200 << st.quick[endpoint]);
                    for category in CATEGORIES[endpoint] {
                        st.holds.insert(category, Hold { until, strikes: 0, local: false });
                    }
                    st.retry_at = Some(st.retry_at.map_or(until, |at| at.min(until)));
                    st.requeue(endpoint, chunk);
                    return Outcome::Stop;
                }
                Decision::Retry { wait, floor } => {
                    st.quick[endpoint] = 0;
                    let mut attempts = 0;
                    if status == 0 {
                        // A timeout or a reset: half as much has a better chance on a slow link. An
                        // outage spends no attempts; the queue's caps bound what waits it out.
                        st.batch[endpoint] = Some((chunk.len() / 2).max(1));
                    } else {
                        for entry in &mut chunk {
                            entry.attempts += 1;
                            attempts = attempts.max(entry.attempts);
                        }
                    }
                    if attempts >= MAX_ATTEMPTS {
                        let n = chunk.len();
                        st.discard(chunk, "send_error");
                        drop(st);
                        diag.log(
                            Level::Warn,
                            "gave_up",
                            &format!("{n} record(s) dropped after {attempts} failed attempts ({status})"),
                        );
                        return Outcome::Done;
                    }
                    st.hold(CATEGORIES[endpoint], wait, Some(floor));
                    st.requeue(endpoint, chunk);
                    return Outcome::Stop;
                }
                Decision::Refuse(code) => {
                    let n = chunk.len();
                    st.discard(chunk, "invalid");
                    drop(st);
                    diag.log(
                        Level::Warn,
                        "refused",
                        &format!(
                            "the server refused a {} request ({status} {code}); {n} record(s) dropped",
                            PATHS[endpoint]
                        ),
                    );
                    return Outcome::Done;
                }
            }
        }
    }

    /// Sends the waiting pings in order. One that fails for the network or the server's own
    /// fault is tried three times, a second and then two apart, before the next one goes.
    fn send_pings(&self, closing: bool) {
        loop {
            let ping = {
                let mut st = self.lock();
                if st.ping_retry.is_some_and(|at| at > st.now()) && !closing {
                    return;
                }
                st.ping_retry = None;
                let Some(ping) = st.pings.pop_front() else { return };
                ping
            };
            let response = self.call(ping.request.clone());
            let status = response.status;
            let json = Value::parse(&response.body).unwrap_or_default();
            let code = json["error"].as_str().unwrap_or("");
            let monitor = ping.monitor.clone();
            let mut st = self.lock();
            let retry = html(&response) || matches!(status, 0 | 408 | 500..=599);
            let line = match status {
                _ if retry && ping.attempts + 1 < MAX_PING_ATTEMPTS && !closing => {
                    st.ping_retry = Some(st.now() + Duration::from_secs(u64::from(ping.attempts) + 1));
                    st.pings.push_front(Ping { attempts: ping.attempts + 1, ..ping });
                    return;
                }
                _ if retry => Some((
                    Level::Warn,
                    format!(
                        "a check-in of {monitor} was dropped after {} failed attempts ({status})",
                        ping.attempts + 1
                    ),
                )),
                200..=299 => {
                    let refused = json["config_refused"].as_str().filter(|_| st.refused_config.insert(monitor.clone()));
                    drop(st);
                    if let Some(why) = refused {
                        self.cfg.diag.log(
                            Level::Warn,
                            "heartbeat_config",
                            &format!(
                                "the monitor config of heartbeat {monitor} was refused ({why}); the check-in counted"
                            ),
                        );
                    }
                    continue;
                }
                404 => {
                    st.pings.retain(|p| p.monitor != monitor);
                    st.beats.retain(|b| b.monitor != monitor);
                    st.gone.insert(monitor.clone()).then(|| {
                        (
                            Level::Error,
                            format!("no heartbeat {monitor} in this project ({code}); this process does not ping it again. Pass a monitor config to create it"),
                        )
                    })
                }
                _ => {
                    let level = if matches!(status, 400 | 403) { Level::Error } else { Level::Warn };
                    let message = json["message"].as_str().unwrap_or("");
                    Some((level, format!("a check-in of {monitor} was refused ({status} {code} {message})")))
                }
            };
            let seq = ping.seq;
            st.flushes.iter_mut().filter(|f| seq < f.pings).for_each(|f| f.failed = true);
            drop(st);
            if let Some((level, line)) = line {
                self.cfg.diag.log(level, if status == 404 { "heartbeat_gone" } else { "heartbeat" }, &line);
            }
        }
    }

    fn fetch_config(&self) {
        let response = self.call(HttpRequest {
            method: "GET",
            url: format!("{}/v1/config", self.cfg.host),
            headers: vec![("Authorization", format!("Bearer {}", self.cfg.key))],
            body: Vec::new(),
            timeout: self.cfg.timeout.min(CONFIG_WAIT),
        });
        match Value::parse(&response.body) {
            Some(config) if response.status == 200 && config.is_object() => {
                *self.remote.write().unwrap_or_else(|e| e.into_inner()) = Some(config);
            }
            _ => self.cfg.diag.debug(&format!("remote config unavailable ({}); local options apply", response.status)),
        }
        if response.status == 0 {
            let mut st = self.lock();
            let at = st.now() + CONFIG_RETRY;
            st.config_at = Some(at);
        }
    }
}

enum Outcome {
    Done,
    /// Send at most this many at once.
    Split(usize),
    Stop,
}

#[derive(Debug, PartialEq)]
enum Decision {
    /// Any 2xx, with its body.
    Accept(Value),
    /// A permanent refusal: dropped, counted `invalid`.
    Refuse(String),
    Split,
    /// A 3xx (`redirect`) or a refused key: stop sending.
    Shutdown(String),
    Hold {
        wait: u64,
        categories: Vec<&'static str>,
        billing: bool,
    },
    /// Keep and retry: `wait` is what a header set (0: none), `floor` the least the local
    /// schedule waits, which an explicit flush lifts.
    Retry {
        wait: u64,
        floor: u64,
    },
    /// A page from a captive portal or a proxy: keep the queue, spend none of the retry budget,
    /// and try again in five minutes.
    NotIngest,
}

/// Ingest never answers HTML, whatever the status says.
fn html(response: &HttpResponse) -> bool {
    response.header("content-type").is_some_and(|t| t.to_ascii_lowercase().contains("text/html"))
}

/// What a response means (`fixtures/responses.json`; OTLP follows OTLP/HTTP, spec 15.3).
fn decide(endpoint: usize, response: &HttpResponse) -> Decision {
    // A backend's 3xx is a misconfiguration whatever its body, an HTML page included.
    if (300..400).contains(&response.status) {
        return Decision::Shutdown("redirect".into());
    }
    if response.status != 0 && html(response) {
        return Decision::NotIngest;
    }
    let json = Value::parse(&response.body).unwrap_or_default();
    let enveloped = json["error"].is_string();
    let code = json["error"].as_str().or(json["message"].as_str()).unwrap_or("").to_owned();
    let otlp = endpoint >= LOGS;
    let retry_after = retry_after(response).min(MAX_HOLD);
    match response.status {
        200..=299 => Decision::Accept(json),
        // Only ingest's own refusal stops sending: a proxy's 403 says nothing about the key.
        401 | 403 if !otlp && !enveloped => Decision::NotIngest,
        401 => Decision::Shutdown(code),
        403 if !otlp => Decision::Shutdown(code),
        // A cap, a full disk or a key without the otlp scope: none ends sooner than an hour.
        403 => Decision::Hold { wait: MAX_HOLD, categories: CATEGORIES[LOGS..].concat(), billing: false },
        413 => Decision::Split,
        429 if !otlp => {
            let billing = matches!(
                code.as_str(),
                "monthly_cap_exceeded"
                    | "monthly_error_cap_exceeded"
                    | "project_monthly_cap_exceeded"
                    | "project_monthly_error_cap_exceeded"
            );
            let (named_wait, named) = rate_limit_categories(response.header("x-ratelimit-categories"));
            let wait = if named_wait > 0 { named_wait } else { self::retry_after(response) };
            let wait = match (billing, wait) {
                (true, 0) => MONTHLY_HOLD,
                (true, wait) => wait.min(MONTHLY_HOLD),
                (false, wait) => wait.min(MAX_HOLD),
            };
            let narrowed: Vec<&'static str> =
                CATEGORIES[endpoint].iter().copied().filter(|c| named.iter().any(|n| n == c)).collect();
            let categories = if narrowed.is_empty() { CATEGORIES[endpoint].to_vec() } else { narrowed };
            Decision::Hold { wait, categories, billing }
        }
        // A proxy gave up on the upload: a retry a second later over the same link fails the same way.
        408 | 503 if !otlp => Decision::Retry { wait: retry_after, floor: if retry_after == 0 { 10 } else { 0 } },
        0 | 429 | 502..=504 => Decision::Retry { wait: retry_after, floor: 0 },
        500..=599 if !otlp => Decision::Retry { wait: retry_after, floor: 0 },
        _ => Decision::Refuse(code),
    }
}

/// Records a 2xx refused one by one: `errors[].index` counts positions in `batch` (identify
/// entries are reported apart) or in `errors`. OTLP reports only a count, charged to the chunk's tail.
fn rejected(endpoint: usize, chunk: &[Entry], body: &Value) -> Vec<u64> {
    if endpoint >= LOGS {
        let partial = &body["partialSuccess"];
        let n = partial["rejectedLogRecords"]
            .as_u64()
            .or(partial["rejectedSpans"].as_u64())
            .or_else(|| partial["rejectedLogRecords"].as_str().or(partial["rejectedSpans"].as_str())?.parse().ok())
            .unwrap_or(0) as usize;
        return chunk.iter().rev().take(n).map(|c| c.seq).collect();
    }
    let positional: Vec<u64> = chunk.iter().filter(|c| c.kind != Kind::Identify).map(|c| c.seq).collect();
    body["errors"]
        .as_array()
        .map(|list| list.iter().filter_map(|e| positional.get(e["index"].as_u64()? as usize).copied()).collect())
        .unwrap_or_default()
}

fn diagnostics(body: &Value) -> Vec<String> {
    let mut lines = Vec::new();
    for key in ["errors", "traits_dropped", "identify_ignored"] {
        if body[key].as_array().is_some_and(|a| !a.is_empty()) {
            lines.push(format!("ingest reported {key}: {}", body[key]));
        }
    }
    if body["suppressed"].as_u64().is_some_and(|n| n > 0) {
        lines.push(format!("ingest suppressed {} error(s) by the project's filters", body["suppressed"]));
    }
    if let Some(message) = body["partialSuccess"]["errorMessage"].as_str().filter(|m| !m.is_empty()) {
        lines.push(format!("ingest refused some records: {message}"));
    }
    lines
}

fn retry_after(response: &HttpResponse) -> u64 {
    let Some(raw) = response.header("retry-after").map(str::trim) else { return 0 };
    raw.parse::<u64>()
        .ok()
        .or_else(|| Some(util::parse_http_date(raw)?.saturating_sub(util::now_ms() / 1000)))
        .unwrap_or(0)
}

/// `X-RateLimit-Categories: <seconds>:<cat>;<cat>`; a missing seconds part is 0.
fn rate_limit_categories(header: Option<&str>) -> (u64, Vec<String>) {
    let Some((seconds, categories)) = header.and_then(|h| h.split_once(':')) else { return (0, Vec::new()) };
    let categories = categories.split(';').map(|c| c.trim().to_owned()).filter(|c| !c.is_empty()).collect();
    (seconds.trim().parse().unwrap_or(0), categories)
}

/// A request body as text, gunzipped when it came compressed.
#[cfg(test)]
pub(crate) fn body_text(bytes: &[u8]) -> String {
    let mut out = String::new();
    if std::io::Read::read_to_string(&mut flate2::read::GzDecoder::new(bytes), &mut out).is_ok() {
        return out;
    }
    String::from_utf8_lossy(bytes).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_shorter_hold_keeps_the_longer_one() {
        let mut state = State::default();
        state.hold(&["event"], 600, None);
        let until = state.holds["event"].until;
        state.hold(&["event"], 1, None);
        assert_eq!(state.holds["event"].until, until);
        assert!(state.held(BATCH));
    }

    fn http_date(secs: u64) -> String {
        let iso = util::iso8601(secs * 1000);
        let month = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
            [iso[5..7].parse::<usize>().unwrap() - 1];
        format!("Mon, {} {month} {} {} GMT", &iso[8..10], &iso[..4], &iso[11..19])
    }

    #[test]
    fn schedule_grows_and_caps() {
        assert!(schedule(1) <= Duration::from_millis(4500));
        assert!(schedule(30) <= Duration::from_secs(2700));
    }

    #[test]
    fn responses_fixture() {
        let fixture: Value = include_str!("../spec/fixtures/responses.json").parse().unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let endpoint =
                PATHS.iter().position(|p| case["endpoint"].as_str().unwrap_or("/v1/batch") == *p).unwrap_or(BATCH);
            let headers = case["headers"]
                .as_object()
                .into_iter()
                .flatten()
                .map(|(k, v)| {
                    let v = v.as_str().unwrap();
                    let v =
                        if v.starts_with("<<now+90s") { http_date(util::now_ms() / 1000 + 90) } else { v.to_owned() };
                    (k.clone(), v)
                })
                .collect();
            // A fault row is played against the real transports in tests/runtime.rs; what they
            // hand the sender for every one of them is no answer.
            let fault = case["fault"].is_string();
            let response = HttpResponse {
                status: if fault { 0 } else { case["status"].as_u64().unwrap() as u16 },
                headers,
                body: match &case["body"] {
                    Value::String(page) => page.clone().into_bytes(),
                    body => body.to_string().into_bytes(),
                },
            };
            let decision = decide(endpoint, &response);
            let name = &case["name"];
            let wait = |w: u64| match case["wait"].as_str() {
                Some("escalating") => w == 0,
                Some(_) => false,
                None if name == "Retry-After as an HTTP-date" => (80..=90).contains(&w),
                None if fault => w == 0,
                None => case["wait"].as_u64() == Some(w),
            };
            let ok = match (case["action"].as_str().unwrap(), &decision) {
                ("drop" | "degrade", Decision::Accept(_) | Decision::Refuse(_)) => true,
                ("split", Decision::Split) | ("shutdown", Decision::Shutdown(_)) => true,
                ("retry", Decision::NotIngest) => case["wait"] == "network",
                ("retry", Decision::Retry { wait: w, floor }) => {
                    wait(*w.max(floor)) && (*w > 0) == case["headers"]["Retry-After"].is_string()
                }
                ("hold", Decision::Hold { wait: w, categories, billing }) => {
                    wait(*w)
                        && crate::json!(categories) == case["categories"]
                        && *billing == case["billing"].as_bool().unwrap_or(false)
                }
                _ => false,
            };
            assert!(ok, "{name}: {decision:?}");
        }
    }

    /// Answers one request with a 202 and returns the request as text.
    #[cfg(any(feature = "reqwest", feature = "hyper"))]
    fn serve_once() -> (String, std::thread::JoinHandle<String>) {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/v1/batch", listener.local_addr().unwrap());
        let handle = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut got = Vec::new();
            let mut buf = [0; 4096];
            while !String::from_utf8_lossy(&got).contains("\r\n\r\n{}") {
                let n = stream.read(&mut buf).unwrap();
                got.extend_from_slice(&buf[..n]);
            }
            stream.write_all(b"HTTP/1.1 202 Accepted\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}").unwrap();
            String::from_utf8(got).unwrap()
        });
        (url, handle)
    }

    #[cfg(any(feature = "reqwest", feature = "hyper"))]
    fn request(url: String) -> HttpRequest {
        let headers = vec![("Content-Type", "application/json".to_owned()), ("User-Agent", USER_AGENT.to_owned())];
        HttpRequest { method: "POST", url, headers, body: b"{}".to_vec(), timeout: Duration::from_secs(5) }
    }

    #[cfg(feature = "reqwest")]
    #[test]
    fn reqwest_sends() {
        let (url, server) = serve_once();
        let response = reqwest_transport(None, Arc::new(Diag::new(None, false)))(request(url));
        assert_eq!((response.status, response.body), (202, b"{}".to_vec()));
        assert!(server.join().unwrap().to_lowercase().contains("user-agent: tasalio-rust/"));
    }

    #[cfg(feature = "reqwest")]
    #[test]
    fn an_apps_client_that_follows_a_redirect_reports_it() {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/v1/batch", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            for (end, answer) in [
                ("\r\n\r\n{}", "302 Found\r\nlocation: /elsewhere\r\ncontent-length: 0"),
                ("\r\n\r\n", "202 Accepted\r\ncontent-length: 2"),
            ] {
                let (mut stream, _) = listener.accept().unwrap();
                let (mut got, mut buf) = (Vec::new(), [0; 4096]);
                while !String::from_utf8_lossy(&got).contains(end) {
                    let n = stream.read(&mut buf).unwrap();
                    got.extend_from_slice(&buf[..n]);
                }
                write!(stream, "HTTP/1.1 {answer}\r\nconnection: close\r\n\r\n{{}}").unwrap();
            }
        });
        let make: crate::options::ReqwestClient = Arc::new(|| ::reqwest::blocking::Client::builder().build());
        let response = reqwest_transport(Some(make), Arc::new(Diag::new(None, false)))(request(url));
        server.join().unwrap();
        assert!(matches!(decide(BATCH, &response), Decision::Shutdown(code) if code == "redirect"));
    }

    #[cfg(feature = "hyper")]
    #[test]
    fn hyper_sends() {
        let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
        let transport = runtime.block_on(async {
            let connector = hyper_util::client::legacy::connect::HttpConnector::new();
            crate::hyper::transport(
                hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new()).build(connector),
            )
        });
        let (url, server) = serve_once();
        let response = transport(request(url));
        assert_eq!((response.status, response.body), (202, b"{}".to_vec()));
        assert!(server.join().unwrap().to_lowercase().contains("user-agent: tasalio-rust/"));
    }

    #[test]
    fn project_caps_hold_like_the_monthly_cap_and_an_otlp_403_holds_logs_and_spans_an_hour() {
        let refused = |status, code: &str| HttpResponse {
            status,
            headers: Vec::new(),
            body: crate::json!({ "error": code }).to_string().into_bytes(),
        };
        for code in ["project_monthly_cap_exceeded", "project_monthly_error_cap_exceeded"] {
            let decision = decide(BATCH, &refused(429, code));
            assert!(matches!(decision, Decision::Hold { wait: MONTHLY_HOLD, billing: true, .. }), "{code}");
        }
        let held = Decision::Hold { wait: MAX_HOLD, categories: vec!["log", "span"], billing: false };
        assert_eq!(decide(TRACES, &refused(403, "otlp_scope_required")), held);
    }

    #[test]
    fn categories_header() {
        assert_eq!(rate_limit_categories(Some("12:event;identify")), (12, vec!["event".into(), "identify".into()]));
        assert_eq!(rate_limit_categories(Some(":event")).0, 0);
    }
}
