//! The background sender: four queues, one thread, and the response table of spec section 15.

use crate::Value;
use crate::options::{Diag, Level, Transport};
use crate::util;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{SyncSender, sync_channel};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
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
        let mut builder = if req.method == "GET" { client.get(&req.url) } else { client.post(&req.url).body(req.body) };
        for (k, v) in &req.headers {
            builder = builder.header(*k, v);
        }
        let resp = match builder.timeout(req.timeout).send() {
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
        let status = resp.status().as_u16();
        let headers = resp
            .headers()
            .iter()
            .filter_map(|(k, v)| Some((k.as_str().to_owned(), v.to_str().ok()?.to_owned())))
            .collect();
        let mut body = Vec::new();
        if resp.take(1 << 20).read_to_end(&mut body).is_err() {
            return HttpResponse::default();
        }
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
const MONTHLY_HOLD: u64 = 21_600;
const MAX_PINGS: usize = 100;
const MAX_ATTEMPTS: u32 = 10;
const MAX_NETWORK_ATTEMPTS: u32 = 3;

/// Work left for the sender thread: stack resolution and `before_send`. `None` drops the record.
pub(crate) type Later = Box<dyn FnOnce() -> Option<String> + Send>;

struct Entry {
    seq: u64,
    kind: Kind,
    json: String,
    attempts: u32,
    later: Option<Later>,
}

struct Flush {
    lower: u64,
    upto: u64,
    failed: bool,
    reply: SyncSender<bool>,
}

#[derive(Default)]
struct State {
    queues: [VecDeque<Entry>; 4],
    pings: VecDeque<HttpRequest>,
    next_seq: u64,
    /// The lowest seq of the chunk being sent, which is out of its queue meanwhile.
    sending: Option<u64>,
    reports: BTreeMap<(&'static str, &'static str), u64>,
    flushes: Vec<Flush>,
    holds: HashMap<&'static str, (Instant, u32)>,
    stopped: bool,
    closing: bool,
    exited: bool,
}

impl State {
    fn held(&self, endpoint: usize) -> bool {
        let now = Instant::now();
        CATEGORIES[endpoint].iter().any(|c| self.holds.get(c).is_some_and(|(until, _)| *until > now))
    }

    /// Holds the categories; an active longer hold is kept.
    fn hold(&mut self, categories: &[&'static str], seconds: u64, floor: bool) {
        for category in categories {
            let (until, strikes) = self.holds.get(category).copied().unwrap_or((Instant::now(), 0));
            let server = Duration::from_secs(seconds.min(MONTHLY_HOLD));
            let local = schedule(strikes + 1);
            let wait = if floor {
                server.max(local)
            } else if seconds > 0 {
                server
            } else {
                local
            };
            self.holds.insert(category, (until.max(Instant::now() + wait), strikes + 1));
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

    fn requeue(&mut self, endpoint: usize, chunk: Vec<Entry>) {
        for entry in chunk.into_iter().rev() {
            self.queues[endpoint].push_front(entry);
        }
    }

    fn record(&mut self, reason: &'static str, category: &'static str, quantity: u64) {
        if quantity > 0 {
            *self.reports.entry((reason, category)).or_default() += quantity;
        }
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
    /// Request-level `context` for /v1/batch and /v1/errors, as JSON.
    pub(crate) context: String,
    /// The OTLP resource, as JSON.
    pub(crate) resource: String,
    pub(crate) diag: Arc<Diag>,
}

pub(crate) struct Shared {
    state: Mutex<State>,
    wake: Condvar,
    pub(crate) cfg: Sender,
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
        let shared = Arc::new(Shared { state: Mutex::default(), wake: Condvar::new(), cfg, remote });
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

    /// Queues one serialised record. False when the sender has stopped or is closing.
    pub(crate) fn push(&self, kind: Kind, json: String) -> bool {
        self.enqueue(kind, json, None)
    }

    /// Queues a record the sender thread finishes before sending it.
    pub(crate) fn push_later(&self, kind: Kind, later: Later) -> bool {
        self.enqueue(kind, String::new(), Some(later))
    }

    fn enqueue(&self, kind: Kind, json: String, later: Option<Later>) -> bool {
        let mut st = self.lock();
        if st.stopped || st.closing {
            return false;
        }
        let endpoint = kind.endpoint();
        let seq = st.next_seq;
        st.next_seq += 1;
        st.queues[endpoint].push_back(Entry { seq, kind, json, attempts: 0, later });
        while st.queues[endpoint].len() > self.cfg.max_queue {
            let Some(old) = st.queues[endpoint].pop_front() else { break };
            st.discard([old], "queue_overflow");
        }
        if st.queues[endpoint].len() >= self.cfg.flush_at {
            self.wake.notify_one();
        }
        true
    }

    pub(crate) fn ping(&self, request: HttpRequest) {
        let mut st = self.lock();
        if st.closing {
            return;
        }
        // The newest is dropped: dropping the oldest would send finishes whose start was lost.
        if st.pings.len() >= MAX_PINGS {
            drop(st);
            return self.cfg.diag.log(
                Level::Warn,
                "heartbeat_full",
                &format!("a heartbeat ping was dropped: {MAX_PINGS} are already waiting to be sent"),
            );
        }
        st.pings.push_back(request);
        self.wake.notify_one();
    }

    pub(crate) fn record(&self, reason: &'static str, category: &'static str, quantity: u64) {
        self.lock().record(reason, category, quantity);
    }

    /// True when every record queued at the call was accepted within `timeout`.
    pub(crate) fn flush(&self, timeout: Duration, close: bool) -> bool {
        let (tx, rx) = sync_channel(1);
        {
            let mut st = self.lock();
            if st.exited {
                return !st.stopped && st.queues.iter().all(VecDeque::is_empty);
            }
            let upto = st.next_seq;
            let lower =
                st.queues.iter().filter_map(|q| q.front().map(|e| e.seq)).chain(st.sending).min().unwrap_or(upto);
            st.flushes.push(Flush { lower, upto, failed: false, reply: tx });
            st.closing |= close;
            self.wake.notify_one();
        }
        rx.recv_timeout(timeout).unwrap_or(false)
    }

    fn run(&self) {
        let mut tick = Instant::now();
        loop {
            let (flushes, pings, closing, bound) = {
                let mut st = self.lock();
                loop {
                    let full = st.queues.iter().any(|q| q.len() >= self.cfg.flush_at);
                    if !st.flushes.is_empty() || st.closing || !st.pings.is_empty() || full {
                        break;
                    }
                    let left = self.cfg.interval.saturating_sub(tick.elapsed());
                    if left.is_zero() {
                        break;
                    }
                    st = self.wake.wait_timeout(st, left).unwrap_or_else(|e| e.into_inner()).0;
                }
                (st.flushes.len(), std::mem::take(&mut st.pings), st.closing, st.next_seq)
            };
            self.cfg.diag.write_later();
            self.finish_later();
            for ping in pings {
                self.send_ping(ping);
            }
            if tick.elapsed() >= self.cfg.interval || flushes > 0 || closing {
                tick = Instant::now();
            }
            let mut sent_batch = false;
            for endpoint in [ERRORS, BATCH, LOGS, TRACES] {
                sent_batch |= self.drain(endpoint, bound) && endpoint <= ERRORS;
            }
            if !sent_batch {
                self.send_report();
            }
            let mut st = self.lock();
            // A heartbeat queued while this pass was sending goes out before a flush answers or the sender exits.
            if !st.pings.is_empty() {
                continue;
            }
            let flushes: Vec<Flush> = st.flushes.drain(..flushes).collect();
            for flush in flushes {
                let pending = st.queues.iter().flatten().any(|e| (flush.lower..flush.upto).contains(&e.seq));
                let _ = flush.reply.try_send(!flush.failed && !pending && !st.stopped);
            }
            if st.closing {
                for endpoint in 0..4 {
                    let left = std::mem::take(&mut st.queues[endpoint]);
                    st.discard(left, "send_error");
                }
                for flush in std::mem::take(&mut st.flushes) {
                    let _ = flush.reply.try_send(!flush.failed && !st.stopped);
                }
                st.exited = true;
                return;
            }
        }
    }

    /// Runs the work queued with [`push_later`](Self::push_later), outside the lock.
    fn finish_later(&self) {
        let jobs: Vec<(u64, Later)> =
            self.lock().queues[ERRORS].iter_mut().filter_map(|e| Some((e.seq, e.later.take()?))).collect();
        for (seq, job) in jobs {
            let json = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job)).ok().flatten();
            let mut st = self.lock();
            let queue = &mut st.queues[ERRORS];
            match json {
                Some(json) => queue.iter_mut().filter(|e| e.seq == seq).for_each(|e| e.json = json.clone()),
                None => queue.retain(|e| e.seq != seq),
            }
        }
    }

    /// Sends what is queued for one endpoint below `bound`. True when a request was made.
    fn drain(&self, endpoint: usize, bound: u64) -> bool {
        let mut limit = MAX_ITEMS[endpoint];
        let mut sent = false;
        loop {
            let chunk: Vec<Entry> = {
                let mut st = self.lock();
                if st.stopped || st.held(endpoint) {
                    break;
                }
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
                    chunk.extend(st.queues[endpoint].pop_front());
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
                Outcome::Done => limit = MAX_ITEMS[endpoint],
                Outcome::Split(n) => limit = n,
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
        let join = |kinds: &[Kind]| {
            chunk.iter().filter(|c| kinds.contains(&c.kind)).map(|c| c.json.as_str()).collect::<Vec<_>>().join(",")
        };
        let resource = &self.cfg.resource;
        let scope = format!(r#"{{"name":"tasalio-rust","version":"{}"}}"#, crate::VERSION);
        match endpoint {
            LOGS => {
                let records = join(&[Kind::Log]);
                return (
                    format!(
                        r#"{{"resourceLogs":[{{"resource":{resource},"scopeLogs":[{{"scope":{scope},"logRecords":[{records}]}}]}}]}}"#
                    ),
                    Vec::new(),
                );
            }
            TRACES => {
                let spans = join(&[Kind::Span]);
                return (
                    format!(
                        r#"{{"resourceSpans":[{{"resource":{resource},"scopeSpans":[{{"scope":{scope},"spans":[{spans}]}}]}}]}}"#
                    ),
                    Vec::new(),
                );
            }
            _ => {}
        }
        let taken: Vec<_> = self.lock().reports.iter().map(|(k, v)| (*k, *v)).collect();
        let report = if taken.is_empty() {
            String::new()
        } else {
            let discarded: Vec<Value> = taken
                .iter()
                .map(|((reason, category), quantity)| {
                    crate::json!({"reason": reason, "category": category, "quantity": quantity})
                })
                .collect();
            format!(r#","client_report":{{"discarded":{}}}"#, Value::Array(discarded))
        };
        let items = if endpoint == ERRORS {
            format!(r#""errors":[{}]"#, join(&[Kind::Error]))
        } else {
            let identify = join(&[Kind::Identify]);
            let identify = if identify.is_empty() { String::new() } else { format!(r#","identify":[{identify}]"#) };
            format!(r#""batch":[{}]{identify}"#, join(&[Kind::Event]))
        };
        (format!(r#"{{{items},"context":{}{report}}}"#, self.cfg.context), taken)
    }

    fn post(&self, endpoint: usize, body: String) -> HttpResponse {
        let mut headers = vec![
            ("Content-Type", "application/json".to_owned()),
            ("Authorization", format!("Bearer {}", self.cfg.key)),
        ];
        let body = if body.len() > 1024 && !PLAIN.load(Ordering::Relaxed) {
            headers.push(("Content-Encoding", "gzip".to_owned()));
            let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            let _ = std::io::Write::write_all(&mut gz, body.as_bytes());
            gz.finish().unwrap_or_default()
        } else {
            body.into_bytes()
        };
        self.call(HttpRequest {
            method: "POST",
            url: format!("{}{}", self.cfg.host, PATHS[endpoint]),
            headers,
            body,
            timeout: self.cfg.timeout,
        })
    }

    fn call(&self, mut request: HttpRequest) -> HttpResponse {
        request.headers.push(("User-Agent", USER_AGENT.to_owned()));
        let transport = &self.cfg.transport;
        let response = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| transport(request)));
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
        if discard {
            for endpoint in 0..4 {
                let all = std::mem::take(&mut st.queues[endpoint]);
                st.discard(all, "send_error");
            }
        }
        drop(st);
        self.cfg.diag.log(Level::Error, "shutdown", message);
    }

    fn send_chunk(&self, endpoint: usize, mut chunk: Vec<Entry>) -> Outcome {
        let (body, taken) = self.body(endpoint, &chunk);
        let mut inline_retries = 0;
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
                    st.hold(&categories, wait, false);
                    st.requeue(endpoint, chunk);
                    drop(st);
                    if billing {
                        diag.log(
                            Level::Error,
                            "billing",
                            "the monthly cap was reached; sending pauses, checking again at most every six hours",
                        );
                    } else {
                        diag.debug(&format!("rate limited on {}; holding {}", PATHS[endpoint], categories.join(", ")));
                    }
                    return Outcome::Stop;
                }
                Decision::Retry(wait) => {
                    if endpoint >= LOGS && inline_retries < 2 && !st.stopped {
                        inline_retries += 1;
                        drop(st);
                        let pause = Duration::from_millis(200 << inline_retries).max(Duration::from_secs(wait));
                        std::thread::sleep(pause.min(Duration::from_secs(2)));
                        continue;
                    }
                    let mut attempts = 0;
                    for entry in &mut chunk {
                        entry.attempts += 1;
                        attempts = attempts.max(entry.attempts);
                    }
                    let budget = if status == 0 { MAX_NETWORK_ATTEMPTS } else { MAX_ATTEMPTS };
                    if attempts >= budget {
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
                    st.hold(CATEGORIES[endpoint], wait, true);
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

    fn send_ping(&self, request: HttpRequest) {
        let status = self.call(request).status;
        if !(200..300).contains(&status) {
            self.cfg.diag.log(Level::Warn, "heartbeat", &format!("a heartbeat ping failed ({status})"));
        }
    }

    fn fetch_config(&self) {
        let response = self.call(HttpRequest {
            method: "GET",
            url: format!("{}/v1/config", self.cfg.host),
            headers: vec![("Authorization", format!("Bearer {}", self.cfg.key))],
            body: Vec::new(),
            timeout: self.cfg.timeout,
        });
        match Value::parse(&response.body) {
            Some(config) if response.status == 200 && config.is_object() => {
                *self.remote.write().unwrap_or_else(|e| e.into_inner()) = Some(config);
            }
            _ => self.cfg.diag.debug(&format!("remote config unavailable ({}); local options apply", response.status)),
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
    /// Keep and retry no sooner than this many seconds (0: the local schedule).
    Retry(u64),
}

/// What a response means (`fixtures/responses.json`; OTLP follows OTLP/HTTP, spec 15.3).
fn decide(endpoint: usize, response: &HttpResponse) -> Decision {
    let json = Value::parse(&response.body).unwrap_or_default();
    let code = json["error"].as_str().or(json["message"].as_str()).unwrap_or("").to_owned();
    let otlp = endpoint >= LOGS;
    match response.status {
        200..=299 => Decision::Accept(json),
        300..=399 => Decision::Shutdown("redirect".into()),
        401 => Decision::Shutdown(code),
        403 if !otlp => Decision::Shutdown(code),
        413 => Decision::Split,
        429 if !otlp => {
            let billing = code == "monthly_cap_exceeded" || code == "monthly_error_cap_exceeded";
            let (named_wait, named) = rate_limit_categories(response.header("x-ratelimit-categories"));
            let wait = if named_wait > 0 { named_wait } else { retry_after(response) };
            let wait = if billing && wait == 0 { MONTHLY_HOLD } else { wait.min(MONTHLY_HOLD) };
            let narrowed: Vec<&'static str> =
                CATEGORIES[endpoint].iter().copied().filter(|c| named.iter().any(|n| n == c)).collect();
            let categories = if narrowed.is_empty() { CATEGORIES[endpoint].to_vec() } else { narrowed };
            Decision::Hold { wait, categories, billing }
        }
        503 if !otlp => Decision::Retry(retry_after(response).max(10)),
        0 | 429 | 502..=504 => Decision::Retry(retry_after(response)),
        500..=599 if !otlp => Decision::Retry(retry_after(response)),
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
        state.hold(&["event"], 600, false);
        let until = state.holds["event"].0;
        state.hold(&["event"], 1, false);
        assert_eq!(state.holds["event"].0, until);
        assert!(state.held(BATCH));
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
                    let v = if v.starts_with("<<now+90s") {
                        "Thu, 01 Jan 2099 00:00:00 GMT".to_owned()
                    } else {
                        v.to_owned()
                    };
                    (k.clone(), v)
                })
                .collect();
            let response = HttpResponse {
                status: case["status"].as_u64().unwrap() as u16,
                headers,
                body: case["body"].to_string().into_bytes(),
            };
            let decision = decide(endpoint, &response);
            let name = &case["name"];
            let wait = |w: u64| {
                if case["wait"].as_str() == Some("escalating") {
                    w == 0
                } else if name == "Retry-After as an HTTP-date" {
                    w > 1000
                } else {
                    case["wait"].as_u64() == Some(w)
                }
            };
            let ok = match (case["action"].as_str().unwrap(), &decision) {
                ("drop" | "degrade", Decision::Accept(_) | Decision::Refuse(_)) => true,
                ("split", Decision::Split) | ("shutdown", Decision::Shutdown(_)) => true,
                ("retry", Decision::Retry(w)) => wait(*w),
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
    fn categories_header() {
        assert_eq!(rate_limit_categories(Some("12:event;identify")), (12, vec!["event".into(), "identify".into()]));
        assert_eq!(rate_limit_categories(Some(":event")).0, 0);
    }
}
