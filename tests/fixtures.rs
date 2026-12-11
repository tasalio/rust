//! Runs the spec's fixtures (`spec/fixtures`) against the public API with a scripted transport,
//! asserting only on what is sent. Capabilities and skips come from `tasalio-spec.json`.

mod common;
use axum::body::Body;
use std::collections::HashMap;
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::Poll;
use std::time::{Duration, Instant};
use tasalio::{
    CallOptions, CheckIn, CheckInOptions, Client, Heartbeat, HttpRequest, HttpResponse, Level, Map, Monitor, Options,
    ToJson, Value, json,
};
use tracing_subscriber::layer::SubscriberExt;

type Fut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

type HostRequest = (String, Vec<(String, String)>);

const KEY: &str = "tsl_sk_test";

#[derive(Default)]
struct Wire {
    requests: Mutex<Vec<(String, String, Value)>>,
    /// Beside each request: its body as sent, decompressed, and its `Authorization` header.
    raw: Mutex<Vec<(String, Option<String>)>>,
    script: Mutex<Vec<Value>>,
    config: Mutex<Option<(u16, Value)>>,
    logged: Mutex<Vec<Level>>,
    host: Mutex<Vec<HostRequest>>,
    unreachable: AtomicBool,
    /// The runner's fake clock, in milliseconds: `delayMs` and `advance` run on it.
    clock: AtomicU64,
    /// The runtime's own HTTP client logs a debug line for every request it makes.
    chatty: AtomicBool,
    client: OnceLock<Client>,
}

impl Wire {
    /// Writes a line through the logger the SDK hooks, as the app or its HTTP client would.
    fn hooked(&self, level: Level, line: &str) {
        let Some(client) = self.client.get() else { return };
        let subscriber = tracing_subscriber::registry().with(tasalio::tracing::layer(client));
        tracing::subscriber::with_default(subscriber, || match level {
            Level::Trace | Level::Debug => tracing::debug!("{line}"),
            Level::Info => tracing::info!("{line}"),
            Level::Warn => tracing::warn!("{line}"),
            Level::Error | Level::Fatal => tracing::error!("{line}"),
        });
    }
}

static SIDE_EFFECTS: AtomicUsize = AtomicUsize::new(0);

/// A value whose every hook counts a call. It has no `ToJson`, so `json!` sends its type name.
struct SideEffect;

impl std::fmt::Display for SideEffect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        SIDE_EFFECTS.fetch_add(1, Ordering::Relaxed);
        f.write_str("side effect")
    }
}

impl std::fmt::Debug for SideEffect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        SIDE_EFFECTS.fetch_add(1, Ordering::Relaxed);
        f.write_str("SideEffect")
    }
}

fn respond(status: u16, body: &Value, headers: &Value) -> HttpResponse {
    HttpResponse {
        status,
        headers: headers
            .as_object()
            .into_iter()
            .flatten()
            .map(|(k, v)| (k.clone(), v.as_str().unwrap_or("").to_owned()))
            .collect(),
        body: if body.is_null() { Vec::new() } else { body.to_string().into_bytes() },
    }
}

fn http_date(secs_from_now: u64) -> String {
    let at = std::time::SystemTime::now() + Duration::from_secs(secs_from_now);
    let secs = at.duration_since(std::time::UNIX_EPOCH).unwrap().as_secs() as i64;
    let days = secs.div_euclid(86_400);
    let (y, m, d) = {
        let z = days + 719_468;
        let era = z.div_euclid(146_097);
        let doe = z.rem_euclid(146_097);
        let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let d = doy - (153 * mp + 2) / 5 + 1;
        let m = if mp < 10 { mp + 3 } else { mp - 9 };
        (yoe + era * 400 + i64::from(m <= 2), m, d)
    };
    let months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    let rem = secs.rem_euclid(86_400);
    format!("Mon, {d:02} {} {y} {:02}:{:02}:{:02} GMT", months[m as usize - 1], rem / 3600, rem % 3600 / 60, rem % 60)
}

fn transport(wire: Arc<Wire>) -> impl Fn(HttpRequest) -> HttpResponse + Send + Sync + 'static {
    move |req: HttpRequest| {
        if wire.unreachable.load(Ordering::Relaxed) {
            std::thread::sleep(req.timeout);
            return HttpResponse::default();
        }
        let url = req.url.trim_start_matches("http://ingest.test").to_owned();
        if wire.chatty.load(Ordering::Relaxed) {
            wire.hooked(Level::Debug, &format!("http client: {} {url}", req.method));
        }
        let (path, query) =
            url.split_once('?').map_or((url.clone(), String::new()), |(p, q)| (p.to_owned(), q.to_owned()));
        if path == "/v1/config" {
            return match wire.config.lock().unwrap().clone() {
                Some((status, body)) => respond(status, &body, &Value::Null),
                None => respond(404, &json!({"error": "not_found"}), &Value::Null),
            };
        }
        let raw = common::text(&req.body);
        let body = raw.parse().unwrap_or(Value::String(raw.clone()));
        let authorization = req.headers.iter().find(|h| h.0.eq_ignore_ascii_case("authorization")).map(|h| h.1.clone());
        wire.requests.lock().unwrap().push((path.clone(), query, body.clone()));
        wire.raw.lock().unwrap().push((raw, authorization));
        let mut script = wire.script.lock().unwrap();
        if let Some(i) = script.iter().position(|r| r["endpoint"].as_str().is_none_or(|e| e == path)) {
            let r = script.remove(i);
            drop(script);
            if let Some(delay) = r["delayMs"].as_u64() {
                let until = wire.clock.load(Ordering::Relaxed) + delay;
                let patience = Instant::now() + Duration::from_secs(5);
                while wire.clock.load(Ordering::Relaxed) < until && Instant::now() < patience {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
            if r["status"] == 0 {
                return HttpResponse::default();
            }
            let mut headers = r["headers"].clone();
            if let Some(map) = headers.as_object_mut() {
                for v in map.values_mut() {
                    if v == "<<now+90s as HTTP-date>>" {
                        *v = json!(http_date(90));
                    }
                }
            }
            return respond(r["status"].as_u64().unwrap_or(202) as u16, &r["body"], &headers);
        }
        if path == "/v1/logs" || path == "/v1/traces" {
            return respond(200, &json!({}), &Value::Null);
        }
        if path.starts_with("/v1/check-ins") {
            return respond(200, &json!({"ok": true}), &Value::Null);
        }
        let n = body["batch"].as_array().map_or(0, Vec::len) + body["errors"].as_array().map_or(0, Vec::len);
        respond(202, &json!({"received": n, "rejected": 0, "errors": []}), &Value::Null)
    }
}

/// Arguments that convert the hostile way: an accessor that fails, values JSON has no form for.
#[derive(Clone)]
enum Data {
    Plain(Value),
    Map(Vec<(String, Data)>),
    Throwing,
    NoJson,
    SideEffect,
}

impl ToJson for Data {
    fn to_json(&self) -> Value {
        match self {
            Data::Plain(v) => v.clone(),
            Data::Map(entries) => entries.iter().map(|(k, v)| (k.as_str(), v.to_json())).collect(),
            Data::Throwing => Value::Null,
            Data::NoJson => json!([f64::NAN, f64::INFINITY, f64::NEG_INFINITY]),
            Data::SideEffect => json!(SideEffect),
        }
    }
}

fn deep(levels: usize) -> Value {
    let mut v = json!("bottom");
    for _ in 0..levels {
        v = Value::Array(vec![v]);
    }
    v
}

fn hostile(kind: &str) -> Data {
    match kind {
        "null" => Data::Plain(Value::Null),
        "integer" => Data::Plain(json!(42)),
        "object" => Data::Plain(json!({})),
        "cycle" | "deep" => Data::Plain(deep(if kind == "deep" { 1_000 } else { 64 })),
        "huge" => Data::Plain(json!("x".repeat(5 << 20))),
        "bad_text" => Data::Plain(json!("\u{fffd}\u{0}")),
        "throwing_accessor" => Data::Throwing,
        "side_effect" => Data::SideEffect,
        _ => Data::NoJson,
    }
}

fn data(v: &Value) -> Data {
    match v {
        Value::String(s) if s.starts_with("hostile(") => hostile(&s[8..s.len() - 1]),
        Value::String(s) if s.starts_with("props(") => {
            let n: usize = s[6..s.len() - 1].parse().unwrap();
            Data::Plain(Value::Object((0..n).map(|i| (format!("p{i}"), json!("v"))).collect()))
        }
        Value::Object(map) => Data::Map(map.iter().map(|(k, v)| (k.clone(), data(v))).collect()),
        other => Data::Plain(other.clone()),
    }
}

/// A string argument: hostile values become the nearest string.
fn text(v: &Value) -> String {
    match v {
        Value::String(s) if s.starts_with("hostile(") => match &s[8..s.len() - 1] {
            "null" => String::new(),
            "integer" => "42".into(),
            "huge" => "x".repeat(5 << 20),
            "huge_stack" => "at app::handler (src/handler.rs:1:1) ".repeat(10 << 20 >> 5),
            "bad_text" => "\u{fffd}".into(),
            other => format!("[{other}]"),
        },
        Value::String(s) => s.clone(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

#[derive(Debug)]
struct Failure(String);

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Failure {}

fn error_arg(v: &Value) -> Failure {
    let s = text(v);
    Failure(s.strip_prefix("error(").and_then(|s| s.strip_suffix(')')).unwrap_or(&s).to_owned())
}

fn call_options(v: &Value) -> CallOptions {
    let mut call = CallOptions::new();
    if let Some(id) = v["userId"].as_str() {
        call = call.user_id(id);
    }
    if let Some(id) = v["deviceId"].as_str() {
        call = call.device_id(id);
    }
    if let Some(handled) = v["handled"].as_bool() {
        call = call.handled(handled);
    }
    if let Some(context) = v.get("context") {
        call = call.context(data(context));
    }
    if let Some(id) = v["eventId"].as_str() {
        call = call.event_id(id);
    }
    for (key, value) in v["tags"].as_object().into_iter().flatten() {
        call = call.tag(key.clone(), text(value));
    }
    call
}

#[derive(Clone)]
struct Env {
    clients: Vec<(String, Client, Arc<Wire>)>,
    closing: Arc<Mutex<Option<std::thread::JoinHandle<bool>>>>,
    heartbeat: Arc<Mutex<Option<Heartbeat>>>,
    /// Heartbeat scenarios run on the fake clock: a flush moves it while it waits.
    pumped: bool,
}

/// Runs `wait` while the fake clock moves on, so retry waits and held answers pass.
fn pump<T: Send>(env: &Env, client: &Client, wire: &Wire, wait: impl FnOnce() -> T + Send) -> T {
    if !env.pumped {
        return wait();
    }
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let waiting = scope.spawn(|| {
            let out = wait();
            done.store(true, Ordering::Relaxed);
            out
        });
        while !done.load(Ordering::Relaxed) {
            wire.clock.fetch_add(250, Ordering::Relaxed);
            client.__advance(Duration::from_millis(250));
            std::thread::sleep(Duration::from_millis(1));
        }
        waiting.join().unwrap()
    })
}

/// `repeat(s,n)` and `$key` inside the strings of a case.
fn expand(value: &mut Value) {
    match value {
        Value::String(text) => {
            while let Some(start) = text.find("repeat(") {
                let Some(end) = text[start..].find(')').map(|i| start + i) else { break };
                let Some((piece, times)) = text[start + 7..end].rsplit_once(',') else { break };
                let repeated = piece.repeat(times.trim().parse().unwrap_or(0));
                text.replace_range(start..=end, &repeated);
            }
            if text.contains("$key") {
                *text = text.replace("$key", KEY);
            }
        }
        Value::Array(items) => items.iter_mut().for_each(expand),
        Value::Object(map) => map.values_mut().for_each(expand),
        _ => {}
    }
}

impl Env {
    fn pick(&self, name: Option<&str>) -> &(String, Client, Arc<Wire>) {
        name.and_then(|n| self.clients.iter().find(|c| c.0 == n)).unwrap_or(&self.clients[0])
    }
}

enum Flow {
    Done,
    Value(Value),
    Throw(String),
}

struct Outcome {
    ret: Value,
    thrown: Option<String>,
}

fn ret(v: impl ToJson) -> Result<Outcome, String> {
    Ok(Outcome { ret: v.into_json(), thrown: None })
}

fn from_flow(flow: Flow) -> Outcome {
    match flow {
        Flow::Value(v) => Outcome { ret: v, thrown: None },
        Flow::Throw(m) => Outcome { ret: Value::Null, thrown: Some(m) },
        Flow::Done => Outcome { ret: Value::Null, thrown: None },
    }
}

fn run<'a>(env: &'a Env, steps: &'a [Value]) -> Fut<'a, Result<Flow, String>> {
    Box::pin(async move {
        for step in steps {
            let absent = ["page", "registerOnce", "addPendingWork", "flushIfServerless", "query"];
            if step["capability"].as_str().is_some_and(|c| c != "common" && c != "server")
                || absent.contains(&step["do"].as_str().unwrap_or(""))
            {
                continue;
            }
            let args = step["args"].as_array().cloned().unwrap_or_default();
            match step["do"].as_str().unwrap_or("") {
                "value" => return Ok(Flow::Value(args[0].clone())),
                "throw" => return Ok(Flow::Throw(text(&args[0]))),
                _ => {}
            }
            let started = Instant::now();
            let out = exec(env, step, &args).await?;
            if let Some(limit) = step["withinMs"].as_u64()
                && started.elapsed() > Duration::from_millis(limit)
            {
                return Err(format!("{} took {:?}", step["do"], started.elapsed()));
            }
            if let Some(expected) = step.get("returns")
                && (out.ret != *expected || out.thrown.is_some())
            {
                return Err(format!("{} returned {} (thrown {:?}), want {expected}", step["do"], out.ret, out.thrown));
            }
            match (step.get("throws"), out.thrown) {
                (Some(expected), Some(m)) if m.contains(expected.as_str().unwrap_or("")) => {}
                (Some(expected), got) => return Err(format!("{} threw {got:?}, want {expected}", step["do"])),
                (None, Some(m)) => return Ok(Flow::Throw(m)),
                (None, None) => {}
            }
        }
        Ok(Flow::Done)
    })
}

fn nested(step: &Value) -> &[Value] {
    step["steps"].as_array().map_or(&[], Vec::as_slice)
}

fn exec<'a>(env: &'a Env, step: &'a Value, args: &'a [Value]) -> Fut<'a, Result<Outcome, String>> {
    Box::pin(async move {
        let (_, client, wire) = env.pick(step["client"].as_str());
        let arg = |i: usize| args.get(i).cloned().unwrap_or(Value::Null);
        match step["do"].as_str().unwrap_or("") {
            "track" => client.track_with(&text(&arg(0)), data(&arg(1)), &call_options(&arg(2))),
            "flush" => return ret(pump(env, client, wire, || client.flush(Some(Duration::from_secs(3))))),
            "close" if step["await"] == json!(false) => {
                let c = client.clone();
                *env.closing.lock().unwrap() = Some(std::thread::spawn(move || c.close(None)));
                std::thread::sleep(Duration::from_millis(50));
            }
            "close" => return ret(pump(env, client, wire, || client.close(None))),
            "advance" => {
                let by = arg(0).as_u64().unwrap();
                wire.clock.fetch_add(by, Ordering::Relaxed);
                client.__advance(Duration::from_millis(by));
            }
            "startHeartbeat" => {
                let interval = arg(1)["intervalMs"].as_u64().map(Duration::from_millis);
                *env.heartbeat.lock().unwrap() = Some(client.start_heartbeat(&text(&arg(0)), interval));
            }
            "scheduledJob" => {
                let fails = nested(step).iter().find(|s| s["do"] == "throw").map(|s| text(&s["args"][0]));
                let every = arg(1)["every"].as_u64().map(Duration::from_secs);
                let job = move || {
                    let fails = fails.clone();
                    async move { fails.map_or(Ok(()), Err) }
                };
                tasalio::scheduler::__run_once(client, &text(&arg(1)), every, &text(&arg(2)), job).await;
            }
            "heartbeat.tick" => env.heartbeat.lock().unwrap().as_ref().unwrap().tick(),
            "heartbeat.stop" => env.heartbeat.lock().unwrap().as_ref().unwrap().stop(),
            "awaitClose" => return ret(env.closing.lock().unwrap().take().unwrap().join().unwrap()),
            "withScope" if !args.is_empty() => {}
            "withScope" => return Ok(from_flow(client.with_scope_async(run(env, nested(step))).await?)),
            "enterScope" if !args.is_empty() => {}
            "enterScope" => return Ok(from_flow(client.enter_scope_async(run(env, nested(step))).await?)),
            "captureMessage" => {
                let call = call_options(&arg(1));
                return ret(client
                    .capture_message_with(&text(&arg(0)), Level::Error, &call)
                    .map_or(Value::Null, |id| json!(id)));
            }
            "captureException" => {
                let call = call_options(&arg(1));
                return ret(client.capture_error_with(&error_arg(&arg(0)), &call).map_or(Value::Null, |id| json!(id)));
            }
            "setUser" => {
                let id = arg(0).get("id").cloned().unwrap_or(arg(0));
                client.set_user(if id.is_null() { None } else { Some(text(&id)) }.as_deref());
            }
            "register" => client.register(data(&arg(0))),
            "unregister" => client.unregister(&text(&arg(0))),
            "setTag" => client.set_tag(&text(&arg(0)), text(&arg(1))),
            "setTags" => client.set_tags(arg(0).as_object().into_iter().flatten().map(|(k, v)| (k.clone(), text(v)))),
            "setContext" if args.len() == 1 && arg(0).is_object() => {
                for (k, v) in arg(0).as_object().unwrap() {
                    client.set_context(k, data(v));
                }
            }
            "setContext" => client.set_context(&text(&arg(0)), data(&arg(1))),
            "addBreadcrumb" => client.add_breadcrumb(data(&arg(0))),
            "reset" => client.reset(),
            "identify" => client.identify_with(&text(&arg(0)), data(&arg(1)), data(&arg(2)), &call_options(&arg(3))),
            "scopeFromRequest" => {
                let headers: Vec<(String, String)> =
                    arg(0)["headers"].as_object().into_iter().flatten().map(|(k, v)| (k.clone(), text(v))).collect();
                client.scope_from_headers(headers.iter().map(|(k, v)| (k.as_str(), v.as_str())));
            }
            "parallel" => {
                let mut branches: Vec<Option<Fut<'_, Result<Flow, String>>>> = step["branches"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|b| Some(run(env, b.as_array().unwrap())))
                    .collect();
                let mut result = Ok(());
                poll_fn(|cx| {
                    for slot in branches.iter_mut() {
                        if let Some(Poll::Ready(r)) = slot.as_mut().map(|f| f.as_mut().poll(cx)) {
                            *slot = None;
                            if let Err(e) = r {
                                result = Err(e);
                            }
                        }
                    }
                    if branches.iter().all(Option::is_none) { Poll::Ready(()) } else { Poll::Pending }
                })
                .await;
                result?;
            }
            "yield" => tokio::task::yield_now().await,
            "repeat" => {
                for _ in 0..arg(0).as_u64().unwrap() {
                    run(env, nested(step)).await?;
                }
            }
            "startSpan" => {
                let attributes = data(&arg(1).get("attributes").cloned().unwrap_or(json!({})));
                let name = text(&arg(0));
                let span = client.start_span_async_with(&name, attributes, run(env, nested(step)));
                return Ok(from_flow(span.await?));
            }
            "hostFetch" => {
                let url = text(&arg(0));
                let out = client.outgoing("GET", &url);
                let app: Vec<(String, String)> =
                    arg(1).as_object().into_iter().flatten().map(|(k, v)| (k.clone(), text(v))).collect();
                let mut headers = app.clone();
                for (name, value) in out.headers_with(app.iter().map(|(k, v)| (k.as_str(), v.as_str()))) {
                    headers.retain(|(k, _)| !k.eq_ignore_ascii_case(name));
                    headers.push((name.to_owned(), value));
                }
                wire.host.lock().unwrap().push((url, headers));
                out.finish(Some(200));
            }
            "withHeartbeat" => {
                let flow = client
                    .heartbeat(&text(&arg(0)), async {
                        match run(env, nested(step)).await {
                            Ok(Flow::Throw(m)) => Err(Ok::<_, String>(m)),
                            Ok(flow) => Ok(flow),
                            Err(e) => Err(Err(e)),
                        }
                        .map_err(HeartbeatError)
                    })
                    .await;
                return match flow {
                    Ok(flow) => Ok(from_flow(flow)),
                    Err(HeartbeatError(Ok(m))) => Ok(from_flow(Flow::Throw(m))),
                    Err(HeartbeatError(Err(e))) => Err(e),
                };
            }
            "checkIn" => {
                let status = match arg(1) {
                    Value::Int(n) => i32::try_from(n).map_or(CheckIn::Fail, CheckIn::from),
                    Value::Float(_) => CheckIn::Fail,
                    s if s == "start" => CheckIn::Start,
                    s if s == "fail" => CheckIn::Fail,
                    _ => CheckIn::Ok,
                };
                let given = arg(2);
                let mut options = CheckInOptions::new();
                if let Some(run) = given["runId"].as_str() {
                    options = options.run_id(run);
                }
                if let Some(output) = given["output"].as_str() {
                    options = options.output(output);
                }
                if let Some(config) = given.get("monitor") {
                    let mut monitor = match config["schedule"].as_str() {
                        Some(cron) => Monitor::schedule(cron),
                        None => Monitor::interval(Duration::from_secs(config["interval_seconds"].as_u64().unwrap())),
                    };
                    if let Some(name) = config["name"].as_str() {
                        monitor = monitor.name(name);
                    }
                    if let Some(timezone) = config["timezone"].as_str() {
                        monitor = monitor.timezone(timezone);
                    }
                    if let Some(grace) = config["grace"].as_u64() {
                        monitor = monitor.grace(grace as u32);
                    }
                    options = options.monitor(monitor);
                }
                client.check_in_with(&text(&arg(0)), status, &options);
            }
            level @ ("logger.debug" | "logger.info" | "logger.warn" | "logger.error") => {
                let attrs = arg(1);
                let level = match level {
                    "logger.debug" => Level::Debug,
                    "logger.info" => Level::Info,
                    "logger.warn" => Level::Warn,
                    _ => Level::Error,
                };
                if let Some(exception) = attrs.get("exception") {
                    let err = error_arg(exception);
                    let message = text(&arg(0));
                    let subscriber = tracing_subscriber::registry().with(tasalio::tracing::layer(client));
                    tracing::subscriber::with_default(subscriber, || {
                        tracing::error!(exception = &err as &dyn std::error::Error, "{message}");
                    });
                } else if arg(0).as_str().is_some_and(|m| m.starts_with("error(")) {
                    client.log_error(level, &error_arg(&arg(0)), data(&attrs));
                } else if wire.chatty.load(Ordering::Relaxed) {
                    wire.hooked(level, &text(&arg(0)));
                } else {
                    client.log(level, data(&arg(0)), data(&attrs));
                }
            }
            verb @ ("request" | "requestThatThrows") => {
                return request(env, client, step, verb == "requestThatThrows", &arg(0)).await;
            }
            other => return Err(format!("the runner has no step {other:?}")),
        }
        ret(Value::Null)
    })
}

struct HeartbeatError(Result<String, String>);

impl std::fmt::Display for HeartbeatError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            Ok(m) | Err(m) => f.write_str(m),
        }
    }
}

/// One request through the real Axum router and the Tower layer.
async fn request(env: &Env, client: &Client, step: &Value, throws: bool, spec: &Value) -> Result<Outcome, String> {
    let route = spec["route"].as_str().unwrap_or("/");
    let axum_route: String = route
        .split('/')
        .map(|p| p.strip_prefix(':').map_or(p.to_owned(), |n| format!("{{{n}}}")))
        .collect::<Vec<_>>()
        .join("/");
    let status = spec["status"].as_u64().unwrap_or(200) as u16;
    let inner: Arc<Mutex<Option<Result<Flow, String>>>> = Arc::default();
    let (env2, steps, slot, panic_message) =
        (env.clone(), nested(step).to_vec(), inner.clone(), throws.then(|| text(&step["args"][0])));
    let handler = move || {
        let (env, steps, slot, panic_message) = (env2.clone(), steps.clone(), slot.clone(), panic_message.clone());
        async move {
            if let Some(message) = panic_message {
                panic!("{message}");
            }
            let result = run(&env, &steps).await;
            *slot.lock().unwrap() = Some(result);
            axum::http::StatusCode::from_u16(status).unwrap()
        }
    };
    let app = axum::Router::new()
        .route(&axum_route, axum::routing::any(handler))
        .layer(tasalio::tower::TasalioLayer::new(client));
    let mut builder = axum::http::Request::builder()
        .method(spec["method"].as_str().unwrap_or("GET"))
        .uri(spec["path"].as_str().unwrap_or("/"));
    for (k, v) in spec["headers"].as_object().into_iter().flatten() {
        builder = builder.header(k, text(v));
    }
    let req = builder.body(Body::empty()).unwrap();
    let call = tower::ServiceExt::oneshot(app, req);
    if throws {
        let joined = tokio::spawn(call).await;
        let panic = joined.err().filter(|e| e.is_panic()).ok_or("the handler's panic did not reach the framework")?;
        let payload = panic.into_panic();
        let message = payload.downcast_ref::<String>().cloned().unwrap_or_default();
        return if message == text(&step["args"][0]) {
            ret(Value::Null)
        } else {
            Err(format!("the framework saw {message:?}"))
        };
    }
    let response = call.await.map_err(|e| format!("{e:?}"))?;
    if response.status().as_u16() != status {
        return Err(format!("handler answered {}", response.status()));
    }
    let flow = inner.lock().unwrap().take().unwrap_or(Ok(Flow::Done))?;
    Ok(from_flow(flow))
}

fn options(case: &Value, wire: &Arc<Wire>, script: bool) -> Result<Options, String> {
    let given = &case["options"];
    let logged = wire.clone();
    let mut o = Options::new()
        .key(KEY)
        .host("http://ingest.test")
        .flush_interval_ms(60_000)
        .transport(transport(wire.clone()))
        .logger(move |level, _message: &str| logged.logged.lock().unwrap().push(level));
    let level = |name: &str| match name {
        "off" => None,
        "trace" => Some(Level::Trace),
        "debug" => Some(Level::Debug),
        "warn" => Some(Level::Warn),
        "error" => Some(Level::Error),
        _ => Some(Level::Info),
    };
    let strings = |value: &Value| -> Vec<String> { value.as_array().into_iter().flatten().map(text).collect() };
    if script {
        *wire.script.lock().unwrap() = case["respond"].as_array().cloned().unwrap_or_default();
        if !case["config"].is_null() || !case["configStatus"].is_null() {
            *wire.config.lock().unwrap() = Some((
                case["configStatus"].as_u64().unwrap_or(200) as u16,
                case["config"].to_string().replace("\"$lib\"", "\"tasalio-rust\"").parse().unwrap(),
            ));
        }
    }
    for (key, value) in given.as_object().into_iter().flatten() {
        let all_throw = value == "allThrow";
        let string = || value.as_str().unwrap_or_default().to_owned();
        o = match key.as_str() {
            "release" => o.release(string()),
            "environment" => o.environment(string()),
            "service" => o.service(string()),
            "enabled" => o.enabled(value.as_bool().unwrap()),
            "key" => o.key(string()),
            "traces" => o.traces(value.as_bool().unwrap()),
            "tracesSampleRate" => o.traces_sample_rate(value.as_f64().unwrap()),
            "eventSampleRate" => o.event_sample_rate(value.as_f64().unwrap()),
            "shutdownTimeoutMs" => o.shutdown_timeout_ms(value.as_u64().unwrap()),
            "redactValues" => o.redact_values(strings(value)),
            "redactEnvValues" => o.redact_env_values(value.as_bool().unwrap()),
            "requestHeaders" => o.request_headers(strings(value)),
            "logLevel" => o.log_level(level(&string())),
            "maxLogsPerSecond" => o.max_logs_per_second(value.as_u64().unwrap() as u32),
            "maxQueueSize" => o.max_queue_size(value.as_u64().unwrap() as usize),
            "maxBatchSize" => o.max_batch_size(value.as_u64().unwrap() as usize),
            "heartbeats" => o.heartbeats(value.as_bool().unwrap()),
            "$env" => o,
            "hooks" if value == "addSecret" => {
                let secret = "paid with xyz_sk_4eC39HqLyjWDarjtT1zdp7dc";
                o.before_track(move |mut event: Value| {
                    event["payload"]["note"] = json!(secret);
                    Some(event)
                })
                .before_send(move |mut error: Value| {
                    error["exceptions"][0]["value"] = json!(secret);
                    Some(error)
                })
            }
            "hooks" if value == "reentrant" => {
                let (tracked, sent) = (wire.clone(), wire.clone());
                let reenter = |wire: &Wire| {
                    let Some(client) = wire.client.get() else { return };
                    client.track("from a hook", ());
                    client.capture_message("from a hook", Level::Error);
                    assert!(!client.flush(None), "a flush made from a hook answers false at once");
                };
                o.before_track(move |event: Value| {
                    reenter(&tracked);
                    Some(event)
                })
                .before_send(move |error: Value| {
                    reenter(&sent);
                    Some(error)
                })
            }
            "logger" if value == "hooked" => {
                let hooked = wire.clone();
                o.logger(move |level, message: &str| hooked.hooked(level, message))
            }
            "tracePropagationTargets" => o.trace_propagation_targets(value.as_array().unwrap().iter().map(text)),
            "ignoreErrors" => o.ignore_errors([""]),
            "redactedKeys" => o.redacted_keys([""]),
            "initialScope" => {
                value["tags"].as_object().into_iter().flatten().fold(o, |o, (k, v)| o.tag(k.clone(), text(v)))
            }
            "hooks" if value == "poisonProperty" => {
                o.before_track(
                    |event: Value| {
                        if event["name"] == "poison" { Some(json!("not a record")) } else { Some(event) }
                    },
                )
            }
            "hooks" if all_throw => {
                let throws = |_: Value| -> Option<Value> { panic!("hook throws") };
                o.before_send(throws)
                    .before_track(throws)
                    .before_breadcrumb(throws)
                    .before_send_log(throws)
                    .before_send_span(throws)
            }
            "logger" => o.logger(|_, _: &str| panic!("logger throws")),
            "transport" => o.transport(|_| panic!("transport throws")),
            "onError" => o,
            "$runtime" if value == "unreachableHost" || value == "unresolvableHost" => {
                wire.unreachable.store(true, Ordering::Relaxed);
                o
            }
            "$runtime" if value == "chattyHttp" => {
                wire.chatty.store(true, Ordering::Relaxed);
                o
            }
            other => return Err(format!("the runner has no option {other:?}")),
        };
    }
    Ok(o)
}

/// The steps a scenario cannot run in the test's own process: they end it.
fn ends_the_process(case: &Value) -> bool {
    case["steps"].as_array().into_iter().flatten().any(|step| step["do"] == "signal" || step["do"] == "crash")
}

async fn run_case(case: &Value, pumped: bool) -> Result<(), String> {
    if case["options"].is_string() {
        return Err("options must be an object".into());
    }
    let mut case = case.clone();
    expand(&mut case);
    let case = &case;
    if ends_the_process(case) {
        return in_a_child(case);
    }
    let names: Vec<String> =
        case["clients"].as_array().map_or_else(|| vec!["default".into()], |a| a.iter().map(text).collect());
    let vars: Vec<(String, String)> =
        case["options"]["$env"].as_object().into_iter().flatten().map(|(k, v)| (k.clone(), text(v))).collect();
    for (name, value) in &vars {
        // SAFETY: one case runs at a time, and nothing else in this test binary reads the environment meanwhile.
        unsafe { std::env::set_var(name, value) };
    }
    let mut clients = Vec::new();
    for (i, name) in names.iter().enumerate() {
        let wire = Arc::new(Wire::default());
        let client = Client::new(options(case, &wire, i == 0)?);
        let _ = wire.client.set(client.clone());
        let initial = &case["options"]["initialScope"];
        if let Some(user) = initial["userId"].as_str() {
            client.set_user(Some(user));
        }
        if let Some(device) = initial["deviceId"].as_str() {
            client.scope_from_headers([("baggage", format!("tasalio.device_id={device}").as_str())]);
        }
        if !case["config"].is_null() || !case["configStatus"].is_null() {
            client.flush(Some(Duration::from_secs(3)));
        }
        clients.push((name.clone(), client, wire));
    }
    for (name, _) in &vars {
        // SAFETY: as above.
        unsafe { std::env::remove_var(name) };
    }
    SIDE_EFFECTS.store(0, Ordering::Relaxed);
    let env = Env { clients, closing: Arc::default(), heartbeat: Arc::default(), pumped };
    match run(&env, case["steps"].as_array().map_or(&[], Vec::as_slice)).await? {
        Flow::Throw(m) => return Err(format!("a step threw {m:?}")),
        Flow::Value(_) | Flow::Done => {}
    }
    if pumped {
        for (_, client, wire) in &env.clients {
            pump(&env, client, wire, || client.flush(Some(Duration::from_secs(3))));
        }
    }
    check(&env, &case["expect"], pumped)
}

/// A scenario that ends its process runs in one of its own: this test binary again, as
/// [`child`], sending to a local stand-in for ingest that this process reads afterwards.
fn in_a_child(case: &Value) -> Result<(), String> {
    if !cfg!(unix) && case["steps"].as_array().into_iter().flatten().any(|step| step["do"] == "signal") {
        eprintln!("not on this platform: {} (signals are flushed on Unix only)", case["name"]);
        return Ok(());
    }
    let stub = common::Stub::start(common::Mode::Accept);
    let status = std::process::Command::new(std::env::current_exe().map_err(|e| e.to_string())?)
        .args(["--exact", "child", "--nocapture", "--test-threads=1"])
        .env("TASALIO_FIXTURE_CHILD", case.to_string())
        .env("TASALIO_FIXTURE_HOST", &stub.url)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map_err(|e| e.to_string())?;
    #[cfg(unix)]
    let code = std::os::unix::process::ExitStatusExt::signal(&status).map(|signal| 128 + signal).or(status.code());
    #[cfg(not(unix))]
    let code = status.code();
    let wire = Arc::new(Wire::default());
    for (line, body) in stub.seen.lock().unwrap().iter() {
        let path = line.split_whitespace().nth(1).unwrap_or("").to_owned();
        wire.requests.lock().unwrap().push((path, String::new(), body.parse().unwrap_or(Value::Null)));
        wire.raw.lock().unwrap().push((body.clone(), None));
    }
    let expect = &case["expect"];
    if let Some(want) = expect["exitCode"].as_i64()
        && code != Some(want as i32)
    {
        return Err(format!("the process ended with {code:?}, want {want}"));
    }
    let client = Client::new(Options::new().enabled(false));
    let env = Env {
        clients: vec![("default".into(), client, wire)],
        closing: Arc::default(),
        heartbeat: Arc::default(),
        pumped: false,
    };
    check(&env, expect, false)
}

/// The other end of [`in_a_child`]: the scenario's steps on the global client, as an app runs.
#[test]
fn child() {
    let (Ok(case), Ok(host)) = (std::env::var("TASALIO_FIXTURE_CHILD"), std::env::var("TASALIO_FIXTURE_HOST")) else {
        return;
    };
    let case: Value = case.parse().unwrap();
    let guard = tasalio::init(Options::new().key(KEY).host(host).flush_interval_ms(60_000).flush_at(100_000));
    let env = Env {
        clients: vec![("default".into(), guard.0.clone(), Arc::new(Wire::default()))],
        closing: Arc::default(),
        heartbeat: Arc::default(),
        pumped: false,
    };
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    for step in case["steps"].as_array().unwrap() {
        match step["do"].as_str().unwrap() {
            "signal" => {
                #[cfg(unix)]
                {
                    unsafe extern "C" {
                        fn raise(signal: i32) -> i32;
                    }
                    assert_eq!(step["args"][0], "SIGTERM");
                    // SAFETY: raises SIGTERM in this process, which is what the scenario asks for.
                    unsafe { raise(15) };
                    std::thread::sleep(Duration::from_secs(10));
                }
                std::process::exit(1);
            }
            "crash" => panic!("{}", text(&step["args"][0])),
            _ => {
                runtime.block_on(run(&env, std::slice::from_ref(step))).unwrap();
            }
        }
    }
}

fn flatten_attributes(list: &Value) -> Value {
    let mut out = Map::new();
    for kv in list.as_array().into_iter().flatten() {
        let v = &kv["value"];
        let value = if let Some(s) = v["stringValue"].as_str() {
            json!(s)
        } else if let Some(i) = v["intValue"].as_str() {
            json!(i.parse::<i64>().unwrap())
        } else if !v["doubleValue"].is_null() {
            v["doubleValue"].clone()
        } else {
            v["boolValue"].clone()
        };
        out.insert(kv["key"].as_str().unwrap().to_owned(), value);
    }
    Value::Object(out)
}

/// The items sent to `endpoint`, each with its place in the order they were sent.
fn items(wire: &Wire, endpoint: &str, field: &str) -> Vec<(usize, Value)> {
    let mut out = Vec::new();
    let raw = wire.raw.lock().unwrap();
    for (at, (path, query, body)) in wire.requests.lock().unwrap().iter().enumerate() {
        let mut push = |item: Value| out.push((at * 100_000 + out.len(), item));
        if endpoint == "ping" {
            if let Some(rest) = path.strip_prefix("/v1/check-ins/") {
                let (token, signal) = rest.split_once('/').unwrap_or((rest, ""));
                let rid = query.strip_prefix("rid=").unwrap_or("");
                let authorization = raw.get(at).and_then(|r| r.1.clone());
                push(
                    json!({ "token": token, "signal": signal, "rid": rid, "body": body, "authorization": authorization }),
                );
            }
            continue;
        }
        if endpoint == "checkIn" {
            if path == "/v1/check-ins" {
                push(body.clone());
            }
            continue;
        }
        if path != endpoint {
            continue;
        }
        let (outer, inner, list) = match endpoint {
            "/v1/logs" => ("resourceLogs", "scopeLogs", "logRecords"),
            "/v1/traces" => ("resourceSpans", "scopeSpans", "spans"),
            _ => {
                let key = if endpoint == "/v1/errors" {
                    "errors"
                } else if field == "identify" {
                    "identify"
                } else {
                    "batch"
                };
                body[key].as_array().cloned().unwrap_or_default().into_iter().for_each(&mut push);
                continue;
            }
        };
        for resource in body[outer].as_array().into_iter().flatten() {
            let flat_resource = flatten_attributes(&resource["resource"]["attributes"]);
            for scope in resource[inner].as_array().into_iter().flatten() {
                for record in scope[list].as_array().into_iter().flatten() {
                    let mut record = record.clone();
                    record["attributes"] = flatten_attributes(&record["attributes"]);
                    record["resource"] = flat_resource.clone();
                    if let Some(body) = record["body"]["stringValue"].as_str() {
                        record["body"] = json!(body);
                    }
                    push(record);
                }
            }
        }
    }
    out
}

fn empty(v: Option<&Value>) -> bool {
    match v {
        None | Some(Value::Null) => true,
        Some(Value::String(s)) => s.is_empty(),
        Some(Value::Array(a)) => a.is_empty(),
        Some(Value::Object(o)) => o.is_empty(),
        _ => false,
    }
}

type Labels = HashMap<String, Value>;

fn matches(want: &Value, got: Option<&Value>, labels: &Labels) -> bool {
    match want {
        Value::Null => empty(got),
        Value::String(s) if s == "any" => !empty(got),
        Value::Object(w) if w.len() == 1 && w.contains_key("contains") => {
            got.and_then(Value::as_str).is_some_and(|g| g.contains(w["contains"].as_str().unwrap()))
        }
        Value::Object(w) if w.len() == 1 && w.contains_key("pattern") => {
            let pattern = regex_lite::Regex::new(w["pattern"].as_str().unwrap()).unwrap();
            got.and_then(Value::as_str).is_some_and(|g| pattern.is_match(g))
        }
        Value::Object(w) if w.len() == 1 && w.contains_key("equals") => {
            labels.get(w["equals"].as_str().unwrap()).is_some_and(|label| got == Some(label))
        }
        // Header names compare without case: HTTP/2 and the `http` crate hand them over in lowercase.
        Value::Object(w) => w.iter().all(|(k, v)| {
            let object = got.and_then(Value::as_object);
            let found = object.and_then(|o| {
                o.get(k).or_else(|| o.iter().find(|(name, _)| name.eq_ignore_ascii_case(k)).map(|e| e.1))
            });
            matches(v, found, labels)
        }),
        Value::Array(w) => got
            .and_then(Value::as_array)
            .is_some_and(|g| w.iter().enumerate().all(|(i, v)| matches(v, g.get(i), labels))),
        Value::Int(_) | Value::Float(_) => got.and_then(Value::as_f64) == want.as_f64(),
        other => got == Some(other),
    }
}

/// Where an expectation looks: the items of an endpoint, the check-ins by handle, or the token pings.
fn target(entry: &Value) -> (&str, &str) {
    if entry.get("checkIn").is_some() {
        ("checkIn", "checkIn")
    } else if entry.get("ping").is_some() {
        ("ping", "ping")
    } else {
        (entry["endpoint"].as_str().unwrap(), if entry.get("identify").is_some() { "identify" } else { "item" })
    }
}

fn check(env: &Env, expect: &Value, ordered: bool) -> Result<(), String> {
    let mut labels: Labels = HashMap::new();
    let wire_of = |e: &Value| env.pick(e["client"].as_str()).2.clone();
    let (_, _, default) = env.pick(None);
    let mut after = 0;
    for entry in expect["sent"].as_array().into_iter().flatten() {
        let wire = wire_of(entry);
        let (endpoint, field) = target(entry);
        let candidates = items(&wire, endpoint, field);
        let found = candidates.iter().find(|(at, c)| {
            (!ordered || *at >= after)
                && matches(&entry[field], Some(c), &labels)
                && entry["same"]
                    .as_object()
                    .into_iter()
                    .flatten()
                    .all(|(f, l)| labels.get(l.as_str().unwrap()).is_some_and(|v| c.get(f) == Some(v)))
                && entry["differs"]
                    .as_object()
                    .into_iter()
                    .flatten()
                    .all(|(f, l)| !empty(c.get(f)) && labels.get(l.as_str().unwrap()) != c.get(f))
                && entry["maxTopLevelKeys"].as_object().is_none_or(|m| {
                    let mut keys: Vec<&String> = m["of"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter_map(|f| c[f.as_str().unwrap()].as_object())
                        .flat_map(|o| o.keys())
                        .collect();
                    keys.sort();
                    keys.dedup();
                    keys.len() as u64 <= m["max"].as_u64().unwrap()
                })
        });
        let Some((at, found)) = found else {
            let sent: Vec<Value> = candidates.into_iter().map(|(_, c)| c).collect();
            let sent = Value::Array(sent).to_string();
            return Err(format!("not sent: {entry}\n  sent: {}", &sent[..sent.len().min(2000)]));
        };
        after = at + 1;
        for (f, l) in entry["capture"].as_object().into_iter().flatten() {
            labels.insert(l.as_str().unwrap().to_owned(), found[f.as_str()].clone());
        }
    }
    for entry in expect["notSent"].as_array().into_iter().flatten() {
        let (endpoint, field) = target(entry);
        if items(&wire_of(entry), endpoint, field).iter().any(|(_, c)| matches(&entry[field], Some(c), &labels)) {
            return Err(format!("sent but should not be: {entry}"));
        }
    }
    for secret in expect["neverSent"].as_array().into_iter().flatten() {
        let secret = secret.as_str().unwrap();
        for (_, _, wire) in &env.clients {
            if let Some((body, _)) = wire.raw.lock().unwrap().iter().find(|(body, _)| body.contains(secret)) {
                return Err(format!("{secret:?} was sent: {}", &body[..body.len().min(600)]));
            }
        }
    }
    if expect["strictJson"] == true {
        for (body, _) in default.raw.lock().unwrap().iter().filter(|(body, _)| body.starts_with('{')) {
            let strict = body.parse::<Value>().is_ok() && !body.contains("NaN") && !body.contains("Infinity");
            if !strict {
                return Err(format!("a body is not strict JSON: {}", &body[..body.len().min(300)]));
            }
        }
    }
    if let Some(want) = expect["sideEffects"].as_u64() {
        let ran = SIDE_EFFECTS.load(Ordering::Relaxed) as u64;
        if ran != want {
            return Err(format!("{ran} side effects ran, want {want}"));
        }
    }
    for (endpoint, want) in expect["bodies"].as_object().into_iter().flatten() {
        let requests = default.requests.lock().unwrap();
        let bodies: Vec<&Value> = requests
            .iter()
            .filter(|(p, _, b)| p == endpoint && (!empty(b.get("batch")) || !empty(b.get("errors"))))
            .map(|(.., b)| b)
            .collect();
        if bodies.is_empty() || !bodies.iter().all(|b| matches(want, Some(b), &labels)) {
            return Err(format!("a body to {endpoint} does not match {want}: {bodies:?}"));
        }
    }
    for (endpoint, want) in expect["itemCount"].as_object().into_iter().flatten() {
        let count = items(default, endpoint, "item").len() as u64;
        if Some(count) != want.as_u64() {
            return Err(format!("{count} items to {endpoint}, want {want}"));
        }
    }
    if let Some(want) = expect["first"].as_str() {
        let carries = |b: &Value| {
            ["batch", "identify", "errors", "resourceLogs", "resourceSpans"].iter().any(|k| !empty(b.get(k)))
        };
        let requests = default.requests.lock().unwrap();
        let first = requests.iter().find(|(_, _, b)| carries(b)).map(|(p, ..)| p.as_str());
        if first != Some(want) {
            return Err(format!("the first request with a record went to {first:?}, want {want}"));
        }
    }
    for (endpoint, want) in expect["requests"].as_object().into_iter().flatten() {
        let count = default
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(p, _, b)| {
                p == endpoint
                    && (endpoint.starts_with("/v1/logs")
                        || endpoint.starts_with("/v1/traces")
                        || endpoint.starts_with("/v1/check-ins")
                        || !empty(b.get("batch"))
                        || !empty(b.get("identify"))
                        || !empty(b.get("errors")))
            })
            .count();
        if count as u64 != want.as_u64().unwrap() {
            return Err(format!("{count} requests to {endpoint}, want {want}"));
        }
    }
    for (message, want) in expect["errorCount"].as_object().into_iter().flatten() {
        let count = items(default, "/v1/errors", "item")
            .iter()
            .filter(|(_, e)| e["exceptions"][0]["value"] == message.as_str())
            .count();
        if count as u64 != want.as_u64().unwrap() {
            return Err(format!("{count} errors {message:?}, want {want}"));
        }
    }
    let discarded: Vec<Value> = default
        .requests
        .lock()
        .unwrap()
        .iter()
        .flat_map(|(_, _, b)| b["client_report"]["discarded"].as_array().cloned().unwrap_or_default())
        .collect();
    for want in expect["report"].as_array().into_iter().flatten() {
        let same = |d: &&Value| d["reason"] == want["reason"] && d["category"] == want["category"];
        let total: u64 = discarded.iter().filter(same).map(|d| d["quantity"].as_u64().unwrap()).sum();
        let counted = match want["quantity"].as_u64() {
            Some(quantity) => {
                total == quantity || discarded.iter().filter(same).any(|d| d["quantity"] == want["quantity"])
            }
            None => total > 0,
        };
        if !counted {
            return Err(format!("report {want} missing; reported {}", Value::Array(discarded.clone())));
        }
    }
    let level = |name: &str| match name {
        "warn" => Level::Warn,
        "error" => Level::Error,
        _ => Level::Info,
    };
    match &expect["logged"] {
        Value::Array(levels) => {
            for l in levels {
                if !default.logged.lock().unwrap().contains(&level(l.as_str().unwrap())) {
                    return Err(format!("nothing logged at {l}"));
                }
            }
        }
        Value::Object(o) => {
            let count =
                default.logged.lock().unwrap().iter().filter(|l| **l == level(o["level"].as_str().unwrap())).count();
            if count as u64 != o["count"].as_u64().unwrap() {
                return Err(format!("{count} lines at {}, want {}", o["level"], o["count"]));
            }
        }
        _ => {}
    }
    if let Some(want) = expect["spanCount"].as_u64() {
        let count = items(default, "/v1/traces", "item").len() as u64;
        if count != want {
            return Err(format!("{count} spans, want {want}"));
        }
    }
    for want in expect["hostRequests"].as_array().into_iter().flatten() {
        let host = default.host.lock().unwrap();
        let found = host.iter().any(|(url, headers)| {
            want["url"] == url.as_str()
                && want["headers"].as_object().into_iter().flatten().all(|(name, pattern)| {
                    let got = headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| json!(v));
                    matches(pattern, got.as_ref(), &labels)
                })
        });
        if !found {
            return Err(format!("host request {want} not made; made {:?}", *host));
        }
    }
    Ok(())
}

#[test]
fn fixtures() {
    let manifest: Value = include_str!("../tasalio-spec.json").parse().unwrap();
    let capabilities: Vec<&str> =
        manifest["capabilities"].as_array().unwrap().iter().map(|c| c.as_str().unwrap()).collect();
    let skipped = manifest["skipped"].as_object().unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let (mut passed, mut failed, mut seen) = (0, Vec::new(), Vec::new());
    for file in ["scenarios", "otlp", "heartbeats", "config", "hostile", "redaction"] {
        let fixture: Value = std::fs::read_to_string(format!("spec/fixtures/{file}.json")).unwrap().parse().unwrap();
        let cases = fixture.get("scenarios").or(fixture.get("cases")).unwrap().as_array().unwrap();
        for case in cases {
            let name = case["name"].as_str().unwrap();
            seen.push(name.to_owned());
            let only = std::env::var("FIXTURE").unwrap_or_default();
            if !capabilities.contains(&case["capability"].as_str().unwrap())
                || skipped.contains_key(name)
                || !name.contains(&only)
            {
                continue;
            }
            if !only.is_empty() {
                eprintln!("running {name}");
            }
            let started = Instant::now();
            let result = runtime.block_on(run_case(case, file == "heartbeats"));
            if started.elapsed() > Duration::from_secs(1) {
                eprintln!("slow: {name} took {:?}", started.elapsed());
            }
            match result {
                Ok(()) => passed += 1,
                Err(e) => failed.push(format!("{file}: {name}: {e}")),
            }
        }
    }
    let stacks: Value = std::fs::read_to_string("spec/fixtures/stacks.json").unwrap().parse().unwrap();
    seen.extend(stacks["cases"].as_array().unwrap().iter().map(|c| c["name"].as_str().unwrap().to_owned()));
    for name in skipped.keys() {
        assert!(seen.contains(name), "skipped case {name:?} is not a fixture case");
    }
    eprintln!("fixtures: {passed} passed, {} failed, {} skipped", failed.len(), skipped.len());
    assert!(failed.is_empty(), "\n{}", failed.join("\n"));
}
