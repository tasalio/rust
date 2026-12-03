//! Runs the spec's fixtures (`spec/fixtures`) against the public API with a scripted transport,
//! asserting only on what is sent. Capabilities and skips come from `tasalio-spec.json`.

use axum::body::Body;
use flate2::read::GzDecoder;
use serde::ser::{Error as _, Serialize, Serializer};
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::future::{Future, poll_fn};
use std::io::Read;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::{Duration, Instant};
use tasalio::{CallOptions, CheckIn, Client, HttpRequest, HttpResponse, Level, Options};
use tracing_subscriber::layer::SubscriberExt;

type Fut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

type HostRequest = (String, Vec<(String, String)>);

#[derive(Default)]
struct Wire {
    requests: Mutex<Vec<(String, String, Value)>>,
    script: Mutex<Vec<Value>>,
    config: Mutex<Option<(u16, Value)>>,
    logged: Mutex<Vec<Level>>,
    host: Mutex<Vec<HostRequest>>,
    unreachable: AtomicBool,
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

fn transport(wire: Arc<Wire>) -> tasalio::Transport {
    Arc::new(move |req: HttpRequest| {
        if wire.unreachable.load(Ordering::Relaxed) {
            std::thread::sleep(req.timeout);
            return HttpResponse::default();
        }
        let url = req.url.trim_start_matches("http://ingest.test").to_owned();
        let (path, query) =
            url.split_once('?').map_or((url.clone(), String::new()), |(p, q)| (p.to_owned(), q.to_owned()));
        if path == "/v1/config" {
            return match wire.config.lock().unwrap().clone() {
                Some((status, body)) => respond(status, &body, &Value::Null),
                None => respond(404, &json!({"error": "not_found"}), &Value::Null),
            };
        }
        let mut raw = req.body.clone();
        if req.headers.iter().any(|(k, v)| k.eq_ignore_ascii_case("content-encoding") && v == "gzip") {
            let mut out = Vec::new();
            GzDecoder::new(&req.body[..]).read_to_end(&mut out).unwrap();
            raw = out;
        }
        let body =
            serde_json::from_slice(&raw).unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&raw).into_owned()));
        wire.requests.lock().unwrap().push((path.clone(), query, body.clone()));
        let mut script = wire.script.lock().unwrap();
        if let Some(i) = script.iter().position(|r| r["endpoint"].as_str().is_none_or(|e| e == path)) {
            let r = script.remove(i);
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
        if path.starts_with("/v1/check-ins/") {
            return respond(200, &json!({"ok": true}), &Value::Null);
        }
        let n = body["batch"].as_array().map_or(0, Vec::len) + body["errors"].as_array().map_or(0, Vec::len);
        respond(202, &json!({"received": n, "rejected": 0, "errors": []}), &Value::Null)
    })
}

/// Arguments that serialise the hostile way: a serialiser that fails, values JSON has no form for.
#[derive(Clone)]
enum Data {
    Plain(Value),
    Map(Vec<(String, Data)>),
    Throwing,
    NoJson,
}

impl Serialize for Data {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Data::Plain(v) => v.serialize(s),
            Data::Map(entries) => s.collect_map(entries.iter().map(|(k, v)| (k, v))),
            Data::Throwing => Err(S::Error::custom("this accessor throws")),
            Data::NoJson => (f64::NAN, f64::INFINITY, f64::NEG_INFINITY).serialize(s),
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
    CallOptions {
        user_id: v["userId"].as_str().map(str::to_owned),
        device_id: v["deviceId"].as_str().map(str::to_owned),
        handled: v["handled"].as_bool(),
        context: v.get("context").cloned().map(|c| serde_json::to_value(data(&c)).unwrap_or(Value::Null)),
        ..CallOptions::default()
    }
}

#[derive(Clone)]
struct Env {
    clients: Vec<(String, Client, Arc<Wire>)>,
    closing: Arc<Mutex<Option<std::thread::JoinHandle<bool>>>>,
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

fn ret(v: impl Into<Value>) -> Result<Outcome, String> {
    Ok(Outcome { ret: v.into(), thrown: None })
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
            let absent = ["page", "registerOnce", "addPendingWork", "flushIfServerless"];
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
            if let Some(limit) = step["withinMs"].as_u64() {
                if started.elapsed() > Duration::from_millis(limit) {
                    return Err(format!("{} took {:?}", step["do"], started.elapsed()));
                }
            }
            if let Some(expected) = step.get("returns") {
                if out.ret != *expected || out.thrown.is_some() {
                    return Err(format!(
                        "{} returned {} (thrown {:?}), want {expected}",
                        step["do"], out.ret, out.thrown
                    ));
                }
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
            "flush" => return ret(client.flush(Some(Duration::from_secs(3)))),
            "close" if step["await"] == json!(false) => {
                let c = client.clone();
                *env.closing.lock().unwrap() = Some(std::thread::spawn(move || c.close(None)));
                std::thread::sleep(Duration::from_millis(50));
            }
            "close" => return ret(client.close(None)),
            "awaitClose" => return ret(env.closing.lock().unwrap().take().unwrap().join().unwrap()),
            "withScope" if !args.is_empty() => {}
            "withScope" => return Ok(from_flow(client.with_scope_async(run(env, nested(step))).await?)),
            "enterScope" if !args.is_empty() => {}
            "enterScope" => return Ok(from_flow(client.enter_scope_async(run(env, nested(step))).await?)),
            "captureMessage" => {
                let call = call_options(&arg(1));
                return ret(client
                    .capture_message_with(&text(&arg(0)), Level::Error, &call)
                    .map_or(Value::Null, Value::from));
            }
            "captureException" => {
                let call = call_options(&arg(1));
                return ret(client.capture_error_with(&error_arg(&arg(0)), &call).map_or(Value::Null, Value::from));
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
                return Ok(from_flow(client.start_span_async(&text(&arg(0)), run(env, nested(step))).await?));
            }
            "hostFetch" => {
                let url = text(&arg(0));
                let out = client.outgoing("GET", &url);
                let headers = out.headers().iter().map(|(k, v)| (k.to_string(), v.clone())).collect();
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
                    Value::Number(n) => CheckIn::Exit(n.as_u64().unwrap_or(1) as u8),
                    s if s == "start" => CheckIn::Start,
                    s if s == "fail" => CheckIn::Fail,
                    _ => CheckIn::Ok,
                };
                client.check_in(&text(&arg(0)), status, None);
                client.flush(Some(Duration::from_secs(3)));
            }
            level @ ("logger.info" | "logger.warn" | "logger.error") => {
                let attrs = arg(1);
                if let Some(exception) = attrs.get("exception") {
                    let err = error_arg(exception);
                    let message = text(&arg(0));
                    let subscriber = tracing_subscriber::registry().with(tasalio::tracing::layer(client));
                    tracing::subscriber::with_default(subscriber, || {
                        tracing::error!(exception = &err as &dyn std::error::Error, "{message}");
                    });
                } else {
                    let level = match level {
                        "logger.info" => Level::Info,
                        "logger.warn" => Level::Warn,
                        _ => Level::Error,
                    };
                    client.log(level, &text(&arg(0)), data(&attrs));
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
    let mut o = Options {
        key: Some("tsl_sk_test".into()),
        host: Some("http://ingest.test".into()),
        flush_interval_ms: 60_000,
        transport: Some(transport(wire.clone())),
        logger: Some(Arc::new(move |level, _message: &str| logged.logged.lock().unwrap().push(level))),
        ..Options::default()
    };
    if script {
        *wire.script.lock().unwrap() = case["respond"].as_array().cloned().unwrap_or_default();
        if !case["config"].is_null() || !case["configStatus"].is_null() {
            *wire.config.lock().unwrap() = Some((
                case["configStatus"].as_u64().unwrap_or(200) as u16,
                serde_json::from_str(&case["config"].to_string().replace("\"$lib\"", "\"tasalio-rust\"")).unwrap(),
            ));
        }
    }
    for (key, value) in given.as_object().into_iter().flatten() {
        let all_throw = value == "allThrow";
        match key.as_str() {
            "release" => o.release = value.as_str().map(str::to_owned),
            "environment" => o.environment = value.as_str().map(str::to_owned),
            "service" => o.service = value.as_str().map(str::to_owned),
            "enabled" => o.enabled = value.as_bool(),
            "key" => o.key = value.as_str().map(str::to_owned),
            "traces" => o.traces = value.as_bool().unwrap(),
            "tracesSampleRate" => o.traces_sample_rate = value.as_f64(),
            "eventSampleRate" => o.event_sample_rate = value.as_f64(),
            "shutdownTimeoutMs" => o.shutdown_timeout_ms = value.as_u64().unwrap(),
            "tracePropagationTargets" => {
                o.trace_propagation_targets = value.as_array().unwrap().iter().map(text).collect()
            }
            "ignoreErrors" => o.ignore_errors = vec![String::new()],
            "redactedKeys" => o.redacted_keys = vec![String::new()],
            "initialScope" => {
                o.tags = value["tags"].as_object().into_iter().flatten().map(|(k, v)| (k.clone(), text(v))).collect()
            }
            "hooks" if value == "poisonProperty" => {
                o.before_track =
                    Some(Arc::new(
                        |event: Value| {
                            if event["name"] == "poison" { Some(json!("not a record")) } else { Some(event) }
                        },
                    ))
            }
            "hooks" if all_throw => {
                let throws: tasalio::Hook = Arc::new(|_| panic!("hook throws"));
                o.before_send = Some(throws.clone());
                o.before_track = Some(throws.clone());
                o.before_breadcrumb = Some(throws.clone());
                o.before_send_log = Some(throws.clone());
                o.before_send_span = Some(throws);
            }
            "logger" => o.logger = Some(Arc::new(|_, _: &str| panic!("logger throws"))),
            "transport" => o.transport = Some(Arc::new(|_| panic!("transport throws"))),
            "onError" => {}
            "$runtime" if value == "unreachableHost" => wire.unreachable.store(true, Ordering::Relaxed),
            other => return Err(format!("the runner has no option {other:?}")),
        }
    }
    Ok(o)
}

async fn run_case(case: &Value) -> Result<(), String> {
    if case["options"].is_string() {
        return Err("options must be an object".into());
    }
    let names: Vec<String> =
        case["clients"].as_array().map_or_else(|| vec!["default".into()], |a| a.iter().map(text).collect());
    let mut clients = Vec::new();
    for (i, name) in names.iter().enumerate() {
        let wire = Arc::new(Wire::default());
        let client = Client::new(options(case, &wire, i == 0)?);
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
    let env = Env { clients, closing: Arc::default() };
    match run(&env, case["steps"].as_array().map_or(&[], Vec::as_slice)).await? {
        Flow::Throw(m) => return Err(format!("a step threw {m:?}")),
        Flow::Value(_) | Flow::Done => {}
    }
    for (_, client, _) in &env.clients {
        client.flush(Some(Duration::from_secs(3)));
    }
    check(&env, &case["expect"])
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

fn items(wire: &Wire, endpoint: &str, field: &str) -> Vec<Value> {
    let mut out = Vec::new();
    for (path, query, body) in wire.requests.lock().unwrap().iter() {
        if endpoint == "checkIn" {
            if let Some(rest) = path.strip_prefix("/v1/check-ins/") {
                let (token, signal) = rest.split_once('/').unwrap_or((rest, ""));
                let rid = query.strip_prefix("rid=").unwrap_or("");
                out.push(json!({ "token": token, "signal": signal, "rid": rid, "body": body }));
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
                out.extend(body[key].as_array().cloned().unwrap_or_default());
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
                    out.push(record);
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

fn matches(want: &Value, got: Option<&Value>) -> bool {
    match want {
        Value::Null => empty(got),
        Value::String(s) if s == "any" => !empty(got),
        Value::Object(w) if w.len() == 1 && w.contains_key("contains") => {
            got.and_then(Value::as_str).is_some_and(|g| g.contains(w["contains"].as_str().unwrap()))
        }
        Value::Object(w) => w.iter().all(|(k, v)| matches(v, got.and_then(|g| g.get(k)))),
        Value::Array(w) => {
            got.and_then(Value::as_array).is_some_and(|g| w.iter().enumerate().all(|(i, v)| matches(v, g.get(i))))
        }
        Value::Number(n) => got.and_then(Value::as_f64) == n.as_f64(),
        other => got == Some(other),
    }
}

fn check(env: &Env, expect: &Value) -> Result<(), String> {
    let mut labels: HashMap<String, Value> = HashMap::new();
    let wire_of = |e: &Value| env.pick(e["client"].as_str()).2.clone();
    let (_, _, default) = env.pick(None);
    for entry in expect["sent"].as_array().into_iter().flatten() {
        let wire = wire_of(entry);
        let (endpoint, field) = if entry.get("checkIn").is_some() {
            ("checkIn", "checkIn")
        } else {
            (entry["endpoint"].as_str().unwrap(), if entry.get("identify").is_some() { "identify" } else { "item" })
        };
        let candidates = items(&wire, endpoint, field);
        let found = candidates.iter().find(|c| {
            matches(&entry[field], Some(c))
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
        let Some(found) = found else { return Err(format!("not sent: {entry}\n  sent: {}", Value::Array(candidates))) };
        for (f, l) in entry["capture"].as_object().into_iter().flatten() {
            labels.insert(l.as_str().unwrap().to_owned(), found[f].clone());
        }
    }
    for entry in expect["notSent"].as_array().into_iter().flatten() {
        let field = if entry.get("identify").is_some() { "identify" } else { "item" };
        if items(&wire_of(entry), entry["endpoint"].as_str().unwrap(), field)
            .iter()
            .any(|c| matches(&entry[field], Some(c)))
        {
            return Err(format!("sent but should not be: {entry}"));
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
        let count =
            items(default, "/v1/errors", "item").iter().filter(|e| e["exceptions"][0]["value"] == *message).count();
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
        if !discarded.iter().filter(same).any(|d| d["quantity"] == want["quantity"])
            && Some(total) != want["quantity"].as_u64()
        {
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
            want["url"] == *url
                && want["headers"].as_object().into_iter().flatten().all(|(name, pattern)| {
                    let got = headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| json!(v));
                    matches(pattern, got.as_ref())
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
    let manifest: Value = serde_json::from_str(include_str!("../tasalio-spec.json")).unwrap();
    let capabilities: Vec<&str> =
        manifest["capabilities"].as_array().unwrap().iter().map(|c| c.as_str().unwrap()).collect();
    let skipped = manifest["skipped"].as_object().unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let (mut passed, mut failed, mut seen) = (0, Vec::new(), Vec::new());
    for file in ["scenarios", "otlp", "heartbeats", "config", "hostile"] {
        let fixture: Value =
            serde_json::from_str(&std::fs::read_to_string(format!("spec/fixtures/{file}.json")).unwrap()).unwrap();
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
            let result = runtime.block_on(run_case(case));
            if started.elapsed() > Duration::from_secs(1) {
                eprintln!("slow: {name} took {:?}", started.elapsed());
            }
            match result {
                Ok(()) => passed += 1,
                Err(e) => failed.push(format!("{file}: {name}: {e}")),
            }
        }
    }
    let stacks: Value = serde_json::from_str(&std::fs::read_to_string("spec/fixtures/stacks.json").unwrap()).unwrap();
    seen.extend(stacks["cases"].as_array().unwrap().iter().map(|c| c["name"].as_str().unwrap().to_owned()));
    for name in skipped.keys() {
        assert!(seen.contains(name), "skipped case {name:?} is not a fixture case");
    }
    eprintln!("fixtures: {passed} passed, {} failed, {} skipped", failed.len(), skipped.len());
    assert!(failed.is_empty(), "\n{}", failed.join("\n"));
}
