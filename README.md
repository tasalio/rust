<!-- tasalio:header -->
<p align="center">
  <a href="https://tasalio.com" target="_blank">
    <picture>
      <source srcset="https://raw.githubusercontent.com/tasalio/spec/main/readme/assets/logo-white.svg" media="(prefers-color-scheme: dark)" />
      <img src="https://raw.githubusercontent.com/tasalio/spec/main/readme/assets/logo.svg" alt="Tasalio" width="260" />
    </picture>
  </a>
</p>
<p align="center">Your whole product, run from your coding agent.</p>
<p align="center">
  <a href="https://github.com/tasalio/rust/actions/workflows/ci.yml"><img src="https://github.com/tasalio/rust/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
  <a href="https://github.com/tasalio/rust/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-MIT-0E9F5B" alt="MIT licence" /></a>
</p>

# What's Tasalio?

Tasalio is error tracking, session replay, logs, traces, product and web analytics, and uptime checks in one place, built for your coding agent to read and act on. Claude Code, Cursor or Codex connects to the [Tasalio MCP server](https://tasalio.com/docs/mcp), reads the errors, sessions, logs, traces and events of the same users, and writes the fix. After the release, Tasalio checks whether the error came back. Hosted in Gravelines, France.

<p align="center">
  <img src="https://raw.githubusercontent.com/tasalio/spec/main/readme/assets/errors.png" width="270" alt="An error with the line that broke" />
  <img src="https://raw.githubusercontent.com/tasalio/spec/main/readme/assets/logs.png" width="270" alt="Logs" />
  <img src="https://raw.githubusercontent.com/tasalio/spec/main/readme/assets/traces.png" width="270" alt="Traces" />
  <img src="https://raw.githubusercontent.com/tasalio/spec/main/readme/assets/web-analytics.png" width="270" alt="Web analytics" />
  <img src="https://raw.githubusercontent.com/tasalio/spec/main/readme/assets/overview.png" width="270" alt="A project at a glance" />
</p>

## Official Tasalio SDKs

- [JavaScript](https://github.com/tasalio/js): browser, React, Vue, Angular, Node.js, Next.js, Nuxt, SvelteKit, Astro, TanStack Start, React Router, Bun, Deno, Cloudflare Workers
- [React Native and Expo](https://github.com/tasalio/js/tree/main/packages/react-native): iOS, Android and the web
- [PHP](https://github.com/tasalio/php): Laravel, Symfony, plain PHP
- [Python](https://github.com/tasalio/python): Django, FastAPI, Flask, Celery
- [Ruby](https://github.com/tasalio/ruby): Rails, Sidekiq, Sinatra
- [Go](https://github.com/tasalio/go): net/http, Chi, Gin, Echo, Fiber
- [Rust](https://github.com/tasalio/rust): Axum, Actix, tower, tracing
- [Flutter](https://github.com/tasalio/flutter): iOS, Android, web and desktop
- [CLI and bundler plugins](https://github.com/tasalio/cli): Vite, webpack, Rollup, esbuild, Rspack, Turbopack, Metro
- [Coding agents](https://github.com/tasalio/agent): Claude Code, Cursor, Codex

# Official Tasalio SDK for Rust
<!-- /tasalio:header -->

Errors, events, logs, traces and heartbeats from Rust services, sent to [Tasalio](https://tasalio.com).

```sh
cargo add tasalio --features axum,tracing
cargo add reqwest@0.13   # only when your app has no reqwest yet
```

The SDK sends through your app's `reqwest` and brings no TLS of its own. It is built against the
0.13 line, so that is the one to have; the `hyper` feature needs no reqwest at all.

```rust,no_run
fn main() {
    let tasalio = tasalio::init(
        tasalio::Options::new()
            .key("tsl_sk_...") // or TASALIO_KEY
            .release(tasalio::release!()),
    );

    tasalio.track("signed_up", tasalio::json!({ "plan": "pro" }));
    if let Err(err) = "x".parse::<u32>() {
        tasalio.capture_error(&err);
    }
} // the guard closes the client here and sends what is queued
```

`init` installs the panic hook and returns a guard: keep it alive for the life of `main`. Anywhere
else, `tasalio::client()` returns the client of the current request, or the global one. A second
`init` warns and returns the first client, in a guard that closes nothing; once that client is
closed, `init` builds a new one.

Use the secret key (`tsl_sk_`). With the public key (`tsl_pk_`) only events and errors are sent, and
logs and traces stay off. Without a key the SDK logs one error and does nothing.

## Features

| Feature | What it adds |
|---|---|
| `reqwest` (default) | Sends with your app's reqwest, its blocking client on the SDK's own thread |
| `hyper` | `hyper::transport(client)`: sends with your app's hyper client and connector |
| `axum`, `tower` | `tower::TasalioLayer`: a scope and a SERVER span per request; axum's matched route |
| `actix` | `actix::Tasalio` middleware: the same for actix-web, and 5xx errors captured |
| `tracing` | `tracing::layer(&client)`: events become OTLP logs and breadcrumbs, spans become traces; an `ERROR` event with an `error` field also becomes an error |
| `anyhow`, `eyre` | `capture_anyhow`, `capture_eyre`, with the backtrace those errors carry |
| `reqwest-middleware` | `reqwest::TasalioMiddleware`: CLIENT spans and `traceparent`/`baggage` on outgoing calls; a `traceparent` the app set is kept, and its `baggage` gains the identity once |
| `tokio-cron-scheduler` | `scheduler::job(&client, schedule, handle, run)` and `scheduler::every(&client, interval, handle, run)`: a job that checks in under its handle and sends its schedule |

Besides the integrations you turn on, the crate has one dependency: `flate2`, the rust-lang
team's gzip, for request bodies. It is pure Rust and brings `miniz_oxide` and `crc32fast`. HTTP goes
through the client your app already has, so TLS, proxies and certificates are your app's choice
too. Values are built with `tasalio::json!`; every method that takes properties accepts anything
`tasalio::ToJson` (`Value`, strings, numbers, `Option`, `Vec`, maps with string keys).

### Sending: reqwest or hyper

- **reqwest** (the default) uses the reqwest your app depends on. An app without reqwest adds
  `reqwest = "0.13"`, whose default features bring TLS. If reqwest has no TLS feature, the SDK logs
  one error naming the fix and sends nothing. To use your own settings (root certificates, a
  proxy, timeouts), hand the SDK a function that builds the client; it runs on the SDK's thread, so
  it is fine to call from async code:

  ```rust,ignore
  let options = tasalio::Options::new().reqwest_client(move || {
      reqwest::blocking::Client::builder()
          .add_root_certificate(corporate_ca.clone())
          .redirect(reqwest::redirect::Policy::none())
          .build()
  });
  ```

  Default headers and cookies set on that client go to Tasalio too, so build one for the SDK.
- **hyper**, for apps on bare hyper. Turn off default features and hand the SDK a client on your
  connector. Requests run on a small runtime of the SDK's own, so they never wait on yours, and the
  transport can be made inside or outside a Tokio runtime:

  ```rust,ignore
  let http = hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new()).build(https_connector);
  let _tasalio = tasalio::init(tasalio::Options::new().transport(tasalio::hyper::transport(http)));
  ```
- Neither: `Options::transport` takes your own function from `HttpRequest` to `HttpResponse`.

**Proxies.** reqwest reads `HTTPS_PROXY`, `HTTP_PROXY` and `NO_PROXY` (tested in `tests/proxy.rs`).
**Certificates.** reqwest 0.13 checks certificates against the system's trust store, with its
`rustls` feature (the default) and with `native-tls` alike. An image without one, such as `scratch`,
needs the CA bundle: copy `/etc/ssl/certs/ca-certificates.crt` into it, or give the client your own
roots with `tls_certs_only` in `reqwest_client`.

## Axum

```rust,ignore
use tracing_subscriber::prelude::*;

#[tokio::main]
async fn main() {
    let tasalio = tasalio::init(tasalio::Options::new());
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer())
        .with(tasalio::tracing::layer(&tasalio))
        .init();

    let app = axum::Router::new()
        .route("/users/{id}", axum::routing::get(user))
        .layer(tasalio::tower::TasalioLayer::new(&tasalio));
    let listener = tokio::net::TcpListener::bind("0.0.0.0:3000").await.unwrap();
    axum::serve(listener, app).await.unwrap();
}

async fn user(axum::extract::Path(id): axum::extract::Path<String>) -> String {
    tasalio::client().set_user(Some(&id));
    id
}
```

Each request gets its own scope: user, tags and breadcrumbs set in a handler stay with that request.
The layer reads `traceparent` and `baggage` (`tasalio.device_id`, `tasalio.session_id`), then the
`tsl_did` and `tsl_ses` cookies, so a visitor's device and session from the browser SDK reach your
server's errors and events. A panic in a handler is reported unhandled; a 5xx answer marks the span
as an error, and one that no error reported in the request explains is reported as `HttpError`. Of the request's headers only `accept`, `accept-language`, `content-length`,
`content-type`, `host`, `referer` and `user-agent` are sent, unless `send_default_pii` is on. The
path is sent as its route (`/users/{id}`); without one, ids, emails and token-like segments become
`*`. Outgoing URLs lose their userinfo and query, and are reduced the same way. The layer works inside or outside `tower_http::trace::TraceLayer`.

## Actix

```rust,ignore
#[actix_web::main]
async fn main() -> std::io::Result<()> {
    let tasalio = tasalio::init(tasalio::Options::new());
    let client = tasalio.0.clone();
    actix_web::HttpServer::new(move || {
        actix_web::App::new()
            .wrap(tasalio::actix::Tasalio::new(&client))
            .route("/users/{id}", actix_web::web::get().to(user))
    })
    .bind(("0.0.0.0", 8080))?
    .run()
    .await
}
```

An error a handler returns that becomes a 5xx is reported with mechanism `framework`.

## tracing

`tasalio::tracing::layer(&client)` turns events at `INFO` and above into logs and breadcrumbs, and
keeps spans of every level, so `DEBUG` spans for queries come along when your filter lets them
through. To send less, filter that layer alone:

```rust,ignore
use tracing_subscriber::{filter::LevelFilter, prelude::*};
tracing_subscriber::registry()
    .with(tasalio::tracing::layer(&tasalio).with_filter(LevelFilter::WARN))
    .init();
```

When logs leave another way, such as JSON on stdout and a log shipper, keep spans and errors only
with `layer(&tasalio).logs(false).breadcrumbs(false)`, and put `client.trace_ids()` on each line so
it links to its trace.

As in `tracing-opentelemetry`, `otel.name` names the span, `otel.kind` sets its kind (`server`,
`client`, `producer`, `consumer`) and `otel.status_code` its status (`OK`, `ERROR`); each can be
recorded later:

```rust,ignore
let span = tracing::info_span!("request", otel.name = %format!("GET {route}"), otel.kind = "server", otel.status_code = tracing::field::Empty);
span.record("otel.status_code", "ERROR");
```

Spans from `start_span` and `outgoing` inside an entered `tracing` span are its children.
`start_span_with(name, attributes, f)` adds attributes, which `traces_sampler` sees on a root span.
Spans in an unsampled trace cost only their ids. Events from the SDK's own threads (hyper and
reqwest log there) are never sent back.

## Spawned tasks

The scope follows the request's future. To carry it into work you spawn, wrap the future:

```rust,ignore
tokio::spawn(tasalio::bind(async move { send_receipt().await }));
```

Outside a request, `client.enter_scope(|| ..)` (or `enter_scope_async`) starts a fresh scope and
trace for one unit of work, such as a queue message. To carry the request's trace and identity
(device, session and user) into a job, store `client.propagation_headers()` with it and run the job
in `continue_from_headers`:

```rust,ignore
let headers: Vec<(String, String)> =
    tasalio.propagation_headers().into_iter().map(|(k, v)| (k.to_owned(), v)).collect();
queue.push(Job { headers, ..job });
// in the worker
let headers = std::mem::take(&mut job.headers);
let headers = headers.iter().map(|(k, v)| (k.as_str(), v.as_str()));
tasalio.continue_from_headers_async(headers, async move { run(job).await }).await;
```

`traceparent()` and `continue_trace` carry the trace alone.

Create spans for the job inside the future, as `async move { .. }` does, so they start in the
continued trace.

## Errors and panics

`capture_error` takes any `std::error::Error` and sends its `source()` chain. An `io::Error` is
named by its kind (`NotFound`) or the error it wraps. Panics always carry their stack, anyhow and
eyre errors carry the backtrace they captured (`RUST_BACKTRACE=1` or `RUST_LIB_BACKTRACE=1`), and
`capture_error`, `capture_message` and tracing errors carry one when `attach_stacktrace(true)` is
set. Stacks are resolved on the SDK's thread, after sampling and de-duplication, so a dropped error
costs nothing.

The panic hook reports a panic as `fatal` and unhandled, then waits up to `shutdown_timeout_ms`
for it to be sent, since the process may be about to end. Panics on the SDK's own threads are not
reported. Turn the hook off with `default_integrations(false)`.

Release builds report function names; for file and line too, keep line tables, which cost little:

```toml
[profile.release]
debug = "line-tables-only"
```

Uploading debug files for symbolication is not supported: frames resolve on the machine that
crashed.

## Users and events

```rust,no_run
let tasalio = tasalio::client();
tasalio.identify("42", tasalio::json!({ "plan": "pro" }), tasalio::json!({ "first_seen": "2026-12-03" }));
tasalio.track("invoice_paid", tasalio::json!({ "amount": 120 }));
tasalio.track_with("invoice_paid", (), &tasalio::CallOptions::new().user_id("43"));
tasalio.set_tag("region", "eu");
tasalio.reset(); // on logout: forgets the user, keeps the device
```

Consent is collected in the browser (SPEC lists `consent` as a client option); this crate runs on
your server and has no consent switch.

## Heartbeats

```rust,ignore
use tasalio::Monitor;

// a plain loop
loop {
    tasalio.heartbeat("rebuild-index", async { rebuild_index().await }).await?;
    tokio::time::sleep(Duration::from_secs(3600)).await;
}

// a job that creates its own heartbeat and keeps its schedule up to date
let nightly = Monitor::schedule("0 3 * * *").timezone("Europe/Amsterdam").grace(10);
tasalio.heartbeat_monitor("nightly-sync", &nightly, sync()).await?;

// tokio-cron-scheduler (feature `tokio-cron-scheduler`): only the jobs you name check in
let job = tasalio::scheduler::job(&tasalio, "0 0 3 * * *", "nightly-sync", || async { sync().await })?;
scheduler.add(job).await?;
let job = tasalio::scheduler::every(&tasalio, Duration::from_secs(3600), "hourly-export", || async { export().await })?;
scheduler.add(job).await?;

// a worker with no runs to report: a ping a minute for as long as the loop turns
let alive = tasalio.start_heartbeat("queue-worker", None);
loop {
    work().await;
    alive.tick();
}
```

A heartbeat is named by its handle (`nightly-sync`: lowercase letters, digits, `-` and `_`) and
sent with the project's secret key; a check-in for a handle Tasalio has not seen creates the
heartbeat, on the schedule its `Monitor` gives. `heartbeat` (and `with_heartbeat` for blocking
jobs) checks in start, then ok or fail with the job's error, which is captured once and linked to
the run; a job that panics or is dropped checks in fail. `check_in` sends one signal yourself, and
`check_in_with` adds a duration, the run's output (its last 10,000 bytes, redacted) or a monitor.
For a child process pass `status.into()`: exit code 0 is ok, 1 to 255 a fail with that code, and a
kill by signal or a code outside that range a plain fail.

Check-ins never make the job wait. They are sent in order, each tried up to three times; a `404`
means the heartbeat is gone and nothing more is sent for it. At most 100 wait at once. Nothing is
sent while `environment` is `development`, `dev`, `local`, `test` or `testing`, unless
`heartbeats(true)`. A 32-character token from Tasalio still works where a handle does, and is its
only credential: a ping by token carries no key.

## Flush and close

`flush(timeout)` waits until what is queued is sent and returns `true` when all of it was accepted.
`close(timeout)` does the same, then refuses new work; the guard calls it on drop. In async code
await `flush_async(timeout)`: it starts sending at the call and blocks no thread of the runtime.
In serverless functions (AWS Lambda), `tasalio.flush_async(None).await` before the handler
returns. Called from a `before_*` hook, the logger or the transport, `flush` and `close` return
`false` at once.

On Linux, macOS and FreeBSD `init` also flushes on `SIGTERM` and `SIGINT`, within
`shutdown_timeout_ms`, and then lets the signal end the process as it would have (exit status 143
for `SIGTERM`). It installs nothing over a handler your app already has, and does nothing once your
app installs its own later (`tokio::signal`, `ctrlc`): call `close` from that handler. Turn it off
with `handle_signals(false)`. `std::process::exit` skips destructors, so call
`tasalio.close(None)` before it. On Linux a forked child starts its own sender with an empty
queue, and the parent keeps its own. On macOS a threaded process cannot safely go on after `fork`
without `exec`, with or without the SDK.

## Redaction

The SDK filters before anything is queued, after your `before_*` hooks have run. A value under a
sensitive key (`password`, `token`, `api_key`, `AWSSecretKey` and the rest of the built-in list,
plus `redacted_keys`) becomes `[Filtered]`. Every string is searched for secrets by shape: bearer
and basic credentials, URLs with a password, private keys, JSON web tokens, cloud and payment
keys, card numbers and IBANs that pass their checksum. That covers error messages, source lines,
breadcrumbs, properties, traits, tags, context, span names and attributes, log bodies and
attributes, and heartbeat output. Your Tasalio key, `redact_values`, and the value of every
environment variable with a sensitive name are removed wherever they appear. Request bodies,
function arguments and local variables are never sent.

## Options

Every option has a default. `TASALIO_KEY`, `TASALIO_HOST`, `TASALIO_ENABLED`, `TASALIO_DEBUG`,
`TASALIO_RELEASE`, `TASALIO_ENVIRONMENT`, `TASALIO_SERVICE`, `TASALIO_TRACES_SAMPLE_RATE`,
`TASALIO_LOG_LEVEL`, `TASALIO_MAX_LOGS_PER_SECOND`, `TASALIO_HEARTBEATS` and
`TASALIO_HANDLE_SIGNALS` fill what the code leaves out; code wins over the environment.

| Option | Default | |
|---|---|---|
| `key` | `TASALIO_KEY` | `tsl_sk_` secret key, sent as `Authorization: Bearer` |
| `host` | `https://in.tasalio.com` | Ingest address |
| `enabled` | `true` | `false` sends nothing |
| `debug` | `false` | Logs every drop, hold, retry and response |
| `release` | detected | `TASALIO_RELEASE`, else the commit from your platform or CI (Vercel, Render, Railway, Heroku, Kamal, GitHub Actions, GitLab, CircleCI and others). `tasalio::release!()` gives `name@version` |
| `environment` | `production` | |
| `service` | the executable's name | `service.name` on logs and spans |
| `errors`, `events`, `logs`, `traces` | `true` | Turn a product off |
| `error_sample_rate`, `event_sample_rate`, `traces_sample_rate` | `1.0` | 0 to 1 |
| `traces_sampler` | | A rate for each root span from its name and attributes, in place of `traces_sample_rate` |
| `flush_at`, `flush_interval_ms` | `100`, `5000` | Batch size and interval |
| `max_batch_size` | `1000` | Records in one request; halves after a timeout or a reset, and returns after an accepted request |
| `max_queue_size` | `10000` | Records kept while the host is down: one cap for events, identifies and errors, the same again for logs and spans; the oldest go first |
| `max_queue_bytes` | 16 MiB | Bytes kept across every queue; spans go first, then logs, then events, errors last |
| `request_timeout_ms`, `shutdown_timeout_ms` | `10000`, `2000` | One request, from name resolution to the last byte; `close()` and the flush after a panic or a signal |
| `handle_signals` | `true` | Flush on `SIGTERM` and `SIGINT`, then end as the signal would have (Linux, macOS, FreeBSD) |
| `heartbeats` | `true`, `false` in development | Send check-ins. `TASALIO_HEARTBEATS=all` is the default here: a scheduler's jobs carry no name, so only the ones you name check in |
| `log_level` | `Level::Info` | The lowest level sent as a log, whatever logger it came through; `None` sends none |
| `max_logs_per_second` | `1000` | Logs sent a second after a burst of ten times that; the rest are dropped and counted. `0` is no limit |
| `max_errors_per_minute` | `100` | Occurrences of one error sent a minute |
| `source_context_lines` | `5` | Lines of source around each frame of your code; `0` sends none |
| `server_name` | none | Sent as `host.name`; the machine's own name is never read |
| `send_default_pii` | `false` | Send every request header, not only the seven safe ones; names holding `auth`, `token`, `key`, `secret`, `signature`, `cookie` and the like stay `[Filtered]` |
| `attach_stacktrace` | `false` | A stack on `capture_error`, `capture_message` and tracing errors |
| `in_app_include`, `in_app_exclude` | | Function path prefixes that are (or are not) your code |
| `request_headers` | | Request headers sent with an error beside the seven safe ones; a sensitive name still sends `[Filtered]` |
| `redacted_keys` | | Keys filtered besides the built-in password, token, cookie and the like: a word, or `/pattern/i` |
| `redact_values` | | Secrets of 8 bytes or more, removed from every string sent |
| `redact_env_values` | `true` | Treat the value of every environment variable with a sensitive name as one of `redact_values` |
| `ignore_errors` | | Errors whose type or message contains one of these are dropped |
| `before_send`, `before_track`, `before_breadcrumb`, `before_send_log`, `before_send_span` | | Change a record (as JSON) or return `None` to drop it |
| `default_integrations` | `true` | The panic hook |
| `trace_propagation_targets` | none | Hosts, and their subdomains, that get `traceparent` and `baggage` from `outgoing` and the reqwest middleware |
| `tag` | | A tag on every error; call once per tag |
| `logger` | `tracing` with target `tasalio` once it has a subscriber, else stderr | Where the SDK's own messages go |
| `transport` | reqwest | Your own HTTP sender, or `hyper::transport(client)` |
| `reqwest_client` | | A function that builds your reqwest blocking client |

With `debug(true)` (or `TASALIO_DEBUG=1`) the SDK explains each drop, hold and retry. Without it,
it warns at most once a minute per cause.

### Sampling by route

`traces_sampler` is asked once for each root span, with its name and attributes: on a request
`http.request.method`, `http.route` and `url.path`, on a `tracing` span its fields. The rate it
returns replaces `traces_sample_rate` for that trace; a span with an incoming `traceparent`
follows that instead. Ingest routes at 1%, everything else in full:

```rust,no_run
let options = tasalio::Options::new().traces_sampler(|ctx| {
    let route = ctx.attributes.get("http.route").and_then(|r| r.as_str()).unwrap_or("");
    if route.starts_with("/v1/") || route.starts_with("/api/{project_id}/") { 0.01 } else { 1.0 }
});
```

## Overhead

`cargo bench --bench overhead --all-features`, on a Linux container on Apple silicon (arm64),
beside the budget the Tasalio SDK spec sets where it has one:

| What | Cost | Budget |
|---|---|---|
| `track` | 2.1 µs, 3.6 KiB allocated | 10 µs, 4 KiB |
| `log` | 2.6 µs | |
| `capture_message`, the first of its kind (no stack, the default) | 2.7 µs | 100 µs |
| `capture_message`, a repeat inside five seconds | 0.9 µs | 5 µs |
| `capture_message` with `attach_stacktrace` | 5.1 µs | |
| `tracing::info!` inside a span (log, breadcrumb, span) | 8.8 µs | |
| A request through `TasalioLayer` | +3.3 µs p50, +31 µs p99, 5.0 KiB allocated | 20 µs, 100 µs, 8 KiB |
| A future polled in its own scope | +0.5 µs per poll | |
| Memory of a queue of 1,000 events of 1 KiB | 1.05 MiB | 2 MiB |
| The send path, per record, on the SDK's thread | 2.0 µs | 5 µs |
| Requests for 1,000 events in 10 flushes, and connections opened | 10, 1 | |

CI runs the same benchmark on every pull request, on the base branch and on the change. Bytes and
allocations per call, the queue's size, requests and connections fail the change past their budget
or past the base plus 10%; a timing fails at twice the base.

The app's own thread never waits on the network: `tests/faults.rs` runs 300 requests against an
ingest that is down, slow (10 s), answering 500, 429 or 413, resetting connections, or returning
garbage, and checks every status code and the latency against a run without the SDK.

## Support and stability

- **Rust:** 1.89 or later, the same floor as the current actix-web. The minimum moves only to a
  release at least six months old, and only in a minor release, listed in the
  [changelog](https://github.com/tasalio/rust/blob/main/CHANGELOG.md). CI checks every feature on
  1.89.
- **Frameworks:** axum 0.8, actix-web 4, tracing-subscriber 0.3, reqwest 0.13, hyper 1, anyhow 1,
  eyre 0.6 and tokio-cron-scheduler 0.15. A new major of one of them is supported within a minor release of this crate.
- **Platforms:** Linux, macOS and Windows, tested in CI.
- **Versions:** semver. Before 1.0, a breaking change raises the minor version (0.2 to 0.3) and a
  patch release never breaks. `cargo-semver-checks` guards every change. `Options` and
  `CallOptions` are built with methods, so new options never break your code.

## For AI agents

Add this to your `AGENTS.md`:

```markdown
- Errors, events, logs and traces go to Tasalio through the `tasalio` crate. Init once in main
  (`let _tasalio = tasalio::init(tasalio::Options::new())`), then use `tasalio::client()`. Don't
  log secrets in event properties. Spawned tasks need `tasalio::bind(future)` to keep the
  request's user and trace.
```

MIT licence.

<!-- tasalio:footer -->
# Resources

- [Documentation](https://tasalio.com/docs)
- [Connect your coding agent](https://tasalio.com/docs/mcp)
- [The wire format](https://tasalio.com/api.md)
- [How every Tasalio SDK behaves](https://github.com/tasalio/spec)
- [Changelog](https://github.com/tasalio/rust/blob/main/CHANGELOG.md)
- [Bug tracker](https://github.com/tasalio/rust/issues)
<!-- /tasalio:footer -->
