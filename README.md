<!-- tasalio:header -->
<p align="center">
  <a href="https://tasalio.com" target="_blank">
    <picture>
      <source srcset=".github/readme/logo-white.svg" media="(prefers-color-scheme: dark)" />
      <img src=".github/readme/logo.svg" alt="Tasalio" width="260" />
    </picture>
  </a>
</p>
<p align="center">Your whole product, run from your coding agent.</p>
<p align="center">
  <a href="https://github.com/tasalio/rust/actions/workflows/ci.yml"><img src="https://github.com/tasalio/rust/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-0E9F5B" alt="MIT licence" /></a>
</p>

# What's Tasalio?

Tasalio is error tracking, session replay, logs, traces, product and web analytics, and uptime checks in one place, built for your coding agent to read and act on. Claude Code, Cursor or Codex connects to the [Tasalio MCP server](https://tasalio.com/docs/mcp), reads the errors, sessions, logs, traces and events of the same users, and writes the fix. After the release, Tasalio checks whether the error came back. Hosted in Helsinki, Finland.

<p align="center">
  <img src=".github/readme/errors.png" width="270" alt="An error with the line that broke" />
  <img src=".github/readme/logs.png" width="270" alt="Logs" />
  <img src=".github/readme/traces.png" width="270" alt="Traces" />
  <img src=".github/readme/web-analytics.png" width="270" alt="Web analytics" />
  <img src=".github/readme/overview.png" width="270" alt="A project at a glance" />
</p>

## Official Tasalio SDKs

<p align="center">
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/javascript.svg" height="40" alt="JavaScript" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/next-js.svg" height="40" alt="Next.js" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/node-js.svg" height="40" alt="Node.js" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/tanstack-start.svg" height="40" alt="TanStack Start" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/react-native.svg" height="40" alt="React Native" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/nuxt.svg" height="40" alt="Nuxt" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/sveltekit.svg" height="40" alt="SvelteKit" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/astro.svg" height="40" alt="Astro" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/angular.svg" height="40" alt="Angular" /></a>
  <a href="https://github.com/tasalio/js"><img src=".github/readme/sdk-pills/react-router.svg" height="40" alt="React Router" /></a>
  <a href="https://github.com/tasalio/php"><img src=".github/readme/sdk-pills/php.svg" height="40" alt="PHP" /></a>
  <a href="https://github.com/tasalio/php"><img src=".github/readme/sdk-pills/laravel.svg" height="40" alt="Laravel" /></a>
  <a href="https://github.com/tasalio/php"><img src=".github/readme/sdk-pills/symfony.svg" height="40" alt="Symfony" /></a>
  <a href="https://github.com/tasalio/python"><img src=".github/readme/sdk-pills/python.svg" height="40" alt="Python" /></a>
  <a href="https://github.com/tasalio/python"><img src=".github/readme/sdk-pills/django.svg" height="40" alt="Django" /></a>
  <a href="https://github.com/tasalio/python"><img src=".github/readme/sdk-pills/fastapi.svg" height="40" alt="FastAPI" /></a>
  <a href="https://github.com/tasalio/ruby"><img src=".github/readme/sdk-pills/ruby.svg" height="40" alt="Ruby" /></a>
  <a href="https://github.com/tasalio/ruby"><img src=".github/readme/sdk-pills/rails.svg" height="40" alt="Rails" /></a>
  <a href="https://github.com/tasalio/go"><img src=".github/readme/sdk-pills/go.svg" height="40" alt="Go" /></a>
  <a href="https://github.com/tasalio/rust"><img src=".github/readme/sdk-pills/rust.svg" height="40" alt="Rust" /></a>
  <a href="https://github.com/tasalio/flutter"><img src=".github/readme/sdk-pills/flutter.svg" height="40" alt="Flutter" /></a>
  <a href="https://github.com/tasalio/cli"><img src=".github/readme/sdk-pills/cli.svg" height="40" alt="CLI" /></a>
  <a href="https://github.com/tasalio/agent"><img src=".github/readme/sdk-pills/coding-agents.svg" height="40" alt="Coding agents" /></a>
</p>

# Official Tasalio SDK for Rust
<!-- /tasalio:header -->

Errors, events, logs, traces and heartbeats from Rust services, sent to [Tasalio](https://tasalio.com).

```toml
[dependencies]
tasalio = { version = "0.1", features = ["axum", "tracing"] }
```

```rust,no_run
fn main() {
    let tasalio = tasalio::init(tasalio::Options {
        key: Some("tsl_sk_...".into()), // or TASALIO_KEY
        release: Some(tasalio::release!().into()),
        ..Default::default()
    });

    tasalio.track("signed_up", tasalio::json!({ "plan": "pro" }));
    if let Err(err) = "x".parse::<u32>() {
        tasalio.capture_error(&err);
    }
} // the guard closes the client here and sends what is queued
```

`init` installs a panic hook and returns a guard: keep it alive for the life of `main`. Anywhere else,
`tasalio::client()` returns the client of the current request, or the global one.

Use the secret key (`tsl_sk_`). With the public key (`tsl_pk_`) only events and errors are sent, and
logs and traces stay off. Without a key the SDK logs one error and does nothing.

## Features

| Feature | What it adds |
|---|---|
| `reqwest` (default) | Sends with your app's reqwest, its blocking client on the SDK's own thread |
| `hyper` | `hyper::transport(client)`: sends with your app's hyper client and connector, on your Tokio runtime |
| `axum`, `tower` | `tower::TasalioLayer`: a scope, a SERVER span and error capture per request; axum's matched route |
| `actix` | `actix::Tasalio` middleware, the same for actix-web |
| `tracing` | `tracing::layer(&client)`: events become OTLP logs, spans become traces; an `ERROR` event with an `error` field also becomes an error |
| `anyhow`, `eyre` | `capture_anyhow`, `capture_eyre`, with the backtrace those errors carry |
| `reqwest-middleware` | `reqwest::TasalioMiddleware` for `reqwest-middleware`: CLIENT spans and `traceparent`/`baggage` on outgoing calls |

The crate sends through the HTTP client your app already has, so TLS is your app's choice too.
Pick one:

- **reqwest** (the default). It uses the reqwest your app depends on, with that reqwest's TLS. An app
  without reqwest adds `reqwest = "0.13"`, whose default features bring TLS. The SDK's background
  thread sends batches with reqwest's blocking client, so it needs no runtime of yours.
- **hyper**, for apps on bare hyper. Turn off default features and hand the SDK a client built on your
  connector, inside your Tokio runtime:

  ```rust,ignore
  let http = hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new()).build(https_connector);
  let _tasalio = tasalio::init(tasalio::Options { transport: Some(tasalio::hyper::transport(http)), ..Default::default() });
  ```

  On a current-thread runtime, the SDK's sends only progress while the runtime is running.
- Neither: set `Options::transport` to your own function from `HttpRequest` to `HttpResponse`.

The crate depends on nothing else besides the integrations you turn on. Values are built with
`tasalio::json!`; every method that takes properties accepts anything that is `tasalio::ToJson`
(`Value`, strings, numbers, `Option`, `Vec`, maps with string keys).

## Axum

```rust,ignore
use tracing_subscriber::prelude::*;

let tasalio = tasalio::init(tasalio::Options::default());
tracing_subscriber::registry()
    .with(tracing_subscriber::fmt::layer())
    .with(tasalio::tracing::layer(&tasalio))
    .init();

let app = axum::Router::new()
    .route("/users/{id}", axum::routing::get(user))
    .layer(tasalio::tower::TasalioLayer::new(&tasalio));

async fn user(axum::extract::Path(id): axum::extract::Path<String>) -> String {
    tasalio::client().set_user(Some(&id));
    id
}
```

Each request gets its own scope: user, tags and breadcrumbs set in a handler stay with that request.
The layer reads `traceparent` and `baggage` (`tasalio.device_id`, `tasalio.session_id`), then the
`tsl_did` and `tsl_ses` cookies, so a visitor's device and session from the browser SDK reach your
server's errors and events. A panic in a handler is reported unhandled; a 5xx answer marks the span
as an error.

## Actix

```rust,ignore
let tasalio = tasalio::init(tasalio::Options::default());
let client = tasalio.0.clone();
actix_web::HttpServer::new(move || {
    actix_web::App::new()
        .wrap(tasalio::actix::Tasalio::new(&client))
        .route("/users/{id}", actix_web::web::get().to(user))
})
```

An error a handler returns that becomes a 5xx is reported with mechanism `framework`.

## Spawned tasks

The scope follows the request's future. To carry it into work you spawn, wrap the future:

```rust,ignore
tokio::spawn(tasalio::bind(async move { send_receipt().await }));
```

Outside a request, `client.enter_scope(|| ..)` (or `enter_scope_async`) starts a fresh scope and
trace for one unit of work, such as a queue message.

## Users and events

```rust,no_run
let tasalio = tasalio::client();
tasalio.identify("42", tasalio::json!({ "plan": "pro" }), tasalio::json!({ "first_seen": "2026-12-03" }));
tasalio.track("invoice_paid", tasalio::json!({ "amount": 120 }));
tasalio.set_tag("region", "eu");
tasalio.reset(); // on logout: forgets the user, keeps the device
```

## Heartbeats

```rust,ignore
// a plain loop
loop {
    tasalio.heartbeat("<token>", async { rebuild_index().await }).await?;
    tokio::time::sleep(Duration::from_secs(3600)).await;
}

// tokio-cron-scheduler
scheduler.add(Job::new_async("0 0 * * * *", |_, _| Box::pin(async {
    let _ = tasalio::client().heartbeat("<token>", rebuild_index()).await;
}))?).await?;
```

`heartbeat` (and `with_heartbeat` for blocking jobs) pings start, then ok or fail with the job's
error; a job that panics or is dropped pings fail. `check_in` sends one signal yourself.

## Flush and close

`flush(timeout)` waits until what is queued is sent and returns `true` when all of it was accepted.
`close(timeout)` does the same, then refuses new work; the guard calls it on drop.
`std::process::exit` skips destructors, so call `tasalio.close(None)` before it.

## Options

Every option has a default; `TASALIO_KEY`, `TASALIO_HOST`, `TASALIO_ENABLED`, `TASALIO_DEBUG`,
`TASALIO_RELEASE`, `TASALIO_ENVIRONMENT`, `TASALIO_SERVICE` and `TASALIO_TRACES_SAMPLE_RATE` fill
what the code leaves out. Code wins over the environment.

| Option | Default | |
|---|---|---|
| `key` | `TASALIO_KEY` | `tsl_sk_` secret key |
| `host` | `https://in.tasalio.com` | Ingest address |
| `enabled` | `true` | `false` sends nothing |
| `debug` | `false` | Log what the SDK does |
| `release` | git SHA from the platform's env var | Use `tasalio::release!()` for `name@version` |
| `environment` | `production` | |
| `service` | the executable's name | `service.name` on logs and spans |
| `errors`, `events`, `logs`, `traces` | `true` | Turn a product off |
| `error_sample_rate`, `event_sample_rate`, `traces_sample_rate` | `1.0` | 0 to 1 |
| `flush_at`, `flush_interval_ms` | `100`, `5000` | Batch size and interval |
| `max_queue_size` | `1000` | Records kept while the host is down; the oldest go first |
| `request_timeout_ms`, `shutdown_timeout_ms` | `10000`, `2000` | |
| `send_default_pii` | `false` | Keep auth, cookie and IP headers in request data |
| `redacted_keys` | | Keys filtered besides the built-in password, token, cookie and the like |
| `ignore_errors` | | Errors whose type or message contains one of these are dropped |
| `before_send`, `before_track`, `before_breadcrumb`, `before_send_log`, `before_send_span` | | Change a record (as JSON) or return `None` to drop it |
| `default_integrations` | `true` | The panic hook |
| `trace_propagation_targets` | none | Hosts that get `traceparent` and `baggage` from `outgoing` and the reqwest middleware |
| `tags` | | Tags on every record |
| `logger` | `tracing` with target `tasalio`, else stderr | Where the SDK's own warnings go |
| `transport` | reqwest | Your own HTTP sender, or `hyper::transport(client)` |

## File and line in release builds

Backtraces come from `std::backtrace`, so release builds report function names (symbols are kept
unless you strip them). For file and line too, keep line tables, which cost little:

```toml
[profile.release]
debug = "line-tables-only"
```

Uploading debug files for symbolication is not supported yet. Backtraces are captured even when
`RUST_BACKTRACE` is unset.

## For AI agents

Add this to your `AGENTS.md`:

```markdown
- Errors, events, logs and traces go to Tasalio through the `tasalio` crate. Init once in main
  (`let _tasalio = tasalio::init(..)`), then use `tasalio::client()`. Don't log secrets in event
  properties. Spawned tasks need `tasalio::bind(future)` to keep the request's user and trace.
```

MSRV: Rust 1.85. MIT licence.

<!-- tasalio:footer -->
# Resources

- [Documentation](https://tasalio.com/docs)
- [Connect your coding agent](https://tasalio.com/docs/mcp)
- [The wire format](https://tasalio.com/api.md)
- [How every Tasalio SDK behaves](https://github.com/tasalio/spec)
- [Bug tracker](https://github.com/tasalio/rust/issues)
<!-- /tasalio:footer -->
