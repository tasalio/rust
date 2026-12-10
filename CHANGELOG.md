# Changelog

## 0.3.2

- Tags, from `Options::tag`, `set_tag`, `set_tags` or `CallOptions::tag`, and traits passed to `identify` or `set_traits` now read `[Filtered]` under a key matching the redaction list or `redacted_keys`, like properties, context, breadcrumb data, span and log attributes already did.
- A span keeps its own `user.id`, `session.id` and `device.id`, from `start_span_with` or a `tracing` span's fields, over the scope's. `session.id` was sent as `[Filtered]` because it holds the word `session`, and the scope's ids were added beside the span's, so a key could appear twice. Every other attribute is still redacted.
- `CheckIn` converts from an `i32` exit code and from `std::process::ExitStatus`. A code outside 0–255 or a process killed by a signal is sent as `fail`. Before, the only way in was `CheckIn::Exit(code as u8)`, which turned exit code 256 into 0, a success.
- At most 100 heartbeat pings wait to be sent. A ping beyond that is dropped and logged, so a job pinging in a loop while the ingest is unreachable no longer grows memory without bound. The newest is dropped, as in the Go and Python SDKs, so a waiting `start` is never lost while its finish goes out.

## 0.3.1

- A heartbeat queued while another ping was being sent is now sent before `flush()` answers or `close()` returns. Before, a short-lived process (a cron command, a scheduler run) could exit with its `ok` unsent, so a fast job's monitor reported a missed run.

## 0.3.0

Implements Tasalio SDK spec 1.4.0.

### Behaviour

- Breaking: the key is sent as `Authorization: Bearer <key>` instead of `X-Tasalio-Key`. Heartbeat pings still carry no key.

## 0.2.2

Implements Tasalio SDK spec 1.3.0. A privacy fix: upgrade.

- Only seven request headers are sent by default: `accept`, `accept-language`, `content-length`, `content-type`, `host`, `referer` and `user-agent`. Before, every header but `Authorization`, `Cookie`, `Set-Cookie`, `Proxy-Authorization`, `Forwarded`, `X-Forwarded-For` and `X-Real-IP` went with errors, so an app's own keys (`X-Api-Key`, signature headers) and IP headers such as `CF-Connecting-IP` were sent. With `send_default_pii(true)` every header goes, with names holding `auth`, `token`, `key`, `secret`, `signature`, `cookie` and the like filtered.
- A request's `url.path` and its error's request URL are the route template; without a route, ids, emails and token-like segments become `*`.
- An outgoing span's `url.full` loses its userinfo and has the same segments reduced; `referer` too.

## 0.2.1

Implements Tasalio SDK spec 1.2.0.

- `Client::trace_ids`: the trace and span ids of the current unit of work, for log lines written elsewhere.
- `Client::traceparent` and `continue_trace` (`continue_trace_async`): a job continues the trace of the request that queued it.
- `start_span_with` and `start_span_async_with` take attributes.
- The `tracing` layer reads `otel.name`, `otel.kind` and `otel.status_code`, as `tracing-opentelemetry` does.
- The `tracing` layer keeps spans below `INFO`; the subscriber's filter and the sampler decide.
- `tracing::layer(..).logs(false)` and `.breadcrumbs(false)`, for apps that ship logs another way.
- Heartbeat pings authenticate with their token alone, now written in the spec and tested.

## 0.2.0

First public release, implementing Tasalio SDK spec 1.1.0.

- Errors with their `source()` chain, panics through a hook, events, identify, logs and traces as OTLP, heartbeats.
- `traces_sampler`: a trace rate per root span from its name and attributes, such as the request's route.
- Middleware for axum, tower and actix-web, a `tracing` layer, `reqwest-middleware` for outgoing calls, `capture_anyhow` and `capture_eyre`.
- Sends with your app's reqwest or hyper on the SDK's own thread; request bodies over 1 KB are gzipped.
- Rust 1.89 or later.
