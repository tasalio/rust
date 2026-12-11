# Changelog

## 0.5.1

- The `tracing` layer skips every target that starts with `tasalio` again, as before 0.5.0.

## 0.5.0

Implements Tasalio SDK spec 1.6.0.

- Events carry the `trace_id` and `span_id` of the unit of work they were made in.
- `Outgoing::headers_with` and the reqwest middleware keep a `traceparent` the app set, add the identity to the app's `baggage` once, and send no `baggage` without identity. A target matches its host and subdomains only.
- Repeated `baggage` and `cookie` headers on a request are joined before they are read.
- `propagation_headers()` and `continue_from_headers` carry a request's trace, device, session and user into a queued job.
- A `403` from `/v1/logs` or `/v1/traces` holds logs and spans for an hour instead of dropping them; `project_monthly_cap_exceeded` and `project_monthly_error_cap_exceeded` hold like the monthly cap.
- `Basic` credentials made of letters only are filtered; `url_userinfo` covers an empty user and an `@` in the password.
- The first send waits at most two seconds, or `request_timeout_ms` if lower, for `/v1/config`; a config that got no answer is asked again a minute later and applies when it lands.
- The tower layer reports a 5xx answer that no error of the request explains as `HttpError`. A `tracing` span begun outside the request, such as tower-http's `TraceLayer`, no longer gives the request's spans and logs another trace.
- Fixed: an outage dropped batches after three requests with no answer; OTLP retries slept on the sender thread and cut `Retry-After` to two seconds; the panic hook flushed after a panic it did not send, and reported a panic in a `before_*` hook, the logger or the transport as fatal; frames under `/usr/local/cargo` counted as the app's, and app crates named like `futures_*`, `tracing_*` or `rust_*` did not; a closed client came back in a forked child; an event could push an error out of a full queue, and a record with no room was reported as queued; an app's own reqwest client followed redirects; the `tracing` layer formatted fields for an inert client and skipped app targets that start with `tasalio`.

## 0.4.1

- Spans send `url.full` and `http.url` without their query and with token-like path segments as `*`, and `url.path` and `http.target` the same way, whether the span came from `tracing`, `start_span` or a `before_send_span` hook (spec 1.5.1, section 19.5).

## 0.4.0

Implements Tasalio SDK spec 1.5.0.

### Behaviour

- Breaking: every string sent is searched for secrets, and what is found reads `[Filtered]`: bearer and basic credentials, URLs with a password, private keys, JSON web tokens, cloud and payment keys, card numbers and IBANs that pass their checksum, your Tasalio key, `redact_values`, and the value of every environment variable with a sensitive name (`redact_env_values(false)` turns that last one off). It covers error messages, source lines, breadcrumbs, properties, traits, tags, context, span names and attributes, log bodies and attributes, and heartbeat output. Keys are split at acronyms too, so `AWSSecretKey` is filtered, and `redacted_keys` takes `/pattern/i`.
- Breaking: redaction runs after the `before_*` hooks. A hook sees the record as the app made it, and cannot bring a secret back.
- Breaking: heartbeats are named by handle. `check_in("nightly-sync", ..)` goes to `POST /v1/check-ins` with the secret key; only a 32-character hex token is still sent to its own address without a key. Nothing is sent while `environment` is `development`, `dev`, `local`, `test` or `testing`, unless `heartbeats(true)`.
- Breaking: logs below `log_level` (default `Level::Info`) are not sent, and at most `max_logs_per_second` (1000, after a burst of ten times that) are; at most `max_errors_per_minute` (100) occurrences of one error are sent. What is dropped is counted.
- Breaking: `max_queue_size` is 10,000 by default and counts events, identifies and errors together, and logs and spans together; `max_queue_bytes` (16 MiB) bounds all of them. Logs and spans never push out an event, an error or a check-in.
- Breaking: `init` flushes on `SIGTERM` and `SIGINT` on Linux, macOS and FreeBSD, then lets the signal end the process as it would have. An app with its own handler is left alone; `handle_signals(false)` turns it off.
- Breaking: `Client::log` takes its message as `impl ToJson` instead of `&str`. A string is the body as before; an object becomes attributes. `Client::log_error` logs an error with `exception.type` and `exception.message`.
- Breaking: `flush` and `close` return `false` at once when called from a `before_*` hook, the logger or the transport, where they could only wait on themselves.
- `check_in_with` and `CheckInOptions` carry a run's duration, output and `Monitor` config; a check-in for a new handle creates the heartbeat. `with_heartbeat_monitor` and `heartbeat_monitor` send the schedule with the start. `start_heartbeat` pings for a worker with no runs to report. Check-ins are sent in order, each tried up to three times, and stop for a handle after a `404`. Exit code 0 is `ok`.
- Feature `tokio-cron-scheduler`: `scheduler::job` makes a cron job, and `scheduler::every` a repeated one, that checks in under the handle you give it and sends its schedule, a repeated job's as `interval_seconds`. Only the jobs you name check in: `TASALIO_HEARTBEATS=all` is read as the default, since the scheduler's own jobs carry no name.
- `flush_async` flushes without blocking a thread of the runtime.
- One deadline covers a request, from name resolution to the last byte. `408` is retried like `503`, and either one without `Retry-After` waits at least 10 s, a local wait that an explicit `flush` lifts; a retry goes when its wait ends rather than at the next interval. A `Retry-After` is followed for an hour at most. An HTML answer is a network failure, whatever its status, but a `3xx` stops sending whatever its body. A kept-alive connection that ends before a response byte costs one resend on a new connection. A batch halves after a timeout. Every request says when it was sent (`sent_at`).
- `CallOptions::event_id` and `CallOptions::timestamp` set an error's id, and an error's or event's time.
- `request_headers` names headers to send beside the seven safe ones. `server_name` is sent as `host.name`; the machine's own name is never read. `source_context_lines` sets the lines of source around a frame, read from regular files of 2 MB at most.
- Release detection reads `KAMAL_VERSION` after `SOURCE_VERSION`. `redact_env_values` never takes `PWD` or `OLDPWD`, which would filter every path in a stack.
- A request from a crawler, a headless browser or an uptime probe makes no trace. Its errors are still sent.
- A value passed to `json!` whose type has no `ToJson` is sent as the name of its type.
- One error value reported by a `tracing::error!` and by `capture_error` is sent once.
- A span's duration comes from the monotonic clock.
- A request through the tower layer allocates 5 KiB, down from 16 KiB, and `track` 3.6 KiB, down from 10 KiB. CI fails a change that takes either past its budget.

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
