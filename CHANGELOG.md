# Changelog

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
