# Changelog

## 0.2.0

First public release, implementing Tasalio SDK spec 1.1.0.

- Errors with their `source()` chain, panics through a hook, events, identify, logs and traces as OTLP, heartbeats.
- `traces_sampler`: a trace rate per root span from its name and attributes, such as the request's route.
- Middleware for axum, tower and actix-web, a `tracing` layer, `reqwest-middleware` for outgoing calls, `capture_anyhow` and `capture_eyre`.
- Sends with your app's reqwest or hyper on the SDK's own thread; request bodies over 1 KB are gzipped.
- Rust 1.89 or later.
