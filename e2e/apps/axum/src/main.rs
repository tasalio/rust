use axum::extract::Path;
use axum::routing::get;
use std::io::{Read, Write};
use tracing_subscriber::prelude::*;

#[tracing::instrument]
async fn load_user(id: String) -> anyhow::Result<String> {
    tracing::info!(user = %id, "loading user");
    if id == "7" {
        return Err(anyhow::anyhow!("user {id} has no profile"));
    }
    Ok(id)
}

async fn user(Path(id): Path<String>) -> String {
    let tasalio = tasalio::client();
    tasalio.set_user(Some(&id));
    tasalio.track("user_viewed", std::collections::BTreeMap::from([("user", id.as_str()), ("plan", "pro")]));
    let downstream = std::env::var("TASALIO_HOST").unwrap() + "/downstream";
    let http = reqwest_middleware::ClientBuilder::new(reqwest::Client::new())
        .with(tasalio::reqwest::TasalioMiddleware::new(&tasalio))
        .build();
    let _ = http.get(downstream).send().await;
    if let Err(err) = load_user(id.clone()).await {
        tasalio.capture_anyhow(&err);
        let io = std::io::Error::other("cache offline");
        tracing::error!(error = &io as &dyn std::error::Error, "profile cache failed");
    }
    id
}

async fn boom() -> &'static str {
    panic!("the e2e handler panicked")
}

fn get_raw(port: u16, path: &str) -> String {
    let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nbaggage: tasalio.device_id=d-e2e,tasalio.session_id=s-e2e\r\ntraceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).unwrap();
    let mut response = String::new();
    let _ = stream.read_to_string(&mut response);
    response
}

#[tokio::main]
async fn main() {
    let tasalio = tasalio::init(tasalio::Options {
        release: Some(tasalio::release!().into()),
        trace_propagation_targets: vec!["127.0.0.1".into()],
        ..Default::default()
    });
    tracing_subscriber::registry().with(tasalio::tracing::layer(&tasalio)).init();

    let app = axum::Router::new()
        .route("/users/{id}", get(user))
        .route("/boom", get(boom))
        .layer(tasalio::tower::TasalioLayer::new(&tasalio));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move { axum::serve(listener, app).await });

    let responses =
        tokio::task::spawn_blocking(move || (get_raw(port, "/users/7"), get_raw(port, "/boom"))).await.unwrap();
    assert!(responses.0.starts_with("HTTP/1.1 200"), "{}", responses.0);

    let result: Result<u32, String> =
        tasalio.heartbeat(&std::env::var("E2E_HEARTBEAT").unwrap(), async { Ok(1) }).await;
    assert_eq!(result, Ok(1));
    assert!(tasalio.flush(None), "flush reported failure");
}
