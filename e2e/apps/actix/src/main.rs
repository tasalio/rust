use actix_web::{App, HttpResponse, HttpServer, web};
use std::io::{Read, Write};
use tracing_subscriber::prelude::*;

#[derive(Debug)]
struct NoProfile(String);

impl std::fmt::Display for NoProfile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "user {} has no profile", self.0)
    }
}

impl std::error::Error for NoProfile {}
impl actix_web::ResponseError for NoProfile {}

#[tracing::instrument]
async fn load_user(id: String) -> Result<String, NoProfile> {
    tracing::info!(user = %id, "loading user");
    if id == "7" { Err(NoProfile(id)) } else { Ok(id) }
}

async fn user(id: web::Path<String>) -> Result<HttpResponse, NoProfile> {
    let tasalio = tasalio::client();
    tasalio.set_user(Some(&id));
    tasalio.track("user_viewed", std::collections::BTreeMap::from([("user", id.as_str()), ("plan", "pro")]));
    let io = std::io::Error::other("cache offline");
    tracing::error!(error = &io as &dyn std::error::Error, "profile cache failed");
    load_user(id.into_inner()).await.map(|id| HttpResponse::Ok().body(id))
}

async fn boom() -> HttpResponse {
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

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    let tasalio = tasalio::init(tasalio::Options { release: Some(tasalio::release!().into()), ..Default::default() });
    tracing_subscriber::registry().with(tasalio::tracing::layer(&tasalio)).init();

    let client = tasalio.0.clone();
    let server = HttpServer::new(move || {
        App::new()
            .wrap(tasalio::actix::Tasalio::new(&client))
            .route("/users/{id}", web::get().to(user))
            .route("/boom", web::get().to(boom))
    })
    .workers(1)
    .bind(("127.0.0.1", 0))?;
    let port = server.addrs()[0].port();
    let server = server.run();
    let handle = server.handle();
    let requests = std::thread::spawn(move || {
        let users = get_raw(port, "/users/7");
        let boom = get_raw(port, "/boom");
        (users, boom)
    });
    actix_web::rt::spawn(server);
    let (users, _) = actix_web::rt::task::spawn_blocking(move || requests.join().unwrap()).await.unwrap();
    assert!(users.starts_with("HTTP/1.1 500"), "{users}");
    handle.stop(true).await;

    let result: Result<u32, String> =
        tasalio.heartbeat(&std::env::var("E2E_HEARTBEAT").unwrap(), async { Ok(1) }).await;
    assert_eq!(result, Ok(1));
    assert!(tasalio.flush(None), "flush reported failure");
    Ok(())
}
