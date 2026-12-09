//! reqwest reads `HTTP_PROXY` and `HTTPS_PROXY`, so the SDK goes through a corporate proxy.

mod common;

use common::{Mode, Stub};
use std::time::Duration;
use tasalio::{Client, Options};

#[test]
fn sends_through_the_proxy_in_the_environment() {
    let proxy = Stub::start(Mode::Accept);
    // SAFETY: this test binary has one test, and nothing else reads the environment meanwhile.
    unsafe {
        std::env::set_var("HTTP_PROXY", &proxy.url);
        std::env::set_var("HTTPS_PROXY", &proxy.url);
        std::env::remove_var("NO_PROXY");
    }
    let client = Client::new(Options::new().key("tsl_sk_test").host("http://ingest.invalid").logger(|_, _| {}));
    client.track("signed_up", ());
    assert!(client.flush(Some(Duration::from_secs(5))));
    let lines: Vec<String> = proxy.seen.lock().unwrap().iter().map(|(line, _)| line.clone()).collect();
    assert!(lines.contains(&"POST http://ingest.invalid/v1/batch HTTP/1.1 Bearer tsl_sk_test".to_owned()), "{lines:?}");

    let client = Client::new(Options::new().key("tsl_sk_test").host("https://ingest.invalid").logger(|_, _| {}));
    client.track("signed_up", ());
    client.flush(Some(Duration::from_secs(5)));
    let lines: Vec<String> = proxy.seen.lock().unwrap().iter().map(|(line, _)| line.clone()).collect();
    // With a TLS feature reqwest tunnels with CONNECT; this build has none and forwards in the clear.
    assert!(
        lines.iter().any(|l| l.starts_with("CONNECT ingest.invalid:443") || l.contains(" https://ingest.invalid/"))
    );
}
