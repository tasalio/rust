//! A local stand-in for the ingest that can misbehave, for the fault and transport tests.
#![allow(dead_code)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Clone, Copy, Debug)]
pub enum Mode {
    Accept,
    /// Nothing listens on the port.
    Down,
    /// Answers after 10 seconds.
    Slow,
    /// Answers after this many milliseconds.
    Pause(u64),
    Status(u16),
    /// Closes the connection without a word.
    Reset,
    /// Answers bytes that are not HTTP.
    Garbage,
}

/// What reached the stub: the request line with its `authorization` header, then the body.
pub type Seen = Arc<Mutex<Vec<(String, String)>>>;

pub struct Stub {
    pub url: String,
    pub seen: Seen,
}

impl Stub {
    pub fn start(mode: Mode) -> Stub {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let seen = Seen::default();
        if let Mode::Down = mode {
            drop(listener);
            return Stub { url, seen };
        }
        let log = seen.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let log = log.clone();
                std::thread::spawn(move || serve(stream, mode, log));
            }
        });
        Stub { url, seen }
    }

    pub fn bodies(&self) -> String {
        self.seen.lock().unwrap().iter().map(|(_, body)| body.as_str()).collect::<Vec<_>>().join("\n")
    }
}

fn serve(stream: TcpStream, mode: Mode, seen: Seen) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            return;
        }
        let (mut length, mut auth) = (0, String::new());
        loop {
            let mut header = String::new();
            if reader.read_line(&mut header).unwrap_or(0) == 0 {
                return;
            }
            if header == "\r\n" {
                break;
            }
            if let Some((name, value)) = header.split_once(':') {
                match name.to_ascii_lowercase().as_str() {
                    "content-length" => length = value.trim().parse().unwrap_or(0),
                    "authorization" => auth = value.trim().to_owned(),
                    _ => {}
                }
            }
        }
        let mut body = vec![0; length];
        if reader.read_exact(&mut body).is_err() {
            return;
        }
        seen.lock().unwrap().push((format!("{} {auth}", line.trim()), text(&body)));
        let mut out = &stream;
        let answer = |status: u16| {
            format!(
                "HTTP/1.1 {status} X\r\ncontent-length: 2\r\ncontent-type: application/json\r\nretry-after: 1\r\n\r\n{{}}"
            )
        };
        let written = match mode {
            Mode::Accept => out.write_all(answer(if line.starts_with("GET") { 404 } else { 202 }).as_bytes()),
            Mode::Status(status) => out.write_all(answer(status).as_bytes()),
            Mode::Slow => {
                std::thread::sleep(Duration::from_secs(10));
                out.write_all(answer(202).as_bytes())
            }
            Mode::Pause(ms) => {
                std::thread::sleep(Duration::from_millis(ms));
                out.write_all(answer(202).as_bytes())
            }
            Mode::Reset | Mode::Down => return,
            Mode::Garbage => {
                let _ = out.write_all(b"\x00\xff\xfe garbage \r\n\r\n\x13\x37");
                return;
            }
        };
        if written.is_err() {
            return;
        }
    }
}

/// A request body as text, gunzipped when it came compressed.
pub fn text(bytes: &[u8]) -> String {
    let mut out = String::new();
    if flate2::read::GzDecoder::new(bytes).read_to_string(&mut out).is_ok() {
        return out;
    }
    String::from_utf8_lossy(bytes).into_owned()
}
