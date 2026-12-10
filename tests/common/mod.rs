//! A local stand-in for the ingest that can misbehave, for the fault and transport tests.
#![allow(dead_code)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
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
    /// Answers one byte at a time, this many milliseconds apart.
    Drip(u64),
    /// Sends the status line and headers of a 202, then a body that never ends.
    Stall,
    /// Leaves a new connection alone for this many milliseconds before reading it.
    SlowAccept(u64),
    /// Answers, then closes the connection once it has been idle this many milliseconds.
    CloseIdle(u64),
    /// Answers the first request on a connection; reads any later one and ends without a byte.
    CloseReused,
}

/// What reached the stub: the request line with its `authorization` header, then the body.
pub type Seen = Arc<Mutex<Vec<(String, String)>>>;

pub struct Stub {
    pub url: String,
    pub seen: Seen,
    pub connections: Arc<AtomicUsize>,
}

impl Stub {
    pub fn start(mode: Mode) -> Stub {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (seen, connections) = (Seen::default(), Arc::new(AtomicUsize::new(0)));
        if let Mode::Down = mode {
            drop(listener);
            return Stub { url, seen, connections };
        }
        let (log, opened) = (seen.clone(), connections.clone());
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                opened.fetch_add(1, Ordering::Relaxed);
                let log = log.clone();
                std::thread::spawn(move || serve(stream, mode, log));
            }
        });
        Stub { url, seen, connections }
    }

    pub fn bodies(&self) -> String {
        self.seen.lock().unwrap().iter().map(|(_, body)| body.as_str()).collect::<Vec<_>>().join("\n")
    }
}

fn serve(stream: TcpStream, mode: Mode, seen: Seen) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    if let Mode::SlowAccept(ms) = mode {
        std::thread::sleep(Duration::from_millis(ms));
    }
    // The reader's own handle: on Windows a cloned socket keeps its own receive timeout.
    if let Mode::CloseIdle(ms) = mode {
        reader.get_ref().set_read_timeout(Some(Duration::from_millis(ms))).unwrap();
    }
    let mut answered = 0;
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
            Mode::CloseReused if answered > 0 => return,
            Mode::Accept | Mode::SlowAccept(_) | Mode::CloseIdle(_) | Mode::CloseReused => {
                out.write_all(answer(if line.starts_with("GET") { 404 } else { 202 }).as_bytes())
            }
            Mode::Drip(ms) => answer(202).bytes().try_for_each(|byte| {
                std::thread::sleep(Duration::from_millis(ms));
                out.write_all(&[byte])
            }),
            Mode::Stall => {
                let _ =
                    out.write_all(b"HTTP/1.1 202 X\r\ncontent-length: 1000\r\ncontent-type: application/json\r\n\r\n{");
                std::thread::sleep(Duration::from_secs(10));
                return;
            }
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
        answered += 1;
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
