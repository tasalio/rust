//! `SIGTERM` and `SIGINT`: flush, then let the signal do what it would have done. Containers
//! stop with `SIGTERM`, so without this every deploy loses the queue.
//!
//! The handler only writes the signal's number to a pipe; a thread reads it and does the work.
//! Nothing is installed over a handler the app has, and nothing is done once the app installs
//! its own later, even one that chains to ours.

use crate::Client;
use std::ffi::{c_int, c_void};
use std::io::Read;
use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicI32, AtomicU32, Ordering};
use std::sync::{Mutex, Once};

const SIGINT: c_int = 2;
const SIGTERM: c_int = 15;
const DEFAULT: usize = 0;

unsafe extern "C" {
    fn signal(signum: c_int, handler: usize) -> usize;
    fn sigaction(signum: c_int, act: *const c_void, old: *mut c_void) -> c_int;
    fn raise(signum: c_int) -> c_int;
    fn getpid() -> c_int;
    fn write(fd: c_int, buf: *const c_void, count: usize) -> isize;
}

static PIPE: AtomicI32 = AtomicI32::new(-1);
static PID: AtomicU32 = AtomicU32::new(0);
static CLIENTS: Mutex<Vec<Client>> = Mutex::new(Vec::new());

/// Runs inside the signal: only async-signal-safe calls. A forked child has no thread reading
/// the pipe, so there the signal does at once what it would have done.
extern "C" fn on_signal(signum: c_int) {
    // SAFETY: getpid, signal, raise and write are async-signal-safe, and the byte outlives the call.
    unsafe {
        if getpid() as u32 != PID.load(Ordering::Relaxed) {
            signal(signum, DEFAULT);
            raise(signum);
            return;
        }
        let byte = signum as u8;
        write(PIPE.load(Ordering::Relaxed), (&raw const byte).cast(), 1);
    }
}

fn ours() -> usize {
    on_signal as extern "C" fn(c_int) as *const () as usize
}

/// The handler installed for `signum`: the first word of `struct sigaction` on Linux, macOS and FreeBSD.
fn installed(signum: c_int) -> usize {
    let mut action = [0usize; 64];
    // SAFETY: a null `act` only reads the current action, into a buffer larger than any `struct sigaction`.
    unsafe { sigaction(signum, std::ptr::null(), action.as_mut_ptr().cast()) };
    action[0]
}

/// Flushes `client` when the process is told to stop. Once per process the handlers go in,
/// each only where the signal still has its default action.
pub(crate) fn watch(client: &Client) {
    let mut clients = CLIENTS.lock().unwrap_or_else(|e| e.into_inner());
    clients.retain(|c| !c.is_closed());
    clients.push(client.clone());
    drop(clients);
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let Ok((mut reader, writer)) = std::io::pipe() else { return };
        PIPE.store(writer.as_raw_fd(), Ordering::Relaxed);
        PID.store(std::process::id(), Ordering::Relaxed);
        std::mem::forget(writer);
        let spawned = std::thread::Builder::new().name("tasalio-signals".into()).spawn(move || {
            let mut byte = [0u8];
            while reader.read_exact(&mut byte).is_ok() {
                let signum = c_int::from(byte[0]);
                if installed(signum) != ours() {
                    continue;
                }
                let clients = std::mem::take(&mut *CLIENTS.lock().unwrap_or_else(|e| e.into_inner()));
                for client in clients {
                    client.close(None);
                }
                // SAFETY: restores the default action and raises the signal again, so the process
                // ends the way it would have without the SDK.
                unsafe {
                    signal(signum, DEFAULT);
                    raise(signum);
                }
            }
        });
        if spawned.is_err() {
            return;
        }
        for signum in [SIGTERM, SIGINT] {
            if installed(signum) == DEFAULT {
                // SAFETY: `on_signal` is an `extern "C" fn(c_int)` that only makes async-signal-safe calls.
                unsafe { signal(signum, ours()) };
            }
        }
    });
}
