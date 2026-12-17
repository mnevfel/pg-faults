use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::rc::Rc;
use std::sync::{Arc, Mutex};

use super::*;

/// An error carrying a raw OS error code, as `accept` returns it.
fn os(code: i32) -> io::Error {
    io::Error::from_raw_os_error(code)
}

fn kind(kind: io::ErrorKind) -> io::Error {
    io::Error::from(kind)
}

#[test]
fn errors_that_pass_are_transient() {
    for k in [
        io::ErrorKind::ConnectionAborted,
        io::ErrorKind::ConnectionReset,
        io::ErrorKind::ConnectionRefused,
        io::ErrorKind::TimedOut,
        io::ErrorKind::Interrupted,
        io::ErrorKind::WouldBlock,
        io::ErrorKind::OutOfMemory,
        // A firewall rule that forbids one connection (EPERM on Linux).
        io::ErrorKind::PermissionDenied,
    ] {
        assert!(is_transient_accept_error(&kind(k)), "{k:?}");
    }
}

#[cfg(unix)]
#[test]
fn running_out_of_descriptors_is_transient() {
    // EMFILE and ENFILE have the same number on Linux and macOS.
    assert!(is_transient_accept_error(&os(24)), "EMFILE");
    assert!(is_transient_accept_error(&os(23)), "ENFILE");
}

#[cfg(target_os = "linux")]
#[test]
fn linux_accept_errors_that_pass_are_transient() {
    // ENOBUFS, EPROTO, ENETDOWN, ENETUNREACH, EHOSTDOWN, EHOSTUNREACH,
    // ENOPROTOOPT, EOPNOTSUPP, ENONET: what accept(2) says to retry.
    for code in [105, 71, 100, 101, 112, 113, 92, 95, 64] {
        assert!(is_transient_accept_error(&os(code)), "errno {code}");
    }
}

#[cfg(target_os = "macos")]
#[test]
fn macos_accept_errors_that_pass_are_transient() {
    // ENOBUFS, EPROTO, ENETDOWN, ENETUNREACH, EHOSTDOWN, EHOSTUNREACH,
    // ENOPROTOOPT, EOPNOTSUPP.
    for code in [55, 100, 50, 51, 64, 65, 42, 102] {
        assert!(is_transient_accept_error(&os(code)), "errno {code}");
    }
}

#[test]
fn errors_that_do_not_pass_are_fatal() {
    for k in [
        io::ErrorKind::InvalidInput,
        io::ErrorKind::NotFound,
        io::ErrorKind::AddrInUse,
        io::ErrorKind::Other,
        io::ErrorKind::UnexpectedEof,
    ] {
        assert!(!is_transient_accept_error(&kind(k)), "{k:?}");
    }
    #[cfg(unix)]
    {
        assert!(!is_transient_accept_error(&os(9)), "EBADF");
        assert!(!is_transient_accept_error(&os(22)), "EINVAL");
    }
    assert!(!is_transient_accept_error(&io::Error::other(
        "a custom error"
    )));
}

#[test]
fn the_wait_doubles_up_to_the_cap() {
    let base = Duration::from_millis(50);
    let cap = Duration::from_secs(1);
    let waits: Vec<_> = (1..=7)
        .map(|n| accept_retry_delay(base, cap, n).as_millis())
        .collect();
    assert_eq!(waits, [50, 100, 200, 400, 800, 1000, 1000]);
    // A long streak of failures must not overflow.
    assert_eq!(accept_retry_delay(base, cap, u32::MAX), cap);
    assert_eq!(accept_retry_delay(base, cap, 0), base);
}

/// An event sink that records what it was told.
type Seen = Arc<Mutex<Vec<(io::ErrorKind, Duration)>>>;

fn recorder() -> (EventSink, Seen) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    let sink = EventSink::new(move |event| match event {
        Event::AcceptFailed { error, retry_in } => {
            log.lock().unwrap().push((error.kind(), retry_in))
        }
        other => panic!("unexpected event {other:?}"),
    });
    (sink, seen)
}

const TICK: Duration = Duration::from_millis(1);

type Accept = Box<dyn FnMut() -> std::future::Ready<io::Result<&'static str>>>;

/// An accept that answers from a script, one entry per call, and a counter of
/// the calls.
fn scripted(script: Vec<io::Result<&'static str>>) -> (Accept, Rc<Cell<u32>>) {
    let script = RefCell::new(VecDeque::from(script));
    let calls = Rc::new(Cell::new(0));
    let counted = calls.clone();
    let accept: Accept = Box::new(move || {
        counted.set(counted.get() + 1);
        std::future::ready(script.borrow_mut().pop_front().expect("the script ran out"))
    });
    (accept, calls)
}

#[tokio::test]
async fn transient_accept_errors_are_reported_and_retried() {
    let (events, seen) = recorder();
    let (accept, calls) = scripted(vec![
        Err(kind(io::ErrorKind::ConnectionAborted)),
        Err(os(24)),
        Err(kind(io::ErrorKind::ConnectionReset)),
        Err(kind(io::ErrorKind::ConnectionReset)),
        Ok("client"),
    ]);
    let got = accept_retrying(accept, &events, TICK, Duration::from_millis(4)).await;
    assert_eq!(got.unwrap(), "client");
    assert_eq!(calls.get(), 5);
    let waits: Vec<_> = seen
        .lock()
        .unwrap()
        .iter()
        .map(|(_, d)| d.as_millis())
        .collect();
    assert_eq!(waits, [1, 2, 4, 4]);
    assert_eq!(seen.lock().unwrap()[0].0, io::ErrorKind::ConnectionAborted);
}

#[tokio::test]
async fn a_fatal_accept_error_ends_the_loop_at_once() {
    let (events, seen) = recorder();
    let (accept, calls) = scripted(vec![
        Err(kind(io::ErrorKind::ConnectionAborted)),
        Err(kind(io::ErrorKind::InvalidInput)),
        Ok("never reached"),
    ]);
    let got = accept_retrying(accept, &events, TICK, TICK).await;
    assert_eq!(got.unwrap_err().kind(), io::ErrorKind::InvalidInput);
    assert_eq!(calls.get(), 2);
    // Only the transient one was reported.
    assert_eq!(seen.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn the_retry_really_waits() {
    let (events, _) = recorder();
    let (accept, _) = scripted(vec![Err(os_transient()), Err(os_transient()), Ok("client")]);
    let wait = Duration::from_millis(30);
    let started = std::time::Instant::now();
    accept_retrying(accept, &events, wait, wait).await.unwrap();
    assert!(started.elapsed() >= wait * 2, "{:?}", started.elapsed());
}

fn os_transient() -> io::Error {
    kind(io::ErrorKind::ConnectionAborted)
}
