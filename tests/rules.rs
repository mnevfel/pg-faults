//! Rules and events, against a scripted in-process server. Needs no database.

mod common;

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::*;
use pg_faults::message::{BackendKind, FrontendKind};
use pg_faults::{
    Action, ConnectionStats, Direction, Event, FaultEvent, FaultKind, FrontendDecoder,
    FrontendFrame, Matcher, MessageKind, Proxy, ProxyError, Rule, StartupKind, encode_message,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::task::JoinHandle;

/// What the scripted server saw, with the time it saw it.
type Log = Arc<Mutex<Vec<(String, Instant)>>>;

fn labels(log: &Log) -> Vec<String> {
    log.lock().unwrap().iter().map(|(l, _)| l.clone()).collect()
}

fn time_of(log: &Log, label: &str) -> Instant {
    log.lock()
        .unwrap()
        .iter()
        .find(|(l, _)| l == label)
        .unwrap_or_else(|| panic!("the server never saw {label}"))
        .1
}

/// A server that speaks just enough protocol. It answers the startup message
/// with AuthenticationOk, BackendKeyData and ReadyForQuery. A `Query` gets a
/// CommandComplete (tag COMMIT for the text COMMIT, SELECT 1 otherwise) and
/// ReadyForQuery. In the extended protocol Parse, Bind, Execute and Sync get
/// ParseComplete, BindComplete, a CommandComplete with the same rule and
/// ReadyForQuery. Terminate ends it. Every frame it sees is logged as
/// `Query:<sql>`, `Parse:<sql>`, `Bind`, ... with a time stamp, and the log is
/// shared so a test can read it while the server runs.
async fn scripted_server() -> (String, Log, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let log: Log = Arc::default();
    let seen = log.clone();
    let task = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut decoder = FrontendDecoder::new();
        let mut buf = [0u8; 4096];
        let mut parsed = String::new();
        let note = |label: String| seen.lock().unwrap().push((label, Instant::now()));
        let tag_for = |sql: &str| -> &'static [u8] {
            if sql == "COMMIT" {
                b"COMMIT\0"
            } else {
                b"SELECT 1\0"
            }
        };
        loop {
            let n = sock.read(&mut buf).await.unwrap_or(0);
            if n == 0 {
                note("eof".to_string());
                return;
            }
            decoder.push(&buf[..n]);
            while let Some(frame) = decoder.next_frame().unwrap() {
                let mut out = Vec::new();
                match frame {
                    FrontendFrame::Startup(s) => {
                        assert!(matches!(s.kind(), StartupKind::Startup { .. }));
                        note("startup".to_string());
                        out.extend_from_slice(&encode_message(b'R', &0u32.to_be_bytes()));
                        out.extend_from_slice(&encode_message(b'K', &[0, 0, 0, 1, 0, 0, 0, 2]));
                        out.extend_from_slice(&encode_message(b'Z', b"I"));
                    }
                    FrontendFrame::Message(m) => match m.kind() {
                        FrontendKind::Query => {
                            let sql = m.query_sql().unwrap().to_string();
                            note(format!("Query:{sql}"));
                            out.extend_from_slice(&encode_message(b'C', tag_for(&sql)));
                            out.extend_from_slice(&encode_message(b'Z', b"I"));
                        }
                        FrontendKind::Parse => {
                            parsed = m.parse_sql().unwrap().1.to_string();
                            note(format!("Parse:{parsed}"));
                            out.extend_from_slice(&encode_message(b'1', &[]));
                        }
                        FrontendKind::Bind => {
                            note("Bind".to_string());
                            out.extend_from_slice(&encode_message(b'2', &[]));
                        }
                        FrontendKind::Execute => {
                            note("Execute".to_string());
                            out.extend_from_slice(&encode_message(b'C', tag_for(&parsed)));
                        }
                        FrontendKind::Sync => {
                            note("Sync".to_string());
                            out.extend_from_slice(&encode_message(b'Z', b"I"));
                        }
                        FrontendKind::Terminate => {
                            note("Terminate".to_string());
                            return;
                        }
                        other => note(format!("{other:?}")),
                    },
                }
                // The client may be gone by now, which is what some tests want.
                let _ = sock.write_all(&out).await;
            }
        }
    });
    (addr, log, task)
}

type Outcome = Result<ConnectionStats, ProxyError>;

async fn proxy_with(
    upstream: String,
    configure: impl FnOnce(Proxy) -> Proxy,
) -> (
    std::net::SocketAddr,
    UnboundedReceiver<Event>,
    JoinHandle<Outcome>,
) {
    let mut proxy = configure(Proxy::bind("127.0.0.1:0", upstream).await.unwrap());
    let events = proxy.events();
    let addr = proxy.local_addr().unwrap();
    (
        addr,
        events,
        tokio::spawn(async move { proxy.accept_one().await }),
    )
}

async fn joined<T>(task: JoinHandle<T>) -> T {
    tokio::time::timeout(STEP, task)
        .await
        .expect("task timed out")
        .expect("task panicked")
}

fn drain(events: &mut UnboundedReceiver<Event>) -> Vec<Event> {
    let mut all = Vec::new();
    while let Ok(e) = events.try_recv() {
        all.push(e);
    }
    all
}

fn faults(events: Vec<Event>) -> Vec<FaultEvent> {
    events
        .into_iter()
        .filter_map(|e| match e {
            Event::Fault(f) => Some(f),
            _ => None,
        })
        .collect()
}

/// Connects a client through the proxy and completes the startup.
async fn logged_in(addr: std::net::SocketAddr) -> Client {
    let mut client = Client::connect(addr).await;
    client.send(&startup("app", "app")).await;
    client.read_until_ready().await;
    client
}

#[tokio::test]
async fn the_reply_to_a_commit_is_dropped_and_the_connection_is_cut() {
    let (upstream, log, server) = scripted_server().await;
    let (addr, mut events, proxy) =
        proxy_with(upstream, |p| p.with_rule(Rule::drop_commit_reply())).await;
    let mut client = logged_in(addr).await;

    client.send(&query("SELECT 1")).await;
    client.read_until_ready().await;
    client.send(&query("COMMIT")).await;
    // Not a byte of the reply arrives: the connection just ends.
    assert_eq!(client.read_to_cut().await, Vec::<u8>::new());

    let stats = joined(proxy).await.expect("a cut is not an error");
    assert!(stats.cut);
    assert_eq!(stats.faults, 1);
    assert_eq!(stats.swallowed_frames, 2); // CommandComplete and ReadyForQuery
    assert_eq!(stats.frontend_frames, 3); // startup, SELECT, COMMIT
    assert_eq!(stats.backend_frames, 3 + 2);

    // The server got the COMMIT, and saw the cut afterwards.
    joined(server).await;
    assert_eq!(
        labels(&log),
        ["startup", "Query:SELECT 1", "Query:COMMIT", "eof"]
    );

    let seen = faults(drain(&mut events));
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].fault, FaultKind::DropReply);
    assert_eq!(seen[0].connection, 1);
    assert_eq!(
        seen[0].message,
        MessageKind::Backend(BackendKind::CommandComplete)
    );
}

#[tokio::test]
async fn the_reply_to_a_commit_in_the_extended_protocol_is_dropped_too() {
    let (upstream, log, server) = scripted_server().await;
    let (addr, _events, proxy) =
        proxy_with(upstream, |p| p.with_rule(Rule::drop_commit_reply())).await;
    let mut client = logged_in(addr).await;

    let mut batch = Vec::new();
    batch.extend_from_slice(&parse("COMMIT"));
    batch.extend_from_slice(&bind());
    batch.extend_from_slice(&execute());
    batch.extend_from_slice(&sync());
    client.send(&batch).await;

    // ParseComplete and BindComplete come before the COMMIT tag and are
    // delivered; the tag and ReadyForQuery are not.
    let got = client.read_to_cut().await;
    assert_eq!(
        got,
        [
            encode_message(b'1', &[]).to_vec(),
            encode_message(b'2', &[]).to_vec()
        ]
        .concat()
    );
    let stats = joined(proxy).await.unwrap();
    assert_eq!(stats.swallowed_frames, 2);
    joined(server).await;
    assert_eq!(
        labels(&log),
        ["startup", "Parse:COMMIT", "Bind", "Execute", "Sync", "eof"]
    );
}

#[tokio::test]
async fn only_the_chosen_commit_loses_its_reply() {
    let (upstream, _log, _server) = scripted_server().await;
    let rule = Rule::new(Matcher::commit_complete().nth(2), Action::DropReply).unwrap();
    let (addr, _events, proxy) = proxy_with(upstream, |p| p.with_rule(rule)).await;
    let mut client = logged_in(addr).await;

    client.send(&query("COMMIT")).await;
    let first = client.read_until_ready().await;
    assert_eq!(first[0].command_tag(), Some("COMMIT"));
    client.send(&query("COMMIT")).await;
    assert!(client.read_to_cut().await.is_empty());
    assert!(joined(proxy).await.unwrap().cut);
}

#[tokio::test]
async fn a_commit_cut_before_it_is_sent_never_reaches_the_server() {
    let (upstream, log, server) = scripted_server().await;
    let rule = Rule::new(Matcher::commit_request(), Action::CutBefore).unwrap();
    let (addr, mut events, proxy) = proxy_with(upstream, |p| p.with_rule(rule)).await;
    let mut client = logged_in(addr).await;

    client.send(&query("SELECT 1")).await;
    client.read_until_ready().await;
    client.send(&query("COMMIT")).await;
    assert!(client.read_to_cut().await.is_empty());

    let stats = joined(proxy).await.unwrap();
    assert!(stats.cut);
    assert_eq!(stats.frontend_frames, 2); // startup, SELECT
    joined(server).await;
    assert_eq!(labels(&log), ["startup", "Query:SELECT 1", "eof"]);
    assert_eq!(faults(drain(&mut events))[0].fault, FaultKind::CutBefore);
}

#[tokio::test]
async fn cut_after_n_client_messages_delivers_the_nth_and_no_reply() {
    let (upstream, log, server) = scripted_server().await;
    let (addr, mut events, proxy) = proxy_with(upstream, |p| {
        p.with_rule(Rule::cut_after(Direction::Frontend, 2))
    })
    .await;
    // The startup frame is not a message and is not counted.
    let mut client = logged_in(addr).await;

    client.send(&query("one")).await;
    client.read_until_ready().await;
    client.send(&query("two")).await;
    assert!(client.read_to_cut().await.is_empty());

    let stats = joined(proxy).await.unwrap();
    assert!(stats.cut);
    assert_eq!(stats.frontend_frames, 3);
    joined(server).await;
    assert_eq!(labels(&log), ["startup", "Query:one", "Query:two", "eof"]);
    let seen = faults(drain(&mut events));
    assert_eq!(seen[0].fault, FaultKind::CutAfter);
    assert_eq!(seen[0].occurrence, 2);
}

#[tokio::test]
async fn cut_after_n_server_messages_delivers_the_nth() {
    let (upstream, _log, _server) = scripted_server().await;
    let (addr, _events, proxy) = proxy_with(upstream, |p| {
        p.with_rule(Rule::cut_after(Direction::Backend, 2))
    })
    .await;
    let mut client = Client::connect(addr).await;
    client.send(&startup("app", "app")).await;

    // The hello is Authentication, BackendKeyData, ReadyForQuery: two arrive.
    let got = client.read_to_cut().await;
    let expected = [
        encode_message(b'R', &0u32.to_be_bytes()).to_vec(),
        encode_message(b'K', &[0, 0, 0, 1, 0, 0, 0, 2]).to_vec(),
    ]
    .concat();
    assert_eq!(got, expected);
    let stats = joined(proxy).await.unwrap();
    assert_eq!(stats.backend_frames, 2);
    assert!(stats.cut);
}

#[tokio::test]
async fn a_delay_holds_the_message_and_the_other_direction_with_it() {
    let (upstream, log, _server) = scripted_server().await;
    let delay = Duration::from_millis(400);
    let rule = Rule::new(
        Matcher::backend(BackendKind::CommandComplete).nth(1),
        Action::delay(delay),
    )
    .unwrap();
    let (addr, mut events, proxy) = proxy_with(upstream, |p| p.with_rule(rule)).await;
    let mut client = logged_in(addr).await;

    let sent = Instant::now();
    client.send(&query("first")).await;
    // The server answers at once; the proxy now sits on the CommandComplete.
    // A second query sent while it waits is not read, so the server cannot
    // see it before the delay is over.
    tokio::time::sleep(Duration::from_millis(100)).await;
    client.send(&query("second")).await;
    let first_reply = client.read_until_ready().await;
    let reply_after = sent.elapsed();
    client.read_until_ready().await;

    assert_eq!(first_reply[0].command_tag(), Some("SELECT 1"));
    assert!(reply_after >= delay, "reply after {reply_after:?}");
    let first_seen = time_of(&log, "Query:first");
    let second_seen = time_of(&log, "Query:second");
    assert!(
        second_seen.duration_since(first_seen) >= delay,
        "the other direction was not held: {:?}",
        second_seen.duration_since(first_seen)
    );

    client.send(&terminate()).await;
    let stats = joined(proxy).await.unwrap();
    assert!(!stats.cut);
    assert_eq!(stats.faults, 1);
    let seen = faults(drain(&mut events));
    assert_eq!(seen[0].fault, FaultKind::Delay(delay));
}

/// Runs `queries` simple queries through a proxy with a probabilistic rule and
/// returns the occurrences the rule fired on.
async fn fired_occurrences(seed: u64, queries: usize) -> Vec<u64> {
    let (upstream, _log, _server) = scripted_server().await;
    let rule = Rule::new(
        Matcher::frontend(FrontendKind::Query),
        Action::delay(Duration::ZERO),
    )
    .unwrap()
    .with_probability(0.5);
    let (addr, mut events, proxy) =
        proxy_with(upstream, |p| p.with_rule(rule).with_seed(seed)).await;
    let mut client = logged_in(addr).await;
    for i in 0..queries {
        client.send(&query(&format!("q{i}"))).await;
        client.read_until_ready().await;
    }
    client.send(&terminate()).await;
    joined(proxy).await.unwrap();
    faults(drain(&mut events))
        .into_iter()
        .map(|f| f.occurrence)
        .collect()
}

#[tokio::test]
async fn the_same_seed_picks_the_same_messages_and_another_seed_does_not() {
    let a = fired_occurrences(2024, 40).await;
    assert!(!a.is_empty() && a.len() < 40, "fired on {a:?}");
    assert_eq!(a, fired_occurrences(2024, 40).await);
    assert_ne!(a, fired_occurrences(2025, 40).await);
}

#[tokio::test]
async fn a_jittered_delay_waits_within_its_range() {
    let (upstream, _log, _server) = scripted_server().await;
    let rule = Rule::new(
        Matcher::frontend(FrontendKind::Query),
        Action::delay_between(Duration::from_millis(50), Duration::from_millis(150)),
    )
    .unwrap();
    let (addr, mut events, proxy) = proxy_with(upstream, |p| p.with_rule(rule).with_seed(5)).await;
    let mut client = logged_in(addr).await;
    for _ in 0..3 {
        client.send(&query("q")).await;
        client.read_until_ready().await;
    }
    client.send(&terminate()).await;
    joined(proxy).await.unwrap();
    let waits: Vec<Duration> = faults(drain(&mut events))
        .into_iter()
        .map(|f| match f.fault {
            FaultKind::Delay(d) => d,
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(waits.len(), 3);
    assert!(
        waits
            .iter()
            .all(|d| (Duration::from_millis(50)..=Duration::from_millis(150)).contains(d))
    );
}

#[tokio::test]
async fn a_handler_sees_connections_and_faults_in_order() {
    let (upstream, _log, _server) = scripted_server().await;
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let sink = seen.clone();
    let proxy = Proxy::bind("127.0.0.1:0", upstream)
        .await
        .unwrap()
        .with_rule(Rule::cut_after(Direction::Frontend, 1).named("cut at once"))
        .with_event_handler(move |e| {
            sink.lock().unwrap().push(match e {
                Event::Connected { connection, .. } => format!("connected {connection}"),
                Event::Fault(f) => format!(
                    "fault {} {:?} {:?}",
                    f.connection,
                    f.rule_name.as_deref(),
                    f.fault
                ),
                other => format!("{other:?}"),
            });
        });
    let addr = proxy.local_addr().unwrap();
    let task = tokio::spawn(async move { proxy.accept_one().await });
    let mut client = logged_in(addr).await;
    client.send(&query("x")).await;
    client.read_to_cut().await;
    joined(task).await.unwrap();
    assert_eq!(
        *seen.lock().unwrap(),
        [
            "connected 1".to_string(),
            "fault 1 Some(\"cut at once\") CutAfter".to_string()
        ]
    );
}

#[tokio::test]
async fn run_reports_how_each_connection_ended_instead_of_swallowing_it() {
    // An upstream that is not there: the connect error must surface.
    let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead = probe.local_addr().unwrap().to_string();
    drop(probe);
    let mut proxy = Proxy::bind("127.0.0.1:0", dead).await.unwrap();
    let mut events = proxy.events();
    let addr = proxy.local_addr().unwrap();
    let serving = tokio::spawn(proxy.run());
    let _client = Client::connect(addr).await;

    let mut closed = None;
    while closed.is_none() {
        match tokio::time::timeout(STEP, events.recv())
            .await
            .expect("no event")
        {
            Some(Event::Closed {
                connection,
                outcome,
            }) => closed = Some((connection, outcome)),
            Some(_) => {}
            None => panic!("the channel closed"),
        }
    }
    let (connection, outcome) = closed.unwrap();
    assert_eq!(connection, 1);
    assert!(
        matches!(outcome, Err(ProxyError::Connect(_))),
        "{outcome:?}"
    );
    serving.abort();
}

#[tokio::test]
async fn run_numbers_connections_and_reports_a_clean_end_with_its_stats() {
    let (upstream, _log, _server) = scripted_server().await;
    let mut proxy = Proxy::bind("127.0.0.1:0", upstream).await.unwrap();
    let mut events = proxy.events();
    let addr = proxy.local_addr().unwrap();
    let serving = tokio::spawn(proxy.run());

    let mut client = logged_in(addr).await;
    client.send(&terminate()).await;
    let mut got = Vec::new();
    while !matches!(got.last(), Some(Event::Closed { .. })) {
        got.push(
            tokio::time::timeout(STEP, events.recv())
                .await
                .expect("no event")
                .expect("channel open"),
        );
    }
    assert!(matches!(got[0], Event::Connected { connection: 1, .. }));
    match &got[1] {
        Event::Closed {
            connection: 1,
            outcome: Ok(stats),
        } => {
            assert_eq!(stats.frontend_frames, 2); // startup, Terminate
            assert!(!stats.cut);
        }
        other => panic!("unexpected {other:?}"),
    }
    serving.abort();
}

#[tokio::test]
async fn a_server_that_closes_in_the_middle_of_a_dropped_reply_ends_the_connection_quietly() {
    // CommandComplete(COMMIT), then the server goes away before ReadyForQuery.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 256];
        let _ = sock.read(&mut buf).await.unwrap();
        sock.write_all(&encode_message(b'C', b"COMMIT\0"))
            .await
            .unwrap();
    });
    let (addr, _events, proxy) =
        proxy_with(upstream, |p| p.with_rule(Rule::drop_commit_reply())).await;
    let mut client = Client::connect(addr).await;
    client.send(&startup("app", "app")).await;
    assert!(client.read_to_cut().await.is_empty());
    let stats = joined(proxy)
        .await
        .expect("a server hang-up is not an error");
    assert_eq!(stats.swallowed_frames, 1);
}
