//! Rules and events, against a scripted in-process server. Needs no database.

mod common;

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::*;
use pg_faults::message::{BackendKind, FrontendKind};
use pg_faults::{
    Action, ConnectionStats, Direction, Event, FaultEvent, FaultKind, Matcher, MessageKind, Proxy,
    ProxyError, Rule, encode_message,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::task::JoinHandle;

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
async fn a_cut_before_matched_sql_never_reaches_the_server() {
    let (upstream, log, server) = scripted_server().await;
    let rule = "cut-before:sql_contains=insert into orders@2"
        .parse::<Rule>()
        .unwrap();
    let (addr, mut events, proxy) = proxy_with(upstream, |p| p.with_rule(rule)).await;
    let mut client = logged_in(addr).await;

    // The first match and the statements that do not match go through.
    client.send(&query("INSERT INTO orders VALUES (1)")).await;
    client.read_until_ready().await;
    client.send(&query("SELECT * FROM orders")).await;
    client.read_until_ready().await;
    client.send(&query("INSERT INTO ORDERS VALUES (2)")).await;
    assert!(client.read_to_cut().await.is_empty());

    let stats = joined(proxy).await.unwrap();
    assert!(stats.cut);
    joined(server).await;
    assert_eq!(
        labels(&log),
        [
            "startup",
            "Query:INSERT INTO orders VALUES (1)",
            "Query:SELECT * FROM orders",
            "eof"
        ]
    );
    let seen = faults(drain(&mut events));
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].fault, FaultKind::CutBefore);
    assert_eq!(seen[0].occurrence, 2);
    assert_eq!(seen[0].message, MessageKind::Frontend(FrontendKind::Query));
}

#[tokio::test]
async fn sql_text_is_matched_each_time_a_prepared_statement_runs() {
    let (upstream, log, server) = scripted_server().await;
    let rule = "cut-before:sql_contains=insert into orders@2"
        .parse::<Rule>()
        .unwrap();
    let (addr, mut events, proxy) = proxy_with(upstream, |p| p.with_rule(rule)).await;
    let mut client = logged_in(addr).await;

    // Parsed once; the Parse runs nothing and is not counted.
    client
        .send(&[parse_named("s1", "INSERT INTO orders VALUES (1)"), sync()].concat())
        .await;
    client.read_until_ready().await;
    client.send(&run_prepared("s1")).await;
    client.read_until_ready().await;
    client.send(&run_prepared("s1")).await;
    assert!(client.read_to_cut().await.is_empty());

    assert!(joined(proxy).await.unwrap().cut);
    joined(server).await;
    assert_eq!(
        labels(&log),
        [
            "startup",
            "Parse:INSERT INTO orders VALUES (1)",
            "Sync",
            "Bind",
            "Execute",
            "Sync",
            "Bind",
            "eof"
        ]
    );
    let seen = faults(drain(&mut events));
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].occurrence, 2);
    assert_eq!(
        seen[0].message,
        MessageKind::Frontend(FrontendKind::Execute)
    );
}

#[tokio::test]
async fn a_cut_before_a_matched_execute_sends_parse_and_bind_only() {
    let (upstream, log, server) = scripted_server().await;
    let rule = Rule::new(
        Matcher::sql_contains("insert into orders"),
        Action::CutBefore,
    )
    .unwrap();
    let (addr, _events, proxy) = proxy_with(upstream, |p| p.with_rule(rule)).await;
    let mut client = logged_in(addr).await;

    let mut batch = Vec::new();
    batch.extend_from_slice(&parse("INSERT INTO orders VALUES (1)"));
    batch.extend_from_slice(&bind());
    batch.extend_from_slice(&execute());
    batch.extend_from_slice(&sync());
    client.send(&batch).await;
    client.read_to_cut().await;

    assert!(joined(proxy).await.unwrap().cut);
    joined(server).await;
    assert_eq!(
        labels(&log),
        [
            "startup",
            "Parse:INSERT INTO orders VALUES (1)",
            "Bind",
            "eof"
        ]
    );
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

#[tokio::test]
async fn a_one_way_delay_on_a_reply_lets_the_client_go_on() {
    let (upstream, log, _server) = scripted_server().await;
    let delay = Duration::from_millis(1000);
    let rule = Rule::new(
        Matcher::backend(BackendKind::CommandComplete).nth(1),
        Action::delay_one_way(delay),
    )
    .unwrap();
    let (addr, mut events, proxy) = proxy_with(upstream, |p| p.with_rule(rule)).await;
    let mut client = logged_in(addr).await;

    let sent = Instant::now();
    client.send(&query("COMMIT")).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    client.send(&query("second")).await;
    let first_reply = client.read_until_ready().await;
    let reply_after = sent.elapsed();
    let second_reply = client.read_until_ready().await;

    // The held reply still comes first, whole, and after the wait.
    assert!(reply_after >= delay, "reply after {reply_after:?}");
    assert_eq!(first_reply[0].command_tag(), Some("COMMIT"));
    assert_eq!(second_reply[0].command_tag(), Some("SELECT 1"));
    // Meanwhile the server got the second query.
    let second_seen = time_of(&log, "Query:second").duration_since(sent);
    assert!(second_seen < delay, "held as well: {second_seen:?}");

    client.send(&terminate()).await;
    let stats = joined(proxy).await.unwrap();
    assert_eq!((stats.faults, stats.cut), (1, false));
    // The startup message, two queries, Terminate; the login, two replies.
    assert_eq!((stats.frontend_frames, stats.backend_frames), (4, 7));
    let seen = faults(drain(&mut events));
    assert_eq!(seen[0].fault, FaultKind::DelayOneWay(delay));
}

#[tokio::test]
async fn a_one_way_delay_on_a_query_lets_earlier_replies_through_and_keeps_the_order() {
    let (upstream, log, _server) = scripted_server().await;
    let delay = Duration::from_millis(1000);
    let rule = Rule::new(
        Matcher::frontend(FrontendKind::Query).nth(2),
        Action::delay_one_way(delay),
    )
    .unwrap();
    let (addr, _events, proxy) = proxy_with(upstream, |p| p.with_rule(rule)).await;
    let mut client = logged_in(addr).await;

    let sent = Instant::now();
    // All in one write: the third query is already at the proxy when the
    // second is held back, and must not overtake it.
    let batch = [query("first"), query("second"), query("third")].concat();
    client.send(&batch).await;
    client.read_until_ready().await;
    let first_after = sent.elapsed();
    client.read_until_ready().await;
    client.read_until_ready().await;
    assert!(
        first_after < delay,
        "the first reply was held: {first_after:?}"
    );
    assert!(time_of(&log, "Query:second").duration_since(sent) >= delay);

    client.send(&terminate()).await;
    joined(proxy).await.unwrap();
    assert_eq!(
        labels(&log)[1..4],
        ["Query:first", "Query:second", "Query:third"]
    );
}

#[tokio::test]
async fn one_way_delays_in_both_directions_run_side_by_side() {
    let (upstream, log, _server) = scripted_server().await;
    let delay = Duration::from_millis(600);
    let rules = vec![
        Rule::new(
            Matcher::backend(BackendKind::CommandComplete).nth(1),
            Action::delay_one_way(delay),
        )
        .unwrap(),
        Rule::new(
            Matcher::frontend(FrontendKind::Query).nth(2),
            Action::delay_one_way(delay),
        )
        .unwrap(),
    ];
    let (addr, _events, proxy) = proxy_with(upstream, |p| p.with_rules(rules)).await;
    let mut client = logged_in(addr).await;

    let sent = Instant::now();
    client
        .send(&[query("first"), query("second")].concat())
        .await;
    client.read_until_ready().await;
    client.read_until_ready().await;
    let took = sent.elapsed();
    assert!(time_of(&log, "Query:second").duration_since(sent) >= delay);
    assert!(
        took >= delay && took < 2 * delay,
        "one after the other: {took:?}"
    );

    client.send(&terminate()).await;
    assert_eq!(joined(proxy).await.unwrap().faults, 2);
}

#[tokio::test]
async fn a_cut_on_the_other_direction_ends_a_one_way_delay() {
    let (upstream, _log, _server) = scripted_server().await;
    let rules = vec![
        Rule::new(
            Matcher::commit_complete(),
            Action::delay_one_way(Duration::from_secs(3600)),
        )
        .unwrap(),
        Rule::new(
            Matcher::frontend(FrontendKind::Query).nth(2),
            Action::CutBefore,
        )
        .unwrap(),
    ];
    let (addr, mut events, proxy) = proxy_with(upstream, |p| p.with_rules(rules)).await;
    let mut client = logged_in(addr).await;

    client.send(&query("COMMIT")).await;
    // Once the delay is reported the reply is held.
    while !matches!(events.recv().await, Some(Event::Fault(_))) {}
    client.send(&query("second")).await;
    // The held reply is lost with the connection.
    assert!(client.read_to_cut().await.is_empty());
    let stats = joined(proxy).await.unwrap();
    assert!(stats.cut);
    assert_eq!((stats.faults, stats.backend_frames), (2, 3));
}

/// A server that answers the startup message and then only listens. Its task
/// returns every byte after the startup message, and whether the stream ended
/// in order (false for a reset).
async fn recording_server() -> (String, JoinHandle<(Vec<u8>, bool)>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream = listener.local_addr().unwrap().to_string();
    let task = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut hello = vec![0u8; startup("app", "app").len()];
        sock.read_exact(&mut hello).await.unwrap();
        sock.write_all(&encode_message(b'Z', b"I")).await.unwrap();
        let mut got = Vec::new();
        let ended = sock.read_to_end(&mut got).await;
        (got, ended.is_ok())
    });
    (upstream, task)
}

/// Sizes around the parts of a frame of `len` bytes, each with the number of
/// bytes that may arrive: never the whole frame.
fn cut_sizes(len: usize) -> Vec<(usize, usize)> {
    let mut sizes: Vec<_> = [1, 3, 5, 7, len - 1].map(|n| (n, n)).to_vec();
    sizes.extend([len, len + 1, usize::MAX].map(|n| (n, len - 1)));
    sizes
}

#[tokio::test]
async fn a_client_message_cut_inside_reaches_the_server_only_in_part() {
    let message = query("COMMIT");
    for (bytes, sent) in cut_sizes(message.len()) {
        let (upstream, server) = recording_server().await;
        let rule = Rule::new(Matcher::commit_request(), Action::CutInside { bytes }).unwrap();
        let (addr, mut events, proxy) = proxy_with(upstream, |p| p.with_rule(rule)).await;
        let mut client = logged_in(addr).await;
        let before = query("SELECT 1");
        // What follows the message in the same write must not arrive either.
        client
            .send(&[&before[..], &message, &query("SELECT 2")].concat())
            .await;
        assert!(client.read_to_cut().await.is_empty());

        let (got, in_order) = joined(server).await;
        assert_eq!(got, [&before[..], &message[..sent]].concat(), "{bytes}");
        assert!(in_order, "{bytes}: the server saw a reset");
        let stats = joined(proxy).await.expect("a cut is not an error");
        assert!(stats.cut);
        assert_eq!(stats.faults, 1);
        assert_eq!(stats.frontend_frames, 2); // startup, SELECT 1
        let seen = faults(drain(&mut events));
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].fault, FaultKind::CutInside { sent });
        assert_eq!(seen[0].message, MessageKind::Frontend(FrontendKind::Query));
    }
}

#[tokio::test]
async fn a_server_message_cut_inside_reaches_the_client_only_in_part() {
    let message = encode_message(b'C', b"COMMIT\0");
    for (bytes, sent) in cut_sizes(message.len()) {
        let (upstream, log, server) = scripted_server().await;
        let rule = Rule::new(Matcher::commit_complete(), Action::CutInside { bytes }).unwrap();
        let (addr, mut events, proxy) = proxy_with(upstream, |p| p.with_rule(rule)).await;
        let mut client = logged_in(addr).await;
        client.send(&query("COMMIT")).await;

        assert_eq!(client.read_to_cut().await, message[..sent], "{bytes}");
        let stats = joined(proxy).await.expect("a cut is not an error");
        assert!(stats.cut);
        assert_eq!(stats.faults, 1);
        assert_eq!(stats.backend_frames, 3); // the answer to the startup
        assert_eq!(stats.swallowed_frames, 0);
        // The server had the whole COMMIT, and saw the cut afterwards.
        joined(server).await;
        assert_eq!(labels(&log), ["startup", "Query:COMMIT", "eof"]);
        let seen = faults(drain(&mut events));
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].fault, FaultKind::CutInside { sent });
    }
}

#[tokio::test]
async fn a_large_part_of_a_message_arrives_before_the_connection_ends() {
    let message = query(&"x".repeat(4 << 20));
    let bytes = message.len() - 100;
    let (upstream, server) = recording_server().await;
    let rule = Rule::new(
        Matcher::frontend(FrontendKind::Query),
        Action::CutInside { bytes },
    )
    .unwrap();
    let (addr, _events, proxy) = proxy_with(upstream, |p| p.with_rule(rule)).await;
    let mut client = logged_in(addr).await;
    client.send(&message).await;

    let (got, in_order) = joined(server).await;
    assert_eq!(got.len(), bytes);
    assert!(got[..] == message[..bytes] && in_order);
    assert!(joined(proxy).await.unwrap().cut);
}

/// A second handle on one end of the proxy, for [`send_at_the_fault`].
type Sender = Arc<Mutex<Option<std::net::TcpStream>>>;

/// Keeps a second handle on `stream` in `sender`, and gives `stream` a small
/// receive buffer, so that what it does not read stays queued at the proxy.
fn share(stream: tokio::net::TcpStream, sender: &Sender) -> tokio::net::TcpStream {
    let stream = stream.into_std().unwrap();
    tokio::net::TcpSocket::from_std_stream(stream.try_clone().unwrap())
        .set_recv_buffer_size(32 * 1024)
        .unwrap();
    *sender.lock().unwrap() = Some(stream.try_clone().unwrap());
    tokio::net::TcpStream::from_std(stream).unwrap()
}

/// A proxy that is sent `bytes` through `sender` when `rule` fires.
///
/// The handler runs just before the cut, on the task that serves the
/// connection, so these bytes are unread when the proxy closes. Closing a
/// socket with unread bytes resets the connection and drops what is still
/// queued for the peer, unless the proxy takes care.
async fn send_at_the_fault(
    upstream: String,
    rule: Rule,
    bytes: bytes::Bytes,
) -> (std::net::SocketAddr, Sender, JoinHandle<Outcome>) {
    let sender = Sender::default();
    let late = sender.clone();
    let proxy = Proxy::bind("127.0.0.1:0", upstream)
        .await
        .unwrap()
        .with_rule(rule)
        .with_event_handler(move |event| {
            if let Event::Fault(_) = event {
                use std::io::Write;
                let mut sock = late.lock().unwrap().take().expect("one fault");
                sock.write_all(&bytes).unwrap();
                // Loopback can take a moment to deliver, and the proxy does
                // not wait for bytes that arrive after it has closed.
                std::thread::sleep(Duration::from_millis(50));
            }
        });
    let addr = proxy.local_addr().unwrap();
    let task = tokio::spawn(async move { proxy.accept_one().await });
    (addr, sender, task)
}

/// Waits, so that most of what was sent stays queued at the proxy, then checks
/// that `expected` arrives and the stream ends in order.
async fn assert_all_arrives(stream: &mut tokio::net::TcpStream, expected: &[u8]) {
    tokio::time::sleep(Duration::from_millis(200)).await;
    let mut got = Vec::new();
    let end = tokio::time::timeout(STEP, stream.read_to_end(&mut got))
        .await
        .expect("the connection was not cut");
    assert_eq!(got.len(), expected.len(), "{end:?}");
    assert!(got == expected);
    end.expect("the stream ends in order, not with a reset");
}

/// The server answers a query with a large DataRow, a CommandComplete and
/// ReadyForQuery. The client is slow to read and has sent bytes the proxy
/// never reads; still the first `arrives(row length)` bytes of the answer must
/// reach it.
async fn slow_client(rule: Rule, arrives: impl Fn(usize) -> usize) {
    let row = encode_message(b'D', &vec![7u8; 1 << 20]);
    let reply = [
        &row[..],
        &encode_message(b'C', b"SELECT 1\0"),
        &encode_message(b'Z', b"I"),
    ]
    .concat();
    let expected = reply[..arrives(row.len())].to_vec();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 256];
        let _ = sock.read(&mut buf).await.unwrap();
        sock.write_all(&encode_message(b'Z', b"I")).await.unwrap();
        let _ = sock.read(&mut buf).await.unwrap();
        // The proxy may cut before it has read all of it.
        let _ = sock.write_all(&reply).await;
        let _ = sock.read(&mut buf).await;
    });

    let (addr, sender, proxy) = send_at_the_fault(upstream, rule, query("more")).await;
    let mut client = logged_in(addr).await;
    client.stream = share(client.stream, &sender);
    client.send(&query("SELECT 1")).await;
    assert_all_arrives(&mut client.stream, &expected).await;
    assert!(joined(proxy).await.unwrap().cut);
}

#[tokio::test]
async fn a_part_that_is_still_queued_survives_a_cut_inside() {
    let bytes = (1 << 20) - 1000;
    let row = Matcher::backend(BackendKind::DataRow);
    let rule = Rule::new(row, Action::CutInside { bytes }).unwrap();
    slow_client(rule, |_| bytes).await;
}

#[tokio::test]
async fn a_message_that_is_still_queued_survives_a_cut_after_it() {
    let row = Matcher::backend(BackendKind::DataRow);
    slow_client(Rule::new(row, Action::CutAfter).unwrap(), |row| row).await;
}

#[tokio::test]
async fn an_earlier_message_that_is_still_queued_survives_a_cut_before() {
    let tag = Matcher::command_complete("SELECT 1");
    slow_client(Rule::new(tag, Action::CutBefore).unwrap(), |row| row).await;
}

#[tokio::test]
async fn an_earlier_message_that_is_still_queued_survives_a_dropped_reply() {
    let tag = Matcher::command_complete("SELECT 1");
    slow_client(Rule::new(tag, Action::DropReply).unwrap(), |row| row).await;
}

#[tokio::test]
async fn a_cut_on_a_server_message_loses_nothing_that_was_sent_to_the_server() {
    // The other side of the cut: the server is slow to read a large query that
    // was forwarded, and has sent bytes the proxy never reads.
    let rule = Rule::new(Matcher::command_complete("SELECT 1"), Action::CutBefore).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream = listener.local_addr().unwrap().to_string();
    let (addr, sender, proxy) = send_at_the_fault(upstream, rule, encode_message(b'Z', b"I")).await;
    let large = query(&"x".repeat(1 << 20));
    let expected = large.clone();
    let server = tokio::spawn(async move {
        let (sock, _) = listener.accept().await.unwrap();
        let mut sock = share(sock, &sender);
        let mut hello = vec![0u8; startup("app", "app").len()];
        sock.read_exact(&mut hello).await.unwrap();
        sock.write_all(&encode_message(b'Z', b"I")).await.unwrap();
        // The proxy is forwarding the query once its first byte is here.
        let mut first = [0u8; 1];
        sock.read_exact(&mut first).await.unwrap();
        sock.write_all(&encode_message(b'C', b"SELECT 1\0"))
            .await
            .unwrap();
        assert_all_arrives(&mut sock, &expected[1..]).await;
    });
    let mut client = logged_in(addr).await;
    client.send(&large).await;
    assert!(client.read_to_cut().await.is_empty());
    joined(server).await;
    assert!(joined(proxy).await.unwrap().cut);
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
    // The port stays bound, without listening, so that no test running at the
    // same time is given it.
    let bound = tokio::net::TcpSocket::new_v4().unwrap();
    bound.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let dead = bound.local_addr().unwrap().to_string();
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
