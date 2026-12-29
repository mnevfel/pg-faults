//! The `pg-faults` binary, run as a process in front of the scripted server
//! from `common`. Needs no database.

mod common;

use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

use common::*;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

const BIN: &str = env!("CARGO_BIN_EXE_pg-faults");

/// A running binary and the lines it writes to stderr. Killed on drop, so a
/// failed assertion does not leave a proxy behind.
struct Cli {
    child: Child,
    lines: UnboundedReceiver<String>,
    seen: Vec<String>,
}

impl Cli {
    fn start(args: &[&str]) -> Self {
        let mut child = Command::new(BIN)
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("start pg-faults");
        let stderr = child.stderr.take().unwrap();
        let (tx, lines) = unbounded_channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        Self {
            child,
            lines,
            seen: Vec::new(),
        }
    }

    /// The next stderr line that contains `needle`; earlier lines are skipped.
    async fn line_with(&mut self, needle: &str) -> String {
        let found = tokio::time::timeout(STEP, async {
            while let Some(line) = self.lines.recv().await {
                self.seen.push(line.clone());
                if line.contains(needle) {
                    return Some(line);
                }
            }
            None
        })
        .await;
        match found {
            Ok(Some(line)) => line,
            _ => panic!("no line with `{needle}`; stderr so far: {:#?}", self.seen),
        }
    }
}

impl Drop for Cli {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The text between `before` and the next `"` in `line`.
fn json_field<'a>(line: &'a str, before: &str) -> &'a str {
    let start = line
        .find(before)
        .unwrap_or_else(|| panic!("no {before} in {line}"))
        + before.len();
    let end = start + line[start..].find('"').expect("closing quote");
    &line[start..end]
}

/// Starts the binary in front of a scripted server and logs a client in.
async fn started(extra: &[&str], listening: &str) -> (Cli, Log, Client) {
    let (upstream, log, _server) = scripted_server().await;
    let mut args = vec!["--listen", "127.0.0.1:0", "--upstream", upstream.as_str()];
    args.extend_from_slice(extra);
    let mut cli = Cli::start(&args);

    let ready = cli.line_with(listening).await;
    let listen = if ready.contains("\"listen\":\"") {
        json_field(&ready, "\"listen\":\"").to_owned()
    } else {
        ready
            .strip_prefix("listening on ")
            .and_then(|r| r.split(',').next())
            .expect("listening line")
            .to_owned()
    };
    let mut client = Client::connect(listen.parse().unwrap()).await;
    client.expect_ssl_declined().await;
    client.send(&startup("app", "app")).await;
    client.read_until_ready().await;
    (cli, log, client)
}

/// A client COMMITs through the binary, whose rule drops the reply: the server
/// commits, the client sees the connection die. Returns the proxy's lines.
async fn lost_commit(extra: &[&str], listening: &str) -> (Cli, Log) {
    let (cli, log, mut client) = started(extra, listening).await;
    client.send(&query("COMMIT")).await;
    let received = client.read_to_cut().await;
    assert!(
        received.is_empty(),
        "the reply to COMMIT arrived: {received:?}"
    );
    assert!(
        labels(&log).contains(&"Query:COMMIT".to_string()),
        "the server never saw the COMMIT"
    );
    (cli, log)
}

#[tokio::test]
async fn a_lost_commit_reply_is_reported_as_json_lines() {
    let (mut cli, _log) = lost_commit(
        &[
            "--rule",
            "drop-commit-reply,name=lost reply",
            "--seed",
            "5",
            "--json",
        ],
        "\"event\":\"listening\"",
    )
    .await;

    let fault = cli.line_with("\"event\":\"fault\"").await;
    assert!(fault.contains("\"connection\":1"), "{fault}");
    assert!(fault.contains("\"rule\":0"), "{fault}");
    assert!(fault.contains("\"name\":\"lost reply\""), "{fault}");
    assert!(fault.contains("\"direction\":\"backend\""), "{fault}");
    assert!(fault.contains("\"message\":\"CommandComplete\""), "{fault}");
    assert!(fault.contains("\"fault\":\"drop_reply\""), "{fault}");
    assert!(fault.contains("\"delay_us\":null"), "{fault}");
    assert!(fault.contains("\"sent_bytes\":null"), "{fault}");

    let closed = cli.line_with("\"event\":\"closed\"").await;
    assert!(closed.contains("\"ok\":true"), "{closed}");
    assert!(closed.contains("\"cut\":true"), "{closed}");
    assert!(
        closed.contains("\"declined_encryption_requests\":1"),
        "{closed}"
    );
    assert!(
        cli.seen.iter().any(|l| l.contains("\"seed\":5")),
        "the listening line has the seed: {:?}",
        cli.seen
    );
}

#[tokio::test]
async fn a_lost_commit_reply_is_reported_as_text_by_default() {
    let (mut cli, _log) = lost_commit(&["--rule", "drop-commit-reply"], "listening on ").await;

    let fault = cli.line_with(" fault: ").await;
    assert!(
        fault.ends_with(
            "conn 1 fault: drop_reply on backend CommandComplete (rule 0, occurrence 1)"
        ),
        "{fault}"
    );
    let closed = cli.line_with(" closed: ").await;
    assert!(
        closed
            .ends_with("1 encryption request declined, 1 fault, 2 frames swallowed, cut by a rule"),
        "{closed}"
    );
}

#[tokio::test]
async fn a_cut_inside_a_message_reports_the_bytes_that_were_sent() {
    let reply = b"C\0\0\0\x0bCOMMIT\0";
    for (bytes, sent, text) in [("1", 1, "1 byte"), ("500", 11, "11 bytes")] {
        let spec = format!("cut-inside:commit_complete:{bytes}");

        let (mut cli, _log, mut client) =
            started(&["--rule", &spec, "--json"], "\"event\":\"listening\"").await;
        client.send(&query("COMMIT")).await;
        assert_eq!(client.read_to_cut().await, reply[..sent]);
        let fault = cli.line_with("\"event\":\"fault\"").await;
        let end = format!("\"fault\":\"cut_inside\",\"delay_us\":null,\"sent_bytes\":{sent}}}");
        assert!(fault.ends_with(&end), "{fault}");
        // The message did not arrive, so it is not among the frames.
        let closed = cli.line_with("\"event\":\"closed\"").await;
        assert!(closed.contains("\"backend_frames\":3,"), "{closed}");
        assert!(closed.contains("\"cut\":true"), "{closed}");

        let (mut cli, _log, mut client) = started(&["--rule", &spec], "listening on ").await;
        client.send(&query("COMMIT")).await;
        assert_eq!(client.read_to_cut().await, reply[..sent]);
        let fault = cli.line_with(" fault: ").await;
        let end = format!(
            "conn 1 fault: cut_inside after {text} on backend CommandComplete (rule 0, occurrence 1)"
        );
        assert!(fault.ends_with(&end), "{fault}");
    }
}

#[test]
fn a_bad_rule_stops_the_start_with_exit_code_2() {
    let out = Command::new(BIN)
        .args(["--listen", "127.0.0.1:0", "--upstream", "127.0.0.1:1"])
        .args(["--rule", "cut-after:commit_complete@0"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("--rule 1 `cut-after:commit_complete@0`"),
        "{stderr}"
    );
    assert!(stderr.contains("bad occurrence"), "{stderr}");
}

#[test]
fn a_taken_port_is_reported_with_exit_code_1() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let listen = taken.local_addr().unwrap().to_string();
    let out = Command::new(BIN)
        .args(["--listen", &listen, "--upstream", "127.0.0.1:1"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains(&format!("cannot listen on {listen}")),
        "{stderr}"
    );
}

#[test]
fn help_goes_to_stdout_and_names_the_tls_limit() {
    let out = Command::new(BIN).arg("--help").output().unwrap();
    assert!(out.status.success());
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("sslmode=disable"), "{stdout}");
    assert!(stdout.contains("sslmode=require"), "{stdout}");
    assert!(out.stderr.is_empty());

    let version = Command::new(BIN).arg("--version").output().unwrap();
    assert_eq!(
        String::from_utf8_lossy(&version.stdout),
        format!("pg-faults {}\n", env!("CARGO_PKG_VERSION"))
    );
}
