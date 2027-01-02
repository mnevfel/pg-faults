//! The command line: arguments in, event lines out. No I/O happens here, so
//! it can be tested without a socket.

use std::fmt::Write as _;
use std::net::SocketAddr;
use std::time::Duration;

use pg_faults::{Event, FaultKind, MessageKind, Rule};

/// What the command line asks for.
#[derive(Debug, PartialEq)]
pub(crate) enum Command {
    Help,
    Version,
    Run(Config),
}

#[derive(Debug, PartialEq)]
pub(crate) struct Config {
    pub listen: String,
    pub upstream: String,
    pub rules: Vec<Rule>,
    pub seed: Option<u64>,
    pub json: bool,
}

pub(crate) const HELP: &str = "\
pg-faults: a PostgreSQL proxy that injects faults by message type

Usage:
  pg-faults --listen <addr> --upstream <addr> [--rule <spec>]... [--seed <n>] [--json]

Options:
  --listen <addr>    where to accept clients, for example 127.0.0.1:6432
                     (port 0 picks a free port; the address in use is printed)
  --upstream <addr>  the PostgreSQL server, host:port
  --rule <spec>      a fault rule, see below; repeat for several. Rules are checked
                     in the order given and the first one that applies acts
  --seed <n>         seed for probabilistic rules and random delays; the seed in
                     use is printed at start, so any run can be repeated
  --json             write one JSON object per line instead of text
  -h, --help         print this help
  -V, --version      print the version

Events go to stderr, one line each: the listening address, every connection,
every fault that was applied, how every connection ended, and an accept that
failed for a passing reason (no free file descriptors, say) and is tried again.

TLS:
  The proxy speaks plain TCP. It answers SSLRequest and GSSENCRequest with N, so
  clients must connect with sslmode=disable or sslmode=prefer. sslmode=require
  and stricter fail by design.

Rule specs:
  <action>[:<target>][:<bytes> or :<time>][,<option>]...

  Actions
    drop-commit-reply      the server commits, the client never hears it, then
                           the connection is cut (same as drop-reply:commit_complete)
    drop-reply:<target>    swallow a server message and the rest of its reply up to
                           ReadyForQuery, then cut the connection
    cut-before:<target>    close the connection instead of forwarding the message
    cut-after:<target>     forward the message, then close the connection
    cut-inside:<target>:<bytes>
                           forward the first <bytes> bytes of the message, then
                           close the connection. Counts from 1, type byte and
                           length included; the last byte is never sent
    delay:<target>:<time>  hold the message back; <time> is 50ms, 2s or a range
                           such as 50ms-200ms. The other direction waits too
    delay-one-way:<target>:<time>
                           the same, but the other direction goes on

  Targets
    frontend, backend      every message from the client, or from the server
    commit_complete        the server's CommandComplete with tag COMMIT or
                           COMMIT PREPARED: explicit only; an autocommit statement
                           needs command_complete=<tag>, e.g. 'INSERT 0 1'
    commit_request         a client Query or Parse that is a bare COMMIT or
                           COMMIT PREPARED
    command_complete=<tag> a CommandComplete with exactly this tag
    sql_contains=<text>    a client message that runs SQL containing <text>,
                           ignoring ASCII case; plain text, no SQL parsing. That
                           is a Query, or the Execute of a prepared statement
                           (also one parsed long before). One run counts once;
                           Parse and Bind are not selected. Statements made
                           with SQL PREPARE are not followed
    <kind>                 a message kind: query, parse, bind, execute, sync,
                           ready_for_query, error_response, data_row, ...
                           (copy_data and copy_done exist both ways: write
                           frontend.copy_data or backend.copy_done)
    A target may end in @N (the N-th such message of a connection, from 1) or
    @N+ (the N-th and every later one). Counts are per connection.
    In sql_contains text write \\, for a comma (it separates options), \\@ for
    an at sign and \\\\ for a backslash; spaces are kept. In a shell, quote the
    whole spec.

  Options, after commas
    p=<0 to 1>             apply to a selected message with this probability
    name=<text>            a name shown in the events (no comma)
    conn=<n>               only on the n-th connection the proxy accepts, so the
                           client's retry on a new connection is left alone

  Examples
    drop-commit-reply,conn=1
    cut-after:commit_complete@2
    cut-inside:commit_request:8
    delay:query:50ms-200ms,p=0.3,name=slow
    cut-before:commit_request
    cut-before:sql_contains=INSERT INTO orders@2,conn=1

It is a test tool, not meant for production traffic.
";

fn needs_value(flag: &str) -> String {
    format!("{flag} needs a value")
}

fn set_once<T>(slot: &mut Option<T>, flag: &str, value: T) -> Result<(), String> {
    if slot.replace(value).is_some() {
        return Err(format!("{flag} given twice"));
    }
    Ok(())
}

pub(crate) fn parse_args(args: impl IntoIterator<Item = String>) -> Result<Command, String> {
    let args: Vec<String> = args.into_iter().collect();
    if args.iter().any(|a| a == "-h" || a == "--help") {
        return Ok(Command::Help);
    }
    if args.iter().any(|a| a == "-V" || a == "--version") {
        return Ok(Command::Version);
    }

    let (mut listen, mut upstream, mut seed) = (None, None, None);
    let mut rules = Vec::new();
    let mut json = false;
    let mut rest = args.into_iter();
    while let Some(arg) = rest.next() {
        let (flag, inline) = match arg.split_once('=') {
            Some((flag, value)) if flag.starts_with("--") => (flag, Some(value.to_owned())),
            _ => (arg.as_str(), None),
        };
        if flag == "--json" {
            if inline.is_some() {
                return Err("--json takes no value".to_owned());
            }
            json = true;
            continue;
        }
        if !matches!(flag, "--listen" | "--upstream" | "--rule" | "--seed") {
            return Err(if arg.starts_with('-') {
                format!("unknown option `{flag}`")
            } else {
                format!("unexpected argument `{arg}`")
            });
        }
        let value = match inline {
            Some(value) => value,
            None => rest.next().ok_or_else(|| needs_value(flag))?,
        };
        match flag {
            "--listen" => set_once(&mut listen, flag, value)?,
            "--upstream" => set_once(&mut upstream, flag, value)?,
            "--seed" => {
                let n = (!value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()))
                    .then(|| value.parse::<u64>().ok())
                    .flatten()
                    .ok_or_else(|| {
                        format!(
                            "--seed needs a whole number from 0 to {}, got `{value}`",
                            u64::MAX
                        )
                    })?;
                set_once(&mut seed, flag, n)?;
            }
            _ => {
                let rule = value
                    .parse::<Rule>()
                    .map_err(|e| format!("--rule {} `{value}`: {e}", rules.len() + 1))?;
                rules.push(rule);
            }
        }
    }
    Ok(Command::Run(Config {
        listen: listen.ok_or("--listen is required")?,
        upstream: upstream.ok_or("--upstream is required")?,
        rules,
        seed,
        json,
    }))
}

/// A string as a JSON string literal.
pub(crate) fn json_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn plural(n: u64, noun: &str) -> String {
    format!("{n} {noun}{}", if n == 1 { "" } else { "s" })
}

fn stamp(since: Duration) -> String {
    format!("+{}.{:03}s", since.as_secs(), since.subsec_millis())
}

pub(crate) fn render_listening(
    addr: SocketAddr,
    upstream: &str,
    rules: usize,
    seed: u64,
    json: bool,
) -> String {
    if json {
        format!(
            r#"{{"event":"listening","t_ms":0,"listen":{},"upstream":{},"rules":{rules},"seed":{seed}}}"#,
            json_string(&addr.to_string()),
            json_string(upstream),
        )
    } else {
        format!(
            "listening on {addr}, upstream {upstream}, {}, seed {seed} (repeat the run with --seed {seed})",
            plural(rules as u64, "rule"),
        )
    }
}

fn message_parts(kind: MessageKind) -> (&'static str, String) {
    match kind {
        MessageKind::Frontend(k) => ("frontend", format!("{k:?}")),
        MessageKind::Backend(k) => ("backend", format!("{k:?}")),
    }
}

fn fault_name(fault: FaultKind) -> &'static str {
    match fault {
        FaultKind::Delay(_) => "delay",
        FaultKind::DelayOneWay(_) => "delay_one_way",
        FaultKind::CutBefore => "cut_before",
        FaultKind::CutAfter => "cut_after",
        FaultKind::CutInside { .. } => "cut_inside",
        FaultKind::DropReply => "drop_reply",
        _ => "other",
    }
}

/// One event as one line, or `None` for an event this tool does not know.
pub(crate) fn render(event: &Event, since: Duration, json: bool) -> Option<String> {
    let t_ms = since.as_millis();
    let t = stamp(since);
    Some(match event {
        Event::Connected { connection, client } => {
            if json {
                format!(
                    r#"{{"event":"connected","t_ms":{t_ms},"connection":{connection},"client":{}}}"#,
                    json_string(&client.to_string())
                )
            } else {
                format!("{t} conn {connection} connected from {client}")
            }
        }
        Event::Fault(f) => {
            let (direction, kind) = message_parts(f.message);
            let name = fault_name(f.fault);
            let delay = match f.fault {
                FaultKind::Delay(d) | FaultKind::DelayOneWay(d) => Some(d),
                _ => None,
            };
            let sent = match f.fault {
                FaultKind::CutInside { sent } => Some(sent),
                _ => None,
            };
            if json {
                let rule_name = f
                    .rule_name
                    .as_deref()
                    .map_or("null".to_owned(), json_string);
                let delay_us = delay.map_or("null".to_owned(), |d| d.as_micros().to_string());
                let sent_bytes = sent.map_or("null".to_owned(), |n| n.to_string());
                format!(
                    r#"{{"event":"fault","t_ms":{t_ms},"connection":{},"rule":{},"name":{rule_name},"direction":"{direction}","message":"{kind}","occurrence":{},"fault":"{name}","delay_us":{delay_us},"sent_bytes":{sent_bytes}}}"#,
                    f.connection, f.rule, f.occurrence
                )
            } else {
                let what = match (delay, sent) {
                    (Some(d), _) => format!("{name} {d:?}"),
                    (_, Some(n)) => format!("{name} after {}", plural(n as u64, "byte")),
                    _ => name.to_owned(),
                };
                let label = f
                    .rule_name
                    .as_deref()
                    .map_or(String::new(), |n| format!(" \"{n}\""));
                format!(
                    "{t} conn {} fault: {what} on {direction} {kind} (rule {}{label}, occurrence {})",
                    f.connection, f.rule, f.occurrence
                )
            }
        }
        Event::AcceptFailed { error, retry_in } => {
            if json {
                format!(
                    r#"{{"event":"accept_failed","t_ms":{t_ms},"error":{},"retry_in_ms":{}}}"#,
                    json_string(&error.to_string()),
                    retry_in.as_millis()
                )
            } else {
                format!(
                    "{t} accept failed, trying again in {} ms: {error}",
                    retry_in.as_millis()
                )
            }
        }
        Event::Closed {
            connection,
            outcome: Ok(s),
        } => {
            if json {
                format!(
                    r#"{{"event":"closed","t_ms":{t_ms},"connection":{connection},"ok":true,"frontend_frames":{},"backend_frames":{},"declined_encryption_requests":{},"faults":{},"swallowed_frames":{},"cut":{}}}"#,
                    s.frontend_frames,
                    s.backend_frames,
                    s.declined_encryption_requests,
                    s.faults,
                    s.swallowed_frames,
                    s.cut
                )
            } else {
                let mut line = format!(
                    "{t} conn {connection} closed: {} to the server, {} to the client",
                    plural(s.frontend_frames, "frame"),
                    plural(s.backend_frames, "frame"),
                );
                if s.declined_encryption_requests > 0 {
                    let _ = write!(
                        line,
                        ", {} declined",
                        plural(s.declined_encryption_requests, "encryption request")
                    );
                }
                let _ = write!(line, ", {}", plural(s.faults, "fault"));
                if s.swallowed_frames > 0 {
                    let _ = write!(line, ", {} swallowed", plural(s.swallowed_frames, "frame"));
                }
                if s.cut {
                    line.push_str(", cut by a rule");
                }
                line
            }
        }
        Event::Closed {
            connection,
            outcome: Err(e),
        } => {
            if json {
                format!(
                    r#"{{"event":"closed","t_ms":{t_ms},"connection":{connection},"ok":false,"error":{}}}"#,
                    json_string(&e.to_string())
                )
            } else {
                format!("{t} conn {connection} failed: {e}")
            }
        }
        _ => return None,
    })
}

#[cfg(test)]
mod tests;
