use std::net::SocketAddr;
use std::time::Duration;

use super::*;
use pg_faults::{ConnectionStats, Event, Matcher, Rule};

fn args(list: &[&str]) -> Vec<String> {
    list.iter().map(|s| s.to_string()).collect()
}

fn run(list: &[&str]) -> Config {
    match parse_args(args(list)) {
        Ok(Command::Run(config)) => config,
        other => panic!("{list:?} should run, got {other:?}"),
    }
}

fn refused(list: &[&str]) -> String {
    match parse_args(args(list)) {
        Err(message) => message,
        other => panic!("{list:?} should be refused, got {other:?}"),
    }
}

const BASE: [&str; 4] = ["--listen", "127.0.0.1:6432", "--upstream", "127.0.0.1:5432"];

fn with<'a>(extra: &[&'a str]) -> Vec<&'a str> {
    let mut all = BASE.to_vec();
    all.extend_from_slice(extra);
    all
}

#[test]
fn the_minimum_is_a_listen_and_an_upstream_address() {
    let config = run(&BASE);
    assert_eq!(config.listen, "127.0.0.1:6432");
    assert_eq!(config.upstream, "127.0.0.1:5432");
    assert!(config.rules.is_empty());
    assert_eq!(config.seed, None);
    assert!(!config.json);
}

#[test]
fn rules_seed_and_json_are_read() {
    let config = run(&with(&[
        "--rule",
        "drop-commit-reply,conn=1",
        "--rule",
        "delay:query:50ms-200ms,p=0.3",
        "--seed",
        "18446744073709551615",
        "--json",
    ]));
    assert_eq!(config.rules.len(), 2);
    assert_eq!(
        config.rules[0],
        "drop-commit-reply,conn=1".parse::<Rule>().unwrap()
    );
    assert_eq!(config.rules[1].probability(), 0.3);
    assert_eq!(config.seed, Some(u64::MAX));
    assert!(config.json);
}

#[test]
fn a_value_may_follow_an_equals_sign() {
    let config = run(&[
        "--listen=127.0.0.1:0",
        "--upstream=db:5432",
        "--rule=cut-after:frontend@3",
        "--seed=7",
    ]);
    assert_eq!(config.listen, "127.0.0.1:0");
    assert_eq!(config.upstream, "db:5432");
    assert_eq!(config.rules.len(), 1);
    assert_eq!(config.seed, Some(7));
}

#[test]
fn a_value_that_starts_with_a_dash_is_still_a_value() {
    let message = refused(&with(&["--rule", "-x"]));
    assert!(message.contains("unknown action"), "{message}");
}

#[test]
fn help_and_version_win_over_everything_else() {
    assert_eq!(parse_args(args(&["--help"])), Ok(Command::Help));
    assert_eq!(parse_args(args(&["-h"])), Ok(Command::Help));
    assert_eq!(
        parse_args(args(&["--listen", "x", "--bogus", "-h"])),
        Ok(Command::Help)
    );
    assert_eq!(parse_args(args(&["--version"])), Ok(Command::Version));
    assert_eq!(parse_args(args(&["-V"])), Ok(Command::Version));
}

#[test]
fn both_addresses_are_required() {
    assert!(refused(&[]).contains("--listen"));
    assert!(refused(&["--listen", "127.0.0.1:1"]).contains("--upstream"));
    assert!(refused(&["--upstream", "127.0.0.1:1"]).contains("--listen"));
}

#[test]
fn a_bad_command_line_is_named() {
    assert!(refused(&with(&["--bogus"])).contains("unknown option `--bogus`"));
    assert!(refused(&with(&["stray"])).contains("`stray`"));
    assert!(refused(&["--listen"]).contains("--listen needs a value"));
    assert!(refused(&with(&["--rule"])).contains("--rule needs a value"));
    assert!(refused(&with(&["--listen", "x"])).contains("--listen given twice"));
    assert!(refused(&with(&["--seed", "1", "--seed", "2"])).contains("--seed given twice"));
    assert!(refused(&with(&["--json=yes"])).contains("--json takes no value"));
    for bad in ["", "abc", "-1", "1.5", "18446744073709551616", " 1"] {
        let message = refused(&with(&["--seed", bad]));
        assert!(message.contains("--seed"), "{bad:?}: {message}");
    }
}

#[test]
fn a_bad_rule_says_which_one_and_why() {
    let message = refused(&with(&[
        "--rule",
        "drop-commit-reply",
        "--rule",
        "cut-after:nope",
    ]));
    assert!(message.contains("--rule 2"), "{message}");
    assert!(message.contains("cut-after:nope"), "{message}");
    assert!(message.contains("unknown target `nope`"), "{message}");
}

#[test]
fn the_help_covers_the_grammar_and_the_tls_limit() {
    for needle in [
        "--listen",
        "--upstream",
        "--rule",
        "--seed",
        "--json",
        "drop-commit-reply",
        "drop-reply:",
        "cut-before:",
        "cut-after:",
        "cut-inside:",
        "delay:",
        "frontend",
        "backend",
        "commit_complete",
        "commit_request",
        "command_complete=",
        "sql_contains=",
        "@N+",
        "p=",
        "name=",
        "conn=",
        "SSLRequest",
        "sslmode=disable",
        "sslmode=prefer",
        "sslmode=require",
    ] {
        assert!(HELP.contains(needle), "the help does not mention {needle}");
    }
    assert!(!HELP.contains('\u{2013}') && !HELP.contains('\u{2014}'));
}

#[test]
fn every_example_in_the_help_is_a_valid_rule() {
    let examples: Vec<&str> = HELP
        .lines()
        .skip_while(|l| !l.trim_start().starts_with("Examples"))
        .skip(1)
        .map(str::trim)
        .take_while(|l| !l.is_empty())
        .collect();
    assert!(examples.len() >= 3);
    for spec in examples {
        assert!(
            spec.parse::<Rule>().is_ok(),
            "help example `{spec}` does not parse"
        );
    }
}

#[test]
fn json_strings_are_escaped() {
    assert_eq!(json_string("plain"), "\"plain\"");
    assert_eq!(json_string("a\"b\\c"), "\"a\\\"b\\\\c\"");
    assert_eq!(json_string("l1\nl2\tx\r"), "\"l1\\nl2\\tx\\r\"");
    assert_eq!(json_string("\u{1}\u{1f}"), "\"\\u0001\\u001f\"");
    assert_eq!(json_string("caf\u{e9}"), "\"caf\u{e9}\"");
}

fn addr(s: &str) -> SocketAddr {
    s.parse().unwrap()
}

#[test]
fn the_listening_line_carries_the_seed() {
    let human = render_listening(addr("127.0.0.1:6432"), "db:5432", 2, 99, false);
    assert_eq!(
        human,
        "listening on 127.0.0.1:6432, upstream db:5432, 2 rules, seed 99 (repeat the run with --seed 99)"
    );
    let one = render_listening(addr("127.0.0.1:6432"), "db:5432", 1, 99, false);
    assert!(one.contains("1 rule,"), "{one}");
    assert_eq!(
        render_listening(addr("127.0.0.1:6432"), "db:5432", 2, 99, true),
        r#"{"event":"listening","t_ms":0,"listen":"127.0.0.1:6432","upstream":"db:5432","rules":2,"seed":99}"#
    );
}

#[test]
fn a_connection_is_reported_in_both_formats() {
    let event = Event::Connected {
        connection: 3,
        client: addr("127.0.0.1:50000"),
    };
    let since = Duration::from_millis(1234);
    assert_eq!(
        render(&event, since, false).unwrap(),
        "+1.234s conn 3 connected from 127.0.0.1:50000"
    );
    assert_eq!(
        render(&event, since, true).unwrap(),
        r#"{"event":"connected","t_ms":1234,"connection":3,"client":"127.0.0.1:50000"}"#
    );
}

#[test]
fn the_end_of_a_connection_says_how_it_went() {
    let stats = ConnectionStats {
        frontend_frames: 5,
        backend_frames: 7,
        declined_encryption_requests: 1,
        faults: 1,
        swallowed_frames: 2,
        cut: true,
    };
    let event = Event::Closed {
        connection: 2,
        outcome: Ok(stats),
    };
    let since = Duration::from_millis(5);
    assert_eq!(
        render(&event, since, false).unwrap(),
        "+0.005s conn 2 closed: 5 frames to the server, 7 frames to the client, 1 encryption request declined, 1 fault, 2 frames swallowed, cut by a rule"
    );
    assert_eq!(
        render(&event, since, true).unwrap(),
        r#"{"event":"closed","t_ms":5,"connection":2,"ok":true,"frontend_frames":5,"backend_frames":7,"declined_encryption_requests":1,"faults":1,"swallowed_frames":2,"cut":true}"#
    );
}

#[test]
fn a_failed_connection_carries_the_error() {
    let outcome = Err(pg_faults::ProxyError::Connect(std::io::Error::other(
        "refused \"hard\"",
    )));
    let event = Event::Closed {
        connection: 1,
        outcome,
    };
    let since = Duration::ZERO;
    let human = render(&event, since, false).unwrap();
    assert!(human.starts_with("+0.000s conn 1 failed: cannot connect to the upstream server"));
    let json = render(&event, since, true).unwrap();
    assert!(json.starts_with(r#"{"event":"closed","t_ms":0,"connection":1,"ok":false,"error":""#));
    assert!(json.contains(r#"refused \"hard\""#), "{json}");
    assert!(json.ends_with("\"}"), "{json}");
}

#[test]
fn a_failed_accept_says_when_it_is_tried_again() {
    let event = Event::AcceptFailed {
        error: std::io::Error::other("too many open files"),
        retry_in: Duration::from_millis(100),
    };
    let since = Duration::from_millis(2500);
    assert_eq!(
        render(&event, since, false).unwrap(),
        "+2.500s accept failed, trying again in 100 ms: too many open files"
    );
    assert_eq!(
        render(&event, since, true).unwrap(),
        r#"{"event":"accept_failed","t_ms":2500,"error":"too many open files","retry_in_ms":100}"#
    );
}

#[test]
fn a_rule_on_sql_text_keeps_its_commas_and_spaces() {
    let config = run(&with(&[
        "--rule",
        r"cut-before:sql_contains=INSERT INTO orders (id\, total)@2,name=second insert",
        "--rule=cut-after:sql_contains=orders,conn=1",
    ]));
    assert_eq!(
        config.rules[0].matcher(),
        &Matcher::sql_contains("INSERT INTO orders (id, total)").nth(2)
    );
    assert_eq!(config.rules[0].name(), Some("second insert"));
    assert_eq!(config.rules[1].matcher(), &Matcher::sql_contains("orders"));
    assert_eq!(config.rules[1].connection(), Some(1));
}

#[test]
fn the_help_explains_the_escapes_in_sql_text() {
    for needle in ["ASCII case", "\\,", "\\@", "\\\\"] {
        assert!(HELP.contains(needle), "the help does not mention {needle}");
    }
}

#[test]
fn a_one_way_delay_has_its_own_name_in_both_formats() {
    let rule: Rule = "delay-one-way:backend:50ms".parse().unwrap();
    assert!(HELP.contains("delay-one-way:<target>:<time>"));
    assert_eq!(
        rule.action(),
        pg_faults::Action::delay_one_way(Duration::from_millis(50))
    );
    assert_eq!(
        fault_name(FaultKind::DelayOneWay(Duration::from_millis(50))),
        "delay_one_way"
    );
}
