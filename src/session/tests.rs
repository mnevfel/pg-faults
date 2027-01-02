use super::*;
use crate::event::FaultKind;
use crate::message::{BackendKind, FrontendKind};
use crate::proxy::Direction;
use crate::rule::{Action, Matcher, MessageKind, Rule, RuleError};
use crate::{BackendDecoder, FrontendDecoder, FrontendFrame, encode_message};

fn fe(tag: u8, body: &[u8]) -> FrontendMessage {
    let mut d = FrontendDecoder::new();
    // Skip the startup phase: a regular message is only decoded after it.
    let mut startup = 8u32.to_be_bytes().to_vec();
    startup.extend_from_slice(&(3u32 << 16).to_be_bytes());
    d.push(&startup);
    d.next_frame().unwrap().unwrap();
    d.push(&encode_message(tag, body));
    match d.next_frame().unwrap().unwrap() {
        FrontendFrame::Message(m) => m,
        other => panic!("not a regular frame: {other:?}"),
    }
}

fn be(tag: u8, body: &[u8]) -> BackendMessage {
    let mut d = BackendDecoder::new();
    d.push(&encode_message(tag, body));
    d.next_frame().unwrap().unwrap()
}

fn query(sql: &str) -> FrontendMessage {
    let mut body = sql.as_bytes().to_vec();
    body.push(0);
    fe(b'Q', &body)
}

fn parse(sql: &str) -> FrontendMessage {
    let mut body = vec![0];
    body.extend_from_slice(sql.as_bytes());
    body.extend_from_slice(&[0, 0, 0]);
    fe(b'P', &body)
}

fn sync() -> FrontendMessage {
    fe(b'S', &[])
}

fn tag(text: &str) -> BackendMessage {
    let mut body = text.as_bytes().to_vec();
    body.push(0);
    be(b'C', &body)
}

fn ready() -> BackendMessage {
    be(b'Z', b"I")
}

fn data_row() -> BackendMessage {
    be(b'D', &[0, 0])
}

fn session(rules: Vec<Rule>) -> Session {
    session_seeded(rules, 1, 1)
}

fn session_seeded(rules: Vec<Rule>, seed: u64, connection: u64) -> Session {
    Session::new(
        Arc::new(rules),
        Rng::for_connection(seed, connection),
        connection,
    )
}

fn rule(matcher: Matcher, action: Action) -> Rule {
    Rule::new(matcher, action).unwrap()
}

fn fired(step: &Step) -> bool {
    step.fault.is_some()
}

#[test]
fn without_rules_everything_is_forwarded() {
    let mut s = session(vec![]);
    for m in [query("SELECT 1"), sync()] {
        assert_eq!(
            s.frontend(&m),
            Step {
                forward: true,
                ..Step::default()
            }
        );
    }
    let step = s.backend(&tag("SELECT 1"));
    assert!(step.forward && !fired(&step) && !step.cut);
}

#[test]
fn a_matcher_selects_by_kind_and_by_direction() {
    let mut s = session(vec![rule(
        Matcher::frontend(FrontendKind::Query),
        Action::CutBefore,
    )]);
    // Another kind from the client: untouched.
    assert!(!fired(&s.frontend(&parse("SELECT 1"))));
    // The same tag byte from the server is another message: Close is 'C' too.
    assert!(!fired(&s.backend(&tag("SELECT 1"))));
    assert!(fired(&s.frontend(&query("SELECT 1"))));

    let mut s = session(vec![rule(
        Matcher::backend(BackendKind::CommandComplete),
        Action::CutBefore,
    )]);
    // Close from the client has the tag 'C', as CommandComplete has.
    assert!(!fired(&s.frontend(&fe(b'C', b"S\0"))));
    assert!(fired(&s.backend(&tag("SELECT 1"))));
}

#[test]
fn the_nth_occurrence_counts_only_the_messages_the_rule_selects() {
    let mut s = session(vec![rule(
        Matcher::frontend(FrontendKind::Query).nth(2),
        Action::CutBefore,
    )]);
    assert!(!fired(&s.frontend(&query("a"))));
    assert!(!fired(&s.frontend(&sync()))); // another kind
    assert!(!fired(&s.backend(&tag("x")))); // the other direction
    let second = s.frontend(&query("b"));
    assert!(fired(&second));
    assert_eq!(second.fault.unwrap().occurrence, 2);
    assert!(!fired(&s.frontend(&query("c"))));
}

#[test]
fn from_applies_to_the_nth_and_every_later_one() {
    let mut s = session(vec![rule(
        Matcher::frontend(FrontendKind::Query).from(2),
        Action::delay(Duration::from_millis(1)),
    )]);
    let hits: Vec<bool> = (0..4).map(|_| fired(&s.frontend(&query("q")))).collect();
    assert_eq!(hits, [false, true, true, true]);
}

#[test]
fn cut_after_n_delivers_the_nth_message_and_then_cuts() {
    let mut s = session(vec![Rule::cut_after(Direction::Frontend, 3)]);
    // Messages in the other direction are not counted.
    assert!(!s.backend(&ready()).cut);
    for m in [query("a"), sync()] {
        let step = s.frontend(&m);
        assert!(step.forward && !step.cut);
    }
    let third = s.frontend(&parse("x"));
    assert!(third.forward && third.cut);
    assert_eq!(third.fault.unwrap().fault, FaultKind::CutAfter);
}

#[test]
fn cut_before_does_not_deliver_the_message() {
    let mut s = session(vec![rule(Matcher::commit_request(), Action::CutBefore)]);
    assert!(s.frontend(&query("SELECT 1")).forward);
    let step = s.frontend(&query("COMMIT"));
    assert!(!step.forward && step.cut);
    assert_eq!(step.fault.unwrap().fault, FaultKind::CutBefore);
}

#[test]
fn a_cut_inside_sends_a_part_and_never_the_whole_message() {
    let commit = query("COMMIT");
    let len = commit.raw().len();
    for (bytes, sent) in [
        (1, 1),
        (len - 1, len - 1),
        (len, len - 1),
        (usize::MAX, len - 1),
    ] {
        let mut s = session(vec![rule(
            Matcher::commit_request(),
            Action::CutInside { bytes },
        )]);
        assert_eq!(s.frontend(&query("SELECT 1")).part, None);
        let step = s.frontend(&commit);
        assert!(!step.forward && !step.swallowed && step.cut);
        assert_eq!(step.part, Some(sent));
        assert_eq!(step.fault.unwrap().fault, FaultKind::CutInside { sent });
    }
    // The shortest message: a type byte and a length, no body.
    let mut s = session(vec![rule(
        Matcher::frontend(FrontendKind::Sync),
        Action::CutInside { bytes: 5 },
    )]);
    assert_eq!(s.frontend(&sync()).part, Some(4));
}

#[test]
fn a_cut_inside_of_no_bytes_is_refused() {
    for matcher in [Matcher::commit_request(), Matcher::commit_complete()] {
        assert_eq!(
            Rule::new(matcher, Action::CutInside { bytes: 0 }),
            Err(RuleError::CutInsideNeedsBytes)
        );
    }
}

#[test]
fn a_dropped_reply_runs_from_the_commit_tag_to_ready_for_query_and_then_cuts() {
    let mut s = session(vec![Rule::drop_commit_reply()]);
    // The earlier part of the reply is delivered.
    assert!(s.backend(&be(b'1', &[])).forward); // ParseComplete
    let start = s.backend(&tag("COMMIT"));
    assert!(!start.forward && start.swallowed && !start.cut);
    assert_eq!(start.fault.as_ref().unwrap().fault, FaultKind::DropReply);
    // Whatever follows up to ReadyForQuery is swallowed, with no new fault.
    let mid = s.backend(&data_row());
    assert!(!mid.forward && mid.swallowed && !mid.cut && !fired(&mid));
    let end = s.backend(&ready());
    assert!(!end.forward && end.swallowed && end.cut && !fired(&end));
}

#[test]
fn a_rollback_or_prepare_tag_is_not_a_commit_reply() {
    let mut s = session(vec![Rule::drop_commit_reply()]);
    for text in ["ROLLBACK", "PREPARE TRANSACTION", "SELECT 1", "commit"] {
        let step = s.backend(&tag(text));
        assert!(step.forward && !fired(&step), "{text}");
    }
}

#[test]
fn a_commit_prepared_tag_is_a_commit_reply_and_can_be_told_apart() {
    let mut s = session(vec![Rule::drop_commit_reply()]);
    let step = s.backend(&tag("COMMIT PREPARED"));
    assert!(step.swallowed && fired(&step));

    let mut s = session(vec![rule(
        Matcher::command_complete("COMMIT"),
        Action::DropReply,
    )]);
    assert!(!fired(&s.backend(&tag("COMMIT PREPARED"))));
    assert!(fired(&s.backend(&tag("COMMIT"))));
}

#[test]
fn messages_from_the_client_still_pass_while_a_reply_is_being_swallowed() {
    let mut s = session(vec![Rule::drop_commit_reply()]);
    s.backend(&tag("COMMIT"));
    let step = s.frontend(&query("SELECT 2"));
    assert!(step.forward && !step.cut);
}

#[test]
fn a_swallowed_reply_does_not_run_other_server_rules() {
    let mut s = session(vec![
        Rule::drop_commit_reply(),
        rule(
            Matcher::backend(BackendKind::DataRow),
            Action::delay(Duration::from_secs(1)),
        ),
    ]);
    s.backend(&tag("COMMIT"));
    let step = s.backend(&data_row());
    assert!(step.delay.is_none() && !fired(&step));
}

#[test]
fn a_drop_on_a_ready_for_query_cuts_at_once() {
    let mut s = session(vec![rule(
        Matcher::backend(BackendKind::ReadyForQuery),
        Action::DropReply,
    )]);
    let step = s.backend(&ready());
    assert!(!step.forward && step.swallowed && step.cut);
}

#[test]
fn a_fixed_delay_is_reported_and_forwards() {
    let mut s = session(vec![rule(
        Matcher::frontend(FrontendKind::Sync),
        Action::delay(Duration::from_millis(40)),
    )]);
    let step = s.frontend(&sync());
    assert!(step.forward && !step.cut);
    assert_eq!(step.delay, Some(Duration::from_millis(40)));
    assert_eq!(
        step.fault.unwrap().fault,
        FaultKind::Delay(Duration::from_millis(40))
    );
}

#[test]
fn a_one_way_delay_says_so_and_draws_like_a_delay() {
    let (min, max) = (Duration::from_millis(10), Duration::from_millis(500));
    let waits = |action| {
        let matcher = Matcher::frontend(FrontendKind::Query);
        let mut s = session_seeded(vec![rule(matcher, action)], 5, 1);
        (0..5)
            .map(|_| s.frontend(&query("q")))
            .map(|step| (step.one_way, step.delay.unwrap(), step.fault.unwrap().fault))
            .collect::<Vec<_>>()
    };
    let one_way = waits(Action::delay_one_way_between(min, max));
    let both = waits(Action::delay_between(min, max));
    for (a, b) in one_way.iter().zip(&both) {
        assert!(a.0 && !b.0);
        assert_eq!(a.1, b.1);
        assert_eq!(a.2, FaultKind::DelayOneWay(a.1));
    }
}

fn jitter_delays(seed: u64, connection: u64) -> Vec<Duration> {
    let mut s = session_seeded(
        vec![rule(
            Matcher::frontend(FrontendKind::Query),
            Action::delay_between(Duration::from_millis(10), Duration::from_millis(500)),
        )],
        seed,
        connection,
    );
    (0..20)
        .map(|_| s.frontend(&query("q")).delay.unwrap())
        .collect()
}

#[test]
fn a_jittered_delay_stays_in_range_and_follows_the_seed() {
    let a = jitter_delays(5, 1);
    assert!(
        a.iter()
            .all(|d| (Duration::from_millis(10)..=Duration::from_millis(500)).contains(d))
    );
    assert!(a.windows(2).any(|w| w[0] != w[1]), "all equal: {a:?}");
    assert_eq!(a, jitter_delays(5, 1));
    assert_ne!(a, jitter_delays(6, 1));
    assert_ne!(a, jitter_delays(5, 2));
}

#[test]
fn the_first_rule_that_applies_acts_and_later_ones_still_count() {
    let mut s = session(vec![
        rule(
            Matcher::frontend(FrontendKind::Query).nth(1),
            Action::delay(Duration::from_millis(1)),
        ),
        rule(
            Matcher::frontend(FrontendKind::Query).nth(1),
            Action::CutBefore,
        ),
    ]);
    let first = s.frontend(&query("a"));
    let event = first.fault.unwrap();
    assert_eq!(event.rule, 0);
    assert!(first.forward && !first.cut);
    // Rule 1 counted the first Query although rule 0 acted, so its nth(1) is gone.
    assert!(!fired(&s.frontend(&query("b"))));
}

#[test]
fn a_probability_is_drawn_once_per_admitted_message_from_the_seeded_generator() {
    // Occurrence 3 only, probability 0.5: the single draw is the first value of
    // the connection's generator, so the outcome can be predicted.
    for seed in 0..20 {
        let expected = Rng::for_connection(seed, 1).chance(0.5);
        let mut s = session_seeded(
            vec![
                rule(
                    Matcher::frontend(FrontendKind::Query).nth(3),
                    Action::CutBefore,
                )
                .with_probability(0.5),
            ],
            seed,
            1,
        );
        assert!(!fired(&s.frontend(&query("1"))));
        assert!(!fired(&s.frontend(&query("2"))));
        assert_eq!(fired(&s.frontend(&query("3"))), expected, "seed {seed}");
    }
}

fn fired_pattern(seed: u64, connection: u64) -> Vec<bool> {
    let mut s = session_seeded(
        vec![
            rule(
                Matcher::frontend(FrontendKind::Query),
                Action::delay(Duration::from_millis(1)),
            )
            .with_probability(0.5),
        ],
        seed,
        connection,
    );
    (0..200).map(|_| fired(&s.frontend(&query("q")))).collect()
}

#[test]
fn a_probabilistic_rule_is_reproducible_by_seed() {
    let a = fired_pattern(77, 1);
    let hits = a.iter().filter(|h| **h).count();
    assert!((60..140).contains(&hits), "hits: {hits}");
    assert_eq!(a, fired_pattern(77, 1));
    assert_ne!(a, fired_pattern(78, 1));
    assert_ne!(a, fired_pattern(77, 2));
}

#[test]
fn probability_zero_never_fires_and_one_always_fires() {
    let run = |p: f64| {
        let mut s = session(vec![
            rule(
                Matcher::frontend(FrontendKind::Query),
                Action::delay(Duration::from_millis(1)),
            )
            .with_probability(p),
        ]);
        (0..50).filter(|_| fired(&s.frontend(&query("q")))).count()
    };
    assert_eq!(run(0.0), 0);
    assert_eq!(run(1.0), 50);
}

#[test]
fn a_fault_event_says_where_it_happened() {
    let mut s = session_seeded(
        vec![
            Rule::cut_after(Direction::Backend, 99),
            Rule::drop_commit_reply().named("lost commit reply"),
        ],
        1,
        7,
    );
    let e = s.backend(&tag("COMMIT")).fault.unwrap();
    assert_eq!(e.connection, 7);
    assert_eq!(e.rule, 1);
    assert_eq!(e.rule_name.as_deref(), Some("lost commit reply"));
    assert_eq!(
        e.message,
        MessageKind::Backend(BackendKind::CommandComplete)
    );
    assert_eq!(e.occurrence, 1);
    assert_eq!(e.fault, FaultKind::DropReply);
}

#[test]
fn commit_request_sees_query_and_parse_with_a_bare_commit() {
    let mut s = session(vec![rule(Matcher::commit_request(), Action::CutBefore)]);
    assert!(!fired(&s.frontend(&query("SELECT 1"))));
    assert!(!fired(&s.frontend(&parse("SELECT 'COMMIT'"))));
    assert!(!fired(&s.frontend(&fe(b'E', &[0; 5]))));
    assert!(fired(&s.frontend(&parse("COMMIT"))));
    let mut s = session(vec![rule(Matcher::commit_request(), Action::CutBefore)]);
    assert!(fired(&s.frontend(&query(" commit ; "))));
}

fn sql_rule(text: &str) -> Rule {
    rule(Matcher::sql_contains(text), Action::CutBefore)
}

/// A `Parse` with a statement name and a parameter type list.
fn named_parse(name: &str, sql: &str) -> FrontendMessage {
    let mut body = name.as_bytes().to_vec();
    body.push(0);
    body.extend_from_slice(sql.as_bytes());
    body.push(0);
    body.extend_from_slice(&[0, 1, 0, 0, 0, 23]); // one parameter, type int4
    fe(b'P', &body)
}

/// A `Bind` of the unnamed portal from the named statement, then its `Execute`.
fn run_statement(s: &mut Session, name: &str) -> bool {
    let mut body = vec![0];
    body.extend_from_slice(name.as_bytes());
    body.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0]);
    assert!(!fired(&s.frontend(&fe(b'B', &body))));
    fired(&s.frontend(&fe(b'E', &[0, 0, 0, 0, 0])))
}

#[test]
fn sql_contains_sees_the_text_of_a_query_and_of_an_executed_statement() {
    let mut s = session(vec![sql_rule("INSERT INTO orders")]);
    assert!(!fired(&s.frontend(&query("SELECT 1"))));
    assert!(!fired(&s.frontend(&parse("INSERT INTO items VALUES (1)"))));
    assert!(!run_statement(&mut s, ""));
    assert!(fired(
        &s.frontend(&query("INSERT INTO orders (ref) VALUES ('a')"))
    ));
    let mut s = session(vec![sql_rule("INSERT INTO orders")]);
    assert!(!fired(
        &s.frontend(&parse("insert into orders values ($1)"))
    ));
    assert!(run_statement(&mut s, ""));
    let mut s = session(vec![sql_rule("INSERT INTO orders")]);
    assert!(!fired(&s.frontend(&named_parse(
        "ins",
        "INSERT INTO orders VALUES ($1)"
    ))));
    assert!(run_statement(&mut s, "ins"));
}

#[test]
fn sql_contains_ignores_ascii_case_and_nothing_else() {
    let mut s = session(vec![sql_rule("Insert Into Orders")]);
    assert!(fired(&s.frontend(&query("INSERT INTO ORDERS VALUES (1)"))));
    assert!(fired(
        &s.frontend(&query("  insert into orders values (1)"))
    ));
    // Whitespace is not normalised: two spaces are not one.
    assert!(!fired(
        &s.frontend(&query("INSERT  INTO orders VALUES (1)"))
    ));
    assert!(!fired(
        &s.frontend(&query("INSERT\nINTO orders VALUES (1)"))
    ));
    // Only ASCII letters fold: the capital E acute is not the small one.
    let mut s = session(vec![sql_rule("caf\u{e9}")]);
    assert!(!fired(&s.frontend(&query("SELECT 'CAF\u{c9}'"))));
    assert!(fired(&s.frontend(&query("SELECT 'CAf\u{e9}'"))));
}

#[test]
fn sql_contains_matches_inside_comments_literals_and_other_statements() {
    let mut s = session(vec![sql_rule("insert into orders")]);
    assert!(fired(&s.frontend(&query("SELECT 'insert into orders'"))));
    let mut s = session(vec![sql_rule("insert into orders")]);
    assert!(fired(
        &s.frontend(&query("/* insert into orders */ SELECT 1"))
    ));
    let mut s = session(vec![sql_rule("insert into orders")]);
    assert!(fired(&s.frontend(&query(
        "BEGIN; INSERT INTO orders VALUES (1); COMMIT"
    ))));
}

#[test]
fn sql_contains_does_not_see_the_statement_name_or_the_rest_of_the_extended_protocol() {
    let mut s = session(vec![sql_rule("orders")]);
    // The name of a prepared statement is not SQL text.
    assert!(!fired(&s.frontend(&named_parse("orders", "SELECT 1"))));
    assert!(!run_statement(&mut s, "orders"));
    // Nor is the name of a portal.
    assert!(!fired(&s.frontend(&fe(b'E', b"orders\0\0\0\0\0"))));
    assert!(!fired(&s.frontend(&fe(b'D', b"Sorders\0"))));
    assert!(!fired(&s.frontend(&fe(b'C', b"Sorders\0"))));
    assert!(!fired(&s.frontend(&sync())));
    assert!(!fired(
        &s.frontend(&named_parse("p", "SELECT * FROM orders"))
    ));
    assert!(run_statement(&mut s, "p"));
}

#[test]
fn sql_contains_is_for_client_messages_only() {
    let mut s = session(vec![sql_rule("SELECT")]);
    assert!(!fired(&s.backend(&tag("SELECT 1"))));
    assert!(!fired(&s.backend(&be(b'D', b"SELECT"))));
    assert!(!fired(&s.backend(&be(b'E', b"SSELECT\0\0"))));
}

#[test]
fn a_query_or_parse_that_is_not_readable_text_is_never_matched() {
    let mut s = session(vec![sql_rule("a")]);
    // No terminating NUL, an invalid byte, two strings: none is a statement.
    assert!(!fired(&s.frontend(&fe(b'Q', b"a"))));
    assert!(!fired(&s.frontend(&fe(b'Q', b"a\xff\0"))));
    assert!(!fired(&s.frontend(&fe(b'Q', b"a\0a\0"))));
    for body in [&b"a"[..], b"\0a", b"\0a\xff\0\0\0"] {
        assert!(!fired(&s.frontend(&fe(b'P', body))));
        assert!(!run_statement(&mut s, ""));
    }
}

#[test]
fn sql_contains_counts_only_the_messages_it_selects() {
    let mut s = session(vec![rule(
        Matcher::sql_contains("insert into orders").nth(2),
        Action::CutBefore,
    )]);
    assert!(!fired(&s.frontend(&query("INSERT INTO ORDERS VALUES (1)"))));
    assert!(!fired(&s.frontend(&query("SELECT 1"))));
    assert!(!fired(&s.frontend(&sync())));
    assert!(!fired(
        &s.frontend(&parse("INSERT INTO orders VALUES ($1)"))
    ));
    assert!(run_statement(&mut s, ""));
    assert!(!fired(&s.frontend(&query("INSERT INTO ORDERS VALUES (3)"))));

    let mut s = session(vec![rule(
        Matcher::sql_contains("insert into orders").from(2),
        Action::CutBefore,
    )]);
    assert!(!fired(&s.frontend(&query("INSERT INTO orders VALUES (1)"))));
    assert!(fired(&s.frontend(&query("INSERT INTO orders VALUES (2)"))));
    assert!(fired(&s.frontend(&query("INSERT INTO orders VALUES (3)"))));
}

#[test]
fn counts_are_per_connection_and_per_rule() {
    let rules = vec![
        rule(Matcher::sql_contains("orders").nth(1), Action::CutBefore),
        rule(Matcher::sql_contains("orders").nth(2), Action::CutAfter),
    ];
    let mut s = session_seeded(rules.clone(), 1, 1);
    let first = s.frontend(&query("SELECT * FROM orders"));
    assert!(first.cut && first.fault.is_some());
    // The first rule acted; the second one still counted that message.
    let second = s.frontend(&query("SELECT * FROM orders"));
    assert!(fired(&second) && second.forward && second.cut);
    // A new connection starts from 0 again.
    let mut other = session_seeded(rules, 1, 2);
    assert!(other.frontend(&query("SELECT * FROM orders")).cut);
}

#[test]
fn a_reply_drop_cannot_start_at_a_sql_match() {
    assert_eq!(
        Rule::new(Matcher::sql_contains("orders"), Action::DropReply),
        Err(RuleError::DropReplyNeedsServerMessage)
    );
    assert_eq!(
        Matcher::sql_contains("orders").direction(),
        Direction::Frontend
    );
}

#[test]
#[should_panic(expected = "must not be empty")]
fn an_empty_sql_text_is_refused() {
    let _ = Matcher::sql_contains("");
}

#[test]
fn command_complete_matches_the_whole_tag() {
    let mut s = session(vec![rule(
        Matcher::command_complete("INSERT 0 1"),
        Action::CutAfter,
    )]);
    assert!(!fired(&s.backend(&tag("INSERT 0 2"))));
    assert!(!fired(&s.backend(&tag("INSERT 0 1 "))));
    assert!(fired(&s.backend(&tag("INSERT 0 1"))));
}

#[test]
fn any_matches_every_kind_in_its_direction() {
    let mut s = session(vec![rule(
        Matcher::any(Direction::Backend).from(2),
        Action::delay(Duration::from_millis(1)),
    )]);
    assert!(!fired(&s.backend(&data_row())));
    assert!(fired(&s.backend(&ready())));
    assert!(fired(&s.backend(&tag("x"))));
    assert!(!fired(&s.frontend(&query("q"))));
}

#[test]
fn a_reply_drop_needs_a_server_message() {
    assert_eq!(
        Rule::new(Matcher::commit_request(), Action::DropReply),
        Err(RuleError::DropReplyNeedsServerMessage)
    );
    assert_eq!(
        Rule::new(Matcher::any(Direction::Frontend), Action::DropReply),
        Err(RuleError::DropReplyNeedsServerMessage)
    );
    assert!(Rule::new(Matcher::any(Direction::Backend), Action::DropReply).is_ok());
}

#[test]
#[should_panic(expected = "counted from 1")]
fn nth_zero_is_refused() {
    let _ = Matcher::any(Direction::Frontend).nth(0);
}

#[test]
#[should_panic(expected = "counted from 1")]
fn from_zero_is_refused() {
    let _ = Matcher::any(Direction::Frontend).from(0);
}

#[test]
#[should_panic(expected = "probability")]
fn a_probability_outside_zero_to_one_is_refused() {
    let _ = rule(Matcher::any(Direction::Frontend), Action::CutAfter).with_probability(1.5);
}

#[test]
#[should_panic(expected = "probability")]
fn a_nan_probability_is_refused() {
    let _ = rule(Matcher::any(Direction::Frontend), Action::CutAfter).with_probability(f64::NAN);
}

#[test]
#[should_panic(expected = "longer than the longest")]
fn a_delay_range_must_be_ordered() {
    let _ = Action::delay_between(Duration::from_secs(2), Duration::from_secs(1));
}

#[test]
fn a_delay_built_by_hand_with_its_ends_swapped_waits_the_shorter_one() {
    // The enum's fields are public, so the ordering check of `delay_between`
    // can be bypassed; the engine must not misbehave when it is.
    let mut s = session(vec![rule(
        Matcher::frontend(FrontendKind::Query),
        Action::Delay {
            min: Duration::from_millis(30),
            max: Duration::from_millis(10),
        },
    )]);
    assert_eq!(
        s.frontend(&query("q")).delay,
        Some(Duration::from_millis(30))
    );
}

#[test]
fn a_rule_limited_to_one_connection_fires_only_there() {
    let rules = vec![Rule::drop_commit_reply().on_connection(1)];
    let mut first = session_seeded(rules.clone(), 1, 1);
    let mut second = session_seeded(rules, 1, 2);
    assert!(fired(&first.backend(&tag("COMMIT"))));
    let step = second.backend(&tag("COMMIT"));
    assert!(!fired(&step));
    assert!(step.forward);
}

#[test]
fn a_rule_for_another_connection_does_not_use_up_a_draw() {
    // Rule 0 belongs to connection 1 and has a probability. On every other
    // connection it must not draw, so rule 1 sees the draws it would see alone.
    let half = || Rule::cut_after(Direction::Backend, 1).with_probability(0.5);
    let alone = pattern(vec![half()]);
    let behind_other = pattern(vec![half().on_connection(1), half()]);
    assert_eq!(alone[1..], behind_other[1..]);
    assert!(alone.contains(&true) && alone.contains(&false));
}

fn pattern(rules: Vec<Rule>) -> Vec<bool> {
    (1..=40)
        .map(|connection| {
            let mut s = session_seeded(rules.clone(), 9, connection);
            fired(&s.backend(&data_row()))
        })
        .collect()
}

#[test]
#[should_panic(expected = "counted from 1")]
fn connection_zero_is_refused() {
    let _ = Rule::drop_commit_reply().on_connection(0);
}

mod prepared;
