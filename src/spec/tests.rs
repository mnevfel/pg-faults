use std::time::Duration;

use super::*;
use crate::message::{BackendKind, FrontendKind};
use crate::proxy::Direction;
use crate::rule::{Action, Matcher, Rule, RuleError};

fn parse(spec: &str) -> Result<Rule, SpecError> {
    spec.parse()
}

fn ok(spec: &str) -> Rule {
    parse(spec).unwrap_or_else(|e| panic!("`{spec}` should parse: {e}"))
}

fn err(spec: &str) -> SpecError {
    match parse(spec) {
        Ok(rule) => panic!("`{spec}` should not parse, got {rule:?}"),
        Err(e) => e,
    }
}

fn rule(matcher: Matcher, action: Action) -> Rule {
    Rule::new(matcher, action).unwrap()
}

#[test]
fn drop_commit_reply_is_the_shortcut_rule() {
    assert_eq!(ok("drop-commit-reply"), Rule::drop_commit_reply());
}

#[test]
fn drop_commit_reply_takes_an_occurrence_but_no_target() {
    assert_eq!(
        ok("drop-commit-reply@2"),
        rule(Matcher::commit_complete().nth(2), Action::DropReply)
    );
    assert_eq!(
        err("drop-commit-reply:query"),
        SpecError::Unexpected {
            action: "drop-commit-reply",
            text: ":query".into()
        }
    );
}

#[test]
fn drop_reply_names_the_server_message_it_starts_at() {
    assert_eq!(
        ok("drop-reply:backend@1"),
        rule(Matcher::any(Direction::Backend).nth(1), Action::DropReply)
    );
    assert_eq!(
        ok("drop-reply:command_complete=INSERT 0 1"),
        rule(Matcher::command_complete("INSERT 0 1"), Action::DropReply)
    );
}

#[test]
fn a_reply_drop_on_a_client_message_is_refused_by_the_rule() {
    assert_eq!(
        err("drop-reply:frontend"),
        SpecError::Rule(RuleError::DropReplyNeedsServerMessage)
    );
    assert_eq!(
        err("drop-reply:query"),
        SpecError::Rule(RuleError::DropReplyNeedsServerMessage)
    );
}

#[test]
fn cut_after_and_cut_before() {
    assert_eq!(
        ok("cut-after:commit_complete@2"),
        rule(Matcher::commit_complete().nth(2), Action::CutAfter)
    );
    assert_eq!(
        ok("cut-after:frontend@100"),
        Rule::cut_after(Direction::Frontend, 100)
    );
    assert_eq!(
        ok("cut-before:commit_request"),
        rule(Matcher::commit_request(), Action::CutBefore)
    );
}

#[test]
fn a_cut_inside_takes_its_byte_count_after_the_target() {
    assert_eq!(
        ok("cut-inside:commit_complete@2:5"),
        rule(
            Matcher::commit_complete().nth(2),
            Action::CutInside { bytes: 5 }
        )
    );
    // The count follows the last colon; the text before it may hold others.
    assert_eq!(
        ok("cut-inside:sql_contains=x::int:12,conn=1"),
        rule(
            Matcher::sql_contains("x::int"),
            Action::CutInside { bytes: 12 }
        )
        .on_connection(1)
    );
}

#[test]
fn a_cut_inside_needs_a_target_and_a_count_from_1() {
    let missing = |what| SpecError::Missing {
        action: "cut-inside",
        what,
    };
    assert_eq!(err("cut-inside"), missing("a target after `:`"));
    assert_eq!(
        err("cut-inside:query"),
        missing("a byte count after the target, as `:5`")
    );
    assert_eq!(err("cut-inside::5"), SpecError::UnknownTarget("".into()));
    assert_eq!(
        err("cut-inside:query:0"),
        SpecError::Rule(RuleError::CutInsideNeedsBytes)
    );
    for bad in ["", "-1", "+5", "1.5", "5b", " 5", "99999999999999999999"] {
        assert_eq!(
            err(&format!("cut-inside:query:{bad}")),
            SpecError::BadBytes(bad.into())
        );
    }
}

#[test]
fn a_one_way_delay_is_read_like_a_delay() {
    assert_eq!(
        ok("delay-one-way:backend:50ms"),
        Rule::new(
            Matcher::any(Direction::Backend),
            Action::delay_one_way(Duration::from_millis(50))
        )
        .unwrap()
    );
    assert_eq!(
        ok("delay-one-way:query@2:50ms-1s").action(),
        Action::delay_one_way_between(Duration::from_millis(50), Duration::from_secs(1))
    );
    for spec in ["delay-one-way", "delay-one-way:query"] {
        assert!(
            matches!(
                err(spec),
                SpecError::Missing {
                    action: "delay-one-way",
                    ..
                }
            ),
            "{spec}"
        );
    }
    assert!(matches!(
        err("delay-one-way:query:5"),
        SpecError::BadDuration(_)
    ));
}

#[test]
fn delays_are_fixed_or_a_range() {
    assert_eq!(
        ok("delay:frontend:50ms"),
        rule(
            Matcher::any(Direction::Frontend),
            Action::delay(Duration::from_millis(50))
        )
    );
    assert_eq!(
        ok("delay:backend:50ms-200ms"),
        rule(
            Matcher::any(Direction::Backend),
            Action::delay_between(Duration::from_millis(50), Duration::from_millis(200))
        )
    );
    assert_eq!(
        ok("delay:query@3+:2s"),
        rule(
            Matcher::frontend(FrontendKind::Query).from(3),
            Action::delay(Duration::from_secs(2))
        )
    );
    assert_eq!(
        ok("delay:query:500ms-1s"),
        rule(
            Matcher::frontend(FrontendKind::Query),
            Action::delay_between(Duration::from_millis(500), Duration::from_secs(1))
        )
    );
}

#[test]
fn options_follow_the_head_in_any_order() {
    let expected = rule(Matcher::commit_complete(), Action::DropReply)
        .with_probability(0.3)
        .named("lost reply")
        .on_connection(1);
    assert_eq!(
        ok("drop-commit-reply,p=0.3,name=lost reply,conn=1"),
        expected
    );
    assert_eq!(
        ok("drop-commit-reply,conn=1,name=lost reply,p=0.3"),
        expected
    );
    assert_eq!(ok("drop-commit-reply,p=1").probability(), 1.0);
    assert_eq!(ok("drop-commit-reply,p=0").probability(), 0.0);
    assert_eq!(ok("drop-commit-reply,p=.5").probability(), 0.5);
}

#[test]
fn a_name_may_hold_an_equals_sign_and_spaces() {
    assert_eq!(ok("cut-after:backend@1,name=a = b").name(), Some("a = b"));
}

#[test]
fn selectors_name_a_kind_with_its_direction_implied() {
    assert_eq!(
        ok("cut-before:parse").matcher(),
        &Matcher::frontend(FrontendKind::Parse)
    );
    assert_eq!(
        ok("cut-before:ready_for_query").matcher(),
        &Matcher::backend(BackendKind::ReadyForQuery)
    );
    assert_eq!(
        ok("cut-before:error_response").matcher(),
        &Matcher::backend(BackendKind::ErrorResponse)
    );
    assert_eq!(
        ok("cut-before:command_complete").matcher(),
        &Matcher::backend(BackendKind::CommandComplete)
    );
    // Dashes read as underscores, so both spellings work.
    assert_eq!(
        ok("cut-before:commit-complete").matcher(),
        &Matcher::commit_complete()
    );
}

#[test]
fn a_kind_in_both_directions_needs_its_direction() {
    assert_eq!(
        err("cut-after:copy_data"),
        SpecError::AmbiguousTarget("copy_data".into())
    );
    assert_eq!(
        ok("cut-after:frontend.copy_data").matcher(),
        &Matcher::frontend(FrontendKind::CopyData)
    );
    assert_eq!(
        ok("cut-after:backend.copy_data").matcher(),
        &Matcher::backend(BackendKind::CopyData)
    );
    assert_eq!(
        err("cut-after:frontend.data_row"),
        SpecError::UnknownTarget("frontend.data_row".into())
    );
}

#[test]
fn every_known_message_kind_has_a_selector_name() {
    for tag in 0..=255u8 {
        if !matches!(FrontendKind::from_tag(tag), FrontendKind::Unknown(_)) {
            let kind = FrontendKind::from_tag(tag);
            assert!(
                FRONTEND_KINDS.iter().any(|(_, k)| *k == kind),
                "{kind:?} has no selector name"
            );
        }
        if !matches!(BackendKind::from_tag(tag), BackendKind::Unknown(_)) {
            let kind = BackendKind::from_tag(tag);
            assert!(
                BACKEND_KINDS.iter().any(|(_, k)| *k == kind),
                "{kind:?} has no selector name"
            );
        }
    }
    // Names are unique within a direction and written in snake case.
    for table in [
        FRONTEND_KINDS.iter().map(|(n, _)| *n).collect::<Vec<_>>(),
        BACKEND_KINDS.iter().map(|(n, _)| *n).collect::<Vec<_>>(),
    ] {
        let mut sorted = table.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted.len(), table.len());
        assert!(
            table
                .iter()
                .all(|n| n.bytes().all(|b| b.is_ascii_lowercase() || b == b'_'))
        );
    }
}

#[test]
fn an_occurrence_counts_from_one() {
    assert_eq!(
        ok("cut-after:query@4").matcher().occurrence(),
        crate::Occurrence::Nth(4)
    );
    assert_eq!(
        ok("cut-after:query@4+").matcher().occurrence(),
        crate::Occurrence::From(4)
    );
    assert_eq!(
        ok("cut-after:query").matcher().occurrence(),
        crate::Occurrence::Every
    );
    for bad in ["@0", "@", "@+", "@x", "@-1", "@1++", "@2 ", "@1.5"] {
        let spec = format!("cut-after:query{bad}");
        assert!(
            matches!(err(&spec), SpecError::BadOccurrence(_)),
            "{spec}: {:?}",
            err(&spec)
        );
    }
    assert!(matches!(
        err("cut-after:query@99999999999999999999"),
        SpecError::BadOccurrence(_)
    ));
}

#[test]
fn nothing_but_a_known_action_starts_a_spec() {
    assert_eq!(err(""), SpecError::Empty);
    assert_eq!(
        err("explode:query"),
        SpecError::UnknownAction("explode".into())
    );
    assert_eq!(
        err("Cut-After:query"),
        SpecError::UnknownAction("Cut-After".into())
    );
    assert_eq!(
        err(" cut-after:query"),
        SpecError::UnknownAction(" cut-after".into())
    );
    assert_eq!(err("p=0.3"), SpecError::UnknownAction("p=0.3".into()));
    assert_eq!(err(",p=0.3"), SpecError::UnknownAction("".into()));
}

#[test]
fn an_action_that_needs_a_target_or_a_duration_says_so() {
    assert_eq!(
        err("cut-after"),
        SpecError::Missing {
            action: "cut-after",
            what: "a target after `:`"
        }
    );
    assert_eq!(
        err("drop-reply"),
        SpecError::Missing {
            action: "drop-reply",
            what: "a target after `:`"
        }
    );
    assert_eq!(
        err("delay:query"),
        SpecError::Missing {
            action: "delay",
            what: "a duration after the target, as `:50ms` or `:50ms-200ms`"
        }
    );
    assert_eq!(
        err("delay@2:50ms"),
        SpecError::Missing {
            action: "delay",
            what: "a target after `:`"
        }
    );
    assert_eq!(err("cut-after:"), SpecError::UnknownTarget("".into()));
    assert_eq!(err("cut-after:@2"), SpecError::UnknownTarget("".into()));
    assert_eq!(err("delay::50ms"), SpecError::UnknownTarget("".into()));
    assert!(matches!(err("delay:query:"), SpecError::BadDuration(_)));
}

#[test]
fn an_unknown_target_is_named_and_any_asks_for_a_direction() {
    assert_eq!(
        err("cut-after:commit"),
        SpecError::UnknownTarget("commit".into())
    );
    assert_eq!(err("delay:any:50ms"), SpecError::AnyNeedsDirection);
    assert_eq!(
        err("cut-after:command_complete="),
        SpecError::UnknownTarget("command_complete=".into())
    );
}

#[test]
fn a_duration_needs_a_unit_and_an_ordered_range() {
    for bad in [
        "50",
        "ms",
        "-50ms",
        "50ms-",
        "200ms-50ms",
        "1m",
        "1.5s",
        "50 ms",
        "50ms-200",
        "5ms-10ms-20ms",
        "99999999999999999999s",
        "99999999999999999999ms",
    ] {
        let spec = format!("delay:query:{bad}");
        assert!(
            matches!(err(&spec), SpecError::BadDuration(_)),
            "{spec}: {:?}",
            err(&spec)
        );
    }
    assert_eq!(
        ok("delay:query:0ms").action(),
        Action::delay(Duration::ZERO)
    );
}

#[test]
fn options_are_checked() {
    assert_eq!(err("cut-after:query,"), SpecError::EmptyOption);
    assert_eq!(err("cut-after:query,,p=1"), SpecError::EmptyOption);
    assert_eq!(
        err("cut-after:query,fast"),
        SpecError::UnknownOption("fast".into())
    );
    assert_eq!(
        err("cut-after:query,speed=3"),
        SpecError::UnknownOption("speed".into())
    );
    assert_eq!(
        err("cut-after:query,p=0.1,p=0.2"),
        SpecError::DuplicateOption("p")
    );
    assert_eq!(
        err("cut-after:query,name=a,name=b"),
        SpecError::DuplicateOption("name")
    );
    assert_eq!(
        err("cut-after:query,conn=1,conn=2"),
        SpecError::DuplicateOption("conn")
    );
    for bad in ["", "x", "1.5", "-0.1", "NaN", "inf", "1e999"] {
        let spec = format!("cut-after:query,p={bad}");
        assert!(
            matches!(err(&spec), SpecError::BadValue { option: "p", .. }),
            "{spec}: {:?}",
            err(&spec)
        );
    }
    for bad in ["", "0", "-1", "x", "1.5"] {
        let spec = format!("cut-after:query,conn={bad}");
        assert!(
            matches!(err(&spec), SpecError::BadValue { option: "conn", .. }),
            "{spec}"
        );
    }
    assert!(matches!(
        err("cut-after:query,name="),
        SpecError::BadValue { option: "name", .. }
    ));
}

#[test]
fn every_error_says_what_was_wrong() {
    let samples = [
        "",
        "explode",
        "cut-after",
        "cut-after:nope",
        "delay:any:1ms",
        "cut-after:copy_data",
        "cut-after:query@0",
        "delay:query:5",
        "cut-inside:query",
        "cut-inside:query:x",
        "cut-inside:query:0",
        "cut-after:query,",
        "cut-after:query,zzz",
        "cut-after:query,p=2",
        "drop-reply:frontend",
        "drop-commit-reply:x",
    ];
    for spec in samples {
        let message = err(spec).to_string();
        assert!(message.len() > 10, "`{spec}`: `{message}`");
        assert!(!message.ends_with('.'), "`{spec}`: `{message}`");
    }
    assert!(err("cut-after:nope").to_string().contains("`nope`"));
    assert!(err("explode:query").to_string().contains("`explode`"));
}

#[test]
fn sql_contains_takes_the_text_after_the_equals_sign() {
    assert_eq!(
        ok("cut-before:sql_contains=INSERT INTO orders"),
        rule(
            Matcher::sql_contains("INSERT INTO orders"),
            Action::CutBefore
        )
    );
    assert_eq!(
        ok("cut-after:sql_contains=insert into orders@2"),
        rule(
            Matcher::sql_contains("insert into orders").nth(2),
            Action::CutAfter
        )
    );
    assert_eq!(
        ok("cut-before:sql_contains=orders@3+,p=0.5,name=late orders,conn=1"),
        rule(Matcher::sql_contains("orders").from(3), Action::CutBefore)
            .with_probability(0.5)
            .named("late orders")
            .on_connection(1)
    );
    // Spaces are kept, dashes are not turned into underscores, `=` and `:`
    // belong to the text.
    assert_eq!(
        ok("cut-before:sql_contains= a-b = c::int ").matcher(),
        &Matcher::sql_contains(" a-b = c::int ")
    );
}

#[test]
fn sql_contains_with_a_delay_keeps_the_duration_apart() {
    assert_eq!(
        ok("delay:sql_contains=x::int:50ms-200ms"),
        rule(
            Matcher::sql_contains("x::int"),
            Action::delay_between(Duration::from_millis(50), Duration::from_millis(200))
        )
    );
    assert_eq!(
        ok("delay:sql_contains=orders@2:1s,p=0.5"),
        rule(
            Matcher::sql_contains("orders").nth(2),
            Action::delay(Duration::from_secs(1))
        )
        .with_probability(0.5)
    );
}

#[test]
fn a_comma_an_at_sign_and_a_backslash_in_sql_text_are_escaped() {
    assert_eq!(
        ok(r"cut-before:sql_contains=INSERT INTO orders (a\, b)").matcher(),
        &Matcher::sql_contains("INSERT INTO orders (a, b)")
    );
    assert_eq!(
        ok(r"cut-before:sql_contains=a \@> b@2").matcher(),
        &Matcher::sql_contains("a @> b").nth(2)
    );
    assert_eq!(
        ok(r"cut-before:sql_contains=E'\\'").matcher(),
        &Matcher::sql_contains(r"E'\'")
    );
    // An escaped backslash does not escape the comma after it.
    assert_eq!(
        ok(r"cut-before:sql_contains=x\\,p=0.5"),
        rule(Matcher::sql_contains(r"x\"), Action::CutBefore).with_probability(0.5)
    );
    // Options are not text: their commas are not escaped.
    let escaped = ok(r"cut-before:sql_contains=a\,b,name=n");
    assert_eq!(escaped.matcher(), &Matcher::sql_contains("a,b"));
    assert_eq!(escaped.name(), Some("n"));
}

#[test]
fn a_bad_escape_in_sql_text_is_refused() {
    for spec in [
        r"cut-before:sql_contains=a\nb",
        r"cut-before:sql_contains=a\",
        r"cut-before:sql_contains=a\'b",
    ] {
        assert!(
            matches!(err(spec), SpecError::BadEscape(_)),
            "{spec}: {:?}",
            err(spec)
        );
    }
    // A well formed escape at the very end is fine.
    assert_eq!(
        ok(r"cut-before:sql_contains=a\@").matcher(),
        &Matcher::sql_contains("a@")
    );
}

#[test]
fn sql_contains_needs_text_and_a_good_occurrence() {
    assert_eq!(
        err("cut-before:sql_contains="),
        SpecError::UnknownTarget("sql_contains=".into())
    );
    assert_eq!(
        err("cut-before:sql_contains=@2"),
        SpecError::UnknownTarget("sql_contains=@2".into())
    );
    assert_eq!(
        err("cut-before:sql_contains=orders@0"),
        SpecError::BadOccurrence("0".into())
    );
    assert_eq!(
        err("cut-before:sql_contains=a@b@2"),
        SpecError::BadOccurrence("b@2".into())
    );
    // Without the `=` it is not a target at all.
    assert_eq!(
        err("cut-before:sql_contains"),
        SpecError::UnknownTarget("sql_contains".into())
    );
}

#[test]
fn a_reply_drop_on_sql_text_is_refused_by_the_rule() {
    assert_eq!(
        err("drop-reply:sql_contains=orders"),
        SpecError::Rule(RuleError::DropReplyNeedsServerMessage)
    );
}

#[test]
fn a_backslash_outside_sql_text_means_what_it_did_before() {
    // Only a head with `sql_contains=` reads escapes; elsewhere a backslash is
    // an ordinary character and the comma still ends the part.
    let rule = ok(r"cut-after:command_complete=x\,p=0.5");
    assert_eq!(rule.matcher(), &Matcher::command_complete(r"x\"));
    assert_eq!(rule.probability(), 0.5);
    assert_eq!(ok(r"drop-commit-reply,name=a\,p=0.5").name(), Some(r"a\"));
}
