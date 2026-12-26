//! `sql_contains` across the extended protocol: which message runs a
//! statement whose text matches, as the connection's state changes.

use super::*;

/// Fires on every selected message and changes nothing, so the occurrence in
/// the fault is the running count of what was selected.
fn watching(text: &str) -> Session {
    session(vec![rule(
        Matcher::sql_contains(text),
        Action::delay(Duration::ZERO),
    )])
}

/// The count of the message, when it was selected.
fn hit(step: Step) -> Option<u64> {
    step.fault.map(|f| f.occurrence)
}

fn cstr(parts: &[&str], rest: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    for part in parts {
        body.extend_from_slice(part.as_bytes());
        body.push(0);
    }
    body.extend_from_slice(rest);
    body
}

fn parse_as(name: &str, sql: &str) -> FrontendMessage {
    fe(b'P', &cstr(&[name, sql], &[0, 0]))
}

fn bind(portal: &str, statement: &str) -> FrontendMessage {
    fe(b'B', &cstr(&[portal, statement], &[0; 6]))
}

fn execute(portal: &str) -> FrontendMessage {
    fe(b'E', &cstr(&[portal], &[0; 4]))
}

fn close_statement(name: &str) -> FrontendMessage {
    let mut body = vec![b'S'];
    body.extend_from_slice(&cstr(&[name], &[]));
    fe(b'C', &body)
}

fn close_portal(name: &str) -> FrontendMessage {
    let mut body = vec![b'P'];
    body.extend_from_slice(&cstr(&[name], &[]));
    fe(b'C', &body)
}

fn parsed() -> BackendMessage {
    be(b'1', &[])
}

fn bound() -> BackendMessage {
    be(b'2', &[])
}

fn closed() -> BackendMessage {
    be(b'3', &[])
}

fn error() -> BackendMessage {
    be(b'E', b"SERROR\0C42601\0Mno\0\0")
}

fn ready_in_transaction() -> BackendMessage {
    be(b'Z', b"T")
}

fn replies(s: &mut Session, messages: &[BackendMessage]) {
    for m in messages {
        s.backend(m);
    }
}

/// Parse and Sync, answered: the way a client fills its statement cache.
fn prepare(s: &mut Session, name: &str, sql: &str) {
    assert_eq!(
        hit(s.frontend(&parse_as(name, sql))),
        None,
        "a Parse runs nothing"
    );
    s.frontend(&sync());
    replies(s, &[parsed(), ready()]);
}

/// Bind and Execute on the unnamed portal, then Sync. Returns what the
/// Execute was counted as. The replies are left to the caller.
fn send_run(s: &mut Session, statement: &str) -> Option<u64> {
    assert_eq!(
        hit(s.frontend(&bind("", statement))),
        None,
        "a Bind runs nothing"
    );
    let counted = hit(s.frontend(&execute("")));
    s.frontend(&sync());
    counted
}

fn run(s: &mut Session, statement: &str) -> Option<u64> {
    let counted = send_run(s, statement);
    replies(s, &[bound(), tag("INSERT 0 1"), ready()]);
    counted
}

#[test]
fn every_execution_of_a_statement_parsed_once_is_counted() {
    let mut s = watching("insert into orders");
    prepare(&mut s, "s1", "INSERT INTO orders VALUES ($1)");
    prepare(&mut s, "s2", "SELECT 1");
    assert_eq!(run(&mut s, "s1"), Some(1));
    assert_eq!(run(&mut s, "s2"), None);
    assert_eq!(run(&mut s, "s1"), Some(2));
}

#[test]
fn nth_counts_executions() {
    let mut s = session(vec![rule(
        Matcher::sql_contains("orders").nth(2),
        Action::CutBefore,
    )]);
    prepare(&mut s, "s1", "INSERT INTO orders VALUES ($1)");
    s.frontend(&bind("", "s1"));
    assert!(s.frontend(&execute("")).forward);
    s.frontend(&sync());
    replies(&mut s, &[bound(), tag("INSERT 0 1"), ready()]);
    s.frontend(&bind("", "s1"));
    let step = s.frontend(&execute(""));
    assert!(step.cut && !step.forward);
}

#[test]
fn a_parse_bind_execute_batch_counts_once() {
    let mut s = watching("orders");
    assert_eq!(hit(s.frontend(&parse_as("", "DELETE FROM orders"))), None);
    assert_eq!(send_run(&mut s, ""), Some(1));
    replies(&mut s, &[parsed(), bound(), tag("DELETE 0"), ready()]);
    assert_eq!(hit(s.frontend(&query("select * from orders"))), Some(2));
}

#[test]
fn executing_a_portal_again_is_the_same_execution() {
    // A row limit: the client fetches the rest with a second Execute.
    let mut s = watching("orders");
    prepare(&mut s, "s1", "SELECT * FROM orders");
    s.frontend(&bind("p", "s1"));
    assert_eq!(hit(s.frontend(&execute("p"))), Some(1));
    assert_eq!(hit(s.frontend(&execute("p"))), None);
    // A new portal is a new execution.
    s.frontend(&bind("q", "s1"));
    assert_eq!(hit(s.frontend(&execute("q"))), Some(2));
}

#[test]
fn a_new_unnamed_statement_replaces_the_old_one() {
    let mut s = watching("orders");
    prepare(&mut s, "", "DELETE FROM orders");
    assert_eq!(run(&mut s, ""), Some(1));
    prepare(&mut s, "", "SELECT 1");
    assert_eq!(run(&mut s, ""), None);
}

#[test]
fn a_bind_replaces_the_unnamed_portal() {
    let mut s = watching("orders");
    prepare(&mut s, "s1", "DELETE FROM orders");
    prepare(&mut s, "s2", "SELECT 1");
    s.frontend(&bind("", "s1"));
    s.frontend(&bind("", "s2"));
    assert_eq!(hit(s.frontend(&execute(""))), None);
}

#[test]
fn a_portal_keeps_its_statement_when_the_unnamed_one_is_replaced() {
    let mut s = watching("orders");
    prepare(&mut s, "", "DELETE FROM orders");
    s.frontend(&bind("p", ""));
    s.frontend(&parse_as("", "SELECT 1"));
    assert_eq!(hit(s.frontend(&execute("p"))), Some(1));
}

#[test]
fn a_simple_query_destroys_the_unnamed_statement_and_portal() {
    let mut s = watching("orders");
    prepare(&mut s, "", "DELETE FROM orders");
    s.frontend(&bind("", ""));
    s.frontend(&query("BEGIN"));
    assert_eq!(hit(s.frontend(&execute(""))), None);
    replies(&mut s, &[bound(), tag("BEGIN"), ready_in_transaction()]);
    assert_eq!(run(&mut s, ""), None);
}

#[test]
fn a_closed_statement_is_forgotten_and_a_portal_bound_from_it_still_runs() {
    let mut s = watching("orders");
    prepare(&mut s, "s1", "DELETE FROM orders");
    s.frontend(&bind("p", "s1"));
    s.frontend(&close_statement("s1"));
    // PostgreSQL runs it (see `tests/postgres.rs`).
    assert_eq!(hit(s.frontend(&execute("p"))), Some(1));
    s.frontend(&sync());
    replies(&mut s, &[bound(), closed(), tag("DELETE 0"), ready()]);
    assert_eq!(run(&mut s, "s1"), None);
}

#[test]
fn a_closed_portal_is_forgotten() {
    let mut s = watching("orders");
    prepare(&mut s, "s1", "DELETE FROM orders");
    s.frontend(&bind("p", "s1"));
    s.frontend(&close_portal("p"));
    assert_eq!(hit(s.frontend(&execute("p"))), None);
}

#[test]
fn a_parse_refused_for_a_name_in_use_leaves_the_old_statement() {
    let mut s = watching("orders");
    prepare(&mut s, "s1", "DELETE FROM orders");
    s.frontend(&parse_as("s1", "SELECT 1"));
    s.frontend(&sync());
    replies(&mut s, &[error(), ready()]);
    assert_eq!(run(&mut s, "s1"), Some(1));

    // The other way round: the refused text must not be taken over.
    let mut s = watching("orders");
    prepare(&mut s, "s1", "SELECT 1");
    s.frontend(&parse_as("s1", "DELETE FROM orders"));
    s.frontend(&sync());
    replies(&mut s, &[error(), ready()]);
    assert_eq!(run(&mut s, "s1"), None);
}

#[test]
fn a_parse_the_server_rejects_is_not_remembered() {
    let mut s = watching("orders");
    s.frontend(&parse_as("s1", "DELETE FORM orders"));
    s.frontend(&sync());
    replies(&mut s, &[error(), ready()]);
    assert_eq!(run(&mut s, "s1"), None);
}

#[test]
fn a_rejected_unnamed_parse_leaves_no_unnamed_statement() {
    let mut s = watching("orders");
    prepare(&mut s, "", "DELETE FROM orders");
    s.frontend(&parse_as("", "SELEC"));
    s.frontend(&sync());
    replies(&mut s, &[error(), ready()]);
    assert_eq!(run(&mut s, ""), None);
}

#[test]
fn an_error_undoes_the_rest_of_its_batch_only() {
    let mut s = watching("orders");
    prepare(&mut s, "keep", "DELETE FROM orders");
    // Pipelined: the first batch fails at its first Parse, so the server
    // skips the Close; the second batch is processed.
    s.frontend(&parse_as("bad", "SELEC"));
    s.frontend(&close_statement("keep"));
    s.frontend(&parse_as("skipped", "DELETE FROM orders"));
    s.frontend(&sync());
    s.frontend(&parse_as("later", "UPDATE orders SET a = 1"));
    s.frontend(&sync());
    replies(&mut s, &[error(), ready(), parsed(), ready()]);
    assert_eq!(run(&mut s, "keep"), Some(1));
    assert_eq!(run(&mut s, "skipped"), None);
    assert_eq!(run(&mut s, "later"), Some(2));
}

#[test]
fn after_an_error_nothing_changes_until_the_sync() {
    // Flush instead of Sync: the error arrives first, then the client goes on
    // sending messages that the server skips.
    let mut s = watching("orders");
    prepare(&mut s, "keep", "DELETE FROM orders");
    s.frontend(&parse_as("bad", "SELEC"));
    replies(&mut s, &[error()]);
    s.frontend(&close_statement("keep"));
    s.frontend(&parse_as("skipped", "DELETE FROM orders"));
    s.frontend(&sync());
    replies(&mut s, &[ready()]);
    assert_eq!(run(&mut s, "keep"), Some(1));
    assert_eq!(run(&mut s, "skipped"), None);
}

#[test]
fn a_failed_query_does_not_undo_the_batch_behind_it() {
    let mut s = watching("orders");
    s.frontend(&query("SELEC"));
    s.frontend(&parse_as("s1", "DELETE FROM orders"));
    s.frontend(&sync());
    replies(&mut s, &[error(), ready(), parsed(), ready()]);
    assert_eq!(run(&mut s, "s1"), Some(1));
}

#[test]
fn portals_end_with_the_transaction() {
    let mut s = watching("orders");
    prepare(&mut s, "s1", "SELECT * FROM orders");

    // Inside a transaction block a portal survives the Sync.
    s.frontend(&bind("p", "s1"));
    s.frontend(&sync());
    replies(&mut s, &[bound(), ready_in_transaction()]);
    assert_eq!(hit(s.frontend(&execute("p"))), Some(1));

    // Outside one it does not.
    s.frontend(&bind("q", "s1"));
    s.frontend(&sync());
    replies(&mut s, &[bound(), ready()]);
    assert_eq!(hit(s.frontend(&execute("q"))), None);
}

#[test]
fn pipelined_runs_are_counted_before_any_reply() {
    let mut s = watching("orders");
    s.frontend(&parse_as("s1", "DELETE FROM orders"));
    assert_eq!(send_run(&mut s, "s1"), Some(1));
    assert_eq!(send_run(&mut s, "s1"), Some(2));
    replies(&mut s, &[parsed(), bound(), tag("DELETE 0"), ready()]);
    replies(&mut s, &[bound(), tag("DELETE 0"), ready()]);
    assert_eq!(run(&mut s, "s1"), Some(3));
}

#[test]
fn deallocate_sent_as_sql_forgets_the_statement() {
    for (sql, name) in [
        ("DEALLOCATE s1", "s1"),
        ("deallocate prepare S1;", "s1"),
        ("  DEALLOCATE \"Mixed \"\"q\"\"\" ", "Mixed \"q\""),
    ] {
        let mut s = watching("orders");
        prepare(&mut s, name, "DELETE FROM orders");
        s.frontend(&query(sql));
        replies(&mut s, &[tag("DEALLOCATE"), ready()]);
        assert_eq!(run(&mut s, name), None, "{sql}");
    }
}

#[test]
fn a_refused_deallocate_forgets_nothing() {
    let mut s = watching("orders");
    prepare(&mut s, "s1", "DELETE FROM orders");
    // In a failed transaction block the server rejects it.
    s.frontend(&query("DEALLOCATE s1"));
    replies(&mut s, &[error(), be(b'Z', b"E")]);
    assert_eq!(run(&mut s, "s1"), Some(1));
}

#[test]
fn deallocate_all_and_discard_all_forget_every_statement() {
    for done in ["DEALLOCATE ALL", "DISCARD ALL"] {
        let mut s = watching("orders");
        prepare(&mut s, "s1", "DELETE FROM orders");
        s.frontend(&query(done));
        // Sent behind it, before its reply: this one stays.
        s.frontend(&parse_as("s2", "DELETE FROM orders"));
        s.frontend(&sync());
        replies(&mut s, &[tag(done), ready(), parsed(), ready()]);
        assert_eq!(run(&mut s, "s1"), None, "{done}");
        assert_eq!(run(&mut s, "s2"), Some(1), "{done}");
    }
}

#[test]
fn deallocate_all_from_a_prepared_statement_keeps_the_unnamed_one() {
    for done in ["DEALLOCATE ALL", "DISCARD ALL"] {
        let mut s = watching("orders");
        prepare(&mut s, "s1", "DELETE FROM orders");
        prepare(&mut s, "drop", done);
        prepare(&mut s, "", "DELETE FROM orders");
        assert_eq!(send_run(&mut s, "drop"), None);
        replies(&mut s, &[bound(), tag(done), ready()]);
        assert_eq!(run(&mut s, "s1"), None, "{done}");
        assert_eq!(run(&mut s, ""), Some(1), "{done}");
    }
}

#[test]
fn a_function_call_keeps_the_unnamed_statement_and_ends_its_batch() {
    let mut s = watching("orders");
    prepare(&mut s, "", "DELETE FROM orders");
    s.frontend(&fe(b'F', &[0; 10]));
    // Sent behind the call, before its reply.
    s.frontend(&parse_as("s1", "DELETE FROM orders"));
    s.frontend(&sync());
    replies(&mut s, &[be(b'V', &[0; 4]), ready(), parsed(), ready()]);
    assert_eq!(s.pending_replies(), 0);
    assert_eq!(run(&mut s, ""), Some(1));
    // A refused call does not undo what is sent behind it.
    s.frontend(&fe(b'F', &[0; 10]));
    s.frontend(&parse_as("s2", "DELETE FROM orders"));
    s.frontend(&sync());
    replies(&mut s, &[error(), ready(), parsed(), ready()]);
    assert_eq!(run(&mut s, "s2"), Some(2));
}

#[test]
fn a_sync_the_server_ignores_during_copy_in_does_not_shift_the_replies() {
    let mut s = watching("orders");
    prepare(&mut s, "copy", "COPY t FROM STDIN");
    prepare(&mut s, "keep", "DELETE FROM orders");
    // libpq sends Sync right behind Execute and another after CopyDone; the
    // server reads the first one in copy mode and drops it.
    s.frontend(&bind("", "copy"));
    s.frontend(&execute(""));
    s.frontend(&sync());
    replies(&mut s, &[bound(), be(b'G', &[0, 0, 0])]);
    s.frontend(&fe(b'd', b"1\n"));
    s.frontend(&fe(b'c', &[]));
    s.frontend(&sync());
    replies(&mut s, &[tag("COPY 1"), ready()]);
    // If the replies were off by one, this rejected Parse would be read as
    // part of an earlier batch and be remembered.
    s.frontend(&parse_as("bad", "SELEC orders"));
    s.frontend(&sync());
    replies(&mut s, &[error(), ready()]);
    assert_eq!(run(&mut s, "bad"), None);
    assert_eq!(run(&mut s, "keep"), Some(1));
}

#[test]
fn a_query_is_selected_as_before_and_a_parse_alone_is_not() {
    let mut s = watching("orders");
    assert_eq!(hit(s.frontend(&parse("SELECT * FROM orders"))), None);
    assert_eq!(hit(s.frontend(&query("SELECT * FROM orders"))), Some(1));
}

#[test]
fn statements_are_followed_only_where_a_sql_rule_applies() {
    let elsewhere = rule(Matcher::sql_contains("orders"), Action::CutBefore).on_connection(2);
    let other = Rule::cut_after(Direction::Backend, 1000);
    assert!(!session(vec![elsewhere.clone(), other]).follows_statements());
    assert!(session_seeded(vec![elsewhere], 1, 2).follows_statements());
}

#[test]
fn the_number_of_statements_remembered_is_bounded() {
    let mut s = watching("orders");
    for i in 0..=crate::statements::MAX_NAMES {
        prepare(&mut s, &format!("s{i}"), "DELETE FROM orders");
    }
    let last = format!("s{}", crate::statements::MAX_NAMES);
    assert_eq!(run(&mut s, "s0"), Some(1));
    assert_eq!(run(&mut s, &last), None);
    // A name longer than the limit is not remembered either.
    let long = "n".repeat(crate::statements::MAX_NAME_LEN + 1);
    s.frontend(&close_statement("s0"));
    s.frontend(&sync());
    replies(&mut s, &[closed(), ready()]);
    prepare(&mut s, &long, "DELETE FROM orders");
    assert_eq!(run(&mut s, &long), None);
    // The place Close freed is used again.
    prepare(&mut s, "again", "DELETE FROM orders");
    assert_eq!(run(&mut s, "again"), Some(2));
}

#[test]
fn past_the_backlog_limit_prepared_statements_are_no_longer_followed() {
    let mut s = watching("orders");
    prepare(&mut s, "s1", "DELETE FROM orders");
    // No reply is read, so the queue only grows.
    assert_eq!(send_run(&mut s, "s1"), Some(1));
    for _ in 0..crate::statements::MAX_PENDING / 3 {
        send_run(&mut s, "s1");
        assert!(s.pending_replies() <= crate::statements::MAX_PENDING);
    }
    assert_eq!(send_run(&mut s, "s1"), None);
    assert_eq!(s.pending_replies(), 0);
    // A Query carries its own text and is still matched.
    assert!(hit(s.frontend(&query("DELETE FROM orders"))).is_some());
}

#[test]
fn open_portals_survive_deallocate_all() {
    let mut s = watching("orders");
    prepare(&mut s, "s1", "DELETE FROM orders");
    s.frontend(&bind("p", "s1"));
    s.frontend(&sync());
    replies(&mut s, &[bound(), ready_in_transaction()]);
    s.frontend(&query("DEALLOCATE ALL"));
    replies(&mut s, &[tag("DEALLOCATE ALL"), ready_in_transaction()]);
    assert_eq!(hit(s.frontend(&execute("p"))), Some(1));
}
