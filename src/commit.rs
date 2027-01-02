//! Recognising a COMMIT and the reply to it.
//!
//! There are two ways to see a commit, and a rule may need either:
//!
//! * From the client side, [`is_commit_request`] tells that a `Query` or `Parse`
//!   message carries a bare COMMIT or COMMIT PREPARED statement. It reads SQL
//!   text, so it cannot see a COMMIT inside a multi-statement string, and it
//!   cannot know whether the server will really commit (in a failed transaction
//!   COMMIT rolls back).
//! * From the server side, [`CommitWatcher`] reads the backend stream and
//!   reports the `CommandComplete` whose tag is `COMMIT` or `COMMIT PREPARED`
//!   and the `ReadyForQuery` that closes that command cycle. It does not matter
//!   how the client asked (simple query, extended protocol, several statements
//!   in one string). The tag `COMMIT` answers a COMMIT statement, so it also
//!   comes for a COMMIT sent with no transaction open: the server then commits
//!   nothing, sends a `WARNING` (SQLSTATE 25P01) before the `CommandComplete`,
//!   and still tags it `COMMIT`. It is never sent for a statement that commits
//!   by itself outside BEGIN (autocommit): `INSERT` is answered `INSERT 0 1`,
//!   and so on. Only an explicit COMMIT (or `END`) produces the tag. `COMMIT
//!   PREPARED`, the second phase of a two-phase commit, has a tag of its own and
//!   is always a real commit: the server answers an unknown transaction name
//!   with an error.
//!
//! The server side is the reliable one; the client side is for rules that must
//! act before the COMMIT reaches the server.

use crate::frame::{BackendMessage, FrontendMessage};
use crate::message::BackendKind;

/// True if `sql` is exactly one COMMIT or COMMIT PREPARED statement.
///
/// Accepted, in any case and with surrounding whitespace and semicolons:
/// `COMMIT` or `END`, then optionally `WORK` or `TRANSACTION`, then optionally
/// `AND CHAIN` or `AND NO CHAIN`; or `COMMIT PREPARED` and the transaction's
/// name as a plain string literal (`'name'`, a quote inside it doubled).
///
/// Not recognised: SQL comments around the statement, several statements in one
/// string, a name written as `E'...'`, `U&'...'` or `$$...$$`. `PREPARE
/// TRANSACTION` commits nothing yet and is not a COMMIT.
pub fn is_commit_statement(sql: &str) -> bool {
    let sql = sql.trim_matches(|c: char| c == ';' || c.is_whitespace());
    if is_commit_prepared(sql) {
        return true;
    }
    let mut words = sql.split_whitespace().peekable();
    match words.next() {
        Some(w) if w.eq_ignore_ascii_case("COMMIT") || w.eq_ignore_ascii_case("END") => {}
        _ => return false,
    }
    let _ =
        words.next_if(|w| w.eq_ignore_ascii_case("WORK") || w.eq_ignore_ascii_case("TRANSACTION"));
    if words.next_if(|w| w.eq_ignore_ascii_case("AND")).is_some() {
        // AND CHAIN or AND NO CHAIN
        let _ = words.next_if(|w| w.eq_ignore_ascii_case("NO"));
        if words.next_if(|w| w.eq_ignore_ascii_case("CHAIN")).is_none() {
            return false;
        }
    }
    words.next().is_none()
}

/// `COMMIT PREPARED 'name'`, with nothing before or after it.
fn is_commit_prepared(sql: &str) -> bool {
    let name = strip_keyword(sql, "COMMIT")
        .filter(|rest| rest.starts_with(char::is_whitespace))
        .and_then(|rest| strip_keyword(rest.trim_start(), "PREPARED"))
        .and_then(|rest| rest.trim_start().strip_prefix('\''))
        .and_then(|rest| rest.strip_suffix('\''));
    // A quote inside the literal is written twice; a single one ends it.
    name.is_some_and(|name| !name.replace("''", "").contains('\''))
}

/// What follows `keyword` at the start of `sql`, whatever its case.
fn strip_keyword<'a>(sql: &'a str, keyword: &str) -> Option<&'a str> {
    let (head, rest) = sql.split_at_checked(keyword.len())?;
    head.eq_ignore_ascii_case(keyword).then_some(rest)
}

/// True if a client message is a simple `Query` or a `Parse` whose text is a
/// bare COMMIT or COMMIT PREPARED (see [`is_commit_statement`] for what that means).
pub fn is_commit_request(message: &FrontendMessage) -> bool {
    message.statement_sql().is_some_and(is_commit_statement)
}

/// True for the command tags the server sends in answer to a COMMIT or a COMMIT
/// PREPARED statement.
///
/// The tag `COMMIT`: with a transaction open the server committed it. With none
/// open it sends a `WARNING` and the same tag, and committed nothing. A
/// statement that commits by itself outside BEGIN has its own tag
/// (`INSERT 0 1`, ...) and is not matched; use
/// [`Matcher::command_complete`](crate::Matcher::command_complete) for it.
///
/// The tag `COMMIT PREPARED`: the server committed the prepared transaction.
///
/// A COMMIT issued in an aborted transaction is answered with `ROLLBACK` and is
/// not matched, nor is `PREPARE TRANSACTION`, which commits nothing yet.
pub fn is_commit_tag(tag: &str) -> bool {
    tag == "COMMIT" || tag == "COMMIT PREPARED"
}

/// A frame that belongs to the server's reply to a COMMIT or COMMIT PREPARED.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitReply {
    /// The `CommandComplete` with tag `COMMIT` (the server committed, unless no
    /// transaction was open) or `COMMIT PREPARED` (it committed).
    CommandComplete,
    /// The first `ReadyForQuery` after it: the server is ready again.
    ReadyForQuery,
}

/// Follows the backend stream and marks the reply to a COMMIT or COMMIT PREPARED.
///
/// Feed every backend frame, in order, to [`observe`](Self::observe).
#[derive(Debug, Default)]
pub struct CommitWatcher {
    awaiting_ready: bool,
}

impl CommitWatcher {
    /// A watcher at the start of a connection.
    pub fn new() -> Self {
        Self::default()
    }

    /// Classifies the next frame from the server.
    ///
    /// Frames between the `CommandComplete` and the `ReadyForQuery` (for
    /// example the output of a statement that followed the COMMIT in the same
    /// query string) are not part of the reply and return `None`.
    pub fn observe(&mut self, message: &BackendMessage) -> Option<CommitReply> {
        match message.kind() {
            BackendKind::CommandComplete if message.command_tag().is_some_and(is_commit_tag) => {
                self.awaiting_ready = true;
                Some(CommitReply::CommandComplete)
            }
            BackendKind::ReadyForQuery if self.awaiting_ready => {
                self.awaiting_ready = false;
                Some(CommitReply::ReadyForQuery)
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests;
