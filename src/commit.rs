//! Recognising a COMMIT and the reply to it.
//!
//! There are two ways to see a commit, and a rule may need either:
//!
//! * From the client side, [`is_commit_request`] tells that a `Query` or `Parse`
//!   message carries a bare COMMIT statement. It reads SQL text, so it cannot
//!   see a COMMIT inside a multi-statement string, and it cannot know whether
//!   the server will really commit (in a failed transaction COMMIT rolls back).
//! * From the server side, [`CommitWatcher`] reads the backend stream and
//!   reports the `CommandComplete` whose tag is `COMMIT` and the
//!   `ReadyForQuery` that closes that command cycle. It does not matter how the
//!   client asked (simple query, extended protocol, several statements in one
//!   string). The tag answers a COMMIT statement, so it also comes for a COMMIT
//!   sent with no transaction open: the server then commits nothing, sends a
//!   `WARNING` (SQLSTATE 25P01) before the `CommandComplete`, and still tags it
//!   `COMMIT`. It is never sent for a statement that commits by itself outside
//!   BEGIN (autocommit): `INSERT` is answered `INSERT 0 1`, and so on. Only an
//!   explicit COMMIT (or `END`) produces the tag.
//!
//! The server side is the reliable one; the client side is for rules that must
//! act before the COMMIT reaches the server.

use crate::frame::{BackendMessage, FrontendMessage};
use crate::message::{BackendKind, FrontendKind};

/// True if `sql` is exactly one COMMIT statement.
///
/// Accepted, in any case and with surrounding whitespace and semicolons:
/// `COMMIT` or `END`, then optionally `WORK` or `TRANSACTION`, then optionally
/// `AND CHAIN` or `AND NO CHAIN`.
///
/// Not recognised: SQL comments around the statement, several statements in one
/// string, `COMMIT PREPARED`.
pub fn is_commit_statement(sql: &str) -> bool {
    let sql = sql.trim_matches(|c: char| c == ';' || c.is_whitespace());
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

/// True if a client message is a simple `Query` or a `Parse` whose text is a
/// bare COMMIT (see [`is_commit_statement`] for what that means).
pub fn is_commit_request(message: &FrontendMessage) -> bool {
    match message.kind() {
        FrontendKind::Query => message.query_sql().is_some_and(is_commit_statement),
        FrontendKind::Parse => message
            .parse_sql()
            .is_some_and(|(_, sql)| is_commit_statement(sql)),
        _ => false,
    }
}

/// True for the command tag the server sends in answer to a COMMIT statement.
///
/// With a transaction open the server committed it. With none open it sends a
/// `WARNING` and the same tag, and committed nothing. A statement that commits
/// by itself outside BEGIN has its own tag (`INSERT 0 1`, ...) and is not
/// matched; use [`Matcher::command_complete`](crate::Matcher::command_complete)
/// for it.
///
/// `COMMIT PREPARED` has its own tag and is not matched. A COMMIT issued in an
/// aborted transaction is answered with `ROLLBACK` and is not matched either.
pub fn is_commit_tag(tag: &str) -> bool {
    tag == "COMMIT"
}

/// A frame that belongs to the server's reply to a COMMIT.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitReply {
    /// The `CommandComplete` with tag `COMMIT`: the answer to a COMMIT
    /// statement (the server committed, unless no transaction was open).
    CommandComplete,
    /// The first `ReadyForQuery` after it: the server is ready again.
    ReadyForQuery,
}

/// Follows the backend stream and marks the reply to a COMMIT.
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
