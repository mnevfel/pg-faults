//! Rules: which messages a fault applies to, and what the fault is.
//!
//! A [`Rule`] is a [`Matcher`] plus an [`Action`]. The matcher says which
//! message (by kind, by direction, by SQL text, by occurrence); the action
//! says what the proxy does to it. Rules apply to regular messages only: the startup-phase
//! frames (`StartupMessage`, `SSLRequest`, `GSSENCRequest`, `CancelRequest`)
//! have no message kind and are never matched or counted.
//!
//! Counting is per connection. Every rule keeps its own count of the messages
//! it selects, so the 2nd `Query` of a connection is the 2nd `Query` whatever
//! other rules do.

use std::fmt;
use std::time::Duration;

use crate::commit::{is_commit_request, is_commit_tag};
use crate::frame::{BackendMessage, FrontendMessage};
use crate::message::{BackendKind, FrontendKind};
use crate::proxy::Direction;

/// The kind of a message, with the direction it travels in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MessageKind {
    /// A message from the client to the server.
    Frontend(FrontendKind),
    /// A message from the server to the client.
    Backend(BackendKind),
}

impl MessageKind {
    /// The direction messages of this kind travel in.
    pub fn direction(self) -> Direction {
        match self {
            Self::Frontend(_) => Direction::Frontend,
            Self::Backend(_) => Direction::Backend,
        }
    }

    /// The one-byte message tag.
    pub fn tag(self) -> u8 {
        match self {
            Self::Frontend(k) => k.tag(),
            Self::Backend(k) => k.tag(),
        }
    }
}

/// Which of the messages a matcher selects a rule applies to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Occurrence {
    /// Every selected message.
    Every,
    /// Only the n-th selected message of a connection, counted from 1.
    Nth(u64),
    /// The n-th selected message of a connection and every one after it.
    From(u64),
}

impl Occurrence {
    /// Whether the `count`-th selected message (from 1) is one the rule applies to.
    pub(crate) fn admits(self, count: u64) -> bool {
        match self {
            Self::Every => true,
            Self::Nth(n) => count == n,
            Self::From(n) => count >= n,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Filter {
    None,
    /// A `CommandComplete` with exactly this tag.
    CommandTag(String),
    /// A `CommandComplete` with tag `COMMIT` or `COMMIT PREPARED`.
    CommitReply,
    /// A `Query` or `Parse` whose text is a bare COMMIT or COMMIT PREPARED.
    CommitRequest,
    /// A message that runs SQL whose text contains this text, ASCII case
    /// aside: a `Query`, or the first `Execute` of a portal.
    SqlContains(String),
}

/// Whether `haystack` holds `needle`, treating A-Z and a-z as equal. Every
/// other byte must match exactly, so text outside ASCII is compared as it is.
/// Both are UTF-8, which cannot start a character in the middle of another, so
/// a byte match is a match of whole characters.
pub(crate) fn contains_ignore_ascii_case(haystack: &str, needle: &str) -> bool {
    let needle = needle.as_bytes();
    haystack
        .as_bytes()
        .windows(needle.len())
        .any(|window| window.eq_ignore_ascii_case(needle))
}

/// Selects messages: by kind, by direction, by SQL text and by occurrence.
///
/// Build one with a constructor, then narrow it with [`nth`](Self::nth) or
/// [`from`](Self::from):
///
/// ```
/// use pg_faults::Matcher;
/// use pg_faults::message::FrontendKind;
///
/// // The third Query of each connection.
/// let third_query = Matcher::frontend(FrontendKind::Query).nth(3);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Matcher {
    direction: Direction,
    kind: Option<MessageKind>,
    filter: Filter,
    occurrence: Occurrence,
}

impl Matcher {
    fn new(direction: Direction, kind: Option<MessageKind>, filter: Filter) -> Self {
        Self {
            direction,
            kind,
            filter,
            occurrence: Occurrence::Every,
        }
    }

    /// Messages of this kind from the client.
    pub fn frontend(kind: FrontendKind) -> Self {
        Self::new(
            Direction::Frontend,
            Some(MessageKind::Frontend(kind)),
            Filter::None,
        )
    }

    /// Messages of this kind from the server.
    pub fn backend(kind: BackendKind) -> Self {
        Self::new(
            Direction::Backend,
            Some(MessageKind::Backend(kind)),
            Filter::None,
        )
    }

    /// Every regular message in one direction, whatever its kind.
    pub fn any(direction: Direction) -> Self {
        Self::new(direction, None, Filter::None)
    }

    /// A `CommandComplete` from the server with exactly this command tag, for
    /// example `INSERT 0 1`.
    pub fn command_complete(tag: impl Into<String>) -> Self {
        Self::new(
            Direction::Backend,
            Some(MessageKind::Backend(BackendKind::CommandComplete)),
            Filter::CommandTag(tag.into()),
        )
    }

    /// The server's `CommandComplete` with tag `COMMIT` or `COMMIT PREPARED`:
    /// the answer to an explicit COMMIT (or `END`) statement, or to the second
    /// phase of a two-phase commit.
    ///
    /// To select only one of the two, use
    /// [`command_complete`](Self::command_complete) with that tag.
    ///
    /// Only an explicit commit is matched. A statement that
    /// commits by itself outside a transaction block (autocommit) is answered
    /// with its own tag, such as `INSERT 0 1`, and never matches; for that use
    /// [`command_complete`](Self::command_complete) with that tag.
    ///
    /// The server also sends the `COMMIT` tag for a COMMIT with no open
    /// transaction (after a `WARNING`), so a match means that the server
    /// answered a COMMIT, and committed something only if a transaction was
    /// open. A COMMIT in an aborted transaction is answered with `ROLLBACK`
    /// and does not match; neither does `PREPARE TRANSACTION`, which
    /// commits nothing yet.
    pub fn commit_complete() -> Self {
        Self::new(
            Direction::Backend,
            Some(MessageKind::Backend(BackendKind::CommandComplete)),
            Filter::CommitReply,
        )
    }

    /// A `Query` or `Parse` from the client whose text is a bare COMMIT or
    /// COMMIT PREPARED (see [`is_commit_statement`](crate::is_commit_statement)).
    ///
    /// This reads SQL text and fires before the server has seen the COMMIT. In
    /// the extended protocol it selects the `Parse`, not the `Execute`, so a
    /// `COMMIT` that a client prepared once and runs again is not seen.
    pub fn commit_request() -> Self {
        Self::new(Direction::Frontend, None, Filter::CommitRequest)
    }

    /// A message from the client that runs SQL whose text contains `text`, for
    /// example `Matcher::sql_contains("INSERT INTO orders")`: a simple `Query`
    /// with that text, or the `Execute` of a prepared statement with that
    /// text.
    ///
    /// # What is counted
    ///
    /// One run of a statement is one selected message, so
    /// [`nth`](Self::nth) and [`from`](Self::from) count runs, per connection.
    ///
    /// * A `Query` counts once, also when it holds several statements.
    /// * An `Execute` counts when it is the first one of its portal. The text
    ///   is that of the statement the portal was bound to, however long ago it
    ///   was parsed, so a client that caches prepared statements (sqlx does) is
    ///   seen every time it runs one. Further `Execute`s of the same portal
    ///   (rows fetched in chunks) are not counted again.
    /// * `Parse`, `Bind` and `Describe` run nothing and are not selected.
    /// * A message counts when the client sends it, before the server has
    ///   answered: it also counts if the server then rejects it, or skips it
    ///   because of an earlier error in the same pipeline.
    ///
    /// # What is followed
    ///
    /// For each connection the proxy keeps which statement and portal names
    /// hold the text, and the server's replies keep that in step: a `Parse` or
    /// `Bind` the server rejects, `Close`, the replacement of the unnamed
    /// statement and portal, the end of a transaction, and `DEALLOCATE ALL` and
    /// `DISCARD ALL` however they are sent. `DEALLOCATE <name>` is followed
    /// when it is the whole text of a simple `Query`.
    ///
    /// Not followed, so that runs pass unseen:
    ///
    /// * statements made with SQL `PREPARE`, however they are run: the text of
    ///   `EXECUTE name` is only that, and a `Bind` of the name had no `Parse`
    ///   (the `Query` with `PREPARE name AS ...` holds the text and is
    ///   selected, although it runs nothing);
    /// * statements run inside functions or triggers;
    /// * some runs pipelined behind a batch that fails, before the error
    ///   arrives: a message is judged as if everything sent before it
    ///   succeeded, so such a run can also be counted wrongly;
    /// * statements and portals with a name longer than 256 bytes, and more
    ///   than 4096 matching statements, or portals, at a time;
    /// * after more than 262144 messages of one connection are waiting for the
    ///   server's reply, prepared statements on that connection;
    /// * statements prepared before the proxy saw them, which cannot happen
    ///   with a direct client but can behind a connection pooler.
    ///
    /// # The text
    ///
    /// * The comparison ignores ASCII case (`insert into ORDERS` matches) and
    ///   nothing else: whitespace is not normalised, so `INSERT  INTO` with two
    ///   spaces does not match `INSERT INTO`, and letters outside ASCII must
    ///   agree in case. Quoted identifiers are case sensitive in PostgreSQL but
    ///   not here, so a match can be wider than the statement you mean.
    /// * It is plain text. The matcher does not parse SQL: it also matches
    ///   inside a string literal or a comment, and a multi-statement `Query`
    ///   matches if any of its statements contains the text.
    /// * Parameter values are not searched, nor is the name of a statement.
    ///   Text that is not valid UTF-8 is never matched.
    ///
    /// # When the fault happens
    ///
    /// The match is on the client's message, so the rule fires before the
    /// server runs the statement: with [`Action::CutBefore`] it never does.
    /// With [`Action::CutAfter`] on an `Execute` the connection closes before
    /// the client's `Sync` is forwarded, so outside a transaction block the
    /// server does not commit the statement, unless it commits by itself while
    /// it runs (`VACUUM`, a procedure with `COMMIT`); on a `Query` the server receives
    /// the whole statement and, in autocommit, commits it. To lose the reply of
    /// a committed statement use [`Action::DropReply`] on the server's
    /// message, for example with [`Matcher::command_complete`].
    ///
    /// ```
    /// use pg_faults::{Action, Matcher, Rule};
    ///
    /// // The second INSERT into orders of a connection never runs.
    /// let rule = Rule::new(
    ///     Matcher::sql_contains("insert into orders").nth(2),
    ///     Action::CutBefore,
    /// )
    /// .unwrap();
    /// # let _ = rule;
    /// ```
    ///
    /// # Panics
    ///
    /// If `text` is empty, which would select every statement; use
    /// [`Matcher::frontend`] for that.
    pub fn sql_contains(text: impl Into<String>) -> Self {
        let text = text.into();
        assert!(!text.is_empty(), "the SQL text must not be empty");
        Self::new(Direction::Frontend, None, Filter::SqlContains(text))
    }

    /// Only the n-th selected message of a connection, counted from 1.
    ///
    /// # Panics
    ///
    /// If `n` is 0.
    pub fn nth(mut self, n: u64) -> Self {
        assert!(n >= 1, "occurrences are counted from 1");
        self.occurrence = Occurrence::Nth(n);
        self
    }

    /// The n-th selected message of a connection and every one after it.
    ///
    /// # Panics
    ///
    /// If `n` is 0.
    pub fn from(mut self, n: u64) -> Self {
        assert!(n >= 1, "occurrences are counted from 1");
        self.occurrence = Occurrence::From(n);
        self
    }

    /// The direction of the messages selected.
    pub fn direction(&self) -> Direction {
        self.direction
    }

    /// Which of the selected messages a rule applies to.
    pub fn occurrence(&self) -> Occurrence {
        self.occurrence
    }

    /// The text of [`sql_contains`](Self::sql_contains). Which message runs it
    /// depends on the connection's statements and portals, so the session
    /// answers that, not [`selects_frontend`](Self::selects_frontend).
    pub(crate) fn sql_text(&self) -> Option<&str> {
        match &self.filter {
            Filter::SqlContains(text) => Some(text),
            _ => None,
        }
    }

    pub(crate) fn selects_frontend(&self, message: &FrontendMessage) -> bool {
        if self.direction != Direction::Frontend {
            return false;
        }
        if self
            .kind
            .is_some_and(|kind| kind != MessageKind::Frontend(message.kind()))
        {
            return false;
        }
        match &self.filter {
            Filter::None => true,
            Filter::CommitRequest => is_commit_request(message),
            Filter::SqlContains(_) | Filter::CommandTag(_) | Filter::CommitReply => false,
        }
    }

    pub(crate) fn selects_backend(&self, message: &BackendMessage) -> bool {
        if self.direction != Direction::Backend {
            return false;
        }
        if self
            .kind
            .is_some_and(|kind| kind != MessageKind::Backend(message.kind()))
        {
            return false;
        }
        match &self.filter {
            Filter::None => true,
            Filter::CommandTag(tag) => message.command_tag() == Some(tag.as_str()),
            Filter::CommitReply => message.command_tag().is_some_and(is_commit_tag),
            Filter::CommitRequest | Filter::SqlContains(_) => false,
        }
    }
}

/// What the proxy does to a message a rule applies to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Action {
    /// Holds the message back before forwarding it.
    ///
    /// The proxy serves both directions of a connection from one task, so
    /// while it waits nothing moves in either direction: a delay on a client
    /// message also holds up replies that are already waiting at the proxy,
    /// and the other way round. It models a stalled link, not a slow one-way
    /// path; for that use [`DelayOneWay`](Self::DelayOneWay). The wait is `min`
    /// or, when `max` is larger, a value in `min..=max` picked from the seeded
    /// generator. It needs a tokio runtime with the time driver enabled
    /// (`#[tokio::main]` and `#[tokio::test]` have it; a hand-built runtime
    /// needs `enable_time` or `enable_all`).
    Delay {
        /// The shortest wait.
        min: Duration,
        /// The longest wait.
        max: Duration,
    },
    /// Holds the message back before forwarding it, and with it every later
    /// message of the same direction, while the other direction goes on.
    ///
    /// It models a path that is slow one way: with a server message held back,
    /// the client can still send, and the server still receives it, as long as
    /// what is sent fits the socket buffers (see Limits in the README). Messages
    /// of one direction never overtake each other. What the held direction sends
    /// meanwhile is not read, so its rules see those messages only after the
    /// wait, and the wait starts again for each message the rule applies to.
    ///
    /// If the connection ends during the wait, the held message is not
    /// delivered: by a cut on the other direction, because the server closed it,
    /// or because a reply could not be written to a client that has gone. The
    /// wait is chosen as for [`Delay`](Self::Delay) and needs the same tokio
    /// time driver. A [`Delay`](Self::Delay) on the other direction stops this
    /// direction too, so the message can then be late by more than its own wait.
    DelayOneWay {
        /// The shortest wait.
        min: Duration,
        /// The longest wait.
        max: Duration,
    },
    /// Closes the connection to both sides instead of forwarding the message.
    ///
    /// On a client message this is "the message never arrived": a COMMIT cut
    /// this way never reaches the server, which rolls the transaction back.
    CutBefore,
    /// Forwards the message, then closes the connection to both sides.
    CutAfter,
    /// Forwards the first bytes of the message, then closes the connection to
    /// both sides: the link breaks in the middle of a frame.
    ///
    /// The receiver is left with a partial message and then the end of the
    /// stream, which drivers often handle in other code than an end between
    /// two messages. A COMMIT cut this way is never run, so the server rolls
    /// the transaction back; the `CommandComplete` of a COMMIT cut this way
    /// leaves the transaction committed.
    CutInside {
        /// How many bytes to forward, counted from the start of the frame:
        /// the type byte, four bytes of length, then the body. At least 1.
        ///
        /// The message never arrives whole: a number as large as the frame or
        /// larger forwards all of it but the last byte.
        bytes: usize,
    },
    /// For a message from the server: swallows it and every following message
    /// up to and including the next `ReadyForQuery`, then closes the
    /// connection to both sides.
    ///
    /// On the `CommandComplete` of a COMMIT this is the lost-reply case: the
    /// server committed (if a transaction was open), the client sees a dead
    /// connection. Only rules on server messages can use it.
    DropReply,
}

impl Action {
    /// A fixed delay.
    pub fn delay(duration: Duration) -> Self {
        Self::Delay {
            min: duration,
            max: duration,
        }
    }

    /// A delay picked from `min..=max` for each message, from the seeded
    /// generator.
    ///
    /// # Panics
    ///
    /// If `min` is longer than `max`.
    pub fn delay_between(min: Duration, max: Duration) -> Self {
        assert!(min <= max, "the shortest delay is longer than the longest");
        Self::Delay { min, max }
    }

    /// A fixed delay of one direction only, see
    /// [`DelayOneWay`](Self::DelayOneWay).
    pub fn delay_one_way(duration: Duration) -> Self {
        Self::DelayOneWay {
            min: duration,
            max: duration,
        }
    }

    /// A delay of one direction only, picked from `min..=max` for each message,
    /// from the seeded generator.
    ///
    /// # Panics
    ///
    /// If `min` is longer than `max`.
    pub fn delay_one_way_between(min: Duration, max: Duration) -> Self {
        assert!(min <= max, "the shortest delay is longer than the longest");
        Self::DelayOneWay { min, max }
    }
}

/// Why a rule could not be built.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RuleError {
    /// [`Action::DropReply`] needs a matcher on server messages: the reply to
    /// a message is only known once the server sends it.
    DropReplyNeedsServerMessage,
    /// [`Action::CutInside`] needs at least one byte to forward: with none it
    /// would be [`Action::CutBefore`].
    CutInsideNeedsBytes,
}

impl fmt::Display for RuleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DropReplyNeedsServerMessage => {
                f.write_str("DropReply needs a matcher on messages from the server")
            }
            Self::CutInsideNeedsBytes => f.write_str(
                "CutInside needs at least 1 byte to forward; use CutBefore to forward nothing",
            ),
        }
    }
}

impl std::error::Error for RuleError {}

/// A matcher and the action it triggers.
///
/// Rules are checked in the order they were added to the proxy. Every rule
/// counts the messages it selects; the first rule that applies to a message
/// (right occurrence, and the probability check passed) acts, and later rules
/// only count it.
///
/// ```
/// use pg_faults::{Action, Matcher, Rule};
///
/// // The server commits, the client never hears about it.
/// let lost_reply = Rule::drop_commit_reply();
///
/// // The same, for the second COMMIT of a connection only.
/// let second = Rule::new(Matcher::commit_complete().nth(2), Action::DropReply)
///     .unwrap()
///     .named("second commit");
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct Rule {
    name: Option<String>,
    matcher: Matcher,
    action: Action,
    probability: f64,
    connection: Option<u64>,
}

impl Rule {
    /// Combines a matcher and an action.
    ///
    /// Fails if the action cannot work with the matcher (see [`RuleError`]).
    pub fn new(matcher: Matcher, action: Action) -> Result<Self, RuleError> {
        if action == Action::DropReply && matcher.direction() != Direction::Backend {
            return Err(RuleError::DropReplyNeedsServerMessage);
        }
        if action == (Action::CutInside { bytes: 0 }) {
            return Err(RuleError::CutInsideNeedsBytes);
        }
        Ok(Self {
            name: None,
            matcher,
            action,
            probability: 1.0,
            connection: None,
        })
    }

    /// Drops the server's reply to every explicit COMMIT or COMMIT PREPARED,
    /// then cuts the connection. The transaction is committed on the server; the
    /// client sees a dead connection and cannot know it.
    ///
    /// Only an explicit commit is matched, not a statement that commits by
    /// itself (autocommit): for `INSERT` outside a transaction block use
    /// `Matcher::command_complete("INSERT 0 1")`. A COMMIT with no open
    /// transaction is matched too, because the server answers it with the
    /// COMMIT tag although it commits nothing; its `WARNING` is delivered, the
    /// rest of the reply is not.
    pub fn drop_commit_reply() -> Self {
        Self::new(Matcher::commit_complete(), Action::DropReply)
            .expect("DropReply on a server message is valid")
    }

    /// Cuts a connection after the n-th regular message sent in `direction`
    /// (the n-th message is still delivered). Counts messages of every kind.
    ///
    /// # Panics
    ///
    /// If `n` is 0.
    pub fn cut_after(direction: Direction, n: u64) -> Self {
        Self::new(Matcher::any(direction).nth(n), Action::CutAfter)
            .expect("CutAfter fits any matcher")
    }

    /// Names the rule; the name appears in [`FaultEvent`](crate::FaultEvent).
    pub fn named(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// The rule applies to a selected message only with this probability, drawn
    /// from the seeded generator. The draw is made once per selected message
    /// whose occurrence the matcher admits, so a seed and a conversation give
    /// the same faults every time.
    ///
    /// # Panics
    ///
    /// If `p` is not in `0.0..=1.0` (NaN included).
    pub fn with_probability(mut self, p: f64) -> Self {
        assert!(
            (0.0..=1.0).contains(&p),
            "a probability is between 0 and 1, got {p}"
        );
        self.probability = p;
        self
    }

    /// Limits the rule to the n-th connection the proxy accepted, counted from
    /// 1 (the number that [`FaultEvent::connection`](crate::FaultEvent) carries).
    ///
    /// On every other connection the rule is out of play: it counts nothing and
    /// draws nothing from the seeded generator. This is what lets a retry
    /// through: the first connection loses its COMMIT reply, the connection the
    /// client opens next is left alone.
    ///
    /// # Panics
    ///
    /// If `n` is 0.
    pub fn on_connection(mut self, n: u64) -> Self {
        assert!(n >= 1, "connections are counted from 1");
        self.connection = Some(n);
        self
    }

    /// The name given with [`named`](Self::named).
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// The matcher.
    pub fn matcher(&self) -> &Matcher {
        &self.matcher
    }

    /// The action.
    pub fn action(&self) -> Action {
        self.action
    }

    /// The probability set with [`with_probability`](Self::with_probability),
    /// 1.0 by default.
    pub fn probability(&self) -> f64 {
        self.probability
    }

    /// The connection set with [`on_connection`](Self::on_connection); `None`
    /// when the rule applies to every connection.
    pub fn connection(&self) -> Option<u64> {
        self.connection
    }
}
