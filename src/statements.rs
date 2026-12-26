//! What one connection has prepared and bound, kept only as far as the SQL
//! rules need it: which rules' text each statement and portal holds.
//!
//! The server answers every `Parse`, `Bind` and `Close` in order, and after an
//! error in the extended protocol it skips the client's messages up to the
//! next `Sync`. So the state the server has confirmed is kept apart from a
//! queue of what still waits for an answer. A new client message is judged by
//! the two together (the server processes it only if everything before it in
//! its batch succeeded), and an error drops from the queue what the server
//! skips.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use crate::frame::{BackendMessage, FrontendMessage};
use crate::message::{BackendKind, FrontendKind, TransactionStatus};
use crate::rule::{Rule, contains_ignore_ascii_case};

/// Most statements, and most portals, remembered at a time. Only those whose
/// SQL holds the text of a rule take a place.
pub(crate) const MAX_NAMES: usize = 4096;
/// Longest statement or portal name that is remembered, in bytes.
pub(crate) const MAX_NAME_LEN: usize = 256;
/// Most messages that can wait for the server's answer. A connection that has
/// more is no longer followed.
pub(crate) const MAX_PENDING: usize = 262_144;

/// The rules, by index, whose text the SQL of a statement holds.
pub(crate) type Hits = Arc<[usize]>;

/// A statement or portal name, empty for the unnamed one.
type Name = Box<[u8]>;

/// Statements and portals that hold the text of at least one rule. A name that
/// is not here matches nothing, whether the server knows it or not.
#[derive(Clone, Default)]
struct State {
    statements: HashMap<Name, Hits>,
    portals: HashMap<Name, Hits>,
}

/// One thing a client message does to the state. A name that is `None` is too
/// long to be remembered; the operation is still queued, for its answer.
enum Op {
    Parse {
        name: Option<Name>,
        hits: Option<Hits>,
    },
    Bind {
        portal: Option<Name>,
        statement: Option<Name>,
    },
    CloseStatement(Option<Name>),
    ClosePortal(Option<Name>),
    /// Ends a batch; answered with `ReadyForQuery`.
    Sync,
    /// A `Query`, a batch of its own.
    Query {
        /// The statement a `DEALLOCATE <name>` names.
        deallocates: Option<Name>,
    },
    /// A `FunctionCall`, a batch of its own that leaves the names alone.
    FunctionCall,
    /// The first `Execute` of a portal. The server's answer is not waited for.
    Run(Name),
    /// `CopyDone` or `CopyFail`. Not answered.
    CopyEnd,
}

impl State {
    fn apply(&mut self, op: &Op) {
        match op {
            Op::Parse {
                name: Some(name),
                hits,
            } => match hits {
                Some(hits) => store(&mut self.statements, name, hits.clone()),
                None => {
                    self.statements.remove(name);
                }
            },
            Op::Bind {
                portal: Some(portal),
                statement,
            } => {
                let hits = statement.as_ref().and_then(|s| self.statements.get(s));
                match hits.cloned() {
                    Some(hits) => store(&mut self.portals, portal, hits),
                    None => {
                        self.portals.remove(portal);
                    }
                }
            }
            // Portals bound from it stay usable: the protocol documentation
            // says they are closed, PostgreSQL keeps them.
            Op::CloseStatement(Some(name)) => {
                self.statements.remove(name);
            }
            Op::ClosePortal(Some(name)) | Op::Run(name) => {
                self.portals.remove(name);
            }
            Op::Query { .. } => {
                // A simple Query destroys the unnamed statement and portal.
                self.statements.remove(b"".as_slice());
                self.portals.remove(b"".as_slice());
            }
            Op::Parse { name: None, .. }
            | Op::Bind { portal: None, .. }
            | Op::CloseStatement(None)
            | Op::ClosePortal(None)
            | Op::Sync
            | Op::FunctionCall
            | Op::CopyEnd => {}
        }
    }
}

fn store<V>(map: &mut HashMap<Name, V>, name: &Name, value: V) {
    if map.len() < MAX_NAMES || map.contains_key(name) {
        map.insert(name.clone(), value);
    }
}

pub(crate) struct Statements {
    /// The index and text of every `sql_contains` rule of this connection.
    needles: Vec<(usize, String)>,
    /// What the server has confirmed.
    confirmed: State,
    /// `confirmed` with `pending` applied.
    current: State,
    pending: VecDeque<Op>,
    /// The server reported an error and skips everything up to a `Sync` the
    /// client has not sent yet.
    skipping: bool,
    /// The server is reading `COPY` data and ignores `Sync`.
    copying_in: bool,
    /// Between an authentication request and the `ReadyForQuery` that ends the
    /// startup, which answers no client message.
    starting: bool,
    /// The backlog passed [`MAX_PENDING`].
    lost: bool,
}

impl Statements {
    /// `None` when no rule of this connection looks at SQL text: then nothing
    /// is followed.
    pub(crate) fn new(rules: &[Rule], connection: u64) -> Option<Self> {
        let needles: Vec<_> = rules
            .iter()
            .enumerate()
            .filter(|(_, rule)| rule.connection().is_none_or(|n| n == connection))
            .filter_map(|(i, rule)| Some((i, rule.matcher().sql_text()?.to_owned())))
            .collect();
        (!needles.is_empty()).then(|| Self {
            needles,
            confirmed: State::default(),
            current: State::default(),
            pending: VecDeque::new(),
            skipping: false,
            copying_in: false,
            starting: false,
            lost: false,
        })
    }

    #[cfg(test)]
    pub(crate) fn pending(&self) -> usize {
        self.pending.len()
    }

    fn hits(&self, sql: &str) -> Option<Hits> {
        let hits: Vec<usize> = self
            .needles
            .iter()
            .filter(|(_, needle)| contains_ignore_ascii_case(sql, needle))
            .map(|(index, _)| *index)
            .collect();
        (!hits.is_empty()).then(|| hits.into())
    }

    /// Follows a client message and returns the rules whose text the SQL it
    /// runs holds: the text of a `Query`, or the statement behind the first
    /// `Execute` of a portal.
    pub(crate) fn frontend(&mut self, message: &FrontendMessage) -> Option<Hits> {
        let body = message.body();
        match message.kind() {
            FrontendKind::Query => {
                let sql = message.query_sql();
                let hits = sql.and_then(|sql| self.hits(sql));
                let deallocates = sql.and_then(deallocated_name);
                self.queue(Op::Query { deallocates });
                return hits;
            }
            FrontendKind::Parse => {
                let (name, rest) = cstr(body);
                // Without its terminating NUL the text is not a statement.
                let sql = rest.contains(&0).then(|| cstr(rest).0);
                let hits = sql
                    .and_then(|sql| std::str::from_utf8(sql).ok())
                    .and_then(|sql| self.hits(sql));
                self.queue(Op::Parse {
                    name: kept(name),
                    hits,
                });
            }
            FrontendKind::Bind => {
                let (portal, rest) = cstr(body);
                let (statement, _) = cstr(rest);
                self.queue(Op::Bind {
                    portal: kept(portal),
                    statement: kept(statement),
                });
            }
            FrontendKind::Execute => {
                if self.skipping {
                    return None;
                }
                let (portal, _) = cstr(body);
                let hits = self.current.portals.get(portal).cloned()?;
                self.queue(Op::Run(portal.into()));
                return Some(hits);
            }
            FrontendKind::Close => {
                if let Some((&what, rest)) = body.split_first() {
                    let name = kept(cstr(rest).0);
                    match what {
                        b'S' => self.queue(Op::CloseStatement(name)),
                        b'P' => self.queue(Op::ClosePortal(name)),
                        _ => {}
                    }
                }
            }
            FrontendKind::Sync => {
                if !self.copying_in {
                    self.skipping = false;
                    self.queue(Op::Sync);
                }
            }
            FrontendKind::FunctionCall => self.queue(Op::FunctionCall),
            FrontendKind::CopyDone | FrontendKind::CopyFail => {
                self.copying_in = false;
                self.queue(Op::CopyEnd);
            }
            _ => {}
        }
        None
    }

    fn queue(&mut self, op: Op) {
        if self.skipping || self.lost {
            return;
        }
        if self.pending.len() >= MAX_PENDING {
            // The answers can no longer be matched to their messages, so
            // nothing about this connection's statements is known any more.
            self.lost = true;
            self.pending = VecDeque::new();
            self.confirmed = State::default();
            self.current = State::default();
            return;
        }
        self.current.apply(&op);
        self.pending.push_back(op);
    }

    /// Follows a message from the server.
    pub(crate) fn backend(&mut self, message: &BackendMessage) {
        if self.lost {
            return;
        }
        match message.kind() {
            BackendKind::Authentication => self.starting = true,
            BackendKind::ParseComplete => {
                self.answered(|op| matches!(op, Op::Parse { .. }));
            }
            BackendKind::BindComplete => self.answered(|op| matches!(op, Op::Bind { .. })),
            BackendKind::CloseComplete => {
                self.answered(|op| matches!(op, Op::CloseStatement(_) | Op::ClosePortal(_)));
            }
            BackendKind::ReadyForQuery => self.ready(message.transaction_status()),
            BackendKind::CommandComplete => self.completed(message.command_tag()),
            BackendKind::ErrorResponse => self.failed(),
            BackendKind::CopyInResponse => self.copy_in(),
            _ => {}
        }
    }

    /// Moves the oldest queued operation into the confirmed state.
    fn confirm(&mut self) {
        if let Some(op) = self.pending.pop_front() {
            self.confirmed.apply(&op);
        }
    }

    /// Confirms the operations at the front that no answer is waited for.
    fn confirm_unanswered(&mut self) {
        while matches!(self.pending.front(), Some(Op::Run(_) | Op::CopyEnd)) {
            self.confirm();
        }
    }

    fn answered(&mut self, expected: impl Fn(&Op) -> bool) {
        self.confirm_unanswered();
        if self.pending.front().is_some_and(expected) {
            self.confirm();
        }
        self.confirm_unanswered();
    }

    /// Builds `current` again after the confirmed state or the queue changed
    /// in another way than by confirming.
    fn rebuild(&mut self) {
        self.current = self.confirmed.clone();
        for op in &self.pending {
            self.current.apply(op);
        }
    }

    fn ready(&mut self, status: Option<TransactionStatus>) {
        if std::mem::take(&mut self.starting) {
            return;
        }
        let batch_end = self
            .pending
            .iter()
            .position(|op| matches!(op, Op::Sync | Op::Query { .. } | Op::FunctionCall));
        if let Some(end) = batch_end {
            for _ in 0..=end {
                self.confirm();
            }
        }
        self.confirm_unanswered();
        // Portals end with the transaction.
        if status == Some(TransactionStatus::Idle) && !self.confirmed.portals.is_empty() {
            self.confirmed.portals.clear();
            self.rebuild();
        }
    }

    fn completed(&mut self, tag: Option<&str>) {
        self.confirm_unanswered();
        match tag {
            // Open portals stay; they end with their transaction. The unnamed
            // statement stays too: only a simple Query, which removes it by
            // itself, a Parse or a Close ends it.
            Some("DEALLOCATE ALL" | "DISCARD ALL") => {
                let before = self.confirmed.statements.len();
                self.confirmed.statements.retain(|name, _| name.is_empty());
                if self.confirmed.statements.len() != before {
                    self.rebuild();
                }
            }
            Some("DEALLOCATE") => {
                let forgotten = match self.pending.front() {
                    Some(Op::Query {
                        deallocates: Some(name),
                    }) => self.confirmed.statements.remove(name).is_some(),
                    _ => false,
                };
                if forgotten {
                    self.rebuild();
                }
            }
            _ => {}
        }
    }

    /// An `ErrorResponse`: in the extended protocol the server now skips
    /// everything up to the next `Sync`.
    fn failed(&mut self) {
        if self.starting {
            return;
        }
        self.copying_in = false;
        self.confirm_unanswered();
        match self.pending.front() {
            // The error of a Query, a FunctionCall or the Sync itself skips
            // nothing.
            Some(Op::Query { .. } | Op::FunctionCall | Op::Sync) => return,
            // A failed Parse of the unnamed statement has already destroyed
            // the one before it.
            Some(Op::Parse {
                name: Some(name), ..
            }) if name.is_empty() => {
                self.confirmed.statements.remove(b"".as_slice());
            }
            _ => {}
        }
        match self.pending.iter().position(|op| matches!(op, Op::Sync)) {
            Some(sync) => {
                self.pending.drain(..sync);
            }
            None => {
                self.pending.clear();
                self.skipping = true;
            }
        }
        self.rebuild();
    }

    /// The server entered copy mode: it reads and ignores every `Sync` the
    /// client sent, or still sends, before `CopyDone` or `CopyFail`.
    fn copy_in(&mut self) {
        let end = self.pending.iter().position(|op| matches!(op, Op::CopyEnd));
        self.copying_in = end.is_none();
        let mut index = 0;
        self.pending.retain(|op| {
            let ignored = matches!(op, Op::Sync) && end.is_none_or(|end| index < end);
            index += 1;
            !ignored
        });
    }
}

/// The bytes up to the first NUL, and what follows it.
fn cstr(bytes: &[u8]) -> (&[u8], &[u8]) {
    match bytes.iter().position(|b| *b == 0) {
        Some(end) => (&bytes[..end], &bytes[end + 1..]),
        None => (bytes, &[]),
    }
}

fn kept(name: &[u8]) -> Option<Name> {
    (name.len() <= MAX_NAME_LEN).then(|| name.into())
}

/// The statement named by a text that is one `DEALLOCATE [PREPARE] <name>`,
/// as the server reads the name: unquoted names in lower case.
fn deallocated_name(sql: &str) -> Option<Name> {
    let text = sql.trim();
    let text = text.strip_suffix(';').unwrap_or(text).trim_end();
    let (word, rest) = text.split_once(char::is_whitespace)?;
    if !word.eq_ignore_ascii_case("deallocate") {
        return None;
    }
    let mut name = rest.trim_start();
    match name.split_once(char::is_whitespace) {
        Some((word, after)) if word.eq_ignore_ascii_case("prepare") => name = after.trim_start(),
        _ => {}
    }
    if let Some(quoted) = name.strip_prefix('"') {
        let inner = quoted.strip_suffix('"')?;
        return kept(inner.replace("\"\"", "\"").as_bytes());
    }
    let plain = !name.is_empty()
        && name
            .chars()
            .all(|c| !c.is_ascii() || c.is_ascii_alphanumeric() || c == '_' || c == '$');
    plain
        .then(|| name.to_ascii_lowercase())
        .and_then(|name| kept(name.as_bytes()))
}
