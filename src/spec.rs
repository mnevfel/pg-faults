//! Rules as text: the spec grammar behind `Rule::from_str` and the
//! `pg-faults` command line.
//!
//! A spec is one action with its target, then options, separated by commas:
//!
//! ```text
//! spec     = head *( "," option )
//! head     = "drop-commit-reply" [ occ ]
//!          | "drop-reply:" target
//!          | "cut-before:" target
//!          | "cut-after:"  target
//!          | "cut-inside:" target ":" bytes
//!          | "delay:" target ":" duration
//!          | "delay-one-way:" target ":" duration
//! target   = selector [ occ ]
//! selector = ... | "sql_contains=" TEXT     see Targets; TEXT escapes \\ \, \@
//! occ      = "@" N          the N-th selected message of a connection
//!          | "@" N "+"      the N-th and every later one
//! bytes    = digits                      from 1, counted from the type byte
//! duration = time | time "-" time        a fixed wait, or a range
//! time     = digits ( "ms" | "s" )
//! option   = "p=" P         apply with probability P (0 to 1)
//!          | "name=" TEXT   a name for the fault events (no comma)
//!          | "conn=" N      only on the N-th connection the proxy accepts
//! ```
//!
//! N counts from 1. Every part is case sensitive and no spaces are trimmed;
//! only the comparison `sql_contains=` makes against the SQL ignores ASCII case.
//!
//! # Actions
//!
//! | Action | Does | Rule |
//! | --- | --- | --- |
//! | `drop-commit-reply` | the server committed, the client never hears it, the connection is cut | [`Rule::drop_commit_reply`] |
//! | `drop-reply:T` | swallows the server message T and the reply after it up to `ReadyForQuery`, then cuts | [`Action::DropReply`] |
//! | `cut-before:T` | closes the connection instead of forwarding T | [`Action::CutBefore`] |
//! | `cut-after:T` | forwards T, then closes the connection | [`Action::CutAfter`] |
//! | `cut-inside:T:N` | forwards the first N bytes of T, never all of it, then closes the connection | [`Action::CutInside`] |
//! | `delay:T:D` | holds T back for D before forwarding it (and the other direction with it) | [`Action::Delay`] |
//! | `delay-one-way:T:D` | holds T back for D, and what follows it in the same direction; the other direction goes on | [`Action::DelayOneWay`] |
//!
//! # Targets
//!
//! | Target | Selects |
//! | --- | --- |
//! | `frontend`, `backend` | every regular message from the client, or from the server |
//! | `commit_complete` | the server's `CommandComplete` with tag `COMMIT` or `COMMIT PREPARED`: an explicit commit, not an autocommit statement (use `command_complete=INSERT 0 1`) |
//! | `commit_request` | a client `Query` or `Parse` that is a bare COMMIT or COMMIT PREPARED |
//! | `command_complete=TAG` | a `CommandComplete` with exactly this tag, for example `command_complete=INSERT 0 1` |
//! | `sql_contains=TEXT` | a client message that runs SQL containing TEXT, ASCII case aside: a `Query`, or the `Execute` of a prepared statement, for example `sql_contains=INSERT INTO orders` (see below) |
//! | a message kind | `query`, `parse`, `bind`, `execute`, `sync`, `terminate` from the client; `command_complete`, `ready_for_query`, `error_response`, `data_row` and the other protocol names in snake case from the server |
//!
//! # SQL text
//!
//! `sql_contains=TEXT` is [`Matcher::sql_contains`]: a plain substring test
//! that ignores ASCII case and nothing else (no whitespace normalisation, no
//! SQL parsing, so string literals and comments match too). It selects the
//! message that runs the statement, a `Query` or the first `Execute` of a
//! portal, not the `Parse`; the matcher's documentation lists what is counted
//! and what is not followed. TEXT runs to the first `@` that is not escaped,
//! or to the end of the target. It may hold spaces, `=`, `:` and `-` as they
//! are. Three characters need a backslash because they end a part of the spec:
//! `\,` for a comma (it separates options), `\@` for an at sign (it starts the
//! occurrence) and `\\` for a backslash. Any other backslash is an error.
//! TEXT cannot be empty. Escapes are read only in a head that holds
//! `sql_contains=`; everywhere else a backslash is an ordinary character.
//!
//! A kind that exists in both directions (`copy_data`, `copy_done`) needs a
//! prefix: `frontend.copy_data`, `backend.copy_done`. Dashes read as
//! underscores, except inside the text of `sql_contains=` and `command_complete=`.
//! `any` is not a target because a count needs one direction.
//!
//! # Examples
//!
//! ```
//! use pg_faults::Rule;
//!
//! // The server commits, the client hears nothing, once, on the first connection.
//! let lost: Rule = "drop-commit-reply,conn=1,name=lost reply".parse().unwrap();
//!
//! // The second COMMIT reply of a connection arrives, then the line goes dead.
//! let cut: Rule = "cut-after:commit_complete@2".parse().unwrap();
//!
//! // The COMMIT breaks off after 8 of its bytes, so it never runs.
//! let torn: Rule = "cut-inside:commit_request:8".parse().unwrap();
//!
//! // One Query in three waits 50 to 200 ms.
//! let slow: Rule = "delay:query:50ms-200ms,p=0.33".parse().unwrap();
//!
//! // The second INSERT into orders never runs. The comma
//! // inside the SQL text is escaped.
//! let sql: Rule = r"cut-before:sql_contains=insert into orders (id\, total)@2"
//!     .parse()
//!     .unwrap();
//!
//! assert_eq!(lost.name(), Some("lost reply"));
//! assert!("cut-after:comit".parse::<Rule>().is_err());
//! # let _ = (cut, torn, slow, sql);
//! ```

use std::fmt;
use std::str::FromStr;
use std::time::Duration;

use crate::message::{BackendKind, FrontendKind};
use crate::proxy::Direction;
use crate::rule::{Action, Matcher, Rule, RuleError};

/// The start of a target that matches SQL text.
const SQL_CONTAINS: &str = "sql_contains=";

pub(crate) const FRONTEND_KINDS: &[(&str, FrontendKind)] = &[
    ("bind", FrontendKind::Bind),
    ("close", FrontendKind::Close),
    ("copy_data", FrontendKind::CopyData),
    ("copy_done", FrontendKind::CopyDone),
    ("copy_fail", FrontendKind::CopyFail),
    ("describe", FrontendKind::Describe),
    ("execute", FrontendKind::Execute),
    ("flush", FrontendKind::Flush),
    ("function_call", FrontendKind::FunctionCall),
    ("parse", FrontendKind::Parse),
    ("auth_response", FrontendKind::AuthResponse),
    ("query", FrontendKind::Query),
    ("sync", FrontendKind::Sync),
    ("terminate", FrontendKind::Terminate),
];

pub(crate) const BACKEND_KINDS: &[(&str, BackendKind)] = &[
    ("authentication", BackendKind::Authentication),
    ("backend_key_data", BackendKind::BackendKeyData),
    ("bind_complete", BackendKind::BindComplete),
    ("close_complete", BackendKind::CloseComplete),
    ("command_complete", BackendKind::CommandComplete),
    ("copy_data", BackendKind::CopyData),
    ("copy_done", BackendKind::CopyDone),
    ("copy_in_response", BackendKind::CopyInResponse),
    ("copy_out_response", BackendKind::CopyOutResponse),
    ("copy_both_response", BackendKind::CopyBothResponse),
    ("data_row", BackendKind::DataRow),
    ("empty_query_response", BackendKind::EmptyQueryResponse),
    ("error_response", BackendKind::ErrorResponse),
    ("function_call_response", BackendKind::FunctionCallResponse),
    (
        "negotiate_protocol_version",
        BackendKind::NegotiateProtocolVersion,
    ),
    ("no_data", BackendKind::NoData),
    ("notice_response", BackendKind::NoticeResponse),
    ("notification_response", BackendKind::NotificationResponse),
    ("parameter_description", BackendKind::ParameterDescription),
    ("parameter_status", BackendKind::ParameterStatus),
    ("parse_complete", BackendKind::ParseComplete),
    ("portal_suspended", BackendKind::PortalSuspended),
    ("ready_for_query", BackendKind::ReadyForQuery),
    ("row_description", BackendKind::RowDescription),
];

/// Why a rule spec could not be read. See the [module](self) for the grammar.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SpecError {
    /// The spec is the empty string.
    Empty,
    /// The text before the first `:` or `@` is not an action.
    UnknownAction(String),
    /// A part the action needs is missing.
    Missing {
        /// The action.
        action: &'static str,
        /// What it needs.
        what: &'static str,
    },
    /// Text after an action that takes none.
    Unexpected {
        /// The action.
        action: &'static str,
        /// The text that was found.
        text: String,
    },
    /// The target is not a selector or a message kind.
    UnknownTarget(String),
    /// The message kind exists in both directions and was written without one.
    AmbiguousTarget(String),
    /// `any` was used as a target.
    AnyNeedsDirection,
    /// The text after `@` is not `N` or `N+` with N from 1.
    BadOccurrence(String),
    /// A backslash in `sql_contains=` text that is not followed by `\`, `,`
    /// or `@`, or that ends the text. Holds the whole target.
    BadEscape(String),
    /// The duration is not `<digits>ms`, `<digits>s` or an ordered range of them.
    BadDuration(String),
    /// The byte count of `cut-inside` is not a whole number, or does not fit.
    /// (0 is [`RuleError::CutInsideNeedsBytes`].)
    BadBytes(String),
    /// Two commas in a row, or a comma at the end.
    EmptyOption,
    /// An option other than `p`, `name` and `conn`.
    UnknownOption(String),
    /// An option given more than once.
    DuplicateOption(&'static str),
    /// An option with a value that does not fit it.
    BadValue {
        /// The option.
        option: &'static str,
        /// The value that was given.
        value: String,
    },
    /// The action cannot work with the target.
    Rule(RuleError),
}

impl fmt::Display for SpecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("the rule spec is empty"),
            Self::UnknownAction(a) => write!(
                f,
                "unknown action `{a}`; use drop-commit-reply, drop-reply, cut-before, \
                 cut-after, cut-inside, delay or delay-one-way"
            ),
            Self::Missing { action, what } => write!(f, "`{action}` needs {what}"),
            Self::Unexpected { action, text } => {
                write!(f, "`{action}` takes no target, found `{text}`")
            }
            Self::UnknownTarget(t) => write!(
                f,
                "unknown target `{t}`; use frontend, backend, commit_complete, commit_request, \
                 command_complete=<tag>, sql_contains=<text> or a message kind such as query or \
                 ready_for_query"
            ),
            Self::AmbiguousTarget(t) => write!(
                f,
                "`{t}` exists in both directions; write frontend.{t} or backend.{t}"
            ),
            Self::AnyNeedsDirection => {
                f.write_str("`any` has no direction; use frontend or backend")
            }
            Self::BadOccurrence(t) => {
                write!(f, "bad occurrence `@{t}`; use @N or @N+ with N from 1")
            }
            Self::BadEscape(t) => write!(
                f,
                "bad backslash in `{t}`; in sql_contains text write \\\\ for a backslash, \\, for a \
                 comma and \\@ for an at sign"
            ),
            Self::BadDuration(t) => write!(
                f,
                "bad duration `{t}`; use 50ms, 2s or an ordered range such as 50ms-200ms"
            ),
            Self::BadBytes(t) => write!(
                f,
                "bad byte count `{t}`; use a whole number from 1, such as 5"
            ),
            Self::EmptyOption => {
                f.write_str("empty option; separate options with single commas, none at the end")
            }
            Self::UnknownOption(o) => write!(
                f,
                "unknown option `{o}`; use p=<0 to 1>, name=<text> or conn=<n>"
            ),
            Self::DuplicateOption(o) => write!(f, "option `{o}` was given twice"),
            Self::BadValue { option, value } => {
                let wants = match *option {
                    "p" => "a number from 0 to 1",
                    "conn" => "a whole number from 1",
                    _ => "some text",
                };
                write!(f, "bad value `{value}` for `{option}`; it needs {wants}")
            }
            Self::Rule(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for SpecError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Rule(e) => Some(e),
            _ => None,
        }
    }
}

impl From<RuleError> for SpecError {
    fn from(e: RuleError) -> Self {
        Self::Rule(e)
    }
}

/// Reads a spec; see the [module documentation](crate::spec) for the grammar.
impl FromStr for Rule {
    type Err = SpecError;

    fn from_str(spec: &str) -> Result<Self, SpecError> {
        if spec.is_empty() {
            return Err(SpecError::Empty);
        }
        let (head, options) = split_head(spec);
        let mut rule = parse_head(head)?;

        let (mut p, mut name, mut conn) = (None, None, None);
        for option in options.into_iter().flat_map(|options| options.split(',')) {
            if option.is_empty() {
                return Err(SpecError::EmptyOption);
            }
            let (key, value) = option
                .split_once('=')
                .ok_or_else(|| SpecError::UnknownOption(option.to_owned()))?;
            match key {
                "p" => set_once(&mut p, "p", probability(value)?)?,
                "name" if value.is_empty() => {
                    return Err(bad_value("name", value));
                }
                "name" => set_once(&mut name, "name", value)?,
                "conn" => set_once(&mut conn, "conn", connection(value)?)?,
                _ => return Err(SpecError::UnknownOption(key.to_owned())),
            }
        }
        if let Some(p) = p {
            rule = rule.with_probability(p);
        }
        if let Some(name) = name {
            rule = rule.named(name);
        }
        if let Some(n) = conn {
            rule = rule.on_connection(n);
        }
        Ok(rule)
    }
}

/// Splits the head from the options at the first comma. In a head that holds
/// `sql_contains=` a comma after a backslash belongs to the SQL text, so the
/// split skips escaped characters there; any other head splits at the first
/// comma, backslash or not.
fn split_head(spec: &str) -> (&str, Option<&str>) {
    let plain = spec.find(',').unwrap_or(spec.len());
    if spec[..plain].contains(SQL_CONTAINS) {
        let mut escaped = false;
        for (i, c) in spec.char_indices() {
            match c {
                _ if escaped => escaped = false,
                '\\' => escaped = true,
                ',' => return (&spec[..i], Some(&spec[i + 1..])),
                _ => {}
            }
        }
        return (spec, None);
    }
    match spec.split_once(',') {
        Some((head, rest)) => (head, Some(rest)),
        None => (spec, None),
    }
}

fn set_once<T>(slot: &mut Option<T>, option: &'static str, value: T) -> Result<(), SpecError> {
    if slot.replace(value).is_some() {
        return Err(SpecError::DuplicateOption(option));
    }
    Ok(())
}

fn bad_value(option: &'static str, value: &str) -> SpecError {
    SpecError::BadValue {
        option,
        value: value.to_owned(),
    }
}

fn probability(value: &str) -> Result<f64, SpecError> {
    match value.parse::<f64>() {
        // NaN fails the range test as well.
        Ok(p) if (0.0..=1.0).contains(&p) => Ok(p),
        _ => Err(bad_value("p", value)),
    }
}

fn connection(value: &str) -> Result<u64, SpecError> {
    match number(value) {
        Some(n) if n >= 1 => Ok(n),
        _ => Err(bad_value("conn", value)),
    }
}

/// Digits only: no sign, no space, no exponent.
fn number(text: &str) -> Option<u64> {
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

fn parse_head(head: &str) -> Result<Rule, SpecError> {
    let end = head.find([':', '@']).unwrap_or(head.len());
    let (action, rest) = head.split_at(end);
    match action {
        "drop-commit-reply" => {
            let matcher = match rest {
                "" => Matcher::commit_complete(),
                _ if rest.starts_with('@') => occurrence(Matcher::commit_complete(), &rest[1..])?,
                _ => {
                    return Err(SpecError::Unexpected {
                        action: "drop-commit-reply",
                        text: rest.to_owned(),
                    });
                }
            };
            Ok(Rule::new(matcher, Action::DropReply)?)
        }
        "drop-reply" => simple("drop-reply", rest, Action::DropReply),
        "cut-before" => simple("cut-before", rest, Action::CutBefore),
        "cut-after" => simple("cut-after", rest, Action::CutAfter),
        "cut-inside" => {
            let tail = rest.strip_prefix(':').ok_or(NEEDS_TARGET_INSIDE)?;
            let (target, count) = tail.rsplit_once(':').ok_or(NEEDS_BYTES)?;
            let matcher = target_matcher(target)?;
            let bytes = number(count)
                .and_then(|n| usize::try_from(n).ok())
                .ok_or_else(|| SpecError::BadBytes(count.to_owned()))?;
            Ok(Rule::new(matcher, Action::CutInside { bytes })?)
        }
        "delay" => {
            let (matcher, min, max) = delayed("delay", rest)?;
            Ok(Rule::new(matcher, Action::Delay { min, max })?)
        }
        "delay-one-way" => {
            let (matcher, min, max) = delayed("delay-one-way", rest)?;
            Ok(Rule::new(matcher, Action::DelayOneWay { min, max })?)
        }
        other => Err(SpecError::UnknownAction(other.to_owned())),
    }
}

const NEEDS_TARGET_INSIDE: SpecError = SpecError::Missing {
    action: "cut-inside",
    what: "a target after `:`",
};

const NEEDS_BYTES: SpecError = SpecError::Missing {
    action: "cut-inside",
    what: "a byte count after the target, as `:5`",
};

/// The target and the wait of a delay.
fn delayed(action: &'static str, rest: &str) -> Result<(Matcher, Duration, Duration), SpecError> {
    let missing = |what| SpecError::Missing { action, what };
    let tail = rest
        .strip_prefix(':')
        .ok_or(missing("a target after `:`"))?;
    let (target, duration) = tail.rsplit_once(':').ok_or(missing(
        "a duration after the target, as `:50ms` or `:50ms-200ms`",
    ))?;
    let matcher = target_matcher(target)?;
    let (min, max) = parse_duration(duration)?;
    Ok((matcher, min, max))
}

fn simple(action: &'static str, rest: &str, what: Action) -> Result<Rule, SpecError> {
    let target = rest.strip_prefix(':').ok_or(SpecError::Missing {
        action,
        what: "a target after `:`",
    })?;
    Ok(Rule::new(target_matcher(target)?, what)?)
}

/// `selector` with an optional `@N` or `@N+`.
fn target_matcher(target: &str) -> Result<Matcher, SpecError> {
    if let Some(raw) = target.strip_prefix(SQL_CONTAINS) {
        return sql_target(target, raw);
    }
    let (selector_text, occ) = match target.rsplit_once('@') {
        Some((s, occ)) => (s, Some(occ)),
        None => (target, None),
    };
    let matcher = selector(selector_text)?;
    match occ {
        Some(occ) => occurrence(matcher, occ),
        None => Ok(matcher),
    }
}

/// `sql_contains=` text with its escapes, and an optional `@N` or `@N+` that
/// follows the first unescaped `@`. `target` is the whole target, for errors.
fn sql_target(target: &str, raw: &str) -> Result<Matcher, SpecError> {
    let mut text = String::new();
    let mut occ = None;
    let mut chars = raw.char_indices();
    while let Some((i, c)) = chars.next() {
        match c {
            '\\' => match chars.next() {
                Some((_, escaped @ ('\\' | ',' | '@'))) => text.push(escaped),
                _ => return Err(SpecError::BadEscape(target.to_owned())),
            },
            '@' => {
                occ = Some(&raw[i + 1..]);
                break;
            }
            c => text.push(c),
        }
    }
    if text.is_empty() {
        return Err(SpecError::UnknownTarget(target.to_owned()));
    }
    let matcher = Matcher::sql_contains(text);
    match occ {
        Some(occ) => occurrence(matcher, occ),
        None => Ok(matcher),
    }
}

fn occurrence(matcher: Matcher, text: &str) -> Result<Matcher, SpecError> {
    let bad = || SpecError::BadOccurrence(text.to_owned());
    let (digits, from) = match text.strip_suffix('+') {
        Some(digits) => (digits, true),
        None => (text, false),
    };
    let n = number(digits).filter(|n| *n >= 1).ok_or_else(bad)?;
    Ok(if from {
        matcher.from(n)
    } else {
        matcher.nth(n)
    })
}

fn selector(text: &str) -> Result<Matcher, SpecError> {
    if let Some(tag) = text.strip_prefix("command_complete=") {
        if tag.is_empty() {
            return Err(SpecError::UnknownTarget(text.to_owned()));
        }
        return Ok(Matcher::command_complete(tag));
    }
    let name = text.replace('-', "_");
    match name.as_str() {
        "frontend" => return Ok(Matcher::any(Direction::Frontend)),
        "backend" => return Ok(Matcher::any(Direction::Backend)),
        "any" => return Err(SpecError::AnyNeedsDirection),
        "commit_complete" => return Ok(Matcher::commit_complete()),
        "commit_request" => return Ok(Matcher::commit_request()),
        _ => {}
    }
    let (frontend_only, backend_only, bare) = match name.split_once('.') {
        Some(("frontend", bare)) => (true, false, bare),
        Some(("backend", bare)) => (false, true, bare),
        _ => (false, false, name.as_str()),
    };
    let frontend = (!backend_only)
        .then(|| FRONTEND_KINDS.iter().find(|(n, _)| *n == bare))
        .flatten();
    let backend = (!frontend_only)
        .then(|| BACKEND_KINDS.iter().find(|(n, _)| *n == bare))
        .flatten();
    match (frontend, backend) {
        (Some((_, kind)), None) => Ok(Matcher::frontend(*kind)),
        (None, Some((_, kind))) => Ok(Matcher::backend(*kind)),
        (Some(_), Some(_)) => Err(SpecError::AmbiguousTarget(text.to_owned())),
        (None, None) => Err(SpecError::UnknownTarget(text.to_owned())),
    }
}

fn parse_duration(text: &str) -> Result<(Duration, Duration), SpecError> {
    let bad = || SpecError::BadDuration(text.to_owned());
    let (min, max) = match text.split_once('-') {
        Some((a, b)) => (time(a).ok_or_else(bad)?, time(b).ok_or_else(bad)?),
        None => {
            let t = time(text).ok_or_else(bad)?;
            (t, t)
        }
    };
    if min > max {
        return Err(bad());
    }
    Ok((min, max))
}

fn time(text: &str) -> Option<Duration> {
    if let Some(digits) = text.strip_suffix("ms") {
        return number(digits).map(Duration::from_millis);
    }
    let digits = text.strip_suffix('s')?;
    number(digits).map(Duration::from_secs)
}

#[cfg(test)]
mod tests;
