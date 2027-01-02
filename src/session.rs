//! The rules applied to one connection, without any socket: feed it each
//! message in the order it is seen and it says what to do.

use std::sync::Arc;
use std::time::Duration;

use crate::event::{FaultEvent, FaultKind};
use crate::frame::{BackendMessage, FrontendMessage};
use crate::message::BackendKind;
use crate::proxy::Direction;
use crate::rng::Rng;
use crate::rule::{Action, Matcher, MessageKind, Rule};
use crate::statements::Statements;

/// What to do with one message.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Step {
    /// Send the message on to the other side.
    pub forward: bool,
    /// Send only this many bytes of the message, fewer than it has.
    pub part: Option<usize>,
    /// The message was swallowed by a reply drop.
    pub swallowed: bool,
    /// Wait this long before sending it.
    pub delay: Option<Duration>,
    /// The delay holds only the direction of this message.
    pub one_way: bool,
    /// Close the connection once the message has been dealt with.
    pub cut: bool,
    /// The fault to report, if a rule fired.
    pub fault: Option<FaultEvent>,
}

pub(crate) struct Session {
    rules: Arc<Vec<Rule>>,
    counts: Vec<u64>,
    rng: Rng,
    swallowing: bool,
    connection: u64,
    /// Present when a rule of this connection looks at SQL text.
    statements: Option<Statements>,
}

impl Session {
    pub(crate) fn new(rules: Arc<Vec<Rule>>, rng: Rng, connection: u64) -> Self {
        let counts = vec![0; rules.len()];
        let statements = Statements::new(&rules, connection);
        Self {
            rules,
            counts,
            rng,
            swallowing: false,
            connection,
            statements,
        }
    }

    #[cfg(test)]
    pub(crate) fn follows_statements(&self) -> bool {
        self.statements.is_some()
    }

    #[cfg(test)]
    pub(crate) fn pending_replies(&self) -> usize {
        self.statements.as_ref().map_or(0, Statements::pending)
    }

    pub(crate) fn frontend(&mut self, message: &FrontendMessage) -> Step {
        let kind = MessageKind::Frontend(message.kind());
        let hits = self.statements.as_mut().and_then(|s| s.frontend(message));
        let len = message.raw().len();
        self.decide(Direction::Frontend, kind, len, |index, m| {
            if m.sql_text().is_some() {
                hits.as_ref().is_some_and(|hits| hits.contains(&index))
            } else {
                m.selects_frontend(message)
            }
        })
    }

    pub(crate) fn backend(&mut self, message: &BackendMessage) -> Step {
        let kind = MessageKind::Backend(message.kind());
        if self.swallowing {
            // The rest of a dropped reply: nothing is counted or matched, the
            // connection is cut when the reply ends.
            return Step {
                swallowed: true,
                cut: message.kind() == BackendKind::ReadyForQuery,
                ..Step::default()
            };
        }
        if let Some(statements) = &mut self.statements {
            statements.backend(message);
        }
        let len = message.raw().len();
        let mut step = self.decide(Direction::Backend, kind, len, |_, m| {
            m.selects_backend(message)
        });
        if step.swallowed {
            self.swallowing = true;
            step.cut = message.kind() == BackendKind::ReadyForQuery;
        }
        step
    }

    /// Counts the message for every rule that selects it and applies the first
    /// rule that fires. `len` is the length of the whole frame.
    fn decide(
        &mut self,
        direction: Direction,
        kind: MessageKind,
        len: usize,
        selects: impl Fn(usize, &Matcher) -> bool,
    ) -> Step {
        let mut step = Step {
            forward: true,
            ..Step::default()
        };
        let mut fired = false;
        for (index, rule) in self.rules.iter().enumerate() {
            if rule.connection().is_some_and(|n| n != self.connection) {
                continue;
            }
            let matcher = rule.matcher();
            if matcher.direction() != direction || !selects(index, matcher) {
                continue;
            }
            self.counts[index] += 1;
            let occurrence = self.counts[index];
            if fired || !matcher.occurrence().admits(occurrence) {
                continue;
            }
            if rule.probability() < 1.0 && !self.rng.chance(rule.probability()) {
                continue;
            }
            fired = true;
            let fault = match rule.action() {
                Action::Delay { min, max } => {
                    let wait = pick(&mut self.rng, min, max);
                    step.delay = Some(wait);
                    FaultKind::Delay(wait)
                }
                Action::DelayOneWay { min, max } => {
                    let wait = pick(&mut self.rng, min, max);
                    step.delay = Some(wait);
                    step.one_way = true;
                    FaultKind::DelayOneWay(wait)
                }
                Action::CutBefore => {
                    step.forward = false;
                    step.cut = true;
                    FaultKind::CutBefore
                }
                Action::CutAfter => {
                    step.cut = true;
                    FaultKind::CutAfter
                }
                Action::CutInside { bytes } => {
                    // Never the whole message; a frame has at least 5 bytes.
                    let sent = bytes.min(len - 1);
                    step.forward = false;
                    step.part = Some(sent);
                    step.cut = true;
                    FaultKind::CutInside { sent }
                }
                Action::DropReply => {
                    step.forward = false;
                    step.swallowed = true;
                    FaultKind::DropReply
                }
            };
            step.fault = Some(FaultEvent {
                connection: self.connection,
                rule: index,
                rule_name: rule.name().map(str::to_owned),
                message: kind,
                occurrence,
                fault,
            });
        }
        step
    }
}

/// A wait from `min..=max`; `min`, with nothing drawn, when `max` is not larger.
fn pick(rng: &mut Rng, min: Duration, max: Duration) -> Duration {
    if min >= max {
        min
    } else {
        Duration::from_nanos(rng.range_inclusive(nanos(min), nanos(max)))
    }
}

fn nanos(d: Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests;
