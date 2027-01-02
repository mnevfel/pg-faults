//! What the proxy reports while it runs: connections, faults, endings.
//!
//! Install a handler with [`Proxy::with_event_handler`](crate::Proxy::with_event_handler)
//! or take a channel with [`Proxy::events`](crate::Proxy::events). Without
//! either, events are discarded.

use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use crate::proxy::{ConnectionStats, ProxyError};
use crate::rule::MessageKind;

/// What a fault did, as it was applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FaultKind {
    /// The message was held back for this long before it was forwarded.
    Delay(Duration),
    /// The message, and the messages behind it in the same direction, were held
    /// back for this long; the other direction went on.
    DelayOneWay(Duration),
    /// The connection was closed without forwarding the message.
    CutBefore,
    /// The message was forwarded and the connection was closed after it.
    CutAfter,
    /// Only the first `sent` bytes of the message were forwarded and the
    /// connection was closed after them.
    CutInside {
        /// The number of bytes, type byte and length field included. Less than
        /// the rule asked for if the message was not longer than that.
        sent: usize,
    },
    /// The message and the rest of the reply up to `ReadyForQuery` were
    /// swallowed; the connection is closed once that `ReadyForQuery` has been
    /// swallowed.
    DropReply,
}

/// A fault that was applied to a message.
///
/// Reported before the fault takes effect, so a handler sees it even when the
/// fault is a cut.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct FaultEvent {
    /// The connection, numbered from 1 in the order the proxy accepted them.
    pub connection: u64,
    /// The position of the rule in the order rules were added, from 0.
    pub rule: usize,
    /// The name given to the rule, if any.
    pub rule_name: Option<String>,
    /// The kind of the message the fault was applied to.
    pub message: MessageKind,
    /// Which occurrence for the rule this was: the rule's count of selected
    /// messages on this connection, from 1.
    pub occurrence: u64,
    /// What was done.
    pub fault: FaultKind,
}

/// Something the proxy reports.
#[derive(Debug)]
#[non_exhaustive]
pub enum Event {
    /// A client connected.
    Connected {
        /// The connection, numbered from 1.
        connection: u64,
        /// The client's address.
        client: SocketAddr,
    },
    /// A rule fired.
    Fault(FaultEvent),
    /// Accepting a connection failed for a reason that passes (no free file
    /// descriptors, a client that reset before it was accepted) and
    /// [`Proxy::run`](crate::Proxy::run) will try again after `retry_in`.
    ///
    /// An error that does not pass ends `run` instead and is not reported
    /// here.
    AcceptFailed {
        /// What the operating system said.
        error: std::io::Error,
        /// How long `run` waits before it accepts again.
        retry_in: Duration,
    },
    /// A connection ended, with what it carried or why it failed.
    ///
    /// Sent by [`Proxy::run`](crate::Proxy::run) only: [`Proxy::accept_one`](crate::Proxy::accept_one)
    /// hands the same outcome to its caller instead.
    Closed {
        /// The connection, numbered from 1.
        connection: u64,
        /// How it ended.
        outcome: Result<ConnectionStats, ProxyError>,
    },
}

/// Where events go. Cheap to clone; an empty sink drops everything.
#[derive(Clone, Default)]
pub(crate) struct EventSink(Option<Arc<dyn Fn(Event) + Send + Sync>>);

impl EventSink {
    pub(crate) fn new(handler: impl Fn(Event) + Send + Sync + 'static) -> Self {
        Self(Some(Arc::new(handler)))
    }

    pub(crate) fn emit(&self, event: Event) {
        if let Some(handler) = &self.0 {
            handler(event);
        }
    }
}

impl fmt::Debug for EventSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(if self.0.is_some() {
            "EventSink(handler)"
        } else {
            "EventSink(none)"
        })
    }
}
