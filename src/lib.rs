#![doc = include_str!("../README.md")]

mod commit;
mod event;
mod frame;
pub mod message;
mod proxy;
mod rng;
mod rule;
mod session;
pub mod spec;
mod statements;

pub use commit::{
    CommitReply, CommitWatcher, is_commit_request, is_commit_statement, is_commit_tag,
};
pub use event::{Event, FaultEvent, FaultKind};
pub use frame::{
    BackendDecoder, BackendMessage, DEFAULT_MAX_FRAME_LEN, FrameError, FrontendDecoder,
    FrontendFrame, FrontendMessage, MAX_STARTUP_LEN, Message, StartupFrame, StartupKind,
    encode_message,
};
pub use proxy::{ConnectionStats, Direction, Proxy, ProxyError};
pub use rule::{Action, Matcher, MessageKind, Occurrence, Rule, RuleError};
pub use spec::SpecError;
