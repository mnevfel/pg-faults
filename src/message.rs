//! Message kinds and typed views over frame bodies.
//!
//! The kinds cover every message type of protocol 3.0 that a client or server
//! can send after the startup phase. A tag this crate does not know is kept as
//! `Unknown(tag)` and is forwarded untouched, so a newer server cannot make the
//! proxy drop or reject a frame.

use crate::frame::Message;

/// Transaction status carried by `ReadyForQuery`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionStatus {
    /// `I`: not in a transaction block.
    Idle,
    /// `T`: in a transaction block.
    InTransaction,
    /// `E`: in a failed transaction block (queries are rejected until rollback).
    Failed,
}

macro_rules! kinds {
    (
        $(#[$meta:meta])*
        $name:ident { $( $variant:ident = $tag:literal, )+ }
    ) => {
        $(#[$meta])*
        ///
        /// Variants are named after the protocol's message names.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        #[allow(missing_docs)]
        pub enum $name {
            $( $variant, )+
            /// A tag this crate does not know.
            Unknown(u8),
        }

        impl $name {
            /// Maps the one-byte message tag to its kind.
            pub fn from_tag(tag: u8) -> Self {
                match tag {
                    $( $tag => Self::$variant, )+
                    other => Self::Unknown(other),
                }
            }

            /// The one-byte tag of this kind.
            pub fn tag(self) -> u8 {
                match self {
                    $( Self::$variant => $tag, )+
                    Self::Unknown(tag) => tag,
                }
            }
        }
    };
}

kinds! {
    /// Messages a client sends after the startup phase.
    FrontendKind {
        Bind = b'B',
        Close = b'C',
        CopyData = b'd',
        CopyDone = b'c',
        CopyFail = b'f',
        Describe = b'D',
        Execute = b'E',
        Flush = b'H',
        FunctionCall = b'F',
        Parse = b'P',
        // PasswordMessage, GSSResponse, SASLInitialResponse and SASLResponse
        // share this tag; which one it is depends on the authentication state.
        AuthResponse = b'p',
        Query = b'Q',
        Sync = b'S',
        Terminate = b'X',
    }
}

kinds! {
    /// Messages a server sends.
    BackendKind {
        // AuthenticationOk, AuthenticationSASL and the other authentication
        // requests share this tag; the first Int32 of the body tells them apart.
        Authentication = b'R',
        BackendKeyData = b'K',
        BindComplete = b'2',
        CloseComplete = b'3',
        CommandComplete = b'C',
        CopyData = b'd',
        CopyDone = b'c',
        CopyInResponse = b'G',
        CopyOutResponse = b'H',
        CopyBothResponse = b'W',
        DataRow = b'D',
        EmptyQueryResponse = b'I',
        ErrorResponse = b'E',
        FunctionCallResponse = b'V',
        NegotiateProtocolVersion = b'v',
        NoData = b'n',
        NoticeResponse = b'N',
        NotificationResponse = b'A',
        ParameterDescription = b't',
        ParameterStatus = b'S',
        ParseComplete = b'1',
        PortalSuspended = b's',
        ReadyForQuery = b'Z',
        RowDescription = b'T',
    }
}

/// Reads a body that is exactly one NUL-terminated string.
fn single_cstr(body: &[u8]) -> Option<&str> {
    let (last, text) = body.split_last()?;
    if *last != 0 || text.contains(&0) {
        return None;
    }
    std::str::from_utf8(text).ok()
}

impl Message<FrontendKind> {
    /// The SQL text of a simple `Query` message.
    ///
    /// `None` for any other kind, and for a body that is not exactly one
    /// NUL-terminated UTF-8 string.
    pub fn query_sql(&self) -> Option<&str> {
        if self.kind() != FrontendKind::Query {
            return None;
        }
        single_cstr(self.body())
    }

    /// The statement name and SQL text of a `Parse` message.
    ///
    /// The parameter type list that follows the text is not validated here.
    pub fn parse_sql(&self) -> Option<(&str, &str)> {
        if self.kind() != FrontendKind::Parse {
            return None;
        }
        let body = self.body();
        let name_end = body.iter().position(|b| *b == 0)?;
        let rest = &body[name_end + 1..];
        let sql_end = rest.iter().position(|b| *b == 0)?;
        let name = std::str::from_utf8(&body[..name_end]).ok()?;
        let sql = std::str::from_utf8(&rest[..sql_end]).ok()?;
        Some((name, sql))
    }

    /// The SQL text a `Query` or a `Parse` carries; `None` for every other
    /// kind and for a message whose text cannot be read.
    pub(crate) fn statement_sql(&self) -> Option<&str> {
        match self.kind() {
            FrontendKind::Query => self.query_sql(),
            FrontendKind::Parse => self.parse_sql().map(|(_, sql)| sql),
            _ => None,
        }
    }
}

impl Message<BackendKind> {
    /// The command tag of a `CommandComplete` message, for example `COMMIT`
    /// or `INSERT 0 1`.
    pub fn command_tag(&self) -> Option<&str> {
        if self.kind() != BackendKind::CommandComplete {
            return None;
        }
        single_cstr(self.body())
    }

    /// The transaction status of a `ReadyForQuery` message.
    pub fn transaction_status(&self) -> Option<TransactionStatus> {
        if self.kind() != BackendKind::ReadyForQuery {
            return None;
        }
        match self.body() {
            b"I" => Some(TransactionStatus::Idle),
            b"T" => Some(TransactionStatus::InTransaction),
            b"E" => Some(TransactionStatus::Failed),
            _ => None,
        }
    }
}
