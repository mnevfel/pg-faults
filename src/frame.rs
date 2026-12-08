//! Incremental decoding of protocol 3.0 frames.
//!
//! Two shapes exist on the wire:
//!
//! * Startup-phase frames (client only, before authentication): a 4-byte
//!   big-endian length that includes itself, then a 4-byte request code.
//!   There is no type byte. `SSLRequest`, `GSSENCRequest`, `CancelRequest` and
//!   the `StartupMessage` itself are of this shape.
//! * Regular frames: a 1-byte tag, a 4-byte big-endian length that includes
//!   itself but not the tag, then the body.
//!
//! Decoders take bytes in whatever pieces the socket delivers and hand out one
//! complete frame at a time. Every frame keeps its exact bytes, so a proxy can
//! forward it unchanged. Decoding stops at the first malformed length and the
//! error is sticky: the stream cannot be resynchronised.

use std::fmt;

use bytes::{Bytes, BytesMut};

use crate::message::{BackendKind, FrontendKind};

/// Default limit for the length field of a regular frame: 16 MiB.
///
/// PostgreSQL itself allows up to 1 GiB per message; raise the limit with
/// `with_max_frame_len` if a test moves values that large.
pub const DEFAULT_MAX_FRAME_LEN: usize = 16 * 1024 * 1024;

/// Limit for startup-phase frames, the same 10000 bytes PostgreSQL enforces.
pub const MAX_STARTUP_LEN: usize = 10_000;

const CANCEL_REQUEST_CODE: u32 = 80_877_102;
const SSL_REQUEST_CODE: u32 = 80_877_103;
const GSSENC_REQUEST_CODE: u32 = 80_877_104;

/// Smallest and largest `CancelRequest` length: 12 bytes plus a 4 to 256 byte
/// key (protocol 3.0 uses 4, protocol 3.2 allows up to 256).
const CANCEL_LEN: std::ops::RangeInclusive<usize> = 16..=268;

/// A malformed or unsupported stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FrameError {
    /// The length field is larger than the configured limit.
    FrameTooLarge {
        /// The length the peer announced.
        len: u32,
        /// The limit in force.
        max: usize,
    },
    /// The length field is smaller than the header it counts.
    LengthTooSmall {
        /// The length the peer announced.
        len: u32,
    },
    /// A startup-phase request with a length its request code does not allow.
    BadStartupLength {
        /// The request code.
        code: u32,
        /// The length the peer announced.
        len: u32,
    },
    /// A startup message for a protocol major version other than 3.
    UnsupportedProtocol {
        /// The full 32-bit protocol code.
        code: u32,
    },
    /// Bytes arrived after a `CancelRequest`, which ends the connection.
    DataAfterCancel,
    /// The stream ended inside a frame.
    Truncated {
        /// How many bytes of the unfinished frame had arrived.
        buffered: usize,
    },
}

impl fmt::Display for FrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FrameTooLarge { len, max } => {
                write!(f, "frame length {len} exceeds the limit of {max}")
            }
            Self::LengthTooSmall { len } => write!(f, "frame length {len} is below the minimum"),
            Self::BadStartupLength { code, len } => {
                write!(f, "startup request {code} cannot have length {len}")
            }
            Self::UnsupportedProtocol { code } => {
                write!(f, "unsupported protocol version code {code}")
            }
            Self::DataAfterCancel => write!(f, "data after a cancel request"),
            Self::Truncated { buffered } => {
                write!(f, "stream ended inside a frame ({buffered} bytes buffered)")
            }
        }
    }
}

impl std::error::Error for FrameError {}

/// One complete regular frame, tag and length included.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message<K> {
    kind: K,
    raw: Bytes,
}

impl<K: Copy> Message<K> {
    /// The message kind.
    pub fn kind(&self) -> K {
        self.kind
    }

    /// The exact bytes of the frame, for forwarding.
    pub fn raw(&self) -> &Bytes {
        &self.raw
    }

    /// Takes the exact bytes of the frame.
    pub fn into_raw(self) -> Bytes {
        self.raw
    }

    /// The one-byte tag.
    pub fn tag(&self) -> u8 {
        self.raw[0]
    }

    /// The body, without tag and length.
    pub fn body(&self) -> &[u8] {
        &self.raw[5..]
    }
}

/// A message the client sent after startup.
pub type FrontendMessage = Message<FrontendKind>;
/// A message the server sent.
pub type BackendMessage = Message<BackendKind>;

/// What a startup-phase frame asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartupKind {
    /// The `StartupMessage`, with its protocol version.
    Startup {
        /// Major version, always 3.
        major: u16,
        /// Minor version.
        minor: u16,
    },
    /// `SSLRequest`.
    SslRequest,
    /// `GSSENCRequest`.
    GssEncRequest,
    /// `CancelRequest`.
    Cancel {
        /// Process id of the backend to cancel.
        process_id: u32,
        /// The secret key, 4 bytes in protocol 3.0 and up to 256 in 3.2.
        secret_key: Bytes,
    },
}

/// One complete startup-phase frame, length included.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartupFrame {
    kind: StartupKind,
    raw: Bytes,
}

impl StartupFrame {
    /// What the frame asks for.
    pub fn kind(&self) -> &StartupKind {
        &self.kind
    }

    /// The exact bytes of the frame, for forwarding.
    pub fn raw(&self) -> &Bytes {
        &self.raw
    }
}

/// A frame from the client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FrontendFrame {
    /// A startup-phase frame (no type byte).
    Startup(StartupFrame),
    /// A regular frame.
    Message(FrontendMessage),
}

impl FrontendFrame {
    /// The exact bytes of the frame, for forwarding.
    pub fn raw(&self) -> &Bytes {
        match self {
            Self::Startup(s) => s.raw(),
            Self::Message(m) => m.raw(),
        }
    }
}

/// Builds a regular frame: tag, length (body + 4), body.
pub fn encode_message(tag: u8, body: &[u8]) -> Bytes {
    let len = u32::try_from(body.len() + 4).expect("body fits the 32-bit length field");
    let mut out = BytesMut::with_capacity(body.len() + 5);
    out.extend_from_slice(&[tag]);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(body);
    out.freeze()
}

/// Cuts one regular frame off the front of `buf` if it is complete.
fn split_regular(
    buf: &mut BytesMut,
    max_frame_len: usize,
) -> Result<Option<(u8, Bytes)>, FrameError> {
    let Some(header) = buf.first_chunk::<5>() else {
        return Ok(None);
    };
    let len = u32::from_be_bytes([header[1], header[2], header[3], header[4]]);
    if len < 4 {
        return Err(FrameError::LengthTooSmall { len });
    }
    // Checked before the body is awaited, so a bogus length cannot make the
    // decoder buffer gigabytes.
    if len as usize > max_frame_len {
        return Err(FrameError::FrameTooLarge {
            len,
            max: max_frame_len,
        });
    }
    let total = 1 + len as usize;
    if buf.len() < total {
        return Ok(None);
    }
    let tag = buf[0];
    Ok(Some((tag, buf.split_to(total).freeze())))
}

/// Decodes the byte stream a client sends.
#[derive(Debug)]
pub struct FrontendDecoder {
    buf: BytesMut,
    max_frame_len: usize,
    phase: Phase,
    failed: Option<FrameError>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// Frames have no type byte. SSL and GSSENC requests keep this phase,
    /// because the client sends the real startup message after the answer.
    Startup,
    Regular,
    Cancelled,
}

impl Default for FrontendDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl FrontendDecoder {
    /// A decoder at the start of a connection.
    pub fn new() -> Self {
        Self {
            buf: BytesMut::new(),
            max_frame_len: DEFAULT_MAX_FRAME_LEN,
            phase: Phase::Startup,
            failed: None,
        }
    }

    /// Sets the limit for the length field of regular frames.
    pub fn with_max_frame_len(mut self, max: usize) -> Self {
        self.max_frame_len = max;
        self
    }

    /// Adds bytes as they arrive from the socket.
    pub fn push(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    /// Number of bytes held that do not yet form a whole frame.
    pub fn buffered(&self) -> usize {
        self.buf.len()
    }

    /// Call when the stream ends: an error if it ended inside a frame.
    pub fn finish(&self) -> Result<(), FrameError> {
        if let Some(e) = &self.failed {
            return Err(e.clone());
        }
        match self.buf.len() {
            0 => Ok(()),
            buffered => Err(FrameError::Truncated { buffered }),
        }
    }

    /// The next complete frame, or `None` if more bytes are needed.
    pub fn next_frame(&mut self) -> Result<Option<FrontendFrame>, FrameError> {
        if let Some(e) = &self.failed {
            return Err(e.clone());
        }
        let result = match self.phase {
            Phase::Startup => self.next_startup().map(|o| o.map(FrontendFrame::Startup)),
            Phase::Regular => split_regular(&mut self.buf, self.max_frame_len).map(|o| {
                o.map(|(tag, raw)| {
                    FrontendFrame::Message(Message {
                        kind: FrontendKind::from_tag(tag),
                        raw,
                    })
                })
            }),
            Phase::Cancelled => {
                if self.buf.is_empty() {
                    Ok(None)
                } else {
                    Err(FrameError::DataAfterCancel)
                }
            }
        };
        if let Err(e) = &result {
            self.failed = Some(e.clone());
        }
        result
    }

    fn next_startup(&mut self) -> Result<Option<StartupFrame>, FrameError> {
        let Some(head) = self.buf.first_chunk::<4>() else {
            return Ok(None);
        };
        let len = u32::from_be_bytes(*head);
        if len < 8 {
            return Err(FrameError::LengthTooSmall { len });
        }
        if len as usize > MAX_STARTUP_LEN {
            return Err(FrameError::FrameTooLarge {
                len,
                max: MAX_STARTUP_LEN,
            });
        }
        let total = len as usize;
        if self.buf.len() < total {
            return Ok(None);
        }
        let code = u32::from_be_bytes([self.buf[4], self.buf[5], self.buf[6], self.buf[7]]);
        // Validate before consuming, so an error leaves the buffer intact.
        let kind = match code {
            SSL_REQUEST_CODE | GSSENC_REQUEST_CODE => {
                if total != 8 {
                    return Err(FrameError::BadStartupLength { code, len });
                }
                if code == SSL_REQUEST_CODE {
                    StartupKind::SslRequest
                } else {
                    StartupKind::GssEncRequest
                }
            }
            CANCEL_REQUEST_CODE => {
                if !CANCEL_LEN.contains(&total) {
                    return Err(FrameError::BadStartupLength { code, len });
                }
                StartupKind::Cancel {
                    process_id: u32::from_be_bytes([
                        self.buf[8],
                        self.buf[9],
                        self.buf[10],
                        self.buf[11],
                    ]),
                    secret_key: Bytes::copy_from_slice(&self.buf[12..total]),
                }
            }
            _ => {
                let major = (code >> 16) as u16;
                if major != 3 {
                    return Err(FrameError::UnsupportedProtocol { code });
                }
                StartupKind::Startup {
                    major,
                    minor: (code & 0xFFFF) as u16,
                }
            }
        };
        self.phase = match kind {
            StartupKind::Startup { .. } => Phase::Regular,
            StartupKind::Cancel { .. } => Phase::Cancelled,
            StartupKind::SslRequest | StartupKind::GssEncRequest => Phase::Startup,
        };
        let raw = self.buf.split_to(total).freeze();
        Ok(Some(StartupFrame { kind, raw }))
    }
}

/// Decodes the byte stream a server sends.
///
/// The server never sends a startup-phase frame: the proxy answers
/// `SSLRequest` and `GSSENCRequest` itself, and everything the server says
/// begins with a tag byte.
#[derive(Debug)]
pub struct BackendDecoder {
    buf: BytesMut,
    max_frame_len: usize,
    failed: Option<FrameError>,
}

impl Default for BackendDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl BackendDecoder {
    /// A decoder at the start of a connection.
    pub fn new() -> Self {
        Self {
            buf: BytesMut::new(),
            max_frame_len: DEFAULT_MAX_FRAME_LEN,
            failed: None,
        }
    }

    /// Sets the limit for the length field of frames.
    pub fn with_max_frame_len(mut self, max: usize) -> Self {
        self.max_frame_len = max;
        self
    }

    /// Adds bytes as they arrive from the socket.
    pub fn push(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    /// Number of bytes held that do not yet form a whole frame.
    pub fn buffered(&self) -> usize {
        self.buf.len()
    }

    /// Call when the stream ends: an error if it ended inside a frame.
    pub fn finish(&self) -> Result<(), FrameError> {
        if let Some(e) = &self.failed {
            return Err(e.clone());
        }
        match self.buf.len() {
            0 => Ok(()),
            buffered => Err(FrameError::Truncated { buffered }),
        }
    }

    /// The next complete frame, or `None` if more bytes are needed.
    pub fn next_frame(&mut self) -> Result<Option<BackendMessage>, FrameError> {
        if let Some(e) = &self.failed {
            return Err(e.clone());
        }
        match split_regular(&mut self.buf, self.max_frame_len) {
            Ok(o) => Ok(o.map(|(tag, raw)| Message {
                kind: BackendKind::from_tag(tag),
                raw,
            })),
            Err(e) => {
                self.failed = Some(e.clone());
                Err(e)
            }
        }
    }
}

#[cfg(test)]
mod tests;
