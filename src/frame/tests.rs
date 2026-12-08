use super::*;
use crate::message::{BackendKind, FrontendKind, TransactionStatus};

// ---- builders ------------------------------------------------------------

fn untyped(code: u32, rest: &[u8]) -> Vec<u8> {
    let mut v = Vec::new();
    v.extend_from_slice(&((8 + rest.len()) as u32).to_be_bytes());
    v.extend_from_slice(&code.to_be_bytes());
    v.extend_from_slice(rest);
    v
}

fn ssl_request() -> Vec<u8> {
    untyped(80877103, &[])
}

fn gssenc_request() -> Vec<u8> {
    untyped(80877104, &[])
}

fn startup(params: &[(&str, &str)]) -> Vec<u8> {
    let mut rest = Vec::new();
    for (k, v) in params {
        rest.extend_from_slice(k.as_bytes());
        rest.push(0);
        rest.extend_from_slice(v.as_bytes());
        rest.push(0);
    }
    rest.push(0);
    untyped(3 << 16, &rest)
}

fn cstring(s: &str) -> Vec<u8> {
    let mut v = s.as_bytes().to_vec();
    v.push(0);
    v
}

fn query(sql: &str) -> Vec<u8> {
    encode_message(b'Q', &cstring(sql)).to_vec()
}

fn parse(name: &str, sql: &str) -> Vec<u8> {
    let mut body = cstring(name);
    body.extend_from_slice(&cstring(sql));
    body.extend_from_slice(&0i16.to_be_bytes());
    encode_message(b'P', &body).to_vec()
}

/// A realistic client stream and the frames it must decode to.
fn frontend_stream() -> (Vec<u8>, Vec<Vec<u8>>) {
    let frames = vec![
        ssl_request(),
        gssenc_request(),
        startup(&[("user", "app"), ("database", "app")]),
        query("SELECT 1"),
        parse("s1", "INSERT INTO t VALUES ($1)"),
        encode_message(b'B', &[0; 8]).to_vec(),
        encode_message(b'E', &[0; 5]).to_vec(),
        encode_message(b'S', &[]).to_vec(),
        encode_message(b'X', &[]).to_vec(),
    ];
    (frames.concat(), frames)
}

fn backend_stream() -> (Vec<u8>, Vec<Vec<u8>>) {
    let frames = vec![
        encode_message(b'R', &0u32.to_be_bytes()).to_vec(),
        encode_message(b'S', b"server_version\x0016.1\x00").to_vec(),
        encode_message(b'K', &[0; 8]).to_vec(),
        encode_message(b'Z', b"I").to_vec(),
        encode_message(b'C', b"SELECT 1\x00").to_vec(),
        encode_message(b'D', &[0, 1, 0, 0, 0, 1, b'1']).to_vec(),
        encode_message(b'E', b"SERROR\x00C42601\x00Msyntax error\x00\x00").to_vec(),
        encode_message(b'Z', b"E").to_vec(),
    ];
    (frames.concat(), frames)
}

fn drain_frontend(d: &mut FrontendDecoder, out: &mut Vec<Vec<u8>>) {
    while let Some(f) = d.next_frame().expect("valid stream") {
        out.push(f.raw().to_vec());
    }
}

fn drain_backend(d: &mut BackendDecoder, out: &mut Vec<Vec<u8>>) {
    while let Some(f) = d.next_frame().expect("valid stream") {
        out.push(f.raw().to_vec());
    }
}

/// Small deterministic generator, so the chunking test needs no dependency.
struct XorShift(u64);

impl XorShift {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

// ---- incremental decoding ------------------------------------------------

#[test]
fn frontend_whole_stream_in_one_read() {
    let (bytes, expected) = frontend_stream();
    let mut d = FrontendDecoder::new();
    d.push(&bytes);
    let mut got = Vec::new();
    drain_frontend(&mut d, &mut got);
    assert_eq!(got, expected);
    assert_eq!(d.buffered(), 0);
    d.finish().unwrap();
}

#[test]
fn frontend_split_at_every_byte_boundary() {
    let (bytes, expected) = frontend_stream();
    for cut in 0..=bytes.len() {
        let mut d = FrontendDecoder::new();
        let mut got = Vec::new();
        d.push(&bytes[..cut]);
        drain_frontend(&mut d, &mut got);
        d.push(&bytes[cut..]);
        drain_frontend(&mut d, &mut got);
        assert_eq!(got, expected, "split at byte {cut}");
        d.finish().unwrap();
    }
}

#[test]
fn frontend_one_byte_at_a_time() {
    let (bytes, expected) = frontend_stream();
    let mut d = FrontendDecoder::new();
    let mut got = Vec::new();
    for b in &bytes {
        d.push(std::slice::from_ref(b));
        drain_frontend(&mut d, &mut got);
    }
    assert_eq!(got, expected);
}

#[test]
fn backend_split_at_every_byte_boundary() {
    let (bytes, expected) = backend_stream();
    for cut in 0..=bytes.len() {
        let mut d = BackendDecoder::new();
        let mut got = Vec::new();
        d.push(&bytes[..cut]);
        drain_backend(&mut d, &mut got);
        d.push(&bytes[cut..]);
        drain_backend(&mut d, &mut got);
        assert_eq!(got, expected, "split at byte {cut}");
    }
}

#[test]
fn backend_one_byte_at_a_time() {
    let (bytes, expected) = backend_stream();
    let mut d = BackendDecoder::new();
    let mut got = Vec::new();
    for b in &bytes {
        d.push(std::slice::from_ref(b));
        drain_backend(&mut d, &mut got);
    }
    assert_eq!(got, expected);
}

#[test]
fn random_chunking_never_changes_the_frames() {
    let (fbytes, fexpected) = frontend_stream();
    let (bbytes, bexpected) = backend_stream();
    let mut rng = XorShift(0x9E37_79B9_7F4A_7C15);
    for _ in 0..500 {
        let mut fd = FrontendDecoder::new();
        let mut got = Vec::new();
        let mut at = 0;
        while at < fbytes.len() {
            let n = 1 + (rng.next() % 13) as usize;
            let end = (at + n).min(fbytes.len());
            fd.push(&fbytes[at..end]);
            drain_frontend(&mut fd, &mut got);
            at = end;
        }
        assert_eq!(got, fexpected);

        let mut bd = BackendDecoder::new();
        let mut got = Vec::new();
        let mut at = 0;
        while at < bbytes.len() {
            let n = 1 + (rng.next() % 13) as usize;
            let end = (at + n).min(bbytes.len());
            bd.push(&bbytes[at..end]);
            drain_backend(&mut bd, &mut got);
            at = end;
        }
        assert_eq!(got, bexpected);
    }
}

#[test]
fn incomplete_frame_yields_none_and_keeps_bytes() {
    let mut d = BackendDecoder::new();
    let frame = encode_message(b'C', b"COMMIT\x00");
    d.push(&frame[..frame.len() - 1]);
    assert!(d.next_frame().unwrap().is_none());
    assert_eq!(d.buffered(), frame.len() - 1);
    d.push(&frame[frame.len() - 1..]);
    assert_eq!(d.next_frame().unwrap().unwrap().raw(), &frame);
}

#[test]
fn finish_reports_a_truncated_frame() {
    let mut d = FrontendDecoder::new();
    d.push(&ssl_request()[..5]);
    assert_eq!(d.finish(), Err(FrameError::Truncated { buffered: 5 }));
}

// ---- startup phase versus regular phase ----------------------------------

#[test]
fn startup_kinds_are_recognised_and_phase_ends_with_the_startup_message() {
    let (bytes, _) = frontend_stream();
    let mut d = FrontendDecoder::new();
    d.push(&bytes);
    let mut kinds = Vec::new();
    while let Some(f) = d.next_frame().unwrap() {
        kinds.push(match f {
            FrontendFrame::Startup(s) => format!("startup:{:?}", s.kind()),
            FrontendFrame::Message(m) => format!("message:{:?}", m.kind()),
        });
    }
    assert_eq!(
        kinds,
        [
            "startup:SslRequest",
            "startup:GssEncRequest",
            "startup:Startup { major: 3, minor: 0 }",
            "message:Query",
            "message:Parse",
            "message:Bind",
            "message:Execute",
            "message:Sync",
            "message:Terminate",
        ]
    );
}

#[test]
fn a_typed_looking_first_byte_is_still_a_startup_length() {
    // Length 0x51_000008 would start with 'Q' if read as a typed message.
    // In the startup phase it is a length, far over the startup limit.
    let mut d = FrontendDecoder::new();
    d.push(&[b'Q', 0, 0, 8, 0, 0, 0, 0]);
    assert!(matches!(
        d.next_frame(),
        Err(FrameError::FrameTooLarge {
            max: MAX_STARTUP_LEN,
            ..
        })
    ));
}

#[test]
fn startup_message_with_minor_version_is_accepted() {
    let mut d = FrontendDecoder::new();
    d.push(&untyped((3 << 16) | 2, b"user\0app\0\0"));
    match d.next_frame().unwrap().unwrap() {
        FrontendFrame::Startup(s) => {
            assert_eq!(*s.kind(), StartupKind::Startup { major: 3, minor: 2 })
        }
        other => panic!("expected startup, got {other:?}"),
    }
}

#[test]
fn protocol_two_and_other_majors_are_rejected() {
    for major in [0u32, 2, 4] {
        let mut d = FrontendDecoder::new();
        d.push(&untyped(major << 16, b"\0"));
        assert_eq!(
            d.next_frame().unwrap_err(),
            FrameError::UnsupportedProtocol { code: major << 16 }
        );
    }
}

#[test]
fn ssl_and_gssenc_requests_must_be_exactly_eight_bytes() {
    for code in [80877103u32, 80877104] {
        let mut d = FrontendDecoder::new();
        d.push(&untyped(code, &[0, 0, 0, 0]));
        assert_eq!(
            d.next_frame().unwrap_err(),
            FrameError::BadStartupLength { code, len: 12 }
        );
    }
}

#[test]
fn cancel_request_carries_process_id_and_key() {
    let mut rest = 4242u32.to_be_bytes().to_vec();
    rest.extend_from_slice(&7u32.to_be_bytes());
    let mut d = FrontendDecoder::new();
    d.push(&untyped(80877102, &rest));
    match d.next_frame().unwrap().unwrap() {
        FrontendFrame::Startup(s) => assert_eq!(
            *s.kind(),
            StartupKind::Cancel {
                process_id: 4242,
                secret_key: Bytes::copy_from_slice(&7u32.to_be_bytes())
            }
        ),
        other => panic!("expected cancel, got {other:?}"),
    }
}

#[test]
fn cancel_request_key_length_bounds() {
    // Protocol 3.2 allows keys of 4 to 256 bytes.
    for (key_len, ok) in [(3usize, false), (4, true), (256, true), (257, false)] {
        let mut rest = 1u32.to_be_bytes().to_vec();
        rest.extend(std::iter::repeat_n(9u8, key_len));
        let mut d = FrontendDecoder::new();
        d.push(&untyped(80877102, &rest));
        assert_eq!(d.next_frame().is_ok(), ok, "key length {key_len}");
    }
}

#[test]
fn nothing_may_follow_a_cancel_request() {
    let mut rest = 1u32.to_be_bytes().to_vec();
    rest.extend_from_slice(&2u32.to_be_bytes());
    let mut d = FrontendDecoder::new();
    d.push(&untyped(80877102, &rest));
    d.next_frame().unwrap().unwrap();
    d.push(&query("SELECT 1"));
    assert_eq!(d.next_frame().unwrap_err(), FrameError::DataAfterCancel);
}

// ---- length guards ---------------------------------------------------------

#[test]
fn oversize_regular_frame_is_rejected_from_the_header_alone() {
    let mut d = BackendDecoder::new().with_max_frame_len(1024);
    // Header of a 'D' frame that claims 1025 bytes; the body never arrives.
    let mut header = vec![b'D'];
    header.extend_from_slice(&1025u32.to_be_bytes());
    d.push(&header);
    assert_eq!(
        d.next_frame().unwrap_err(),
        FrameError::FrameTooLarge {
            len: 1025,
            max: 1024
        }
    );
}

#[test]
fn frame_exactly_at_the_limit_is_accepted() {
    let mut d = BackendDecoder::new().with_max_frame_len(1024);
    let body = vec![7u8; 1024 - 4];
    d.push(&encode_message(b'D', &body));
    assert_eq!(d.next_frame().unwrap().unwrap().body().len(), 1020);
}

#[test]
fn default_limit_applies() {
    let mut d = FrontendDecoder::new();
    d.push(&untyped(3 << 16, &[]));
    d.next_frame().unwrap().unwrap();
    let mut header = vec![b'd'];
    header.extend_from_slice(&((DEFAULT_MAX_FRAME_LEN as u32) + 1).to_be_bytes());
    d.push(&header);
    assert!(matches!(
        d.next_frame(),
        Err(FrameError::FrameTooLarge {
            max: DEFAULT_MAX_FRAME_LEN,
            ..
        })
    ));
}

#[test]
fn startup_over_ten_thousand_bytes_is_rejected() {
    let mut d = FrontendDecoder::new();
    d.push(&((MAX_STARTUP_LEN as u32) + 1).to_be_bytes());
    assert_eq!(
        d.next_frame().unwrap_err(),
        FrameError::FrameTooLarge {
            len: 10_001,
            max: MAX_STARTUP_LEN
        }
    );
}

#[test]
fn length_below_the_header_is_rejected() {
    let mut d = BackendDecoder::new();
    d.push(&[b'Z', 0, 0, 0, 3]);
    assert_eq!(
        d.next_frame().unwrap_err(),
        FrameError::LengthTooSmall { len: 3 }
    );

    let mut d = FrontendDecoder::new();
    d.push(&[0, 0, 0, 7]);
    assert_eq!(
        d.next_frame().unwrap_err(),
        FrameError::LengthTooSmall { len: 7 }
    );
}

#[test]
fn an_error_is_sticky() {
    let mut d = BackendDecoder::new();
    d.push(&[b'Z', 0, 0, 0, 3]);
    let first = d.next_frame().unwrap_err();
    d.push(&encode_message(b'Z', b"I"));
    assert_eq!(d.next_frame().unwrap_err(), first);
    assert_eq!(d.finish().unwrap_err(), first);
}

// ---- messages --------------------------------------------------------------

#[test]
fn frames_keep_their_exact_bytes_and_expose_tag_and_body() {
    let mut d = BackendDecoder::new();
    let raw = encode_message(b'C', b"COMMIT\x00");
    d.push(&raw);
    let m = d.next_frame().unwrap().unwrap();
    assert_eq!(m.tag(), b'C');
    assert_eq!(m.kind(), BackendKind::CommandComplete);
    assert_eq!(m.body(), b"COMMIT\x00");
    assert_eq!(m.raw(), &raw);
}

#[test]
fn unknown_tags_pass_through_as_unknown() {
    let mut d = BackendDecoder::new();
    d.push(&encode_message(b'!', b"xyz"));
    assert_eq!(
        d.next_frame().unwrap().unwrap().kind(),
        BackendKind::Unknown(b'!')
    );
    let mut d = FrontendDecoder::new();
    d.push(&untyped(3 << 16, &[]));
    d.next_frame().unwrap();
    d.push(&encode_message(b'!', b""));
    match d.next_frame().unwrap().unwrap() {
        FrontendFrame::Message(m) => assert_eq!(m.kind(), FrontendKind::Unknown(b'!')),
        other => panic!("{other:?}"),
    }
}

#[test]
fn message_kinds_cover_the_tags_the_rules_need() {
    use BackendKind as B;
    use FrontendKind as F;
    let frontend = [
        (b'Q', F::Query),
        (b'P', F::Parse),
        (b'B', F::Bind),
        (b'E', F::Execute),
        (b'S', F::Sync),
        (b'X', F::Terminate),
        (b'D', F::Describe),
        (b'C', F::Close),
        (b'H', F::Flush),
        (b'd', F::CopyData),
        (b'c', F::CopyDone),
        (b'f', F::CopyFail),
        (b'F', F::FunctionCall),
        (b'p', F::AuthResponse),
    ];
    for (tag, kind) in frontend {
        assert_eq!(F::from_tag(tag), kind);
        assert_eq!(kind.tag(), tag);
    }
    let backend = [
        (b'R', B::Authentication),
        (b'K', B::BackendKeyData),
        (b'2', B::BindComplete),
        (b'3', B::CloseComplete),
        (b'C', B::CommandComplete),
        (b'd', B::CopyData),
        (b'c', B::CopyDone),
        (b'G', B::CopyInResponse),
        (b'H', B::CopyOutResponse),
        (b'W', B::CopyBothResponse),
        (b'D', B::DataRow),
        (b'I', B::EmptyQueryResponse),
        (b'E', B::ErrorResponse),
        (b'V', B::FunctionCallResponse),
        (b'v', B::NegotiateProtocolVersion),
        (b'n', B::NoData),
        (b'N', B::NoticeResponse),
        (b'A', B::NotificationResponse),
        (b't', B::ParameterDescription),
        (b'S', B::ParameterStatus),
        (b'1', B::ParseComplete),
        (b's', B::PortalSuspended),
        (b'Z', B::ReadyForQuery),
        (b'T', B::RowDescription),
    ];
    for (tag, kind) in backend {
        assert_eq!(B::from_tag(tag), kind);
        assert_eq!(kind.tag(), tag);
    }
}

#[test]
fn query_and_parse_text_are_extracted() {
    let mut d = FrontendDecoder::new();
    d.push(&untyped(3 << 16, &[]));
    d.next_frame().unwrap();
    d.push(&query("COMMIT"));
    d.push(&parse("stmt", "SELECT $1"));
    let (q, p) = match (
        d.next_frame().unwrap().unwrap(),
        d.next_frame().unwrap().unwrap(),
    ) {
        (FrontendFrame::Message(q), FrontendFrame::Message(p)) => (q, p),
        other => panic!("{other:?}"),
    };
    assert_eq!(q.query_sql(), Some("COMMIT"));
    assert_eq!(p.query_sql(), None);
    assert_eq!(p.parse_sql(), Some(("stmt", "SELECT $1")));
    assert_eq!(q.parse_sql(), None);
}

#[test]
fn malformed_query_text_gives_none() {
    let mk = |body: &[u8]| {
        let mut d = FrontendDecoder::new();
        d.push(&untyped(3 << 16, &[]));
        d.next_frame().unwrap();
        d.push(&encode_message(b'Q', body));
        match d.next_frame().unwrap().unwrap() {
            FrontendFrame::Message(m) => m,
            other => panic!("{other:?}"),
        }
    };
    assert_eq!(mk(b"no terminator").query_sql(), None);
    assert_eq!(mk(b"two\0strings\0").query_sql(), None);
    assert_eq!(mk(b"\xff\xfe\0").query_sql(), None);
    assert_eq!(mk(b"").query_sql(), None);
    assert_eq!(mk(b"\0").query_sql(), Some(""));
}

#[test]
fn command_tag_and_transaction_status_are_extracted() {
    let mut d = BackendDecoder::new();
    d.push(&encode_message(b'C', b"COMMIT\0"));
    d.push(&encode_message(b'C', b"COMMIT"));
    for s in [&b"I"[..], b"T", b"E", b"X", b"IT"] {
        d.push(&encode_message(b'Z', s));
    }
    assert_eq!(
        d.next_frame().unwrap().unwrap().command_tag(),
        Some("COMMIT")
    );
    assert_eq!(d.next_frame().unwrap().unwrap().command_tag(), None);
    let mut statuses = Vec::new();
    while let Some(m) = d.next_frame().unwrap() {
        statuses.push(m.transaction_status());
    }
    assert_eq!(
        statuses,
        [
            Some(TransactionStatus::Idle),
            Some(TransactionStatus::InTransaction),
            Some(TransactionStatus::Failed),
            None,
            None
        ]
    );
}

#[test]
fn encode_message_writes_tag_and_length_including_itself() {
    assert_eq!(&encode_message(b'S', &[])[..], &[b'S', 0, 0, 0, 4]);
    assert_eq!(&encode_message(b'Z', b"I")[..], &[b'Z', 0, 0, 0, 5, b'I']);
}
