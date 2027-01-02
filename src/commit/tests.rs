use super::*;
use crate::{BackendDecoder, FrontendDecoder, FrontendFrame, encode_message};

fn backend(frames: &[(u8, &[u8])]) -> Vec<BackendMessage> {
    let mut d = BackendDecoder::new();
    for (tag, body) in frames {
        d.push(&encode_message(*tag, body));
    }
    let mut out = Vec::new();
    while let Some(m) = d.next_frame().unwrap() {
        out.push(m);
    }
    out
}

fn observe_all(frames: &[(u8, &[u8])]) -> Vec<Option<CommitReply>> {
    let mut w = CommitWatcher::new();
    backend(frames).iter().map(|m| w.observe(m)).collect()
}

#[test]
fn commit_statements_are_recognised() {
    for sql in [
        "COMMIT",
        "commit",
        "Commit;",
        "  COMMIT ;  ",
        "COMMIT;;",
        ";COMMIT",
        "COMMIT WORK",
        "commit transaction",
        "END",
        "end work;",
        "COMMIT AND NO CHAIN",
        "COMMIT WORK AND CHAIN",
        "COMMIT\n",
        "COMMIT\tTRANSACTION\n;",
        "COMMIT PREPARED 'x'",
        "commit prepared 'order-7';",
        "COMMIT\n  PREPARED\t'x' ;",
        "COMMIT PREPARED'x'",
        "COMMIT PREPARED 'it''s; a b'",
        "COMMIT PREPARED 'é'",
    ] {
        assert!(is_commit_statement(sql), "{sql:?}");
    }
}

#[test]
fn other_statements_are_not_commits() {
    for sql in [
        "",
        ";",
        "SELECT 1",
        "BEGIN",
        "ROLLBACK",
        "PREPARE TRANSACTION 'x'",
        "ROLLBACK PREPARED 'x'",
        "COMMIT PREPARED",
        "COMMIT PREPARED x",
        "COMMIT PREPARED '",
        "COMMIT PREPARED 'x",
        "COMMIT PREPARED 'x''",
        "COMMIT PREPARED 'x' 'y'",
        "COMMIT PREPARED 'x'; COMMIT PREPARED 'y'",
        "COMMIT PREPARED 'x' -- c",
        "COMMIT PREPARED E'x'",
        "COMMIT PREPARED $$x$$",
        "COMMITPREPARED 'x'",
        "COMMIT WORK PREPARED 'x'",
        "END PREPARED 'x'",
        "COMMIé",
        "COMMITS",
        "COMMIT AND",
        "COMMIT WORK TRANSACTION",
        "COMMIT; COMMIT",
        "COMMIT;WORK",
        "BEGIN; INSERT INTO t VALUES (1); COMMIT",
        "SELECT 'COMMIT'",
        "ENDING",
        "COMMIT /* note */",
        "-- c\nCOMMIT",
    ] {
        assert!(!is_commit_statement(sql), "{sql:?}");
    }
}

#[test]
fn statements_are_found_in_query_and_parse_messages() {
    let mut d = FrontendDecoder::new();
    let mut startup = 8u32.to_be_bytes().to_vec();
    startup.extend_from_slice(&(3u32 << 16).to_be_bytes());
    d.push(&startup);
    d.push(&encode_message(b'Q', b"COMMIT\0"));
    d.push(&encode_message(b'Q', b"SELECT 1\0"));
    d.push(&encode_message(b'P', b"\0commit\0\0\0"));
    d.push(&encode_message(b'P', b"\0SELECT 1\0\0\0"));
    d.push(&encode_message(b'Q', b"COMMIT PREPARED 'x'\0"));
    d.push(&encode_message(b'S', b""));
    let mut found = Vec::new();
    while let Some(f) = d.next_frame().unwrap() {
        if let FrontendFrame::Message(m) = f {
            found.push(is_commit_request(&m));
        }
    }
    assert_eq!(found, [true, false, true, false, true, false]);
}

#[test]
fn only_a_commit_tag_counts() {
    assert!(is_commit_tag("COMMIT"));
    assert!(is_commit_tag("COMMIT PREPARED"));
    for tag in [
        "ROLLBACK",
        "ROLLBACK PREPARED",
        "PREPARE TRANSACTION",
        "commit prepared",
        "commit",
        "INSERT 0 1",
        "BEGIN",
        "",
    ] {
        assert!(!is_commit_tag(tag), "{tag:?}");
    }
}

#[test]
fn reply_is_command_complete_then_the_next_ready_for_query() {
    let got = observe_all(&[
        (b'C', b"COMMIT\0"),
        (b'Z', b"I"),
        (b'C', b"SELECT 1\0"),
        (b'Z', b"I"),
    ]);
    assert_eq!(
        got,
        [
            Some(CommitReply::CommandComplete),
            Some(CommitReply::ReadyForQuery),
            None,
            None
        ]
    );
}

#[test]
fn the_reply_to_a_commit_prepared_is_a_commit_reply() {
    let got = observe_all(&[
        (b'C', b"PREPARE TRANSACTION\0"),
        (b'Z', b"I"),
        (b'C', b"COMMIT PREPARED\0"),
        (b'Z', b"I"),
    ]);
    assert_eq!(
        got,
        [
            None,
            None,
            Some(CommitReply::CommandComplete),
            Some(CommitReply::ReadyForQuery)
        ]
    );
}

#[test]
fn a_failed_commit_is_not_a_commit_reply() {
    // COMMIT in an aborted transaction is answered with the tag ROLLBACK.
    let got = observe_all(&[(b'C', b"ROLLBACK\0"), (b'Z', b"I")]);
    assert_eq!(got, [None, None]);
    let got = observe_all(&[
        (b'E', b"SERROR\0C40001\0Mcould not serialize\0\0"),
        (b'Z', b"I"),
    ]);
    assert_eq!(got, [None, None]);
}

#[test]
fn ready_for_query_without_a_commit_is_not_a_reply() {
    assert_eq!(observe_all(&[(b'Z', b"I"), (b'Z', b"T")]), [None, None]);
}

#[test]
fn frames_between_command_complete_and_ready_for_query_are_not_replies() {
    // "COMMIT; SELECT 1" in one simple query.
    let got = observe_all(&[
        (b'C', b"COMMIT\0"),
        (b'T', b"\0\0"),
        (b'D', b"\0\0"),
        (b'C', b"SELECT 1\0"),
        (b'Z', b"I"),
    ]);
    assert_eq!(
        got,
        [
            Some(CommitReply::CommandComplete),
            None,
            None,
            None,
            Some(CommitReply::ReadyForQuery)
        ]
    );
}

#[test]
fn two_commits_in_a_row_are_each_tracked() {
    let got = observe_all(&[
        (b'C', b"COMMIT\0"),
        (b'Z', b"I"),
        (b'C', b"COMMIT\0"),
        (b'Z', b"I"),
    ]);
    assert_eq!(
        got,
        [
            Some(CommitReply::CommandComplete),
            Some(CommitReply::ReadyForQuery),
            Some(CommitReply::CommandComplete),
            Some(CommitReply::ReadyForQuery)
        ]
    );
}

#[test]
fn extended_protocol_commit_is_recognised_from_the_server_side() {
    // Parse, Bind, Execute, Sync of "COMMIT" gets ParseComplete, BindComplete,
    // CommandComplete, ReadyForQuery.
    let got = observe_all(&[(b'1', b""), (b'2', b""), (b'C', b"COMMIT\0"), (b'Z', b"I")]);
    assert_eq!(
        got,
        [
            None,
            None,
            Some(CommitReply::CommandComplete),
            Some(CommitReply::ReadyForQuery)
        ]
    );
}

#[test]
fn detection_survives_byte_by_byte_delivery() {
    let mut stream = Vec::new();
    stream.extend_from_slice(&encode_message(b'C', b"COMMIT\0"));
    stream.extend_from_slice(&encode_message(b'Z', b"I"));
    let mut d = BackendDecoder::new();
    let mut w = CommitWatcher::new();
    let mut seen = Vec::new();
    for b in &stream {
        d.push(std::slice::from_ref(b));
        while let Some(m) = d.next_frame().unwrap() {
            seen.push(w.observe(&m));
        }
    }
    assert_eq!(
        seen,
        [
            Some(CommitReply::CommandComplete),
            Some(CommitReply::ReadyForQuery)
        ]
    );
}
