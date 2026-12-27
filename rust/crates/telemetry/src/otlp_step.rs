//! How an OTLP delivery reads an answer, and how long it waits before the next attempt.
//!
//! `verification/verus/w27_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How often one payload is sent at most.
pub(crate) const ATTEMPTS: u32 = 5;

/// What an answer asks of the delivery.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Answered {
    /// The endpoint took the payload, and its body counts what it left out.
    Taken,
    /// The endpoint may take the same payload later.
    Later,
    /// The endpoint never takes this payload.
    Refused,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The status codes that OTLP/HTTP lets a client retry.
pub(crate) open spec fn retried(code: u16) -> bool {
    code == 429 || code == 502 || code == 503 || code == 504
}

pub(crate) open spec fn answered(success: bool, code: u16) -> Answered {
    if success { Answered::Taken } else if retried(code) { Answered::Later } else { Answered::Refused }
}

/// The seconds between an attempt and the next one, where the endpoint states none.
pub(crate) open spec fn backoff(attempt: u32) -> u64 {
    if attempt == 0 { 1 } else if attempt == 1 { 2 } else if attempt == 2 { 4 } else if attempt == 3 { 8 } else { 16 }
}

pub(crate) open spec fn waits(attempt: u32, stated: Option<u64>) -> u64 {
    match stated { Some(seconds) => seconds, None => backoff(attempt) }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> retried(code)))]
pub(crate) fn is_retried(code: u16) -> bool {
    code == 429 || code == 502 || code == 503 || code == 504
}

/// What a status asks for. A success is one whatever its code.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == answered(success, code)))]
pub(crate) fn answer_of(success: bool, code: u16) -> Answered {
    if success { return Answered::Taken; }
    if is_retried(code) { Answered::Later } else { Answered::Refused }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == backoff(attempt)))]
pub(crate) fn backoff_seconds(attempt: u32) -> u64 {
    match attempt {
        0 => 1,
        1 => 2,
        2 => 4,
        3 => 8,
        _ => 16,
    }
}

/// How long to wait after an attempt. What the endpoint states goes before the backoff, and the deadline of the delivery
/// bounds both.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == waits(attempt, stated)))]
pub(crate) fn wait_seconds(attempt: u32, stated: Option<u64>) -> u64 {
    match stated {
        Some(seconds) => seconds,
        None => backoff_seconds(attempt),
    }
}

/// Whether no attempt follows, so that a wait would delay only the refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> attempt + 1 >= 5))]
pub(crate) fn is_last(attempt: u32) -> bool {
    attempt >= ATTEMPTS - 1
}

/// The memory that decoding an answer of at most `limit` bytes may take.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires limit * 32 <= usize::MAX,
    ensures out == limit * 32,
))]
pub(crate) fn decode_room(limit: usize) -> usize {
    limit * 32
}

/// Whether an answer has no body, which says that the endpoint left nothing out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> length == 0))]
pub(crate) fn is_silent(length: usize) -> bool {
    length == 0
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_transient_status_is_sent_again() {
        assert_eq!(answer_of(true, 200), Answered::Taken);
        for code in [429, 502, 503, 504] { assert_eq!(answer_of(false, code), Answered::Later); }
        for code in [400, 401, 428, 500, 501, 505] { assert_eq!(answer_of(false, code), Answered::Refused); }
    }

    #[test]
    fn each_wait_doubles_unless_the_endpoint_states_one() {
        for attempt in 0..ATTEMPTS { assert_eq!(wait_seconds(attempt, None), 1 << attempt); }
        assert_eq!(wait_seconds(3, Some(0)), 0);
        assert_eq!((0..ATTEMPTS).filter(|attempt| is_last(*attempt)).collect::<Vec<_>>(), [4]);
    }
}
