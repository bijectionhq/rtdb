//! TERM-v1: how RTDB's `seal_terminal` decision and its database drop are written to Logkeeper's head, and how what the
//! head then records is read back.
//!
//! Both end the head with `Ending::Terminal`. A drop carries an empty memo; a `seal_terminal` decision carries a
//! [`TerminalMemo`], whose encoding is never empty, so no decision ever reads as a drop.

use bytes::Bytes;
use logkeeper_contract::{EndCause, Ending, Head, Lsn, MAX_TERMINAL_MEMO, Next, Refusal, Versioned};
use uuid::Uuid;

/// The memo layout this build writes: `version ‖ successor id (16) ‖ capture digest (32)`. Ids and digests only.
pub const MEMO_VERSION: u8 = 1;

const MEMO_LEN: usize = 1 + 16 + 32;

const _: () = assert!(MEMO_LEN <= MAX_TERMINAL_MEMO);

/// A `seal_terminal` decision as the head records it: the successor the database is sealed in favour of, and the digest
/// the caller bound into the decision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TerminalMemo {
    pub successor: Uuid,
    pub capture_digest: [u8; 32],
}

/// A memo's bytes, which always lead with their version byte: built only by [`TerminalMemo::encode`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NonEmptyMemo(Bytes);

impl NonEmptyMemo {
    pub fn bytes(&self) -> &Bytes { &self.0 }
}

impl TerminalMemo {
    pub fn encode(&self) -> NonEmptyMemo {
        let mut bytes = Vec::with_capacity(MEMO_LEN);
        bytes.push(MEMO_VERSION);
        bytes.extend_from_slice(self.successor.as_bytes());
        bytes.extend_from_slice(&self.capture_digest);
        NonEmptyMemo(Bytes::from(bytes))
    }

    /// `None` for an empty memo (a drop's), another version, or another length.
    pub fn decode(memo: &[u8]) -> Option<Self> {
        let (&MEMO_VERSION, rest) = memo.split_first()? else { return None };
        if rest.len() != MEMO_LEN - 1 {
            return None;
        }
        let successor = Uuid::from_slice(&rest[..16]).ok()?;
        let capture_digest = rest[16..].try_into().ok()?;
        Some(Self { successor, capture_digest })
    }
}

/// The seal of a `seal_terminal` decision at the database's observed end.
pub fn decision(expected_end: Lsn, memo: NonEmptyMemo) -> Ending {
    Ending::Terminal { expected_end, memo: memo.0 }
}

/// The seal of a database drop from its parked head at `through`.
pub fn drop_seal(through: Lsn) -> Next {
    Next::End(Ending::Terminal { expected_end: through, memo: Bytes::new() })
}

/// What a head records about the database's terminal end.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Recorded {
    /// Not ended.
    Open,
    /// Dropped: a terminal end with an empty memo.
    Dropped { end: Lsn },
    /// A `seal_terminal` decision this build reads.
    Decided { memo: TerminalMemo, end: Lsn },
    /// Ended by a pool move or a declared loss, or by a decision whose memo this build does not read.
    OtherEnd,
}

pub fn recorded(head: &Head) -> Recorded {
    match head {
        Head::Hot { .. } | Head::Cold { .. } => Recorded::Open,
        Head::End { end, cause: EndCause::Terminal { memo, .. }, .. } if memo.is_empty() => Recorded::Dropped { end: *end },
        Head::End { end, cause: EndCause::Terminal { memo, .. }, .. } => match TerminalMemo::decode(memo) {
            Some(memo) => Recorded::Decided { memo, end: *end },
            None => Recorded::OtherEnd,
        },
        Head::End { .. } => Recorded::OtherEnd,
    }
}

/// How a `seal_terminal` refused by Logkeeper answers, before any retry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Answer {
    /// The head records this decision: it was ours, or an identical one stands.
    Sealed { end: Lsn },
    /// The database's head is not the expected cut: `position` is where it is.
    HeadMoved { position: Lsn },
    /// Another decision stands.
    Terminal { successor: Uuid, end: Lsn },
    /// The database was dropped, moved or lost: no decision can be taken.
    Gone,
    /// The head moved to a version the seal did not expect and is still open: re-read and decide again.
    Redecide { current: Box<Versioned<Head>> },
}

/// The answer to a decision whose seal Logkeeper refused with `refusal`.
pub fn refused(memo: &TerminalMemo, refusal: Refusal) -> Option<Answer> {
    match refusal {
        Refusal::EndMismatch { actual } => Some(Answer::HeadMoved { position: actual }),
        Refusal::HeadMoved { current } | Refusal::Ended { current } => Some(match recorded(&current.value) {
            Recorded::Decided { memo: stands, end } if stands == *memo => Answer::Sealed { end },
            Recorded::Decided { memo: stands, end } => Answer::Terminal { successor: stands.successor, end },
            Recorded::Dropped { .. } | Recorded::OtherEnd => Answer::Gone,
            Recorded::Open => Answer::Redecide { current },
        }),
        _ => None,
    }
}

/// What a head read after a seal of unknown outcome says about this decision: settled ([`Ending::settled_by`]), another
/// decision, or nothing yet.
pub fn replayed(memo: &TerminalMemo, expected_end: Lsn, head: &Head) -> Option<Answer> {
    if decision(expected_end, memo.encode()).settled_by(head) {
        return Some(Answer::Sealed { end: expected_end });
    }
    match recorded(head) {
        Recorded::Decided { memo: stands, end } if stands == *memo => Some(Answer::Sealed { end }),
        Recorded::Decided { memo: stands, end } => Some(Answer::Terminal { successor: stands.successor, end }),
        Recorded::Dropped { .. } | Recorded::OtherEnd => Some(Answer::Gone),
        Recorded::Open => None,
    }
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::{EMPTY_CHAIN, HeadVersion, PoolId, RootBasis};

    use super::*;

    fn memo() -> TerminalMemo {
        TerminalMemo { successor: Uuid::from_u128(9), capture_digest: [7; 32] }
    }

    fn ended(memo: Bytes, end: u64) -> Head {
        Head::End {
            end: Lsn(end), root: None, chain: EMPTY_CHAIN, basis: RootBasis::Empty,
            cause: EndCause::Terminal { last: None, memo }, last_masking: Lsn(0),
        }
    }

    #[test]
    fn a_seal_terminal_memo_is_never_empty_and_never_reads_as_a_drop() {
        for successor in [Uuid::nil(), Uuid::from_u128(u128::MAX)] {
            for capture_digest in [[0; 32], [0xff; 32]] {
                let memo = TerminalMemo { successor, capture_digest };
                let bytes = memo.encode();
                assert!(!bytes.bytes().is_empty());
                assert!(bytes.bytes().len() <= MAX_TERMINAL_MEMO);
                assert_eq!(bytes.bytes()[0], MEMO_VERSION);
                assert_eq!(TerminalMemo::decode(bytes.bytes()), Some(memo));
                assert_eq!(recorded(&ended(bytes.bytes().clone(), 4)), Recorded::Decided { memo, end: Lsn(4) });
            }
        }
        assert_eq!(recorded(&ended(Bytes::new(), 4)), Recorded::Dropped { end: Lsn(4) });
        let Next::End(Ending::Terminal { memo, .. }) = drop_seal(Lsn(4)) else { panic!("a drop is a terminal end") };
        assert!(memo.is_empty());
    }

    #[test]
    fn a_memo_of_another_version_or_length_is_not_read() {
        let bytes = memo().encode();
        let mut other = bytes.bytes().to_vec();
        other[0] = MEMO_VERSION + 1;
        assert_eq!(TerminalMemo::decode(&other), None);
        assert_eq!(TerminalMemo::decode(&bytes.bytes()[..MEMO_LEN - 1]), None);
        assert_eq!(recorded(&ended(Bytes::from(other), 4)), Recorded::OtherEnd);
    }

    #[test]
    fn an_end_mismatch_is_head_moved_and_another_decision_is_terminal() {
        assert_eq!(refused(&memo(), Refusal::EndMismatch { actual: Lsn(5) }), Some(Answer::HeadMoved { position: Lsn(5) }));
        let other = TerminalMemo { successor: Uuid::from_u128(10), ..memo() };
        let current = Box::new(Versioned { value: ended(other.encode().bytes().clone(), 4), version: HeadVersion(3) });
        assert_eq!(refused(&memo(), Refusal::Ended { current: current.clone() }),
            Some(Answer::Terminal { successor: other.successor, end: Lsn(4) }));
        assert_eq!(refused(&memo(), Refusal::HeadMoved { current }), Some(Answer::Terminal { successor: other.successor, end: Lsn(4) }));
        let same = Box::new(Versioned { value: ended(memo().encode().bytes().clone(), 4), version: HeadVersion(3) });
        assert_eq!(refused(&memo(), Refusal::Ended { current: same }), Some(Answer::Sealed { end: Lsn(4) }));
        let dropped = Box::new(Versioned { value: ended(Bytes::new(), 4), version: HeadVersion(3) });
        assert_eq!(refused(&memo(), Refusal::Ended { current: dropped }), Some(Answer::Gone));
        let moved = Head::End {
            end: Lsn(4), root: None, chain: EMPTY_CHAIN, basis: RootBasis::Empty,
            cause: EndCause::Moved { to: (PoolId::new("other").unwrap(), logkeeper_contract::DbId(1)) }, last_masking: Lsn(0),
        };
        assert_eq!(refused(&memo(), Refusal::Ended { current: Box::new(Versioned { value: moved, version: HeadVersion(3) }) }),
            Some(Answer::Gone));
        assert_eq!(refused(&memo(), Refusal::Busy), None);
    }

    #[test]
    fn a_replay_after_an_unknown_seal_settles_only_on_this_decision() {
        assert_eq!(replayed(&memo(), Lsn(4), &ended(memo().encode().bytes().clone(), 4)), Some(Answer::Sealed { end: Lsn(4) }));
        let cold = Head::Cold {
            root: Bytes::from_static(b"r"), through: Lsn(4), chain: EMPTY_CHAIN, basis: RootBasis::Empty, last_masking: Lsn(0),
        };
        assert_eq!(replayed(&memo(), Lsn(4), &cold), None);
        assert_eq!(replayed(&memo(), Lsn(4), &ended(Bytes::new(), 4)), Some(Answer::Gone));
    }
}
