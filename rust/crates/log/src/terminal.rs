//! TERM-v1: how RTDB's `seal_terminal` decision and its database drop are written to Logkeeper's head. A seal of
//! unknown outcome is settled by Logkeeper's `Next::settle_unknown` and the selected Terminal control
//! (`cell::lifecycle::pool_heads::seal_end`), never by reading an identical memo back.
//!
//! Both end the head with `Ending::Terminal`. A drop carries an empty memo; a `seal_terminal` decision carries a
//! [`TerminalMemo`](crate::terminal_memo::TerminalMemo), whose encoding is never empty, so no decision ever reads as a drop.

use bytes::Bytes;
use logkeeper_contract::{Ending, Lsn, Next};
use crate::terminal_memo::NonEmptyMemo;

/// The seal of a `seal_terminal` decision at the database's observed end.
pub fn decision(expected_end: Lsn, memo: NonEmptyMemo) -> Ending {
    Ending::Terminal { expected_end, memo: memo.into_bytes() }
}

/// The seal of a database drop from its parked head at `through`.
pub fn drop_seal(through: Lsn) -> Next {
    Next::End(Ending::Terminal { expected_end: through, memo: Bytes::new() })
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::MAX_TERMINAL_MEMO;
    use uuid::Uuid;

    use crate::terminal_memo::TerminalMemo;

    use super::*;

    fn memo() -> TerminalMemo {
        TerminalMemo { successor: Uuid::from_u128(9), capture_digest: [7; 32] }
    }

    #[test]
    fn a_seal_terminal_memo_is_never_empty_and_never_reads_as_a_drop() {
        for successor in [Uuid::nil(), Uuid::from_u128(u128::MAX)] {
            for capture_digest in [[0; 32], [0xff; 32]] {
                let memo = TerminalMemo { successor, capture_digest };
                let bytes = memo.encode();
                assert!(!bytes.bytes().is_empty());
                assert!(bytes.bytes().len() <= MAX_TERMINAL_MEMO);
                assert_eq!(bytes.bytes()[..], [&[1][..], successor.as_bytes(), &capture_digest].concat());
                assert_eq!(TerminalMemo::decode(bytes.bytes()), Some(memo));
            }
        }
        let Next::End(Ending::Terminal { memo, .. }) = drop_seal(Lsn(4)) else { panic!("a drop is a terminal end") };
        assert!(memo.is_empty());
    }

    #[test]
    fn a_memo_of_another_version_or_length_is_not_read() {
        let bytes = memo().encode();
        let mut other = bytes.bytes().to_vec();
        for version in (0..=u8::MAX).filter(|version| *version != 1) {
            other[0] = version;
            assert_eq!(TerminalMemo::decode(&other), None);
        }
        for end in 0..bytes.bytes().len() { assert_eq!(TerminalMemo::decode(&bytes.bytes()[..end]), None); }
        assert_eq!(TerminalMemo::decode(&[&bytes.bytes()[..], &[0]].concat()), None);
    }
}
