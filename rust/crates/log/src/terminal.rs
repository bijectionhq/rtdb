//! TERM-v1: how RTDB's ends of a database are written to Logkeeper's head. A seal of
//! unknown outcome is settled by Logkeeper's `Next::settle_unknown` and the selected Terminal control
//! (`cell::lifecycle::pool_heads::seal_end`), never by reading an identical memo back.
//!
//! Only a drop carries an empty memo. A `seal_terminal` decision carries a
//! neither ever reads as a drop. [`crate::ended::head_end`] reads the ends back.

use bytes::Bytes;
use {logkeeper_proto::{Ending, Head, LossEvidence, Next, Versioned}, logkeeper_contract::{HeadVersion, Lsn}, logkeeper_law::Settlement as SealSettlement};
use rtdb_storage_encoding::format_tag;

use crate::{
    proven_root::RootedCheckpoint, succession::{Succession, Successor}, terminal_memo::NonEmptyMemo,
};


/// The end that a database takes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LogEnding {
    /// The database is dropped at the cut of its parked head.
    Drop { through: Lsn },
    /// A `seal_terminal` decision in favour of one successor, at the observed end.
    Decision { expected_end: Lsn, memo: NonEmptyMemo },
    /// A declared loss. `durable` is the newest checkpoint, or `None` for the log's prior checkpoint or its birth.
    Lost { evidence: LossEvidence, durable: Option<RootedCheckpoint>, successor: Option<Successor> },
}

impl LogEnding {
    /// What Logkeeper is asked for, and what the annex of the same write names. The annex refuses a split that no head may end
    /// with ([`crate::head_annex::HeadAnnex::encode`]).
    pub(crate) fn into_ending(self) -> (Ending, Option<Succession>) {
        match self {
            Self::Drop { through } => (Ending::Closed { expected_end: through, memo: Bytes::new() }, None),
            Self::Decision { expected_end, memo } => (Ending::Closed { expected_end, memo: memo.into_bytes() }, None),
            Self::Lost { evidence, durable, successor } => (
                Ending::Lost { evidence, durable: durable.map(RootedCheckpoint::into_checkpoint) },
                Some(Succession::Lost { successor }),
            ),
        }
    }

    /// What a seal of this ending over `expected` left, if its outcome is unknown. `observed` is the head read after it, and
    /// `sealed_at` the version of the seal that wrote that head's state.
    ///
    /// `Landed` alone does not make the end the caller's. Logkeeper compares neither the successors nor what the end was decided
    /// on, so another caller's seal can look the same. The Terminal evidence that the head selects decides whose end it is.
    pub fn settle_unknown(&self, expected: HeadVersion, observed: &Versioned<Head>, sealed_at: HeadVersion) -> SealSettlement {
        Next::End(self.clone().into_ending().0).settle_unknown(expected, observed, sealed_at)
    }
}

#[cfg(test)]
mod tests {
    use logkeeper_proto::MAX_TERMINAL_MEMO;
    use uuid::Uuid;

    use crate::{ended::fixtures::successor, terminal_memo::TerminalMemo};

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
        assert_eq!(LogEnding::Drop { through: Lsn(4) }.into_ending(),
            (Ending::Closed { expected_end: Lsn(4), memo: Bytes::new() }, None));
    }

    #[test]
    fn a_loss_always_states_whether_a_database_continues_from_it() {
        let evidence = LossEvidence { keepers: Vec::new(), statement: Bytes::from_static(b"operator attestation") };
        for next in [None, Some(successor(2))] {
            let (ending, succession) =
                LogEnding::Lost { evidence: evidence.clone(), durable: None, successor: next.clone() }.into_ending();
            assert_eq!(ending, Ending::Lost { evidence: evidence.clone(), durable: None });
            assert_eq!(succession, Some(Succession::Lost { successor: next }));
        }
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
