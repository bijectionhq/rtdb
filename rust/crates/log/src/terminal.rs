//! TERM-v1: how RTDB's ends of a database are written to Logkeeper's head. A seal of
//! unknown outcome is settled by Logkeeper's `Next::settle_unknown` and the selected Terminal control
//! (`cell::lifecycle::pool_heads::seal_end`), never by reading an identical memo back.
//!
//! Only a drop carries an empty memo. A `seal_terminal` decision carries a
//! [`TerminalMemo`](crate::terminal_memo::TerminalMemo), whose encoding is never empty, and a split carries [`SPLIT_MEMO`], so
//! neither ever reads as a drop. [`crate::ended::head_end`] reads the ends back.

use bytes::Bytes;
use logkeeper_contract::{Ending, Head, HeadVersion, LossEvidence, Lsn, Next, SealSettlement, Versioned};
use rtdb_value::format_tag;

use crate::{
    proven_root::RootedCheckpoint, succession::{SplitChild, Succession, Successor}, terminal_memo::NonEmptyMemo,
};

/// The memo of a split. The annex of the same write names the children, and a reader without that annex still sees a decision.
pub(crate) const SPLIT_MEMO: &[u8] = format_tag::named(b"rtdb/split-end/v1\0");

/// The end that a database takes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LogEnding {
    /// The database is dropped at the cut of its parked head.
    Drop { through: Lsn },
    /// A `seal_terminal` decision in favour of one successor, at the observed end.
    Decision { expected_end: Lsn, memo: NonEmptyMemo },
    /// Between two and [`crate::succession::MAX_SPLIT_SUCCESSORS`] children, each named once.
    Split { expected_end: Lsn, children: Vec<SplitChild> },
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
            Self::Split { expected_end, children } =>
                (Ending::Closed { expected_end, memo: Bytes::from_static(SPLIT_MEMO) }, Some(Succession::Split { children })),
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
    use logkeeper_contract::MAX_TERMINAL_MEMO;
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

    fn children(ids: &[u128]) -> Vec<SplitChild> {
        ids.iter().map(|db| SplitChild { successor: successor(*db), filter: [5; 32] }).collect()
    }

    #[test]
    fn a_split_names_its_children_and_its_memo_reads_as_neither_a_drop_nor_a_decision() {
        let split = LogEnding::Split { expected_end: Lsn(4), children: children(&[2, 3]) };
        let (Ending::Closed { expected_end: Lsn(4), memo }, Some(succession)) = split.into_ending() else {
            panic!("a split closes the log at its end and names successors")
        };
        assert_eq!(succession, Succession::Split { children: children(&[2, 3]) });
        assert!(!memo.is_empty() && memo.len() <= MAX_TERMINAL_MEMO);
        assert_eq!(TerminalMemo::decode(&memo), None);
    }

    #[test]
    fn an_end_of_unknown_outcome_landed_only_where_the_head_ended_the_same_way() {
        use crate::ended::fixtures::{closed, split};

        let settled = |ending: LogEnding, head: &Versioned<Head>| ending.settle_unknown(HeadVersion(4), head, HeadVersion(4));
        let split_into = |ids: &[u128]| LogEnding::Split { expected_end: Lsn(3), children: children(ids) };
        let dropped = closed(b"");
        assert_eq!(settled(LogEnding::Drop { through: Lsn(3) }, &dropped), SealSettlement::Landed);
        assert_eq!(settled(LogEnding::Drop { through: Lsn(2) }, &dropped), SealSettlement::Moved);
        assert_eq!(settled(LogEnding::Decision { expected_end: Lsn(3), memo: memo().encode() }, &dropped), SealSettlement::Moved);
        assert_eq!(settled(split_into(&[2, 3]), &dropped), SealSettlement::Moved);
        assert_eq!(settled(split_into(&[2, 3]), &split(&[2, 3])), SealSettlement::Landed);
        assert_eq!(settled(split_into(&[2, 4]), &split(&[2, 3])), SealSettlement::Landed, "only the evidence tells two splits apart");
        assert_eq!(settled(LogEnding::Drop { through: Lsn(3) }, &split(&[2, 3])), SealSettlement::Moved);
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
