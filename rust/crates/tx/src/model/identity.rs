//! Compare a speculative decision with the receipt and live-index write.
//! Positions on the version line are unsigned, while transaction ids are signed.

#![allow(unexpected_cfgs)]

use rtdb_value::{
    coord::TimedCut,
    position::TransactionKey,
    retry_identity::{RetryIdentity, same_slot},
};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A transaction's identity is the retry word within its optional receipt namespace.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord))]
pub struct TxKey {
    pub namespace: Option<[u8; 32]>,
    pub key: RetryIdentity,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn agrees(cut: TimedCut, receipt: TimedCut, write: TransactionKey) -> bool {
        &&& cut == receipt
        &&& cut.basis.version.0 as int == write.tx_id.0 as int
        &&& cut.system_time == write.system_time
    }
}

/// Check the complete timed cut before converting the version. An unequal
/// receipt is a mismatch even if the expected version also exceeds i64.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == Some(true)) == agrees(cut, receipt, write),
    out.is_none() == (cut == receipt && cut.basis.version.0 > i64::MAX),
))]
pub(crate) fn matches_cut(cut: TimedCut, receipt: TimedCut, write: TransactionKey) -> Option<bool> {
    if !receipt.basis.is_at(cut.basis.database_id(), cut.basis.position())
        || cut.system_time.0 != receipt.system_time.0
    {
        return Some(false);
    }
    let expected = cut.basis.version().transaction_key(cut.system_time)?;
    Some(expected.tx_id.0 == write.tx_id.0 && expected.system_time.0 == write.system_time.0)
}

impl TxKey {
    /// The caller still owns its staged decision only at this exact cut,
    /// with the same transaction key, receipt slot and original replay bit.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (!request_only && agrees(cut, receipt, write)
            && self.namespace == namespace && self.key.wire() == key.wire()),
    ))]
    pub fn matches_staged(
        &self, cut: TimedCut, write: TransactionKey, receipt: TimedCut,
        key: &RetryIdentity, namespace: Option<[u8; 32]>, request_only: bool,
    ) -> bool {
        !request_only && matches_cut(cut, receipt, write) == Some(true)
            && same_slot(self.key.as_bytes(), self.namespace, key.as_bytes(), namespace)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::{coord::Cut, timestamp::Timestamp};

    #[test]
    fn staged_cut_distinguishes_overflow_from_a_different_receipt() {
        let at = |p| TimedCut { basis: Cut::new([1; 16], p), system_time: Timestamp(i64::MAX) };
        let last = at(i64::MAX as u64);
        let write = last.basis.version().transaction_key(last.system_time).unwrap();
        assert_eq!(matches_cut(last, last, write), Some(true));
        let next = at(i64::MAX as u64 + 1);
        assert_eq!(matches_cut(next, next, write), None);
        assert_eq!(matches_cut(next, last, write), Some(false));
        let other = TimedCut { system_time: Timestamp(0), ..next };
        assert_eq!(matches_cut(next, other, write), Some(false));
        assert_eq!(matches_cut(last, last, TransactionKey { system_time: Timestamp(0), ..write }), Some(false));
    }

    #[test]
    fn a_replay_and_an_unscoped_decision_cannot_own_a_pending_scoped_write() {
        let cut = TimedCut { basis: Cut::new([4; 16], 9), system_time: Timestamp(i64::MIN) };
        let write = cut.basis.version().transaction_key(cut.system_time).unwrap();
        let scoped = TxKey { namespace: Some([0; 32]), key: RetryIdentity::perpetual([7; 16]).unwrap() };
        assert!(scoped.matches_staged(cut, write, cut, &scoped.key, scoped.namespace, false));
        assert!(!scoped.matches_staged(cut, write, cut, &scoped.key, scoped.namespace, true));
        assert!(!scoped.matches_staged(cut, write, cut, &scoped.key, None, false));
    }
}
