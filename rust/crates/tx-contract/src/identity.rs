//! Compare a speculative decision with the receipt and live-index write.
//! Positions on the version line are unsigned, while transaction ids are signed.

#![allow(unexpected_cfgs)]

use super::receipt::Receipt;
use {rtdb_storage_encoding::{coord::{TimedCut, Version}, position::{TransactionKey, same_tx_basis}}, rtdb_domain::retry_identity::{RetryIdentity, same_slot}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A transaction's identity is the retry word within its optional receipt namespace.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct TxKey {
    pub namespace: Option<[u8; 32]>,
    pub key: RetryIdentity,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
impl Clone for TxKey {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.deep_view() == self.deep_view(),
        (out.key is Perpetual) == (self.key is Perpetual),
    ))]
    fn clone(&self) -> Self {
        Self { namespace: self.namespace, key: self.key.clone() }
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn agrees(cut: TimedCut, receipt: TimedCut, write: TransactionKey) -> bool {
        &&& cut == receipt
        &&& cut.basis.version.0 as int == write.tx_id.0 as int
        &&& cut.system_time == write.system_time
    }

    impl TxKey {
        pub open spec fn owns<R, G>(
            &self, cut: TimedCut, write: TransactionKey, receipt: Receipt<R, G>, namespace: Option<[u8; 32]>,
        ) -> bool {
            &&& !receipt.request_local()
            &&& agrees(cut, TimedCut { basis: receipt.basis, system_time: receipt.system_time }, write)
            &&& self.namespace == namespace
            &&& self.key.wire() == receipt.key.wire()
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (cut == receipt)))]
fn same_cut(cut: TimedCut, receipt: TimedCut) -> bool {
    receipt.basis.is_at(cut.basis.database_id(), cut.basis.position())
        && cut.system_time.0 == receipt.system_time.0
}

impl<R, G> Receipt<R, G> {
    /// A replay frame carries the staged batch and metadata. The receipt
    /// already supplies the complete cut once both predecessors agree.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if staged.basis == self.basis && staged.system_time == self.system_time && previous == expected {
            Some(self.basis.version)
        } else { None },
    ))]
    pub fn promotion_version(
        &self, staged: TimedCut, previous: Option<TransactionKey>, expected: Option<TransactionKey>,
    ) -> Option<Version> {
        if !same_tx_basis(previous, expected) || !same_cut(staged, self.timed_cut()) { return None; }
        Some(self.basis.version())
    }
}

/// Check the complete timed cut before converting the version. An unequal
/// receipt is a mismatch even if the expected version also exceeds i64.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == Some(true)) == agrees(cut, receipt, write),
    out.is_none() == (cut == receipt && cut.basis.version.0 > i64::MAX),
))]
pub fn matches_cut(cut: TimedCut, receipt: TimedCut, write: TransactionKey) -> Option<bool> {
    if !same_cut(cut, receipt) { return Some(false); }
    let expected = rtdb_storage_encoding::position::TransactionKey::from_version(cut.basis.version(), cut.system_time)?;
    Some(expected.tx_id.0 == write.tx_id.0 && expected.system_time.0 == write.system_time.0)
}

impl TxKey {
    /// The caller still owns its staged decision only at this exact cut,
    /// with the same transaction key, receipt slot and original evidence.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.owns(cut, write, *receipt, namespace)))]
    pub fn matches_staged<R, G>(
        &self, cut: TimedCut, write: TransactionKey, receipt: &Receipt<R, G>, namespace: Option<[u8; 32]>,
    ) -> bool {
        !receipt.is_request_local() && matches_cut(cut, receipt.timed_cut(), write) == Some(true)
            && same_slot(self.key.as_bytes(), self.namespace, receipt.key.as_bytes(), namespace)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage_encoding::coord::Cut;
    use rtdb_value::timestamp::Timestamp;

    #[test]
    fn staged_cut_distinguishes_overflow_from_a_different_receipt() {
        let at = |p| TimedCut { basis: Cut::new([1; 16], p), system_time: Timestamp(i64::MAX) };
        let last = at(i64::MAX as u64);
        let write = rtdb_storage_encoding::position::TransactionKey::from_version(last.basis.version(), last.system_time).unwrap();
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
        let write = rtdb_storage_encoding::position::TransactionKey::from_version(cut.basis.version(), cut.system_time).unwrap();
        let scoped = TxKey { namespace: Some([0; 32]), key: RetryIdentity::perpetual([7; 16]).unwrap() };
        let fresh: Receipt = Receipt {
            key: scoped.key.clone(), basis: cut.basis, system_time: cut.system_time,
            outcome: crate::transaction_api::settlement::Outcome::Then, replayed: false,
            erasure: None, adapter: None, reservation_guard: None,
            decision: None, 
        };
        assert!(scoped.matches_staged(cut, write, &fresh, scoped.namespace));
        assert!(!scoped.matches_staged(cut, write, &fresh, None));
        assert!(!scoped.matches_staged(cut, write, &fresh.into_replay(), scoped.namespace));
    }
}
