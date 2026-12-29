//! Whether a transaction committed, and at which key. Verus area `session_values`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::diagnostic::RetainedAnomaly;
use rtdb_storage_encoding::{coord::DatabaseId, position::{TransactionKey, TxId}};

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SubmittedTx<E = RetainedAnomaly> {
    pub database: DatabaseId,
    /// The writer decides a session's write before the submission returns.
    pub result: TransactionResult<E>,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TransactionResult<E = RetainedAnomaly> { Committed { tx_key: TransactionKey }, Aborted { tx_key: TransactionKey, error: Option<E> } }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E> SubmittedTx<E> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match self.result {
        TransactionResult::Committed { tx_key } => out == tx_key.tx_id,
        TransactionResult::Aborted { tx_key, .. } => out == tx_key.tx_id,
    }))]
    pub fn tx_id(&self) -> TxId { self.result.tx_key().tx_id }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E> TransactionResult<E> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *self {
        TransactionResult::Committed { tx_key } => out == tx_key,
        TransactionResult::Aborted { tx_key, .. } => out == tx_key,
    }))]
    pub fn tx_key(&self) -> TransactionKey {
        match self {
            Self::Committed { tx_key } => *tx_key,
            Self::Aborted { tx_key, .. } => *tx_key,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self is Committed)))]
    pub fn committed(&self) -> bool { matches!(self, Self::Committed { .. }) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *self {
        TransactionResult::Committed { .. } => out is None,
        TransactionResult::Aborted { error, .. } => out == match error {
            Some(reason) => Some(&reason),
            None => None,
        },
    }))]
    pub(crate) fn retained_error(&self) -> Option<&E> {
        match self {
            Self::Committed { .. } => None,
            Self::Aborted { error, .. } => error.as_ref(),
        }
    }
}

#[cfg(test)]
#[test]
fn the_submitted_id_survives_commit_and_abort() {
    use rtdb_value::timestamp::Timestamp;

    let tx_key = TransactionKey { tx_id: TxId(i64::MAX), system_time: Timestamp(11) };
    for result in [TransactionResult::<RetainedAnomaly>::Committed { tx_key }, TransactionResult::Aborted { tx_key, error: None }] {
        let submitted = SubmittedTx { database: DatabaseId([6; 16]), result };
        assert_eq!(submitted.tx_id(), tx_key.tx_id);
    }
}
