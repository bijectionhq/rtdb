//! Whether a transaction committed, and at which key. Verus area `session_values`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_format::diagnostic::RetainedAnomaly;
use rtdb_value::{coord::DatabaseId, position::TransactionKey};

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SubmittedTx {
    pub database: DatabaseId,
    /// The writer decides a session's write before the submission returns.
    pub result: TransactionResult,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TransactionResult { Committed { tx_key: TransactionKey }, Aborted { tx_key: TransactionKey, error: Option<RetainedAnomaly> } }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TransactionResult {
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
    pub(crate) fn retained_error(&self) -> Option<&RetainedAnomaly> {
        match self {
            Self::Committed { .. } => None,
            Self::Aborted { error, .. } => error.as_ref(),
        }
    }
}
