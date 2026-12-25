//! What a commit of a session did. Verus area `session_values`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_tx::transaction_result::{SubmittedTx, TransactionResult};

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CommitResult { NoTransaction, Submitted(SubmittedTx), Executed(TransactionResult) }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CommitResult {
    /// Whether the writer committed a transaction.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *self {
        CommitResult::NoTransaction => !out,
        CommitResult::Submitted(submitted) => out == (submitted.result is Committed),
        CommitResult::Executed(result) => out == (result is Committed),
    }))]
    pub fn committed(&self) -> bool {
        match self {
            Self::NoTransaction => false,
            Self::Executed(result) => result.committed(),
            Self::Submitted(submitted) => submitted.result.committed(),
        }
    }
}
