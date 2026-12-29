//! What a commit of a session did. Verus area `session_values`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_tx_contract::{diagnostic::RetainedAnomaly, transaction_result::{SubmittedTx, TransactionResult}};

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CommitResult<E = RetainedAnomaly> { NoTransaction, Submitted(SubmittedTx<E>), Executed(TransactionResult<E>) }

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: session_admission = RTDB.Query.ExplicitSession.commitAccepted
pub(super) open spec fn commit_accepted(decided: Option<bool>) -> bool {
    decided != Some(false)
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E> CommitResult<E> {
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

    /// An idle commit succeeds without a write. Both submission modes report the exact aborted result.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> commit_accepted(match self {
            CommitResult::NoTransaction => None,
            CommitResult::Executed(tx) => Some(tx is Committed),
            CommitResult::Submitted(sent) => Some(sent.result is Committed),
        }),
        out matches Ok(accepted) ==> accepted == self,
        out matches Err(tx) ==> (tx is Aborted) && (match self {
            CommitResult::NoTransaction => false,
            CommitResult::Executed(result) => tx == result,
            CommitResult::Submitted(sent) => tx == sent.result,
        }),
    ))]
    pub(super) fn check_outcome(self) -> Result<Self, TransactionResult<E>> {
        if self.committed() { return Ok(self); }
        match self {
            Self::NoTransaction => Ok(Self::NoTransaction),
            Self::Executed(tx) => Err(tx),
            Self::Submitted(sent) => Err(sent.result),
        }
    }
}

#[cfg(test)]
#[test]
fn idle_commits_succeed_and_both_submission_modes_preserve_the_writer_outcome() {
    use rtdb_storage_encoding::{coord::DatabaseId, position::{TransactionKey, TxId}};
    use rtdb_value::timestamp::Timestamp;
    let tx_key = TransactionKey { tx_id: TxId(7), system_time: Timestamp(11) };
    let submitted = |result| CommitResult::Submitted(SubmittedTx { database: DatabaseId([6; 16]), result });
    assert!(matches!(CommitResult::NoTransaction.check_outcome(), Ok(CommitResult::NoTransaction)));
    let aborted = TransactionResult::Aborted { tx_key, error: None };
    for result in [submitted(aborted.clone()), CommitResult::Executed(aborted.clone())] {
        assert_eq!(result.check_outcome().unwrap_err(), aborted);
    }
    let committed = TransactionResult::Committed { tx_key };
    assert!(matches!(CommitResult::Executed(committed.clone()).check_outcome(),
        Ok(CommitResult::Executed(tx)) if tx == committed));
    assert!(matches!(submitted(committed.clone()).check_outcome(),
        Ok(CommitResult::Submitted(sent)) if sent.result == committed && sent.database == DatabaseId([6; 16])));
}
