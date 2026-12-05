use std::sync::Arc;

use rtdb_fold_persisted::table_catalog::Admission;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{error::Result, timestamp::Timestamp};

pub(super) async fn apply_test_transaction(
    state: &mut rtdb_tx::transact::TransactState,
    storage: &Arc<BufferPool>,
    request: &rtdb_tx::transact::Transact,
    now: Timestamp,
    claims: &rtdb_types::rtdb_v1::ClaimSealer,
) -> Result<(rtdb_tx::transact::Receipt, bool)> {
    use rtdb_tx::transact::{Lookup, Resolved, TransactionRecord, read_until};
    use rtdb_types::transaction_api::{ROW_CUSTODY, TRANSACT_REQUIRES};

    let head = state.head();
    let position = head.cut().basis.position() + 1;
    let mut admission = Admission::read(state.memory())?;
    let keys = state.read_keys(request, None);
    let (decision, _) = read_until(head, storage, &mut admission, keys, |reads| {
        Ok(match state.resolve(request, reads, position, now, &[ROW_CUSTODY, TRANSACT_REQUIRES], claims)? {
            Resolved::NeedReads(more) => Lookup::NeedReads(more),
            decision => Lookup::Found(decision),
        })
    }).await?;
    match decision {
        Resolved::Answered(receipt) => Ok((receipt, false)),
        Resolved::Decided(append, _) => {
            let bytes = append.record().encode()?;
            let receipt = state.apply(position, TransactionRecord::decode(&bytes)?)?
                .expect("an appended fixture transaction returns a receipt");
            Ok((receipt, true))
        }
        Resolved::NeedReads(_) => unreachable!("read_until returns a completed decision"),
    }
}
