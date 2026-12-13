//! The receipt extension and adapter replay route of a placed database.

use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::head::HeadState;
use rtdb_format::log_record::shard::ShardId;
use rtdb_shard_proof::XactOpening;
use rtdb_tx::transact::{AlignedReceiptReplay, Receipt, ReceiptReplay, ReceiptRoute, TransactState};
use rtdb_value::{error::Result, id::Place};

pub(crate) struct PlacedReceiptReplay;

impl ReceiptReplay for PlacedReceiptReplay {
    fn route(&self, head: &HeadState, receipt: &Receipt, anchor: Place) -> Result<ReceiptRoute> {
        if !head.meta.placed() {
            return AlignedReceiptReplay.route(head, receipt, anchor);
        }
        let coordinator = open_xact_receipt(receipt)?.map(|opening| ShardId(opening.coordinator));
        let anchor_owner = self.owner(head, anchor.anchor_cell());
        Ok(ReceiptRoute { anchor_owner, coordinator })
    }

    fn rechecks_binding_predecessor(&self, receipt: &Receipt) -> Result<bool> {
        Ok(open_xact_receipt(receipt)?.is_some())
    }

    fn owner(&self, head: &HeadState, cell: rtdb_value::cell::Cell) -> ShardId {
        head.meta.shard_placement().owner(cell).shard
    }

    fn block_holder(&self, head: &HeadState, holder: ShardId) -> ShardId {
        head.meta.placed_decide().block_holder(holder)
    }

    fn prepared(&self, head: &HeadState) -> bool {
        !head.meta.shard_placement().is_absent()
    }
}

pub(crate) fn placed_state(head: HeadState, memory: Arc<MemoryBudget>) -> TransactState {
    TransactState::new(head, memory).with_receipt_replay(&PlacedReceiptReplay)
}

pub(crate) fn install_xact_opening(receipt: &mut Receipt, opening: XactOpening) -> Result<()> {
    receipt.extension = Some(opening.retained_bytes(receipt.basis.position())?);
    Ok(())
}

pub(crate) fn open_xact_receipt(receipt: &Receipt) -> Result<Option<XactOpening>> {
    receipt.extension.as_deref().map(|bytes| XactOpening::from_retained(bytes, receipt.basis.position())).transpose()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::write::placement::HeadFold;
    use rtdb_format::log_record::shard::PlaceRange;
    use rtdb_shard_proof::record::ShardRecord;
    use rtdb_tx::transaction_api::settlement::Outcome;
    use rtdb_value::{coord::Cut, timestamp::Timestamp};

    #[tokio::test]
    async fn an_opening_free_placed_receipt_routes_to_its_anchor_owner() {
        let database = crate::test_support::DATABASE;
        let cell = crate::test_support::Cell::new();
        cell.create(database).await;
        let writer = cell.writer(database, 1).await;
        let head = writer.head();
        let receipt = Receipt {
            key: b"anchor".to_vec(), basis: Cut::new(database.into_bytes(), 7), system_time: Timestamp(10),
            outcome: Outcome::Then, replayed: false, erasure: None, adapter: None,
            reservation_guard: None, extension: None, cancelled_deadlines: Vec::new(), not_after: None,
        };
        let anchor = Place::At([0x50, 0, 0, 0]);
        assert_eq!(AlignedReceiptReplay.route(&head, &receipt, anchor).unwrap().anchor_owner, ShardId::HOME);
        let meta = rtdb_fold_persisted::catalog::roots::admit_placed_birth(&head.meta).unwrap();
        let meta = meta.fold_shard_record(&ShardRecord::Place {
            places: vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x60, 0, 0, 0]) }],
            shard: ShardId(1), epoch: 1, seat: None,
        }, 3).unwrap();
        let head = head.with_meta(Arc::new(meta));
        let route = PlacedReceiptReplay.route(&head, &receipt, anchor).unwrap();
        assert_eq!(route.anchor_owner, ShardId(1));
        assert_eq!(route.coordinator, None);
        assert!(!PlacedReceiptReplay.rechecks_binding_predecessor(&receipt).unwrap());
        let mut receipt = receipt;
        let bad = XactOpening { version: 8, coordinator: 1, participants: vec![0, 1] };
        assert!(install_xact_opening(&mut receipt, bad).is_err());
        assert!(receipt.extension.is_none());
        let good = XactOpening { version: 7, coordinator: 1, participants: vec![0, 1] };
        install_xact_opening(&mut receipt, good).unwrap();
        assert_eq!(PlacedReceiptReplay.route(&head, &receipt, anchor).unwrap().coordinator, Some(ShardId(1)));
        assert!(PlacedReceiptReplay.rechecks_binding_predecessor(&receipt).unwrap());
        assert_eq!(AlignedReceiptReplay.rechecks_binding_predecessor(&receipt).unwrap_err().code,
            rtdb_format::errors::RECORD_EXTENSION_UNSUPPORTED);
        receipt.basis = Cut::new(database.into_bytes(), 8);
        assert!(PlacedReceiptReplay.rechecks_binding_predecessor(&receipt).is_err());
    }
}
