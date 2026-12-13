//! The receipt extension and adapter replay route of a placed database.

use std::{collections::BTreeSet, sync::Arc, time::Duration};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{catalog::Admission, head::HeadState};
use rtdb_format::log_record::shard::ShardId;
use rtdb_shard_proof::XactOpening;
use rtdb_tx::transact::{AlignedReceiptReplay, Receipt, ReceiptReplay, ReceiptRoute, TransactState, read_until};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{error::{Anomaly, Result}, id::Place};
use rtdb_writer::runtime::AnchoredReceipt;

pub(crate) async fn owner_receipt(
    shard: ShardId, reader: Option<&crate::ShardReader>, query: AnchoredReceipt<'_>,
    buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, retention: Duration,
) -> Result<Receipt> {
    let AnchoredReceipt { key, namespace, anchor, wanted } = query;
    let first = BTreeSet::from([TransactState::anchored_receipt_read_key(key, namespace, anchor)]);
    let not_serving = || Anomaly::from_code(rtdb_writer::errors::INCOMPLETE,
        "No writer of the shard owning the receipt's anchor place serves here").with_context("shard", shard.0.into());
    let reader = reader.ok_or_else(not_serving)?;
    reader.fresh(None).await?;
    let head = reader.head().ok_or_else(not_serving)?;
    let mut admission = Admission::read(memory)?;
    let state = placed_state(head, memory.clone()).with_adapter_receipt_retention(retention);
    read_until(state.head(), buffers, &mut admission, first,
        |set| state.anchored_tx_status(set, key, namespace, anchor, wanted)).await.map(|(receipt, _)| receipt)
}

pub(crate) struct PlacedReceiptReplay;

impl ReceiptReplay for PlacedReceiptReplay {
    fn record_facts(&self) -> &'static dyn rtdb_format::log_record::RecordFacts { &rtdb_shard_proof::PlacedRecordFacts }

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
    async fn malformed_retained_openings_refuse_on_replay_and_receipt_read() -> Result<()> {
        use rtdb_fold_persisted::catalog::Admission;
        use rtdb_format::log_record::AlignedRecordFacts;
        use rtdb_history::certificate::Invalid;
        use rtdb_shard_proof::PlacedRecordFacts;
        use rtdb_tx::transact::{Effects, GuardedWrite, Lookup, Resolved, Row, RowEffect, TransactionRecord, peer, read_until};
        use rtdb_value::id::{EntityId, TableRef};
        use rtdb_unit_store::crypt::tokens::VerifiedClaims;

        let database = crate::test_support::DATABASE;
        let cell = crate::test_support::Cell::new();
        cell.create(database).await;
        let writer = cell.writer(database, 1).await;
        let head = writer.head();
        let meta = rtdb_fold_persisted::catalog::roots::admit_placed_birth(&head.meta)?;
        let meta = meta.fold_shard_record(&ShardRecord::Place {
            places: vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x60, 0, 0, 0]) }],
            shard: ShardId(1), epoch: 1, seat: None,
        }, 3)?;
        let mut state = placed_state(head.with_meta(Arc::new(meta)), MemoryBudget::new(1 << 24));
        let before = state.cut();
        let position = before.basis.position() + 1;
        let now = Timestamp(before.system_time.0.max(0) + 1);
        let request = GuardedWrite {
            key: vec![9; 16], require: Vec::new(), window: Default::default(), guards: Vec::new(),
            then: Effects::rows(vec![RowEffect::Put {
                table: TableRef::new("public", "docs"), if_absent: false,
                rows: vec![Row { id: EntityId::Integer(1), valid: None, cells: Default::default() }],
            }]),
            otherwise: Effects::default(), requires: Vec::new(), adapter: None,
            request_digest: None, request_memory: None, anchor: Place::Home,
        };
        let mut admission = Admission::read(state.memory())?;
        let (tx, _) = read_until(state.head(), &writer.buffers(), &mut admission, state.read_keys(&request, None), |reads| {
            match state.resolve(&request, reads, position, now, &[], &VerifiedClaims::default())? {
                Resolved::NeedReads(keys) => Ok(Lookup::NeedReads(keys)),
                Resolved::Decided(plan, _) => Ok(Lookup::Found(plan.into_record())),
                _ => panic!("a new write must append"),
            }
        }).await?;
        let TransactionRecord::Tx(tx) = tx;
        let opening = XactOpening { version: position, coordinator: 1, participants: vec![0, 1] };
        let good = opening.retained_bytes(position)?;
        let mut unsorted = good.clone();
        unsorted[16..20].copy_from_slice(&1_u32.to_be_bytes());
        unsorted[20..24].copy_from_slice(&0_u32.to_be_bytes());
        let mut other_version = good.clone();
        other_version[..8].copy_from_slice(&(position + 1).to_be_bytes());
        let invalid = Invalid::Ack.anomaly().code;
        for extension in [unsorted, other_version] {
            let record = TransactionRecord::Tx(tx.clone().with_extension(Some(extension)));
            let bytes = record.encode()?;
            let record = TransactionRecord::decode(&bytes, &PlacedRecordFacts)?;
            let TransactionRecord::Tx(decoded) = &record;
            let receipt_bytes = peer::encode_receipt(decoded.receipt())?;
            assert_eq!(peer::decode_receipt(&receipt_bytes, &PlacedRecordFacts).unwrap_err().code, invalid);
            assert_eq!(peer::decode_receipt(&receipt_bytes, &AlignedRecordFacts).unwrap_err().code,
                rtdb_format::errors::RECORD_EXTENSION_UNSUPPORTED);
            assert_eq!(state.apply(position, record).unwrap_err().code, invalid);
            assert_eq!(state.cut(), before);
        }
        let valid = TransactionRecord::Tx(tx.with_extension(Some(good.clone())));
        let receipt = state.apply(position, valid)?.expect("the valid opening replays");
        let bytes = peer::encode_receipt(&receipt)?;
        assert_eq!(peer::decode_receipt(&bytes, &PlacedRecordFacts)?.extension, Some(good));
        Ok(())
    }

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
