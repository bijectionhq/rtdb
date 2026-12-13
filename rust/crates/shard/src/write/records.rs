//! Translate continuing entries at the boundary with the base log.

use logkeeper_contract::Lsn;
use rtdb_fold_persisted::head::HeadState;
use rtdb_format::log_record::{ContinuingRecord, RecordFacts, TransactionPayloadRef, shard::ShardId};
use rtdb_history::Entry as Sections;
use rtdb_log::segment_log::{Entry, SegmentLog};
use rtdb_shard_proof::record::{PlacedRecord, Share, ShareKind};
use rtdb_tx::{log_entry::{ContinuingBody, RecordLog, share_transaction}, transact::{ResolvedTransact, TransactionRecord}};
use rtdb_value::{coord::Version, error::Result};

pub(crate) fn decode_placed(log: &SegmentLog, at: Lsn, bytes: &[u8]) -> Result<Entry<PlacedRecord>> {
    log.decode(at, bytes)?.try_map_record(|record| PlacedRecord::open_opaque(&record))
}

pub(crate) fn encode_placed(record: &PlacedRecord, sections: &Sections) -> Result<Vec<u8>> {
    rtdb_tx::log_entry::encode_continuing(&record.encode_opaque()?, sections)
}

pub(crate) fn copied_frame(version: Version, record: &PlacedRecord, sections: &Sections) -> Result<Vec<u8>> {
    rtdb_tx::log_entry::copied_frame(version, &record.encode_opaque()?, sections)
}

pub(crate) fn decode_copied(bytes: &[u8]) -> Result<(Version, PlacedRecord, Sections)> {
    let (version, body) = rtdb_tx::log_entry::copied_parts(bytes)?;
    let (record, sections) = match rtdb_tx::log_entry::decode_continuing_body(body)? {
        ContinuingBody::Sections(sections) => (PlacedRecord::Beacon, sections),
        ContinuingBody::Reservation(edit, sections) => (PlacedRecord::Reservation(edit), sections),
        ContinuingBody::Extension(operation) => (PlacedRecord::open_opaque(&ContinuingRecord::Extension(operation))?, Sections::default()),
    };
    Ok((version, record, sections))
}

pub(crate) fn transaction_share(
    record: &TransactionRecord, shard: ShardId, kind: ShareKind,
) -> Result<Share> {
    let payload = record.carried_payload()?;
    Ok(Share { shard, kind, hold: None, payload: payload.payload, sections: payload.sections })
}

pub(crate) fn record_min_commit_ts(record: &PlacedRecord, sections: &Sections) -> Result<Option<rtdb_value::timestamp::Timestamp>> {
    rtdb_writer::writer::record_min_commit_ts(&record.encode_opaque()?, sections, &rtdb_shard_proof::PlacedRecordFacts)
}

/// The transaction shard `own` folds from a cross-shard share (SHARD-v1 §6.3 step 6), its placement read from `head`:
/// the rows its coordinator split for it, and the transaction's receipt row only where `own` owns the transaction's
/// anchor. Whether a receipt row lies elsewhere is never encoded, so each participant decides it from its own placement
/// map at the fold without re-filtering the coordinator's already-split row effects.
pub(crate) fn share_for(
    share: TransactionPayloadRef<'_>, head: &HeadState, own: ShardId,
    facts: &dyn RecordFacts,
) -> Result<TransactionRecord> {
    let TransactionRecord::Tx(tx) = share_transaction(share, facts)?;
    // A router change's receipt is each owner's, as its rows are (SHARD-v2 R57 §3): every owner answers a retry of it.
    let placement = head.meta.placed_decide();
    let elsewhere = !tx.is_router_change() && placement.owner_shard(tx.anchor().anchor_cell()) != own;
    let foreign = foreign_deadlines(&tx, head, own)?;
    Ok(TransactionRecord::Tx(tx.with_receipt_elsewhere(elsewhere).with_foreign_deadlines(foreign).with_kept_owner(own)))
}

/// The rows whose deadlines a cross-shard share's submit frame arms that `own` does not own by `head`'s placement map
/// (SHARD-v2 R12): a share carries the whole frame, so each participant arms only the deadlines of the rows it owns, at the
/// cell the row's table gives its key ([`rtdb_tx::typed::placer::declared_cell`]).
fn foreign_deadlines(
    tx: &ResolvedTransact, head: &HeadState, own: ShardId,
) -> Result<std::collections::BTreeSet<rtdb_history::row_deadline::RowAddress>> {
    use rtdb_typed::judge::BatchOutcome;

    let Some(bytes) = tx.adapter_frame() else { return Ok(Default::default()) };
    let frame = rtdb_tx::adapter::SubmitFrame::decode(bytes)?;
    let BatchOutcome::Writes { row_deadlines, .. } = frame.outcome() else { return Ok(Default::default()) };
    let placement = head.meta.placed_decide();
    let declared = tx.declared_placements();
    Ok(row_deadlines.iter().map(|edit| rtdb_history::row_deadline::RowAddress {
        table: edit.address.key.table.clone(), row_key: edit.address.key.bytes.to_vec(),
    }).filter(|row| {
        let cell = match (declared.get(&row.table), rtdb_value::place::split_key(&row.row_key)) {
            (Some(class), Some((name, _))) => {
                let keys = head.snapshot().lineage_keys();
                let place = rtdb_tx::typed::placer::place_in(keys, class, name);
                rtdb_tx::typed::placer::cell_in(keys, &row.table, place, &row.row_key)
            }
            _ => rtdb_tx::typed::placer::declared_cell(head, &row.table, &row.row_key),
        };
        placement.owner_shard(cell) != own
    }).collect())
}
