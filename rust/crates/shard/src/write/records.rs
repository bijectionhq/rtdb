//! Translate continuing entries at the boundary with the base log.

use logkeeper_contract::Lsn;
use rtdb_format::log_record::ContinuingRecord;
use rtdb_history::Entry as Sections;
use rtdb_log::segment_log::{Entry, SegmentLog};
use rtdb_shard_proof::record::{PlacedRecord, Share, ShareKind};
use rtdb_tx::{log_entry::{ContinuingBody, RecordLog}, transact::TransactionRecord};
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
    record: &TransactionRecord, shard: rtdb_format::log_record::shard::ShardId, kind: ShareKind,
) -> Result<Share> {
    let payload = record.carried_payload()?;
    Ok(Share { shard, kind, hold: None, payload: payload.payload, sections: payload.sections })
}

pub(crate) fn record_min_commit_ts(record: &PlacedRecord, sections: &Sections) -> Result<Option<rtdb_value::timestamp::Timestamp>> {
    rtdb_writer::writer::record_min_commit_ts(&record.encode_opaque()?, sections, &rtdb_shard_proof::PlacedRecordFacts)
}
