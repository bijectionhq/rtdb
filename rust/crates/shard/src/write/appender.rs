//! Seals the continuing frames the owner appender orders.

use logkeeper_contract::{Lsn, SegmentId};
use rtdb_format::log_record::ContinuingRecord;
use rtdb_shard_proof::record::PlacedRecord as Record;
use rtdb_history::frame_header::{FrameCoordinates, FrameHeader};
use rtdb_log::segment_log::{Entry, PreparedFrame, SegmentLog, commitment::SealHeader};
use rtdb_shard_proof::{PlacedCommitment, PlacedFrameHeader, PlacedTime};
use rtdb_tx::log_entry::PreparedContinuing;
use super::agreement::{ContinuingInput, prepare_continuing_entry};
use rtdb_value::{error::Result, timestamp::Timestamp};

pub(crate) async fn append_frame(
    log: &SegmentLog, segment: SegmentId, at: Lsn, coordinates: FrameCoordinates, entry: &mut Entry<Record>,
    grant_time: Option<Timestamp>, placed: bool,
) -> Result<PreparedFrame> {
    let (PreparedContinuing { payload, folds_witness, masks }, header) =
        prepare_continuing_entry(at, coordinates, entry, grant_time, placed)?;
    let plain = log.prepare_plain(at, entry.epoch, &payload, folds_witness)?;
    let address = coordinates.address(at)?;
    let encode = |digest, time, commitment| {
        let placed = PlacedFrameHeader { segment, digest, coordinates, time, commitment, placed };
        FrameHeader::decode(&placed.encode()?)
    };
    let frame = match header {
        ContinuingInput::Ordinary { time, control } => {
            let encode = |digest| encode(digest, time, control.map(PlacedCommitment::Control));
            log.seal_prepared(at, address, plain, masks, SealHeader::Continuing(&encode)).await?
        }
        ContinuingInput::Restored(fields) => {
            let encode = |digest, restore| encode(digest, PlacedTime::Untimed, Some(PlacedCommitment::Restore(restore)));
            log.seal_prepared(at, address, plain, masks, SealHeader::Restored { fields, encode: &encode }).await?
        }
    };
    entry.witnessed = frame.witnessed.clone();
    entry.coordinates = coordinates;
    Ok(frame)
}

pub(crate) struct PlacedAppender;

#[async_trait::async_trait]
impl rtdb_writer::runtime::ContinuingAppender for PlacedAppender {
    async fn append(
        &self, log: &SegmentLog, segment: SegmentId, at: Lsn, stream: FrameCoordinates, entry: &mut Entry<ContinuingRecord>,
    ) -> Result<PreparedFrame> {
        let mut placed_entry = Entry {
            record: Record::open_opaque(&entry.record)?,
            epoch: entry.epoch,
            fork: entry.fork,
            sections: entry.sections.clone(),
            witnessed: Vec::new(),
            coordinates: entry.coordinates,
        };
        let frame = append_frame(log, segment, at, stream, &mut placed_entry, None, true).await?;
        entry.witnessed = placed_entry.witnessed;
        entry.coordinates = placed_entry.coordinates;
        Ok(frame)
    }
}
