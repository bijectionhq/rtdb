//! Seals the continuing frames the owner appender orders.

use logkeeper_contract::Lsn;
use rtdb_format::log_record::Record;
use rtdb_history::frame_header::{ContinuingTime, FrameCoordinates, FrameHeader};
use rtdb_log::segment_log::{Entry, PreparedFrame, SegmentLog, commitment::SealHeader};
use rtdb_shard_proof::{PlacedCommitment, PlacedFrameHeader, PlacedTime};
use rtdb_tx::log_entry::{ContinuingInput, PreparedContinuing, prepare_continuing_entry};
use rtdb_value::{error::Result, timestamp::Timestamp};

pub(crate) async fn append_frame(
    log: &SegmentLog, at: Lsn, coordinates: FrameCoordinates, entry: &mut Entry<Record>,
    grant_time: Option<Timestamp>, placed: bool,
) -> Result<PreparedFrame> {
    let PreparedContinuing { payload, header, folds_witness, masks } =
        prepare_continuing_entry(at, coordinates, entry, grant_time, placed)?;
    let plain = log.prepare_plain(at, entry.epoch, &payload, folds_witness)?;
    let segment = log.seat().ok_or_else(rtdb_log::no_writer)?.segment().id;
    let address = coordinates.address(at)?;
    let encode = |digest, time, commitment| {
        let placed = PlacedFrameHeader { segment, digest, coordinates, time, commitment, placed };
        FrameHeader::decode(&placed.encode()?)
    };
    let frame = match header {
        ContinuingInput::Ordinary { time, control } => {
            let time = match time {
                ContinuingTime::Untimed => PlacedTime::Untimed,
                ContinuingTime::Committed(time) => PlacedTime::Committed(time),
                ContinuingTime::Pending(time) => PlacedTime::Pending(time),
                ContinuingTime::Terminal(original) => PlacedTime::Terminal(original),
                ContinuingTime::Idle(_) => return Err(rtdb_log::seal_pack::malformed()),
            };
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
