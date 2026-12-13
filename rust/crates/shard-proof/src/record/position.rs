//! Operation checks against the placed frame that carries it.

use logkeeper_contract::Lsn;
use rtdb_history::frame_header::{FrameCoordinates, FrameStream};
use rtdb_value::error::{Anomaly, Result};

use crate::{PlacedCommitment, PlacedFrameHeader, PlacedTime};
use super::{ShardRecord, XactOutcome};

pub fn shard_header_time(operation: &ShardRecord, stream: FrameStream) -> PlacedTime {
    if stream == FrameStream::Control
        && let ShardRecord::Mark { time_floor: Some(time), .. } = operation
    {
        return PlacedTime::Committed(rtdb_value::timestamp::Timestamp(*time));
    }
    PlacedTime::Untimed
}

pub fn terminal_after_decision(v: u64, coordinates: FrameCoordinates, at: Lsn) -> bool {
    v.checked_add(1).is_some_and(|decision| coordinates.version(at).is_ok_and(|version| version.0 > decision))
}

pub fn agrees_with_shard_header(operation: &ShardRecord, next: &PlacedFrameHeader, at: Lsn) -> bool {
    if let ShardRecord::CutoverChecked { time } = operation {
        return next.coordinates.stream == FrameStream::Home
            && next.time == PlacedTime::Committed(*time) && next.commitment.is_none();
    }
    if let ShardRecord::Held { v, .. } = operation {
        return next.placed && next.coordinates.stream != FrameStream::Control
            && matches!(next.time, PlacedTime::Committed(_)) && next.commitment.is_none()
            && next.coordinates.version(at).is_ok_and(|held_at| held_at.0 < *v);
    }
    if let ShardRecord::Copy { v, .. } = operation
        && next.time != PlacedTime::Untimed
    {
        return next.placed && next.coordinates.stream != FrameStream::Control
            && matches!(next.time, PlacedTime::Committed(_)) && next.commitment.is_none()
            && terminal_after_decision(*v, next.coordinates, at);
    }
    if let ShardRecord::Xact { v, coordinator, outcome: XactOutcome::Void, .. } = operation
        && !(next.placed && next.coordinates.stream != FrameStream::Control
            && next.coordinates.stream.ordinal() == coordinator.0
            && v.checked_add(1).is_some_and(|decision| next.coordinates.version(at).is_ok_and(|version| version.0 > decision)))
    {
        return false;
    }
    // Marks written before HC3 remain valid, with no sealed time evidence.
    (next.time == PlacedTime::Untimed || next.time == shard_header_time(operation, next.coordinates.stream))
        && next.commitment == shard_control(operation).map(PlacedCommitment::Control)
}

/// R79 §3.1: the `HEADER_CONTROL` commitment `record`'s frame carries: a home Mark's fold digest, or a coordinator's `Xact`
/// digest over its version, its coordinator and its participants (the coordinator among them). Every other record's
/// frame carries none.
pub fn shard_control(operation: &ShardRecord) -> Option<rtdb_history::frame_header::ControlCommitment> {
    use rtdb_history::frame_header::{ControlCommitment, ControlKind, xact_control_digest};
    match operation {
        ShardRecord::Mark { fold, .. } => Some(ControlCommitment { kind: ControlKind::Mark, digest: *fold }),
        ShardRecord::Xact { v, coordinator, writes, .. } => Some(ControlCommitment {
            kind: ControlKind::Xact,
            digest: xact_control_digest(rtdb_value::coord::Version(*v), coordinator.0, &writes.iter().map(|share| share.shard.0).collect::<Vec<_>>()),
        }),
        _ => None,
    }
}

pub fn check_positioned_operation(operation: &ShardRecord, next: &PlacedFrameHeader, at: Lsn) -> Result<()> {
    let on_control = next.coordinates.stream == FrameStream::Control;
    match operation {
        operation @ ShardRecord::Held { .. } => {
            if !agrees_with_shard_header(operation, next, at) {
                return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                    "A Held requires a timed, placed data frame below its transaction version"));
            }
        }
        operation @ ShardRecord::CutoverChecked { .. } => {
            if !agrees_with_shard_header(operation, next, at) {
                return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                    "A CutoverChecked requires its signed time on Home data"));
            }
        }
        operation @ ShardRecord::Copy { .. }
            if next.time != PlacedTime::Untimed =>
        {
            if !agrees_with_shard_header(operation, next, at) {
                return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                    "A timed terminal requires a placed data frame above the coordinator's decision"));
            }
        }
        operation @ ShardRecord::Xact { outcome: XactOutcome::Void, .. } => {
            if !agrees_with_shard_header(operation, next, at) {
                return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                    "An Xact Void requires its coordinator's placed data stream above the decision slot"));
            }
        }
        ShardRecord::FenceIntent { .. } => {
            if !(next.placed && on_control && next.time == PlacedTime::Untimed && next.commitment.is_none())
            {
                return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                    "A FenceIntent requires an untimed, placed Control frame"));
            }
        }
        ShardRecord::LossBatch { .. } | ShardRecord::LossOwnerDecided { .. } => {
            if !(next.placed && on_control && next.time == PlacedTime::Untimed && next.commitment.is_none())
            {
                return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                    "A loss batch or outcome requires an untimed, placed Control frame"));
            }
        }
        operation if on_control && operation.is_control_entry() => {
            if !agrees_with_shard_header(operation, next, at)
            {
                return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "The Control header disagrees with its record"));
            }
        }
        ShardRecord::Lease { .. } | ShardRecord::Mark { tenure_from: Some(_), .. } => {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "A Lease or explicit Mark tenure requires Control"));
        }
        _ if on_control => {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "Control requires a placement-control record"));
        }
        _ => {}
    }
    Ok(())
}
