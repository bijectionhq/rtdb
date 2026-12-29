//! Which position of a database line its versions lie at.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod observed_line_step;

use futures::TryStreamExt as _;
use rtdb_cell_registers::pool_logs::ScopedLog;
use rtdb_fold_persisted::durable_roots::StoredRoots;
use rtdb_frame_evidence::{frame_header::FrameCoordinates, stored_frame::StoredFrame};
use rtdb_log::{DurableRoot, StorageRefusal};
use rtdb_storage_encoding::coord::{DatabaseId, Lsn};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::{Anomaly, Result};

use crate::floor_evidence::birth_packet;
use crate::observed::{LogPlace, Observed};
use observed_line_step::{HeadLineKind, ObservedLineSource, observed_line_source};

fn unreadable() -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::SEAL_UNAVAILABLE, "The root that the database goes on from is not readable here")
}

/// The line of `observed` ([`crate::head_access::HeadAccess::version_line`]). `roots` holds the root objects of its pool.
pub(crate) async fn observed_line(log: &ScopedLog, observed: &Observed, roots: Option<&UnitStore>) -> Result<Option<FrameCoordinates>> {
    let id = DatabaseId::from(observed.db.0);
    let birth = birth_packet(log, observed, None).await?;
    let root = log.log.durable_root(id).await.map_err(StorageRefusal::anomaly)?;
    match observed_line_source(birth.is_some(), head_line_kind(observed, root.as_ref())) {
        ObservedLineSource::SignedBirth => {
            let birth = birth.as_ref().and_then(|packet| packet.frames().first()).ok_or_else(unreadable)?;
            StoredFrame::decode(&birth.body)?.opening.header.coordinates().map(Some)
        }
        // Every record states the line of its log, and the last one is never trimmed.
        ObservedLineSource::FirstFrame => {
            let last = observed.position(log).await?;
            if last == Lsn(0) { return Ok(None); }
            let mut frames = log.log.read(id, last, last).map_err(StorageRefusal::anomaly)?;
            let (_, frame) = frames.try_next().await.map_err(StorageRefusal::anomaly)?.ok_or_else(unreadable)?;
            StoredFrame::decode(&frame.body)?.opening.header.coordinates().map(Some)
        }
        ObservedLineSource::DecodeRoot => {
            let (roots, root) = (roots.ok_or_else(unreadable)?, root.ok_or_else(unreadable)?);
            StoredRoots(roots).image_of_root(observed.db.0, &root).await?.ok_or_else(unreadable)?.decode()?.version_line().map(Some)
        }
        ObservedLineSource::None => Ok(None),
    }
}

fn head_line_kind(observed: &Observed, root: Option<&DurableRoot>) -> HeadLineKind {
    match (observed.standing.is_ended(), &observed.log, root) {
        (true, _, None) => HeadLineKind::EndWithoutRoot,
        (true, _, Some(_)) => HeadLineKind::EndWithRoot,
        (false, LogPlace::Parked { .. }, _) => HeadLineKind::Cold,
        (false, LogPlace::Writing(_) | LogPlace::Over { .. } | LogPlace::Returning | LogPlace::Absent, _) => HeadLineKind::Hot,
    }
}
