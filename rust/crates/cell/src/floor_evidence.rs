//! Evidence for the restorable floor of a database.
//!
//! The standing says where the floor is. What proves it to a client is a packet that the log committed. The log gives its
//! records without a proof, so a packet comes from the archive or from the standing.

use futures::TryStreamExt as _;
use rtdb_cell_registers::pool_logs::ScopedLog;
use rtdb_fold_contract::restorable_floor::RestorableFloor;
use rtdb_fold_persisted::{durable_roots::{RootBasis, StoredRoots}};
use rtdb_frame_evidence::stored_frame::StoredFrame;
use rtdb_history::lineage::Birth;
use rtdb_log::{CommittedPacket, Frame, StorageRefusal};
use rtdb_storage_encoding::coord::{DatabaseId, Lsn, Version};
use rtdb_value::error::{Anomaly, Result};

use crate::observed::Observed;
use crate::stored_seal_history::StoredSealHistory;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod floor_step;

/// The first record of a log.
const BIRTH: Lsn = Lsn(1);

pub enum FloorEvidence {
    /// A raise put the floor at the version that the record `at` of `packet` made.
    Exact { floor: RestorableFloor, at: Lsn, packet: CommittedPacket },
    /// The database began empty and no floor was raised. The packet holds its birth, where one is kept.
    Genesis(Option<CommittedPacket>),
    /// The packet holds the birth of a fork, below which only the parent has history.
    Fork(CommittedPacket),
}

pub(crate) fn floor_unavailable() -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::SEAL_UNAVAILABLE, "The observed restorable floor's evidence is unavailable")
}

/// The birth that the first record of a log states. A log that starts with any other record is damaged.
fn birth_in(first: &Frame) -> Result<Birth> {
    StoredFrame::decode(&first.body)?.opening.header.birth()
        .ok_or_else(|| Anomaly::from_code(rtdb_log::errors::HEAD_DAMAGED, "The first record of the log is not a birth"))
}

/// The floor that the standing records. Before the first raise it is zero, also for a fork.
pub(crate) fn recorded_floor(observed: &Observed) -> RestorableFloor {
    let floor = observed.record.value.retained().floor;
    RestorableFloor { position: floor.position, time_micros: floor.time_micros }
}

/// The birth of a database that committed a record: from its packet, and else by the word of its log. `None` where nothing was
/// committed.
pub(crate) async fn stated_birth(log: &ScopedLog, observed: &Observed, packet: Option<&CommittedPacket>) -> Result<Option<Birth>> {
    if let Some(packet) = packet { return birth_in(packet.frame(BIRTH).ok_or_else(floor_unavailable)?).map(Some); }
    if observed.position(log).await? == Lsn(0) { return Ok(None); }
    let mut frames = log.log.read(DatabaseId::from(observed.db.0), BIRTH, BIRTH).map_err(StorageRefusal::anomaly)?;
    let (_, first) = frames.try_next().await.map_err(StorageRefusal::anomaly)?.ok_or_else(floor_unavailable)?;
    birth_in(&first).map(Some)
}

/// The packet that holds the birth of a database: the one that its standing keeps, and else the archived one. `None` where
/// neither has it, which says nothing of the birth.
pub(crate) async fn birth_packet(
    log: &ScopedLog, observed: &Observed, history: Option<&StoredSealHistory>,
) -> Result<Option<CommittedPacket>> {
    let Some(kept) = observed.record.value.birth() else {
        return match history {
            Some(history) => history.archive(log, observed.db).birth().await,
            None => Ok(None),
        };
    };
    let damaged = || Anomaly::from_code(rtdb_log::errors::HEAD_DAMAGED, "The standing keeps no birth of its own database");
    let packet = CommittedPacket::decode(bytes::Bytes::copy_from_slice(kept)).map_err(|_| damaged())?;
    if !floor_step::birth_matches(packet.database() == DatabaseId::from(observed.db.0), packet.first().0, BIRTH.0) { return Err(damaged()); }
    packet.verify(log.log.as_ref()).map_err(StorageRefusal::anomaly)?;
    Ok(Some(packet))
}

/// The evidence of the floor of `observed`, whose birth [`birth_packet`] read as `birth`.
pub(crate) async fn restorable_floor(
    log: &ScopedLog, observed: &Observed, birth: Option<&CommittedPacket>, history: Option<&StoredSealHistory>,
) -> Result<FloorEvidence> {
    if let Some((at, packet)) = raised_floor(log, observed, history).await? {
        return Ok(FloorEvidence::Exact { floor: recorded_floor(observed), at, packet });
    }
    // An empty birth needs no proof, because it hides nothing. A fork has to show its parent, so its reader asks again.
    use floor_step::BirthEvidence;
    let forked = stated_birth(log, observed, birth).await?.map(|stated| stated.forked().is_some());
    match floor_step::birth_evidence_step(forked, birth) {
        BirthEvidence::Fork(packet) => Ok(FloorEvidence::Fork(packet.clone())),
        BirthEvidence::Genesis(packet) => Ok(FloorEvidence::Genesis(packet.cloned())),
        BirthEvidence::InspectImage if born_empty(log, observed, history).await? => Ok(FloorEvidence::Genesis(None)),
        BirthEvidence::InspectImage | BirthEvidence::Unavailable => Err(floor_unavailable()),
    }
}

/// The record that made the version of a raised floor, with its packet. `None` before the first raise.
pub(crate) async fn raised_floor(
    log: &ScopedLog, observed: &Observed, history: Option<&StoredSealHistory>,
) -> Result<Option<(Lsn, CommittedPacket)>> {
    let floor = observed.record.value.retained().floor;
    let Some(raise) = floor.frame else { return Ok(None) };
    let history = history.ok_or_else(floor_unavailable)?;
    history.archive(log, observed.db).home(Version(floor.position), Lsn(raise)).await?.ok_or_else(floor_unavailable).map(Some)
}

/// Whether a log without a record began empty. The log does not tell a fork from a created database, so its root does.
async fn born_empty(log: &ScopedLog, observed: &Observed, history: Option<&StoredSealHistory>) -> Result<bool> {
    let history = history.ok_or_else(floor_unavailable)?;
    let root = log.log.durable_root(DatabaseId::from(observed.db.0)).await.map_err(StorageRefusal::anomaly)?.ok_or_else(floor_unavailable)?;
    let image = StoredRoots(history.store()).image_of_root(observed.db.0, &root).await?.ok_or_else(floor_unavailable)?;
    Ok(floor_step::is_empty_image(root.cursor().through().0, matches!(image.basis, RootBasis::Empty)))
}
