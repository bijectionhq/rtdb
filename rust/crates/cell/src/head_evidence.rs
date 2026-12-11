//! Read-only evidence of a cell's durable head, usable without an attached database.

use logkeeper_contract::{CheckpointEvidence, Head, Lsn, Predecessor, Refusal, RootBasis, SegmentId};
use rtdb_log::{DatabaseLog, PoolLog, log_error, restorable_floor::RestorableFloor, scoped_head::HeadObservation};
use rtdb_store::register::{Cell, Db};
use rtdb_value::coord::Version;
use crate::registers::Registers;
use rtdb_database::attached::TenantAccess;
use crate::records::{LossStage, NamedRecord, ParkedSeal};
use crate::records::NameRecord;
use {
    rtdb_value::error::{Anomaly, Result},
    rtdb_log::{fence_backed::FenceBacked, frame_header::FrameStream, sealed_frame::{SealedBirth, SealedFrame}, writer_seal::WriterSeal},
};

use crate::seal_history::SealHistory;

/// Evidence attached to an observed parked head.
pub enum ParkedEvidence {
    Exact(WriterSeal),
    FenceBacked(FenceBacked),
}

pub enum FloorEvidence {
    Exact { floor: RestorableFloor, frame: SealedFrame },
    Genesis(Option<SegmentId>),
    Fork(SealedBirth),
}

fn floor_unavailable() -> Anomaly {
    Anomaly::from_code(rtdb_erasure::errors::SEAL_UNAVAILABLE, "The observed restorable floor's evidence is unavailable")
}

pub(crate) async fn restorable_floor(
    log: &DatabaseLog, head: &HeadObservation, history: Option<&SealHistory>,
) -> Result<FloorEvidence> {
    let floor = RestorableFloor::from_head(&head.head).map_err(log_error)?;
    let value = &head.head.value;
    if floor.position > 0 {
        let frame = exact_floor_frame(log, head, history, Version(floor.position)).await?;
        return Ok(FloorEvidence::Exact { floor, frame });
    }
    if let Some(birth) = head.fork_birth(&log.db).map_err(log_error)? {
        return Ok(FloorEvidence::Fork(birth));
    }
    if log.scoped_heads.is_none()
        && let Some(history) = history
        && let Some(birth) = history.kept_birth(log).await?
    {
        return Ok(FloorEvidence::Fork(birth));
    }
    if matches!(value, Head::Cold(logkeeper_contract::ColdImage { basis: RootBasis::Fork { .. } | RootBasis::Lost { .. }, .. })) {
        return Err(floor_unavailable());
    }
    if matches!(value, Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through: Lsn(0), .. }, basis: RootBasis::Empty, .. })) {
        return Ok(FloorEvidence::Genesis(None));
    }
    if let Some(birth) = head.birth(&log.db).map_err(log_error)?.filter(SealedBirth::is_created) {
        return Ok(FloorEvidence::Genesis(Some(birth.witness.genesis.id())));
    }
    if let Head::Hot { genesis, .. } = value {
        let mut segment = Some(logkeeper_contract::SegmentRef::new(genesis.clone()));
        while let Some(current) = segment {
            match &current.genesis.predecessor {
                Predecessor::Root { basis: RootBasis::Fork { .. }, .. } if log.scoped_heads.is_none() => {
                    let batch = log.frame_batch(&current, current.genesis.base).await?;
                    return Ok(FloorEvidence::Fork(SealedBirth::from_batch(batch)?));
                }
                Predecessor::Root { basis: RootBasis::Fork { .. } | RootBasis::Lost { .. }, .. } => return Err(floor_unavailable()),
                Predecessor::Empty => return Ok(FloorEvidence::Genesis(Some(current.id))),
                _ => {}
            }
            segment = match log.segments.predecessor(&current).await {
                Ok(older) => older,
                Err(Refusal::NotFound | Refusal::Trimmed { .. } | Refusal::Punctured) => None,
                Err(error) => return Err(log_error(error)),
            };
        }
    }
    if let Some(history) = history
        && let Some(frame) = history.kept_frame(log, Lsn(1)).await?
        && matches!(frame.witness.genesis.predecessor, Predecessor::Empty)
    {
        return Ok(FloorEvidence::Genesis(Some(frame.witness.genesis.id())));
    }
    if let Some(checkpoint) = value.checkpoint()
        && checkpoint.genesis().db.same_database(&log.db) && checkpoint.genesis().base == Lsn(1)
    {
        return Ok(FloorEvidence::Genesis(Some(checkpoint.genesis().id())));
    }
    if matches!(value, Head::Cold(..))
        && let Some(segment) = log.segment_holding_from(value, Lsn(1)).await.map_err(log_error)?
        && matches!(segment.genesis.predecessor, Predecessor::Empty)
    {
        return Ok(FloorEvidence::Genesis(Some(segment.id)));
    }
    Err(floor_unavailable())
}

/// Resolves a floor version by searching physical positions. Only signed home versions order the search.
pub(crate) async fn exact_floor_frame(
    log: &DatabaseLog, head: &HeadObservation, history: Option<&SealHistory>, version: Version,
) -> Result<SealedFrame> {
    let value = &head.head.value;
    let mut through = value.recorded();
    if let Head::Hot { genesis, .. } = value {
        let segment = logkeeper_contract::SegmentRef::new(genesis.clone());
        if let Some(seal) = log.segments.latest_seal(&segment).await.map_err(log_error)? {
            through = seal.last;
        }
        if let Some(frame) = find_floor_frame(log, version, Lsn(1), through, async |at| {
            live_floor_frame(log, head, at).await
        }).await? {
            return Ok(frame);
        }
    }
    if let Some(history) = history {
        for (first, last) in history.kept_frame_ranges(log).await?.into_iter().rev() {
            if let Some(frame) = find_floor_frame(log, version, first, last.min(through), async |at| {
                history.kept_frame(log, at).await
            }).await? {
                return Ok(frame);
            }
        }
    }
    Err(floor_unavailable())
}

async fn find_floor_frame(
    log: &DatabaseLog, version: Version, first: Lsn, last: Lsn,
    read: impl AsyncFn(Lsn) -> Result<Option<SealedFrame>>,
) -> Result<Option<SealedFrame>> {
    let mut low = first.0;
    let mut high = last.0;
    'search: while low <= high {
        let middle = low + (high - low) / 2;
        let mut at = Lsn(middle);
        loop {
            let Some(frame) = read(at).await? else {
                low = at.0.checked_add(1).ok_or_else(floor_unavailable)?;
                continue 'search;
            };
            if frame.position()? != at || !frame.witness.genesis.db.same_database(&log.db) {
                return Err(log_error(Refusal::Corrupted));
            }
            let found = frame.version()?;
            let coordinates = frame.frame.opening.header.coordinates();
            if coordinates.stream == FrameStream::Home {
                if found == version && coordinates.ordinal == 0 {
                    return Ok(Some(frame));
                }
                if found < version {
                    low = at.0.checked_add(1).ok_or_else(floor_unavailable)?;
                } else {
                    high = middle - 1;
                }
                continue 'search;
            }
            if at.0 == high {
                high = middle - 1;
                continue 'search;
            }
            at.0 += 1;
        }
    }
    Ok(None)
}

async fn live_floor_frame(
    log: &DatabaseLog, head: &HeadObservation, at: Lsn,
) -> Result<Option<SealedFrame>> {
    if let Some(segment) = log.segment_holding_from(&head.head.value, at).await.map_err(log_error)? {
        match log.frame_batch(&segment, at).await {
            Ok(batch) => return batch.take(at).map(Some),
            Err(error) if matches!(error.category(), rtdb_value::error::AnomalyCategory::NotFound | rtdb_value::error::AnomalyCategory::Unavailable) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(None)
}

pub async fn observe(pool: &PoolLog, db: Db) -> Result<HeadObservation> {
    let log = pool.database(db.0);
    let observed = log.observe_head().await.map_err(log_error)?;
    log.check_head(&observed.head.value).map_err(log_error)?;
    Ok(observed)
}

pub async fn require_scope(
    registers: &Registers, cell: &Cell, pool: &PoolLog, db: Db, observed: &HeadObservation, asked_epoch: u64,
) -> Result<()> {
    let admission = registers.control_records().suspension_admission(cell, db).await?;
    admission.require_scope(&pool.database(db.0).db, observed.writer_epoch, asked_epoch)
}

pub async fn parked(
    registers: &Registers, cell: &Cell, pool: &PoolLog, db: Db, observed: &HeadObservation,
) -> Result<Option<ParkedEvidence>> {
    let Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, chain, .. }, .. }) = &observed.head.value else { return Ok(None) };
    let Some(checkpoint) = observed.head.value.checkpoint() else { return Ok(None) };
    let log = pool.database(db.0);
    if !checkpoint.db.same_database(&log.db) { return Ok(None); }
    let header = checkpoint.genesis();
    if *through >= header.base && observed.cut.frame_digest.is_some()
        && let Some(ParkedSeal::Exact { sealed, .. }) = registers.control_records().parked_seal(cell, db).await?
        && let Some(kept) = WriterSeal::decode(&sealed)
        && &kept.genesis.header() == header && kept.seal.is_some_and(|seal| {
            seal.holds(*through) && seal.last == *through && seal.chain == *chain
                && seal.span_valid(header.base) && seal.verifies_batch(header)
                && match &checkpoint.evidence {
                    CheckpointEvidence::Committed { batch_seal, .. } => seal.reseals(batch_seal),
                    CheckpointEvidence::Sealed { .. } => true,
                }
        })
    {
        return Ok(Some(ParkedEvidence::Exact(kept)));
    }
    if matches!(&checkpoint.evidence, CheckpointEvidence::Sealed { .. }) {
        let fenced = FenceBacked { writer_epoch: observed.writer_epoch, checkpoint: checkpoint.bytes() };
        fenced.verify(log.db.db, observed.writer_epoch, *through, *chain, log.verifier.as_ref())
            .ok_or_else(rtdb_log::fence_refused)?;
        return Ok(Some(ParkedEvidence::FenceBacked(fenced)));
    }
    Err(Anomaly::from_code(rtdb_erasure::errors::SEAL_UNAVAILABLE, "The observed checkpoint's exact seal is unavailable"))
}

pub struct Binding {
    pub db: Db,
    pub name: Option<String>,
    pub pool: rtdb_store::register::Pool,
    /// RTDB's route generation of the route that named `pool`.
    pub route_generation: crate::records::RouteGeneration,
    pub feed_key: Vec<u8>,
}

pub enum BindingRefusal {
    Gone(NameGone),
    Unauthorized,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum NameGone {
    Unknown,
    Dropped,
    Rebound([u8; 16]),
    /// The database left the addressed pool: the route's pool and generation (round 28 G3).
    Moved { pool: rtdb_store::register::Pool, route_generation: crate::records::RouteGeneration },
    Lost { predecessor: [u8; 16], successor: [u8; 16], position: u64, time_micros: Option<i64> },
}

/// Interprets an ended database's name together with its recorded loss.
pub fn name_gone(subject: Option<(Db, &NamedRecord)>, state: Option<NameRecord>) -> NameGone {
    let bound = state.as_ref().and_then(NameRecord::serving);
    match (subject, state) {
        (Some((db, NamedRecord { loss: Some(loss), .. })), _)
            if loss.stage == LossStage::Decided || bound == Some(loss.successor) || bound == Some(db) => NameGone::Lost {
                predecessor: *db.0.as_bytes(), successor: *loss.successor.0.as_bytes(),
                position: loss.surviving.position, time_micros: loss.surviving.time_micros,
            },
        (Some((db, _)), Some(NameRecord::Bound { db: other, .. })) if other != db => NameGone::Rebound(*other.0.as_bytes()),
        _ => NameGone::Dropped,
    }
}

pub async fn binding(
    registers: &Registers, cell: &Cell, db: Db, user: Option<&str>, may_read: impl FnOnce(Option<&str>) -> bool,
) -> Result<std::result::Result<Binding, BindingRefusal>> {
    binding_for(registers, cell, db, |access| access.admits(user), may_read).await
}

pub(crate) async fn binding_for(
    registers: &Registers, cell: &Cell, db: Db, admits: impl FnOnce(&TenantAccess) -> bool,
    may_read: impl FnOnce(Option<&str>) -> bool,
) -> Result<std::result::Result<Binding, BindingRefusal>> {
    let records = registers.control_records();
    let Some(crate::records::DatabaseBinding { birth: named, access }) = records.binding(cell, db).await? else {
        return Ok(Err(BindingRefusal::Gone(NameGone::Unknown)));
    };
    if let Some(access) = &access {
        if matches!(access, TenantAccess::Hidden) {
            return Ok(Err(BindingRefusal::Gone(NameGone::Unknown)));
        }
        if !admits(access) {
            return Ok(Err(BindingRefusal::Unauthorized));
        }
    }
    if !may_read(named.name.as_deref()) {
        return Ok(Err(BindingRefusal::Unauthorized));
    }
    let Some(route) = records.read_route(cell, db).await? else {
        let current_name = match named.name.as_deref() {
            Some(name) => match records.read_named_route(cell, name).await? {
                Some(route) => records.name(&route.value.pool, name).await?.map(|name| name.value),
                None => None,
            },
            None => None,
        };
        return Ok(Err(BindingRefusal::Gone(name_gone(Some((db, &named)), current_name))));
    };
    let (pool, route_generation) = (route.value.pool, route.value.generation);
    if let Some(name) = named.name.as_deref() {
        let state = records.name(&pool, name).await?.map(|observed| observed.value);
        if matches!(state, Some(NameRecord::Moved { .. })) {
            return Err(Anomaly::from_code(crate::errors::MOVE_IN_FLIGHT, format!("{db}'s route does not name its pool yet; retry")));
        }
        if state.as_ref().and_then(NameRecord::serving) != Some(db) {
            return Ok(Err(BindingRefusal::Gone(name_gone(Some((db, &named)), state))));
        }
    }
    Ok(Ok(Binding { db, name: named.name, pool, route_generation, feed_key: named.feed_key }))
}

pub enum ConfirmedKind {
    Awake {
        genesis: logkeeper_contract::SegmentGenesis,
        restorable_floor: FloorEvidence,
    },
    Parked {
        through: u64,
        chain: [u8; 32],
        root: bytes::Bytes,
        basis: logkeeper_contract::RootBasis,
        last_masking: u64,
        evidence: Option<ParkedEvidence>,
        restorable_floor: FloorEvidence,
    },
    /// The database left the pool read: the route's pool and generation.
    Moved { pool: rtdb_store::register::Pool, route_generation: crate::records::RouteGeneration },
    Retired,
}

pub struct ConfirmedHead {
    pub version: u64,
    pub writer_epoch: u64,
    pub position: u64,
    pub time_micros: Option<i64>,
    pub frame_digest: Option<[u8; 32]>,
    pub birth: Option<SealedBirth>,
    pub last_restore: Option<rtdb_log::scoped_head::LastRestoreEvidence>,
    pub kind: ConfirmedKind,
}

async fn birth_evidence(
    log: &DatabaseLog, observed: &HeadObservation, history: Option<&SealHistory>,
) -> Result<Option<SealedBirth>> {
    if let Some(birth) = observed.birth(&log.db).map_err(log_error)? {
        return Ok(Some(birth));
    }
    if log.scoped_heads.is_some() {
        return Ok(None);
    }
    if let Some(history) = history
        && let Some(birth) = history.kept_any_birth(log).await?
    {
        return Ok(Some(birth));
    }
    log.birth_evidence(&observed.head.value).await
}

pub async fn read(
    logs: &dyn crate::PoolLogs, registers: &Registers, cell: &Cell, pool: &rtdb_store::register::Pool, db: Db,
    writer_epoch: Option<u64>, history: Option<&SealHistory>,
) -> Result<ConfirmedHead> {
    let log = logs.of(pool)?;
    let observed = observe(&log, db).await?;
    if !matches!(observed.head.value, Head::End { .. }) && let Some(epoch) = writer_epoch {
        require_scope(registers, cell, &log, db, &observed, epoch).await?;
    }
    let position = observed.head.value.recorded().0;
    let database_log = log.database(db.0);
    let floor = || restorable_floor(&database_log, &observed, history);
    let birth = if matches!(observed.head.value, Head::End { .. }) {
        None
    } else {
        birth_evidence(&database_log, &observed, history).await?
    };
    let last_restore = if matches!(observed.head.value, Head::End { .. }) {
        None
    } else {
        observed.last_restore(&database_log.db).map_err(log_error)?
    };
    let kind = match &observed.head.value {
        Head::Hot { genesis, .. } => ConfirmedKind::Awake {
            genesis: genesis.clone(),
            restorable_floor: floor().await?,
        },
        Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, chain, last_masking }, root, basis }) => ConfirmedKind::Parked {
            through: through.0, chain: *chain, root: root.clone(), basis: basis.clone(), last_masking: last_masking.0,
            evidence: parked(registers, cell, &log, db, &observed).await?,
            restorable_floor: floor().await?,
        },
        Head::End { cause: logkeeper_contract::EndCause::Moved { .. }, .. } => {
            match registers.control_records().departure(cell, pool, db).await? {
                crate::records::Departure::Moved(route) => {
                    ConfirmedKind::Moved { pool: route.pool, route_generation: route.generation }
                }
                crate::records::Departure::Gone => ConfirmedKind::Retired,
            }
        }
        Head::End { .. } => ConfirmedKind::Retired,
    };
    Ok(ConfirmedHead {
        version: observed.head.version.0, writer_epoch: observed.writer_epoch, position,
        time_micros: observed.cut.time_micros, frame_digest: observed.cut.frame_digest, birth, last_restore, kind,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::records::{LossRecord, SurvivingCut};

    #[test]
    fn gone_tells_a_drop_a_loss_and_a_rebind_apart() {
        let (db, successor, other) = (Db(uuid::Uuid::from_u128(1)), Db(uuid::Uuid::from_u128(2)), Db(uuid::Uuid::from_u128(3)));
        let surviving = SurvivingCut { position: 7, time_micros: Some(70) };
        let lost = NamedRecord { loss: Some(LossRecord { successor, surviving, stage: LossStage::Decided }), ..NamedRecord::new("n") };
        let pending = NamedRecord { loss: Some(LossRecord { successor, surviving, stage: LossStage::Pending }), ..NamedRecord::new("n") };
        let named = NamedRecord::new("n");
        let lost_to = NameGone::Lost {
            predecessor: *db.0.as_bytes(), successor: *successor.0.as_bytes(), position: 7, time_micros: Some(70),
        };
        assert_eq!(name_gone(Some((db, &named)), Some(NameRecord::Dropped { db })), NameGone::Dropped);
        assert_eq!(name_gone(Some((db, &named)), None), NameGone::Dropped);
        assert_eq!(name_gone(Some((db, &named)), Some(NameRecord::bound(other))), NameGone::Rebound(*other.0.as_bytes()));
        assert_eq!(name_gone(Some((db, &named)), Some(NameRecord::bound(db))), NameGone::Dropped, "an ended head the name still binds");
        for state in [Some(NameRecord::bound(successor)), Some(NameRecord::bound(other)), Some(NameRecord::Dropped { db: successor }), None] {
            assert_eq!(name_gone(Some((db, &lost)), state.clone()), lost_to, "a loss is its End's decision, whatever the name binds since: {state:?}");
        }
        assert_eq!(name_gone(Some((db, &pending)), Some(NameRecord::bound(successor))), lost_to, "only the seal moves the name to the successor");
        assert_eq!(name_gone(Some((db, &pending)), Some(NameRecord::bound(db))), lost_to, "only the seal ends a database its name binds");
        assert_eq!(name_gone(Some((db, &pending)), Some(NameRecord::bound(other))), NameGone::Rebound(*other.0.as_bytes()),
            "a pending loss the name never reached proves nothing");
        assert_eq!(name_gone(Some((db, &pending)), Some(NameRecord::Dropped { db })), NameGone::Dropped);

    }
}
