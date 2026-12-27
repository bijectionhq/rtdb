//! Read-only evidence of a cell's durable head, usable without an attached database.

use logkeeper_contract::{Checkpoint, CheckpointEvidence, Digest32, DurablePoint, Head, Lsn, SealedCut, Versioned};
use rtdb_log::{DatabaseLog, PoolLog, ended::{HeadEnd, head_end}, log_error, scoped_head::HeadObservation};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_cell_records::registers::Registers;
use rtdb_database::serving::AttachmentAccess;
use rtdb_cell_records::records::{ControlRecords, DatabaseEnd, LossRecord, LossStage, NamedRecord, ParkedSeal, SurvivingCut};
use rtdb_cell_records::records::NameRecord;
use {
    rtdb_value::{coord::DatabaseId, error::{Anomaly, Result}},
    rtdb_log::{fence_backed::FenceBacked, sealed_frame::SealedBirth, writer_seal::WriterSeal},
};


use rtdb_cell_records::floor_evidence::{FloorEvidence, restorable_floor};
use rtdb_cell_records::fences::census::MemberEnd;
use rtdb_cell_records::gone_answer::{GoneAnswer, HeadSeen, gone_answer};
use rtdb_cell_records::seal_history::SealHistory;
use rtdb_head_look::{read_head_end, told_end::{EndRead, LossRead, NameRead, ToldEnd, told_end}};

#[path = "head_evidence_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod head_evidence_step;
#[path = "head_evidence_w33_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod head_evidence_w33_step;

use head_evidence_step::{
    BirthLook, How, Standing, after_head, after_seals, is_recorded_drop, name_standing, tells_end,
};
use head_evidence_w33_step::{Bound, bound_to};

/// Evidence attached to an observed parked head.
pub enum ParkedEvidence {
    Exact(WriterSeal),
    FenceBacked(FenceBacked),
}

pub async fn observe(pool: &PoolLog, db: Db) -> Result<HeadObservation> {
    let log = pool.database(db.0);
    let observed = log.observe_head().await.map_err(log_error)?;
    log.check_head(&observed.head.value).map_err(log_error)?;
    Ok(observed)
}

pub async fn require_scope(pool: &PoolLog, db: Db, observed: &HeadObservation, asked_epoch: u64) -> Result<()> {
    let log = pool.database(db.0);
    log.require_not_moving(&observed.head).await.map_err(log_error)?;
    if !log.holds_pool(&observed.head) { return Err(log_error(logkeeper_contract::Refusal::NotInScope)); }
    rtdb_cell_records::standing::Standing::read_live(&log, &observed.head).await?
        .require_reader_scope(&log.db, observed.writer_epoch, asked_epoch)
}

pub async fn parked(
    registers: &Registers, cell: &Cell, pool: &PoolLog, db: Db, observed: &HeadObservation,
) -> Result<Option<ParkedEvidence>> {
    let Head::Sealed { cut: SealedCut { through, chain, .. }, .. } = &observed.head.value else { return Ok(None) };
    let Some(checkpoint) = observed.head.value.checkpoint() else { return Ok(None) };
    let log = pool.database(db.0);
    if !rtdb_log::log_address::names(&checkpoint.log_ref, &log.db) { return Ok(None); }
    if let Some(exact) = exact_seal(registers, cell, db, observed, checkpoint, (through, chain)).await? { return Ok(Some(exact)); }
    fence_backed(&log, observed, checkpoint, (through, chain)).map(Some)
}

/// The seal that the cell keeps of the parked database, where it opens exactly the observed checkpoint.
async fn exact_seal(
    registers: &Registers, cell: &Cell, db: Db, observed: &HeadObservation, checkpoint: &Checkpoint, (through, chain): (&Lsn, &Digest32),
) -> Result<Option<ParkedEvidence>> {
    if checkpoint.through == *through && checkpoint.chain == *chain && observed.cut.frame_digest.is_some()
        && let Some(ParkedSeal::Exact { sealed, .. }) = registers.control_records().parked_seal(cell, db).await?
        && let Some(kept) = WriterSeal::decode(&sealed)
        && kept.opens_checkpoint(checkpoint, *through)
    {
        return Ok(Some(ParkedEvidence::Exact(kept)));
    }
    Ok(None)
}

/// The evidence that a sealed checkpoint carries itself, for a database whose exact seal is not kept.
fn fence_backed(
    log: &DatabaseLog, observed: &HeadObservation, checkpoint: &Checkpoint, (through, chain): (&Lsn, &Digest32),
) -> Result<ParkedEvidence> {
    if matches!(&checkpoint.evidence, CheckpointEvidence::Sealed { .. }) {
        let fenced = FenceBacked { writer_epoch: observed.writer_epoch.0, checkpoint: checkpoint.bytes() };
        fenced.verify(log.db.db, observed.writer_epoch.0, *through, *chain, log.verifier.as_ref())
            .ok_or_else(rtdb_log::fence_refused)?;
        return Ok(ParkedEvidence::FenceBacked(fenced));
    }
    Err(Anomaly::from_code(rtdb_erasure::errors::SEAL_UNAVAILABLE, "The observed checkpoint's exact seal is unavailable"))
}

pub struct Binding {
    pub db: Db,
    pub name: Option<String>,
    pub pool: rtdb_store::register::Pool,
    /// RTDB's route generation of the route that named `pool`.
    pub route_generation: rtdb_cell_records::records::RouteGeneration,
    pub feed_key: Vec<u8>,
}

pub enum BindingRefusal {
    Gone(NameGone),
    Unauthorized,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub enum NameGone {
    /// The database ended and nothing that was read tells how, or no database that the caller may hear of has this id.
    Unknown,
    /// The birth record stands and no End was read: a birth or a disposal is under way, and the caller asks again.
    UnderWay,
    /// A drop of this database is recorded. Readers take this for the proof that its data goes.
    Dropped,
    /// A terminal seal or a split ended this database. The databases that its order named carry the data on.
    Ended,
    /// The name serves another database. That says nothing of how this one ended, or whether the other one continues it.
    Rebound([u8; 16]),
    /// The database left the addressed pool: the route's pool and generation (round 28 G3).
    Moved { pool: rtdb_store::register::Pool, route_generation: rtdb_cell_records::records::RouteGeneration },
    /// `surviving` is absent when nobody recorded the shared prefix in time.
    Lost { predecessor: [u8; 16], successor: [u8; 16], surviving: Option<SurvivingCut> },
}

impl NameGone {
    pub fn lost(db: Db, loss: &LossRecord) -> Self {
        Self::Lost { predecessor: *db.0.as_bytes(), successor: *loss.successor.0.as_bytes(), surviving: loss.surviving }
    }

    pub fn of_end(db: Db, end: &DatabaseEnd) -> Self {
        match end {
            DatabaseEnd::Dropped => Self::Dropped,
            DatabaseEnd::Ended => Self::Ended,
            DatabaseEnd::Lost(loss) => Self::lost(db, loss),
        }
    }
}

/// How far the recorded loss of a database went.
fn loss_read_of(loss: Option<&LossRecord>) -> LossRead {
    match loss.map(|loss| loss.stage) {
        None => LossRead::Unrecorded,
        Some(LossStage::Pending) => LossRead::Pending,
        Some(LossStage::Decided) => LossRead::Decided,
    }
}

/// What the name says of `db`. [`bound_to`] tells the databases apart that it can serve.
fn name_read_of(db: Db, loss: Option<&LossRecord>, state: Option<&NameRecord>) -> NameRead {
    match (state, state.and_then(NameRecord::serving)) {
        (Some(NameRecord::Dropped { .. }), _) => NameRead::Freed,
        (_, None) => NameRead::Idle,
        (_, Some(bound)) => match bound_to(bound == db, loss.is_some_and(|loss| loss.successor == bound)) {
            Bound::Own => NameRead::Own,
            Bound::Successor => NameRead::Successor,
            Bound::Other => NameRead::Other,
        },
    }
}

/// What a reader of `db` is told, from the End that its head states, its recorded loss, its recorded drop (`kept`) and its
/// name. [`told_end`] decides it.
fn told(db: Db, end: EndRead, loss: Option<&LossRecord>, kept: bool, state: Option<&NameRecord>) -> NameGone {
    let bound = state.and_then(NameRecord::serving);
    let (loss_read, name) = (loss_read_of(loss), name_read_of(db, loss, state));
    match (told_end(end, kept, loss_read, name), loss, bound) {
        (ToldEnd::Dropped, ..) => NameGone::Dropped,
        (ToldEnd::Ended, ..) => NameGone::Ended,
        (ToldEnd::Lost, Some(loss), _) => NameGone::lost(db, loss),
        (ToldEnd::Rebound, _, Some(other)) => NameGone::Rebound(*other.0.as_bytes()),
        (ToldEnd::UnderWay, ..) => NameGone::UnderWay,
        (ToldEnd::Unknown | ToldEnd::Lost | ToldEnd::Rebound, ..) => NameGone::Unknown,
    }
}

/// What is told of `db`, whose head was read and has no End, or was not read, by the name that it was asked for.
pub(crate) fn told_by_name(db: Db, state: Option<&NameRecord>) -> NameGone { told(db, EndRead::Silent, None, false, state) }

fn how_of(end: EndRead) -> How {
    match end {
        EndRead::Silent => How::Silent,
        EndRead::Dropped => How::Dropped,
        EndRead::Ended => How::Carried,
        EndRead::Lost => How::Lost,
        EndRead::Unexplained => How::Unexplained,
    }
}

/// How the pool feed tells the end of `head`. `None` for a head without an End. An End whose memo or succession cannot be read
/// is refused: nothing then says that another database carries the data on, and it is no drop either.
pub fn feed_end(head: &Versioned<Head>) -> Result<Option<HeadEnd>> { head_end(head).map_err(log_error) }

/// How a census member with this `head` had ended. `None` for a head without an End, and for a loss that names no successor.
pub(crate) fn member_end(head: &Versioned<Head>) -> Result<Option<MemberEnd>> {
    Ok(match feed_end(head)? {
        Some(HeadEnd::Dropped) => Some(MemberEnd::Dropped),
        Some(HeadEnd::Decided(_)) => Some(MemberEnd::TerminalSeal),
        Some(HeadEnd::Split { .. }) => Some(MemberEnd::Split),
        Some(HeadEnd::Lost { successor: Some(successor) }) => Some(MemberEnd::Lost { successor: DatabaseId(*successor.db.as_bytes()) }),
        Some(HeadEnd::Lost { successor: None }) | None => None,
    })
}

/// The record of the loss that `end` states, or what the End says where that record is gone.
async fn head_loss(records: &ControlRecords, cell: &Cell, db: Db, end: &HeadEnd) -> Result<Option<LossRecord>> {
    let HeadEnd::Lost { successor: Some(successor) } = end else { return Ok(None) };
    let kept = records.loss_record(cell, db).await?;
    Ok(Some(kept.unwrap_or_else(|| LossRecord::decided(Db(successor.db), None))))
}

/// How `db` ended, read from its `head`, which outlives its records. `None` for a head without an End, and for a loss that
/// names no successor.
pub(crate) async fn database_end(records: &ControlRecords, cell: &Cell, db: Db, head: &Versioned<Head>) -> Result<Option<DatabaseEnd>> {
    let Some(end) = feed_end(head)? else { return Ok(None) };
    Ok(match end {
        HeadEnd::Dropped => Some(DatabaseEnd::Dropped),
        HeadEnd::Decided(_) | HeadEnd::Split { .. } => Some(DatabaseEnd::Ended),
        HeadEnd::Lost { .. } => head_loss(records, cell, db, &end).await?.map(DatabaseEnd::Lost),
    })
}

/// What a reader of the ended `head` of `db` is told. A head without an End tells nothing.
pub(crate) async fn ended(records: &ControlRecords, cell: &Cell, db: Db, head: &Versioned<Head>) -> Result<NameGone> {
    let Some(end) = feed_end(head)? else { return Ok(NameGone::Unknown) };
    let read = read_head_end(&end);
    if !tells_end(how_of(read)) { return Ok(NameGone::Unknown); }
    let loss = head_loss(records, cell, db, &end).await?;
    Ok(told(db, read, loss.as_ref(), false, None))
}

/// What is told of `db`, which has no head, to a caller who may read it.
pub(crate) async fn headless(records: &ControlRecords, cell: &Cell, db: Db) -> Result<NameGone> {
    let stands = records.named(cell, db).await?.is_some();
    Ok(match gone_answer(HeadSeen::Absent, false, stands) {
        GoneAnswer::Gone => NameGone::Unknown,
        GoneAnswer::Moved | GoneAnswer::UnderWay => NameGone::UnderWay,
    })
}

/// Whether disposal recorded that `db` was dropped. It does so before the birth record goes.
async fn drop_kept(records: &ControlRecords, cell: &Cell, db: Db) -> Result<bool> {
    Ok(is_recorded_drop(records.ended(cell, db).await?.map(|ended| ended.end == DatabaseEnd::Dropped)))
}

pub async fn binding(
    registers: &Registers, cell: &Cell, db: Db, user: Option<rtdb_domain::tenant::TenantMember<'_>>, may_read: impl FnOnce(Option<&str>) -> Result<bool>,
) -> Result<std::result::Result<Binding, BindingRefusal>> {
    binding_for(registers, cell, db, |access| access.admits(user), may_read, |_, _| Ok(true)).await
}

/// `may_read` judges the name of the birth, and `covers` judges the pool of the route and the birth key.
pub(crate) async fn binding_for(
    registers: &Registers, cell: &Cell, db: Db, admits: impl FnOnce(&AttachmentAccess) -> bool,
    may_read: impl FnOnce(Option<&str>) -> Result<bool>, covers: impl FnOnce(&Pool, &[u8]) -> Result<bool>,
) -> Result<std::result::Result<Binding, BindingRefusal>> {
    let records = registers.control_records();
    let named = match admitted_birth(&records, cell, db, admits, may_read).await? {
        Ok(named) => named,
        Err(refusal) => return Ok(Err(refusal)),
    };
    routed_binding(&records, cell, db, named, covers).await
}

pub(crate) async fn admitted_birth(
    records: &ControlRecords, cell: &Cell, db: Db, admits: impl FnOnce(&AttachmentAccess) -> bool,
    may_read: impl FnOnce(Option<&str>) -> Result<bool>,
) -> Result<std::result::Result<NamedRecord, BindingRefusal>> {
    let Some(rtdb_cell_records::records::DatabaseBinding { birth, access }) = records.binding(cell, db).await? else {
        return Ok(Err(BindingRefusal::Gone(NameGone::Unknown)));
    };
    if access.is_hidden() || !admits(&access) {
        return Ok(Err(BindingRefusal::Gone(NameGone::Unknown)));
    }
    if !may_read(birth.name.as_deref())? {
        return Ok(Err(BindingRefusal::Unauthorized));
    }
    Ok(Ok(birth))
}

/// What is told of `db`, which has no route, by the name of its birth.
async fn unrouted(records: &ControlRecords, cell: &Cell, db: Db, name: Option<&str>) -> Result<BindingRefusal> {
    let route = match name {
        Some(name) => records.read_named_route(cell, name).await?.map(|route| (route, name)),
        None => None,
    };
    let current_name = match route {
        Some((route, name)) => records.name(&route.value.pool, name).await?.map(|name| name.value),
        None => None,
    };
    let loss = records.loss_record(cell, db).await?;
    Ok(BindingRefusal::Gone(told(
        db, EndRead::Silent, loss.as_ref(), drop_kept(records, cell, db).await?, current_name.as_ref(),
    )))
}

/// Why `name` in the pool of the route does not serve `db`, or `None` where it does.
async fn name_refusal(records: &ControlRecords, cell: &Cell, db: Db, pool: &Pool, name: &str) -> Result<Option<BindingRefusal>> {
    let state = records.name(pool, name).await?.map(|observed| observed.value);
    let own = state.as_ref().and_then(NameRecord::serving).map(|served| served == db);
    match name_standing(matches!(state, Some(NameRecord::Moved { .. })), own) {
        Standing::Serves => Ok(None),
        Standing::Moving =>
            Err(Anomaly::from_code(rtdb_cell_records::errors::MOVE_IN_FLIGHT, format!("{db}'s route does not name its pool yet; retry"))),
        Standing::Gone => {
            let loss = records.loss_record(cell, db).await?;
            let dropped = records.dropped(pool, db).await?.is_some() || drop_kept(records, cell, db).await?;
            Ok(Some(BindingRefusal::Gone(told(db, EndRead::Silent, loss.as_ref(), dropped, state.as_ref()))))
        }
    }
}

/// `covers` is asked before the name of the database is read. A caller it refuses does not hear that the database exists,
/// also not by being told to ask again while the database moves.
pub(crate) async fn routed_binding(
    records: &ControlRecords, cell: &Cell, db: Db, named: NamedRecord, covers: impl FnOnce(&Pool, &[u8]) -> Result<bool>,
) -> Result<std::result::Result<Binding, BindingRefusal>> {
    let Some(route) = records.read_route(cell, db).await? else {
        return Ok(Err(unrouted(records, cell, db, named.name.as_deref()).await?));
    };
    let (pool, route_generation) = (route.value.pool, route.value.generation);
    if !covers(&pool, &rtdb_log::feed_key::at_birth(&named.feed_key, db.0))? { return Ok(Err(BindingRefusal::Unauthorized)); }
    if let Some(name) = named.name.as_deref()
        && let Some(refusal) = name_refusal(records, cell, db, &pool, name).await?
    {
        return Ok(Err(refusal));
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
        chain: Digest32,
        /// The digest of the root that the head seals. The root itself lies in its object, which is not read here.
        opaque_root_digest: Digest32,
        /// What proves the cut to a verifier.
        proof: DurablePoint,
        evidence: Option<ParkedEvidence>,
        restorable_floor: FloorEvidence,
    },
    /// The database left the pool read: the route's pool and generation.
    Moved { pool: rtdb_store::register::Pool, route_generation: rtdb_cell_records::records::RouteGeneration },
    Retired,
}

pub struct ConfirmedHead {
    pub version: u64,
    pub writer_epoch: rtdb_value::coord::WriterEpoch,
    pub position: u64,
    pub time_micros: Option<i64>,
    pub frame_digest: Option<[u8; 32]>,
    pub birth: Option<SealedBirth>,
    pub last_restore: Option<rtdb_log::scoped_head::LastRestoreEvidence>,
    /// The retained first placed Mark, carried opaque; it is re-admitted by the placed verifier where it is rendered.
    pub kind: ConfirmedKind,
}

async fn birth_evidence(
    log: &DatabaseLog, observed: &HeadObservation, history: Option<&SealHistory>,
) -> Result<Option<SealedBirth>> {
    let mut birth = observed.birth(&log.db).map_err(log_error)?;
    let mut look = after_head(birth.is_some(), log.scoped_heads().is_some(), history.is_some());
    loop {
        look = match look {
            BirthLook::Found | BirthLook::Nowhere => return Ok(birth),
            BirthLook::Seals => {
                birth = match history {
                    Some(history) => history.kept_any_birth(log).await?,
                    None => None,
                };
                after_seals(birth.is_some())
            }
            BirthLook::Log => return log.birth_evidence(&observed.head.value).await,
        };
    }
}

/// Where a database went that left the pool it is read in: the pool that its route names, or nowhere.
async fn departed(
    registers: &Registers, cell: &Cell, pool: &rtdb_store::register::Pool, db: Db, observed: &HeadObservation,
) -> Result<ConfirmedKind> {
    Ok(match registers.control_records().departure(cell, pool, db, &observed.head).await? {
        rtdb_cell_records::records::Departure::Moved(route) => ConfirmedKind::Moved { pool: route.pool, route_generation: route.generation },
        rtdb_cell_records::records::Departure::Gone => ConfirmedKind::Retired,
    })
}

/// The birth and the last restore of a database. One that ended states neither.
async fn life(
    log: &DatabaseLog, observed: &HeadObservation, history: Option<&SealHistory>,
) -> Result<(Option<SealedBirth>, Option<rtdb_log::scoped_head::LastRestoreEvidence>)> {
    if matches!(observed.head.value, Head::Ended { .. }) { return Ok((None, None)); }
    let birth = birth_evidence(log, observed, history).await?;
    Ok((birth, observed.last_restore(&log.db)?))
}

pub async fn read(
    logs: &dyn crate::PoolLogs, registers: &Registers, cell: &Cell, pool: &rtdb_store::register::Pool, db: Db,
    writer_epoch: Option<u64>, history: Option<&SealHistory>,
) -> Result<ConfirmedHead> {
    let log = logs.of(pool).await?;
    let observed = observe(&log, db).await?;
    let database_log = log.database(db.0);
    database_log.require_not_moving(&observed.head).await.map_err(log_error)?;
    if !database_log.holds_pool(&observed.head) {
        let kind = departed(registers, cell, pool, db, &observed).await?;
        return Ok(ConfirmedHead {
            version: observed.head.version.0, writer_epoch: observed.writer_epoch, position: observed.head.value.recorded().0,
            time_micros: None, frame_digest: None, birth: None, last_restore: None, kind,
        });
    }
    if !matches!(observed.head.value, Head::Ended { .. }) && let Some(epoch) = writer_epoch {
        require_scope(&log, db, &observed, epoch).await?;
    }
    let position = observed.head.value.recorded().0;
    let floor = || restorable_floor(&database_log, &observed, history);
    let (birth, last_restore) = life(&database_log, &observed, history).await?;
    let kind = match &observed.head.value {
        Head::Open { genesis, .. } => ConfirmedKind::Awake { genesis: genesis.clone(), restorable_floor: floor().await?, },
        Head::Sealed { cut: SealedCut { through, chain, opaque_root_digest }, proof } => ConfirmedKind::Parked {
            through: through.0, chain: *chain, opaque_root_digest: *opaque_root_digest, proof: proof.clone(),
            evidence: parked(registers, cell, &log, db, &observed).await?, restorable_floor: floor().await?,
        },
        Head::Ended { .. } => ConfirmedKind::Retired,
    };
    Ok(ConfirmedHead {
        version: observed.head.version.0, writer_epoch: observed.writer_epoch, position,
        time_micros: observed.cut.time_micros, frame_digest: observed.cut.frame_digest, birth, last_restore, kind,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    use bytes::Bytes;
    use logkeeper_contract::{EndCause, FenceCertificate, HeadVersion, LossCertificate, LossEvidence, SegmentId};
    use rtdb_log::{EvidenceDigest, head_annex::{Control, HeadAnnex}, succession::{SplitChild, Succession, Successor}, terminal_memo::TerminalMemo};

    fn heir(n: u128) -> Successor {
        Successor { pool: rtdb_log::memory::named("c1", "a").pool, db: uuid::Uuid::from_u128(n) }
    }

    fn head_ended(cause: EndCause, succession: Option<Succession>) -> Versioned<Head> {
        let control = Some(Control::Terminal { digest: EvidenceDigest::stored([8; 32]) });
        Versioned {
            value: Head::Ended { cut: SealedCut { through: Lsn(3), chain: [0; 32], opaque_root_digest: logkeeper_contract::NO_ROOT }, cause },
            version: HeadVersion(7),
            annex: HeadAnnex { control, succession, ..HeadAnnex::default() }.encode().unwrap(),
            owner: rtdb_log::log_address::group_id(&heir(1).pool),
        }
    }

    fn closed(memo: Bytes, succession: Option<Succession>) -> Versioned<Head> {
        head_ended(EndCause::Closed { proof: DurablePoint::Empty, last: None, held: None, memo }, succession)
    }

    fn lost(successor: Option<Successor>) -> Versioned<Head> {
        let certificate = LossCertificate {
            segment: SegmentId(1), round: 1, members: Vec::new(), fences: FenceCertificate { replies: Vec::new() },
            evidence: LossEvidence { keepers: Vec::new(), statement: Bytes::new() },
        };
        head_ended(EndCause::Lost { durable: DurablePoint::Empty, certificate }, Some(Succession::Lost { successor }))
    }

    fn named() -> Bytes { TerminalMemo { successor: uuid::Uuid::from_u128(9), capture_digest: [7; 32] }.encode().into_bytes() }

    /// A subscriber takes a drop for the proof that the data goes, and other databases carry on what a terminal seal ended.
    #[test]
    fn the_pool_feed_tells_a_drop_only_for_a_drop() {
        assert_eq!(feed_end(&closed(Bytes::new(), None)).unwrap(), Some(HeadEnd::Dropped));
        assert!(matches!(feed_end(&closed(named(), None)).unwrap(), Some(HeadEnd::Decided(_))));
        assert!(feed_end(&closed(Bytes::from_static(b"unknown layout"), None)).is_err());
        let children = [8, 9].map(|child| SplitChild { successor: heir(child), filter: [1; 32] }).to_vec();
        let split = closed(Bytes::from_static(b"rtdb/split-end/v1\0"), Some(Succession::Split { children: children.clone() }));
        assert_eq!(feed_end(&split).unwrap(), Some(HeadEnd::Split { children }));
        let unread = Versioned { annex: Bytes::from_static(b"damaged"), ..split };
        assert!(feed_end(&unread).is_err(), "a split whose succession cannot be read is no drop");
    }

    #[test]
    fn gone_tells_a_drop_a_loss_and_a_rebind_apart() {
        let (db, successor, other) = (Db(uuid::Uuid::from_u128(1)), Db(uuid::Uuid::from_u128(2)), Db(uuid::Uuid::from_u128(3)));
        let surviving = Some(SurvivingCut { position: 7, time_micros: Some(70) });
        let lost = LossRecord { successor, surviving, stage: LossStage::Decided };
        let pending = LossRecord { successor, surviving, stage: LossStage::Pending };
        let lost_to = NameGone::Lost {
            predecessor: *db.0.as_bytes(), successor: *successor.0.as_bytes(), surviving,
        };
        assert_eq!(told(db, EndRead::Silent, None, false, Some(&NameRecord::bound(other))), NameGone::Rebound(*other.0.as_bytes()));
        // A loss that is sealed and not recorded yet looks like this, so none of them may be called a drop.
        for state in [None, Some(NameRecord::bound(db)), Some(NameRecord::Dropped { db }), Some(NameRecord::Dropped { db: other })] {
            assert_eq!(told(db, EndRead::Silent, None, false, state.as_ref()), NameGone::UnderWay, "no record of an end: {state:?}");
        }
        for state in [None, Some(NameRecord::bound(db)), Some(NameRecord::bound(other)), Some(NameRecord::Dropped { db: other })] {
            assert_eq!(told(db, EndRead::Silent, None, true, state.as_ref()), NameGone::Dropped, "the recorded drop outlives the name: {state:?}");
        }
        for state in [Some(NameRecord::bound(successor)), Some(NameRecord::bound(other)), Some(NameRecord::Dropped { db: successor }), None] {
            assert_eq!(told(db, EndRead::Silent, Some(&lost), false, state.as_ref()), lost_to, "a loss is its End's decision, whatever the name binds since: {state:?}");
        }
        assert_eq!(told(db, EndRead::Silent, Some(&pending), false, Some(&NameRecord::bound(successor))), lost_to, "only the seal moves the name to the successor");
        assert_eq!(told(db, EndRead::Silent, Some(&pending), false, Some(&NameRecord::bound(db))), lost_to, "only the seal ends a database its name binds");
        assert_eq!(told(db, EndRead::Silent, Some(&pending), false, Some(&NameRecord::bound(other))), NameGone::Rebound(*other.0.as_bytes()),
            "a pending loss the name never reached proves nothing");
        assert_eq!(told(db, EndRead::Silent, Some(&pending), false, Some(&NameRecord::Dropped { db })), NameGone::UnderWay, "the head tells the end");
    }

    #[tokio::test]
    async fn only_the_end_of_a_drop_is_told_as_a_drop() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let (cell, db, successor) = (Cell::new("c1"), Db(uuid::Uuid::from_u128(1)), Db(uuid::Uuid::from_u128(2)));
        assert_eq!(ended(&records, &cell, db, &closed(Bytes::new(), None)).await.unwrap(), NameGone::Dropped);
        assert_eq!(ended(&records, &cell, db, &closed(named(), None)).await.unwrap(), NameGone::Ended);
        assert_eq!(ended(&records, &cell, db, &lost(None)).await.unwrap(), NameGone::Unknown);
        let lost = lost(Some(heir(successor.0.as_u128())));
        let told = NameGone::lost(db, &LossRecord::decided(successor, None));
        assert_eq!(ended(&records, &cell, db, &lost).await.unwrap(), told, "a loss without its record names the successor and no cut");

        let born = NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap());
        records.create_named(&cell, db, &born).await.unwrap();
        assert_eq!(headless(&records, &cell, db).await.unwrap(), NameGone::UnderWay);
        let told = routed_binding(&records, &cell, db, born, |_, _| Ok(true)).await.unwrap();
        assert!(matches!(told, Err(BindingRefusal::Gone(NameGone::UnderWay))), "a birth publishes its route after its record");
        records.forget_named(&cell, db).await.unwrap();
        assert_eq!(headless(&records, &cell, db).await.unwrap(), NameGone::Unknown);
    }
}
