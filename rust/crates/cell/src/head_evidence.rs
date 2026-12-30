//! Read-only evidence of a cell's durable head, usable without an attached database.

use crate::cell_bridge::standing_admission::StandingAdmission;
use rtdb_cell_registers::{
    pool_logs::{PoolLogs, ScopedLog},
    records::{
        CommittedRestore, ControlRecords, DatabaseEnd, Departure, LossRecord, LossStage, NameRecord, NamedRecord, RouteGeneration,
        SurvivingCut,
    },
    registers::Registers,
    standing::{KeptSeal, Standing, TerminalDecision},
};
use rtdb_frame_evidence::frame_header::RestoredRecordOpening;
use rtdb_history::attachment::access::AttachmentAccess;
use rtdb_log::CommittedPacket;
use rtdb_reclaim_ledger::receipt_seals;
use rtdb_storage_encoding::coord::{Lsn, WriterEpoch};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::error::{Anomaly, Result};

use crate::floor_evidence::{FloorEvidence, birth_packet, restorable_floor};
use crate::observed::{LogPlace, Observed, end_position};
use rtdb_cell_records::gone_answer::{GoneAnswer, HeadSeen, gone_answer};
use crate::stored_seal_history::StoredSealHistory;
use rtdb_cell_records::head_look::told_end::{EndRead, LossRead, NameRead, ToldEnd, told_end};

#[path = "head_evidence_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod head_evidence_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod cut_check_step;
#[path = "head_evidence_w33_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod head_evidence_w33_step;

use head_evidence_step::{NameStanding, is_recorded_drop, name_standing};
use head_evidence_w33_step::{Bound, bound_to};

/// What one read says of `db` in the pool of `log`. An id without a birth is refused.
pub async fn observe(records: &ControlRecords, cell: &Cell, log: &ScopedLog, db: Db) -> Result<Observed> {
    let observed = Observed::read(records, cell, log, db).await?.ok_or_else(rtdb_log::no_head)?;
    if observed.standing == Standing::Ended(TerminalDecision::Unborn) {
        return Err(Anomaly::from_code(rtdb_log::errors::RETIRED_UNBORN, format!("{db} was retired before its birth")));
    }
    Ok(observed)
}

/// Whether a read that names the writer epoch `asked` may be served over `observed`.
pub fn require_scope(log: &ScopedLog, observed: &Observed, asked: u64) -> Result<()> {
    observed.record.value.require_not_moving()?;
    let (db, epoch) = (log.scope.db(observed.db.0), observed.writer_epoch());
    if !cut_check_step::before_first_writer(epoch, asked) { return observed.standing.require_reader_scope(&db, WriterEpoch(epoch), asked); }
    // No writer had the seat yet. Heads tells epoch 0 of such a database, and a reader may name it.
    observed.standing.require_unquarantined(observed.db)?;
    observed.standing.require_not_resuming()?;
    observed.standing.writer_admission().require_unsuspended(&db)
}

/// The receipt that the cell keeps of the packet at which the log is parked. `None` where a later writer opened, or the kept
/// receipt is of another position.
async fn kept_seal(records: &ControlRecords, cell: &Cell, log: &ScopedLog, observed: &Observed, through: Lsn) -> Result<Option<KeptSeal>> {
    let Some(parked) = records.parked_seal(cell, observed.db).await? else { return Ok(None) };
    if !cut_check_step::seal_applies(parked.writer_epoch, observed.writer_epoch()) { return Ok(None); }
    match parked.sealed.opened(log.log.as_ref(), observed.db, through) {
        Ok(_) => Ok(Some(parked.sealed)),
        Err(error) if error.code == rtdb_log::errors::CUT_EVIDENCE => Ok(None),
        Err(error) => Err(error),
    }
}

/// The last restore that a standing names, with what a client checks it by: the packet that holds the restore frame, and the
/// opening of what that frame commits to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShownRestore {
    pub restore: CommittedRestore,
    pub packet: CommittedPacket,
    pub opening: RestoredRecordOpening,
}

/// The writer keeps the evidence of a restore after its frame committed, so a reader in between is told to ask again.
async fn shown_restore(log: &ScopedLog, observed: &Observed, history: Option<&StoredSealHistory>) -> Result<Option<ShownRestore>> {
    let Some(restore) = observed.record.value.last_restore().committed else { return Ok(None) };
    let unavailable = || Anomaly::from_code(rtdb_log::errors::SEAL_UNAVAILABLE, "The evidence of the last restore is unavailable");
    let history = history.ok_or_else(unavailable)?;
    let kept = receipt_seals::restore_opening(history.store(), &history.domain, observed.db.0, Lsn(restore.frame), log.log.as_ref())
        .await?.ok_or_else(unavailable)?;
    let fields = &kept.opening.fields;
    if !cut_check_step::same_cut(fields.cap_position.0, fields.cap_time_micros, restore.target.position, restore.target.time_micros) {
        return Err(Anomaly::from_code(rtdb_log::errors::HEAD_DAMAGED, "The restore frame and the standing name different cuts"));
    }
    Ok(Some(ShownRestore { restore, packet: kept.packet, opening: kept.opening }))
}

pub struct Binding {
    pub db: Db,
    pub name: Option<String>,
    pub pool: Pool,
    /// RTDB's route generation of the route that named `pool`.
    pub route_generation: RouteGeneration,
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
    Moved { pool: Pool, route_generation: RouteGeneration },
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

/// What a reader of `db` is told where no end was read of its standing, from its recorded loss, its recorded drop (`kept`) and
/// its name. [`told_end`] decides it.
fn told(db: Db, loss: Option<&LossRecord>, kept: bool, state: Option<&NameRecord>) -> NameGone {
    let bound = state.and_then(NameRecord::serving);
    let (loss_read, name) = (loss_read_of(loss), name_read_of(db, loss, state));
    match (told_end(EndRead::Silent, kept, loss_read, name), loss, bound) {
        (ToldEnd::Dropped, ..) => NameGone::Dropped,
        (ToldEnd::Ended, ..) => NameGone::Ended,
        (ToldEnd::Lost, Some(loss), _) => NameGone::lost(db, loss),
        (ToldEnd::Rebound, _, Some(other)) => NameGone::Rebound(*other.0.as_bytes()),
        (ToldEnd::UnderWay, ..) => NameGone::UnderWay,
        (ToldEnd::Unknown | ToldEnd::Lost | ToldEnd::Rebound, ..) => NameGone::Unknown,
    }
}

/// What is told of `db`, whose standing was read and has not ended, or was not read, by the name that it was asked for.
pub(crate) fn told_by_name(db: Db, state: Option<&NameRecord>) -> NameGone { told(db, None, false, state) }

/// How `db` ended. `None` for a database that lives, and for an id under which none was ever born.
pub(crate) async fn database_end(records: &ControlRecords, cell: &Cell, db: Db) -> Result<Option<DatabaseEnd>> {
    let Some(record) = records.read_standing(cell, db).await? else { return Ok(None) };
    let Standing::Ended(decision) = record.value.standing()? else { return Ok(None) };
    let loss = match decision {
        TerminalDecision::Lost { .. } => records.loss_record(cell, db).await?,
        TerminalDecision::Unborn | TerminalDecision::Dropped { .. } | TerminalDecision::Sealed { .. } => None,
    };
    Ok(DatabaseEnd::decided(&decision, loss))
}

/// What a reader of the ended `db` is told. A database that lives tells nothing.
pub(crate) async fn ended(records: &ControlRecords, cell: &Cell, db: Db) -> Result<NameGone> {
    Ok(database_end(records, cell, db).await?.map_or(NameGone::Unknown, |end| NameGone::of_end(db, &end)))
}

/// What is told of `db`, which has no standing, to a caller who may read it.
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
    let Some(rtdb_cell_registers::records::DatabaseBinding { birth, access }) = records.binding(cell, db).await? else {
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
        db, loss.as_ref(), drop_kept(records, cell, db).await?, current_name.as_ref(),
    )))
}

/// Why `name` in the pool of the route does not serve `db`, or `None` where it does.
async fn name_refusal(records: &ControlRecords, cell: &Cell, db: Db, pool: &Pool, name: &str) -> Result<Option<BindingRefusal>> {
    let state = records.name(pool, name).await?.map(|observed| observed.value);
    let own = state.as_ref().and_then(NameRecord::serving).map(|served| served == db);
    match name_standing(matches!(state, Some(NameRecord::Moved { .. })), own) {
        NameStanding::Serves => Ok(None),
        NameStanding::Moving =>
            Err(Anomaly::from_code(rtdb_cell_registers::errors::MOVE_IN_FLIGHT, format!("{db}'s route does not name its pool yet; retry"))),
        NameStanding::Gone => {
            let loss = records.loss_record(cell, db).await?;
            let dropped = records.dropped(pool, db).await?.is_some() || drop_kept(records, cell, db).await?;
            Ok(Some(BindingRefusal::Gone(told(db, loss.as_ref(), dropped, state.as_ref()))))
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
    if !covers(&pool, &rtdb_domain::feed_key::at_birth(&named.feed_key, db.0))? { return Ok(Err(BindingRefusal::Unauthorized)); }
    if let Some(name) = named.name.as_deref()
        && let Some(refusal) = name_refusal(records, cell, db, &pool, name).await?
    {
        return Ok(Err(refusal));
    }
    Ok(Ok(Binding { db, name: named.name, pool, route_generation, feed_key: named.feed_key }))
}

pub enum ConfirmedKind {
    Awake { restorable_floor: FloorEvidence },
    Parked {
        through: Lsn,
        /// The digest of the root that the log goes on from. The root itself lies in its object, which is not read here.
        root: [u8; 32],
        /// What the log acknowledged of the parked cut. `None` where the writer that parked it did not live to keep it.
        sealed: Option<KeptSeal>,
        restorable_floor: FloorEvidence,
    },
    /// The database left the pool read: the route's pool and generation.
    Moved { pool: Pool, route_generation: RouteGeneration },
    Retired,
}

pub struct ConfirmedHead {
    /// The revision of the standing.
    pub version: u64,
    pub writer_epoch: WriterEpoch,
    /// The last position of the log. Zero where the database left the pool read, which no longer has the log to ask.
    pub position: u64,
    /// The instant of the parked cut, as its writer stated it. An open log states none.
    pub time_micros: Option<i64>,
    pub birth: Option<CommittedPacket>,
    pub last_restore: Option<ShownRestore>,
    pub kind: ConfirmedKind,
}

impl ConfirmedHead {
    /// A database that no log of the pool read serves. It states neither its birth nor its last restore.
    fn gone(observed: &Observed, position: u64, kind: ConfirmedKind) -> Self {
        Self {
            version: observed.version(), writer_epoch: WriterEpoch(observed.writer_epoch()), position,
            time_micros: None, birth: None, last_restore: None, kind,
        }
    }
}

fn departure_kind(departure: Departure) -> ConfirmedKind {
    match departure {
        Departure::Moved(route) => ConfirmedKind::Moved { pool: route.pool, route_generation: route.generation },
        Departure::Gone => ConfirmedKind::Retired,
    }
}

pub async fn read(
    logs: &dyn PoolLogs, registers: &Registers, cell: &Cell, pool: &Pool, db: Db, writer_epoch: Option<u64>,
    history: Option<&StoredSealHistory>,
) -> Result<ConfirmedHead> {
    let records = registers.control_records();
    let log = logs.of(pool).await?;
    let observed = observe(&records, cell, &log, db).await?;
    observed.record.value.require_not_moving()?;
    use head_evidence_step::HeadRead;
    let end = match &observed.standing {
        Standing::Ended(decision) => Some(end_position(decision)),
        Standing::Live { .. } => None,
    };
    match head_evidence_step::head_read_step(end, observed.left()) {
        HeadRead::Retired(at) => return Ok(ConfirmedHead::gone(&observed, at, ConfirmedKind::Retired)),
        HeadRead::Departure => {
            let kind = departure_kind(records.departure(cell, pool, db, observed.life()).await?);
            return Ok(ConfirmedHead::gone(&observed, 0, kind));
        }
        HeadRead::Local => {}
    }
    if let Some(epoch) = writer_epoch { require_scope(&log, &observed, epoch)?; }
    let position = observed.position(&log).await?.0;
    let birth = birth_packet(&log, &observed, history).await?;
    let last_restore = shown_restore(&log, &observed, history).await?;
    let restorable_floor = restorable_floor(&log, &observed, birth.as_ref(), history).await?;
    let kind = local_kind(&records, cell, &log, &observed, restorable_floor).await?;
    Ok(ConfirmedHead {
        version: observed.version(), writer_epoch: WriterEpoch(observed.writer_epoch()), position,
        time_micros: observed.parked_end().and_then(|end| end.time_micros),
        birth, last_restore, kind,
    })
}

async fn local_kind(
    records: &ControlRecords, cell: &Cell, log: &ScopedLog, observed: &Observed, restorable_floor: FloorEvidence,
) -> Result<ConfirmedKind> {
    Ok(match &observed.log {
        LogPlace::Writing(_) => ConfirmedKind::Awake { restorable_floor },
        LogPlace::Parked { through, digest } => ConfirmedKind::Parked {
            through: *through, root: *digest, sealed: kept_seal(records, cell, log, observed, *through).await?, restorable_floor,
        },
        LogPlace::Returning => return Err(crate::observed::coming_back(observed.db)),
        LogPlace::Over { .. } | LogPlace::Absent => return Err(end_unsettled(observed.db)),
    })
}

/// The log is over and the standing does not say why yet. The act that ends the database writes it next.
pub(crate) fn end_unsettled(db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::TERMINAL_EVIDENCE_UNSETTLED, format!("{db} takes no record any more and its end is not recorded yet; retry"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{cell_logs::CellLogs, hosted_cell::HostedCell};

    use rtdb_cell_registers::records::{DropBasis, DropCounters, DropOrder, DropOrigin, DropRecord, EndingOrder};

    fn unbound_drop() -> EndingOrder {
        EndingOrder::Drop(DropOrder {
            name: None, quarantine: None, last_masking: 3,
            record: DropRecord {
                unreadable_by_micros: 90, admitted_at_micros: None, origin: DropOrigin::default(), basis: DropBasis::Unbound,
                counters: DropCounters::default(),
            },
        })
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
        assert_eq!(told(db, None, false, Some(&NameRecord::bound(other))), NameGone::Rebound(*other.0.as_bytes()));
        // A loss that is sealed and not recorded yet looks like this, so none of them may be called a drop.
        for state in [None, Some(NameRecord::bound(db)), Some(NameRecord::Dropped { db }), Some(NameRecord::Dropped { db: other })] {
            assert_eq!(told(db, None, false, state.as_ref()), NameGone::UnderWay, "no record of an end: {state:?}");
        }
        for state in [None, Some(NameRecord::bound(db)), Some(NameRecord::bound(other)), Some(NameRecord::Dropped { db: other })] {
            assert_eq!(told(db, None, true, state.as_ref()), NameGone::Dropped, "the recorded drop outlives the name: {state:?}");
        }
        for state in [Some(NameRecord::bound(successor)), Some(NameRecord::bound(other)), Some(NameRecord::Dropped { db: successor }), None] {
            assert_eq!(told(db, Some(&lost), false, state.as_ref()), lost_to, "a loss is its End's decision, whatever the name binds since: {state:?}");
        }
        assert_eq!(told(db, Some(&pending), false, Some(&NameRecord::bound(successor))), lost_to, "only the seal moves the name to the successor");
        assert_eq!(told(db, Some(&pending), false, Some(&NameRecord::bound(db))), lost_to, "only the seal ends a database its name binds");
        assert_eq!(told(db, Some(&pending), false, Some(&NameRecord::bound(other))), NameGone::Rebound(*other.0.as_bytes()),
            "a pending loss the name never reached proves nothing");
        assert_eq!(told(db, Some(&pending), false, Some(&NameRecord::Dropped { db })), NameGone::UnderWay, "the standing tells the end");
    }

    #[tokio::test]
    async fn a_database_without_a_first_writer_is_read_at_epoch_zero_until_a_writer_opens() {
        let cell = HostedCell::new(std::sync::Arc::new(|| rtdb_value::timestamp::Timestamp(10)));
        let id = uuid::Uuid::from_u128(1);
        cell.create(id).await;
        let log = cell.logs().observer_pool();
        let read = || async { observe(&cell.records(), &CellLogs::cell(), &log, Db(id)).await.unwrap() };
        let unwritten = read().await;
        assert_eq!(unwritten.writer_epoch(), 0);
        require_scope(&log, &unwritten, 0).unwrap();
        assert_eq!(require_scope(&log, &unwritten, 1).unwrap_err().code, rtdb_domain::errors::WRITER_EPOCH_STALE);

        let _writer = cell.writer(id, 1).await;
        let written = read().await;
        require_scope(&log, &written, written.writer_epoch()).unwrap();
        assert_eq!(require_scope(&log, &written, 0).unwrap_err().code, rtdb_domain::errors::WRITER_EPOCH_STALE);
    }

    #[tokio::test]
    async fn only_the_end_of_a_drop_is_told_as_a_drop() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let (cell, db, unborn) = (Cell::new("c1"), Db(uuid::Uuid::from_u128(1)), Db(uuid::Uuid::from_u128(2)));
        assert_eq!(ended(&records, &cell, db).await.unwrap(), NameGone::Unknown, "nothing was born");
        records.create_standing(&cell, db, &Standing::at_birth()).await.unwrap();
        assert_eq!(ended(&records, &cell, db).await.unwrap(), NameGone::Unknown, "a database that lives has no end");
        let live = records.read_standing(&cell, db).await.unwrap().unwrap();
        records.end_at(&cell, &live, 3, unbound_drop()).await.unwrap();
        assert_eq!(ended(&records, &cell, db).await.unwrap(), NameGone::Dropped);
        records.retire_unborn(&cell, unborn).await.unwrap();
        assert_eq!(database_end(&records, &cell, unborn).await.unwrap(), None, "no database ended under an id retired before its birth");
    }

    #[tokio::test]
    async fn a_birth_under_way_is_not_told_as_an_end() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let (cell, db) = (Cell::new("c1"), Db(uuid::Uuid::from_u128(1)));
        let born = NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap());
        records.create_named(&cell, db, &born).await.unwrap();
        assert_eq!(headless(&records, &cell, db).await.unwrap(), NameGone::UnderWay);
        let told = routed_binding(&records, &cell, db, born, |_, _| Ok(true)).await.unwrap();
        assert!(matches!(told, Err(BindingRefusal::Gone(NameGone::UnderWay))), "a birth publishes its route after its record");
        records.forget_named(&cell, db).await.unwrap();
        assert_eq!(headless(&records, &cell, db).await.unwrap(), NameGone::Unknown);
    }
}
