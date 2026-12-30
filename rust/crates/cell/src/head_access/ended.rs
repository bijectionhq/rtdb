//! How a database ended, for a caller who asks for a statement that the pool signs. The standing tells the end, and the route or
//! the logs tell which pool holds the database.

use rtdb_cell_registers::records::{
    ControlRecords, DatabaseEnd, DropOrder, EndedAt, EndedDatabase, EndingOrder, LossRecord, LossStage, NamedRecord, StandingRecord,
};
use rtdb_cell_registers::standing::{Standing, TerminalDecision};
use rtdb_domain::tenant::TenantMember;
use rtdb_cell_records::head_look::told_end::{AudienceRead, EndRead, EndStatement, HeadLook, KeptEnd, hears_end, state_end, terminal_look_step};
use rtdb_log::StorageRefusal;
use rtdb_reclaim_ledger::collection::CollectionRecords;
use rtdb_storage_encoding::coord::{DatabaseId, Version};
use std::collections::BTreeSet;
use {rtdb_domain::end_order::DropOrdered, rtdb_value::error::{Anomaly, Code, Result}};
use uuid::Uuid;

use super::{Db, DatabaseOpener, HeadAccess, Pool};
use crate::observed::end_position;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ended_step;

use ended_step::{EndFacts, Look};

/// Databases whose standing contradicts what a record says of the end.
pub const END_DISAGREES_TOTAL: &str = "rtdb_database_end_disagrees_total";

/// Metric name and anomaly code for each series a host registers at startup.
pub const METRICS: [(&str, Code); 1] = [(END_DISAGREES_TOTAL, rtdb_cell_registers::errors::TERMINAL_EVIDENCE_UNSETTLED)];

/// The answer to a question for a signed statement of the end of a database.
#[derive(Debug)]
pub enum EndAnswer {
    /// The caller may not hear of the database, or none was ever born under the id.
    Unknown,
    /// The standing or the pool could not be read, or no standing is there yet.
    AskAgain(Option<Anomaly>),
    /// `pool` holds the database, which lives.
    NotEnded { pool: Pool },
    /// The end names no kind.
    Unexplained,
    /// The standing and a record contradict each other. The text names no database and no person.
    Disagreement(String),
    Ended(Box<StatedEnd>),
}

/// What a pool may sign of an end. Every field is read from the standing, except the pool, the time when the end was
/// recorded, and for a loss the cut that its record keeps.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StatedEnd {
    /// The pool that holds the database.
    pub pool: Pool,
    pub end: DatabaseEnd,
    /// The revision of the standing that records the end.
    pub head_version: u64,
    pub position: u64,
    pub unreadable_by_micros: Option<i64>,
    /// The drop was admitted at this time or later.
    pub dropped_at_micros: Option<i64>,
    /// The order that ended the database. `None` where the end is no drop.
    pub ordered: Option<DropOrdered>,
    /// When the control process recorded the end, by its own clock. `None` until disposal.
    pub recorded_at_millis: Option<i64>,
    /// What a loss lost, with the pins that ended with it. `None` for any other end, and until a pass recorded it, which it
    /// does before anything of the lost database goes. The pool does not sign it.
    pub lost_cut: Option<StatedLostCut>,
}

/// What a caller may learn from the recorded cut. The log position stays with the ledger.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StatedLostCut {
    pub successor: Uuid,
    pub end_version: Version,
    pub sealed_at_end: bool,
    pub pin_ids: BTreeSet<[u8; 32]>,
    /// If the list is incomplete, every pin on the lost database counts as lost.
    pub complete: bool,
}

impl StatedEnd {
    fn of(pool: &Pool, end: DatabaseEnd, head_version: u64, position: u64, drop: Option<SelectedDrop>) -> Self {
        Self {
            pool: pool.clone(), end, head_version, position,
            unreadable_by_micros: drop.map(|drop| drop.unreadable_by_micros), dropped_at_micros: drop.and_then(|drop| drop.dropped_at_micros),
            ordered: drop.map(|drop| drop.ordered), recorded_at_millis: None, lost_cut: None,
        }
    }

    /// Whether `kept` tells the same of this end. A fact that an older build did not record is no contradiction.
    fn same_facts(&self, kept: &EndedDatabase) -> bool {
        let pool = kept.access.as_ref().map(|access| access.pool == self.pool);
        ended_step::facts_agree(pool, kept.at.as_ref().map(|at| ended_step::end_agrees(recorded_facts(at), self.facts())))
    }

    fn facts(&self) -> EndFacts {
        EndFacts {
            head_version: self.head_version, position: self.position,
            unreadable_by: self.unreadable_by_micros, dropped_at: self.dropped_at_micros,
            ordered: self.ordered.map(|ordered| match ordered { DropOrdered::By(_) => true, DropOrdered::ByNobody => false }),
        }
    }
}

fn recorded_facts(at: &EndedAt) -> EndFacts {
    EndFacts {
        head_version: at.head_version, position: at.position,
        unreadable_by: at.unreadable_by_micros, dropped_at: at.dropped_at_micros, ordered: at.ordered,
    }
}

/// The successor of a lost database.
fn heir_of(end: &DatabaseEnd) -> Option<u128> {
    match end {
        DatabaseEnd::Lost(loss) => Some(loss.successor.0.as_u128()),
        DatabaseEnd::Dropped | DatabaseEnd::Ended => None,
    }
}

/// The end that `decision` states. The record of a loss adds the shared cut, where it names the same successor. `None` for an id
/// that was retired unborn.
fn decided_end(decision: &TerminalDecision, loss: Option<&LossRecord>) -> Option<DatabaseEnd> {
    let shared = match decision {
        TerminalDecision::Lost { successor, .. } => loss
            .filter(|loss| ended_step::names_heir(Some(successor.as_u128()), loss.successor.0.as_u128()))
            .map(|loss| LossRecord::decided(loss.successor, loss.surviving)),
        TerminalDecision::Unborn | TerminalDecision::Dropped { .. } | TerminalDecision::Sealed { .. } => None,
    };
    DatabaseEnd::decided(decision, shared)
}

fn kind_of(end: &DatabaseEnd) -> EndRead {
    match end {
        DatabaseEnd::Dropped => EndRead::Dropped,
        DatabaseEnd::Ended => EndRead::Ended,
        DatabaseEnd::Lost(_) => EndRead::Lost,
    }
}

/// What the records beside the standing say. A pending loss proves nothing before its seal.
fn kept_end(kept: Option<&EndedDatabase>, loss: Option<&LossRecord>, read: Option<&StatedEnd>) -> KeptEnd {
    match (kept, loss) {
        (Some(kept), _) =>
            KeptEnd::Recorded { kind: kind_of(&kept.end), same_facts: read.is_some_and(|read| read.same_facts(kept)) },
        (None, Some(loss)) if loss.stage == LossStage::Decided => {
            let named = |read: &StatedEnd| ended_step::names_heir(heir_of(&read.end), loss.successor.0.as_u128());
            KeptEnd::Recorded { kind: EndRead::Lost, same_facts: read.is_some_and(named) }
        }
        (None, _) => KeptEnd::Unrecorded,
    }
}

/// What the cell knows of a database.
pub(super) enum OwnHead {
    Absent,
    /// The id was retired before any birth.
    Unborn,
    Settled(Box<SettledHead>),
}

/// A standing and the pool that holds its database.
pub(super) struct SettledHead {
    pub(super) pool: Pool,
    record: StandingRecord,
    standing: Standing,
}

/// The pools that can hold a database.
pub(super) enum ReadThrough {
    /// The route names it.
    Route(Pool),
    /// The database has no route. A lost one has none once its name passed on. The log of one of these pools has it: the one that
    /// it was reserved in, or the one of its heir.
    Domain { first: Pool, then: Option<Pool> },
}

impl ReadThrough {
    pub(super) fn pool(&self) -> &Pool {
        match self { Self::Route(pool) | Self::Domain { first: pool, .. } => pool }
    }
}

/// What decides whether a caller hears the end of a database, and which pools can hold the database.
struct AskedEnd {
    same_birth: bool,
    audience: AudienceRead,
    through: ReadThrough,
    kept: Option<EndedDatabase>,
}

/// What a look at the standing says of the end.
struct LookedEnd {
    look: HeadLook,
    pool: Pool,
    stated: Option<StatedEnd>,
    /// Why the standing or the pool was not read.
    unread: Option<Anomaly>,
}

impl LookedEnd {
    fn silent(look: HeadLook, pool: &Pool, unread: Option<Anomaly>) -> Self {
        Self { look, pool: pool.clone(), stated: None, unread }
    }

    /// What `head` says, looked for from the pool `through`.
    fn of(head: Result<OwnHead>, through: &Pool, loss: Option<&LossRecord>) -> Self {
        let settled = match head {
            Ok(OwnHead::Settled(settled)) => settled,
            Ok(OwnHead::Absent) => return Self::silent(HeadLook::Absent, through, None),
            Ok(OwnHead::Unborn) => return Self::silent(HeadLook::Unborn, through, None),
            Err(error) => return Self::silent(HeadLook::Unread, through, Some(error)),
        };
        let SettledHead { pool, record, standing } = *settled;
        let decision = match standing {
            Standing::Live { .. } => return Self::silent(HeadLook::Read(EndRead::Silent), &pool, None),
            Standing::Ended(decision) => decision,
        };
        let drop = match &decision {
            TerminalDecision::Dropped { .. } => match selected_drop(record.end_order()) {
                Ok(drop) => Some(drop),
                Err(error) => return Self::silent(HeadLook::Unread, &pool, Some(error)),
            },
            TerminalDecision::Sealed { .. } | TerminalDecision::Lost { .. } | TerminalDecision::Unborn => None,
        };
        let stated = decided_end(&decision, loss)
            .map(|end| StatedEnd::of(&pool, end, record.revision(), end_position(&decision), drop));
        let look = terminal_look_step(stated.as_ref().map(|stated| kind_of(&stated.end)));
        Self { look, pool, stated, unread: None }
    }

    /// The answer that carries `statement`. `recorded_at_millis` is when the kept record of the end was written.
    fn answer(self, statement: EndStatement, recorded: KeptEnd, recorded_at_millis: Option<i64>) -> EndAnswer {
        let look = self.look;
        match (statement, self.stated) {
            (EndStatement::Unknown, _) => EndAnswer::Unknown,
            (EndStatement::NotEnded, _) => EndAnswer::NotEnded { pool: self.pool },
            (EndStatement::Unexplained, _) => EndAnswer::Unexplained,
            (EndStatement::Disagreement, _) => EndAnswer::Disagreement(format!("The standing reads {look:?} and the record says {recorded:?}")),
            (EndStatement::Sign(_), Some(stated)) => EndAnswer::Ended(Box::new(StatedEnd { recorded_at_millis, ..stated })),
            (EndStatement::AskAgain | EndStatement::Sign(_), _) => EndAnswer::AskAgain(self.unread),
        }
    }
}

/// Adds to the end of the lost `db` the cut that a pass recorded for exactly this loss. An end whose cut could not be read is
/// not told: silence would say that nothing is recorded yet.
async fn with_lost_cut(answer: EndAnswer, db: Db, inventory: Option<&DatabaseOpener>) -> EndAnswer {
    let stated = match answer {
        EndAnswer::Ended(stated) => stated,
        other => return other,
    };
    let Some(heir) = heir_of(&stated.end) else { return EndAnswer::Ended(stated) };
    let Some(inventory) = inventory else { return EndAnswer::AskAgain(None) };
    match CollectionRecords::new(inventory.store().as_ref()).lost_cut(db.0).await {
        Ok(Some(cut)) if cut.successor.as_u128() != heir => {
            EndAnswer::Disagreement("The standing and the record of the lost cut name different successors".to_owned())
        }
        Ok(lost_cut) => EndAnswer::Ended(Box::new(StatedEnd {
            lost_cut: lost_cut.map(|cut| StatedLostCut {
                successor: cut.successor,
                end_version: cut.end_version,
                sealed_at_end: false,
                pin_ids: cut.pins_lost.pin_ids,
                complete: cut.pins_lost.complete,
            }),
            ..*stated
        })),
        Err(error) => EndAnswer::AskAgain(Some(error)),
    }
}

impl HeadAccess {
    /// `None` where no record names a pool of the storage domain of `db`.
    pub(super) async fn read_through(&self, records: &ControlRecords, db: Db, birth: &NamedRecord) -> Result<Option<ReadThrough>> {
        if let Some(route) = records.read_route(&self.cell, db).await? { return Ok(Some(ReadThrough::Route(route.value.pool))); }
        let reserved = birth.provisioned.as_ref().map(|reserved| reserved.pool.clone());
        let heir = self.heir_pool(records, db).await?;
        Ok(match (reserved, heir) {
            (Some(first), then) => Some(ReadThrough::Domain { then: then.filter(|heir| *heir != first), first }),
            (None, Some(first)) => Some(ReadThrough::Domain { first, then: None }),
            (None, None) => None,
        })
    }

    /// The pool of the database that carries the lost `db` on. `None` where `db` is not lost, or nothing tells the pool.
    async fn heir_pool(&self, records: &ControlRecords, db: Db) -> Result<Option<Pool>> {
        let Some(loss) = records.loss_record(&self.cell, db).await? else { return Ok(None) };
        // A successor starts in the pool of the database that it continues, and a move stays in the storage domain.
        Ok(match records.read_route(&self.cell, loss.successor).await? {
            Some(route) => Some(route.value.pool),
            None => records.ended(&self.cell, loss.successor).await?.and_then(|ended| ended.access).map(|access| access.pool),
        })
    }

    /// The standing of `db`, with the pool that holds it. The standing names no pool. Where no route does either, the pool is the
    /// one whose log has the database.
    pub(super) async fn own_head(&self, records: &ControlRecords, db: Db, through: &ReadThrough) -> Result<OwnHead> {
        let Some(record) = records.read_standing(&self.cell, db).await? else { return Ok(OwnHead::Absent) };
        let record = record.value;
        let standing = record.standing()?;
        if matches!(standing, Standing::Ended(TerminalDecision::Unborn)) { return Ok(OwnHead::Unborn); }
        let pool = match through {
            ReadThrough::Route(pool) => pool.clone(),
            ReadThrough::Domain { first, then } => self.holding_pool(db, first, then.as_ref()).await?,
        };
        Ok(OwnHead::Settled(Box::new(SettledHead { pool, record, standing })))
    }

    /// The first of the pools whose log has `db`. A later look can find it where neither has it now, because it may be moving.
    async fn holding_pool(&self, db: Db, first: &Pool, then: Option<&Pool>) -> Result<Pool> {
        let (mut pool, mut then) = (first, then);
        loop {
            let state = self.logs.of(pool).await?.log.state(DatabaseId::from(db.0)).await.map_err(StorageRefusal::anomaly)?;
            match (ended_step::after_look(state.is_some(), u32::from(then.is_some())), then.take()) {
                (Look::Settled, _) => return Ok(pool.clone()),
                (Look::Again(_), Some(next)) => pool = next,
                (Look::Again(_) | Look::Nowhere, _) => return Err(StorageRefusal::Transient.anomaly()),
            }
        }
    }

    /// What the records say of `db` and of the caller. `None` where none tells of it, or none names a pool that can
    /// hold it.
    async fn asked_end(
        &self, records: &ControlRecords, db: Db, member: Option<TenantMember<'_>>, birth_key: &[u8],
    ) -> Result<Option<AskedEnd>> {
        let named = records.binding(&self.cell, db).await?;
        let kept = records.ended(&self.cell, db).await?;
        let kept_pool = kept.as_ref().and_then(|kept| kept.access.as_ref()).map(|access| ReadThrough::Route(access.pool.clone()));
        let (same_birth, audience, through) = match (&named, &kept) {
            (Some(named), _) => {
                let admitted = ended_step::is_admitted(named.access.is_hidden(), named.access.admits(member));
                (rtdb_domain::feed_key::at_birth(&named.birth.feed_key, db.0) == birth_key,
                    if admitted { AudienceRead::Admits } else { AudienceRead::Refuses },
                    match self.read_through(records, db, &named.birth).await? {
                        Some(ReadThrough::Route(pool)) => Some(ReadThrough::Route(pool)),
                        // The disposal removed the log and kept the pool, so no look finds what the record tells.
                        unrouted => kept_pool.or(unrouted),
                    })
            }
            (None, Some(kept)) => {
                let realm = rtdb_domain::names::CellName::try_from(self.cell.to_string())?;
                (kept.was_born_with(db, birth_key), kept.audience(db, &realm, member), kept_pool)
            }
            (None, None) => return Ok(None),
        };
        Ok(through.map(|through| AskedEnd { same_birth, audience, through, kept }))
    }

    /// How `database` ended, for a pool that signs it. `birth_key` is the key that the caller says it was born with. It keeps
    /// one incarnation of an id from being taken for another, and admits nobody.
    ///
    /// The caller hears it under the rule of [`Self::told_end`]. The standing is read in every case, also where disposal keeps the
    /// end, so a wrong record is not signed. That does not replace the look at the standing of the system that deletes on it.
    /// `inventory` reads what a loss lost, and a node without one tells no loss.
    pub async fn stated_end(
        &self, database: Uuid, member: Option<TenantMember<'_>>, covers: impl Fn(&Pool, &[u8]) -> Result<bool>, birth_key: &[u8],
        inventory: Option<&DatabaseOpener>,
    ) -> Result<EndAnswer> {
        let db = Db(database);
        let records = self.registers.control_records();
        let Some(AskedEnd { same_birth, audience, through, kept }) = self.asked_end(&records, db, member, birth_key).await? else {
            return Ok(EndAnswer::Unknown);
        };
        let unrouted = matches!(through, ReadThrough::Domain { .. });
        let covered = covers(through.pool(), birth_key)?;
        // The pool of a database without a route is known only once its log was looked for. No other caller costs a read.
        if !hears_end(same_birth, audience, ended_step::may_look(covered, unrouted)) { return Ok(EndAnswer::Unknown); }

        let head = self.own_head(&records, db, &through).await;
        let holder = match &head {
            Ok(OwnHead::Settled(settled)) if unrouted => Some(covers(&settled.pool, birth_key)?),
            _ => None,
        };
        let heard = hears_end(same_birth, audience, ended_step::covers_holder(covered, holder));
        let loss = records.loss_record(&self.cell, db).await?;
        let looked = LookedEnd::of(head, through.pool(), loss.as_ref());
        let recorded = kept_end(kept.as_ref(), loss.as_ref(), looked.stated.as_ref());
        let statement = state_end(heard, looked.look, recorded);
        let answer = looked.answer(statement, recorded, kept.and_then(|kept| kept.at).map(|at| at.recorded_at_millis));
        Ok(with_lost_cut(answer, db, inventory).await)
    }
}

/// What the order of a drop says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SelectedDrop {
    unreadable_by_micros: i64,
    dropped_at_micros: Option<i64>,
    ordered: DropOrdered,
}

/// The drop that ended a database, by the order that its standing keeps. A drop without its order is damaged, and nobody is told
/// anything of it.
fn selected_drop(ending: Option<&EndingOrder>) -> Result<SelectedDrop> {
    let Some(ending @ EndingOrder::Drop(DropOrder { record, .. })) = ending else {
        return Err(Anomaly::from_code(rtdb_log::errors::HEAD_DAMAGED, "The standing of a dropped database keeps no order of a drop"));
    };
    Ok(SelectedDrop {
        unreadable_by_micros: record.unreadable_by_micros, dropped_at_micros: record.admitted_at_micros,
        ordered: ending.shown()?.map_or(DropOrdered::ByNobody, DropOrdered::By),
    })
}

#[cfg(test)]
mod tests {
    use rtdb_cell_registers::records::{DropBasis, DropOrigin, DropRecord, EndedAccess, SurvivingCut};
    use rtdb_cell_records::head_look::told_end::SignedCause;
    use rtdb_history::attachment::access::AttachmentAccess;

    use super::*;

    const DB: Db = Db(Uuid::from_u128(7));

    const DROPPED: TerminalDecision = TerminalDecision::Dropped { end_position: 9 };

    fn read(decision: &TerminalDecision, loss: Option<&LossRecord>, drop: Option<SelectedDrop>) -> StatedEnd {
        StatedEnd::of(&Pool::new("pool"), decided_end(decision, loss).unwrap(), 4, end_position(decision), drop)
    }

    fn kept(kind: DatabaseEnd, pool: &str, at: EndedAt) -> EndedDatabase {
        let birth = NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap());
        EndedDatabase::of(DB, &birth, kind, at, EndedAccess::of(DB, &Pool::new(pool), &AttachmentAccess::Open))
    }

    fn answer(read: &StatedEnd, kept: Option<&EndedDatabase>, loss: Option<&LossRecord>) -> EndStatement {
        state_end(true, HeadLook::Read(kind_of(&read.end)), kept_end(kept, loss, Some(read)))
    }

    #[test]
    fn a_drop_is_signed_only_where_its_record_tells_the_same_end() {
        let record = DropRecord { unreadable_by_micros: 50, admitted_at_micros: Some(20), counters: Default::default(), origin: DropOrigin::default(), basis: DropBasis::Unbound };
        let at = EndedAt::of(4, 9, Some(&record), 80);
        let order = EndingOrder::Drop(DropOrder { name: None, record, quarantine: None, last_masking: 9 });
        let read = read(&DROPPED, None, Some(selected_drop(Some(&order)).unwrap()));
        assert_eq!((read.head_version, read.position, read.dropped_at_micros, read.ordered), (4, 9, Some(20), Some(DropOrdered::ByNobody)));
        let sign = EndStatement::Sign(SignedCause::Dropped);
        assert_eq!(answer(&read, None, None), sign);
        for agrees in [at, EndedAt { dropped_at_micros: None, ordered: None, ..at }] {
            assert_eq!(answer(&read, Some(&kept(DatabaseEnd::Dropped, "pool", agrees)), None), sign);
        }
        for differs in [
            kept(DatabaseEnd::Dropped, "pool", EndedAt { position: 8, ..at }), kept(DatabaseEnd::Dropped, "pool", EndedAt { head_version: 5, ..at }),
            kept(DatabaseEnd::Dropped, "pool", EndedAt { dropped_at_micros: Some(21), ..at }),
            kept(DatabaseEnd::Dropped, "pool", EndedAt { unreadable_by_micros: Some(51), ..at }),
            kept(DatabaseEnd::Dropped, "pool", EndedAt { ordered: Some(true), ..at }),
            kept(DatabaseEnd::Dropped, "elsewhere", at), kept(DatabaseEnd::Ended, "pool", at),
        ] {
            assert_eq!(answer(&read, Some(&differs), None), EndStatement::Disagreement, "{differs:?}");
        }
    }

    #[test]
    fn a_drop_without_its_order_is_damaged_and_an_ordered_one_names_its_order() {
        assert_eq!(selected_drop(None).unwrap_err().code, rtdb_log::errors::HEAD_DAMAGED);
        let record = DropRecord {
            unreadable_by_micros: 50, admitted_at_micros: None, counters: Default::default(), origin: DropOrigin::default(),
            basis: DropBasis::Ordered { expected_version: 3 },
        };
        let order = EndingOrder::Drop(DropOrder { name: Some("orders".to_owned()), record, quarantine: None, last_masking: 9 });
        assert_eq!(selected_drop(Some(&order)).unwrap().ordered, DropOrdered::By(order.shown().unwrap().unwrap()));
    }

    #[test]
    fn a_loss_is_signed_with_the_successor_of_its_standing_and_the_recorded_cut() {
        let heir = Db(Uuid::from_u128(8));
        let lost = TerminalDecision::Lost { successor: heir.0, end_position: 9 };
        let loss = LossRecord::decided(heir, Some(SurvivingCut::at(6, Some(60))));
        let told = read(&lost, Some(&loss), None);
        assert_eq!(told.end, DatabaseEnd::Lost(loss.clone()));
        assert_eq!(answer(&told, None, Some(&loss)), EndStatement::Sign(SignedCause::Lost));

        let other = LossRecord { successor: Db(Uuid::from_u128(9)), ..loss };
        let told = read(&lost, Some(&other), None);
        assert_eq!(told.end, DatabaseEnd::Lost(LossRecord::decided(heir, None)), "the cut of another successor is not told");
        assert_eq!(answer(&told, None, Some(&other)), EndStatement::Disagreement);
        assert_eq!(decided_end(&TerminalDecision::Unborn, None), None);
    }

    #[test]
    fn a_record_of_an_end_contradicts_a_standing_that_lives_or_is_missing() {
        let record = kept(DatabaseEnd::Dropped, "pool", EndedAt::default());
        for look in [HeadLook::Read(EndRead::Silent), HeadLook::Absent, HeadLook::Unborn] {
            assert_eq!(state_end(true, look, kept_end(Some(&record), None, None)), EndStatement::Disagreement);
        }
        assert_eq!(state_end(true, HeadLook::Unread, kept_end(Some(&record), None, None)), EndStatement::AskAgain);
    }
}
