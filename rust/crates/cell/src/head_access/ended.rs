//! The head of a database that may have ended, read through the pool that the head names.

use logkeeper_proto::{Head, Cause, Versioned};
use rtdb_cell_registers::records::{ControlRecords, DatabaseEnd, EndedAt, EndedDatabase, LossRecord, LossStage, NamedRecord};
use rtdb_head_look::told_end::{AudienceRead, EndRead, EndStatement, HeadLook, KeptEnd, hears_end, state_end};
use rtdb_domain::tenant::TenantMember;
use rtdb_log::{DatabaseLog, ended::HeadEnd, refusal::is_retired_unborn};
use rtdb_reclaim_ledger::collection::CollectionRecords;
use rtdb_storage_encoding::coord::Version;
use std::collections::BTreeSet;
use {rtdb_domain::end_order::{DropOrdered, EndOrder}, rtdb_value::error::{Anomaly, Code, Result}};
use uuid::Uuid;

use super::{Db, FootprintInventory, HeadAccess, Pool, keeper_refusal};
use crate::lifecycle::acts::DropEvidence;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ended_step;

use ended_step::{EndFacts, Look};

/// Heads whose End contradicts what a record says of the end.
pub const END_DISAGREES_TOTAL: &str = "rtdb_database_end_disagrees_total";

/// Metric name and anomaly code for each series a host registers at startup.
pub const METRICS: [(&str, Code); 1] = [(END_DISAGREES_TOTAL, rtdb_cell_registers::errors::TERMINAL_EVIDENCE_UNSETTLED)];

/// The answer to a question for a signed statement of the end of a database.
#[derive(Debug)]
pub enum EndAnswer {
    /// The caller may not hear of the database, or none was ever born under the id.
    Unknown,
    /// The head, or the order that its End selected, could not be read, or no head stands yet.
    AskAgain(Option<Anomaly>),
    /// `pool` holds the database, which lives.
    NotEnded { pool: Pool },
    /// The head has an End that names no kind.
    Unexplained,
    /// The head and a record contradict each other. The text names no database and no person.
    Disagreement(String),
    Ended(Box<StatedEnd>),
}

/// What a pool may sign of an end. Every field is read from the head and the order that its End selected, except the time
/// when the end was recorded, and for a loss the cut that its record keeps. The order stays as long as the head that names it, so
/// the answer is the same after disposal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StatedEnd {
    /// The pool that holds the head.
    pub pool: Pool,
    pub end: DatabaseEnd,
    pub head_version: u64,
    pub position: u64,
    pub unreadable_by_micros: Option<i64>,
    /// The drop was admitted at this time or later.
    pub dropped_at_micros: Option<i64>,
    /// The order that made the End, as the head shows it. `None` where the End is no recorded drop.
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
    fn of(pool: &Pool, end: DatabaseEnd, head: &Versioned<Head>, drop: Option<&SelectedDrop>) -> Self {
        Self {
            pool: pool.clone(), end, head_version: head.version.0, position: head.value.recorded().0,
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

/// The End of a database that others carry on, as its head states it. The record of a loss adds the shared cut, where it names
/// the same successor.
fn continued_end(end: &HeadEnd, loss: Option<&LossRecord>) -> Option<DatabaseEnd> {
    match end {
        HeadEnd::Decided(_) => Some(DatabaseEnd::Ended),
        HeadEnd::Lost { successor: Some(successor) } => {
            let heir = successor.db;
            let shared = loss.filter(|loss| ended_step::names_heir(Some(heir.as_u128()), loss.successor.0.as_u128()))
                .and_then(|loss| loss.surviving);
            Some(DatabaseEnd::Lost(LossRecord::decided(Db(heir), shared)))
        }
        HeadEnd::Dropped | HeadEnd::Lost { successor: None } => None,
    }
}

fn kind_of(end: &DatabaseEnd) -> EndRead {
    match end {
        DatabaseEnd::Dropped => EndRead::Dropped,
        DatabaseEnd::Ended => EndRead::Ended,
        DatabaseEnd::Lost(_) => EndRead::Lost,
    }
}

/// What the records beside the head say. A pending loss proves nothing before its seal.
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

/// What stands under the head of a database.
pub(super) enum OwnHead {
    Absent,
    /// The id was retired before any birth.
    Unborn,
    Settled(Box<SettledHead>),
}

/// A checked head and the pool that holds it.
pub(super) struct SettledHead {
    pub(super) pool: Pool,
    pub(super) log: DatabaseLog,
    pub(super) head: Versioned<Head>,
}

/// The pool to read the head of a database through.
pub(super) enum ReadThrough {
    /// The route names it.
    Route(Pool),
    /// The database has no route. A lost one has none once its name passed on. The pool is one of the same storage domain,
    /// and the head says which one holds it.
    Domain(Pool),
}

impl ReadThrough {
    pub(super) fn pool(&self) -> &Pool {
        match self { Self::Route(pool) | Self::Domain(pool) => pool }
    }
}

/// How many more pools are looked at once the first one does not hold the head.
const MORE_LOOKS: u32 = 1;

/// What decides whether a caller hears the end of a database, and through which pool its head is read.
struct AskedEnd {
    same_birth: bool,
    audience: AudienceRead,
    through: ReadThrough,
    kept: Option<EndedDatabase>,
}

/// What a look at the head says of the end.
struct LookedEnd {
    look: HeadLook,
    pool: Pool,
    stated: Option<StatedEnd>,
    /// Why the head, or the order that its End selected, was not read.
    unread: Option<Anomaly>,
}

impl LookedEnd {
    fn silent(look: HeadLook, pool: &Pool, unread: Option<Anomaly>) -> Self {
        Self { look, pool: pool.clone(), stated: None, unread }
    }

    /// What `head` says, read through the pool `through`.
    async fn of(head: Result<OwnHead>, through: &Pool, loss: Option<&LossRecord>) -> Self {
        let settled = match head {
            Ok(OwnHead::Settled(settled)) => settled,
            Ok(OwnHead::Absent) => return Self::silent(HeadLook::Absent, through, None),
            Ok(OwnHead::Unborn) => return Self::silent(HeadLook::Unborn, through, None),
            Err(error) => return Self::silent(HeadLook::Unread, through, Some(error)),
        };
        Self::read_settled(&settled, loss).await
    }

    async fn read_settled(settled: &SettledHead, loss: Option<&LossRecord>) -> Self {
        let SettledHead { pool, head, .. } = settled;
        let end = match rtdb_log::ended::feed_end(head) {
            Ok(end) => end,
            Err(error) => return Self::silent(HeadLook::Unread, pool, Some(error)),
        };
        let read = end.as_ref().map_or(EndRead::Silent, rtdb_head_look::read_head_end);
        let stated = match read {
            EndRead::Dropped => match selected_drop(settled).await {
                Ok(drop) => Some(StatedEnd::of(pool, DatabaseEnd::Dropped, head, drop.as_ref())),
                Err(error) => return Self::silent(HeadLook::Unread, pool, Some(error)),
            },
            _ => end.as_ref().and_then(|end| continued_end(end, loss)).map(|end| StatedEnd::of(pool, end, head, None)),
        };
        Self { look: HeadLook::Read(read), pool: pool.clone(), stated, unread: None }
    }

    /// The answer that carries `statement`. `recorded_at_millis` is when the kept record of the end was written.
    fn answer(self, statement: EndStatement, recorded: KeptEnd, recorded_at_millis: Option<i64>) -> EndAnswer {
        let look = self.look;
        match (statement, self.stated) {
            (EndStatement::Unknown, _) => EndAnswer::Unknown,
            (EndStatement::NotEnded, _) => EndAnswer::NotEnded { pool: self.pool },
            (EndStatement::Unexplained, _) => EndAnswer::Unexplained,
            (EndStatement::Disagreement, _) => EndAnswer::Disagreement(format!("The head reads {look:?} and the record says {recorded:?}")),
            (EndStatement::Sign(_), Some(stated)) => EndAnswer::Ended(Box::new(StatedEnd { recorded_at_millis, ..stated })),
            (EndStatement::AskAgain | EndStatement::Sign(_), _) => EndAnswer::AskAgain(self.unread),
        }
    }
}

/// Adds to the end of the lost `db` the cut that a pass recorded for exactly this loss. An end whose cut could not be read is
/// not told: silence would say that nothing is recorded yet.
async fn with_lost_cut(answer: EndAnswer, db: Db, inventory: Option<&FootprintInventory>) -> EndAnswer {
    let stated = match answer {
        EndAnswer::Ended(stated) => stated,
        other => return other,
    };
    let Some(heir) = heir_of(&stated.end) else { return EndAnswer::Ended(stated) };
    let Some(inventory) = inventory else { return EndAnswer::AskAgain(None) };
    match CollectionRecords::new(inventory.0.store().as_ref()).lost_cut(db.0).await {
        Ok(Some(cut)) if cut.successor.as_u128() != heir => {
            EndAnswer::Disagreement("The head and the record of the lost cut name different successors".to_owned())
        }
        Ok(lost_cut) => EndAnswer::Ended(Box::new(StatedEnd {
            lost_cut: lost_cut.map(|cut| StatedLostCut {
                successor: cut.successor,
                end_version: cut.end_version,
                sealed_at_end: cut.sealed_at_end,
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
        if let Some(pool) = reserved { return Ok(Some(ReadThrough::Domain(pool))); }
        let Some(loss) = records.loss_record(&self.cell, db).await? else { return Ok(None) };
        // A successor starts in the pool of the database that it continues, and a move stays in the storage domain.
        let heir = match records.read_route(&self.cell, loss.successor).await? {
            Some(route) => Some(route.value.pool),
            None => records.ended(&self.cell, loss.successor).await?.and_then(|ended| ended.access).map(|access| access.pool),
        };
        Ok(heir.map(ReadThrough::Domain))
    }

    /// The head of `db`. Its key names the storage domain and no pool, so a read through any pool of the domain finds it, and
    /// it is checked under the pool that it names.
    pub(super) async fn own_head(&self, db: Db, through: &Pool) -> Result<OwnHead> {
        let (mut pool, mut left) = (through.clone(), MORE_LOOKS);
        loop {
            let log = self.logs.of(&pool).await?.database(db.0);
            let head = match log.head().await {
                Ok(head) => head,
                Err(Cause::NotFound) => return Ok(OwnHead::Absent),
                Err(error) if is_retired_unborn(&error) => return Ok(OwnHead::Unborn),
                Err(error) => return Err(keeper_refusal(error)),
            };
            match ended_step::after_look(log.holds_pool(&head), left) {
                Look::Settled => {
                    log.check_head(&head.value).map_err(keeper_refusal)?;
                    return Ok(OwnHead::Settled(Box::new(SettledHead { pool, log, head })));
                }
                Look::Again(rest) => (pool, left) = (rtdb_cell_registers::pool_name::holder(&head)?, rest),
                Look::Moved => return Err(keeper_refusal(Cause::Busy)),
            }
        }
    }

    /// What the records say of `db` and of the caller. `None` where none tells of it, or none names a pool to read its head
    /// through.
    async fn asked_end(
        &self, records: &ControlRecords, db: Db, member: Option<TenantMember<'_>>, birth_key: &[u8],
    ) -> Result<Option<AskedEnd>> {
        let named = records.binding(&self.cell, db).await?;
        let kept = records.ended(&self.cell, db).await?;
        let kept_pool = kept.as_ref().and_then(|kept| kept.access.as_ref()).map(|access| ReadThrough::Route(access.pool.clone()));
        let (same_birth, audience, through) = match (&named, &kept) {
            (Some(named), _) => {
                let admitted = ended_step::is_admitted(named.access.is_hidden(), named.access.admits(member));
                (rtdb_log::feed_key::at_birth(&named.birth.feed_key, db.0) == birth_key,
                    if admitted { AudienceRead::Admits } else { AudienceRead::Refuses },
                    self.read_through(records, db, &named.birth).await?.or(kept_pool))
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
    /// The caller hears it under the rule of [`Self::told_end`]. The head is read in every case, also where disposal keeps the
    /// end, so a wrong record is not signed. That does not replace the look at the head of the system that deletes on it.
    /// `inventory` reads what a loss lost, and a node without one tells no loss.
    pub async fn stated_end(
        &self, database: Uuid, member: Option<TenantMember<'_>>, covers: impl Fn(&Pool, &[u8]) -> Result<bool>, birth_key: &[u8],
        inventory: Option<&FootprintInventory>,
    ) -> Result<EndAnswer> {
        let db = Db(database);
        let records = self.registers.control_records();
        let Some(AskedEnd { same_birth, audience, through, kept }) = self.asked_end(&records, db, member, birth_key).await? else {
            return Ok(EndAnswer::Unknown);
        };
        let unrouted = matches!(through, ReadThrough::Domain(_));
        let covered = covers(through.pool(), birth_key)?;
        // The head of a database without a route is read before its pool is known. No other caller costs a read.
        if !hears_end(same_birth, audience, ended_step::may_look(covered, unrouted)) { return Ok(EndAnswer::Unknown); }

        let head = self.own_head(db, through.pool()).await;
        let holder = match &head {
            Ok(OwnHead::Settled(settled)) if unrouted => Some(covers(&settled.pool, birth_key)?),
            _ => None,
        };
        let heard = hears_end(same_birth, audience, ended_step::covers_holder(covered, holder));
        let loss = records.loss_record(&self.cell, db).await?;
        let looked = LookedEnd::of(head, through.pool(), loss.as_ref()).await;
        let recorded = kept_end(kept.as_ref(), loss.as_ref(), looked.stated.as_ref());
        let statement = state_end(heard, looked.look, recorded);
        let answer = looked.answer(statement, recorded, kept.and_then(|kept| kept.at).map(|at| at.recorded_at_millis));
        Ok(with_lost_cut(answer, db, inventory).await)
    }
}

/// What the record of a drop says, and the order that both it and the head name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SelectedDrop {
    unreadable_by_micros: i64,
    dropped_at_micros: Option<i64>,
    ordered: DropOrdered,
}

/// The drop that the End of this head selected. `None` for a fork that was discarded, which has no record. A head that shows
/// another order than its record is damaged, and nobody is told an order of it.
async fn selected_drop(settled: &SettledHead) -> Result<Option<SelectedDrop>> {
    let SettledHead { log, head, .. } = settled;
    let envelope = log.terminal_evidence(head).await.map_err(keeper_refusal)?;
    let record = match crate::lifecycle::pool_heads::decode_drop_envelope(&log.db, head, &envelope)?.0 {
        DropEvidence::Named { record, .. } | DropEvidence::Unbound { record } => record,
    };
    let shown = rtdb_log::end_order::shown_order(&head.annex, &envelope).map_err(keeper_refusal)?;
    drop_of(EndedAt::of(head.version.0, head.value.recorded().0, Some(&record), 0), shown)
}

/// The drop that `at` tells, under the order that the head shows.
fn drop_of(at: EndedAt, shown: Option<EndOrder>) -> Result<Option<SelectedDrop>> {
    if !ended_step::order_stands(at.ordered == Some(true), shown.is_some()) { return Err(keeper_refusal(Cause::Corrupted)); }
    Ok(at.unreadable_by_micros.map(|unreadable_by_micros| SelectedDrop {
        unreadable_by_micros, dropped_at_micros: at.dropped_at_micros,
        ordered: shown.map_or(DropOrdered::ByNobody, DropOrdered::By),
    }))
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use {logkeeper_contract::{HeadVersion, Lsn}, logkeeper_proto::SealedCut};
    use rtdb_log::succession::Successor;
    use rtdb_cell_registers::records::{DropBasis, DropOrigin, DropRecord, EndedAccess, SurvivingCut};
    use rtdb_head_look::told_end::SignedCause;
    use rtdb_history::attachment::access::AttachmentAccess;

    use super::*;

    const DB: Db = Db(Uuid::from_u128(7));

    fn ended_head() -> Versioned<Head> {
        let cut = SealedCut { through: Lsn(9), chain: [0; 32], opaque_root_digest: logkeeper_contract::NO_ROOT };
        let cause = logkeeper_proto::EndCause::Closed {
            proof: logkeeper_proto::DurablePoint::Empty, last: None, held: None, memo: Bytes::new(),
        };
        let owner = rtdb_log::log_address::group_id(&rtdb_log::memory::named("cell", "pool").pool);
        Versioned { value: Head::Ended { cut, cause }, version: HeadVersion(4), annex: Bytes::new(), owner }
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
        let drop = DropRecord { unreadable_by_micros: 50, admitted_at_micros: Some(20), counters: Default::default(), origin: DropOrigin::default(), basis: DropBasis::Unbound };
        let at = EndedAt::of(4, 9, Some(&drop), 80);
        let drop = drop_of(at, None).unwrap().unwrap();
        let head = ended_head();
        let read = StatedEnd::of(&Pool::new("pool"), DatabaseEnd::Dropped, &head, Some(&drop));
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
    fn a_loss_is_signed_with_the_successor_of_its_head_and_the_recorded_cut() {
        let heir = Db(Uuid::from_u128(8));
        let head = ended_head();
        let lost = HeadEnd::Lost { successor: Some(Successor { pool: rtdb_log::memory::named("cell", "pool").pool, db: heir.0 }) };
        let loss = LossRecord::decided(heir, Some(SurvivingCut::at(6, Some(60))));
        let read = StatedEnd::of(&Pool::new("pool"), continued_end(&lost, Some(&loss)).unwrap(), &head, None);
        assert_eq!(read.end, DatabaseEnd::Lost(loss.clone()));
        assert_eq!(answer(&read, None, Some(&loss)), EndStatement::Sign(SignedCause::Lost));

        let other = LossRecord { successor: Db(Uuid::from_u128(9)), ..loss };
        let read = StatedEnd::of(&Pool::new("pool"), continued_end(&lost, Some(&other)).unwrap(), &head, None);
        assert_eq!(read.end, DatabaseEnd::Lost(LossRecord::decided(heir, None)), "the cut of another successor is not told");
        assert_eq!(answer(&read, None, Some(&other)), EndStatement::Disagreement);
        assert_eq!(continued_end(&HeadEnd::Lost { successor: None }, None), None);
    }

    #[test]
    fn a_record_of_an_end_contradicts_a_head_that_lives_or_is_missing() {
        let record = kept(DatabaseEnd::Dropped, "pool", EndedAt::default());
        for look in [HeadLook::Read(EndRead::Silent), HeadLook::Absent, HeadLook::Unborn] {
            assert_eq!(state_end(true, look, kept_end(Some(&record), None, None)), EndStatement::Disagreement);
        }
        assert_eq!(state_end(true, HeadLook::Unread, kept_end(Some(&record), None, None)), EndStatement::AskAgain);
    }
}
