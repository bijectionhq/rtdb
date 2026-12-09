use std::sync::Arc;

use logkeeper_contract::Head;
use rtdb_log::{KeeperTime, PoolLog, Verdict, WitnessedDeadline, log_error};
use rtdb_store::{register::{Cell, Db, Domain, Millis, NodeId, Pool}, directory::log_ended::LogEnded};
use {rtdb_effects::WallClock, rtdb_value::{coord::DatabaseId, error::Result, timestamp::Timestamp}};
use rtdb_erasure::DisposalStep;

use crate::{databases::WriterDatabases, due_queue::{DueKind, DueMarker, Invitation}, due_runner::PoolShardOwners, registers::Registers};

pub(crate) struct DisposalRunner {
    wall: Arc<dyn WallClock>,
    cell: Cell,
    pool: Pool,
    registers: Registers,
    log: PoolLog,
    databases: Arc<dyn WriterDatabases>,
}

impl DisposalRunner {
    pub(crate) fn new(
        wall: Arc<dyn WallClock>, cell: Cell, pool: Pool, registers: Registers,
        log: PoolLog, databases: Arc<dyn WriterDatabases>,
    ) -> Self {
        Self { wall, cell, pool, registers, log, databases }
    }

    pub(super) async fn audit(&self, db: DatabaseId) {
        let opener = self.databases.opener();
        let domain = Domain::new(opener.domain_name());
        let time = KeeperTime::new(&self.log.database(db.uuid()));
        if let Err(error) = self.databases.collection().audit(opener, &time, db.uuid()).await {
            tracing::warn!(domain = domain.as_str(), database = %db.uuid(), code = %error.code, "A collection audit failed");
        }
    }

    /// Advances disposal and then expiry of the drop record, as the `dispose` timer asks.
    /// `Some(at)` asks the timer to fire again at `at` (milliseconds).
    pub(crate) async fn dispose_until(&self, ended: LogEnded) -> Result<Option<Millis>> {
        let db = Db(ended.db());
        if self.registers.control_records().quarantine(&self.cell, db).await?.is_some_and(|record| record.active())
            && matches!(self.log.database(db.0).head().await.map_err(log_error)?.value, Head::End { root: None, .. })
        {
            self.page_unfinished_drop(db.0).await;
            return Ok(Some(crate::wall_millis(self.wall.as_ref()) + DISPOSAL_RETRY_MS));
        }
        let step = self.dispose_step(ended).await;
        if !matches!(step, Ok(None)) {
            self.page_unfinished_drop(ended.db()).await;
            return step;
        }
        let now = crate::wall_millis(self.wall.as_ref());
        let opener = self.databases.opener();
        if opener.disposed(ended.db()).await? {
            return Ok(Some(now + DISPOSAL_RETRY_MS));
        }
        let domain = Domain::new(opener.domain_name());
        forget_disposed_registers(&self.registers, &self.cell, &self.pool, &domain, db).await?;
        let time = KeeperTime::new(&self.log.database(ended.db()));
        collect_drop_record(&self.registers, &self.pool, db, now, &time).await
    }

    /// Pages `db`'s unfinished disposal against the deadline its drop act recorded in this pool, or unconditionally where
    /// that record cannot be read.
    async fn page_unfinished_drop(&self, db: uuid::Uuid) {
        let (opener, collection) = (self.databases.opener(), self.databases.collection());
        let time = KeeperTime::new(&self.log.database(db));
        match self.registers.control_records().dropped(&self.pool, Db(db)).await {
            Ok(Some(record)) => {
                collection.page_unfinished_drop(opener, &time, db, Some(Timestamp(record.unreadable_by_micros))).await;
            }
            Ok(None) => tracing::warn!(%db, "A disposal runs for a database whose drop records no deadline in this pool"),
            Err(error) => {
                tracing::warn!(%db, code = %error.code, "A drop's deadline is unread; the unfinished disposal pages");
                collection.page_unfinished_drop(opener, &time, db, None).await;
            }
        }
    }

    async fn dispose_step(&self, ended: LogEnded) -> Result<Option<Millis>> {
        let step = self.databases.collection().dispose(self.databases.opener(), &self.log, ended).await?;
        let now = crate::wall_millis(self.wall.as_ref());
        let next = disposal_retry(step, now);
        // A whole-database destroy can lift the hold before the expiry in the terminal register.
        if let DisposalStep::Remaining { until } = step
            && ended.retain_until() == Some(until)
        {
            return Ok(next.map(|next| next.min(now + DISPOSAL_RETRY_MS)));
        }
        Ok(next)
    }
}

async fn forget_disposed_registers(registers: &Registers, cell: &Cell, pool: &Pool, domain: &Domain, db: Db) -> Result<()> {
    let shared = registers.shared();
    registers.control_records().forget_parked_seal(cell, db).await?;
    registers.control_records().forget_census_fence(cell, db).await?;
    rtdb_fold_persisted::ledger::masking_mark::MaskingMarkRegisters::new(shared.objects()).forget(domain.as_str(), db).await?;
    registers.control_records().forget_suspension(cell, db).await?;
    registers.control_records().forget_quarantine(cell, db).await?;
    shared.terminals().forget_seal(cell, db).await?;
    let timers = registers.timers();
    for marker in timers.markers_of(pool, &db.to_string()).await? {
        if marker.db() == Some(db) && !matches!(marker.kind, DueKind::Dispose | DueKind::RegisterDisposal | DueKind::ForkEdge | DueKind::ForkStaging) {
            timers.clear_disposed(&marker).await?;
        }
    }
    Ok(())
}

/// How long a disposal deferred for an owed custody key destroy or a predicate erase's pending resolution waits before
/// its `dispose` marker fires again.
pub(crate) const DISPOSAL_RETRY_MS: Millis = 30_000;

/// Collects the deadline after the completed drop's final retry window, as judged by the keepers.
pub(super) async fn collect_drop_record(
    registers: &Registers, pool: &Pool, db: Db, now: Millis, time: &KeeperTime,
) -> Result<Option<Millis>> {
    let drops = registers.control_records();
    let Some(record) = drops.dropped(pool, db).await? else { return Ok(None) };
    if registers.control_records().fork_disposition(pool, db).await?.is_some_and(|state| {
        matches!(state.value, crate::records::ForkDisposition::Discarding { fence: None, .. })
    }) {
        return Ok(Some(now + DISPOSAL_RETRY_MS));
    }
    let retain_through = crate::due_runner::drop_deadline_retained_through(&record);
    let next = crate::due_runner::drop_expiry_at(&record);
    if now < next { return Ok(Some(next)); }
    let witnessed = time.bounded().await?;
    if !matches!(WitnessedDeadline::from_micros(retain_through.saturating_add(1)).judge(witnessed), Verdict::Past) {
        return Ok(Some(now + DISPOSAL_RETRY_MS));
    }
    let marker = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
    registers.timers().arm(&marker, "disposal").await?;
    drops.forget_drop(pool, db).await?;
    Ok(None)
}

pub(crate) fn disposal_retry(step: DisposalStep, now: Millis) -> Option<Millis> {
    match step {
        DisposalStep::Gone => None,
        DisposalStep::Deferred => Some(now + DISPOSAL_RETRY_MS),
        DisposalStep::Remaining { until } => Some(until.0.div_euclid(1_000).max(now + 1_000)),
    }
}

#[cfg(test)]
#[test]
fn disposal_retry_uses_the_collection_outcome() {
    assert_eq!(disposal_retry(DisposalStep::Gone, 1_000), None);
    assert_eq!(disposal_retry(DisposalStep::Deferred, 1_000), Some(31_000));
    assert_eq!(disposal_retry(DisposalStep::Remaining { until: Timestamp(900_000) }, 1_000), Some(2_000));
    assert_eq!(disposal_retry(DisposalStep::Remaining { until: Timestamp(9_000_000) }, 1_000), Some(9_000));
}

#[cfg(test)]
#[tokio::test]
async fn completed_storage_disposal_retires_timers_and_marks() {
    use crate::due_queue::DueMarker;
    use rtdb_fold_persisted::ledger::masking_mark::{MaskingMark, MaskingMarkRegisters};
    use crate::records::{ParkedSeal, QuarantineRecord, QuarantineStatus};
    use rtdb_store::directory::registers::terminal::TerminalRegisters;

    let registers = Registers::in_memory();
    let cell = Cell::new("c");
    let pool = Pool::new("p");
    let domain = Domain::new("d");
    let db = Db(uuid::Uuid::from_u128(1));
    let other = Db(uuid::Uuid::from_u128(2));
    let token = uuid::Uuid::from_u128(3);
    let parks = registers.control_records();
    let marks = MaskingMarkRegisters::new(registers.shared().objects());
    let objects = registers.shared().objects();
    for db in [db, other] {
        parks.keep_parked_seal(&cell, db, &ParkedSeal::Exact { writer_epoch: 1, sealed: vec![1] })
            .await.unwrap().applied().unwrap();
        marks.advance_masking_mark(domain.as_str(), db, MaskingMark { erase: Some(1) }).await.unwrap();
        objects.create(parks.suspension_key(&cell, db).unwrap().as_str(), Vec::new()).await.unwrap();
        objects.create(&TerminalRegisters::terminal_seal_key(&cell, db).unwrap(), Vec::new()).await.unwrap();
        parks.record_quarantine(&cell, db, &QuarantineRecord {
            genesis: vec![1], held: None, sent: vec![2], status: QuarantineStatus::Pending,
        }).await.unwrap();
        registers.timers().arm(&DueMarker {
            pool: pool.clone(), at: 20, kind: DueKind::Erasure,
            id: format!("{db}.{}", token.simple()),
        }, "node").await.unwrap();
    }
    let dispose = DueMarker::of_db(pool.clone(), 0, DueKind::Dispose, db);
    registers.timers().arm(&dispose, "node").await.unwrap();

    forget_disposed_registers(&registers, &cell, &pool, &domain, db).await.unwrap();
    forget_disposed_registers(&registers, &cell, &pool, &domain, db).await.unwrap();
    assert!(parks.parked_seal(&cell, db).await.unwrap().is_none());
    assert!(parks.parked_seal(&cell, other).await.unwrap().is_some());
    assert!(marks.masking_mark(domain.as_str(), db).await.unwrap().is_none());
    assert!(marks.masking_mark(domain.as_str(), other).await.unwrap().is_some());
    assert!(parks.suspension(&cell, db).await.unwrap().is_none());
    assert!(parks.quarantine(&cell, db).await.unwrap().is_none());
    assert!(parks.quarantine(&cell, other).await.unwrap().is_some());
    for (db, retained) in [(db, false), (other, true)] {
        for key in [parks.suspension_key(&cell, db).unwrap().into_string(), TerminalRegisters::terminal_seal_key(&cell, db).unwrap()] {
            assert_eq!(objects.get_tagged(&key).await.unwrap().is_some(), retained);
        }
    }
    let timers = registers.timers();
    assert_eq!(timers.markers_of(&pool, &db.to_string()).await.unwrap(), vec![dispose.clone()]);
    timers.clear(&dispose).await.unwrap();
    assert!(timers.markers_of(&pool, &db.to_string()).await.unwrap().is_empty());
}

const REGISTER_DISPOSAL_PAGE_SIZE: usize = 128;

/// The node that asks the control process to dispose an invitation's registers, as its peer certificate names it.
#[derive(Clone, Copy)]
pub(crate) struct DisposalRequester<'a> {
    pub pool: &'a Pool,
    pub node: &'a NodeId,
}

impl Registers {
    /// The control process's side of register disposal (Pass C §3.6, T45): a node's role cannot delete the cell-scope
    /// route, name index and name binding, so the node that claimed a `register_disposal` invitation asks the control
    /// process, whose role can.
    ///
    /// The control process disposes for `requester` only while `requester` holds the claim on the invitation `key`
    /// names, taken from a due-queue shard it ranks first for in `owners` at `now`: a node's request reaches exactly the
    /// registers of a database whose disposal is due in a shard it owns. An invitation no longer armed was settled or
    /// re-timed under another key, and the request does nothing.
    pub(crate) async fn fire_register_disposal(
        &self, cell: &Cell, requester: &DisposalRequester<'_>, owners: &dyn PoolShardOwners, now: Millis, key: &str,
    ) -> Result<()> {
        let DisposalRequester { pool, node } = *requester;
        let marker = DueMarker::parse(key)?;
        let db = marker.db().filter(|_| marker.kind == DueKind::RegisterDisposal && marker.pool == *pool)
            .ok_or_else(|| rtdb_value::error::Anomaly::from_code(crate::errors::REGISTER_DISPOSAL, "The invitation is outside the sender's pool"))?;
        let claim = match self.timers().invitation(&marker).await? {
            Invitation::Absent => return Ok(()),
            Invitation::Armed { claim } => claim,
        };
        if !claim.is_some_and(|claim| claim.node == *node && owners.ranks_first(pool, node, &claim.shard.rank_key(pool), now)) {
            return Err(rtdb_value::error::Anomaly::from_code(crate::errors::REGISTER_DISPOSAL_NOT_OWNER,
                format!("{node} holds no claim on {key} from a due shard of {pool} it owns")));
        }
        if self.control_records().dropped(pool, db).await?.is_some() {
            return Err(rtdb_value::error::Anomaly::from_code(crate::errors::REGISTER_DISPOSAL_PENDING, "The database's drop record is still retained"));
        }
        self.dispose_registers(cell, pool, db).await
    }

    async fn dispose_registers(&self, cell: &Cell, pool: &Pool, db: Db) -> Result<()> {
        let records = self.control_records();
        let prefix = crate::records::ControlFamily::NameIndex.prefix(cell.as_str(), &[&db.to_string()])?;
        loop {
            let page = records.store().list(prefix.as_str(), None, REGISTER_DISPOSAL_PAGE_SIZE).await?;
            if page.is_empty() { break; }
            for key in &page {
                let (bound_pool, name) = key[prefix.as_str().len()..].split_once('/').ok_or_else(||
                    rtdb_value::error::Anomaly::from_code(crate::errors::REGISTER_DISPOSAL, format!("Invalid database binding: {key}")))?;
                let bound_pool = Pool::new(bound_pool);
                self.dispose_name(cell, &bound_pool, db, name).await?;
                records.forget_attached_fork(&bound_pool, db).await?;
                self.forget_disposed_timers(&bound_pool, db).await?;
                let reg_key = crate::records::ControlFamily::NameIndex.key(
                    cell.as_str(),
                    &[&db.to_string(), bound_pool.as_str(), name],
                )?;
                records.store().delete(reg_key.as_str()).await?;
            }
        }
        if let Some(record) = records.named(cell, db).await?
            && let Some(provisioned) = record.value.provisioned
        {
            if records.fork_disposition(&provisioned.pool, db).await?.is_some_and(|record| matches!(record.value,
                crate::records::ForkDisposition::Discarding { .. }
                | crate::records::ForkDisposition::Discarded { .. }))
            {
                return Ok(());
            }
            records.forget_attached_fork(&provisioned.pool, db).await?;
        }
        self.forget_disposed_timers(pool, db).await?;
        records.forget_attached_fork(pool, db).await?;
        records.forget_named(cell, db).await?;
        self.shared().terminals().forget_decision(cell, db).await
    }

    async fn forget_disposed_timers(&self, pool: &Pool, db: Db) -> Result<()> {
        let timers = self.timers();
        for marker in timers.markers_of(pool, &db.to_string()).await? {
            if marker.db() == Some(db) && !matches!(marker.kind, DueKind::RegisterDisposal | DueKind::ForkEdge | DueKind::ForkStaging) {
                timers.clear_disposed(&marker).await?;
            }
        }
        Ok(())
    }

    async fn dispose_name(&self, cell: &Cell, pool: &Pool, db: Db, name: &str) -> Result<()> {
        let records = self.control_records();
        loop {
            let route = records.read_route(cell, name).await?.filter(|route| route.value.pool == *pool);
            let Some(observed) = records.name(pool, name).await? else {
                if let Some(route) = route.filter(|route| route.value.claimant == Some(db)) {
                    records.forget_route(cell, name, route.value.stamp()).await?;
                }
                return Ok(());
            };
            if observed.value.database() != db { return Ok(()); }
            if let crate::records::NameRecord::Retiring { route, .. } = &observed.value {
                if let Some(stamp) = route { records.forget_route(cell, name, *stamp).await?; }
                if records.forget_name(pool, name, &observed).await? { return Ok(()); }
                continue;
            }
            let retiring = crate::records::NameRecord::Retiring { db, route: route.map(|route| route.value.stamp()) };
            records.put_name(pool, name, Some(&observed), &retiring).await?;
        }
    }
}

#[cfg(test)]
#[test]
fn the_retired_cell_disposal_queue_key_refuses_timer_decoding() {
    let key = "register-disposal/c/00000000000000000000000000000001";
    assert!(DueMarker::parse(key).is_err());
}

/// Test owners in which every node ranks first for every shard.
#[cfg(test)]
pub(super) struct EveryOwner;

#[cfg(test)]
impl PoolShardOwners for EveryOwner {
    fn ranks_first(&self, _pool: &Pool, _node: &NodeId, _rank_key: &str, _now: Millis) -> bool { true }
}

/// Claims `marker`'s armed invitation for `by`, as a firing shard owner does, and returns the claim's successor.
#[cfg(test)]
pub(super) async fn claimed(registers: &Registers, marker: &DueMarker, by: &NodeId) -> crate::due_queue::DueWork {
    let timers = registers.timers();
    let work = timers.due(&marker.pool, &marker.prefix(), marker.at, 16).await.unwrap().into_iter()
        .find(|work| work.marker == *marker).expect("the invitation is queued in its root shard");
    timers.retime(&work, marker.at + 1_000, crate::due_queue::Attempt::Claim { by }).await.unwrap().expect("the claim wins")
}

#[cfg(test)]
#[tokio::test]
async fn register_disposal_checks_the_pool_and_retains_a_recreated_route() {
    use crate::records::{DropRecord, NameRecord, NamedRecord};

    let space = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let node = Registers::new(space.clone());
    let cell = Cell::new("c");
    let pool = Pool::new("p");
    let db = Db(uuid::Uuid::from_u128(1));
    let next = Db(uuid::Uuid::from_u128(2));
    let name = "orders";
    let node_id = NodeId::new("n");
    let requester = DisposalRequester { pool: &pool, node: &node_id };
    let records = node.control_records();
    records.index_name(&cell, db, &pool, name).await.unwrap();
    records.claim_route_for(&cell, name, &pool, Some(db), true).await.unwrap();
    records.put_name(&pool, name, None, &NameRecord::bound(db)).await.unwrap();
    records.create_named(&cell, db, &NamedRecord::new(name)).await.unwrap();
    let disposal = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
    let timers = node.timers();
    timers.arm(&disposal, "node").await.unwrap();
    let other = (3..).map(|id| Db(uuid::Uuid::from_u128(id)))
        .map(|db| DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db))
        .find(|other| other.prefix() != disposal.prefix()).unwrap();
    timers.arm(&other, "node").await.unwrap();
    let claim = claimed(&node, &disposal, &node_id).await;
    let key = claim.marker.key();
    let drop = DropRecord { unreadable_by_micros: 10, origin: Default::default() };
    records.record_drop(&pool, db, &drop).await.unwrap();
    assert!(node.fire_register_disposal(&cell, &requester, &EveryOwner, 0, &key).await.is_err());
    let elsewhere = Pool::new("other");
    let foreign = DisposalRequester { pool: &elsewhere, node: &node_id };
    assert!(node.fire_register_disposal(&cell, &foreign, &EveryOwner, 0, &key).await.is_err());
    assert!(records.name(&pool, name).await.unwrap().is_some());
    records.forget_drop(&pool, db).await.unwrap();
    let stamp = records.read_route(&cell, name).await.unwrap().unwrap().value.stamp();
    let observed = records.name(&pool, name).await.unwrap().unwrap();
    records.put_name(&pool, name, Some(&observed), &NameRecord::Retiring { db, route: Some(stamp) }).await.unwrap();
    records.forget_route(&cell, name, stamp).await.unwrap();
    records.claim_route_for(&cell, name, &pool, Some(next), true).await.unwrap();
    let replacement = records.read_route(&cell, name).await.unwrap().unwrap().tag;

    let control = Registers::new(space);
    control.fire_register_disposal(&cell, &requester, &EveryOwner, 0, &key).await.unwrap();
    control.fire_register_disposal(&cell, &requester, &EveryOwner, 0, &key).await.unwrap();
    assert!(timers.armed(&claim.marker).await.unwrap(), "disposal leaves the claim to the firing node to settle");
    timers.settle(&claim, 0).await.unwrap();
    assert!(timers.armed(&other).await.unwrap());
    assert_eq!(records.read_route(&cell, name).await.unwrap().unwrap().tag, replacement);
    assert!(records.name(&pool, name).await.unwrap().is_none());
    assert!(records.named(&cell, db).await.unwrap().is_none());
}

#[cfg(test)]
#[tokio::test]
async fn register_disposal_refuses_a_node_that_does_not_hold_the_claim_from_a_shard_it_owns() {
    use crate::records::{NameRecord, NamedRecord};

    /// Owners in which exactly `node` ranks first, for exactly `rank_key`.
    struct OwnerOf { node: NodeId, rank_key: String }

    impl PoolShardOwners for OwnerOf {
        fn ranks_first(&self, _pool: &Pool, node: &NodeId, rank_key: &str, _now: Millis) -> bool {
            *node == self.node && rank_key == self.rank_key
        }
    }

    let registers = Registers::in_memory();
    let cell = Cell::new("c");
    let pool = Pool::new("p");
    let db = Db(uuid::Uuid::from_u128(1));
    let name = "orders";
    let records = registers.control_records();
    records.index_name(&cell, db, &pool, name).await.unwrap();
    records.claim_route_for(&cell, name, &pool, Some(db), true).await.unwrap();
    records.put_name(&pool, name, None, &NameRecord::bound(db)).await.unwrap();
    records.create_named(&cell, db, &NamedRecord::new(name)).await.unwrap();
    let disposal = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
    registers.timers().arm(&disposal, "node").await.unwrap();
    let (owner, stranger) = (NodeId::new("owner"), NodeId::new("stranger"));
    let as_owner = DisposalRequester { pool: &pool, node: &owner };
    let as_stranger = DisposalRequester { pool: &pool, node: &stranger };
    let not_owner = |result: Result<()>| {
        assert_eq!(result.expect_err("refused").code, crate::errors::REGISTER_DISPOSAL_NOT_OWNER.name);
    };

    not_owner(registers.fire_register_disposal(&cell, &as_owner, &EveryOwner, 0, &disposal.key()).await);
    let claim = claimed(&registers, &disposal, &owner).await;
    let key = claim.marker.key();
    let claimed_from = disposal.prefix();
    let owns = OwnerOf { node: owner.clone(), rank_key: claimed_from.rank_key(&pool) };
    not_owner(registers.fire_register_disposal(&cell, &as_stranger, &EveryOwner, 0, &key).await);
    not_owner(registers.fire_register_disposal(&cell, &as_stranger, &owns, 0, &key).await);
    let moved = OwnerOf { node: stranger.clone(), rank_key: claimed_from.rank_key(&pool) };
    not_owner(registers.fire_register_disposal(&cell, &as_owner, &moved, 0, &key).await);
    let elsewhere = crate::due_queue::DueShard::roots().into_iter().find(|shard| *shard != claimed_from).unwrap();
    let other_shard = OwnerOf { node: owner.clone(), rank_key: elsewhere.rank_key(&pool) };
    not_owner(registers.fire_register_disposal(&cell, &as_owner, &other_shard, 0, &key).await);
    assert!(records.named(&cell, db).await.unwrap().is_some(), "a refused request disposes nothing");
    assert!(records.name(&pool, name).await.unwrap().is_some());
    assert!(records.read_route(&cell, name).await.unwrap().is_some());

    registers.fire_register_disposal(&cell, &as_owner, &owns, 0, &key).await.unwrap();
    assert!(records.named(&cell, db).await.unwrap().is_none());
    assert!(records.name(&pool, name).await.unwrap().is_none());
    assert!(records.read_route(&cell, name).await.unwrap().is_none());
}

#[cfg(test)]
mod tests;
