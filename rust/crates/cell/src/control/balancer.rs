//! A class owner balances placement through the ordinary, journalled pool move.

#[allow(clippy::unwrap_used, reason = "Verus proves that nothing here panics.")]
mod attach_turns;
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves that nothing here overflows.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod balance_rest;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod balancer_step;
mod pressure;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use rtdb_effects::actor::drive;
use rtdb_store::register::{Expected, Register, Tagged};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use super::*;
use crate::lifecycle::desk::{AttachEnd, move_order::{Judge, Settled}};
use crate::passes::{Due, Job, Unfinished, run_job, ticks};
use rtdb_cell_records::records::{ControlFamily, ForkPublication, MoveAuthority, Relocation, RouteGeneration, RouteRecord, UnfinishedMove, undecoded};
use rtdb_cell_records::records::move_claim::{LeftMove, left_move};

use attach_turns::{AttachTurns, PoolNews, StartScan};
use balancer_step as step;
pub(super) use balance_rest::GivenBack;
use pressure::{JournalWindow, PoolPressure};

const MOVE_RECOVERY_INTERVAL: Duration = Duration::from_secs(5);
/// How long a stopped attach may fail before an operator hears of it, and again after each such time.
const ATTACH_UNFINISHED_AFTER_MILLIS: i64 = 60 * 60 * 1000;
/// How long a Move that its source fenced may stay unfinished before an operator hears of it, and again after each such time.
const MOVE_UNFINISHED_AFTER_MILLIS: i64 = 60 * 60 * 1000;
/// How long the balance of a class may fail before an operator hears of it, and again after each such time.
const BALANCE_FAILS_FOR: Duration = Duration::from_secs(60 * 60);
/// The lifecycle Moves that one control process finishes at a time, and the attaches of one pool.
const RECOVERED_MOVES: usize = 8;

/// The unfinished work of the scan before this one and of this one so far, by database. What two scans in a row find is taken
/// up. One scan alone also finds the work that a control process is doing just now.
#[derive(Debug)]
struct Waiting<T> {
    before: BTreeMap<Db, T>,
    now: BTreeMap<Db, T>,
}

impl<T> Default for Waiting<T> {
    fn default() -> Self { Self { before: BTreeMap::new(), now: BTreeMap::new() } }
}

impl<T: Clone + PartialEq> Waiting<T> {
    /// Takes one page and answers the part of it that the scan before also found. `ended` says that the page is the scan's
    /// last.
    fn observe(&mut self, page: impl IntoIterator<Item = (Db, T)>, ended: bool) -> Vec<(Db, T)> {
        let mut again = Vec::new();
        for (db, found) in page {
            if self.before.get(&db) == Some(&found) { again.push((db, found.clone())); }
            self.now.insert(db, found);
        }
        if ended { self.before = std::mem::take(&mut self.now); }
        again
    }

    /// Whether the scan before this one or this one so far found work of `db`.
    fn finds(&self, db: &Db) -> bool { step::still_waits(self.before.contains_key(db), self.now.contains_key(db)) }
}

/// Notes that the work of `db` failed at `now`, and says whether an operator hears of it: it failed for `after` milliseconds
/// since it began, or since the last report.
fn failed_for(failing: &mut BTreeMap<Db, i64>, db: Db, now: i64, after: i64) -> bool {
    let since = failing.entry(db).or_insert(now);
    let told = step::is_overdue(*since, now, after);
    if told { *since = now; }
    told
}

/// Where the scan of one pool's fork attaches stands.
#[derive(Debug, Default)]
struct AttachScan {
    after: Option<String>,
    waiting: Waiting<ForkPublication>,
    /// When each stopped attach first failed, or was last reported to an operator.
    failing: BTreeMap<Db, i64>,
}

/// Balances the cell once at the start and again after each publication of a pool's membership, which comes about once in
/// each heartbeat. So a step that failed is tried again within seconds.
struct MembershipBalance<'a> {
    plane: &'a ControlPlane,
    changes: tokio::sync::watch::Receiver<()>,
    /// The membership was looked at once.
    seen: bool,
    journals: BTreeMap<Pool, JournalWindow>,
    /// The classes whose steps fail. `None` stands for the view of the whole cell.
    failing: Unfinished<Option<PoolClass>>,
}

impl Job for MembershipBalance<'_> {
    async fn due(&mut self) -> Due {
        if step::first_look(std::mem::replace(&mut self.seen, true)) { return Due::Pass; }
        if self.changes.changed().await.is_err() { Due::Over } else { Due::Pass }
    }

    async fn pass(&mut self) {
        let (failed, codes) = match self.plane.balance_cell(&mut self.journals).await {
            Ok(codes) => (codes.keys().cloned().map(Some).collect(), codes),
            Err(error) => {
                tracing::warn!(code = %error.code, "The balance view was unavailable");
                (self.failing.open().cloned().chain([None]).collect::<BTreeSet<_>>(), BTreeMap::new())
            }
        };
        let now = rtdb_cell_records::timing::wall_millis(self.plane.wall.as_ref());
        for class in self.failing.left(&failed, now) {
            let code = class.as_ref().and_then(|class| codes.get(class)).map_or("view-unavailable", |error| error.code.name);
            tracing::error!(target: "rtdb::incident", class = class.as_ref().map_or("every class", PoolClass::as_str), code,
                "The balance of a pool class fails for an hour more. No database of the class moves off a full or draining pool");
        }
    }
}

/// Where the scan of the cell's unfinished Moves stands.
struct MoveRecovery<'a> {
    plane: &'a ControlPlane,
    recovery: tokio::time::Interval,
    after: Option<String>,
    waiting: Waiting<UnfinishedMove>,
    /// When each stopped Move first failed, or was last reported to an operator.
    failing: BTreeMap<Db, i64>,
}

impl MoveRecovery<'_> {
    /// Notes how the recovery of one Move ended.
    fn note_ended(&mut self, found: &UnfinishedMove, ended: Result<bool>) {
        let db = found.source.database;
        let error = match ended {
            Ok(finished) => {
                if finished { tracing::info!(database = %db, "Ended a Move that its control process left"); }
                self.failing.remove(&db);
                return;
            }
            Err(error) => error,
        };
        tracing::warn!(database = %db, code = %error.code, "Could not finish a Move yet");
        let now = rtdb_cell_records::timing::wall_millis(self.plane.wall.as_ref());
        if failed_for(&mut self.failing, db, now, MOVE_UNFINISHED_AFTER_MILLIS) {
            tracing::error!(target: "rtdb::incident", database = %db, pool = found.source.pool.as_str(),
                destination = found.to.as_str(), code = error.code.name,
                "A Move is unfinished for an hour more. Once its source fenced the database, nobody serves it. The source takes \
                 it back only while the destination has not adopted it, so both pools need a live node");
        }
    }
}

impl Job for MoveRecovery<'_> {
    async fn due(&mut self) -> Due {
        self.recovery.tick().await;
        Due::Pass
    }

    async fn pass(&mut self) {
        let plane = self.plane;
        let page = match plane.desk.records().recover_moves_page(plane.desk.cell(), self.after.as_deref()).await {
            Ok(page) => page,
            Err(error) => {
                tracing::warn!(code = %error.code, "Could not scan for unfinished Moves");
                return;
            }
        };
        let found = page.unfinished.into_iter().map(|found| (found.source.database, found));
        let stopped = self.waiting.observe(found, page.next.is_none());
        self.after = page.next;
        let mut finished = stream::iter(stopped).map(|(_, found)| async move {
            let budget = &DispatchBudget::standard(plane.dialer.monotonic());
            let now = rtdb_cell_records::timing::wall_millis(plane.wall.as_ref());
            let ended = match &found.order {
                Relocation::Balance(order) => plane.end_left_balance(&found, *order, budget).await,
                _ => plane.desk.resume_recorded_move(&found, now, budget).await.map(|()| true),
            };
            (found, ended)
        }).buffer_unordered(RECOVERED_MOVES);
        while let Some((found, ended)) = finished.next().await { self.note_ended(&found, ended); }
        drop(finished);
        let open = &self.waiting;
        self.failing.retain(|db, _| open.finds(db));
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ClassTenure {
    holder: Uuid,
    work: Option<BalanceWork>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum BalanceWork {
    Move(BalanceMove),
    Publish(BalanceMove),
    Retire(Pool),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct BalanceMove {
    db: Db,
    name: Option<DatabaseName>,
    from: Pool,
    to: Pool,
    generation: RouteGeneration,
    order: Uuid,
}

impl BalanceWork {
    /// The move that this work orders.
    fn order(&self) -> Option<Uuid> {
        match self {
            Self::Move(plan) | Self::Publish(plan) => Some(plan.order),
            Self::Retire(_) => None,
        }
    }

    /// Whether this work carries on the move of `order`.
    fn names(&self, order: Uuid) -> bool { step::carries_on(self.order().map(|named| named.as_u128()), order.as_u128()) }
}

/// What the recovery does with the move `order` that the route showed, by the class record `held` that was read after it.
/// `balance_class` writes the work into that record before it reserves the move, so a fresh move is always named
/// (`RTDB.System.Multi.MoveClaim.a_move_that_is_ended_lost_its_work`).
fn left_step(held: Option<&ClassTenure>, order: Uuid, published: bool) -> LeftMove {
    left_move(held.and_then(|held| held.work.as_ref()).is_some_and(|work| work.names(order)), published)
}

impl ControlPlane {
    /// Active Object driven by published membership and the due times for the recovery of Moves and of fork attaches and for the
    /// report of open fence rebuilds. They run beside each other: a slow recovered Move delays no balance step.
    pub async fn run_balancer(&self, cancellation: CancellationToken) {
        let work = async {
            tokio::select! {
                () = self.balance_on_membership() => {}
                () = self.recover_moves() => {}
                () = self.recover_attaches() => {}
                () = self.report_open_rebuilds() => {}
            }
        };
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => {}
            () = work => {}
        }
    }

    async fn balance_on_membership(&self) {
        let balance = MembershipBalance {
            plane: self, changes: self.membership().changes(), seen: false, journals: BTreeMap::new(),
            failing: Unfinished::told_after(BALANCE_FAILS_FOR),
        };
        run_job(balance, std::future::pending()).await;
    }

    /// Releases refused lifecycle Moves and finishes those whose control process stopped, so that no database waits for the
    /// client that ordered its Move. It also ends the balance moves that no class work names. Every control process does
    /// this, and the steps are safe side by side.
    async fn recover_moves(&self) {
        let recovery = MoveRecovery {
            plane: self, recovery: ticks(MOVE_RECOVERY_INTERVAL), after: None, waiting: Waiting::default(),
            failing: BTreeMap::new(),
        };
        run_job(recovery, std::future::pending()).await;
    }

    /// Finishes the fork attaches whose control process or client stopped. A claimed attach can neither expire nor be discarded,
    /// and a head that it moved takes no End until the source is marked, so without this one stopped client would keep the
    /// fork's rows and every erase that reaches them. Every control process does this, and the steps are safe side by side.
    /// Every pool that ever had a node is visited, also one that lost its last: the summary of its membership is never deleted.
    /// Such a pool can finish no attach, because its node has to let go of the head and take the mark, and the attach reaches
    /// an operator. The ended ones are forgotten there as anywhere. Each pool is scanned at its own pace, so none waits for the attaches of another.
    async fn recover_attaches(&self) {
        let reviews = stream::unfold(ticks(MOVE_RECOVERY_INTERVAL), |mut recovery| async move {
            recovery.tick().await;
            let present = self.membership().pool_views().into_iter().map(|(pool, _)| pool).collect();
            Some((PoolNews::Review(present), recovery))
        });
        drive(AttachTurns::<Pool, AttachScan>::new(), reviews, |StartScan { pool, mut scan }: StartScan<Pool, AttachScan>| async move {
            if let Err(error) = self.recover_pool_attaches(&pool, &mut scan).await {
                tracing::warn!(pool = pool.as_str(), code = %error.code, "Could not scan for stopped fork attaches");
            }
            PoolNews::Scanned { pool, scan }
        }).await;
    }

    async fn recover_pool_attaches(&self, pool: &Pool, scan: &mut AttachScan) -> Result<()> {
        let page = self.desk.records().open_attaches_page(pool, scan.after.as_deref()).await?;
        let stopped = scan.waiting.observe(page.attaching, page.next.is_none());
        scan.after = page.next;
        for child in page.ended { self.forget_ended(pool, child).await; }
        let mut finished = stream::iter(stopped).map(|(child, _)| async move {
            let budget = &DispatchBudget::standard(self.dialer.monotonic());
            (child, self.desk.complete_attach(pool, child, budget).await)
        }).buffer_unordered(RECOVERED_MOVES);
        while let Some((child, attach)) = finished.next().await {
            self.note_attach(pool, scan, child, attach);
        }
        let open = &scan.waiting;
        scan.failing.retain(|child, _| open.finds(child));
        Ok(())
    }

    async fn forget_ended(&self, pool: &Pool, child: Db) {
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        if let Err(error) = self.desk.records().forget_ended_attach(self.desk.cell(), pool, child, now).await {
            tracing::warn!(database = %child, code = %error.code, "Could not forget an ended fork attach yet");
        }
    }

    /// Notes how the attempt to finish the attach of `child` ended.
    fn note_attach(&self, pool: &Pool, scan: &mut AttachScan, child: Db, attach: AfterApply<AttachEnd>) {
        let code = match attach {
            Ok(AttachEnd::Published(LifecycleOutcome::Created { .. })) => {
                tracing::info!(database = %child, "Finished a fork attach that its client left");
                scan.failing.remove(&child);
                return;
            }
            Ok(AttachEnd::Published(_)) => None,
            Ok(AttachEnd::Nothing(error)) => Some(error.code),
            Err(error) => Some(error.into_anomaly().code),
        };
        let code = code.as_ref().map_or("not-published", |code| code.name);
        tracing::warn!(database = %child, code, "Could not finish a stopped fork attach yet");
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        if failed_for(&mut scan.failing, child, now, ATTACH_UNFINISHED_AFTER_MILLIS) {
            tracing::error!(target: "rtdb::incident", database = %child, pool = pool.as_str(), code,
                "A fork attach is unfinished for an hour more. The fork is not published, and every erase that reaches it waits. \
                 A pool without a live node needs one, or its forks stay");
        }
    }

    /// Takes one step for each class, and answers why the step of a class failed.
    async fn balance_cell(&self, journals: &mut BTreeMap<Pool, JournalWindow>) -> Result<BTreeMap<PoolClass, Anomaly>> {
        let records = self.desk.records();
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        let mut classes = BTreeMap::<PoolClass, Vec<Pool>>::new();
        let mut pressure = BTreeMap::new();
        for (pool, _) in self.membership().pool_views() {
            if let Some(class) = records.pool_class(&pool).await? {
                let observed = self.pool_pressure(&pool, journals.entry(pool.clone()).or_default(), now).await;
                pressure.insert(pool.clone(), observed);
                classes.entry(class).or_default().push(pool);
            }
        }
        journals.retain(|pool, _| pressure.contains_key(pool));
        let pressure = &pressure;
        let mut steps = stream::iter(classes).map(|(class, pools)| async move {
            let step = self.balance_class(&class, &pools, pressure).await;
            (class, step)
        }).buffer_unordered(CANDIDATES);
        let mut failed = BTreeMap::new();
        while let Some((class, step)) = steps.next().await {
            if let Err(error) = step {
                tracing::debug!(class = class.as_str(), code = %error.code, "The class balance step was deferred");
                failed.insert(class, error);
            }
        }
        Ok(failed)
    }

    /// The load of `pool`, with the rate of its journal if that can be read.
    async fn pool_pressure(&self, pool: &Pool, journal: &mut JournalWindow, now: i64) -> PoolPressure {
        if let Err(error) = journal.refresh(self.desk.records(), self.desk.cell(), pool, now).await {
            tracing::debug!(pool = pool.as_str(), code = %error.code, "The journal rate was unavailable");
        }
        let observed_at = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        self.membership().pool(pool).map_or_else(PoolPressure::default, |view| PoolPressure::observe(&view, journal, observed_at))
    }

    fn class_tenures(&self) -> Register<ClassTenure> {
        self.desk.records().store().family(ControlFamily::PoolClassBalance.declaration())
    }

    async fn balance_class(&self, class: &PoolClass, pools: &[Pool], pressure: &BTreeMap<Pool, PoolPressure>) -> Result<()> {
        let Some(held) = self.lead_class(class).await? else { return Ok(()) };
        self.advance_class(held, class, pools, pressure).await
    }

    /// The class record in the name of this process, if it is the one that balances the class.
    async fn lead_class(&self, class: &PoolClass) -> Result<Option<Tagged<ClassTenure>>> {
        let key = ControlFamily::PoolClassBalance.key(self.desk.cell().as_str(), &[class.as_str()])?;
        let tenures = self.class_tenures();
        let observed = tenures.read(&key).await?;
        if !self.leads_class(class).await? { return Ok(None); }
        self.take_class(key, observed).await
    }

    /// Carries out the work that the record `held` of the class names, or finds the next.
    async fn advance_class(
        &self, held: Tagged<ClassTenure>, class: &PoolClass, pools: &[Pool], pressure: &BTreeMap<Pool, PoolPressure>,
    ) -> Result<()> {
        let tenures = self.class_tenures();
        let work = match held.value.work {
            Some(work) => Tagged { tag: held.tag, value: work },
            None => {
                let Some(work) = self.find_work(class, pools, pressure).await? else { return Ok(()) };
                let value = ClassTenure { holder: self.instance, work: Some(work.clone()) };
                let Some(tag) = tenures.cas(Expected::held(&held.tag), &value).await?.applied() else { return Ok(()) };
                Tagged { tag, value: work }
            }
        };
        let next = match work.value {
            BalanceWork::Move(plan) => {
                if self.execute_balance_move(&plan).await? { Some(BalanceWork::Publish(plan)) } else { None }
            }
            BalanceWork::Publish(plan) => {
                let budget = &DispatchBudget::standard(self.dialer.monotonic());
                let order = Relocation::Balance(plan.order);
                self.desk.settle_route(Settled::Moved, &plan.from, plan.name, plan.db, &plan.to, &order, budget).await?;
                None
            }
            BalanceWork::Retire(pool) => self.retire_if_empty(&pool).await?,
        };
        tenures.cas(Expected::held(&work.tag), &ClassTenure { holder: self.instance, work: next }).await?;
        Ok(())
    }

    /// Whether this process is the first of the ranked members for the class.
    async fn leads_class(&self, class: &PoolClass) -> Result<bool> {
        let first = Membership::resolve_control(
            self.desk.records(), self.wall.as_ref(), ControlQuery::Ranked(ControlRank::ClassBalance(class.as_str())),
        ).await?.into_iter().next();
        let own_node = self.dialer.identity().node().to_string();
        Ok(first.is_some_and(|member| step::leads(member.instance() == self.instance, member.node().as_str() == own_node.as_str())))
    }

    /// The class record in the name of this process, with the work that `previous` left. `None` where another write came first.
    async fn take_class(
        &self, key: rtdb_store::register::RegisterKey, previous: Option<Tagged<ClassTenure>>,
    ) -> Result<Option<Tagged<ClassTenure>>> {
        let holder = previous.as_ref().map(|record| record.value.holder.as_u128());
        if step::holds_class(holder, self.instance.as_u128()) { return Ok(previous); }
        let tenures = self.class_tenures();
        let value = ClassTenure {
            holder: self.instance,
            work: previous.as_ref().and_then(|record| record.value.work.clone()),
        };
        let tag = previous.as_ref().map(|record| &record.tag);
        let taken = tenures.cas(Expected::at(&key, tag)?, &value).await?.applied();
        Ok(taken.map(|tag| Tagged { tag, value }))
    }

    /// Retires a pool that holds nothing any more. No work is left either way.
    async fn retire_if_empty(&self, pool: &Pool) -> Result<Option<BalanceWork>> {
        match self.desk.records().retire_route_pool(self.desk.cell(), pool).await {
            Err(error) if error.code != rtdb_cell_records::errors::POOL_NOT_EMPTY => Err(error),
            Ok(_) | Err(_) => Ok(None),
        }
    }

    async fn find_work(
        &self, class: &PoolClass, pools: &[Pool], pressure: &BTreeMap<Pool, PoolPressure>,
    ) -> Result<Option<BalanceWork>> {
        if let Some(work) = self.find_drain_work(class, pools).await? { return Ok(Some(work)); }
        self.find_pressure_work(pools, pressure).await
    }

    async fn find_drain_work(&self, class: &PoolClass, pools: &[Pool]) -> Result<Option<BalanceWork>> {
        let records = self.desk.records();
        let cell = self.desk.cell();
        for pool in pools {
            let draining = records.route_pool_draining(cell, pool).await?.is_some();
            let retired = draining && records.route_pool_retired(cell, pool).await?.is_some();
            if !step::drains(draining, retired) { continue; }
            let Some(domain) = records.pool_domain(pool).await? else { continue };
            if let Some(work) = self.move_out(class, pool, &domain).await? { return Ok(Some(work)); }
            // A pool that a node still has work in cannot retire yet, and other work goes first.
            if records.pool_still_needed(cell, pool).await?.is_none() {
                return Ok(Some(BalanceWork::Retire(pool.clone())));
            }
        }
        Ok(None)
    }

    /// The first move of a database out of the draining `pool` that another pool of its class takes.
    async fn move_out(&self, class: &PoolClass, pool: &Pool, domain: &PoolDomainRecord) -> Result<Option<BalanceWork>> {
        let records = self.desk.records();
        let cell = self.desk.cell();
        let mut cursor = None;
        loop {
            let snapshot = records.route_snapshot(cell, pool, cursor, 128).await?;
            // The pool stays while it is not known where such a database is: `pool_still_needed` names it.
            for unread in &snapshot.unread { self.passes_over(unread.database, pool); }
            for route in snapshot.routes {
                let wanted = PoolWanted {
                    class, domain: Some(domain), cover: &PoolCeiling::CellWide, exclude: Some(pool), holds_range: None,
                };
                let Some(to) = self.choose_pool(&wanted, route.database).await? else { break };
                if let Some(work) = self.plan_or_pass_over(route, to).await? {
                    return Ok(Some(work));
                }
            }
            let Some(after) = snapshot.after else { return Ok(None) };
            cursor = Some((snapshot.position, after));
        }
    }

    async fn find_pressure_work(
        &self, pools: &[Pool], pressure: &BTreeMap<Pool, PoolPressure>,
    ) -> Result<Option<BalanceWork>> {
        let open = self.open_pools(pools).await?;
        for (source, domain) in &open {
            let Some(source_load) = pressure.get(source) else { continue };
            if let Some(work) = self.relieve(source, domain, source_load, &open, pressure).await? { return Ok(Some(work)); }
        }
        Ok(None)
    }

    /// The pools that take a move, each with its domain.
    async fn open_pools(&self, pools: &[Pool]) -> Result<BTreeMap<Pool, PoolDomainRecord>> {
        let records = self.desk.records();
        let cell = self.desk.cell();
        let mut open = BTreeMap::new();
        for pool in pools {
            match records.require_open_route_pool(cell, pool).await {
                Ok(()) => {}
                Err(error) if error.code == rtdb_cell_records::errors::POOL_CLOSED => continue,
                Err(error) => return Err(error),
            }
            if let Some(domain) = records.pool_domain(pool).await? {
                open.insert(pool.clone(), domain);
            }
        }
        Ok(open)
    }

    /// The first move of a hot database out of `source` that a pool of `open` takes.
    async fn relieve(
        &self, source: &Pool, domain: &PoolDomainRecord, source_load: &PoolPressure,
        open: &BTreeMap<Pool, PoolDomainRecord>, pressure: &BTreeMap<Pool, PoolPressure>,
    ) -> Result<Option<BalanceWork>> {
        for database in source_load.hot_databases() {
            let Some(route) = self.decoded_route(database, source).await? else { continue };
            if route.value.pool != *source { continue; }
            let candidates = self.takers(source, domain, source_load, database, open, pressure);
            let Some(destination) = placement_pool(database, candidates) else { continue };
            if let Some(work) = self.plan_or_pass_over(route.value, destination).await? { return Ok(Some(work)); }
        }
        Ok(None)
    }

    /// The pools of `open` that can take `database` from `source`, each with its free weight.
    fn takers(
        &self, source: &Pool, domain: &PoolDomainRecord, source_load: &PoolPressure, database: Db,
        open: &BTreeMap<Pool, PoolDomainRecord>, pressure: &BTreeMap<Pool, PoolPressure>,
    ) -> Vec<(Pool, f64)> {
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        open.iter().filter_map(|(pool, candidate_domain)| {
            let takes = pool != source && candidate_domain == domain
                        && pressure.get(pool).is_some_and(|load| load.accepts(source_load, database));
            if takes { Some((pool.clone(), self.free_weight(pool, now)?)) } else { None }
        }).collect()
    }

    fn free_weight(&self, pool: &Pool, now: i64) -> Option<f64> {
        match self.membership().placement_capacity(pool, now) {
            PlacementCapacity::Available(weight) => Some(weight),
            _ => None,
        }
    }

    /// The route of `database`, which `source` counts among its hot ones. One that does not decode is passed over.
    async fn decoded_route(&self, database: Db, source: &Pool) -> Result<Option<Tagged<RouteRecord>>> {
        match self.desk.records().read_route(self.desk.cell(), database).await {
            Err(error) if undecoded(&error).is_some() => {
                self.passes_over(database, source);
                Ok(None)
            }
            route => route,
        }
    }

    /// A record of one database that does not decode holds back only that database.
    async fn plan_or_pass_over(&self, route: RouteRecord, to: Pool) -> Result<Option<BalanceWork>> {
        let (database, pool) = (route.database, route.pool.clone());
        match self.plan_move(route, to).await {
            Err(error) if undecoded(&error).is_some() => {
                self.passes_over(database, &pool);
                Ok(None)
            }
            planned => planned,
        }
    }

    fn passes_over(&self, database: Db, pool: &Pool) {
        tracing::error!(target: "rtdb::incident", %database, pool = pool.as_str(),
            "A record of a database does not decode, so the balancer cannot place the database and passes over it. Its pool does not retire");
    }

    async fn plan_move(&self, route: RouteRecord, to: Pool) -> Result<Option<BalanceWork>> {
        let records = self.desk.records();
        let cell = self.desk.cell();
        let Some(binding) = records.binding(cell, route.database).await? else { return Ok(None) };
        if step::is_unborn_fork(binding.birth.fork_reservation_pool.is_some(), binding.access.is_hidden())
            || !self.desk.may_balance(&route.pool, route.database).await?
        {
            return Ok(None);
        }
        if self.waits_after_return(route.database, &to) { return Ok(None); }
        let name = self.routed_name(route.database, binding.birth.name).await?;
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        if self.free_weight(&to, now).is_none() { return Ok(None); }
        Ok(Some(BalanceWork::Move(BalanceMove {
            db: route.database, name, from: route.pool, to, generation: route.generation,
            order: crate::fresh_uuid(self.desk.entropy())?,
        })))
    }

    /// The birth name `name` of `db`, if the route of that name still leads to it.
    async fn routed_name(&self, db: Db, name: Option<String>) -> Result<Option<DatabaseName>> {
        let Some(name) = name else { return Ok(None) };
        let routed = self.desk.records().read_named_route(self.desk.cell(), &name).await?;
        if !step::leads_to(routed.map(|bound| bound.value.database.0.as_u128()), db.0.as_u128()) { return Ok(None); }
        Ok(Some(DatabaseName::parse(&name)?))
    }

    /// Ends a balance move that the route holds and that no class work names ([`left_move`]), and says whether it did. A
    /// holder of the class that was superseded can have sent it after the work was gone. The class of a pool is bound once,
    /// and the work is read after the route showed the move, so work that is missing here never names the move again.
    async fn end_left_balance(&self, found: &UnfinishedMove, order: Uuid, budget: &DispatchBudget) -> Result<bool> {
        let (records, cell, source) = (self.desk.records(), self.desk.cell(), &found.source);
        let held = match records.pool_class(&source.pool).await? {
            Some(class) => {
                let key = ControlFamily::PoolClassBalance.key(cell.as_str(), &[class.as_str()])?;
                self.class_tenures().read(&key).await?.map(|held| held.value)
            }
            None => None,
        };
        let step = left_step(held.as_ref(), order, found.published);
        if step == LeftMove::Leave { return Ok(false); }
        let birth_name = records.binding(cell, source.database).await?.and_then(|binding| binding.birth.name);
        let plan = BalanceMove {
            db: source.database, name: self.routed_name(source.database, birth_name).await?,
            from: source.pool.clone(), to: found.to.clone(), generation: source.generation, order,
        };
        if step == LeftMove::CarryOn && !self.execute_balance_move(&plan).await? { return Ok(true); }
        // No class work records this adoption. Its answer, or the route that is published already, stands in for the record, and
        // a stop before the publication leaves the head adopted for the next scan.
        self.desk.settle_route(Settled::Moved, &plan.from, plan.name, plan.db, &plan.to, &found.order, budget).await?;
        Ok(true)
    }

    /// Whether the last move of `db` to `to` was given back so recently that it is not ordered again yet.
    fn waits_after_return(&self, db: Db, to: &Pool) -> bool {
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        !balance_rest::may_order(self.given_back.lock().get(&(db, to.clone())).copied(), now)
    }

    /// The source refused `work` and keeps the database.
    fn note_given_back(&self, work: &BalanceMove) {
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        let next = {
            let mut all = self.given_back.lock();
            all.retain(|_, held| balance_rest::counts(*held, now));
            let next = balance_rest::again(all.get(&(work.db, work.to.clone())).copied(), now);
            all.insert((work.db, work.to.clone()), next);
            next
        };
        if step::is_told(next.times, balance_rest::TOLD_AFTER) {
            tracing::error!(target: "rtdb::incident", database = %work.db, pool = work.from.as_str(), destination = work.to.as_str(),
                times = next.times, "The balancer could not move a database to another pool, several times in a row. Its source keeps \
                 it. The destination adopts no database, or the database is quarantined or ended");
        }
    }

    /// Reserves the move of `work` in the route. `None` where the pool closed or another order came first.
    async fn reserve_balance(&self, work: &BalanceMove) -> Result<Option<MoveAuthority>> {
        use rtdb_cell_records::records::{MoveAdmission, MoveReservation};
        let records = self.desk.records();
        let cell = self.desk.cell();
        let owner = Relocation::Balance(work.order);
        let source = match records.reserve_route_move(
            cell, &work.from, &work.to, work.db, work.generation, &owner, MoveAdmission::Order { name: None },
        ).await {
            Ok(MoveReservation::Selected(source)) => source,
            Ok(MoveReservation::Lost) => return Ok(None),
            Err(error) if error.code == rtdb_cell_records::errors::POOL_CLOSED
                && !records.holds_move_reservation(cell, work.db, &owner).await? =>
            {
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        Ok(Some(MoveAuthority::Route(source)))
    }

    async fn execute_balance_move(&self, work: &BalanceMove) -> Result<bool> {
        let budget = &DispatchBudget::standard(self.dialer.monotonic());
        let owner = Relocation::Balance(work.order);
        let Some(authority) = self.reserve_balance(work).await? else { return Ok(false) };
        match self.desk.carry_move(&work.from, work.name.clone(), work.db, &work.to, &authority, Judge::Always, budget).await? {
            LifecycleOutcome::PoolMoved { .. } => {
                self.given_back.lock().remove(&(work.db, work.to.clone()));
                Ok(true)
            }
            LifecycleOutcome::Refused { .. } => {
                let name = work.name.clone();
                self.desk.settle_route(Settled::Refused, &work.from, name, work.db, &work.to, &owner, budget).await?;
                // A failed abort leaves the class work in place, so the same order comes back here. It counts once.
                self.note_given_back(work);
                Ok(false)
            }
            _ => Err(Anomaly::from_code(rtdb_cell_records::errors::ACT_ANSWER, "Pool balance returned without moving the database")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_cell_records::records::RoutePosition;
    use rtdb_cell_records::standing::ReceiptKey;

    fn found(db: u128, key: &str) -> (Db, UnfinishedMove) {
        (Db(Uuid::from_u128(db)), UnfinishedMove {
            source: RouteRecord {
                pool: Pool::new("a"), database: Db(Uuid::from_u128(db)), incarnation: Uuid::from_u128(9),
                generation: RouteGeneration::FIRST, position: RoutePosition(1),
            },
            to: Pool::new("b"),
            order: Relocation::Lifecycle(ReceiptKey { issued_at_millis: 1, principal: "p".into(), key: key.into() }),
            published: false,
        })
    }

    /// The recorded states of a class around one order: before its work, with it, in its publication and after it.
    #[test]
    fn the_recovery_ends_only_a_move_whose_work_is_gone() {
        let [order, other] = [21, 22].map(Uuid::from_u128);
        let plan = |order| BalanceMove {
            db: Db(Uuid::from_u128(1)), name: None, from: Pool::new("a"), to: Pool::new("b"),
            generation: RouteGeneration::FIRST, order,
        };
        let held = |work| ClassTenure { holder: Uuid::from_u128(9), work };
        for published in [false, true] {
            let gone = if published { LeftMove::Finish } else { LeftMove::CarryOn };
            for named in [BalanceWork::Move(plan(order)), BalanceWork::Publish(plan(order))] {
                assert_eq!(left_step(Some(&held(Some(named))), order, published), LeftMove::Leave);
            }
            for work in [None, Some(BalanceWork::Move(plan(other))), Some(BalanceWork::Retire(Pool::new("a")))] {
                assert_eq!(left_step(Some(&held(work)), order, published), gone);
            }
            assert_eq!(left_step(None, order, published), gone, "the pool has no class");
        }
    }

    #[test]
    fn only_a_move_that_two_scans_in_a_row_find_is_taken_up() {
        let mut waiting = Waiting::default();
        assert!(waiting.observe(vec![found(1, "k")], false).is_empty());
        assert!(waiting.observe(vec![found(2, "k")], true).is_empty(), "two pages are one scan");
        assert_eq!(waiting.observe(vec![found(1, "k"), found(2, "later")], true), [found(1, "k")]);
        assert!(waiting.observe(Vec::new(), true).is_empty());
        assert!(waiting.observe(vec![found(1, "k")], true).is_empty(), "a scan without it starts the wait again");
    }
}
