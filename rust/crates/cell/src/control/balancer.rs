//! A class owner balances placement through the ordinary, journalled pool move.

#[allow(clippy::unwrap_used, reason = "Verus proves that nothing here panics.")]
mod attach_turns;
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves that nothing here overflows.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod balance_rest;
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
        if !std::mem::replace(&mut self.seen, true) { return Due::Pass; }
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
        while let Some((found, ended)) = finished.next().await {
            let db = found.source.database;
            let error = match ended {
                Ok(finished) => {
                    if finished { tracing::info!(database = %db, "Ended a Move that its control process left"); }
                    self.failing.remove(&db);
                    continue;
                }
                Err(error) => error,
            };
            tracing::warn!(database = %db, code = %error.code, "Could not finish a Move yet");
            let now = rtdb_cell_records::timing::wall_millis(plane.wall.as_ref());
            let since = self.failing.entry(db).or_insert(now);
            if now.saturating_sub(*since) >= MOVE_UNFINISHED_AFTER_MILLIS {
                *since = now;
                tracing::error!(target: "rtdb::incident", database = %db, pool = found.source.pool.as_str(),
                    destination = found.to.as_str(), code = error.code.name,
                    "A Move is unfinished for an hour more. Once its source fenced the database, nobody serves it. The source takes \
                     it back only while the destination has not adopted it, so both pools need a live node");
            }
        }
        drop(finished);
        let open = &self.waiting;
        self.failing.retain(|db, _| open.before.contains_key(db) || open.now.contains_key(db));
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
    /// Whether this work carries on the move of `order`.
    fn names(&self, order: Uuid) -> bool {
        match self {
            Self::Move(plan) | Self::Publish(plan) => plan.order == order,
            Self::Retire(_) => false,
        }
    }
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
        for child in page.ended {
            let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
            if let Err(error) = self.desk.records().forget_ended_attach(self.desk.cell(), pool, child, now).await {
                tracing::warn!(database = %child, code = %error.code, "Could not forget an ended fork attach yet");
            }
        }
        let mut finished = stream::iter(stopped).map(|(child, _)| async move {
            let budget = &DispatchBudget::standard(self.dialer.monotonic());
            (child, self.desk.complete_attach(pool, child, budget).await)
        }).buffer_unordered(RECOVERED_MOVES);
        while let Some((child, attach)) = finished.next().await {
            let code = match attach {
                Ok(AttachEnd::Published(LifecycleOutcome::Created { .. })) => {
                    tracing::info!(database = %child, "Finished a fork attach that its client left");
                    scan.failing.remove(&child);
                    continue;
                }
                Ok(AttachEnd::Published(_)) => None,
                Ok(AttachEnd::Nothing(error)) => Some(error.code),
                Err(error) => Some(error.into_anomaly().code),
            };
            let code = code.as_ref().map_or("not-published", |code| code.name);
            tracing::warn!(database = %child, code, "Could not finish a stopped fork attach yet");
            let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
            let since = scan.failing.entry(child).or_insert(now);
            if now.saturating_sub(*since) >= ATTACH_UNFINISHED_AFTER_MILLIS {
                *since = now;
                tracing::error!(target: "rtdb::incident", database = %child, pool = pool.as_str(), code,
                    "A fork attach is unfinished for an hour more. The fork is not published, and every erase that reaches it waits. \
                     A pool without a live node needs one, or its forks stay");
            }
        }
        let open = &scan.waiting;
        scan.failing.retain(|child, _| open.before.contains_key(child) || open.now.contains_key(child));
        Ok(())
    }

    /// Takes one step for each class, and answers why the step of a class failed.
    async fn balance_cell(&self, journals: &mut BTreeMap<Pool, JournalWindow>) -> Result<BTreeMap<PoolClass, Anomaly>> {
        let records = self.desk.records();
        let cell = self.desk.cell();
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        let mut classes = BTreeMap::<PoolClass, Vec<Pool>>::new();
        let mut pressure = BTreeMap::new();
        for (pool, _) in self.membership().pool_views() {
            if let Some(class) = records.pool_class(&pool).await? {
                let journal = journals.entry(pool.clone()).or_default();
                if let Err(error) = journal.refresh(records, cell, &pool, now).await {
                    tracing::debug!(pool = pool.as_str(), code = %error.code, "The journal rate was unavailable");
                }
                let observed_at = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
                let observed = self.membership().pool(&pool)
                    .map_or_else(PoolPressure::default, |view| PoolPressure::observe(&view, journal, observed_at));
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

    fn class_tenures(&self) -> Register<ClassTenure> {
        self.desk.records().store().family(ControlFamily::PoolClassBalance.declaration())
    }

    async fn balance_class(&self, class: &PoolClass, pools: &[Pool], pressure: &BTreeMap<Pool, PoolPressure>) -> Result<()> {
        let key = ControlFamily::PoolClassBalance.key(self.desk.cell().as_str(), &[class.as_str()])?;
        let tenures = self.class_tenures();
        let observed = tenures.read(&key).await?;
        let first = Membership::resolve_control(
            self.desk.records(), self.wall.as_ref(), ControlQuery::Ranked(ControlRank::ClassBalance(class.as_str())),
        ).await?.into_iter().next();
        let own_node = self.dialer.identity().node().to_string();
        if !first.is_some_and(|member| member.instance() == self.instance
            && member.node().as_str() == own_node.as_str())
        {
            return Ok(());
        }
        let held = match observed {
            Some(held) if held.value.holder == self.instance => held,
            previous => {
                let value = ClassTenure {
                    holder: self.instance,
                    work: previous.as_ref().and_then(|record| record.value.work.clone()),
                };
                let tag = previous.as_ref().map(|record| &record.tag);
                let Some(tag) = tenures.cas(Expected::at(&key, tag)?, &value).await?.applied() else { return Ok(()) };
                Tagged { tag, value }
            }
        };
        let work = match held.value.work {
            Some(work) => Tagged { tag: held.tag, value: work },
            None => {
                let available = match self.find_drain_work(class, pools).await? {
                    Some(work) => Some(work),
                    None => self.find_pressure_work(pools, pressure).await?,
                };
                let Some(work) = available else { return Ok(()) };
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
            BalanceWork::Retire(pool) => {
                match self.desk.records().retire_route_pool(self.desk.cell(), &pool).await {
                    Ok(_) => {}
                    Err(error) if error.code == rtdb_cell_records::errors::POOL_NOT_EMPTY => {}
                    Err(error) => return Err(error),
                }
                None
            }
        };
        tenures.cas(Expected::held(&work.tag), &ClassTenure { holder: self.instance, work: next }).await?;
        Ok(())
    }

    async fn find_drain_work(&self, class: &PoolClass, pools: &[Pool]) -> Result<Option<BalanceWork>> {
        let records = self.desk.records();
        let cell = self.desk.cell();
        for pool in pools {
            if records.route_pool_draining(cell, pool).await?.is_none() || records.route_pool_retired(cell, pool).await?.is_some() {
                continue;
            }
            let Some(domain) = records.pool_domain(pool).await? else { continue };
            let mut cursor = None;
            loop {
                let snapshot = records.route_snapshot(cell, pool, cursor, 128).await?;
                // The pool stays while it is not known where such a database is: `pool_still_needed` names it.
                for unread in &snapshot.unread { self.passes_over(unread.database, pool); }
                for route in snapshot.routes {
                    let wanted = PoolWanted {
                        class, domain: Some(&domain), cover: &PoolCeiling::CellWide, exclude: Some(pool), holds_range: None,
                    };
                    let Some(to) = self.choose_pool(&wanted, route.database).await? else { break };
                    if let Some(work) = self.plan_or_pass_over(route, to).await? {
                        return Ok(Some(work));
                    }
                }
                let Some(after) = snapshot.after else { break };
                cursor = Some((snapshot.position, after));
            }
            // A pool that a node still has work in cannot retire yet, and other work goes first.
            if records.pool_still_needed(cell, pool).await?.is_none() {
                return Ok(Some(BalanceWork::Retire(pool.clone())));
            }
        }
        Ok(None)
    }

    async fn find_pressure_work(
        &self, pools: &[Pool], pressure: &BTreeMap<Pool, PoolPressure>,
    ) -> Result<Option<BalanceWork>> {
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
        for (source, domain) in &open {
            let Some(source_load) = pressure.get(source) else { continue };
            for database in source_load.hot_databases() {
                let route = match records.read_route(cell, database).await {
                    Ok(Some(route)) => route,
                    Ok(None) => continue,
                    Err(error) if undecoded(&error).is_some() => {
                        self.passes_over(database, source);
                        continue;
                    }
                    Err(error) => return Err(error),
                };
                if route.value.pool != *source { continue; }
                let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
                let candidates = open.iter().filter_map(|(pool, candidate_domain)| {
                    let PlacementCapacity::Available(weight) = self.membership().placement_capacity(pool, now) else {
                        return None;
                    };
                    (pool != source && candidate_domain == domain
                        && pressure.get(pool).is_some_and(|load| load.accepts(source_load, database)))
                        .then(|| (pool.clone(), weight))
                }).collect();
                if let Some(destination) = placement_pool(database, candidates)
                    && let Some(work) = self.plan_or_pass_over(route.value, destination).await?
                {
                    return Ok(Some(work));
                }
            }
        }
        Ok(None)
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
        if (binding.birth.fork_reservation_pool.is_some() && binding.access.is_hidden())
            || !self.desk.may_balance(&route.pool, route.database).await?
        {
            return Ok(None);
        }
        if self.waits_after_return(route.database, &to) { return Ok(None); }
        let name = self.routed_name(route.database, binding.birth.name).await?;
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        if !matches!(self.membership().placement_capacity(&to, now), PlacementCapacity::Available(_)) {
            return Ok(None);
        }
        Ok(Some(BalanceWork::Move(BalanceMove {
            db: route.database, name, from: route.pool, to, generation: route.generation,
            order: crate::fresh_uuid(self.desk.entropy())?,
        })))
    }

    /// The birth name `name` of `db`, if the route of that name still leads to it.
    async fn routed_name(&self, db: Db, name: Option<String>) -> Result<Option<DatabaseName>> {
        let Some(name) = name else { return Ok(None) };
        let routed = self.desk.records().read_named_route(self.desk.cell(), &name).await?;
        Ok(match routed {
            Some(bound) if bound.value.database == db => Some(DatabaseName::parse(&name)?),
            _ => None,
        })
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
        if next.times >= balance_rest::TOLD_AFTER {
            tracing::error!(target: "rtdb::incident", database = %work.db, pool = work.from.as_str(), destination = work.to.as_str(),
                times = next.times, "The balancer could not move a database to another pool, several times in a row. Its source keeps \
                 it. The destination adopts no database, or the database is quarantined or ended");
        }
    }

    async fn execute_balance_move(&self, work: &BalanceMove) -> Result<bool> {
        let budget = &DispatchBudget::standard(self.dialer.monotonic());
        let records = self.desk.records();
        let cell = self.desk.cell();
        let owner = Relocation::Balance(work.order);
        use rtdb_cell_records::records::{MoveAdmission, MoveReservation};
        let source = match records.reserve_route_move(
            cell, &work.from, &work.to, work.db, work.generation, &owner, MoveAdmission::Order { name: None },
        ).await {
            Ok(MoveReservation::Selected(source)) => source,
            Ok(MoveReservation::Lost) => return Ok(false),
            Err(error) if error.code == rtdb_cell_records::errors::POOL_CLOSED
                && !records.holds_move_reservation(cell, work.db, &owner).await? =>
            {
                return Ok(false);
            }
            Err(error) => return Err(error),
        };
        let authority = MoveAuthority::Route(source);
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
