//! A class owner balances placement through the ordinary, journalled pool move.

mod pressure;

use std::collections::BTreeMap;
use std::time::Duration;

use rtdb_store::register::{Register, Tagged};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use super::*;
use rtdb_cell_records::records::{ControlFamily, MoveAuthority, Relocation, RouteGeneration, RouteRecord};

use pressure::{JournalWindow, PoolPressure};

const MOVE_RECOVERY_INTERVAL: Duration = Duration::from_secs(5);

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

impl ControlPlane {
    /// Active Object driven by published membership and the due time for Move recovery.
    pub async fn run_balancer(&self, cancellation: CancellationToken) {
        let mut changes = self.membership().changes();
        let mut journals = BTreeMap::new();
        let mut recovery = tokio::time::interval(MOVE_RECOVERY_INTERVAL);
        recovery.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut after = None;
        cancellation.run_until_cancelled(async {
            loop {
                if let Err(error) = self.balance_cell(&mut journals).await {
                    tracing::debug!(code = %error.code, "The balance view was unavailable");
                }
                loop {
                    tokio::select! {
                        biased;
                        _ = recovery.tick() => {
                            match self.desk.records().recover_refused_moves_page(self.desk.cell(), after.as_deref()).await {
                                Ok(next) => after = next,
                                Err(error) => tracing::warn!(code = %error.code, "Could not scan for refused Moves"),
                            }
                        }
                        change = changes.changed() => {
                            if change.is_err() { return; }
                            break;
                        }
                    }
                }
            }
        }).await;
    }

    async fn balance_cell(&self, journals: &mut BTreeMap<Pool, JournalWindow>) -> Result<()> {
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
        stream::iter(classes).for_each_concurrent(CANDIDATES, |(class, pools)| async move {
            if let Err(error) = self.balance_class(&class, &pools, pressure).await {
                tracing::debug!(class = class.as_str(), code = %error.code, "The class balance step was deferred");
            }
        }).await;
        Ok(())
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
                let Some(tag) = tenures.cas(&key, tag, &value).await?.applied() else { return Ok(()) };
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
                let Some(tag) = tenures.cas(&key, Some(&held.tag), &value).await?.applied() else { return Ok(()) };
                Tagged { tag, value: work }
            }
        };
        let next = match work.value {
            BalanceWork::Move(plan) => {
                if self.execute_balance_move(&plan).await? { Some(BalanceWork::Publish(plan)) } else { None }
            }
            BalanceWork::Publish(plan) => {
                let budget = &DispatchBudget::standard(self.dialer.monotonic());
                self.desk.finish_pool_move(&plan.from, plan.name, plan.db, plan.to, &Relocation::Balance(plan.order), budget).await?;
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
        tenures.cas(&key, Some(&work.tag), &ClassTenure { holder: self.instance, work: next }).await?;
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
                for route in snapshot.routes {
                    let to = match self.choose_pool(class, route.database, Some(&domain), Some(pool)).await {
                        Ok(to) => to,
                        Err(error) if error.code == rtdb_cell_records::errors::NO_NODE => break,
                        Err(error) => return Err(error),
                    };
                    if let Some(work) = self.plan_move(route, to).await? {
                        return Ok(Some(work));
                    }
                }
                let Some(after) = snapshot.after else { break };
                cursor = Some((snapshot.position, after));
            }
            // A pool that still has to release a moved database's segments cannot retire yet, and other work goes first.
            if !records.route_pool_has_entries(cell, pool).await? && !records.pool_holds_segments(pool).await? {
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
            let source_load = &pressure[source];
            for database in source_load.hot_databases() {
                let Some(route) = records.read_route(cell, database).await? else { continue };
                if route.value.pool != *source { continue; }
                let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
                let candidates = open.iter().filter_map(|(pool, candidate_domain)| {
                    let PlacementCapacity::Available(weight) = self.membership().placement_capacity(pool, now) else {
                        return None;
                    };
                    (pool != source && candidate_domain == domain && pressure[pool].accepts(source_load, database))
                        .then(|| (pool.clone(), weight))
                }).collect();
                if let Some(destination) = placement_pool(database, candidates)
                    && let Some(work) = self.plan_move(route.value, destination).await?
                {
                    return Ok(Some(work));
                }
            }
        }
        Ok(None)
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
        let name = match binding.birth.name {
            Some(name) if records.read_named_route(cell, &name).await?
                .is_some_and(|bound| bound.value.database == route.database) => Some(DatabaseName::parse(&name)?),
            _ => None,
        };
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        if !matches!(self.membership().placement_capacity(&to, now), PlacementCapacity::Available(_)) {
            return Ok(None);
        }
        Ok(Some(BalanceWork::Move(BalanceMove {
            db: route.database, name, from: route.pool, to, generation: route.generation,
            order: crate::fresh_uuid(self.desk.entropy())?,
        })))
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
        match self.desk.execute_admitted_pool_move(&work.from, work.name.clone(), work.db, work.to.clone(), MoveAuthority::Route(source), budget).await {
            Ok(LifecycleOutcome::PoolMoved { .. }) => Ok(true),
            Err(_) if self.desk.move_source_ended_without_moving(&work.from, work.db, budget).await? => {
                records.abort_admitted_move(cell, work.db, &work.from, &owner).await?;
                Ok(false)
            }
            Err(error) => Err(error),
            Ok(_) => Err(Anomaly::from_code(rtdb_cell_records::errors::ACT_ANSWER, "Pool balance returned without moving the database")),
        }
    }
}
