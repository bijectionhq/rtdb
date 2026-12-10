//! A class owner drains closed pools through the ordinary, journalled pool move.

use std::collections::BTreeMap;

use rtdb_store::register::{Register, Tagged};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use super::*;
use crate::records::{MemberRecord, Relocation, RouteGeneration};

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
    /// Active Object driven by published membership. Each wake re-evaluates the closed pools.
    pub async fn run_balancer(&self, cancellation: CancellationToken) {
        let mut changes = self.membership().changes();
        cancellation.run_until_cancelled(async {
            loop {
                if let Err(error) = self.balance_cell().await {
                    tracing::debug!(code = %error.code, "The balance view was unavailable");
                }
                if changes.changed().await.is_err() { break; }
            }
        }).await;
    }

    async fn balance_cell(&self) -> Result<()> {
        let records = self.desk.records();
        let mut classes = BTreeMap::<PoolClass, Vec<Pool>>::new();
        for (pool, _) in self.membership().pool_views() {
            if let Some(class) = records.pool_class(&pool).await? {
                classes.entry(class).or_default().push(pool);
            }
        }
        stream::iter(classes).for_each_concurrent(CANDIDATES, |(class, pools)| async move {
            if let Err(error) = self.balance_class(&class, pools).await {
                tracing::debug!(class = class.as_str(), code = %error.code, "The class balance step was deferred");
            }
        }).await;
        Ok(())
    }

    fn class_tenures(&self) -> Register<ClassTenure> {
        self.desk.records().store().family(ControlFamily::PoolClassBalance.declaration())
    }

    async fn balance_class(&self, class: &PoolClass, pools: Vec<Pool>) -> Result<()> {
        let key = ControlFamily::PoolClassBalance.key(self.desk.cell().as_str(), &[class.as_str()])?;
        let tenures = self.class_tenures();
        let observed = tenures.read(&key).await?;
        let now = crate::wall_millis(self.wall.as_ref());
        let members = self.desk.records().list_members(&Pool::new(rtdb_identity::CONTROL_POOL)).await?;
        let live: Vec<_> = members.into_iter().filter(|member| member.is_control() && member.expires_at_millis > now).collect();
        let first = rtdb_value::rendezvous::rank(b"rtdb.cell.class-balancer.v1\0", class.as_str(), &live, MemberRecord::rank_id)
            .into_iter().next();
        let own_node = self.dialer.identity().node().to_string();
        if !first.is_some_and(|member| member.instance == self.instance
            && member.node.as_str() == own_node.as_str())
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
                let Some(work) = self.find_drain_work(class, pools).await? else { return Ok(()) };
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
                self.desk.finish_pool_move(&plan.from, plan.name, plan.db, plan.to, &Relocation::Balance(plan.order)).await?;
                None
            }
            BalanceWork::Retire(pool) => {
                match self.desk.records().retire_route_pool(self.desk.cell(), &pool).await {
                    Ok(_) => {}
                    Err(error) if error.code == crate::errors::POOL_NOT_EMPTY => {}
                    Err(error) => return Err(error),
                }
                None
            }
        };
        tenures.cas(&key, Some(&work.tag), &ClassTenure { holder: self.instance, work: next }).await?;
        Ok(())
    }

    async fn find_drain_work(&self, class: &PoolClass, pools: Vec<Pool>) -> Result<Option<BalanceWork>> {
        let records = self.desk.records();
        let cell = self.desk.cell();
        for pool in pools {
            if records.route_pool_draining(cell, &pool).await?.is_none() || records.route_pool_retired(cell, &pool).await?.is_some() {
                continue;
            }
            let Some(domain) = records.pool_domain(&pool).await? else { continue };
            let mut cursor = None;
            loop {
                let snapshot = records.route_snapshot(cell, &pool, cursor, 128).await?;
                for route in snapshot.routes {
                    let to = match self.choose_pool(class, route.database, Some(&domain), Some(&pool)).await {
                        Ok(to) => to,
                        Err(error) if error.code == crate::errors::NO_NODE => break,
                        Err(error) => return Err(error),
                    };
                    let Some(binding) = records.binding(cell, route.database).await? else { continue };
                    if matches!(binding.access, Some(rtdb_database::attached::TenantAccess::Hidden)) { continue; }
                    if !self.desk.may_balance(&pool, route.database).await? { continue; }
                    let name = match binding.birth.name {
                        Some(name) if records.read_named_route(cell, &name).await?
                            .is_some_and(|bound| bound.value.database == route.database) => Some(DatabaseName::parse(&name)?),
                        _ => None,
                    };
                    return Ok(Some(BalanceWork::Move(BalanceMove {
                        db: route.database,
                        name,
                        from: pool,
                        to,
                        generation: route.generation,
                        order: Uuid::new_v4(),
                    })));
                }
                let Some(after) = snapshot.after else { break };
                cursor = Some((snapshot.position, after));
            }
            if !records.route_pool_has_entries(cell, &pool).await? {
                return Ok(Some(BalanceWork::Retire(pool)));
            }
        }
        Ok(None)
    }

    async fn execute_balance_move(&self, work: &BalanceMove) -> Result<bool> {
        let records = self.desk.records();
        let cell = self.desk.cell();
        let owner = Relocation::Balance(work.order);
        let generation = match records.reserve_route_move(cell, &work.from, &work.to, work.db, work.generation, &owner).await {
            Ok(generation) => generation,
            Err(error) if (error.code == crate::errors::POOL_CLOSED || error.code == crate::errors::MOVE_CONFLICT)
                && !records.holds_move_reservation(cell, work.db, &owner).await? =>
            {
                return Ok(false);
            }
            Err(error) => return Err(error),
        };
        match self.desk.execute_admitted_pool_move(&work.from, work.name.clone(), work.db, work.to.clone(), generation).await? {
            LifecycleOutcome::PoolMoved { .. } => Ok(true),
            _ => Err(Anomaly::from_code(crate::errors::ACT_ANSWER, "Pool balance returned without moving the database")),
        }
    }
}
