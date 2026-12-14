//! Constructs the recovery census from durable home heads and dispatches pool work as control.

use std::collections::{BTreeMap, BTreeSet};

use logkeeper_contract::{CellId, DbId, DbRef, Head, Lsn, Refusal};
use rtdb_log::scoped_head::{HeadCensus, HeadObservation};
use rtdb_typed::fence::{FenceAuthority, FenceNamespace, FenceRegister, LineageStamp};
use rtdb_value::coord::DatabaseId;

use rtdb_cell_records::fences::{FenceEnrollment, FenceEnrollments, FenceLineages, invalid_record, registers_unavailable};
use crate::fence_rebuild::{FenceHome, FenceHomePresence, FenceLedgerListing, FenceRebuildPools, FenceRebuilder};
use crate::fence_recovery_wire::{FenceRecoveryAnswer, FenceRecoveryRequest};
use rtdb_cell_membership::membership::{HomeWriter, MemberStatus};

use super::*;

pub(super) const FENCE_RECOVERY_BUDGET: Duration = Duration::from_secs(30 * 60);
const RECOVERY_HEAD_READS: usize = 32;

impl ControlPlane {
    pub(super) async fn rebuild_fence_registers(
        &self, namespace: FenceNamespace, rebuild: Uuid, budget: DispatchBudget,
    ) -> Result<LineageStamp> {
        if budget.expired() { return Err(registers_unavailable()); }
        let store = self.registers().directory().shared().objects();
        let cell = self.desk.cell();
        let lineages = FenceLineages::new(store.clone(), cell.clone());
        let directory = FenceEnrollments::new(store.clone(), cell.clone());
        let pools = PoolRecovery { plane: self, budget };
        FenceRebuilder { lineages: &lineages, directory: &directory, pools: &pools }
            .rebuild_declared_loss(namespace, rebuild).await
    }
}

struct PoolRecovery<'a> {
    plane: &'a ControlPlane,
    budget: DispatchBudget,
}

struct ObservedHome {
    pool: Pool,
    database: DatabaseId,
    observed: HeadObservation,
}

impl PoolRecovery<'_> {
    async fn address(&self, pool: &Pool, database: DatabaseId) -> Result<DbRef> {
        let cell = CellId::new(self.plane.desk.cell().as_str()).ok_or_else(invalid_record)?;
        let pool = self.plane.desk.records().log_pool(pool).await?;
        Ok(DbRef { cell, pool, db: DbId(database.uuid().as_u128()) })
    }

    async fn observed_homes(&self) -> Result<Vec<ObservedHome>> {
        let cell = CellId::new(self.plane.desk.cell().as_str()).ok_or_else(invalid_record)?;
        let keys = self.budget.run(self.plane.heads.keys()).await
            .ok_or_else(registers_unavailable)?.map_err(rtdb_log::log_error)?;
        let mut reads = stream::iter(keys).map(|key| {
            let cell = cell.clone();
            async move {
                match self.budget.run(self.plane.heads.read_key(&cell, &key)).await.ok_or_else(registers_unavailable)? {
                    Ok((id, observed)) => Ok(Some(ObservedHome {
                        pool: crate::decide::pool_of(&observed.head.pool),
                        database: DatabaseId::from_log_number(id.0),
                        observed,
                    })),
                    Err(Refusal::RetiredUnborn { .. } | Refusal::NotFound) => Ok(None),
                    Err(error) => Err(rtdb_log::log_error(error)),
                }
            }
        }).buffered(RECOVERY_HEAD_READS);
        let mut homes = Vec::new();
        let mut pools = BTreeMap::new();
        while let Some(read) = reads.next().await {
            if let Some(home) = read? {
                let registered = match pools.entry(home.pool.clone()) {
                    std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        let pool = self.budget.run(self.plane.desk.records().log_pool(&home.pool)).await
                            .ok_or_else(registers_unavailable)??;
                        entry.insert(pool)
                    }
                };
                if *registered != home.observed.head.pool { return Err(invalid_record()); }
                homes.push(home);
            }
        }
        Ok(homes)
    }

    async fn ask_member(
        &self, member: &WriterPeer, request: &peer::Request,
    ) -> Result<FenceRecoveryAnswer> {
        let answer = self.plane.dialer.request_writer_peer(member, request, self.budget).await?;
        match answer {
            Answer::FenceRecovery(answer) => Ok(answer),
            Answer::Refused(error) => Err(error),
            _ => Err(invalid_record()),
        }
    }

    async fn ask_pool(&self, pool: &Pool, database: DatabaseId, request: FenceRecoveryRequest) -> Result<FenceRecoveryAnswer> {
        let key = database.hex();
        let request = peer::Request::FenceRecovery(request);
        let mut unavailable = registers_unavailable();
        let DispatchResolution::Live(targets) = self.plane.edge.resolve_dispatch(pool, &key, self.budget).await
        else { return Err(unavailable) };
        for candidate in targets.into_iter().take(CANDIDATES) {
            if self.budget.expired() { return Err(unavailable); }
            match self.ask_member(&candidate, &request).await {
                Ok(answer) => return Ok(answer),
                Err(error) => unavailable = error,
            }
        }
        Err(unavailable)
    }

    async fn ask_writer(&self, home: &FenceHome, request: FenceRecoveryRequest) -> Result<Option<FenceRecoveryAnswer>> {
        let address = self.budget.run(self.address(&home.pool, home.database)).await.ok_or_else(registers_unavailable)??;
        let head = match self.budget.run(self.plane.heads.read(&address)).await.ok_or_else(registers_unavailable)? {
            Ok(head) => head,
            Err(Refusal::NotFound | Refusal::RetiredUnborn { .. }) => return Ok(None),
            Err(error) => return Err(rtdb_log::log_error(error)),
        };
        if head.head.pool != address.pool || head.writer_epoch != home.writer_epoch { return Ok(None); }
        let Head::Hot { genesis, .. } = &head.head.value else { return Ok(None) };
        let control_pool = Pool::new(rtdb_identity::CONTROL_POOL);
        let deadline = self.budget.deadline();
        let HomeWriter::Live(member) = Membership::resolve_home_writer(
            self.plane.desk.records(), self.plane.desk.cell(), &control_pool, &home.pool,
            genesis.writer, self.plane.wall.as_ref(), deadline,
        ).await? else { return Err(registers_unavailable()) };
        self.ask_member(&member, &peer::Request::FenceRecovery(request)).await.map(Some)
    }

    async fn ledger(&self, home: &ObservedHome, namespace: FenceNamespace, through: Lsn) -> Result<FenceLedgerListing> {
        let mut register = FenceRegister::default();
        let mut sealed_ids = BTreeSet::new();
        let mut basis = None;
        let mut after = None;
        loop {
            let request = FenceRecoveryRequest::Ledger { database: home.database, namespace, through, after };
            let FenceRecoveryAnswer::Ledger(page) = self.ask_pool(&home.pool, home.database, request).await? else {
                return Err(invalid_record());
            };
            if page.through < through { return Err(registers_unavailable()); }
            let Some(floor) = page.floor else {
                if after.is_some() || page.stamp.is_some() { return Err(invalid_record()); }
                return Ok(FenceLedgerListing { database: home.database, through: page.through, fences: register });
            };
            let stamp = if let Some(stamp) = page.stamp {
                let branch = (floor, stamp.issuer, stamp.sealed_below);
                if basis.get_or_insert(branch) != &branch { return Err(registers_unavailable()); }
                if stamp.sealed_ids.iter().any(|id| after.is_some_and(|after| *id <= after) || !sealed_ids.insert(*id)) {
                    return Err(invalid_record());
                }
                if let Some(next) = stamp.next {
                    if stamp.sealed_ids.last() != Some(&next) { return Err(invalid_record()); }
                    after = Some(next);
                    continue;
                }
                Some(LineageStamp::new(stamp.issuer, sealed_ids, stamp.sealed_below).ok_or_else(invalid_record)?)
            } else {
                if after.is_some() { return Err(registers_unavailable()); }
                None
            };
            let authority = FenceAuthority::new(floor, stamp).map_err(|_| invalid_record())?;
            register.restore_authority(namespace, authority).map_err(|_| invalid_record())?;
            return Ok(FenceLedgerListing { database: home.database, through: page.through, fences: register });
        }
    }
}

#[cfg(test)]
async fn writer_member(
    records: &ControlRecords, pool: &Pool, writer: [u8; 32], wall: &dyn WallClock, budget: DispatchBudget,
) -> Result<MemberStatus> {
    let view = budget.run(Membership::published(records, pool)).await.ok_or_else(registers_unavailable)??;
    Ok(view.map_or(MemberStatus::Unknown, |view| view.by_writer_key(writer, rtdb_cell_records::timing::wall_millis(wall))))
}

#[async_trait]
impl FenceRebuildPools for PoolRecovery<'_> {
    async fn homes(&self) -> Result<Vec<FenceHome>> {
        let records = self.plane.desk.records();
        let cell = self.plane.desk.cell();
        let hot: Vec<_> = self.observed_homes().await?.into_iter()
            .filter_map(|home| match &home.observed.head.value {
                Head::Hot { genesis, .. } => Some((home.pool, home.database, home.observed.writer_epoch, genesis.writer)),
                _ => None,
            })
            .collect();
        let mut views = BTreeMap::new();
        for (pool, _, _, _) in &hot {
            if !views.contains_key(pool) {
                let view = self.budget.run(Membership::published(records, pool)).await.ok_or_else(registers_unavailable)??;
                views.insert(pool.clone(), view);
            }
        }
        let now = rtdb_cell_records::timing::wall_millis(self.plane.wall.as_ref());
        let mut checks = stream::iter(hot).map(|(pool, database, writer_epoch, writer)| async move {
            let route = self.budget.run(records.read_route(cell, Db(database.uuid()))).await
                .ok_or_else(registers_unavailable)??;
            if route.is_none_or(|route| route.value.pool != pool) { return Ok(None); }
            Ok::<_, Anomaly>(Some((pool, database, writer_epoch, writer)))
        }).buffered(RECOVERY_HEAD_READS);
        let mut homes = Vec::new();
        while let Some(checked) = checks.next().await {
            let Some((pool, database, writer_epoch, writer)) = checked? else { continue };
            let status = views.get(&pool).and_then(|view| view.as_ref())
                .map_or(MemberStatus::Unknown, |view| view.by_writer_key(writer, now));
            let presence = match status {
                MemberStatus::Live(_) => FenceHomePresence::Live,
                MemberStatus::Absent => FenceHomePresence::Absent,
                MemberStatus::Unknown => FenceHomePresence::Unknown,
            };
            homes.push(FenceHome { pool, database, writer_epoch, presence });
        }
        Ok(homes)
    }

    async fn drain(&self, home: &FenceHome, namespace: FenceNamespace, rebuild: Uuid) -> Result<Lsn> {
        let request = FenceRecoveryRequest::Drain { database: home.database, epoch: home.writer_epoch, namespace, rebuild };
        match self.ask_writer(home, request).await? {
            Some(FenceRecoveryAnswer::Through(through)) => Ok(through),
            None => Err(registers_unavailable()),
            Some(_) => Err(invalid_record()),
        }
    }

    async fn fence_absent(&self, home: &FenceHome) -> Result<Lsn> {
        let request = FenceRecoveryRequest::SealAbsent { database: home.database, epoch: home.writer_epoch };
        match self.ask_pool(&home.pool, home.database, request).await? {
            FenceRecoveryAnswer::Through(through) => Ok(through),
            _ => Err(invalid_record()),
        }
    }

    async fn marked_ledgers(
        &self, namespace: FenceNamespace, drained: &BTreeMap<DatabaseId, Lsn>,
    ) -> Result<Vec<FenceLedgerListing>> {
        let cell = CellId::new(self.plane.desk.cell().as_str()).ok_or_else(invalid_record)?;
        let observed = self.observed_homes().await?;
        let mut annexes = stream::iter(observed).map(|home| {
            let address = DbRef {
                cell: cell.clone(),
                pool: home.observed.head.pool.clone(),
                db: DbId(home.database.uuid().as_u128()),
            };
            async move {
                let annex = self.budget.run(self.plane.heads.read_annex(&address, &home.observed.head.annex)).await
                    .ok_or_else(registers_unavailable)?.map_err(rtdb_log::log_error)?;
                Ok::<_, Anomaly>(annex.lineage_stamps.contains(&namespace.0).then_some(home))
            }
        }).buffered(RECOVERY_HEAD_READS);
        let mut marked = BTreeMap::new();
        while let Some(found) = annexes.next().await {
            if let Some(home) = found? {
                marked.insert((home.pool.clone(), home.database), home);
            }
        }
        let mut reads = stream::iter(marked.into_values()).map(|home| async move {
            let through = drained.get(&home.database).copied().unwrap_or(Lsn(0));
            self.ledger(&home, namespace, through).await
        }).buffered(RECOVERY_HEAD_READS);
        let mut listings = Vec::new();
        while let Some(listing) = reads.next().await {
            listings.push(listing?);
        }
        Ok(listings)
    }

    async fn readable_enrollments(&self, namespace: FenceNamespace) -> Result<Vec<FenceEnrollment>> {
        let records = self.plane.desk.records();
        let cell = self.plane.desk.cell();
        let candidates: Vec<_> = self.observed_homes().await?.into_iter()
            .filter(|home| !matches!(home.observed.head.value, Head::End { .. }))
            .collect();
        let mut scans = stream::iter(candidates).map(|home| async move {
            let route = self.budget.run(records.read_route(cell, Db(home.database.uuid()))).await
                .ok_or_else(registers_unavailable)??;
            if route.is_none_or(|route| route.value.pool != home.pool) { return Ok(Vec::new()); }
            let mut found = Vec::new();
            let mut after = None;
            loop {
                let request = FenceRecoveryRequest::Directory { database: home.database, namespace, after };
                let page = self.ask_pool(&home.pool, home.database, request).await;
                if self.budget.expired() { return Err(registers_unavailable()); }
                let Ok(FenceRecoveryAnswer::Directory { ledgers, next }) = page else { break };
                if next.is_some_and(|next| Some(&next) != ledgers.last() || after.is_some_and(|after| next <= after)) {
                    return Err(invalid_record());
                }
                found.extend(ledgers.into_iter().map(|ledger| FenceEnrollment { ledger, database: home.database }));
                let Some(next) = next else { break };
                after = Some(next);
            }
            Ok(found)
        }).buffered(RECOVERY_HEAD_READS);
        let mut entries = Vec::new();
        while let Some(found) = scans.next().await {
            entries.extend(found?);
        }
        Ok(entries)
    }

    async fn resume(&self, home: &FenceHome, namespace: FenceNamespace, rebuild: Uuid) -> Result<()> {
        let request = FenceRecoveryRequest::Resume { database: home.database, epoch: home.writer_epoch, namespace, rebuild };
        match self.ask_writer(home, request).await? {
            Some(FenceRecoveryAnswer::Resumed) | None => Ok(()),
            Some(_) => Err(invalid_record()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_blob::{StorageRoot, memory::MemoryBlobStore};
    use rtdb_effects::deterministic::{CallFault, CallRule, DeterministicEffects, FaultPlan, Occurrence, ProcessIdentity, Seed};
    use tokio::time::Instant;

    #[test]
    fn recovery_membership_reads_spend_the_same_caller_budget() {
        let (opened, _) = MemoryBlobStore::new("recovery-membership-deadline")
            .open_with_retirement(&StorageRoot::root()).unwrap();
        let delay = Duration::from_secs(2);
        let effects = DeterministicEffects::new(Seed(22), FaultPlan::empty().with_call_rule(CallRule {
            process: None, domain: "blob".into(), operation: Some("get_tagged".into()),
            detail: None, occurrence: Occurrence::Every, fault: CallFault::Delay(delay),
        })).unwrap();
        let records = ControlRecords::new(opened.registers.faulty(effects.consultation(), ProcessIdentity::new("recovery")));
        let wall = rtdb_effects::manual::FixedWall::at_micros(0);

        effects.block_on(async {
            let start = Instant::now();
            let deadline = start + Duration::from_secs(3);
            let budget = DispatchBudget::until(deadline);
            let pool = Pool::new("membership");
            let first = writer_member(&records, &pool, [1; 32], wall.as_ref(), budget).await.unwrap();
            assert!(matches!(first, MemberStatus::Unknown));
            assert_eq!(Instant::now(), start + delay);
            let error = writer_member(&records, &pool, [2; 32], wall.as_ref(), budget).await.unwrap_err();
            assert_eq!(error.code, registers_unavailable().code);
            assert_eq!(Instant::now(), deadline);
        });
    }
}
