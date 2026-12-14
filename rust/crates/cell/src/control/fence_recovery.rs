//! Constructs the recovery census from durable home heads and dispatches pool work as control.

use std::collections::{BTreeMap, BTreeSet};

use logkeeper_contract::{CellId, DbId, DbRef, Head, Lsn, Refusal};
use rtdb_log::scoped_head::{HeadCensus, HeadObservation};
use rtdb_typed::fence::{FenceAuthority, FenceNamespace, FenceRegister, LineageStamp};
use rtdb_value::coord::DatabaseId;

use crate::fences::{FenceEnrollment, FenceEnrollments, FenceLineages, invalid_record, registers_unavailable};
use crate::fences::rebuild::{FenceHome, FenceHomePresence, FenceLedgerListing, FenceRebuildPools, FenceRebuilder};
use crate::fences::rebuild::peer::{FenceRecoveryAnswer, FenceRecoveryRequest};
use crate::membership::{HomeWriter, MemberStatus};

use super::*;

impl ControlPlane {
    pub async fn rebuild_fence_registers(&self, namespace: FenceNamespace, rebuild: Uuid) -> Result<LineageStamp> {
        let store = self.registers().shared().objects();
        let cell = self.desk.cell();
        let lineages = FenceLineages::new(store.clone(), cell.clone());
        let directory = FenceEnrollments::new(store.clone(), cell.clone());
        let pools = PoolRecovery { plane: self, budget: DispatchBudget::standard() };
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
        let mut homes = Vec::new();
        for key in self.plane.heads.keys().await.map_err(rtdb_log::log_error)? {
            match self.plane.heads.read_key(&cell, &key).await {
                Ok((id, observed)) => {
                    let pool = crate::pool_of(&observed.head.pool);
                    let registered = self.plane.desk.records().log_pool(&pool).await?;
                    if registered != observed.head.pool { return Err(invalid_record()); }
                    homes.push(ObservedHome { pool, database: DatabaseId::from_log_number(id.0), observed });
                }
                Err(Refusal::RetiredUnborn { .. } | Refusal::NotFound) => {},
                Err(error) => return Err(rtdb_log::log_error(error)),
            }
        }
        Ok(homes)
    }

    async fn writer_member(&self, pool: &Pool, writer: [u8; 32]) -> Result<MemberStatus> {
        let view = Membership::published(self.plane.desk.records(), pool).await?;
        Ok(view.map_or(MemberStatus::Unknown, |view| {
            view.by_writer_key(writer, crate::wall_millis(self.plane.wall.as_ref()))
        }))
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

#[async_trait]
impl FenceRebuildPools for PoolRecovery<'_> {
    async fn homes(&self) -> Result<Vec<FenceHome>> {
        let mut homes = Vec::new();
        let records = self.plane.desk.records();
        let cell = self.plane.desk.cell();
        for home in self.observed_homes().await? {
            let Head::Hot { genesis, .. } = &home.observed.head.value else { continue };
            let route = records.read_route(cell, Db(home.database.uuid())).await?;
            if route.is_none_or(|route| route.value.pool != home.pool) { continue; }
            let presence = match self.writer_member(&home.pool, genesis.writer).await? {
                MemberStatus::Live(_) => FenceHomePresence::Live,
                MemberStatus::Absent => FenceHomePresence::Absent,
                MemberStatus::Unknown => FenceHomePresence::Unknown,
            };
            homes.push(FenceHome { pool: home.pool, database: home.database, writer_epoch: home.observed.writer_epoch, presence });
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
        let mut marked = BTreeMap::new();
        for home in self.observed_homes().await? {
            let address = self.address(&home.pool, home.database).await?;
            let annex = self.plane.heads.read_annex(&address, &home.observed.head.annex).await.map_err(rtdb_log::log_error)?;
            if annex.lineage_stamps.contains(&namespace.0) {
                marked.insert((home.pool.clone(), home.database), home);
            }
        }
        let mut listings = Vec::new();
        for home in marked.values() {
            let through = drained.get(&home.database).copied().unwrap_or(Lsn(0));
            listings.push(self.ledger(home, namespace, through).await?);
        }
        Ok(listings)
    }

    async fn readable_enrollments(&self, namespace: FenceNamespace) -> Result<Vec<FenceEnrollment>> {
        let mut entries = Vec::new();
        let records = self.plane.desk.records();
        for home in self.observed_homes().await? {
            let route = records.read_route(self.plane.desk.cell(), Db(home.database.uuid())).await?;
            if route.is_none_or(|route| route.value.pool != home.pool) || matches!(home.observed.head.value, Head::End { .. }) {
                continue;
            }
            let mut after = None;
            loop {
                let request = FenceRecoveryRequest::Directory { database: home.database, namespace, after };
                let Ok(FenceRecoveryAnswer::Directory { ledgers, next }) = self.ask_pool(&home.pool, home.database, request).await else { break };
                if next.is_some_and(|next| Some(&next) != ledgers.last() || after.is_some_and(|after| next <= after)) {
                    return Err(invalid_record());
                }
                entries.extend(ledgers.into_iter().map(|ledger| FenceEnrollment { ledger, database: home.database }));
                let Some(next) = next else { break };
                after = Some(next);
            }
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
