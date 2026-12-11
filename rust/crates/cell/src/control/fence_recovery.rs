//! Constructs the recovery census from durable home heads and dispatches pool work as control.

use std::collections::{BTreeMap, BTreeSet};

use logkeeper_contract::{CellId, DbId, DbRef, EndCause, Head, Lsn, Refusal};
use rtdb_log::{head_annex::HeadAnnex, scoped_head::{HeadObservation, ScopedHeadRegisters}};
use rtdb_typed::fence::{FenceAuthority, FenceNamespace, FenceRegister, LineageStamp};
use rtdb_value::coord::DatabaseId;

use crate::fences::{FenceEnrollment, FenceEnrollments, FenceLineages, invalid_record, registers_unavailable};
use crate::fences::rebuild::{FenceHome, FenceHomePresence, FenceLedgerListing, FenceRebuildPools, FenceRebuilder};
use crate::fences::rebuild::peer::{FenceRecoveryAnswer, FenceRecoveryRequest};
use crate::log_registers::LogRegisters;
use crate::membership::{MemberStatus, Membership};

use super::*;

impl ControlPlane {
    pub async fn rebuild_fence_registers(&self, namespace: FenceNamespace, rebuild: Uuid) -> Result<LineageStamp> {
        let store = self.registers().shared().objects();
        let cell = self.desk.cell();
        let lineages = FenceLineages::new(store.clone(), cell.clone());
        let directory = FenceEnrollments::new(store.clone(), cell.clone());
        let heads = ScopedHeadRegisters::new(Arc::new(LogRegisters::new(store.clone(), Arc::clone(self.dialer.monotonic()))));
        let pools = PoolRecovery { plane: self, heads };
        FenceRebuilder { lineages: &lineages, directory: &directory, pools: &pools }
            .rebuild_declared_loss(namespace, rebuild).await
    }
}

struct PoolRecovery<'a> {
    plane: &'a ControlPlane,
    heads: ScopedHeadRegisters,
}

struct ObservedHome {
    pool: Pool,
    database: DatabaseId,
    observed: HeadObservation,
}

impl PoolRecovery<'_> {
    fn address(&self, pool: &Pool, database: DatabaseId) -> Result<DbRef> {
        let cell = CellId::new(self.plane.desk.cell().as_str()).ok_or_else(invalid_record)?;
        Ok(DbRef { cell, pool: crate::pool_id(pool)?, db: DbId(database.uuid().as_u128()) })
    }

    async fn observed_homes(&self) -> Result<Vec<ObservedHome>> {
        let store = self.plane.registers().shared().objects();
        let mut homes = Vec::new();
        for key in store.list("head/", None, usize::MAX).await? {
            let (pool, database) = head_identity(&key).ok_or_else(invalid_record)?;
            let address = self.address(&pool, database)?;
            if logkeeper::head_key(&address) != key { return Err(invalid_record()); }
            match self.heads.read(&address, None).await {
                Ok(observed) => homes.push(ObservedHome { pool, database, observed }),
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

    async fn ask_at(
        &self, pool: &Pool, target: &str, writer: Option<[u8; 32]>, request: &peer::Request,
    ) -> Result<FenceRecoveryAnswer> {
        let (answer, node) = self.plane.dialer.request(target, request).await?;
        if node.scope.pool() != pool.as_str() || node.role != rtdb_identity::PoolRole::Member
            || writer.is_some_and(|writer| writer != node.key)
        {
            return Err(Anomaly::from_code(crate::errors::PEER_IDENTITY, "The fence recovery peer has another pool or writer identity"));
        }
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
        for candidate in self.plane.edge.pool_candidates(pool.as_str(), &key).into_iter().take(CANDIDATES) {
            match self.ask_at(pool, &candidate, None, &request).await {
                Ok(answer) => return Ok(answer),
                Err(error) => unavailable = error,
            }
        }
        Err(unavailable)
    }

    async fn ask_writer(&self, home: &FenceHome, request: FenceRecoveryRequest) -> Result<Option<FenceRecoveryAnswer>> {
        let address = self.address(&home.pool, home.database)?;
        let head = match self.heads.read(&address, None).await {
            Ok(head) => head,
            Err(Refusal::NotFound | Refusal::RetiredUnborn { .. }) => return Ok(None),
            Err(error) => return Err(rtdb_log::log_error(error)),
        };
        if head.writer_epoch != home.writer_epoch { return Ok(None); }
        let Head::Hot { genesis, .. } = &head.head.value else { return Ok(None) };
        match self.writer_member(&home.pool, genesis.writer).await? {
            MemberStatus::Live(member) => self.ask_at(
                &home.pool, member.addr(), Some(genesis.writer), &peer::Request::FenceRecovery(request),
            ).await.map(Some),
            MemberStatus::Absent | MemberStatus::Unknown => Err(registers_unavailable()),
        }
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
            let annex = HeadAnnex::decode(&home.observed.head.annex).ok_or_else(invalid_record)?;
            if annex.lineage_stamps.contains(&namespace.0) {
                marked.insert((home.pool.clone(), home.database), home);
            }
        }
        let mut listings = Vec::new();
        for home in marked.values() {
            if let Head::End { root: None, cause: EndCause::Moved { to, .. }, .. } = &home.observed.head.value {
                let moved = (Pool::new(to.0.as_str()), DatabaseId::from_uuid(Uuid::from_u128(to.1.0)));
                if marked.contains_key(&moved) { continue; }
                return Err(registers_unavailable());
            }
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

fn head_identity(key: &str) -> Option<(Pool, DatabaseId)> {
    let (pool, key) = key.strip_prefix("head/")?.split_once('/')?;
    let (_, db) = key.split_once('/')?;
    Some((crate::peer::data_pool(pool).ok()?, DatabaseId::from_uuid(Uuid::parse_str(db).ok()?)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fence_recovery_recognizes_the_pool_and_database_in_a_physical_head_key() {
        let address = DbRef {
            cell: logkeeper_contract::CellId::new("cell-a").unwrap(),
            pool: logkeeper_contract::PoolId::new("pool-a").unwrap(),
            db: DbId(7),
        };
        let key = logkeeper::head_key(&address);
        assert_eq!(head_identity(&key), Some((Pool::new("pool-a"), DatabaseId::from_log_number(7))));
        assert!(head_identity("head/pool-a").is_none());
        assert!(head_identity("head/pool-a/12/not-a-database").is_none());
    }
}
