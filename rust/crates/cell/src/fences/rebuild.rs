//! Rebuild of a declared-lost installation's fence registers (R84 Appendix F).

use std::collections::BTreeMap;

use logkeeper_contract::Lsn;
use rtdb_store::register::{CasOutcome, Pool, Tagged};
use rtdb_typed::fence::{FenceAuthority, FenceIssuer, FenceNamespace, FenceRegister, LineageStamp};
use rtdb_value::{coord::DatabaseId, error::{Anomaly, Result}};
use uuid::Uuid;
use serde::{Deserialize, Serialize};

use super::{FenceEnrollment, FenceEnrollments, FenceLineages, HeldFenceLineage, hex_bytes, invalid_record, register_error, registers_unavailable};

pub mod peer;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum RebuildStatus {
    Draining { rebuild: Uuid },
    Published { rebuild: Uuid, lineage: HeldFenceLineage },
}

impl FenceLineages {
    pub(super) async fn require_available(&self, namespace: FenceNamespace) -> Result<Option<rtdb_blob::Tag>> {
        let key = self.rebuilds.key(self.cell.as_str(), &[&hex_bytes(&namespace.0)])?;
        match self.rebuilds.read(&key).await.map_err(register_error)? {
            Some(Tagged { value: RebuildStatus::Draining { .. }, .. }) => Err(registers_unavailable()),
            Some(Tagged { tag, .. }) => Ok(Some(tag)),
            None => Ok(None),
        }
    }

    async fn start_rebuild(&self, namespace: FenceNamespace, rebuild: Uuid) -> Result<Tagged<RebuildStatus>> {
        self.require_installed_or_unseen(namespace).await?;
        let key = self.rebuilds.key(self.cell.as_str(), &[&hex_bytes(&namespace.0)])?;
        loop {
            let held = self.rebuilds.read(&key).await.map_err(register_error)?;
            match held.as_ref().map(|held| &held.value) {
                Some(RebuildStatus::Draining { rebuild: active }) if *active != rebuild => {
                    return Err(registers_unavailable());
                }
                Some(RebuildStatus::Draining { .. }) => return Ok(held.expect("held draining")),
                Some(RebuildStatus::Published { rebuild: prior, .. }) if *prior == rebuild =>
                    return Ok(held.expect("held publication")),
                _ => {}
            }
            let value = RebuildStatus::Draining { rebuild };
            if let CasOutcome::Applied(tag) = self.rebuilds.cas(
                &key, held.as_ref().map(|held| &held.tag), &value,
            ).await.map_err(register_error)? {
                return Ok(Tagged { tag, value });
            }
        }
    }

    async fn complete_rebuild(
        &self, namespace: FenceNamespace, rebuild: Uuid, drained: Tagged<RebuildStatus>, stamp: &LineageStamp,
    ) -> Result<()> {
        let key = self.rebuilds.key(self.cell.as_str(), &[&hex_bytes(&namespace.0)])?;
        let value = RebuildStatus::Published { rebuild, lineage: HeldFenceLineage::from(stamp) };
        if let CasOutcome::Applied(_) = self.rebuilds.cas(&key, Some(&drained.tag), &value).await.map_err(register_error)? {
            return Ok(());
        }
        if self.rebuilds.read(&key).await.map_err(register_error)?.is_some_and(|held| {
            match held.value {
                RebuildStatus::Published { rebuild: prior, lineage } if prior == rebuild => {
                    lineage.stamp().is_ok_and(|known| &known == stamp)
                }
                _ => false,
            }
        }) {
            return Ok(());
        }
        Err(registers_unavailable())
    }

    async fn require_rebuild(&self, namespace: FenceNamespace, drain_tag: &rtdb_blob::Tag) -> Result<()> {
        let key = self.rebuilds.key(self.cell.as_str(), &[&hex_bytes(&namespace.0)])?;
        if self.rebuilds.read(&key).await.map_err(register_error)?.is_some_and(|held| &held.tag == drain_tag) {
            return Ok(());
        }
        Err(registers_unavailable())
    }
}

#[derive(Clone, Debug)]
pub struct FenceHome {
    pub pool: Pool,
    pub database: DatabaseId,
    pub writer_epoch: u64,
    pub presence: FenceHomePresence,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FenceHomePresence {
    Live,
    Absent,
    Unknown,
}

pub struct FenceLedgerListing {
    pub database: DatabaseId,
    pub through: Lsn,
    pub fences: FenceRegister,
}

/// The cell's pool-facing recovery port. Holds the loss admission while the namespace is being rebuilt.
#[async_trait::async_trait]
pub trait FenceRebuildPools: Send + Sync {
    /// Enumerates checked hot home heads with presence from each pool's current PoolView.
    async fn homes(&self) -> Result<Vec<FenceHome>>;

    /// Relays an idempotent drain through the database's pool to the writer that owns the named epoch.
    async fn drain(&self, home: &FenceHome, namespace: FenceNamespace, rebuild: Uuid) -> Result<Lsn>;

    /// Conditionally fences the still-observed head of a writer positively reported Absent by the pool.
    async fn fence_absent(&self, home: &FenceHome) -> Result<Lsn>;

    /// Opens only heads whose annex marks this namespace, including the roots of parked ledgers.
    async fn marked_ledgers(
        &self, namespace: FenceNamespace, drained: &BTreeMap<DatabaseId, Lsn>,
    ) -> Result<Vec<FenceLedgerListing>>;

    /// Projects enrollment from all readable heads. An inaccessible data log is omitted.
    async fn readable_enrollments(&self, namespace: FenceNamespace) -> Result<Vec<FenceEnrollment>>;

    async fn resume(&self, home: &FenceHome, namespace: FenceNamespace, rebuild: Uuid) -> Result<()>;
}

/// Owns the recovery sequence under the operator's namespace loss admission.
pub struct FenceRebuilder<'a> {
    pub lineages: &'a FenceLineages,
    pub directory: &'a FenceEnrollments,
    pub pools: &'a dyn FenceRebuildPools,
}

impl FenceRebuilder<'_> {
    pub async fn rebuild_declared_loss(&self, namespace: FenceNamespace, rebuild: Uuid) -> Result<LineageStamp> {
        let held = self.lineages.start_rebuild(namespace, rebuild).await?;
        let homes = self.pools.homes().await?;
        if let RebuildStatus::Published { lineage, .. } = held.value {
            self.resume_live(&homes, namespace, rebuild).await?;
            return lineage.stamp();
        }
        let mut drained = BTreeMap::<_, Lsn>::new();
        for home in &homes {
            let through = match home.presence {
                FenceHomePresence::Live => self.pools.drain(home, namespace, rebuild).await?,
                FenceHomePresence::Absent => self.pools.fence_absent(home).await?,
                FenceHomePresence::Unknown => return Err(registers_unavailable()),
            };
            drained.entry(home.database).and_modify(|previous| *previous = (*previous).max(through)).or_insert(through);
        }
        let scanned = self.pools.marked_ledgers(namespace, &drained).await?;
        let stamp = recover_lineage(namespace, &drained, &scanned)?;
        let preceding = self.directory.preceding_directory_entries(namespace, rebuild).await?;
        self.lineages.require_rebuild(namespace, &held.tag).await?;
        self.directory.clear_preceding_directory(preceding).await?;
        for enrollment in self.pools.readable_enrollments(namespace).await? {
            self.directory.create(namespace, enrollment, Some(rebuild)).await?;
        }
        self.lineages.publish_rebuilt(namespace, &stamp).await?;
        self.lineages.complete_rebuild(namespace, rebuild, held, &stamp).await?;
        self.resume_live(&homes, namespace, rebuild).await?;
        Ok(stamp)
    }

    async fn resume_live(&self, homes: &[FenceHome], namespace: FenceNamespace, rebuild: Uuid) -> Result<()> {
        for home in homes {
            match home.presence {
                FenceHomePresence::Live => self.pools.resume(home, namespace, rebuild).await?,
                FenceHomePresence::Absent => {}
                FenceHomePresence::Unknown => return Err(registers_unavailable()),
            }
        }
        Ok(())
    }
}

fn recover_lineage(
    namespace: FenceNamespace, drained: &BTreeMap<DatabaseId, Lsn>, ledgers: &[FenceLedgerListing],
) -> Result<LineageStamp> {
    let mut authority: Option<FenceAuthority> = None;
    for ledger in ledgers {
        if drained.get(&ledger.database).is_some_and(|through| ledger.through < *through) {
            return Err(registers_unavailable());
        }
        if let Some(observed) = ledger.fences.authority(namespace) {
            authority = Some(match authority {
                None => observed.clone(),
                Some(before) => before.join(observed).map_err(|_| invalid_record())?,
            });
        }
    }
    let authority = authority.ok_or_else(registers_unavailable)?;
    let stamped = authority.highest_stamp().filter(|stamp| stamp.issuer() == authority.floor())
        .ok_or_else(registers_unavailable)?;
    let issuer = stamped.issuer();
    let store_epoch = issuer.store_epoch.checked_add(1).ok_or_else(invalid_record)?;
    LineageStamp::new(
        FenceIssuer { store_epoch, ..issuer },
        stamped.sealed_ids().clone(),
        stamped.sealed_below(),
    ).ok_or_else(invalid_record)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{collections::BTreeSet, num::NonZeroU64};
    use rtdb_typed::fence::{FenceLineage, FenceWrite};

    #[test]
    fn fence_rebuild_reads_through_the_drain_and_uses_the_highest_complete_stamp() {
        let ns = FenceNamespace([5; 32]);
        let db = DatabaseId([6; 16]);
        let lineage = FenceLineage::first(db);
        let old = FenceIssuer { store_epoch: 7, generation: NonZeroU64::MIN, lineage };
        let latest = FenceIssuer { generation: NonZeroU64::new(4).unwrap(), ..old };
        let stamp = |issuer| LineageStamp::new(issuer, BTreeSet::new(), lineage).unwrap();
        let write = |issuer| FenceWrite::Stamp { stamp: stamp(issuer), ledger: true };
        let mut floors = FenceRegister::default();
        floors.record_issuer(ns, &write(old)).unwrap();
        floors.record_issuer(ns, &write(latest)).unwrap();
        let drained = BTreeMap::from([(db, Lsn(12))]);
        let mut listings = [FenceLedgerListing { database: db, through: Lsn(11), fences: floors }];
        assert!(recover_lineage(ns, &drained, &listings).is_err());
        listings[0].through = Lsn(12);
        let recovered = recover_lineage(ns, &drained, &listings).unwrap();
        assert_eq!(recovered.issuer(), FenceIssuer { store_epoch: 8, ..latest });

        let unstamped = FenceIssuer { generation: NonZeroU64::new(5).unwrap(), ..latest };
        listings[0].fences.record_issuer(ns, &FenceWrite::Confirm { lineage, issued_under: unstamped }).unwrap();
        assert!(recover_lineage(ns, &drained, &listings).is_err());
    }
}
