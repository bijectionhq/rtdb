//! Create-only archive of the settled R53 receipt, indexed on the issuer's erase ledger.

use crate::erase_ledger::Entry;
use rtdb_log::terminal_register::{cas, component, read};
use rtdb_store::register::RegisterStore;
use rtdb_typed::purge::{PurgeEvidence, StoreSurface, destroyed_log_line};
use rtdb_value::{
    coord::{DatabaseId, TimedCut},
    error::{Anomaly, Code, FaultKind, Kind, Result},
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const PURGE_ARCHIVE: Code = Code::new("rtdb.erasure/purge-archive", Kind::Fault(FaultKind::CorruptObject));

/// The immutable facts authenticated by a pool signer when the archived receipt is served.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchivedPurge {
    /// Retained after the selector is removed, including the local-only case.
    pub recovery_bucket: Option<String>,
    pub erase_ordinals: std::collections::BTreeSet<u32>,
    pub erased: TimedCut,
    pub observed: Timestamp,
    pub target: Timestamp,
    pub erase_by: Timestamp,
    pub evidence: PurgeEvidence,
}

impl ArchivedPurge {
    fn check(&self, issuer: Uuid, position: u64) -> Result<()> {
        let database = DatabaseId::from_uuid(issuer);
        if self.erased.basis.database_id() != database.0 || self.erased.basis.position() != position
            || self.recovery_bucket.is_some() != self.evidence.surfaces.iter().any(|line| line.surface == StoreSurface::Replica)
            || self.evidence.databases.first() != Some(&database)
            || !self.evidence.surfaces.iter().any(|line| line.surface == StoreSurface::Log
                && line.settled.is_some_and(|at| *line == destroyed_log_line(
                    self.erased, self.evidence.audit, self.evidence.key_posture, &self.evidence.databases, at,
                )))
            || self.evidence.family_mask_digest.is_none()
            || self.evidence.retired.is_some()
            || self.evidence.durable_settlement.as_ref().is_none_or(|settlement| {
                !settlement.settles(database, position)
            })
            || self.observed < self.erased.system_time
            || self.evidence.record_at().is_none_or(|at| at > self.observed)
        {
            return Err(Anomaly::from_code(PURGE_ARCHIVE, "The receipt does not settle the archived erase"));
        }
        Ok(())
    }

    /// Compare the installed winner with the immutable ledger before discarding the selector.
    pub(crate) fn covers(&self, entry: &Entry) -> bool {
        let has = |surface| self.evidence.surfaces.iter().any(|line| line.surface == surface);
        self.erase_ordinals == entry.erase_ordinals && self.erased.system_time == entry.t_e
            && self.erase_by == entry.erase_by && self.evidence.kept_totals == entry.kept_totals
            && self.recovery_bucket == entry.recovery_bucket
            && has(StoreSurface::IndexRouters) == entry.tables.iter().any(|(table, _)| *table == rtdb_index::generation::router_models_table())
            && self.evidence.durable_settlement.as_ref().is_some_and(|settlement| {
                entry.discharged_by(self.erased.basis.database_id(), settlement)
            })
    }

    /// Only a whole, durably settled family receipt can be archived.
    pub fn is_settled(&self) -> bool {
        self.check(Uuid::from_bytes(self.erased.basis.database_id()), self.erased.basis.position()).is_ok()
    }
}

/// A proposal reserves the first complete observation but does not close admission.
/// Only the publisher after a durable arm, or the invitation itself, makes it visible.
#[derive(Serialize, Deserialize)]
enum Receipt {
    Prepared(ArchivedPurge),
    Published(ArchivedPurge),
}

/// Passive access to receipts. The first complete receipt wins, including its original observation time and counts.
pub struct PurgeArchive<'a> {
    registers: &'a RegisterStore,
    domain: &'a str,
    recovery_bucket: Option<String>,
}

impl<'a> PurgeArchive<'a> {
    pub(crate) fn new(registers: &'a RegisterStore, domain: &'a str, recovery_bucket: Option<String>) -> Self {
        Self { registers, domain, recovery_bucket }
    }

    fn check(&self, receipt: &ArchivedPurge, issuer: Uuid, position: u64) -> Result<()> {
        receipt.check(issuer, position)?;
        if self.recovery_bucket != receipt.recovery_bucket {
            return Err(Anomaly::from_code(PURGE_ARCHIVE, "The archive and opener name different recovery media"));
        }
        Ok(())
    }

    fn check_live(&self, receipt: &ArchivedPurge, issuer: Uuid, position: u64, entry: &Entry) -> Result<()> {
        self.check(receipt, issuer, position)?;
        if !receipt.covers(entry) {
            return Err(Anomaly::from_code(PURGE_ARCHIVE, "The purge does not cover the committed erase inventory"));
        }
        Ok(())
    }

    fn key(&self, issuer: Uuid, position: u64) -> Result<String> {
        component("domain", self.domain)?;
        Ok(format!("erase-receipt/{}/{}/{position:016x}", self.domain, issuer.simple()))
    }

    pub async fn read(&self, issuer: Uuid, position: u64) -> Result<Option<ArchivedPurge>> {
        let Some(record) = read::<Receipt>(self.registers, &self.key(issuer, position)?).await? else {
            return Ok(None);
        };
        let Receipt::Published(receipt) = record.value else { return Ok(None) };
        self.check(&receipt, issuer, position)?;
        Ok(Some(receipt))
    }

    pub async fn prepare(&self, issuer: Uuid, position: u64, entry: &Entry, receipt: ArchivedPurge) -> Result<()> {
        self.check_live(&receipt, issuer, position, entry)?;
        let key = self.key(issuer, position)?;
        // Losing create is safe: publish opens and checks the winner at this same key.
        let _ = cas(self.registers, &key, None, &Receipt::Prepared(receipt)).await?;
        Ok(())
    }

    pub async fn publish(&self, issuer: Uuid, position: u64, entry: &Entry) -> Result<ArchivedPurge> {
        let key = self.key(issuer, position)?;
        let missing = || Anomaly::from_code(PURGE_ARCHIVE, "A prepared purge receipt disappeared");
        let record = read::<Receipt>(self.registers, &key).await?.ok_or_else(missing)?;
        match record.value {
            Receipt::Published(receipt) => {
                self.check_live(&receipt, issuer, position, entry)?;
                Ok(receipt)
            }
            Receipt::Prepared(receipt) => {
                self.check_live(&receipt, issuer, position, entry)?;
                if cas(self.registers, &key, Some(&record.tag), &Receipt::Published(receipt.clone())).await?.applied().is_some() {
                    return Ok(receipt);
                }
                let winner = self.read(issuer, position).await?.ok_or_else(missing)?;
                self.check_live(&winner, issuer, position, entry)?;
                Ok(winner)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_log::terminal_register::Registers;
    use rtdb_typed::purge::{DurableSettlement, MemberDischarge, SurfaceLine, SurfaceState};
    use rtdb_value::coord::Cut;

    fn entry(issuer: Uuid) -> Entry {
        Entry {
            erase_ordinals: [2, 7].into(), tables: vec![], t_e: Timestamp(10), erase_by: Timestamp(200),
            scope: vec![issuer.into_bytes()], recovery_bucket: None, inflight_micros: 3_600_000_000,
            units: vec![], resolves: vec![], purged_generations: Default::default(), kept_totals: Default::default(),
            custody_edep: None,
        }
    }

    fn receipt(issuer: Uuid, position: u64) -> ArchivedPurge {
        let database = DatabaseId::from_uuid(issuer);
        let erased = TimedCut { basis: Cut::new(database.0, position), system_time: Timestamp(10) };
        ArchivedPurge {
            recovery_bucket: None, erase_ordinals: [2, 7].into(), erased,
            observed: Timestamp(90), target: Timestamp(100), erase_by: Timestamp(200),
            evidence: PurgeEvidence {
                surfaces: StoreSurface::BASE.into_iter().map(|surface| if surface == StoreSurface::Log {
                    destroyed_log_line(erased, [5; 32], [4; 32], &[database], Timestamp(80))
                } else { SurfaceLine {
                    surface, state: match surface {
                        StoreSurface::Objects | StoreSurface::Backups | StoreSurface::Replica => SurfaceState::Punctured,
                        _ => SurfaceState::Deleted,
                    }, deleted: 0, punctured: u64::from(surface == StoreSurface::Objects || surface == StoreSurface::Replica),
                    digest: [3; 32], settled: Some(Timestamp(80)),
                } }).collect(),
                key_posture: [4; 32], databases: vec![database], held: 0, audit: [5; 32],
                kept_totals: Default::default(), family_mask_digest: Some([6; 32]), log_holds: Vec::new(), retired: None,
                durable_settlement: Some(DurableSettlement {
                    members: [(database, MemberDischarge::CoveredThrough(position))].into(),
                    key_shredded_positions: [position].into(),
                }),
            },
        }
    }

    #[tokio::test]
    async fn archive_is_create_only_and_bound_to_the_exact_erase() {
        let registers = Registers::in_memory();
        let issuer = Uuid::from_u128(1);
        let child = DatabaseId::from_uuid(Uuid::from_u128(2));
        let mut original = receipt(issuer, 8);
        original.evidence.databases.push(child);
        original.evidence.durable_settlement.as_mut().unwrap().members.insert(child, MemberDischarge::Disposed { at: 8, end: 12 });
        assert!(!original.is_settled());
        let line = original.evidence.surfaces.iter_mut().find(|line| line.surface == StoreSurface::Log).unwrap();
        *line = destroyed_log_line(original.erased, [5; 32], [4; 32], &original.evidence.databases, Timestamp(80));
        let mut lost = original.clone();
        lost.evidence.durable_settlement.as_mut().unwrap().members.remove(&child);
        assert!(lost.is_settled() && lost.covers(&entry(issuer)));
        let mut scoped = entry(issuer);
        scoped.scope.push(child.0);
        assert!(!lost.covers(&scoped));
        assert!(original.covers(&scoped));
        let mut watermark = original.clone();
        watermark.evidence.durable_settlement.as_mut().unwrap().members.insert(child, MemberDischarge::CoveredThrough(12));
        assert!(watermark.covers(&scoped));
        scoped.units.push([1; 32]);
        assert!(!watermark.covers(&scoped));
        assert!(original.covers(&scoped));
        let mut substituted = original.clone();
        substituted.evidence.databases[1] = DatabaseId([9; 16]);
        substituted.evidence.durable_settlement.as_mut().unwrap().members.remove(&child);
        assert!(!substituted.is_settled());
        let mut repeated = original.clone();
        repeated.evidence.databases[1] = repeated.evidence.databases[0];
        assert!(!repeated.is_settled());
        let archive = PurgeArchive::new(registers.objects(), "domain", None);
        assert_eq!(archive.read(issuer, 8).await.unwrap(), None);
        assert!(archive.prepare(issuer, 9, &entry(issuer), original.clone()).await.is_err());
        archive.prepare(issuer, 8, &entry(issuer), original.clone()).await.unwrap();
        assert_eq!(archive.read(issuer, 8).await.unwrap(), None);

        let later = ArchivedPurge { observed: Timestamp(91), ..original.clone() };
        let reopened = PurgeArchive::new(registers.objects(), "domain", None);
        reopened.prepare(issuer, 8, &entry(issuer), later).await.unwrap();
        assert_eq!(reopened.publish(issuer, 8, &entry(issuer)).await.unwrap(), original);
        assert_eq!(archive.publish(issuer, 8, &entry(issuer)).await.unwrap(), original);
        assert_eq!(reopened.read(issuer, 8).await.unwrap(), Some(original));
    }

    #[tokio::test]
    async fn recovery_history_cannot_publish_or_reopen_a_proposal_missing_replica() {
        let registers = Registers::in_memory();
        let issuer = Uuid::from_u128(1);
        let local = PurgeArchive::new(registers.objects(), "domain", None);
        let recovery = PurgeArchive::new(registers.objects(), "domain", Some("east".into()));
        let proposed = receipt(issuer, 8);
        assert!(recovery.prepare(issuer, 8, &entry(issuer), proposed.clone()).await.is_err());
        local.prepare(issuer, 8, &entry(issuer), proposed).await.unwrap();
        assert!(recovery.publish(issuer, 8, &entry(issuer)).await.is_err());
        let required = Entry { recovery_bucket: Some("east".into()), ..entry(issuer) };
        assert!(local.publish(issuer, 8, &required).await.is_err());
        assert_eq!(local.read(issuer, 8).await.unwrap(), None);
        local.publish(issuer, 8, &entry(issuer)).await.unwrap();
        assert!(recovery.read(issuer, 8).await.is_err());

        let mut complete = receipt(issuer, 9);
        let replica = SurfaceLine { surface: StoreSurface::Replica, ..complete.evidence.surfaces[2].clone() };
        complete.evidence.surfaces.push(replica);
        assert!(recovery.prepare(issuer, 9, &required, complete.clone()).await.is_err());
        complete.recovery_bucket = required.recovery_bucket.clone();
        recovery.prepare(issuer, 9, &required, complete.clone()).await.unwrap();
        let other = PurgeArchive::new(registers.objects(), "domain", Some("west".into()));
        assert!(other.publish(issuer, 9, &required).await.is_err());
        assert!(local.publish(issuer, 9, &required).await.is_err());
        assert_eq!(recovery.publish(issuer, 9, &required).await.unwrap(), complete);
        assert!(other.read(issuer, 9).await.is_err());
        assert!(local.read(issuer, 9).await.is_err());
    }

    #[test]
    fn archive_needs_a_unique_dated_census_even_after_reopen() {
        let original = receipt(Uuid::from_u128(1), 8);
        assert!(original.is_settled());
        let mut invalid = original.clone();
        let backup = invalid.evidence.surfaces.iter_mut().find(|line| line.surface == StoreSurface::Backups).unwrap();
        backup.settled = Some(Timestamp(79));
        assert!(!invalid.is_settled());
        let mut invalid = original.clone();
        invalid.evidence.surfaces[0].state = SurfaceState::Punctured;
        assert!(!invalid.is_settled());
        for index in 0..original.evidence.surfaces.len() {
            let mut missing = original.clone();
            missing.evidence.surfaces.remove(index);
            assert!(!missing.is_settled());
            let mut duplicate = original.clone();
            duplicate.evidence.surfaces.push(original.evidence.surfaces[index].clone());
            assert!(!duplicate.is_settled());
            for settled in [None, Some(Timestamp(91))] {
                let mut undated = original.clone();
                undated.evidence.surfaces[index].settled = settled;
                assert!(!undated.is_settled());
            }
        }
    }

    #[tokio::test]
    async fn archive_refuses_a_receipt_with_unsettled_surfaces() {
        let registers = Registers::in_memory();
        let issuer = Uuid::from_u128(1);
        let mut pending = receipt(issuer, 8);
        pending.evidence.surfaces[0].state = SurfaceState::Pending;
        let archive = PurgeArchive::new(registers.objects(), "domain", None);
        assert!(archive.prepare(issuer, 8, &entry(issuer), pending).await.is_err());
        assert_eq!(archive.read(issuer, 8).await.unwrap(), None);
    }
}
