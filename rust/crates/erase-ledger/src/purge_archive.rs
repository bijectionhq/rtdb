//! Create-only archive of the settled R53 receipt, indexed on the issuer's erase ledger.

use rtdb_log::terminal_register::{cas, component, read};
use rtdb_store::register::RegisterStore;
use rtdb_typed::purge::PurgeEvidence;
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
            || self.evidence.databases.first() != Some(&database)
            || self.evidence.family_mask_digest.is_none()
            || self.evidence.retired.is_some()
            || self.evidence.durable_settlement.as_ref().is_none_or(|settlement| {
                !settlement.members.contains_key(&database) || !settlement.key_shredded_positions.contains(&position)
            })
            || self.observed < self.erased.system_time
            || self.evidence.record_at().is_none_or(|at| at > self.observed)
        {
            return Err(Anomaly::from_code(PURGE_ARCHIVE, "The receipt does not settle the archived erase"));
        }
        Ok(())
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
}

impl<'a> PurgeArchive<'a> {
    pub fn new(registers: &'a RegisterStore, domain: &'a str) -> Self {
        Self { registers, domain }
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
        receipt.check(issuer, position)?;
        Ok(Some(receipt))
    }

    pub async fn prepare(&self, issuer: Uuid, position: u64, receipt: ArchivedPurge) -> Result<()> {
        receipt.check(issuer, position)?;
        let key = self.key(issuer, position)?;
        // Losing create is safe: publish opens and checks the winner at this same key.
        let _ = cas(self.registers, &key, None, &Receipt::Prepared(receipt)).await?;
        Ok(())
    }

    pub async fn publish(&self, issuer: Uuid, position: u64) -> Result<ArchivedPurge> {
        let key = self.key(issuer, position)?;
        let missing = || Anomaly::from_code(PURGE_ARCHIVE, "A prepared purge receipt disappeared");
        let record = read::<Receipt>(self.registers, &key).await?.ok_or_else(missing)?;
        match record.value {
            Receipt::Published(receipt) => {
                receipt.check(issuer, position)?;
                Ok(receipt)
            }
            Receipt::Prepared(receipt) => {
                receipt.check(issuer, position)?;
                if cas(self.registers, &key, Some(&record.tag), &Receipt::Published(receipt.clone())).await?.applied().is_some() {
                    return Ok(receipt);
                }
                self.read(issuer, position).await?.ok_or_else(missing)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_log::terminal_register::Registers;
    use rtdb_typed::purge::{DurableSettlement, MemberDischarge, StoreSurface, SurfaceLine, SurfaceState};
    use rtdb_value::coord::Cut;

    fn receipt(issuer: Uuid, position: u64) -> ArchivedPurge {
        let database = DatabaseId::from_uuid(issuer);
        ArchivedPurge {
            erased: TimedCut { basis: Cut::new(database.0, position), system_time: Timestamp(10) },
            observed: Timestamp(90), target: Timestamp(100), erase_by: Timestamp(200),
            evidence: PurgeEvidence {
                surfaces: StoreSurface::BASE.into_iter().map(|surface| SurfaceLine {
                    surface, state: SurfaceState::Punctured, deleted: 0, punctured: 1,
                    digest: [3; 32], settled: Some(Timestamp(80)),
                }).collect(),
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
        original.evidence.durable_settlement.as_mut().unwrap().members.insert(child, MemberDischarge::DisposedEnd(12));
        let archive = PurgeArchive::new(registers.objects(), "domain");
        assert_eq!(archive.read(issuer, 8).await.unwrap(), None);
        assert!(archive.prepare(issuer, 9, original.clone()).await.is_err());
        archive.prepare(issuer, 8, original.clone()).await.unwrap();
        assert_eq!(archive.read(issuer, 8).await.unwrap(), None);

        let later = ArchivedPurge { observed: Timestamp(91), ..original.clone() };
        let reopened = PurgeArchive::new(registers.objects(), "domain");
        reopened.prepare(issuer, 8, later).await.unwrap();
        assert_eq!(reopened.publish(issuer, 8).await.unwrap(), original);
        assert_eq!(archive.publish(issuer, 8).await.unwrap(), original);
        assert_eq!(reopened.read(issuer, 8).await.unwrap(), Some(original));
    }

    #[test]
    fn archive_needs_a_unique_dated_census_even_after_reopen() {
        let original = receipt(Uuid::from_u128(1), 8);
        assert!(original.is_settled());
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
        let archive = PurgeArchive::new(registers.objects(), "domain");
        assert!(archive.prepare(issuer, 8, pending).await.is_err());
        assert_eq!(archive.read(issuer, 8).await.unwrap(), None);
    }
}
