//! Family-witness admission of exact append groups at the joint erasure cut.

use std::collections::BTreeSet;

use async_trait::async_trait;
use rtdb_value::{
    coord::{DatabaseId, LogId, Lsn, Version, WriterEpoch},
    error::{Anomaly, Result},
    timestamp::Timestamp,
    unit_digest::UnitDigest,
};
use sha2::{Digest, Sha256};

use super::{AdvanceOutcome, FamilyAddress, FamilyHead, FamilyHeader, HeadIdentity};
use crate::errors::{KEY_HOME, KEY_HOME_FAULT};

/// Released at the joint format cut after the qualifications in VERIFY-DEBT.
pub struct EraseActivation(());

impl EraseActivation {
    pub fn require() -> Result<Self> {
        Err(Anomaly::from_code(KEY_HOME, "Family erasure has not passed the activation gate"))
    }
}

/// Identity of one encoded group in the target tenure's registered custody.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AppendGroup {
    pub database: DatabaseId,
    pub log: LogId,
    pub tenure: WriterEpoch,
    pub first: Lsn,
    pub end_exclusive: Lsn,
    /// The minimum fixed request and unit expiry from ordered admission.
    pub admit_before: Timestamp,
    pub effect: [u8; 32],
    pub units: BTreeSet<UnitDigest>,
}

/// An exact source decision and the carried issuance proof for one unit.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct SourceIssuance {
    pub database: DatabaseId,
    pub log: LogId,
    pub position: Version,
    pub effect: [u8; 32],
    pub proof: [u8; 32],
    pub unit: UnitDigest,
}

#[derive(Debug)]
pub enum SealRefusal {
    InvalidGroup,
    Expired,
    AuthorityUnavailable(Anomaly),
    Closed,
    SourceUnproven,
    HeadMoved { winner: HeadIdentity },
}

#[derive(Clone, Copy)]
pub enum TargetClosure {
    Open,
    Closed,
}

pub struct TargetEvidence {
    pub retired_through: Option<Timestamp>,
    pub witnessed_lower: Option<Timestamp>,
    pub closure: TargetClosure,
}

/// Opens the complete scoped closure and reachability material committed by
/// the supplied header. Both calls judge the exact group, after its local
/// ordered checks and caller authorization.
#[async_trait]
pub trait SealMaterial: Send + Sync {
    /// Open the exact target scope and retirement floor from this committed
    /// head, and the fresh keeper witness for its registered target tenure.
    /// Check that the existing custody covers this group.
    async fn open_target(&self, head: &FamilyHeader, group: &AppendGroup)
        -> std::result::Result<TargetEvidence, SealRefusal>;

    /// Check every named source's scope and its unreplaced issuance at this
    /// head, including its qualified History basis and surviving custody.
    /// Return the immutable successor root containing the exact registrations,
    /// accumulated reachability additions and invalidated purge proof leaves.
    /// Preparing this root has no authority to make the registrations visible.
    async fn prepare_sources(
        &self, head: &FamilyHeader, group: &AppendGroup, sources: &BTreeSet<SourceIssuance>,
    ) -> std::result::Result<[u8; 32], SealRefusal>;
}

#[derive(Debug)]
pub enum SealPreparation {
    Sealed(EraseSeal),
    RegisterSources(PreparedSourceSeal),
}

/// The caller retains the exact preparation in the group's custody across
/// uncertain replies and resolves it before sending or preparing another attempt.
#[derive(Debug)]
pub struct PreparedSourceSeal {
    header: FamilyHeader,
    group: AppendGroup,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SealPoint {
    Target { observed: HeadIdentity },
    SourcesRegistered { predecessor: HeadIdentity, committed: HeadIdentity },
}

#[derive(Debug)]
pub struct EraseSeal {
    family: FamilyAddress,
    group: AppendGroup,
    point: SealPoint,
}

impl PreparedSourceSeal {
    pub fn header(&self) -> &FamilyHeader { &self.header }
}

impl EraseSeal {
    pub fn family(&self) -> &FamilyAddress { &self.family }
    pub fn group(&self) -> &AppendGroup { &self.group }
    pub fn point(&self) -> SealPoint { self.point }
}

impl FamilyHead {
    pub async fn prepare_erase_seal(
        &self, _active: &EraseActivation, material: &dyn SealMaterial, group: AppendGroup,
        sources: BTreeSet<SourceIssuance>,
    ) -> std::result::Result<SealPreparation, SealRefusal> {
        if group.database.0 == [0; 16] || group.tenure.0 == 0 || group.first >= group.end_exclusive
            || group.admit_before == Timestamp::MIN || group.admit_before == Timestamp::MAX
            || sources.iter().any(|source| {
                source.position.0 == 0 || source.database.0 == [0; 16] || !group.units.contains(&source.unit)
            })
        {
            return Err(SealRefusal::InvalidGroup);
        }
        let head = self.read().await.map_err(SealRefusal::AuthorityUnavailable)?;
        let target = material.open_target(&head, &group).await?;
        check_target(group.admit_before, target)?;
        if sources.is_empty() {
            return Ok(SealPreparation::Sealed(EraseSeal {
                family: self.family.clone(),
                group,
                point: SealPoint::Target { observed: head.identity() },
            }));
        }

        let state_root = material.prepare_sources(&head, &group, &sources).await?;
        if state_root == head.state_root() {
            return Err(SealRefusal::AuthorityUnavailable(Anomaly::from_code(
                KEY_HOME_FAULT, "Source registration does not change the family state root",
            )));
        }
        let operation = source_operation(&group, &sources);
        let header = FamilyHeader::successor(self.family.clone(), Some(head.identity()), operation, state_root)
            .map_err(SealRefusal::AuthorityUnavailable)?;
        Ok(SealPreparation::RegisterSources(PreparedSourceSeal { header, group }))
    }

    /// Resolve the exact candidate at its original revision. A different
    /// winner obliges a new seal attempt against the live committed head.
    pub async fn commit_source_seal(
        &self, _active: &EraseActivation, prepared: &PreparedSourceSeal,
    ) -> std::result::Result<EraseSeal, SealRefusal> {
        let predecessor = prepared.header.predecessor().ok_or(SealRefusal::InvalidGroup)?;
        match self.commit(&prepared.header).await.map_err(SealRefusal::AuthorityUnavailable)? {
            AdvanceOutcome::Committed(committed) => Ok(EraseSeal {
                family: self.family.clone(),
                group: prepared.group.clone(),
                point: SealPoint::SourcesRegistered { predecessor, committed },
            }),
            AdvanceOutcome::Superseded { winner } => Err(SealRefusal::HeadMoved { winner }),
        }
    }
}

fn check_target(admit_before: Timestamp, target: TargetEvidence) -> std::result::Result<(), SealRefusal> {
    let lower = target.witnessed_lower.filter(|time| *time != Timestamp::MIN && *time != Timestamp::MAX)
        .ok_or_else(|| SealRefusal::AuthorityUnavailable(Anomaly::from_code(
            KEY_HOME, "Erase seal needs a fresh keeper time for the target tenure",
        )))?;
    let bound = target.retired_through.map_or(lower, |retired| lower.max(retired));
    if admit_before <= bound {
        return Err(SealRefusal::Expired);
    }
    match target.closure {
        TargetClosure::Open => Ok(()),
        TargetClosure::Closed => Err(SealRefusal::Closed),
    }
}

fn source_operation(group: &AppendGroup, sources: &BTreeSet<SourceIssuance>) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.family-source-use/v2\0");
    digest.update(group.database.0);
    digest.update(group.log.bytes());
    digest.update(group.tenure.0.to_be_bytes());
    digest.update(group.first.0.to_be_bytes());
    digest.update(group.end_exclusive.0.to_be_bytes());
    digest.update(group.admit_before.0.to_be_bytes());
    digest.update(group.effect);
    digest.update((group.units.len() as u64).to_be_bytes());
    for unit in &group.units {
        digest.update(unit.0);
    }
    digest.update((sources.len() as u64).to_be_bytes());
    for source in sources {
        digest.update(source.database.0);
        digest.update(source.log.bytes());
        digest.update(source.position.0.to_be_bytes());
        digest.update(source.effect);
        digest.update(source.proof);
        digest.update(source.unit.0);
    }
    digest.finalize().into()
}

#[cfg(test)]
pub(super) fn activation_for_test() -> EraseActivation {
    EraseActivation(())
}
