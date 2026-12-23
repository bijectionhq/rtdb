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

use super::{
    AdvanceOutcome, FamilyAddress, FamilyHead, FamilyHeader, HeadIdentity,
    recovery::family_state::{FamilyClosure, FamilyEraseEffect, FamilyHeads, FamilyState},
    retired_floor::{expired, finite},
};
use crate::errors::{KEY_HOME, KEY_HOME_FAULT};

/// Released at the joint format cut after the qualifications in VERIFY-DEBT.
///
/// Two defects must be fixed first. Each lets a repeated erase be refused although it is committed, so its caller never
/// learns that it is and an acknowledged order can stay open for good.
///
/// - [`FamilyHeads::advance`] does not know its own repeat. A caller that stopped, or could not read the outcome, asks again
///   with the same closures. They no longer continue the committed chain, so the repeat answers a fault, and one without
///   closures commits a second revision. Find the revision that applied these closures and answer that one.
/// - [`FamilyHeads::committed_erase`] finds a committed erase by a digest over the whole append group ([`seal_operation`]),
///   and that holds the group's log positions. A writer that rebuilds the group at other positions is refused
///   [`SealRefusal::Closed`]. Find the erase by its issuer, position and effect, and say what the seal then binds of the
///   rebuilt group and of its sources.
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

/// One issuer ledger entry's family erase by unit. Its position is on the issuer's logical history,
/// while the append group's range is in its keeper log.
pub struct FamilyErase {
    pub position: Version,
    pub effect: FamilyEraseEffect,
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
    /// Stage the exact registrations, reachability additions and purge proof invalidations in both regions, and
    /// return their digest for the successor family state to commit.
    /// These effects become visible only through the witness-selected family state.
    async fn prepare_sources(
        &self, head: &FamilyHeader, group: &AppendGroup, sources: &BTreeSet<SourceIssuance>,
    ) -> std::result::Result<[u8; 32], SealRefusal>;
}

#[derive(Debug)]
pub enum SealPreparation {
    Sealed(EraseSeal),
    Commit(PreparedEraseSeal),
}

/// The caller retains the exact preparation in the group's custody across uncertain replies
/// and resolves it before relying on the seal or preparing another attempt.
#[derive(Debug)]
pub struct PreparedEraseSeal {
    header: FamilyHeader,
    group: AppendGroup,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SealPoint {
    Target { observed: HeadIdentity },
    Committed { predecessor: HeadIdentity, committed: HeadIdentity },
}

#[derive(Debug)]
pub struct EraseSeal {
    family: FamilyAddress,
    group: AppendGroup,
    point: SealPoint,
}

impl PreparedEraseSeal {
    pub fn header(&self) -> &FamilyHeader { &self.header }
}

impl EraseSeal {
    pub fn family(&self) -> &FamilyAddress { &self.family }
    pub fn group(&self) -> &AppendGroup { &self.group }
    pub fn point(&self) -> SealPoint { self.point }
}

impl FamilyHeads {
    pub async fn prepare_erase_seal(
        &self, _active: &EraseActivation, family: &FamilyAddress, material: &dyn SealMaterial, group: AppendGroup,
        sources: BTreeSet<SourceIssuance>, erase: Option<FamilyErase>,
    ) -> std::result::Result<SealPreparation, SealRefusal> {
        if group.database.0 == [0; 16] || group.tenure.0 == 0 || group.first >= group.end_exclusive
            || !finite(group.admit_before.0)
            || sources.iter().any(|source| {
                source.position.0 == 0 || source.database.0 == [0; 16] || !group.units.contains(&source.unit)
            })
        {
            return Err(SealRefusal::InvalidGroup);
        }
        let issuer = group.database.uuid();
        let erase = erase.map(|erase| {
            if erase.position.0 == 0 || !erase.effect.units.iter().all(|unit| group.units.contains(&UnitDigest(*unit))) {
                return Err(SealRefusal::InvalidGroup);
            }
            let bytes = erase.effect.encode().map_err(|_| SealRefusal::InvalidGroup)?;
            Ok((erase, bytes))
        }).transpose()?;
        let operation = seal_operation(&group, &sources, erase.as_ref().map(|(erase, bytes)| (erase.position, bytes.as_slice())));
        let (home, head) = self.founded(family).await.map_err(SealRefusal::AuthorityUnavailable)?;
        let previous = self.committed_state(&head).await.map_err(SealRefusal::AuthorityUnavailable)?;
        if let Some((erase, bytes)) = &erase
            && previous.issuer_mark(issuer).position >= erase.position.0
        {
            let committed = self.committed_erase(&home, head, issuer, erase.position, operation, bytes).await?;
            return Ok(SealPreparation::Sealed(committed_seal(&committed, group)?));
        }
        let target = material.open_target(&head, &group).await?;
        check_target(group.admit_before, target)?;
        if sources.is_empty() && erase.is_none() {
            return Ok(SealPreparation::Sealed(EraseSeal {
                family: family.clone(),
                group,
                point: SealPoint::Target { observed: head.identity() },
            }));
        }

        let closures = erase.map(|(erase, _)| FamilyClosure::erase(previous.issuer_mark(issuer), erase.position.0, &erase.effect))
            .transpose().map_err(SealRefusal::AuthorityUnavailable)?.into_iter().collect();
        let mut next = FamilyState::successor(&previous, closures, Vec::new()).map_err(SealRefusal::AuthorityUnavailable)?;
        if !sources.is_empty() {
            next = next.registering(material.prepare_sources(&head, &group, &sources).await?);
        }
        if next == previous {
            return Err(SealRefusal::AuthorityUnavailable(Anomaly::from_code(
                KEY_HOME_FAULT, "Source registration does not change the family state",
            )));
        }
        let header = self.prepare_successor(&head, operation, &next).await.map_err(SealRefusal::AuthorityUnavailable)?;
        Ok(SealPreparation::Commit(PreparedEraseSeal { header, group }))
    }

    /// Resolve the exact candidate at its original revision. A different
    /// winner obliges a new seal attempt against the live committed head.
    pub async fn commit_erase_seal(
        &self, _active: &EraseActivation, prepared: &PreparedEraseSeal,
    ) -> std::result::Result<EraseSeal, SealRefusal> {
        let head = self.head(prepared.header.family().clone()).map_err(SealRefusal::AuthorityUnavailable)?;
        match head.commit(&prepared.header).await.map_err(SealRefusal::AuthorityUnavailable)? {
            AdvanceOutcome::Committed(_) => committed_seal(&prepared.header, prepared.group.clone()),
            AdvanceOutcome::Superseded { winner } => Err(SealRefusal::HeadMoved { winner }),
        }
    }

    /// A reconstructed retry finds the first witnessed revision whose issuer mark reaches the
    /// ledger position. Issuer marks only advance, so unrelated revisions need not be walked.
    async fn committed_erase(
        &self, home: &FamilyHead, tip: FamilyHeader, issuer: uuid::Uuid, position: Version, operation: [u8; 32],
        effect: &[u8],
    ) -> std::result::Result<FamilyHeader, SealRefusal> {
        let mut candidate = tip;
        let mut first = 2;
        while first < candidate.identity().revision {
            let revision = first + (candidate.identity().revision - first) / 2;
            let identity = home.witness.committed_at(&home.family, revision).await.map_err(SealRefusal::AuthorityUnavailable)?;
            if identity.revision != revision {
                return Err(SealRefusal::AuthorityUnavailable(Anomaly::from_code(
                    KEY_HOME_FAULT, "Family witness returned a different journal revision",
                )));
            }
            let header = home.open_witnessed(identity).await.map_err(SealRefusal::AuthorityUnavailable)?;
            let state = self.committed_state(&header).await.map_err(SealRefusal::AuthorityUnavailable)?;
            if state.issuer_mark(issuer).position < position.0 {
                first = revision + 1;
            } else {
                candidate = header;
            }
        }
        let state = self.committed_state(&candidate).await.map_err(SealRefusal::AuthorityUnavailable)?;
        if candidate.operation() == operation && state.applied(issuer, position.0, effect) {
            return Ok(candidate);
        }
        Err(SealRefusal::Closed)
    }
}

fn committed_seal(header: &FamilyHeader, group: AppendGroup) -> std::result::Result<EraseSeal, SealRefusal> {
    let predecessor = header.predecessor().ok_or(SealRefusal::InvalidGroup)?;
    Ok(EraseSeal {
        family: header.family().clone(),
        group,
        point: SealPoint::Committed { predecessor, committed: header.identity() },
    })
}

fn check_target(admit_before: Timestamp, target: TargetEvidence) -> std::result::Result<(), SealRefusal> {
    let lower = target.witnessed_lower.filter(|time| finite(time.0))
        .ok_or_else(|| SealRefusal::AuthorityUnavailable(Anomaly::from_code(
            KEY_HOME, "Erase seal needs a fresh keeper time for the target tenure",
        )))?;
    if expired(lower.0, target.retired_through.map(|floor| floor.0), admit_before.0) {
        return Err(SealRefusal::Expired);
    }
    match target.closure {
        TargetClosure::Open => Ok(()),
        TargetClosure::Closed => Err(SealRefusal::Closed),
    }
}

fn seal_operation(group: &AppendGroup, sources: &BTreeSet<SourceIssuance>, erase: Option<(Version, &[u8])>) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.family-erase-seal/v1\0");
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
    if let Some((position, effect)) = erase {
        digest.update([1]);
        digest.update(position.0.to_be_bytes());
        digest.update(Sha256::digest(effect));
    } else {
        digest.update([0]);
    }
    digest.finalize().into()
}

#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub fn activation_for_test() -> EraseActivation {
    EraseActivation(())
}
