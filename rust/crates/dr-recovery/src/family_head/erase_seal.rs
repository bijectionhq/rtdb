//! Family-witness admission of exact append groups at the joint erasure cut.

#[path = "erase_seal_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod erase_seal_step;

use std::collections::BTreeSet;

use async_trait::async_trait;
use rtdb_storage_encoding::{coord::{DatabaseId, LogId, Lsn, Version, WriterEpoch}, key_id::KeyId};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use sha2::{Digest, Sha256};

use crate::family_head::{
    AdvanceOutcome, FamilyAddress, FamilyHead, FamilyHeader,
    recovery::family_state::{FamilyClosure, FamilyEraseEffect, FamilyHeads, FamilyState},
    retired_floor::{Target, finite, judge_target},
};
use rtdb_recovery_proof::HeadIdentity;
use rtdb_keys::errors::KEY_HOME;

/// Nothing in RTDB can make this value yet, so no family erase seal is prepared or committed. It is released at the joint
/// format cut after the qualifications in VERIFY-DEBT.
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
    pub units: BTreeSet<KeyId>,
}

/// An exact source decision and the carried issuance proof for one unit.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct SourceIssuance {
    pub database: DatabaseId,
    pub log: LogId,
    pub position: Version,
    pub effect: [u8; 32],
    pub proof: [u8; 32],
    pub unit: KeyId,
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

/// The erase of a rebuilt append group, which an earlier revision of the family already applied.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StandingErase {
    pub issuer: uuid::Uuid,
    pub position: Version,
    /// The revision that applied it.
    pub applied: HeadIdentity,
}

pub struct TargetEvidence {
    pub retired_through: Option<Timestamp>,
    pub witnessed_lower: Option<Timestamp>,
    pub closure: TargetClosure,
}

/// Opens the complete scoped closure and reachability material committed by
/// the supplied header. Both calls judge the exact group, after its local
/// ordered checks and caller authorization.
///
/// `standing` names the group's own erase if the head already holds it. A target or a source that is closed by that erase
/// and by nothing else counts as open, as it did before the erase. Otherwise the group could never be sealed again.
#[async_trait]
pub trait SealMaterial: Send + Sync {
    /// Open the exact target scope and retirement floor from this committed
    /// head, and the fresh keeper witness for its registered target tenure.
    /// Check that the existing custody covers this group.
    async fn open_target(&self, head: &FamilyHeader, group: &AppendGroup, standing: Option<&StandingErase>)
        -> std::result::Result<TargetEvidence, SealRefusal>;

    /// Check every named source's scope and its unreplaced issuance at this
    /// head, including its qualified History basis and surviving custody.
    /// Stage the exact registrations, reachability additions and purge proof invalidations in both regions, and
    /// return their digest for the successor family state to commit.
    /// These effects become visible only through the witness-selected family state.
    async fn prepare_sources(
        &self, head: &FamilyHeader, group: &AppendGroup, sources: &BTreeSet<SourceIssuance>, standing: Option<&StandingErase>,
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
    /// The group was judged at this head, which already holds its erase and its source registrations, if it has any.
    Target { observed: HeadIdentity },
    /// The revision that applied the group's erase or registered its sources.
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

fn validate_group(group: &AppendGroup, sources: &BTreeSet<SourceIssuance>) -> std::result::Result<(), SealRefusal> {
    let owner = erase_seal_step::named_position(u128::from_be_bytes(group.database.0), group.tenure.0);
    let range = erase_seal_step::nonempty_range(group.first.0, group.end_exclusive.0);
    if !erase_seal_step::valid_group(owner, range, finite(group.admit_before.0)) {
        return Err(SealRefusal::InvalidGroup);
    }
    for source in sources {
        if !erase_seal_step::source_proven(
            u128::from_be_bytes(source.database.0), source.position.0, group.units.contains(&source.unit),
        ) {
            return Err(SealRefusal::InvalidGroup);
        }
    }
    Ok(())
}

fn encode_erase(group: &AppendGroup, erase: FamilyErase) -> std::result::Result<(FamilyErase, Vec<u8>), SealRefusal> {
    let covered = erase.effect.units.iter().all(|unit| group.units.contains(&KeyId(*unit)));
    if !erase_seal_step::valid_erase(erase.position.0, covered) {
        return Err(SealRefusal::InvalidGroup);
    }
    let bytes = erase.effect.encode().map_err(|_| SealRefusal::InvalidGroup)?;
    Ok((erase, bytes))
}

enum EraseBasis {
    Pending(Option<FamilyErase>),
    Rebuilt(StandingErase),
    Replay(FamilyHeader),
}

impl FamilyHeads {
    /// Judges `group` at the family's committed head and prepares the revision that applies its `erase` and registers its
    /// `sources`.
    ///
    /// An exact repeat answers the seal of the revision that did both. A group that was rebuilt, at other log positions for
    /// example, is found by its erase: if the revision that first reached the erase's position applied exactly this effect,
    /// the erase is done. The rebuilt group is then judged like any other, and its sources get a revision of their own
    /// unless the head already holds their registration. Its seal binds the group to the head it was judged at, or to that
    /// revision, and never to the one that applied the erase.
    pub async fn prepare_erase_seal(
        &self, _active: &EraseActivation, family: &FamilyAddress, material: &dyn SealMaterial, group: AppendGroup,
        sources: BTreeSet<SourceIssuance>, erase: Option<FamilyErase>,
    ) -> std::result::Result<SealPreparation, SealRefusal> {
        validate_group(&group, &sources)?;
        let issuer = group.database.uuid();
        let erase = erase.map(|erase| encode_erase(&group, erase)).transpose()?;
        let operation = seal_operation(&group, &sources, erase.as_ref().map(|(erase, bytes)| (erase.position, bytes.as_slice())));
        let (home, head) = self.founded(family).await.map_err(SealRefusal::AuthorityUnavailable)?;
        let previous = self.committed_state(&head).await.map_err(SealRefusal::AuthorityUnavailable)?;
        let (standing, owed) = match self.erase_basis(&home, &head, &previous, issuer, operation, erase).await? {
            EraseBasis::Replay(applied) => return Ok(SealPreparation::Sealed(committed_seal(&applied, group)?)),
            EraseBasis::Rebuilt(standing) => (Some(standing), None),
            EraseBasis::Pending(erase) => (None, erase),
        };
        self.prepare_target(family, material, group, sources, head, previous, operation, standing, owed).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn prepare_target(
        &self, family: &FamilyAddress, material: &dyn SealMaterial, group: AppendGroup, sources: BTreeSet<SourceIssuance>,
        head: FamilyHeader, previous: FamilyState, operation: [u8; 32], standing: Option<StandingErase>, owed: Option<FamilyErase>,
    ) -> std::result::Result<SealPreparation, SealRefusal> {
        let issuer = group.database.uuid();
        let target = material.open_target(&head, &group, standing.as_ref()).await?;
        check_target(group.admit_before, target)?;
        let judged_here = |group| SealPreparation::Sealed(EraseSeal {
            family: family.clone(), group, point: SealPoint::Target { observed: head.identity() },
        });
        if erase_seal_step::target_suffices(sources.len(), owed.is_some()) { return Ok(judged_here(group)); }

        let closures = owed.map(|erase| FamilyClosure::erase(previous.issuer_mark(issuer), erase.position.0, &erase.effect))
            .transpose().map_err(SealRefusal::AuthorityUnavailable)?.into_iter().collect();
        let mut next = FamilyState::successor(&previous, closures, Vec::new()).map_err(SealRefusal::AuthorityUnavailable)?;
        if erase_seal_step::register_sources(sources.len()) {
            next = next.registering(material.prepare_sources(&head, &group, &sources, standing.as_ref()).await?);
        }
        // The head is the revision that registered exactly these sources, for this group or for the one it was rebuilt from.
        if next == previous { return Ok(judged_here(group)); }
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

    /// Only the first revision reaching this position can establish the original erase and its append group.
    async fn erase_basis(
        &self, home: &FamilyHead, tip: &FamilyHeader, previous: &FamilyState, issuer: uuid::Uuid,
        operation: [u8; 32], erase: Option<(FamilyErase, Vec<u8>)>,
    ) -> std::result::Result<EraseBasis, SealRefusal> {
        let Some((erase, effect)) = erase else { return Ok(EraseBasis::Pending(None)) };
        let position = erase.position;
        if !erase_seal_step::erase_reached(previous.issuer_mark(issuer).position, position.0) {
            return Ok(EraseBasis::Pending(Some(erase)));
        }
        let (header, state) = self.first_reaching(home, tip, issuer, position.0).await.map_err(SealRefusal::AuthorityUnavailable)?;
        Self::applied_basis(header, state, issuer, position, &effect, operation)
    }

    fn applied_basis(
        header: FamilyHeader, state: FamilyState, issuer: uuid::Uuid, position: Version, effect: &[u8], operation: [u8; 32],
    ) -> std::result::Result<EraseBasis, SealRefusal> {
        use erase_seal_step::Applied;
        match erase_seal_step::judge_applied(state.applied(issuer, position.0, effect), header.operation() == operation) {
            Applied::Closed => Err(SealRefusal::Closed),
            Applied::Replay => Ok(EraseBasis::Replay(header)),
            Applied::Rebuild => Ok(EraseBasis::Rebuilt(StandingErase { issuer, position, applied: header.identity() })),
        }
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
    let verdict = judge_target(
        target.witnessed_lower.map(|time| time.0), target.retired_through.map(|floor| floor.0), admit_before.0,
        matches!(target.closure, TargetClosure::Open),
    );
    target_result(verdict)
}

fn target_result(verdict: Target) -> std::result::Result<(), SealRefusal> {
    match verdict {
        Target::MissingWitness => Err(SealRefusal::AuthorityUnavailable(Anomaly::from_code(
            KEY_HOME, "Erase seal needs a fresh keeper time for the target tenure",
        ))),
        Target::Expired => Err(SealRefusal::Expired),
        Target::Closed => Err(SealRefusal::Closed),
        Target::Admit => Ok(()),
    }
}

#[test]
fn only_the_exact_applied_group_reuses_an_erase_seal() {
    use erase_seal_step::{Applied, erase_reached, judge_applied, target_suffices};

    assert!(!erase_reached(6, 7));
    assert!(erase_reached(7, 7));
    assert!(erase_reached(8, 7));
    assert_eq!(judge_applied(false, true), Applied::Closed);
    assert_eq!(judge_applied(false, false), Applied::Closed);
    assert_eq!(judge_applied(true, false), Applied::Rebuild);
    assert_eq!(judge_applied(true, true), Applied::Replay);
    assert!(target_suffices(0, false));
    assert!(!target_suffices(0, true));
    assert!(!target_suffices(1, false));
}

#[test]
fn target_refusals_preserve_witness_expiry_and_closure_order() {
    let judge = |witness: Option<i64>, floor: Option<i64>, closure| check_target(Timestamp(8), TargetEvidence {
        witnessed_lower: witness.map(Timestamp), retired_through: floor.map(Timestamp), closure,
    });
    use TargetClosure::{Closed, Open};
    for witness in [None, Some(i64::MIN), Some(i64::MAX)] {
        assert!(matches!(judge(witness, Some(9), Closed), Err(SealRefusal::AuthorityUnavailable(_))));
    }
    assert!(matches!(judge(Some(7), Some(8), Closed), Err(SealRefusal::Expired)));
    assert!(matches!(judge(Some(8), None, Open), Err(SealRefusal::Expired)));
    assert!(matches!(judge(Some(6), Some(7), Closed), Err(SealRefusal::Closed)));
    assert!(judge(Some(6), Some(7), Open).is_ok());
}

fn digest_sources(digest: &mut Sha256, sources: &BTreeSet<SourceIssuance>) {
    digest.update((sources.len() as u64).to_be_bytes());
    for source in sources {
        digest.update(source.database.0);
        digest.update(source.log.bytes());
        digest.update(source.position.0.to_be_bytes());
        digest.update(source.effect);
        digest.update(source.proof);
        digest.update(source.unit.0);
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
    digest_sources(&mut digest, sources);
    digest.update([erase_seal_step::erase_tag(erase.is_some())]);
    if let Some((position, effect)) = erase {
        digest.update(position.0.to_be_bytes());
        digest.update(Sha256::digest(effect));
    }
    digest.finalize().into()
}

#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub fn activation_for_test() -> EraseActivation {
    EraseActivation(())
}
