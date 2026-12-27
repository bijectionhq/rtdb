//! The signed per-founder authority, outside the replayable database roots.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "The loop invariant bounds each trust anchor index.")]
mod founder_authority_step;

use std::{num::NonZeroU64, sync::Arc};

use rtdb_identity::{NodeIdentity, PoolRole, Trust, UrnSubjectCodec};
use rtdb_tx::founder_authority::{FounderAuthority, FounderEdit, FounderEditOutcome, StaleWorkBound, signing_bytes};
use rtdb_lineage::lineage_secrets::{self, CertifiedControl, ControlStatements, DestroyedRegion, SignedDestroyedRegion};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{error::{ConflictKind, IncorrectKind, Kind, NotFoundKind}};
use rtdb_domain::{names::CellName};
use rustls::pki_types::CertificateDer;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{settlement::entry_settles, standing::ReceiptKey};
use rtdb_history::lineage::AudienceSeed;
use super::founder_step::{
    FreshRaise, Raise, RaiseAction, Rotate, Rotation, continues_history, decided, live_decision, raise_action,
    renewed_signature, rotating, successor_to_check, went_back,
};
use super::{check_receipt_admission, Anomaly, CasOutcome, Cell, ControlFamily, ControlRecords, DEFAULT_CAS_BUDGET, Db, Expected, Pool, Register, Result, Tagged};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SignedFounder {
    trust_revision: NonZeroU64,
    canonical_body: Vec<u8>,
    control_signature: Vec<u8>,
    control_certificate_chain: Vec<Vec<u8>>,
    signer_spki: Vec<u8>,
}

impl SignedFounder {
    fn sign(value: &FounderAuthority, rotation: &TrustRevision, control: &NodeIdentity) -> Result<Self> {
        let chain = rotation.require_signer(&Cell::new(value.cell().as_str()), control)?;
        let signer = control.signer();
        let canonical_body = value.canonical_body();
        Ok(Self {
            trust_revision: rotation.revision,
            control_signature: signer.sign(&signing_bytes(&canonical_body, rotation.revision))?,
            control_certificate_chain: chain.iter().map(|der| der.as_ref().to_vec()).collect(),
            signer_spki: signer.spki(),
            canonical_body,
        })
    }

    fn verify(&self, cell: &Cell, db: Db, trust: &FounderTrust) -> Result<FounderAuthority> {
        let key = trust.control_key(cell, self.trust_revision, &self.control_certificate_chain, &self.signer_spki)?;
        if !key.verify_der_signature(&signing_bytes(&self.canonical_body, self.trust_revision), &self.control_signature) {
            return Err(integrity("Unable to verify the Control-signed founder entry"));
        }
        let value = FounderAuthority::from_canonical_body(&self.canonical_body)
            .map_err(|_| integrity("The signed founder body is malformed"))?;
        if value.cell().as_str() != cell.as_str() || value.founder() != *db.0.as_bytes() {
            return Err(integrity("The signed founder entry disagrees with its authenticated register key"));
        }
        Ok(value)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FounderTrust {
    revisions: Vec<TrustRevision>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TrustRevision {
    revision: NonZeroU64,
    predecessor: Option<[u8; 32]>,
    roots: Vec<Vec<u8>>,
}

impl TrustRevision {
    fn trust(&self) -> Result<Trust> {
        let roots: Vec<_> = self.roots.iter().map(|der| CertificateDer::from(der.as_slice())).collect();
        Trust::new(&roots, Arc::new(UrnSubjectCodec::logkeeper()))
            .map_err(|_| integrity("Invalid founder trust anchors"))
    }

    fn digest(&self) -> [u8; 32] {
        let mut digest = Sha256::new();
        digest.update(b"rtdb.control/founder-trust/v1\0");
        digest.update(self.revision.get().to_be_bytes());
        if let Some(predecessor) = self.predecessor {
            digest.update(predecessor);
        }
        for root in &self.roots {
            digest.update((root.len() as u64).to_be_bytes());
            digest.update(root);
        }
        digest.finalize().into()
    }

    fn require_signer(&self, cell: &Cell, control: &NodeIdentity) -> Result<Vec<CertificateDer<'static>>> {
        let scope = control.scope();
        if !scope.is_control() || scope.cell.as_str() != cell.as_str() || control.role() != PoolRole::Control {
            return Err(Anomaly::from_code(crate::errors::CONTROL_POOL, "Founder authority requires the same cell's Control identity"));
        }
        let chain = control.chain();
        let signer = self.trust()?.historical_client(&chain)
            .map_err(|_| integrity("The Control signer does not chain to the recorded founder trust roots"))?;
        if signer.subject() != control.certified().subject() || signer.key != control.key_digest() {
            return Err(integrity("The recorded founder trust did not certify the Control signing identity"));
        }
        Ok(chain)
    }
}

impl FounderTrust {
    fn verify(&self) -> Result<()> {
        let mut predecessor = None;
        for (index, revision) in self.revisions.iter().enumerate() {
            let canonical_roots = !revision.roots.is_empty() && revision.roots.is_sorted_by(|left, right| left < right);
            if !continues_history(index as u64, revision.revision.get(), revision.predecessor == predecessor, canonical_roots) {
                return Err(integrity("The founder trust history is not a continuous canonical chain"));
            }
            predecessor = Some(revision.digest());
        }
        self.current().map(|_| ())
    }

    fn current(&self) -> Result<&TrustRevision> {
        founder_authority_step::current_index(self.revisions.len()).and_then(|index| self.revisions.get(index))
            .ok_or_else(|| integrity("The founder trust history is empty"))
    }

    /// The key of a signer that `revision` certified as a Control of `cell`.
    fn control_key(
        &self, cell: &Cell, revision: NonZeroU64, certificate_chain: &[Vec<u8>], spki: &[u8],
    ) -> Result<rtdb_crypto::PublicKey> {
        let chain: Vec<_> = certificate_chain.iter().map(|der| CertificateDer::from(der.as_slice())).collect();
        let signer = self.at(revision)?.trust()?.historical_client(&chain)
            .map_err(|_| integrity("The signature has no certified Control signer at its trust revision"))?;
        let key = rtdb_crypto::PublicKey::from_spki(spki).map_err(|_| integrity("The Control signer key is malformed"))?;
        if !signer.scope.is_control() || signer.scope.cell.as_str() != cell.as_str()
            || signer.role != PoolRole::Control || signer.key != key.digest()
        {
            return Err(integrity("The signer was certified for another role, Cell or key"));
        }
        Ok(key)
    }

    fn at(&self, revision: NonZeroU64) -> Result<&TrustRevision> {
        founder_authority_step::trust_index(revision.get(), self.revisions.len()).and_then(|index| self.revisions.get(index))
            .ok_or_else(|| integrity("The signature names an unrecorded trust revision"))
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FounderRegister {
    authority: SignedFounder,
    /// Whether the trust revision that signed `authority` was seen current after `authority` landed. The act that wrote
    /// it answers only then ([`ControlRecords::settle_founder`]).
    settled: bool,
    receipt_pool: Pool,
    /// The seed of the birth's salt. This entry is created once and before the birth, so every attempt
    /// at one birth signs the same bytes. Absent at an inherited entry, whose database keeps the seed of its source, and after
    /// the disposal ([`ControlRecords::forget_birth_seed`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    birth_seed: Option<AudienceSeed>,
    decisions: Vec<FounderDecision>,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FounderRaise {
    pub expected_revision: NonZeroU64,
    pub bound_micros: u64,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FounderDecision {
    key: ReceiptKey,
    request: FounderRaise,
    decided_at: NonZeroU64,
    outcome: FounderOutcome,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum FounderOutcome {
    Accepted(SignedFounder),
    RevisionConflict,
    BoundLowered,
}

impl FounderRegister {
    fn verify_successor(
        &self, cell: &Cell, db: Db, trust: &FounderTrust, observed: Option<&(FounderAuthority, Pool)>,
    ) -> Result<FounderAuthority> {
        let current = self.authority.verify(cell, db, trust)?;
        if let Some((previous, pool)) = observed
            && went_back(previous.entry_revision().get(), current.entry_revision().get(), &current == previous, &self.receipt_pool == pool)
        {
            return Err(integrity("The founder entry regressed or equivocated during replacement"));
        }
        Ok(current)
    }

    fn action(&self, receipt: &ReceiptKey, request: FounderRaise, current: NonZeroU64) -> Result<RaiseAction<&FounderDecision>> {
        let held = self.decisions.iter().find(|decision| &decision.key == receipt)
            .map(|decision| (decision, decision.request.expected_revision.get(), decision.request.bound_micros));
        raise_action(held, current.get(), request.expected_revision.get(), request.bound_micros)
            .map_err(|()| Anomaly::from_code(crate::errors::RETRY_CONFLICT, "Retry key was already used for a different founder raise"))
    }

    fn edit(
        &mut self, fresh: FreshRaise, current: &FounderAuthority, trust: &TrustRevision, control: &NodeIdentity,
    ) -> Result<FounderOutcome> {
        let FreshRaise::Apply(bound) = fresh else { return Ok(FounderOutcome::RevisionConflict) };
        Ok(match FounderEdit::RaiseStaleWorkBound(bound).apply(current)? {
            FounderEditOutcome::Raised(raised) => {
                self.authority = SignedFounder::sign(&raised, trust, control)?;
                self.settled = false;
                FounderOutcome::Accepted(self.authority.clone())
            }
            FounderEditOutcome::Unchanged => FounderOutcome::Accepted(self.authority.clone()),
            FounderEditOutcome::Lowered => FounderOutcome::BoundLowered,
        })
    }

    fn record(&mut self, watermark: i64, decision: &FounderDecision) {
        self.decisions.retain(|held| live_decision(held.key.issued_at_millis, watermark));
        self.decisions.push(decision.clone());
    }
}

impl FounderDecision {
    fn renew(&mut self, previous: &SignedFounder, signed: &SignedFounder) {
        let accepted = match &self.outcome {
            FounderOutcome::Accepted(held) => Some(held == previous),
            FounderOutcome::RevisionConflict | FounderOutcome::BoundLowered => None,
        };
        if let Some(replacement) = renewed_signature(accepted, signed) {
            self.outcome = FounderOutcome::Accepted(replacement.clone());
        }
    }

    fn open(&self, cell: &Cell, db: Db, trust: &FounderTrust) -> Result<FounderAuthority> {
        let agrees = |raise| decided(raise, self.request.expected_revision.get(), self.decided_at.get());
        match &self.outcome {
            FounderOutcome::Accepted(signed) => {
                let accepted = signed.verify(cell, db, trust)?;
                let raise = Raise::Accepted {
                    revision: accepted.entry_revision().get(),
                    bound: accepted.stale_work_bound() == StaleWorkBound::Declared(self.request.bound_micros),
                };
                if !agrees(raise) {
                    return Err(integrity("The accepted raise disagrees with the decision or its predecessor"));
                }
                Ok(accepted)
            }
            FounderOutcome::RevisionConflict if agrees(Raise::OtherRevision) => Err(Anomaly::from_code(Kind::Conflict(ConflictKind::OptimisticConflict).code(),
                "The founder entry no longer has the expected revision")),
            FounderOutcome::BoundLowered if agrees(Raise::Lowered) => Err(Anomaly::from_code(crate::errors::STALE_WORK_BOUND_LOWERED,
                "A founder's declared stale-work bound cannot be lowered").with_remedy(rtdb_value::error::Remedy::BoundLowered)),
            _ => Err(integrity("The founder decision disagrees with its observed revision")),
        }
    }
}

/// A committed founder entry opened for the pool that was authorized to birth it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OpenedFounder {
    authority: FounderAuthority,
    pool: Pool,
    birth_seed: Option<AudienceSeed>,
}

impl OpenedFounder {
    /// The seed that this entry drew for the birth. It goes with the disposal, so without it nothing is born any more.
    pub fn birth_seed(&self) -> Result<AudienceSeed> {
        self.birth_seed.ok_or_else(|| Anomaly::from_code(
            crate::errors::PLANNED_ENDED, "The founder entry has no seed for a birth: its database is disposed of, or the entry was inherited"))
    }

    pub fn require_birth(&self, cell: &Cell, db: Db, pool: &Pool) -> Result<()> {
        let founder = founder_authority_step::same_founder(self.authority.cell().as_str() == cell.as_str(), self.authority.founder() == *db.0.as_bytes());
        if !founder_authority_step::same_birth(founder, &self.pool == pool) {
            return Err(integrity("The opened founder entry belongs to a different birth"));
        }
        Ok(())
    }
}

/// How a storage node of `cell` checks its Control's statements: against the trust history in the Control records.
pub struct ControlStatementCheck {
    records: ControlRecords,
    cell: Cell,
}

impl ControlStatementCheck {
    pub fn new(records: ControlRecords, cell: Cell) -> Self { Self { records, cell } }
}

#[async_trait::async_trait]
impl ControlStatements for ControlStatementCheck {
    fn cell(&self) -> &str { self.cell.as_str() }

    async fn verify(&self, statement: &SignedDestroyedRegion) -> Result<()> {
        statement.verify(&self.records.certified_key(&self.cell, &statement.control).await?)
    }
}

impl ControlRecords {
    fn founders(&self) -> Register<FounderRegister> {
        self.store().family(ControlFamily::FounderAuthority.declaration())
    }

    fn founder_trust(&self) -> Register<FounderTrust> {
        self.store().family(ControlFamily::FounderTrust.declaration())
    }

    async fn read_founder_trust(&self, cell: &Cell) -> Result<Option<Tagged<FounderTrust>>> {
        let register = self.founder_trust();
        let key = register.key(cell.as_str(), &["roots"])?;
        let history = register.read(&key).await.map_err(register_error)?;
        if let Some(history) = &history {
            history.value.verify()?;
        }
        Ok(history)
    }

    async fn require_founder_trust(&self, cell: &Cell) -> Result<FounderTrust> {
        self.read_founder_trust(cell).await?.map(|record| record.value)
            .ok_or_else(|| integrity("A founder entry requires its committed trust history"))
    }

    async fn commission_founder_trust(&self, cell: &Cell, control: &NodeIdentity) -> Result<FounderTrust> {
        if let Some(history) = self.read_founder_trust(cell).await? {
            return Ok(history.value);
        }
        let mut roots: Vec<_> = control.trust().anchors().iter().map(|root| root.as_ref().to_vec()).collect();
        roots.sort_unstable();
        roots.dedup_by(|left, right| founder_authority_step::same_anchor(left, right));
        let genesis = TrustRevision { revision: NonZeroU64::MIN, predecessor: None, roots };
        genesis.require_signer(cell, control)?;
        let fresh = FounderTrust { revisions: vec![genesis] };
        let register = self.founder_trust();
        let key = register.key(cell.as_str(), &["roots"])?;
        match register.create(&key, &fresh).await? {
            CasOutcome::Applied(_) => Ok(fresh),
            CasOutcome::Conflict => self.require_founder_trust(cell).await,
        }
    }

    /// Names `control` by the current revision of the Cell's trust history. What it signs beside that name can be checked
    /// for good ([`Self::certified_key`]), also after its key or the roots were replaced.
    pub async fn certify_control(&self, cell: &Cell, control: &NodeIdentity) -> Result<CertifiedControl> {
        let trust = self.commission_founder_trust(cell, control).await?;
        let current = trust.current()?;
        let chain = current.require_signer(cell, control)?;
        Ok(CertifiedControl {
            trust_revision: current.revision,
            certificate_chain: chain.iter().map(|der| der.as_ref().to_vec()).collect(),
            spki: control.signer().spki(),
        })
    }

    /// The key that `control` names, once the revision it names certified that key as a Control of `cell`.
    pub async fn certified_key(&self, cell: &Cell, control: &CertifiedControl) -> Result<rtdb_crypto::PublicKey> {
        let CertifiedControl { trust_revision, certificate_chain, spki } = control;
        self.require_founder_trust(cell).await?.control_key(cell, *trust_revision, certificate_chain, spki)
    }

    /// Signs an operator's statement that a lost region is destroyed, as this Cell's Control, under the current revision
    /// of the trust history that every storage node of the Cell reads.
    pub async fn sign_destroyed_region(
        &self, cell: &Cell, destroyed: DestroyedRegion, control: &NodeIdentity,
    ) -> Result<SignedDestroyedRegion> {
        let certified = self.certify_control(cell, control).await?;
        destroyed.sign(control.signer().as_ref(), certified)
    }

    pub async fn rotate_founder_trust(
        &self, cell: &Cell, expected_revision: NonZeroU64, mut roots: Vec<Vec<u8>>, control: &NodeIdentity,
    ) -> Result<NonZeroU64> {
        roots.sort_unstable();
        roots.dedup();
        let mut observed = self.read_founder_trust(cell).await?
            .ok_or_else(|| integrity("Founder trust has not been commissioned"))?;
        let conflict = || Anomaly::from_code(Kind::Conflict(ConflictKind::Conflict).code(), "The founder trust revision changed");
        let prior = observed.value.at(expected_revision).map_err(|_| conflict())?;
        let current = observed.value.current()?;
        let revision = expected_revision.checked_add(1).ok_or_else(|| integrity("The founder trust revision is exhausted"))?;
        let found = match successor_to_check(expected_revision.get(), current.revision.get(), revision) {
            None => {
                prior.require_signer(cell, control)?;
                Rotation::Current { same: current.roots == roots }
            }
            Some(successor) => Rotation::Replaced { same: observed.value.at(successor).map_err(|_| conflict())?.roots == roots },
        };
        match rotating(found) {
            Rotate::Write => {}
            Rotate::Answer => {
                current.require_signer(cell, control).or_else(|_| prior.require_signer(cell, control))?;
                return Ok(revision);
            }
            Rotate::Conflict => return Err(conflict()),
            Rotate::Nothing => {
                return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "A founder trust rotation requires different roots"));
            }
        }
        let next = TrustRevision { revision, predecessor: Some(current.digest()), roots };
        next.trust()?;
        observed.value.revisions.push(next);
        let register = self.founder_trust();
        match register.cas(Expected::held(&observed.tag), &observed.value).await? {
            CasOutcome::Applied(_) => Ok(revision),
            CasOutcome::Conflict => Err(conflict()),
        }
    }

    pub async fn create_founder_authority(
        &self, cell: &Cell, db: Db, pool: &Pool, initial_bound: StaleWorkBound, control: &NodeIdentity,
    ) -> Result<()> {
        self.require_founder_target(cell, db).await?;
        let register = self.founders();
        let key = register.key(cell.as_str(), &[&db.to_string()])?;
        if let Some(existing) = register.read(&key).await.map_err(register_error)? {
            self.open_birth_entry(cell, db, pool, &existing.value).await?;
            return self.settle_founder(cell, db, control).await;
        }
        let trust = self.commission_founder_trust(cell, control).await?;
        let value = FounderAuthority::birth(CellName::try_from(cell.as_str().to_owned())?, *db.0.as_bytes(), initial_bound)?;
        let fresh = FounderRegister {
            authority: SignedFounder::sign(&value, trust.current()?, control)?,
            settled: false,
            receipt_pool: pool.clone(),
            birth_seed: Some(super::drawn_seed()),
            decisions: Vec::new(),
        };
        if let CasOutcome::Conflict = register.create(&key, &fresh).await? {
            self.open_founder_birth(cell, db, pool).await?;
        }
        self.settle_founder(cell, db, control).await
    }

    /// Finishes the last write of a founder entry. The trust history is another register, so a rotation can land between
    /// a signature and its entry. The trust is read again once the entry stands: the same revision was still current when
    /// the entry landed, because revisions only grow. A later revision signs the entry anew. A Control that the current
    /// revision does not certify cannot finish, and its caller gets no answer.
    async fn settle_founder(&self, cell: &Cell, db: Db, control: &NodeIdentity) -> Result<()> {
        let register = self.founders();
        let key = register.key(cell.as_str(), &[&db.to_string()])?;
        for _ in 0..DEFAULT_CAS_BUDGET {
            self.require_founder_target(cell, db).await?;
            let observed = register.observe(&key).await.map_err(register_error)?;
            let record = observed.value().ok_or_else(founder_undeclared)?;
            if record.settled {
                return Ok(());
            }
            let trust = self.require_founder_trust(cell).await?;
            let current = trust.current()?;
            let mut next = record.clone();
            if entry_settles(next.authority.trust_revision.get(), current.revision.get()) {
                next.settled = true;
            } else {
                let signed = SignedFounder::sign(&next.authority.verify(cell, db, &trust)?, current, control).map_err(|_| {
                    Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN,
                        "The founder entry landed after a trust rotation that does not certify this Control; retry through a certified one")
                })?;
                for decision in &mut next.decisions {
                    decision.renew(&next.authority, &signed);
                }
                next.authority = signed;
            }
            // Whichever write won is judged again.
            register.replace_observed(&observed, &next).await?;
        }
        Err(unavailable("Unable to settle the founder entry under the current trust revision"))
    }

    /// Re-establishes an inherited family's founder entry in this Cell at the bound its certified source history
    /// carried, after a regional loss moved a member of the family here.
    /// The founder entry is signed by this Cell's Control under this Cell's founder trust, so the family's members
    /// read and raise it here as they did in the lost Cell.
    /// An entry already held here (an earlier import of the same family, or a retry) is raised to the certified bound
    /// when it is lower and otherwise kept, so the bound never falls and a later operator raise survives a retry.
    pub async fn inherit_founder_authority(
        &self, cell: &Cell, founder: Db, pool: &Pool, certified: StaleWorkBound, control: &NodeIdentity,
    ) -> Result<FounderAuthority> {
        use founder_authority_step::Inheritance;
        self.require_founder_target(cell, founder).await?;
        let register = self.founders();
        let key = register.key(cell.as_str(), &[&founder.to_string()])?;
        for _ in 0..DEFAULT_CAS_BUDGET {
            let observed = register.read(&key).await.map_err(register_error)?;
            let written = match inherited_state(observed) {
                Inheritance::Commission => {
                    let (value, fresh) = self.inherited_entry(cell, founder, pool, certified, control).await?;
                    founder_authority_step::installed(matches!(register.create(&key, &fresh).await?, CasOutcome::Applied(_)), value)
                }
                Inheritance::Settle => {
                    self.settle_founder(cell, founder, control).await?;
                    continue;
                }
                Inheritance::Open(record) => {
                    let trust = self.require_founder_trust(cell).await?;
                    let held = record.value.authority.verify(cell, founder, &trust)?;
                    let Some(raised) = inherited_edit(certified, &held)? else { return Ok(held) };
                    self.write_inherited(cell, record, &trust, control, raised).await?
                }
            };
            if let Some(value) = written {
                self.settle_founder(cell, founder, control).await?;
                return Ok(value);
            }
        }
        Err(unavailable("Unable to settle the inherited founder entry"))
    }

    async fn inherited_entry(
        &self, cell: &Cell, founder: Db, pool: &Pool, certified: StaleWorkBound, control: &NodeIdentity,
    ) -> Result<(FounderAuthority, FounderRegister)> {
        let trust = self.commission_founder_trust(cell, control).await?;
        let value = FounderAuthority::birth(CellName::try_from(cell.as_str().to_owned())?, *founder.0.as_bytes(), certified)?;
        let fresh = FounderRegister {
            authority: SignedFounder::sign(&value, trust.current()?, control)?,
            settled: false,
            receipt_pool: pool.clone(),
            birth_seed: None,
            decisions: Vec::new(),
        };
        Ok((value, fresh))
    }

    async fn write_inherited(
        &self, cell: &Cell, record: Tagged<FounderRegister>, trust: &FounderTrust, control: &NodeIdentity, raised: FounderAuthority,
    ) -> Result<Option<FounderAuthority>> {
        trust.current()?.require_signer(cell, control)?;
        let mut next = record.value;
        next.authority = SignedFounder::sign(&raised, trust.current()?, control)?;
        next.settled = false;
        let outcome = self.founders().cas(Expected::held(&record.tag), &next).await?;
        Ok(founder_authority_step::installed(matches!(outcome, CasOutcome::Applied(_)), raised))
    }

    async fn require_founder_target(&self, cell: &Cell, db: Db) -> Result<()> {
        if self.named(cell, db).await?.is_some_and(|birth| birth.value.inherits_founder()) {
            return Err(Anomaly::from_code(
                Kind::Incorrect(IncorrectKind::NotAFounder).code(),
                "The targeted database inherits its family founder",
            ));
        }
        Ok(())
    }

    async fn read_founder(&self, cell: &Cell, db: Db) -> Result<Tagged<FounderRegister>> {
        self.require_founder_target(cell, db).await?;
        let register = self.founders();
        let key = register.key(cell.as_str(), &[&db.to_string()])?;
        register.read(&key).await.map_err(register_error)?.ok_or_else(founder_undeclared)
    }

    /// Opens a committed founder entry under its recorded signing authority.
    pub async fn founder_authority(&self, cell: &Cell, db: Db) -> Result<FounderAuthority> {
        let record = self.read_founder(cell, db).await?;
        record.value.authority.verify(cell, db, &self.require_founder_trust(cell).await?)
    }

    pub async fn open_founder_birth(&self, cell: &Cell, db: Db, pool: &Pool) -> Result<OpenedFounder> {
        let record = self.read_founder(cell, db).await?;
        self.open_birth_entry(cell, db, pool, &record.value).await
    }

    async fn open_birth_entry(&self, cell: &Cell, db: Db, pool: &Pool, record: &FounderRegister) -> Result<OpenedFounder> {
        let opened = record.authority.verify(cell, db, &self.require_founder_trust(cell).await?)?;
        if &record.receipt_pool != pool {
            return Err(integrity("The founder authority belongs to a different commissioning pool"));
        }
        Ok(OpenedFounder { authority: opened, pool: pool.clone(), birth_seed: record.birth_seed })
    }

    /// Takes the seed of the birth off the founder entry of the disposed `db`. The entry itself stays, because the forks and
    /// successors of `db` read its bound. The head keeps the signed birth, and without the seed nobody can test a guess of the
    /// audience with it. A `db` that founds no family has no entry.
    pub(super) async fn forget_birth_seed(&self, cell: &Cell, db: Db) -> Result<()> {
        let register = self.founders();
        let key = register.key(cell.as_str(), &[&db.to_string()])?;
        for _ in 0..DEFAULT_CAS_BUDGET {
            let observed = register.read(&key).await.map_err(register_error)?.map(|record| {
                let present = record.value.birth_seed.is_some();
                (record, present)
            });
            let Some(record) = founder_authority_step::seed_to_remove(observed) else { return Ok(()) };
            let next = FounderRegister { birth_seed: None, ..record.value };
            if let CasOutcome::Applied(_) = register.cas(Expected::held(&record.tag), &next).await? { return Ok(()); }
        }
        Err(unavailable("Unable to take the seed off the founder entry"))
    }

    /// Reads the current declaration of the founder named by a member's immutable birth record.
    pub async fn member_founder_authority(
        &self, cell: &Cell, domain: &UnitStore, member: Db,
    ) -> Result<FounderAuthority> {
        let founder = lineage_secrets::lineage_of(domain, member.0).await?;
        self.founder_authority(cell, Db(founder)).await
    }

    /// Commits the keyed decision and the signed authority under the same register tag.
    pub async fn raise_stale_work_bound(
        &self, cell: &Cell, db: Db, request: FounderRaise, receipt: &ReceiptKey,
        now_millis: i64, max_future_skew_millis: i64, control: &NodeIdentity,
    ) -> Result<FounderAuthority> {
        let register = self.founders();
        let mut observed: Option<(FounderAuthority, Pool)> = None;
        for _ in 0..DEFAULT_CAS_BUDGET {
            let record = self.read_founder(cell, db).await?;
            if !record.value.settled {
                self.settle_founder(cell, db, control).await?;
                continue;
            }
            let mut next = record.value;
            let trust = self.require_founder_trust(cell).await?;
            let current = next.verify_successor(cell, db, &trust, observed.as_ref())?;
            let watermark = self.founder_receipt_watermark(&next.receipt_pool).await?;
            check_receipt_admission(receipt, now_millis, max_future_skew_millis, watermark)?;
            let fresh = match next.action(receipt, request, current.entry_revision())? {
                RaiseAction::Replay(decision) => return decision.open(cell, db, &trust),
                RaiseAction::Fresh(fresh) => fresh,
            };
            let signer = trust.current()?;
            signer.require_signer(cell, control)?;
            let outcome = next.edit(fresh, &current, signer, control)?;
            let installed = FounderDecision { key: receipt.clone(), request, decided_at: current.entry_revision(), outcome };
            next.record(watermark, &installed);
            if let CasOutcome::Applied(_) = register.cas(Expected::held(&record.tag), &next).await? {
                self.settle_founder(cell, db, control).await?;
                return installed.open(cell, db, &trust);
            }
            observed = Some((current, next.receipt_pool));
        }
        Err(unavailable("Unable to settle the founder entry replacement"))
    }

    async fn founder_receipt_watermark(&self, pool: &Pool) -> Result<i64> {
        let recorded = self.receipt_watermarks().read(&self.receipt_watermark_key(pool)?).await?;
        Ok(founder_authority_step::effective_watermark(recorded.map(|record| record.value)))
    }
}

fn inherited_state(
    observed: Option<Tagged<FounderRegister>>,
) -> founder_authority_step::Inheritance<Tagged<FounderRegister>> {
    founder_authority_step::inheritance(observed.map(|record| {
        let settled = record.value.settled;
        (record, settled)
    }))
}

fn inherited_edit(certified: StaleWorkBound, held: &FounderAuthority) -> Result<Option<FounderAuthority>> {
    let declared = |bound| match bound {
        StaleWorkBound::Undeclared => None,
        StaleWorkBound::Declared(micros) => Some(micros),
    };
    let Some(bound) = founder_authority_step::inherited_raise(declared(certified), declared(held.stale_work_bound())) else {
        return Ok(None);
    };
    Ok(match FounderEdit::RaiseStaleWorkBound(bound).apply(held)? {
        FounderEditOutcome::Raised(raised) => Some(raised),
        FounderEditOutcome::Lowered | FounderEditOutcome::Unchanged => None,
    })
}

fn founder_undeclared() -> Anomaly {
    Anomaly::from_code(Kind::NotFound(NotFoundKind::FounderUndeclared).code(), "The founder has no committed declaration entry")
}

fn integrity(message: &'static str) -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::FounderAuthorityIntegrity).code(), message)
}

fn register_error(error: Anomaly) -> Anomaly {
    if error.code.is_one_of(&[rtdb_store::errors::CODEC, rtdb_store::errors::FORMAT_UNSUPPORTED]) {
        return integrity("The committed founder register format is invalid");
    }
    error
}

fn unavailable(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_store::errors::STORE, message)
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use rtdb_blob::{StorageRoot, faulty::Faulty, memory::MemoryBlobStore};
    use rtdb_effects::deterministic::{CallFault, CallRule, DeterministicEffects, FaultPlan, Occurrence, ProcessIdentity, Seed};
    use rtdb_identity::{NodeSubject, PoolAddress, SubjectCodec, local::LocalAuthority};
    use rtdb_store::register::RegisterStore;
    use rtdb_value::{error::{OutcomeEffect, Retry}};
    use rtdb_domain::{names::NodeId};
    use uuid::Uuid;

    use super::*;
    use crate::receipt_watermark::advance_after_write;

    async fn control_identity(effects: &DeterministicEffects) -> NodeIdentity {
        let ports = effects.effects();
        let wall = ports.wall();
        let authority = LocalAuthority::new(Arc::clone(wall), Duration::from_secs(60), UrnSubjectCodec::logkeeper()).unwrap();
        let subject = NodeSubject::member(NodeId::new(Uuid::from_u128(1)).unwrap(), PoolAddress::control("c1").unwrap());
        NodeIdentity::obtain(&authority.caller(subject), authority.trust(), wall.now().to_system_time().unwrap()).await.unwrap()
    }

    #[test]
    fn founder_opening_accepts_the_control_certificate_subject_declared_by_issuance() {
        let effects = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        effects.block_on(async {
            let ports = effects.effects();
            let wall = ports.wall();
            let node = NodeId::new(Uuid::from_u128(1)).unwrap();
            let subject = NodeSubject::member(node, PoolAddress::control("c1").unwrap());
            let names = UrnSubjectCodec::logkeeper().encode(&subject);
            for name in [
                format!("urn:logkeeper:node:{}", node.as_uuid().hyphenated()),
                "urn:logkeeper:cluster:c1".to_owned(),
                "urn:logkeeper:group:control".to_owned(),
            ] {
                assert!(names.contains(&name), "{name} is missing from {names:?}");
            }
            let issuer = LocalAuthority::new(
                Arc::clone(wall), Duration::from_secs(60), UrnSubjectCodec::logkeeper(),
            ).unwrap();
            let control = NodeIdentity::obtain(
                &issuer.caller(subject), issuer.trust(), wall.now().to_system_time().unwrap(),
            ).await.unwrap();
            let records = ControlRecords::on(RegisterStore::in_memory());
            let cell = Cell::new("c1");
            let founder = Db(Uuid::from_u128(2));
            let pool = Pool::new("commissioning");
            records.create_founder_authority(&cell, founder, &pool, StaleWorkBound::Undeclared, &control).await.unwrap();
            assert_eq!(records.founder_authority(&cell, founder).await.unwrap().founder(), *founder.0.as_bytes());
        });
    }

    #[test]
    fn founder_trust_uses_the_committed_rotation_before_configuration_reloads() {
        let effects = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        effects.block_on(async {
            let ports = effects.effects();
            let wall = ports.wall();
            let old = LocalAuthority::new(Arc::clone(wall), Duration::from_secs(60), UrnSubjectCodec::logkeeper()).unwrap();
            let new = LocalAuthority::new(Arc::clone(wall), Duration::from_secs(60), UrnSubjectCodec::logkeeper()).unwrap();
            let roots = [old.root().clone(), new.root().clone()];
            let configured = Trust::new(&roots, Arc::new(UrnSubjectCodec::logkeeper())).unwrap();
            let subject = NodeSubject::member(NodeId::new(Uuid::from_u128(1)).unwrap(), PoolAddress::control("c1").unwrap());
            let now = wall.now().to_system_time().unwrap();
            let old_control = NodeIdentity::obtain(&old.caller(subject.clone()), configured.clone(), now).await.unwrap();
            let new_control = NodeIdentity::obtain(&new.caller(subject), configured, now).await.unwrap();
            let records = ControlRecords::on(RegisterStore::in_memory());
            let cell = Cell::new("c1");
            let pool = Pool::new("commissioning");
            let [first, second] = [2, 3].map(|id| Db(Uuid::from_u128(id)));
            records.create_founder_authority(&cell, first, &pool, StaleWorkBound::Undeclared, &old_control).await.unwrap();

            let rotated = records.rotate_founder_trust(
                &cell, NonZeroU64::MIN, vec![new.root().as_ref().to_vec()], &old_control,
            ).await.unwrap();
            assert_eq!(old_control.trust().anchors(), &roots);
            assert_eq!(new_control.trust().anchors(), &roots);
            assert!(records.create_founder_authority(&cell, second, &pool, StaleWorkBound::Undeclared, &old_control).await.unwrap_err()
                .is(&Kind::Incorrect(IncorrectKind::FounderAuthorityIntegrity)));
            records.create_founder_authority(&cell, second, &pool, StaleWorkBound::Undeclared, &new_control).await.unwrap();
            assert_eq!(records.read_founder(&cell, second).await.unwrap().value.authority.trust_revision, rotated);
            assert_eq!(records.founder_authority(&cell, first).await.unwrap().founder(), *first.0.as_bytes());
            assert_eq!(records.founder_authority(&cell, second).await.unwrap().founder(), *second.0.as_bytes());
        });
    }

    #[test]
    fn founder_authority_requires_a_trusted_control_certificate_for_the_signing_key() {
        let effects = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        effects.block_on(async {
            let control = control_identity(&effects).await;
            let foreign_control = control_identity(&effects).await;
            let cell = Cell::new("c1");
            let founder = Db(Uuid::from_u128(2));
            let records = ControlRecords::on(RegisterStore::in_memory());
            let trust = records.commission_founder_trust(&cell, &control).await.unwrap();
            let foreign_records = ControlRecords::on(RegisterStore::in_memory());
            let foreign = foreign_records.commission_founder_trust(&cell, &foreign_control).await.unwrap();
            let value = FounderAuthority::birth(CellName::try_from("c1".to_owned()).unwrap(), *founder.0.as_bytes(), StaleWorkBound::Undeclared).unwrap();
            let signed = SignedFounder::sign(&value, trust.current().unwrap(), &control).unwrap();
            assert_eq!(signed.verify(&cell, founder, &trust).unwrap(), value);
            assert!(signed.verify(&cell, founder, &foreign).is_err());
            assert!(signed.verify(&cell, Db(Uuid::from_u128(3)), &trust).is_err());

            let mut substituted_key = signed;
            let other_signer = foreign_control.signer();
            substituted_key.signer_spki = other_signer.spki();
            substituted_key.control_signature = other_signer
                .sign(&signing_bytes(&substituted_key.canonical_body, substituted_key.trust_revision)).unwrap();
            let error = substituted_key.verify(&cell, founder, &trust).unwrap_err();
            assert!(error.is(&Kind::Incorrect(IncorrectKind::FounderAuthorityIntegrity)));
            assert_eq!(error.retry(), Retry::Never);
            assert_eq!(error.effect(), OutcomeEffect::NotApplied);
        });
    }

    #[test]
    fn founder_trust_rotation_preserves_historical_openings_and_requires_the_recorded_successor() {
        let effects = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        effects.block_on(async {
            let old = control_identity(&effects).await;
            let new = control_identity(&effects).await;
            let records = ControlRecords::on(RegisterStore::in_memory());
            let cell = Cell::new("c1");
            let [founder, other] = [2, 3].map(|id| Db(Uuid::from_u128(id)));
            let pool = Pool::new("commissioning");
            records.create_founder_authority(&cell, founder, &pool, StaleWorkBound::Undeclared, &old).await.unwrap();
            let first_key = ReceiptKey { issued_at_millis: 100, principal: "operator".into(), key: "old".into() };
            let first_raise = FounderRaise { expected_revision: NonZeroU64::MIN, bound_micros: 10 };
            let first = records.raise_stale_work_bound(&cell, founder, first_raise, &first_key, 101, 1000, &old).await.unwrap();

            let error = records.create_founder_authority(&cell, other, &pool, StaleWorkBound::Undeclared, &new).await.unwrap_err();
            assert!(error.is(&Kind::Incorrect(IncorrectKind::FounderAuthorityIntegrity)));
            assert!(records.founder_authority(&cell, other).await.unwrap_err().is(&Kind::NotFound(NotFoundKind::FounderUndeclared)));

            // A statement that a region is destroyed is read for good, so the rotation leaves it readable too.
            let statement = async |control: &NodeIdentity| records.sign_destroyed_region(&cell, DestroyedRegion {
                source_cell: "lost".into(), loss: Uuid::from_u128(9), replacement_cell: "c1".into(), statement: "Closed.".into(),
                holds: rtdb_lineage::lineage_secrets::RegionHoldDecision::Released { statement: [9; 32] },
                carried_from: None,
            }, control).await;
            let check = ControlStatementCheck::new(records.clone(), cell.clone());
            let before = statement(&old).await.unwrap();
            assert!(statement(&new).await.is_err(), "the trust history does not name this Control yet");

            let roots: Vec<_> = new.trust().anchors().iter().map(|anchor| anchor.as_ref().to_vec()).collect();
            let rotated = records.rotate_founder_trust(&cell, NonZeroU64::MIN, roots.clone(), &old).await.unwrap();
            assert_eq!(rotated.get(), 2);
            check.verify(&before).await.unwrap();
            check.verify(&statement(&new).await.unwrap()).await.unwrap();
            assert!(statement(&old).await.is_err());
            let mut promoted = before.clone();
            promoted.control.trust_revision = rotated;
            assert!(check.verify(&promoted).await.is_err(), "the later revision did not certify the old Control");
            assert_eq!(records.rotate_founder_trust(&cell, NonZeroU64::MIN, roots.clone(), &old).await.unwrap(), rotated);
            assert_eq!(records.rotate_founder_trust(&cell, NonZeroU64::MIN, roots, &new).await.unwrap(), rotated);
            assert_eq!(records.founder_authority(&cell, founder).await.unwrap(), first);

            let second_key = ReceiptKey { issued_at_millis: 101, key: "new".into(), ..first_key.clone() };
            let second_raise = FounderRaise { expected_revision: first.entry_revision(), bound_micros: 20 };
            let stale = records.raise_stale_work_bound(&cell, founder, second_raise, &second_key, 102, 1000, &old).await.unwrap_err();
            assert!(stale.is(&Kind::Incorrect(IncorrectKind::FounderAuthorityIntegrity)));
            let second = records.raise_stale_work_bound(&cell, founder, second_raise, &second_key, 102, 1000, &new).await.unwrap();
            assert_eq!(second.entry_revision().get(), 3);
            let stored = records.read_founder(&cell, founder).await.unwrap().value;
            assert_eq!(stored.authority.trust_revision, rotated);
            assert_eq!(stored.decisions[0].decided_at, NonZeroU64::MIN);
            assert_eq!(stored.decisions[1].decided_at, first.entry_revision());
            assert_eq!(records.raise_stale_work_bound(&cell, founder, first_raise, &first_key, 103, 1000, &new).await.unwrap(), first);
        });
    }

    /// The founder trust rotates after a write signed its entry and before that entry lands. The write never answered,
    /// and its retry signs the entry under the revision it stands over.
    #[test]
    fn a_founder_entry_that_lands_after_a_trust_rotation_is_signed_again_before_its_act_answers() {
        let effects = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        effects.block_on(async {
            let old = control_identity(&effects).await;
            let new = control_identity(&effects).await;
            let records = ControlRecords::on(RegisterStore::in_memory());
            let cell = Cell::new("c1");
            let [founder, late] = [2, 3].map(|id| Db(Uuid::from_u128(id)));
            let pool = Pool::new("commissioning");
            let undeclared = StaleWorkBound::Undeclared;
            records.create_founder_authority(&cell, founder, &pool, undeclared, &old).await.unwrap();
            let retry = ReceiptKey { issued_at_millis: 100, principal: "operator".into(), key: "raise".into() };
            let request = FounderRaise { expected_revision: NonZeroU64::MIN, bound_micros: 10 };
            let raised = records.raise_stale_work_bound(&cell, founder, request, &retry, 101, 1000, &old).await.unwrap();

            // Both entries as their writes left them: the raise crashed before it settled, and the birth had only signed.
            let register = records.founders();
            let raise_key = register.key(cell.as_str(), &[&founder.to_string()]).unwrap();
            let mut unsettled = register.read(&raise_key).await.unwrap().unwrap();
            assert!(unsettled.value.settled);
            unsettled.value.settled = false;
            register.cas(Expected::held(&unsettled.tag), &unsettled.value).await.unwrap().applied().unwrap();
            let trust = records.require_founder_trust(&cell).await.unwrap();
            let value = FounderAuthority::birth(CellName::try_from("c1".to_owned()).unwrap(), *late.0.as_bytes(), undeclared).unwrap();
            let signed = FounderRegister {
                authority: SignedFounder::sign(&value, trust.current().unwrap(), &old).unwrap(),
                settled: false, receipt_pool: pool.clone(), decisions: Vec::new(),
            };
            let roots = new.trust().anchors().iter().map(|anchor| anchor.as_ref().to_vec()).collect();
            let rotated = records.rotate_founder_trust(&cell, NonZeroU64::MIN, roots, &old).await.unwrap();
            let late_key = register.key(cell.as_str(), &[&late.to_string()]).unwrap();
            register.create(&late_key, &signed).await.unwrap().applied().unwrap();

            // The entry stands, so the refusal says that the act may have applied.
            let unsettled = Kind::Unavailable(rtdb_value::error::UnavailableKind::OutcomeUnknown);
            assert!(records.create_founder_authority(&cell, late, &pool, undeclared, &old).await.unwrap_err().is(&unsettled));
            records.create_founder_authority(&cell, late, &pool, undeclared, &new).await.unwrap();
            assert!(records.raise_stale_work_bound(&cell, founder, request, &retry, 102, 1000, &old).await.unwrap_err().is(&unsettled));
            assert_eq!(records.raise_stale_work_bound(&cell, founder, request, &retry, 102, 1000, &new).await.unwrap(), raised);
            for db in [founder, late] {
                let stored = records.read_founder(&cell, db).await.unwrap().value;
                assert!(stored.settled);
                assert_eq!(stored.authority.trust_revision, rotated);
            }
            // A settled entry keeps its signature, so a repeated act needs no certified Control.
            records.create_founder_authority(&cell, late, &pool, undeclared, &old).await.unwrap();
        });
    }

    #[test]
    fn a_loss_successor_reads_the_live_founder_bound_after_its_parent_is_disposed() {
        let effects = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        let (opened, _) = MemoryBlobStore::new("founder-inheritance")
            .open_with_retirement(&StorageRoot::root()).unwrap();
        let records = ControlRecords::new(opened.registers);
        effects.block_on(async {
            let identity = control_identity(&effects).await;
            let [founder, child, successor] = [2, 3, 4].map(|id| Db(Uuid::from_u128(id)));
            let cell = Cell::new("c1");
            let pool = Pool::new("commissioning");
            let domain = rtdb_unit_store::memory::units();
            let initial = StaleWorkBound::Declared(5);
            records.create_founder_authority(&cell, founder, &pool, initial, &identity).await.unwrap();
            lineage_secrets::write_birth(&domain, founder.0, founder.0).await.unwrap();
            lineage_secrets::write_birth(&domain, child.0, founder.0).await.unwrap();
            lineage_secrets::write_birth(&domain, successor.0, child.0).await.unwrap();
            let mut successor_birth = crate::records::NamedRecord::at_birth(None, Some(rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap()));
            successor_birth.succeeds = Some(child);
            records.create_named(&cell, successor, &successor_birth).await.unwrap();

            let retry = ReceiptKey { issued_at_millis: 100, principal: "operator".into(), key: "raise".into() };
            let request = FounderRaise { expected_revision: NonZeroU64::MIN, bound_micros: 10 };
            let not_a_founder = Kind::Incorrect(IncorrectKind::NotAFounder);
            assert!(records.founder_authority(&cell, successor).await.unwrap_err().is(&not_a_founder));
            let rejected = records.raise_stale_work_bound(&cell, successor, request, &retry, 102, 1_000, &identity)
                .await.unwrap_err();
            assert!(rejected.is(&not_a_founder));
            assert_eq!(rejected.retry(), Retry::Never);
            assert_eq!(rejected.effect(), OutcomeEffect::NotApplied);
            assert!(records.create_founder_authority(&cell, successor, &pool, initial, &identity).await
                .unwrap_err().is(&not_a_founder));

            let read = |member| records.member_founder_authority(&cell, &domain, member);
            let inherited = read(child).await.unwrap();
            assert_eq!(inherited.founder(), *founder.0.as_bytes());
            assert_eq!(inherited.stale_work_bound(), initial);
            assert_eq!(inherited.entry_revision(), NonZeroU64::MIN);

            lineage_secrets::forget_birth(&domain, child.0).await.unwrap();
            assert!(read(child).await.is_err());
            let raised = records.raise_stale_work_bound(&cell, founder, request, &retry, 102, 1_000, &identity).await.unwrap();
            records.create_founder_authority(&cell, founder, &pool, initial, &identity).await.unwrap();
            assert_eq!(read(successor).await.unwrap(), raised);
            assert_eq!(raised.stale_work_bound(), StaleWorkBound::Declared(10));
        });
    }

    #[test]
    fn a_disposal_takes_the_seed_of_the_birth_and_leaves_the_founder_bound() {
        let effects = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        let (opened, _) = MemoryBlobStore::new("founder-seed").open_with_retirement(&StorageRoot::root()).unwrap();
        let records = ControlRecords::new(opened.registers);
        effects.block_on(async {
            let identity = control_identity(&effects).await;
            let (cell, pool, db) = (Cell::new("c1"), Pool::new("commissioning"), Db(Uuid::from_u128(5)));
            let bound = StaleWorkBound::Declared(5);
            records.create_founder_authority(&cell, db, &pool, bound, &identity).await.unwrap();
            let seed = records.open_founder_birth(&cell, db, &pool).await.unwrap().birth_seed().unwrap();
            records.create_founder_authority(&cell, db, &pool, bound, &identity).await.unwrap();
            assert_eq!(records.open_founder_birth(&cell, db, &pool).await.unwrap().birth_seed().unwrap(), seed, "a repeat draws no other");

            let mut birth = crate::records::NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap());
            birth.audience_seed = Some(seed);
            records.create_named(&cell, db, &birth).await.unwrap();
            let read = records.named(&cell, db).await.unwrap().unwrap().tag;
            assert!(records.forget_named_at(&cell, db, Some(&read)).await.unwrap());
            assert_eq!(records.open_founder_birth(&cell, db, &pool).await.unwrap().birth_seed().unwrap_err().code, crate::errors::PLANNED_ENDED);
            assert_eq!(records.founder_authority(&cell, db).await.unwrap().stale_work_bound(), bound);
        });
    }

    #[test]
    fn an_inherited_family_reads_and_raises_its_founder_bound_in_the_partner_cell() {
        let effects = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        let (opened, _) = MemoryBlobStore::new("founder-inherited")
            .open_with_retirement(&StorageRoot::root()).unwrap();
        let records = ControlRecords::new(opened.registers);
        effects.block_on(async {
            let identity = control_identity(&effects).await;
            // The founder lived in the lost Cell; only its replacement member is named here.
            let [founder, replacement] = [2, 20].map(|id| Db(Uuid::from_u128(id)));
            let cell = Cell::new("c1");
            let pool = Pool::new("partner");
            let domain = rtdb_unit_store::memory::units();
            let region = lineage_secrets::ReplacedRegion::new("east-cell", Uuid::from_u128(0xe1), "east", rtdb_value::timestamp::Timestamp(17), rtdb_value::timestamp::Timestamp(17)).unwrap();
            let region = lineage_secrets::ReplacedRegions::default().followed_by(region).unwrap();
            lineage_secrets::inherit_birth(&domain, replacement.0, founder.0, &region).await.unwrap();
            let mut birth = crate::records::NamedRecord::at_birth(None, Some(rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap()));
            birth.succeeds = Some(Db(Uuid::from_u128(1)));
            records.create_named(&cell, replacement, &birth).await.unwrap();
            assert!(records.member_founder_authority(&cell, &domain, replacement).await.unwrap_err()
                .is(&Kind::NotFound(NotFoundKind::FounderUndeclared)));

            let certified = StaleWorkBound::Declared(5);
            let inherited = records.inherit_founder_authority(&cell, founder, &pool, certified, &identity).await.unwrap();
            assert_eq!(inherited.stale_work_bound(), certified);
            assert_eq!(inherited.entry_revision(), NonZeroU64::MIN);
            assert_eq!(records.inherit_founder_authority(&cell, founder, &pool, certified, &identity).await.unwrap(), inherited);
            assert_eq!(records.member_founder_authority(&cell, &domain, replacement).await.unwrap(), inherited);
            assert_eq!(records.founder_authority(&cell, founder).await.unwrap(), inherited);

            let retry = ReceiptKey { issued_at_millis: 100, principal: "operator".into(), key: "raise".into() };
            let request = FounderRaise { expected_revision: NonZeroU64::MIN, bound_micros: 10 };
            let raised = records.raise_stale_work_bound(&cell, founder, request, &retry, 102, 1_000, &identity).await.unwrap();
            assert_eq!(raised.stale_work_bound(), StaleWorkBound::Declared(10));
            // A sibling import certified at a lower bound never lowers the held entry, and a higher one raises it.
            assert_eq!(records.inherit_founder_authority(&cell, founder, &pool, certified, &identity).await.unwrap(), raised);
            let higher = records.inherit_founder_authority(&cell, founder, &Pool::new("other"), StaleWorkBound::Declared(20), &identity)
                .await.unwrap();
            assert_eq!(higher.stale_work_bound(), StaleWorkBound::Declared(20));
            assert_eq!(records.member_founder_authority(&cell, &domain, replacement).await.unwrap(), higher);

            let not_a_founder = Kind::Incorrect(IncorrectKind::NotAFounder);
            assert!(records.inherit_founder_authority(&cell, replacement, &pool, certified, &identity).await
                .unwrap_err().is(&not_a_founder));
        });
    }

    #[test]
    fn a_founder_raise_returns_its_installed_outcome_when_the_watermark_overtakes_its_cas() {
        let effects = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        let blob = MemoryBlobStore::new("founder-watermark-race");
        let (opened, _) = blob.open_with_retirement(&StorageRoot::root()).unwrap();
        let plain = ControlRecords::new(opened.registers);
        effects.block_on(async {
            let identity = control_identity(&effects).await;
            let cell = Cell::new("c1");
            let founder = Db(Uuid::from_u128(2));
            let pool = Pool::new("commissioning");
            plain.create_founder_authority(&cell, founder, &pool, StaleWorkBound::Undeclared, &identity).await.unwrap();

            let retry = ReceiptKey { issued_at_millis: 100, principal: "operator".into(), key: "raise".into() };
            let request = FounderRaise { expected_revision: NonZeroU64::MIN, bound_micros: 10 };
            let register = plain.founders().key(cell.as_str(), &[&founder.to_string()]).unwrap();
            let records = advance_after_write(&blob, &register, pool.clone(), retry.issued_at_millis);
            let raised = records.raise_stale_work_bound(&cell, founder, request, &retry, 102, 1_000, &identity).await.unwrap();

            assert_eq!(raised.stale_work_bound(), StaleWorkBound::Declared(10));
            assert_eq!(raised.entry_revision().get(), 2);
            assert_eq!(plain.founder_authority(&cell, founder).await.unwrap(), raised);
            assert_eq!(plain.founder_receipt_watermark(&pool).await.unwrap(), retry.issued_at_millis);
            let error = records.raise_stale_work_bound(&cell, founder, request, &retry, 103, 1_000, &identity).await.unwrap_err();
            assert_eq!(error.code, crate::errors::RECEIPT_EXPIRED);
            assert_eq!(error.effect(), OutcomeEffect::MayHaveApplied);
            assert_eq!(error.retry(), Retry::ResolveFirst);
        });
    }

    #[test]
    fn a_founder_retry_recovers_the_first_raise_after_lost_ack_and_a_second_raise() {
        let faults = FaultPlan::empty().with_call_rule(CallRule {
            process: None,
            domain: "blob".into(),
            operation: Some("replace".into()),
            detail: None,
            // The birth's settlement is the first replacement.
            occurrence: Occurrence::At(1),
            fault: CallFault::LoseAck,
        });
        let effects = DeterministicEffects::new(Seed(1), faults).unwrap();
        let (opened, _) = MemoryBlobStore::new("founder-authority")
            .open_decorated(&StorageRoot::root(), |inner| {
                Arc::new(Faulty::new(inner, effects.consultation(), ProcessIdentity::new("control")))
            }).unwrap();
        let records = ControlRecords::on(RegisterStore::new(opened.registers));
        effects.block_on(async {
            let identity = control_identity(&effects).await;
            let cell = Cell::new("c1");
            let founder = Db(Uuid::from_u128(2));
            let pool = Pool::new("commissioning");
            records.create_founder_authority(&cell, founder, &pool, StaleWorkBound::Undeclared, &identity).await.unwrap();

            let retry = ReceiptKey { issued_at_millis: 100, principal: "operator".into(), key: "first".into() };
            let first = FounderRaise { expected_revision: NonZeroU64::MIN, bound_micros: 10 };
            let raise = |key, request| records.raise_stale_work_bound(&cell, founder, request, key, 102, 1_000, &identity);
            let lost = raise(&retry, first).await.unwrap_err();
            assert_eq!(lost.kind, rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::OutcomeUnknown));
            assert_eq!(lost.effect(), OutcomeEffect::MayHaveApplied);
            let original = records.founder_authority(&cell, founder).await.unwrap();
            assert_eq!(original.stale_work_bound(), StaleWorkBound::Declared(10));

            let second_key = ReceiptKey { issued_at_millis: 101, key: "second".into(), ..retry.clone() };
            let second = FounderRaise { expected_revision: original.entry_revision(), bound_micros: 20 };
            let latest = raise(&second_key, second).await.unwrap();
            assert_eq!(latest.stale_work_bound(), StaleWorkBound::Declared(20));
            assert_eq!(latest.entry_revision().get(), 3);

            records.advance_receipt_watermark(&Pool::new("another-pool"), retry.issued_at_millis).await.unwrap();
            assert_eq!(raise(&retry, first).await.unwrap(), original);
            assert_eq!(raise(&retry, second).await.unwrap_err().code, crate::errors::RETRY_CONFLICT);
            assert_eq!(records.founder_authority(&cell, founder).await.unwrap(), latest);

            records.advance_receipt_watermark(&pool, retry.issued_at_millis).await.unwrap();
            assert_eq!(raise(&retry, first).await.unwrap_err().code, crate::errors::RECEIPT_EXPIRED);
            let equal_key = ReceiptKey { issued_at_millis: 102, key: "equal".into(), ..retry.clone() };
            let equal = FounderRaise { expected_revision: latest.entry_revision(), bound_micros: 20 };
            assert_eq!(raise(&equal_key, equal).await.unwrap(), latest);
            assert_eq!(raise(&second_key, second).await.unwrap(), latest);

            let register = records.founders();
            let key = register.key(cell.as_str(), &[&founder.to_string()]).unwrap();
            let retained = register.read(&key).await.unwrap().unwrap().value.decisions;
            assert!(retained.iter().map(|decision| &decision.key).eq([&second_key, &equal_key]));
        });
    }

    #[test]
    fn lowering_a_declared_bound_replays_its_typed_refusal_after_a_later_raise() {
        let effects = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        let (opened, _) = MemoryBlobStore::new("founder-lowering")
            .open_with_retirement(&StorageRoot::root()).unwrap();
        let records = ControlRecords::new(opened.registers);
        effects.block_on(async {
            let control = control_identity(&effects).await;
            let cell = Cell::new("c1");
            let founder = Db(Uuid::from_u128(2));
            let pool = Pool::new("commissioning");
            records.create_founder_authority(&cell, founder, &pool, StaleWorkBound::Undeclared, &control).await.unwrap();

            let raise = |key: &'static str, expected_revision, bound_micros| {
                let receipt = ReceiptKey { issued_at_millis: 100, principal: "operator".into(), key: key.into() };
                let request = FounderRaise { expected_revision, bound_micros };
                let records = &records;
                let cell = &cell;
                let control = &control;
                async move {
                    records.raise_stale_work_bound(cell, founder, request, &receipt, 102, 1_000, control).await
                }
            };
            let initial = raise("declare", NonZeroU64::MIN, 20).await.unwrap();
            let refuse = || raise("lower", initial.entry_revision(), 10);
            let lowered = refuse().await.unwrap_err();
            assert_eq!((lowered.code.clone(), lowered.remedy()),
                (crate::errors::STALE_WORK_BOUND_LOWERED, Some(rtdb_value::error::Remedy::BoundLowered)));
            assert_eq!(records.founder_authority(&cell, founder).await.unwrap(), initial);

            let latest = raise("higher", initial.entry_revision(), 30).await.unwrap();
            assert_eq!(refuse().await.unwrap_err().code, crate::errors::STALE_WORK_BOUND_LOWERED);
            assert_eq!(records.founder_authority(&cell, founder).await.unwrap(), latest);
        });
    }
}
