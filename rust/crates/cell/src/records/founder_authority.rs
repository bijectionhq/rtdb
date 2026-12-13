//! The signed per-founder authority, outside the replayable database roots.

mod rotation;

pub(crate) use rotation::{IssuerRotation, RotationProgress};

use std::num::NonZeroU64;

use rtdb_identity::NodeIdentity;
use rtdb_tx::founder_authority::{FounderAuthority, FounderEdit, FounderOpening, signing_bytes};
use rtdb_value::{error::{ConflictKind, Kind}, hash::Digest, names::CellName};
use serde::{Deserialize, Serialize};

use super::{Anomaly, CasOutcome, Cell, ControlFamily, ControlRecords, DEFAULT_CAS_BUDGET, Db, Register, Result, UpdateOutcome};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SignedFounder {
    canonical_body: Vec<u8>,
    control_signature: Vec<u8>,
    control_certificate_chain: Vec<Vec<u8>>,
    signer_spki: Vec<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    issuer_rotation: Option<rotation::RotationSlot>,
}

impl SignedFounder {
    fn sign(value: &FounderAuthority, control: &NodeIdentity) -> Result<Self> {
        let scope = control.scope();
        if !scope.is_control() || &scope.cell != value.cell() || control.role() != rtdb_identity::PoolRole::Member {
            return Err(Anomaly::from_code(crate::errors::CONTROL_POOL, "Founder authority requires the same cell's Control identity"));
        }
        let signer = control.signer();
        let canonical_body = value.canonical_body();
        Ok(Self {
            control_signature: signer.sign(&signing_bytes(&canonical_body))?,
            control_certificate_chain: control.chain().iter().map(|der| der.as_ref().to_vec()).collect(),
            signer_spki: signer.spki(),
            canonical_body,
            issuer_rotation: None,
        })
    }

    fn resign(&self, value: &FounderAuthority, control: &NodeIdentity) -> Result<Self> {
        Ok(Self { issuer_rotation: self.issuer_rotation.clone(), ..Self::sign(value, control)? })
    }

    fn verify(&self, cell: &Cell, db: Db) -> Result<FounderAuthority> {
        let key = rtdb_crypto::PublicKey::from_spki(&self.signer_spki)?;
        if self.control_certificate_chain.is_empty()
            || !key.verify_der_signature(&signing_bytes(&self.canonical_body), &self.control_signature)
        {
            return Err(unavailable("Unable to verify the Control-signed founder entry"));
        }
        let value = FounderAuthority::from_canonical_body(&self.canonical_body)?;
        if value.cell().as_str() != cell.as_str() || value.founder() != *db.0.as_bytes() {
            return Err(unavailable("The signed founder entry disagrees with its authenticated register key"));
        }
        Ok(value)
    }
}

impl ControlRecords {
    fn founders(&self) -> Register<SignedFounder> {
        self.store().family(ControlFamily::FounderAuthority.declaration())
    }

    pub(crate) async fn founder_authority(&self, cell: &Cell, db: Db) -> Result<FounderOpening> {
        let register = self.founders();
        let key = register.key(cell.as_str(), &[&db.to_string()])?;
        let signed = register.read(&key).await?.ok_or_else(|| unavailable("The founder entry is unavailable"))?.value;
        signed.verify(cell, db)?;
        let leaf = signed.control_certificate_chain.first().ok_or_else(|| unavailable("The founder entry has no Control certificate"))?;
        if rtdb_crypto::PublicKey::from_x509_der(leaf)?.spki() != signed.signer_spki.as_slice() {
            return Err(unavailable("The founder certificate differs from the register signing key"));
        }
        FounderOpening::verify(&signed.canonical_body, signed.control_signature, signed.control_certificate_chain)
    }

    pub(crate) async fn create_founder_authority(
        &self, cell: &Cell, db: Db, issuer: Option<Digest>, control: &NodeIdentity,
    ) -> Result<()> {
        let register = self.founders();
        let key = register.key(cell.as_str(), &[&db.to_string()])?;
        if let Some(record) = register.read(&key).await? {
            return require_birth(&record.value, cell, db, issuer);
        }
        let value = FounderAuthority::birth(CellName::try_from(cell.as_str().to_owned())?, *db.0.as_bytes(), issuer)?;
        let signed = SignedFounder::sign(&value, control)?;
        if let CasOutcome::Conflict = register.create(&key, &signed).await? {
            let existing = register.read(&key).await?.ok_or_else(|| unavailable("The founder authority disappeared after its create"))?;
            require_birth(&existing.value, cell, db, issuer)?;
        }
        Ok(())
    }

    /// Performs one admitted lifecycle edit. The lifecycle receipt must settle an ambiguous result before retrying it.
    pub(crate) async fn edit_founder_authority(
        &self, cell: &Cell, db: Db, expected_entry_revision: NonZeroU64, edit: FounderEdit, control: &NodeIdentity,
    ) -> Result<FounderAuthority> {
        let register = self.founders();
        let key = register.key(cell.as_str(), &[&db.to_string()])?;
        let mut observed: Option<FounderAuthority> = None;
        let outcome = register.cas_update(&key, DEFAULT_CAS_BUDGET, |signed| {
            let signed = signed.ok_or_else(|| unavailable("The founder entry is unavailable"))?;
            let current = signed.verify(cell, db)?;
            let revision = current.entry_revision();
            match observed {
                None if revision != expected_entry_revision => {
                    return Err(Anomaly::from_code(Kind::Conflict(ConflictKind::OptimisticConflict).code(),
                        "The founder entry no longer has the expected revision"));
                }
                Some(ref previous) if revision < previous.entry_revision()
                    || (revision == previous.entry_revision() && &current != previous) =>
                {
                    return Err(unavailable("The founder entry regressed or equivocated during replacement"));
                }
                _ => {}
            }
            let next = edit.apply(&current)?;
            observed = Some(current);
            next.map(|next| signed.resign(&next, control)).transpose()
        }).await?;
        match outcome {
            UpdateOutcome::Applied(record) | UpdateOutcome::Unchanged(Some(record)) => record.value.verify(cell, db),
            UpdateOutcome::Unchanged(None) | UpdateOutcome::Contended =>
                Err(unavailable("Unable to settle the founder entry replacement")),
        }
    }
}

fn require_birth(opening: &SignedFounder, cell: &Cell, db: Db, issuer: Option<Digest>) -> Result<()> {
    let authority = opening.verify(cell, db)?;
    if authority.entry_revision().get() == 1 && authority.term().map(|term| term.principal) != issuer {
        return Err(unavailable("The founder entry disagrees with the admitted birth designation"));
    }
    Ok(())
}

fn unavailable(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_store::errors::STORE, message)
}

#[async_trait::async_trait]
impl rtdb_writer::FounderAuthorityReader for ControlRecords {
    async fn read_founder_authority(&self, cell: &Cell, founder: Db) -> Result<FounderOpening> {
        self.founder_authority(cell, founder).await
    }
}
