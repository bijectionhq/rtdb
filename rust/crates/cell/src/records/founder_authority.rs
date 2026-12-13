//! The signed per-founder authority, outside the replayable database roots.

use std::num::NonZeroU64;

use rtdb_identity::NodeIdentity;
use rtdb_tx::founder_authority::{FounderAuthority, FounderEdit, signing_bytes};
use rtdb_value::{error::{ConflictKind, Kind}, names::CellName};
use serde::{Deserialize, Serialize};

use super::{Anomaly, CasOutcome, Cell, ControlFamily, ControlRecords, DEFAULT_CAS_BUDGET, Db, Register, Result, UpdateOutcome};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SignedFounder {
    canonical_body: Vec<u8>,
    control_signature: Vec<u8>,
    control_certificate_chain: Vec<Vec<u8>>,
    signer_spki: Vec<u8>,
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
        })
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

    pub(crate) async fn create_founder_authority(
        &self, cell: &Cell, db: Db, control: &NodeIdentity,
    ) -> Result<()> {
        let register = self.founders();
        let key = register.key(cell.as_str(), &[&db.to_string()])?;
        if let Some(record) = register.read(&key).await? {
            record.value.verify(cell, db)?;
            return Ok(());
        }
        let value = FounderAuthority::birth(CellName::try_from(cell.as_str().to_owned())?, *db.0.as_bytes())?;
        let signed = SignedFounder::sign(&value, control)?;
        if let CasOutcome::Conflict = register.create(&key, &signed).await? {
            let existing = register.read(&key).await?.ok_or_else(|| unavailable("The founder authority disappeared after its create"))?;
            existing.value.verify(cell, db)?;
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
            next.map(|next| SignedFounder::sign(&next, control)).transpose()
        }).await?;
        match outcome {
            UpdateOutcome::Applied(record) | UpdateOutcome::Unchanged(Some(record)) => record.value.verify(cell, db),
            UpdateOutcome::Unchanged(None) | UpdateOutcome::Contended =>
                Err(unavailable("Unable to settle the founder entry replacement")),
        }
    }
}

fn unavailable(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_store::errors::STORE, message)
}
