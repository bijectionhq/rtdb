//! The replacement Cell's production [`ReplacementHistory`].
//!
//! A replacement is born once per source, under this Cell's fresh lineage and keys, as the
//! `SucceedsLoss { lost: source, start: At(point) }` successor at the certified cut.
//! Its birth facts come only from the checked image, renamed into this Cell's realm ([`ImageBirth::rebased`]).
//! The born replacement has no Control birth record, so no route, attachment or capability reaches it, until
//! [`ReplacementHistory::admit`] records one from the facts its birth fixed.

use std::sync::Arc;

use async_trait::async_trait;
use rtdb_cell_records::records::{ControlFamily, ControlRecords, DatabaseClass, NamedRecord};
use rtdb_database::attached::TenantAccess;
use rtdb_domain::names::CellName;
use rtdb_keys::family_head::recovery::{
    cell::DeclaredLossBirth,
    image::{ImageAccess, ImageClass},
};
use rtdb_store::register::{CasOutcome, Cell, Db, Register, RegisterKey, RegisterStore};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{
    error::{Anomaly, ConflictKind, Kind, Result},
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::installer::{ReplacementBirth, ReplacementHistory};

/// The replacement's storage plane: projects checked history into a catalog the replacement owns.
#[async_trait]
pub trait ReplacementRoot: Send + Sync {
    /// Seal the base closure, the committed suffix and the applied closure effects as a catalog owned by
    /// `birth.replacement` under this Cell's fresh lineage and keys, and write its parked
    /// `SucceedsLoss { lost: birth.source, start: At(birth.point) }` birth root and head.
    /// The birth root names `birth.binding` in place of a source keeper checkpoint, which this Cell never holds.
    /// Returns the committed birth digest; an exact retry returns the digest of the first.
    async fn bear(&self, birth: &ReplacementBirth<'_>) -> Result<[u8; 32]>;
}

/// The durable record of one replacement birth, keyed by the replacement.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BornReplacement {
    pub source: Uuid,
    pub version: u64,
    pub time: Timestamp,
    pub committed_birth_digest: [u8; 32],
    /// The digest of the [`rtdb_keys::family_head::recovery::image::ImageBinding`]: the certificate, inventoried base and certified cut the birth used.
    pub binding: [u8; 32],
    /// The source's tenant access as this Cell names it; `None` when the source served no tenant.
    pub access: Option<TenantAccess>,
}

impl BornReplacement {
    fn same_birth(&self, other: &Self) -> bool {
        self.source == other.source && self.version == other.version && self.time == other.time
            && self.binding == other.binding && self.access == other.access
    }
}

/// Passive Object over this Cell's `region-import` registers, its Control birth records and its storage plane.
pub struct ImportedHistory {
    cell: Cell,
    births: Register<BornReplacement>,
    records: ControlRecords,
    units: Arc<UnitStore>,
    root: Arc<dyn ReplacementRoot>,
}

impl ImportedHistory {
    pub fn new(store: RegisterStore, cell: Cell, records: ControlRecords, units: Arc<UnitStore>, root: Arc<dyn ReplacementRoot>) -> Self {
        Self { births: Register::new(store, ControlFamily::RegionImport.declaration()), cell, records, units, root }
    }

    fn birth_key(&self, replacement: Uuid) -> Result<RegisterKey> {
        let replacement = replacement.simple().to_string();
        self.births.key(self.cell.as_str(), &["birth", replacement.as_str()])
    }

    /// The replacement founds its own lineage here: its keys are this Cell's, never inherited from the source.
    async fn require_fresh_lineage(&self, replacement: Uuid, source: Uuid) -> Result<()> {
        let founder = rtdb_lineage::lineage_secrets::lineage_of(&self.units, replacement).await?;
        if founder != replacement || founder == source {
            return Err(fault("A regional replacement must found its own lineage under this Cell's keys"));
        }
        Ok(())
    }
}

#[async_trait]
impl ReplacementHistory for ImportedHistory {
    async fn bear(&self, birth: ReplacementBirth<'_>) -> Result<[u8; 32]> {
        let ReplacementBirth { source, replacement, point, binding, image } = &birth;
        if image.database() != *source || replacement.is_nil() || replacement == source
            || point.filter.is_some() || point.cut.basis.database_id() != *source.as_bytes()
            || *binding != image.binding(binding.certificate_digest) || point.cut != binding.cut
        {
            return Err(fault("A replacement birth disagrees with its checked image"));
        }
        let bound = binding.digest()?;
        if image.birth().class == ImageClass::Ledger {
            return Err(Anomaly::from_code(
                rtdb_cell_records::errors::LEDGER_CLASS, "A ledger database is never succeeded from surviving history",
            ));
        }
        let realm = CellName::try_from(self.cell.as_str().to_owned())?;
        let access = match image.birth().rebased(&realm)?.access {
            ImageAccess::Closed => None,
            ImageAccess::Hidden => Some(TenantAccess::Hidden),
            ImageAccess::Open => Some(TenantAccess::Open),
            ImageAccess::Restricted { identities, ceilings } => Some(TenantAccess::restricted(identities, ceilings)),
        };
        let expected = |committed_birth_digest| BornReplacement {
            source: *source, version: point.cut.basis.version().0, time: point.cut.system_time, committed_birth_digest,
            binding: bound, access: access.clone(),
        };
        let key = self.birth_key(*replacement)?;
        if let Some(born) = self.births.read(&key).await? {
            return settled(&born.value, &expected(born.value.committed_birth_digest));
        }
        let committed_birth_digest = self.root.bear(&birth).await?;
        self.require_fresh_lineage(*replacement, *source).await?;
        let record = expected(committed_birth_digest);
        if let CasOutcome::Conflict = self.births.create(&key, &record).await? {
            let born = self.births.read(&key).await?.ok_or_else(unsettled)?;
            if born.value != record {
                return Err(another_birth());
            }
        }
        Ok(committed_birth_digest)
    }

    async fn admit(&self, replacement: Uuid, proof: &DeclaredLossBirth) -> Result<()> {
        let born = self.births.read(&self.birth_key(replacement)?).await?
            .ok_or_else(|| fault("Only a born replacement can be admitted"))?.value;
        let binding = &proof.binding;
        if binding.replacement_database != replacement || binding.source_database != born.source
            || binding.replacement_birth_digest != born.committed_birth_digest
        {
            return Err(another_birth());
        }
        let named = NamedRecord { class: DatabaseClass::Data, birth_access: born.access, ..NamedRecord::at_birth(None) };
        if let CasOutcome::Conflict = self.records.create_named(&self.cell, Db(replacement), &named).await? {
            let held = self.records.named(&self.cell, Db(replacement)).await?.ok_or_else(unsettled)?;
            if held.value.birth_access != named.birth_access || held.value.class != named.class || held.value.inherits_founder() {
                return Err(another_birth());
            }
        }
        Ok(())
    }
}

/// An exact retry returns the recorded digest; any other source, cut or birth facts are fenced.
fn settled(born: &BornReplacement, expected: &BornReplacement) -> Result<[u8; 32]> {
    if born.same_birth(expected) { Ok(born.committed_birth_digest) } else { Err(another_birth()) }
}

fn another_birth() -> Anomaly {
    Anomaly::from_code(Kind::Conflict(ConflictKind::Fenced).code(), "The replacement database was born for another regional import")
}

fn unsettled() -> Anomaly {
    Anomaly::from_code(rtdb_keys::errors::KEY_HOME, "The replacement birth record did not settle").with_prior_use_unknown()
}

fn fault(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_keys::errors::KEY_HOME_FAULT, message)
}

#[cfg(test)]
mod tests;
