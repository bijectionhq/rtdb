//! The replacement Cell's production [`ReplacementHistory`].
//!
//! A replacement is born once per source as the `SucceedsLoss { lost: source, start: At(point) }` successor at the
//! certified cut. Like an in-Cell loss successor or fork, it inherits its source's fork family: the family's lineage key
//! reaches this Cell only through the recovery authority and is wrapped under this Cell's own key home, so this
//! Cell's erasure and disposal destroy it. No source bucket key generation or credential reaches the replacement.
//! The family founder's stale-work authority lived in the lost Cell's Control registers; this Cell's Control
//! re-establishes it under its own founder trust at the bound the checked image certified, never at a caller's.
//! Its birth facts come only from the checked image, renamed into this Cell's realm ([`ImageBirth::rebased`]).
//! The born replacement has no Control birth record, so no route, attachment or capability reaches it, until
//! [`ReplacementHistory::admit`] records one from the facts its birth fixed.

use std::sync::Arc;

use async_trait::async_trait;
use rtdb_cell_records::records::{ControlFamily, ControlRecords, DatabaseClass, NamedRecord, Pool};
use rtdb_identity::NodeIdentity;
use rtdb_database::attached::TenantAccess;
use rtdb_domain::names::CellName;
use rtdb_keys::family_head::recovery::{
    LineageKey,
    cell::DeclaredLossBirth,
    image::{CertifiedImage, FounderBound, ImageAccess, ImageClass},
};
use rtdb_lineage::lineage_secrets::{KeyHomeLineageSecrets, family_root, inherit_birth, lineage_of};
use rtdb_store::register::{CasOutcome, Cell, Db, Register, RegisterKey, RegisterStore};
use rtdb_tx::founder_authority::StaleWorkBound;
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
    /// `birth.replacement` under the inherited source lineage, held under this Cell's key home, and write its parked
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

/// Passive Object over this Cell's `region-import` registers, its Control birth records, its fork families' key home
/// and its storage plane.
pub struct ImportedHistory {
    cell: Cell,
    births: Register<BornReplacement>,
    records: ControlRecords,
    units: Arc<UnitStore>,
    families: KeyHomeLineageSecrets,
    founders: FounderCommission,
    root: Arc<dyn ReplacementRoot>,
}

/// This Cell's Control signing identity and the pool whose receipt watermark governs raises of an inherited founder.
pub struct FounderCommission {
    pub control: NodeIdentity,
    pub pool: Pool,
}

impl ImportedHistory {
    pub fn new(
        store: RegisterStore, cell: Cell, records: ControlRecords, units: Arc<UnitStore>, families: KeyHomeLineageSecrets,
        founders: FounderCommission, root: Arc<dyn ReplacementRoot>,
    ) -> Self {
        Self {
            births: Register::new(store, ControlFamily::RegionImport.declaration()),
            cell, records, units, families, founders, root,
        }
    }

    fn birth_key(&self, replacement: Uuid) -> Result<RegisterKey> {
        let replacement = replacement.simple().to_string();
        self.births.key(self.cell.as_str(), &["birth", replacement.as_str()])
    }

    /// Wrap the recovered family key under this Cell's key home, then record the replacement as the family's root here.
    /// Both steps are idempotent, so a retry after a crash completes the same inheritance.
    async fn inherit(&self, replacement: Uuid, lineage: &LineageKey, image: &CertifiedImage) -> Result<()> {
        self.families.adopt(lineage).await?;
        inherit_birth(&self.units, replacement, lineage.founder()).await?;
        let certified = match image.base().founder {
            FounderBound::Unregistered => return Ok(()),
            FounderBound::Undeclared => StaleWorkBound::Undeclared,
            FounderBound::Declared(micros) => StaleWorkBound::Declared(micros),
        };
        let FounderCommission { control, pool } = &self.founders;
        self.records.inherit_founder_authority(&self.cell, Db(lineage.founder()), pool, certified, control).await?;
        Ok(())
    }

    /// The replacement's lineage is the certified source lineage, its key is held in this Cell's key home, and the
    /// replacement roots the family here, so disposing it destroys the key.
    async fn require_inherited_lineage(&self, replacement: Uuid, founder: Uuid) -> Result<()> {
        if lineage_of(&self.units, replacement).await? != founder
            || family_root(&self.units, replacement).await? != Some(founder)
            || !self.families.holds(founder).await?
        {
            return Err(fault("A regional replacement must inherit the certified source lineage under this Cell's key home"));
        }
        Ok(())
    }
}

#[async_trait]
impl ReplacementHistory for ImportedHistory {
    async fn bear(&self, birth: ReplacementBirth<'_>) -> Result<[u8; 32]> {
        let ReplacementBirth { source, replacement, point, binding, image, lineage } = &birth;
        if image.database() != *source || replacement.is_nil() || replacement == source
            || point.filter.is_some() || point.cut.basis.database_id() != *source.as_bytes()
            || *binding != image.binding(binding.certificate_digest) || point.cut != binding.cut
            || lineage.founder() != binding.lineage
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
        self.inherit(*replacement, lineage, image).await?;
        let committed_birth_digest = self.root.bear(&birth).await?;
        self.require_inherited_lineage(*replacement, binding.lineage).await?;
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
        // The replacement succeeds its source and inherits the source's family founder, as an in-Cell loss successor does.
        let named = NamedRecord {
            class: DatabaseClass::Data, birth_access: born.access, succeeds: Some(Db(born.source)), ..NamedRecord::at_birth(None)
        };
        if let CasOutcome::Conflict = self.records.create_named(&self.cell, Db(replacement), &named).await? {
            let held = self.records.named(&self.cell, Db(replacement)).await?.ok_or_else(unsettled)?;
            if held.value.birth_access != named.birth_access || held.value.class != named.class || held.value.succeeds != named.succeeds {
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
