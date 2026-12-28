//! Leaf types and storage-plane port shared across `region_recovery::{history, installer, partner, root, messages}`.

use async_trait::async_trait;
use rtdb_cell_registers::records::PoolReference;
use rtdb_dr_recovery::family_head::recovery::image::{CertifiedImage, ImageBinding};
use rtdb_history::{attachment::tenant_access::TenantAccess, lineage::ForkPoint};
use rtdb_keys::keyrings::LineageKey;
use rtdb_recovery_proof::replaced::{ReplacedRegion, ReplacedRegions};
use rtdb_register_schema::register::RegisterKey;
use rtdb_store::register::Register;
use rtdb_value::{error::Result, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// One birth in the designated recovery node's storage plane.
pub struct ReplacementBirth<'a> {
    pub source: Uuid,
    /// The lost Cell, whose own copies of the family no pass of this Cell can reach.
    pub lost: &'a ReplacedRegion,
    pub replacement: Uuid,
    /// The certified logical cut of the lost database, which the replacement's history begins from.
    pub point: ForkPoint,
    /// The database certificate, inventoried base and certified cut the checked image was opened against.
    pub binding: ImageBinding,
    pub image: &'a CertifiedImage,
    /// The source fork family's lineage key, which the replacement inherits under this Cell's key home.
    pub lineage: &'a LineageKey,
}

/// The replacement's storage plane: projects checked history into a catalog the replacement owns.
#[async_trait]
pub trait ReplacementRoot: Send + Sync {
    /// Reopen the immutable birth object without creating a head or repeating exposure.
    async fn reopen(&self, replacement: Uuid, binding: &ImageBinding, image: &CertifiedImage) -> Result<[u8; 32]>;

    /// Record the replacement in its source's fork family, with every region the family was taken from
    /// ([`rtdb_unit_store::birth_records::inherit_birth`]). An attempt that crashes here, or stalls until the replacement is
    /// disposed, leaves no record behind: the root owner arms what takes it back before it writes.
    async fn inherit(&self, replacement: Uuid, founder: Uuid, replaced: &ReplacedRegions) -> Result<()>;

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
    /// The original reserved pool reference, retained across interrupted admission.
    pub enrollment: PoolReference,
    pub source: Uuid,
    pub version: u64,
    pub time: Timestamp,
    pub committed_birth_digest: [u8; 32],
    /// The digest of the [`rtdb_dr_recovery::family_head::recovery::image::ImageBinding`]: the certificate, inventoried base and certified cut the birth used.
    pub binding: [u8; 32],
    /// The source's tenant access as this Cell names it; `None` when the source served no tenant.
    pub access: Option<TenantAccess>,
    /// What the source's birth states. The replacement's birth record keeps it.
    pub statement: rtdb_history::lineage::BirthStatement,
    /// The seed of the salt under which the source's birth signs its audience, and the replacement's too.
    pub audience_seed: rtdb_history::lineage::AudienceSeed,
}

impl BornReplacement {
    pub(super) fn key(births: &Register<Self>, cell: &str, replacement: Uuid) -> Result<RegisterKey> {
        births.key(cell, &["birth", &replacement.simple().to_string()])
    }
}

/// An operator's order to free `source` from `replacement`, to which an import under the loss `operation` bound it.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReleaseOrder {
    pub source_cell: String,
    pub operation: Uuid,
    pub source: Uuid,
    pub replacement: Uuid,
}
