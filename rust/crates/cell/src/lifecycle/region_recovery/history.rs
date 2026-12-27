//! The replacement Cell's production [`ReplacementHistory`], in its Control.
//!
//! The replacement's storage is born on the Cell's designated recovery node ([`super::partner::ReplacementPlane`]),
//! which holds the unit store, the fork families' key home and the [`ReplacementRoot`]; Control opens no storage
//! domain. This Control records the birth, re-establishes the family founder and admits the replacement.
//!
//! A replacement is born once per source as the `SucceedsLoss { lost: source, start: At(point) }` successor at the
//! certified cut. Like an in-Cell loss successor or fork, it inherits its source's fork family: the family's lineage key
//! reaches this Cell only through the recovery authority and is wrapped under this Cell's own key home, so this
//! Cell's erasure and disposal destroy it. No source bucket key generation or credential reaches the replacement.
//! The family founder's stale-work authority lived in the lost Cell's Control registers; this Cell's Control
//! re-establishes it under its own founder trust at the bound the checked image certified, never at a caller's.
//! Its birth facts come only from the checked image, renamed into this Cell's realm ([`rtdb_dr_recovery::family_head::recovery::image::ImageBirth::rebased`]).
//! The born replacement has no Control birth record, so no route, attachment or capability reaches it, until
//! [`ReplacementHistory::admit`] records one from the facts its birth fixed.

use std::sync::Arc;

use async_trait::async_trait;
use rtdb_cell_records::records::ControlFamily;
use rtdb_cell_registers::records::{ControlRecords, NamedRecord, Pool, PoolReference};
use rtdb_history::lineage::LineagePolicy;
use rtdb_identity::NodeIdentity;
use rtdb_history::attachment::tenant_access::TenantAccess;
use rtdb_recovery_proof::{
    cell::DeclaredLossBirth, replaced::{CertifiedControl, DestroyedRegion, ReplacedRegions, SignedDestroyedRegion},
};
use rtdb_dr_recovery::family_head::recovery::image::{CertifiedImage, ImageBinding};
use rtdb_register_schema::register::RegisterKey;
use rtdb_store::register::{CasOutcome, Cell, Db, Register, RegisterStore};
use rtdb_domain::stale_work::StaleWorkBound;
use rtdb_value::{
    error::{Anomaly, ConflictKind, Kind, Result},
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::lifecycle::seats::BIRTH_BOUND;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod born_step;

use born_step::{Look, Looked, ProvedCut, Settled, after_look, bound_micros, first_look, is_own_writer, matches_intent, may_admit, read_back, timer_at};

use super::{
    ImportIntent,
    installer::{ReleaseOrder, ReplacementBirth, ReplacementHistory},
    partner::{PartnerBirth, PartnerBirthRequest, PartnerFounder, PartnerNode},
};

/// The replacement's storage plane: projects checked history into a catalog the replacement owns.
#[async_trait]
pub trait ReplacementRoot: Send + Sync {
    /// Reopen the immutable birth object without creating a head or repeating exposure.
    async fn reopen(&self, replacement: Uuid, binding: &ImageBinding, image: &CertifiedImage) -> Result<[u8; 32]>;

    /// Record the replacement in its source's fork family, with every region the family was taken from
    /// ([`rtdb_lineage::birth_records::inherit_birth`]). An attempt that crashes here, or stalls until the replacement is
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
    pub custody: rtdb_history::disposal::Custody,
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
    /// What the replacement's birth signs: the source's statement, and the digest of the source's audience as this Cell
    /// names it.
    pub(super) fn terms(&self) -> rtdb_history::lineage::BirthTerms {
        self.statement.over(TenantAccess::stored(self.access.as_ref()), self.audience_seed.salt())
    }

    pub(super) fn named(&self, replacement: Uuid) -> NamedRecord {
        NamedRecord {
            feed_key: replacement.as_bytes().to_vec(),
            custody: self.custody, lineage_policy: LineagePolicy::Mutable, birth_access: self.access.clone(), succeeds: Some(Db(self.source)),
            audience_seed: Some(self.audience_seed),
            ..NamedRecord::at_birth(None, Some(self.statement))
        }
    }

    pub(super) fn key(births: &Register<Self>, cell: &str, replacement: Uuid) -> Result<RegisterKey> {
        births.key(cell, &["birth", &replacement.simple().to_string()])
    }
}

/// Passive Object over this Cell's `region-import` registers, its Control birth records and founder entries, and its
/// designated recovery node.
pub struct ImportedHistory {
    cell: Cell,
    births: Register<BornReplacement>,
    records: ControlRecords,
    founders: FounderCommission,
    partner: Arc<dyn PartnerNode>,
}

/// This Cell's Control signing identity and the pool whose receipt watermark governs raises of an inherited founder.
pub struct FounderCommission {
    pub control: NodeIdentity,
    pub pool: Pool,
}

impl ImportedHistory {
    pub fn new(
        store: RegisterStore, cell: Cell, records: ControlRecords, founders: FounderCommission,
        partner: Arc<dyn PartnerNode>,
    ) -> Self {
        Self { births: Register::new(store, ControlFamily::RegionImport.declaration()), cell, records, founders, partner }
    }

    fn birth_key(&self, replacement: Uuid) -> Result<RegisterKey> {
        BornReplacement::key(&self.births, self.cell.as_str(), replacement)
    }

    /// Whether the place of `look` shows an earlier use of the replacement's id.
    async fn shows_use(&self, look: Look, replacement: Uuid) -> Result<bool> {
        let (cell, db) = (&self.cell, Db(replacement));
        Ok(match look {
            Look::Named => self.records.named(cell, db).await?.is_some(),
            Look::Ended => self.records.ended(cell, db).await?.is_some(),
            Look::Unborn => self.records.unborn_birth(cell, db).await?.is_some(),
            Look::Spent => self.partner.is_spent(replacement).await?,
        })
    }

    /// Records the birth of an admitted replacement. One that stands is taken only where it is the same.
    async fn record_named(&self, db: Db, named: &NamedRecord, enrollment: &PoolReference) -> Result<()> {
        match self.records.create_imported(&self.cell, db, named, enrollment).await? {
            CasOutcome::Conflict => self.require_named(db, named).await,
            _ => Ok(()),
        }
    }

    async fn require_named(&self, db: Db, named: &NamedRecord) -> Result<()> {
        require_same(self.records.named(&self.cell, db).await?.map(|held| held.value == *named))
    }

    /// Refuses a proof of any other source, cut or birth than the ones at which the replacement was born.
    fn require_birth(source: &rtdb_value::coord::TimedCut, proof: &DeclaredLossBirth, born: &BornReplacement) -> Result<()> {
        let binding = &proof.binding;
        let cut = ProvedCut {
            version: source.basis.version().0, covered: binding.covered_version, micros: source.system_time.0,
            born_version: born.version, born_micros: born.time.0,
        };
        let admitted = may_admit(
            binding.source_database == born.source, source.basis.database_id() == born.source.into_bytes(),
            binding.replacement_birth_digest == born.committed_birth_digest, cut,
        );
        admitted.then_some(()).ok_or_else(another_birth)
    }

    /// Refuses a reservation of another pool, or one that no longer stands.
    async fn require_enrolled(&self, db: Db, enrollment: &PoolReference) -> Result<()> {
        if enrollment.pool() != &self.founders.pool || !self.records.import_enrolled(&self.cell, db, enrollment).await? {
            return Err(another_birth());
        }
        Ok(())
    }

    /// Re-establish the inherited family founder's stale-work authority under this Cell's founder trust at the bound
    /// the checked image certified, never at a caller's. Idempotent.
    async fn inherit_founder(&self, founder: Uuid, certified: PartnerFounder) -> Result<()> {
        let certified = match certified {
            PartnerFounder::Unregistered => return Ok(()),
            PartnerFounder::Undeclared => StaleWorkBound::Undeclared,
            PartnerFounder::Declared(micros) => StaleWorkBound::Declared(micros),
        };
        let FounderCommission { control, pool } = &self.founders;
        self.records.inherit_founder_authority(&self.cell, Db(founder), pool, certified, control).await?;
        Ok(())
    }

    /// Takes over what the source's Control was told: the regions of the family whose destruction the checked image
    /// carries. Each is signed for this Cell and recorded before the birth is, so no erase of an admitted replacement waits
    /// for a region that is known to be gone. A statement recorded after the image was made is not carried, and its region
    /// stays outstanding here until the operator repeats it.
    async fn take_over_destroyed(&self, replacement: Uuid, destroyed: Vec<DestroyedRegion>) -> Result<()> {
        for stated in destroyed {
            let signed = self.sign_destroyed(stated.carried_to(self.cell.as_str())).await?;
            self.partner.record_destroyed(replacement, signed).await?;
        }
        Ok(())
    }
}

#[async_trait]
impl ReplacementHistory for ImportedHistory {
    async fn is_free(&self, replacement: Uuid) -> Result<bool> {
        let mut look = first_look();
        loop {
            match after_look(look, self.shows_use(look, replacement).await?) {
                Looked::Taken => return Ok(false),
                Looked::Free => return Ok(true),
                Looked::Next(next) => look = next,
            }
        }
    }

    async fn reserve(&self, intent: &ImportIntent, images_end: Timestamp) -> Result<()> {
        // The timer first, so that no reservation of an import that stops keeps the pool for ever. It fires once no attempt bears
        // the replacement any more, and every attempt of one loss arms the same one.
        let at = timer_at(images_end.0, bound_micros(BIRTH_BOUND.as_micros()));
        self.partner.arm_import(intent.replacement, intent.fence.loss.operation, at).await?;
        self.records.reserve_import(&self.cell, &self.founders.pool, Db(intent.replacement)).await.map(drop)
    }

    async fn reserved(&self, replacement: Uuid) -> Result<Option<PoolReference>> {
        self.records.import_reservation(&self.cell, Db(replacement)).await
    }

    async fn is_spent(&self, replacement: Uuid) -> Result<bool> { self.partner.is_spent(replacement).await }

    async fn give_up(&self, order: &ReleaseOrder) -> Result<Option<Uuid>> { self.partner.give_up(order).await }

    async fn release(&self, replacement: Uuid, held: &PoolReference) -> Result<()> {
        self.records.release_reserved(&self.cell, Db(replacement), held).await
    }

    async fn bear(&self, intent: &ImportIntent) -> Result<[u8; 32]> {
        // Only `reserve` makes a reservation, because only it arms the timer that ends one.
        let enrollment = self.records.enrolled_import(&self.cell, &self.founders.pool, Db(intent.replacement)).await?
            .ok_or_else(another_birth)?;
        let request = PartnerBirthRequest { fence: intent.fence.clone(), source: intent.source, replacement: intent.replacement };
        let born: PartnerBirth = self.partner.bear(&request).await?;
        if !matches_intent(
            (born.source.as_u128(), born.replacement.as_u128(), born.version),
            (intent.source.as_u128(), intent.replacement.as_u128(), intent.covered_version),
            born.database_certificate_digest == intent.database_certificate_digest,
        ) {
            return Err(fault("The recovery node bore a replacement for another import"));
        }
        let record = BornReplacement {
            enrollment,
            source: born.source, version: born.version, time: born.time,
            committed_birth_digest: born.committed_birth_digest, binding: born.binding, access: born.access,
            custody: born.custody,
            statement: born.statement,
            audience_seed: born.audience_seed,
        };
        let key = self.birth_key(intent.replacement)?;
        if let Some(held) = self.births.read(&key).await? {
            return settled(&held.value, &record);
        }
        self.inherit_founder(born.founder, born.founder_bound).await?;
        self.take_over_destroyed(intent.replacement, born.destroyed).await?;
        if let CasOutcome::Conflict = self.births.create(&key, &record).await? {
            let held = self.births.read(&key).await?.ok_or_else(unsettled)?;
            return settled(&held.value, &record);
        }
        Ok(record.committed_birth_digest)
    }

    async fn certify(&self) -> Result<CertifiedControl> {
        self.records.certify_control(&self.cell, &self.founders.control).await
    }

    async fn certified_key(&self, control: &CertifiedControl) -> Result<rtdb_crypto::PublicKey> {
        self.records.certified_key(&self.cell, control).await
    }

    async fn sign_destroyed(&self, destroyed: DestroyedRegion) -> Result<SignedDestroyedRegion> {
        self.records.sign_destroyed_region(&self.cell, destroyed, &self.founders.control).await
    }

    async fn admit(&self, source: rtdb_value::coord::TimedCut, proof: &DeclaredLossBirth) -> Result<()> {
        let replacement = proof.binding.replacement_database;
        let born = self.births.read(&self.birth_key(replacement)?).await?
            .ok_or_else(|| fault("Only a born replacement can be admitted"))?.value;
        Self::require_birth(&source, proof, &born)?;
        let db = Db(replacement);
        self.require_enrolled(db, &born.enrollment).await?;
        // The replacement succeeds its source and inherits the source's family founder, as an in-Cell loss successor does.
        let named = born.named(replacement);
        self.record_named(db, &named, &born.enrollment).await?;
        let opened = self.partner.open_writer(replacement, source, born.committed_birth_digest, born.terms()).await?;
        if !is_own_writer(opened.cell == self.cell, &opened.pool == born.enrollment.pool(), opened.r#ref.database_id == db) {
            return Err(another_birth());
        }
        self.require_named(db, &named).await?;
        self.records.publish_import(&self.cell, db, &born.enrollment).await
    }
}

/// An exact retry returns the recorded digest; any other source, cut or birth facts are fenced.
fn settled(born: &BornReplacement, expected: &BornReplacement) -> Result<[u8; 32]> {
    require_same(Some(born == expected))?;
    Ok(born.committed_birth_digest)
}

/// Refuses a record that another import wrote, and one that cannot be read back.
fn require_same(same: Option<bool>) -> Result<()> {
    match read_back(same) {
        Settled::Same => Ok(()),
        Settled::Fenced => Err(another_birth()),
        Settled::Unsettled => Err(unsettled()),
    }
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
