//! A database cut whose certificate both regions hold, and the two readbacks that make one.
//!
//! Nothing else is in this module, so a cut enters a Cell manifest or a park record only after both regions gave back its
//! certificate under their own generations.

#[path = "shipped_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod shipped_step;

use sha2::{Digest, Sha256};

use rtdb_storage_encoding::coord::Version;
use rtdb_value::{error::Result, timestamp::Timestamp};

use rtdb_domain::storage_domain::StorageDomain;
use crate::family_head::{FamilyAddress, FamilyWitnessRead};

use rtdb_recovery_proof::{CertificateBody, RegionalKey, cell::DatabaseCut, recovery_step};
use crate::family_head::recovery::{
    CertifiedShipment, HeadIdentity, RecoveryActivation, RecoveryAuthority, RecoveryCustody, RegisteredDestination,
    Tenure, fault, open_certificate, seal_object, ship_regional, witness::authority_step,
};

/// A certificate and its dependencies read back from both regions, each opening under its own region's generation.
#[must_use]
pub struct ShippedDatabaseCut {
    cut: DatabaseCut,
    /// The family head that its certificate names.
    certified: HeadIdentity,
}

impl ShippedDatabaseCut {
    /// The confirmed cut, which the node holding the writer seat returns to the pass's coordinator.
    pub fn into_cut(self) -> DatabaseCut {
        self.into_parts().0
    }

    pub(super) fn into_parts(self) -> (DatabaseCut, HeadIdentity) {
        // Only authenticated cuts reach this boundary. Check the facts retained after the certificate is dropped.
        let cut = &self.cut;
        let bucket = &cut.bucket;
        let [first, partner] = &bucket.regional_keys;
        debug_assert!(shipped_step::family_named(bucket.founder.as_u128(), self.certified.revision));
        debug_assert!(shipped_step::generations_bound(
            bucket.database.as_u128(), first.generation.database.as_u128(),
            partner.generation.database.as_u128(), bucket.escrow.database.as_u128(),
        ));
        debug_assert!(shipped_step::cut_valid(
            cut.open_erase, cut.covered_version, cut.covered_time.0, cut.bucket_time.0, bucket.start.0, bucket.expires_at.0,
        ));
        (self.cut, self.certified)
    }

    #[cfg(test)]
    pub(super) fn for_test(cut: DatabaseCut) -> Self {
        Self::under(cut, HeadIdentity { revision: 1, digest: [1; 32] })
    }

    #[cfg(test)]
    pub(super) fn under(cut: DatabaseCut, certified: HeadIdentity) -> Self {
        Self { cut, certified }
    }
}

/// The cut that the certificate `body` at `locator` certifies, `signed` being its exact signed bytes.
fn certified_cut(body: &CertificateBody, locator: &str, signed: &[u8]) -> DatabaseCut {
    DatabaseCut {
        bucket: body.bucket.clone(),
        writer_epoch: body.writer_epoch,
        covered_position: body.through,
        covered_version: body.through_version,
        open_erase: body.open_erase,
        held_rows: body.held_rows,
        covered_time: body.through_time,
        bucket_time: body.bucket_time,
        certificate_locator: locator.to_owned(),
        certificate_digest: Sha256::digest(signed).into(),
    }
}

impl CertifiedShipment<'_> {
    /// Publish the certificate after all covered objects read back from both regions.
    ///
    /// The first region of the signed pair fixes the signed certificate by create-only publication under its own
    /// bucket generation. A retry authenticates that durable winner, seals its exact signed bytes under the partner
    /// region's generation and reads them back there. The Cell manifest records the digest of the signed certificate,
    /// which both regional seals open to.
    pub async fn publish(
        &self, active: &RecoveryActivation, authority: &dyn RecoveryAuthority,
    ) -> Result<ShippedDatabaseCut> {
        let custody = self.custody;
        let bucket = &self.body.bucket;
        let through = self.body.through;
        let at = Version(self.body.through_version);
        authority.eligible_bucket(bucket).await?.check_cut(bucket, at)?;
        let [first, partner] = &bucket.regional_keys;
        let live = authority.open_regional_bucket(bucket, first).await?;
        live.check_cut(bucket, at)?;
        let sealed = seal_object(active, self.entropy, bucket, &self.locator, live.key(), &self.signed)?;
        drop(live);
        let put = custody.create(RegisteredDestination { bucket, regional: first, locator: &self.locator }, &sealed).await;
        let read = custody.read_sealed(bucket, &first.region, &self.locator).await;
        let (stored, _) = recovery_step::after_create(put, read)?;
        let tenure = authority.tenure(bucket, self.body.writer_epoch, through).await?;
        let live = authority.open_regional_bucket(bucket, first).await?;
        live.check_cut(bucket, at)?;
        let (winner, signed) = open_certificate(active, bucket, &live, &tenure, &self.locator, &stored)?;
        drop(live);
        if winner != self.body {
            return Err(fault("The registered certificate locator holds a different recovery cut"));
        }
        let destination = RegisteredDestination { bucket, regional: partner, locator: &self.locator };
        ship_regional(active, self.entropy, custody, authority, destination, at, &signed).await?;
        authority.eligible_bucket(bucket).await?.check_cut(bucket, at)?;
        Ok(ShippedDatabaseCut {
            cut: certified_cut(&self.body, &self.locator, &signed), certified: self.body.certified,
        })
    }
}

/// Confirm a database cut the node holding its writer seat shipped and returned: the certificate it names reads back
/// from both regions, opens under each region's own bucket generation, authenticates under the writer tenure the witness
/// recorded for its exact cut, and is the cut's exact signed certificate, in a live bucket.
/// A whole-Cell pass admits a cut into its manifest only this way, so no holder's answer alone certifies a cut.
pub async fn confirm_shipped_cut(
    active: &RecoveryActivation, cut: DatabaseCut, custody: &dyn RecoveryCustody, authority: &dyn RecoveryAuthority,
) -> Result<ShippedDatabaseCut> {
    let certified = certified_family(active, &cut, custody, authority).await?;
    Ok(ShippedDatabaseCut { cut, certified })
}

/// Confirm the cut of an earlier pass for a census that found its database at the same commit, so no new image is made.
///
/// `None` if a new image has to be made: the image names an open erase of whole rows, so that no import accepts it and only
/// one made after the receipt covers the database again, or the bucket of the cut does not cover `time`, or the family head
/// moved since the certificate, and a restore refuses an image without the effects that a later head retired.
/// Only the certificate is read back, not the objects that it names.
pub async fn confirm_unchanged_cut(
    active: &RecoveryActivation, cut: DatabaseCut, time: Timestamp, families: &dyn FamilyWitnessRead,
    custody: &dyn RecoveryCustody, authority: &dyn RecoveryAuthority,
) -> Result<Option<ShippedDatabaseCut>> {
    if cut.open_erase.is_some() { return Ok(None); }
    let bucket = &cut.bucket;
    let window = authority.eligible_bucket(bucket).await?.window();
    if bucket.check(window, time).is_err() {
        return Ok(None);
    }
    let certified = certified_family(active, &cut, custody, authority).await?;
    let family = FamilyAddress { domain: StorageDomain::new(bucket.domain.as_str())?, founder: bucket.founder };
    let tip = families.read_index(&family).await?;
    let unmoved = authority_step::still_current(
        tip.as_ref().map(|head| (head.revision, head.digest.as_slice())),
        (certified.revision, certified.digest.as_slice()),
    );
    Ok(unmoved.then_some(ShippedDatabaseCut { cut, certified }))
}

/// The family head that the certificate of `cut` names, once both regions gave back that exact certificate.
async fn certified_family(
    active: &RecoveryActivation, cut: &DatabaseCut, custody: &dyn RecoveryCustody, authority: &dyn RecoveryAuthority,
) -> Result<HeadIdentity> {
    let bucket = &cut.bucket;
    let through = cut.covered_position;
    let at = Version(cut.covered_version);
    authority.eligible_bucket(bucket).await?.check_cut(bucket, at)?;
    let tenure = authority.tenure(bucket, cut.writer_epoch, through).await?;
    let [first, partner] = &bucket.regional_keys;
    let certified = read_back(active, cut, first, &tenure, custody, authority).await?;
    read_back(active, cut, partner, &tenure, custody, authority).await?;
    authority.eligible_bucket(bucket).await?.check_cut(bucket, at)?;
    Ok(certified)
}

/// The family head of the exact certificate of `cut`, read back from one region under its own generation.
async fn read_back(
    active: &RecoveryActivation, cut: &DatabaseCut, regional: &RegionalKey, tenure: &Tenure, custody: &dyn RecoveryCustody,
    authority: &dyn RecoveryAuthority,
) -> Result<HeadIdentity> {
    let bucket = &cut.bucket;
    let stored = custody.read_sealed(bucket, &regional.region, &cut.certificate_locator).await?;
    let live = authority.open_regional_bucket(bucket, regional).await?;
    live.check_cut(bucket, Version(cut.covered_version))?;
    let (body, signed) = open_certificate(active, bucket, &live, tenure, &cut.certificate_locator, &stored)?;
    drop(live);
    if certified_cut(&body, &cut.certificate_locator, &signed) != *cut {
        return Err(fault("A shipped database cut disagrees with the certificate its regions hold"));
    }
    Ok(body.certified)
}
