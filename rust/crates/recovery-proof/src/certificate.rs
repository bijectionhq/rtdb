//! The signed certificate of one database image and the inventory of objects that it names.

use rtdb_value::error::public;
use std::{collections::BTreeSet, num::NonZeroU64};

use rtdb_storage_encoding::{coord::{Lsn, TimedCut}, object::path::below};
use rtdb_value::{error::{Anomaly, Kind, Result}, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{bucket::{Bucket, Window}, checked_name, fault, recovery_step};

/// Where a region keeps the create-only registrations of its shipments. No inventoried object lies there.
pub const REGISTRATION_PREFIX: &str = "custody/v1/";

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HeadIdentity {
    pub revision: u64,
    pub digest: [u8; 32],
}

/// One inventoried recovery object.
/// Each region holds its own seal of the object under that region's bucket generation, so the inventory names the
/// plaintext every regional seal opens to, never one region's ciphertext.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Object {
    pub locator: String,
    /// SHA-256 of the plaintext object.
    pub sha256: [u8; 32],
    /// Length of the plaintext object.
    pub size: NonZeroU64,
    /// Inclusive position range. A base image covers its one applied position.
    pub first: u64,
    pub last: u64,
}

impl Object {
    /// Check opened plaintext against the signed inventory.
    pub fn verify(&self, plain: &[u8]) -> Result<()> {
        let digest: [u8; 32] = Sha256::digest(plain).into();
        let len_u64 = u64::try_from(plain.len()).ok();
        if !recovery_step::object_plaintext_matches(
            len_u64.is_some(),
            len_u64 == Some(self.size.get()),
            digest == self.sha256,
        ) {
            return Err(fault("Recovery object does not match the signed inventory"));
        }
        Ok(())
    }

    /// The inventory entry for `plain` at `locator` over the inclusive position range.
    pub fn describe(locator: String, first: u64, last: u64, plain: &[u8]) -> Result<Self> {
        let raw_len = u64::try_from(plain.len()).map_err(|_| fault("A recovery object is empty"))?;
        if !recovery_step::object_size_nonzero(raw_len) {
            return Err(fault("A recovery object is empty"));
        }
        let size = NonZeroU64::new(raw_len).ok_or_else(|| fault("A recovery object is empty"))?;
        Ok(Self { locator, sha256: Sha256::digest(plain).into(), size, first, last })
    }
}

/// Whether an image holds rows that a legal hold keeps. An image ends with its bucket, also while a hold stands, so after the
/// loss of a region such a database has to be imported before.
///
/// `NotKnown` counts like `Some`: whoever decides by this word treats only `None` as free of holds.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
pub enum HeldRows {
    /// Nobody read the holds at the cut.
    #[default]
    NotKnown,
    /// The holds at the cut were read, and none stands.
    None,
    Some,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CertificateBody {
    pub bucket: Bucket,
    pub writer_epoch: NonZeroU64,
    pub through: u64,
    /// The logical version of the source database at `through`, in its own version space: equal to the keeper position
    /// only on an aligned stream with no offset, so consumers compare versions with versions.
    pub through_version: u64,
    /// The version of the newest erase of whole rows that the image names as open. No family head holds such an erase, so no
    /// import accepts the image.
    pub open_erase: Option<u64>,
    pub held_rows: HeldRows,
    pub through_time: Timestamp,
    /// Witnessed capture time that selects the encryption bucket.
    pub bucket_time: Timestamp,
    pub base: Object,
    pub suffix: Vec<Object>,
    pub certified: HeadIdentity,
}

impl CertificateBody {
    pub fn check(&self, window: Window, certificate_locator: &str) -> Result<()> {
        self.bucket.check(window, self.bucket_time)?;
        self.check_body_header()?;
        let (prefix, _) = certificate_locator.rsplit_once('/')
            .ok_or_else(|| fault("Recovery certificate requires a scoped object prefix"))?;
        let prefix = checked_name(prefix, "Recovery certificate has an invalid prefix")?;
        self.check_inventory(certificate_locator, prefix)?;
        self.check_suffix_continuity()
    }

    fn check_inventory(&self, certificate_locator: &str, prefix: &str) -> Result<()> {
        let inventory = std::iter::once(certificate_locator).chain(
            std::iter::once(&self.base).chain(&self.suffix).map(|object| object.locator.as_str()),
        );
        let mut names = BTreeSet::new();
        for locator in inventory {
            Self::check_locator(locator, prefix, names.insert(locator))?;
        }
        Ok(())
    }

    fn check_locator(locator: &str, prefix: &str, fresh: bool) -> Result<()> {
        let key = checked_name(locator, "Recovery inventory has an invalid object key")?;
        use recovery_step::Inventory;
        match recovery_step::inventory_entry(locator.starts_with(REGISTRATION_PREFIX), below(key, prefix), fresh) {
            Inventory::Registration => Err(fault("A recovery object cannot occupy the create-only registration namespace")),
            Inventory::Outside => Err(fault("Recovery inventory leaves the certificate prefix")),
            Inventory::Repeated => Err(fault("Recovery certificate repeats an inventory object")),
            Inventory::Accept => Ok(()),
        }
    }

    fn check_body_header(&self) -> Result<()> {
        use recovery_step::Header;
        match recovery_step::header_step(
            recovery_step::cut_time_within_bucket(self.through_time.0, self.bucket_time.0),
            recovery_step::erase_in_cut(self.open_erase, self.through_version),
            recovery_step::certificate_base_valid(self.base.first, self.base.last, self.certified.revision),
        ) {
            Header::Late => Err(fault("A recovery cut is later than its bucket admission time")),
            Header::Erase => Err(fault("A recovery certificate names an open erase outside its cut")),
            Header::Base => Err(fault("Recovery certificate has an invalid base or family identity")),
            Header::Accept => Ok(()),
        }
    }

    fn check_suffix_continuity(&self) -> Result<()> {
        use recovery_step::Suffix;
        let extents: Vec<_> = self.suffix.iter().map(|object| (object.first, object.last)).collect();
        match recovery_step::suffix(self.base.last, &extents, self.through) {
            Suffix::Gap => Err(fault("Recovery certificate does not cover a contiguous suffix")),
            Suffix::Elsewhere => Err(fault("Recovery inventory does not reach the certified cut")),
            Suffix::Reaches => Ok(()),
        }
    }

    pub fn check_image_cut(&self, physical: Lsn, logical: TimedCut) -> Result<()> {
        let same_basis = logical.basis.is_at(*self.bucket.database.as_bytes(), self.through_version);
        if !recovery_step::image_cut_matches(
            same_basis, physical.0, self.through, logical.system_time.0, self.through_time.0,
        ) {
            return Err(fault("The checked recovery image disagrees with the certified database, log cut or time"));
        }
        Ok(())
    }
}

/// What a checked database certificate read established, without its opening: the data a partner Cell's Control
/// relays to the operator. It proves nothing by itself; only the recovery node that checked it constructs one from a
/// [`VerifiedCertificateRead`], and Control receives it over the authenticated peer channel it dialed.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CertificateReadReport {
    /// The signed database certificate whose digest the Cell manifest records.
    pub certificate: Vec<u8>,
    pub certified_head: HeadIdentity,
    pub checked_head: HeadIdentity,
    pub cut: TimedCut,
    pub bucket: Bucket,
    pub bucket_end: Timestamp,
    pub bucket_time: Timestamp,
    pub writer_epoch: NonZeroU64,
    pub covered_log_position: u64,
    pub witnessed_now: Timestamp,
}

#[derive(Debug)]
pub enum CertificateReadRefusal {
    Unavailable(Anomaly),
    Integrity(Anomaly),
}

impl From<Anomaly> for CertificateReadRefusal {
    fn from(error: Anomaly) -> Self {
        if recovery_step::refusal_is_integrity(
            matches!(error.kind, Kind::Fault(_)),
            matches!(error.kind, Kind::Incorrect(_)),
            error.has_detail(public::MISSING_OBJECT),
        ) {
            Self::Integrity(error)
        } else {
            Self::Unavailable(error)
        }
    }
}
