//! The certified per-database recovery image: the one format of every object a database certificate inventories.
//!
//! A database certificate inventories one base object and a contiguous suffix of log objects, all under the bucket's
//! outer AEAD and all under one attempt scope of the Cell's recovery prefix.
//! The base holds the database's plaintext catalog closure at one applied keeper position, with the logical cut, the
//! issuer marks and the retirement effects that closure already reflects.
//! Each suffix object holds the committed batches of a contiguous keeper position range above the base.
//! Every object is canonical CBOR, tagged with its format domain, and decodes only when it is consumed exactly.
//! The checked image carries no source key: the replacement Cell seals its history under its own keys.

use std::{collections::BTreeMap, convert::Infallible, num::NonZeroU64};

use minicbor::{Decoder, Encoder, encode::Error};
use rtdb_crypto::Signer;
use rtdb_value::{
    coord::{Cut, Lsn, TimedCut},
    error::Result,
    timestamp::Timestamp,
};
use sha2::{Digest, Sha256};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{
    Bucket, CertificateBody, CertifiedShipment, HeadIdentity, IssuerMark, Object, RecoveryActivation, RecoveryAuthority,
    RecoveryCustody, RecoveryImage, RecoveryImageBuilder, cell::DatabaseCut,
    cose::{array, decode_mark, fixed, list, uuid},
    fault, prepare_shipment, seal_object,
};
use crate::family_head::FamilyHead;

const BASE_DOMAIN: &str = "rtdb/recovery/image-base/v1";
const SUFFIX_DOMAIN: &str = "rtdb/recovery/image-suffix/v1";

type Cbor = Encoder<Vec<u8>>;

/// One plaintext catalog unit of the base closure, named as the source catalog names it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ImageUnit {
    pub name: String,
    pub bytes: Zeroizing<Vec<u8>>,
}

/// The database's catalog closure at one applied keeper position.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ImageBase {
    pub database: Uuid,
    /// The applied keeper position the closure reflects.
    pub position: u64,
    /// The logical history cut of the closure, in the source database's own version space.
    pub cut: TimedCut,
    /// Strictly ordered by issuer.
    pub issuer_marks: Vec<IssuerMark>,
    /// Strictly ordered retirement effects the closure already reflects.
    pub retired_effects: Vec<[u8; 32]>,
    pub catalog_root: [u8; 32],
    /// Strictly ordered by name.
    pub units: Vec<ImageUnit>,
}

/// One committed batch at its keeper position and logical coordinate.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ImageRecord {
    pub position: u64,
    pub version: u64,
    pub system_time: Timestamp,
    pub batch: Zeroizing<Vec<u8>>,
}

/// A contiguous, non-empty range of committed batches above the base.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ImageSuffix {
    pub database: Uuid,
    pub records: Vec<ImageRecord>,
}

impl ImageBase {
    pub fn encode(&self) -> Result<Zeroizing<Vec<u8>>> {
        self.check()?;
        let mut out = Encoder::new(Vec::new());
        self.write(&mut out).map_err(|_| fault("Recovery image base could not be encoded"))?;
        Ok(Zeroizing::new(out.into_writer()))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut input = Decoder::new(bytes);
        let decoded = Self::read(&mut input)
            .filter(|_| input.position() == bytes.len())
            .ok_or_else(|| fault("Recovery image base is not canonical"))?;
        decoded.check()?;
        Ok(decoded)
    }

    fn check(&self) -> Result<()> {
        if self.database.is_nil()
            || self.position == 0
            || self.cut.basis.database_id() != *self.database.as_bytes()
            || self.cut.system_time == Timestamp::MIN
            || !self.issuer_marks.windows(2).all(|pair| pair[0].issuer < pair[1].issuer)
            || self.issuer_marks.iter().any(|mark| mark.issuer.is_nil())
            || !self.retired_effects.windows(2).all(|pair| pair[0] < pair[1])
            || !self.units.windows(2).all(|pair| pair[0].name < pair[1].name)
            || self.units.iter().any(|unit| unit.name.is_empty())
        {
            return Err(fault("Recovery image base has invalid coordinates or ordering"));
        }
        Ok(())
    }

    fn write(&self, out: &mut Cbor) -> std::result::Result<(), Error<Infallible>> {
        out.array(8)?
            .str(BASE_DOMAIN)?
            .bytes(self.database.as_bytes())?
            .u64(self.position)?;
        write_cut(out, self.cut)?;
        out.array(self.issuer_marks.len() as u64)?;
        for mark in &self.issuer_marks {
            out.array(3)?.bytes(mark.issuer.as_bytes())?.u64(mark.position)?.bytes(&mark.chain)?;
        }
        out.array(self.retired_effects.len() as u64)?;
        for effect in &self.retired_effects {
            out.bytes(effect)?;
        }
        out.bytes(&self.catalog_root)?.array(self.units.len() as u64)?;
        for unit in &self.units {
            out.array(2)?.str(&unit.name)?.bytes(&unit.bytes)?;
        }
        Ok(())
    }

    fn read(input: &mut Decoder<'_>) -> Option<Self> {
        array(input, 8)?;
        (input.str().ok()? == BASE_DOMAIN).then_some(())?;
        Some(Self {
            database: uuid(input)?,
            position: input.u64().ok()?,
            cut: read_cut(input)?,
            issuer_marks: list(input, decode_mark)?,
            retired_effects: list(input, fixed::<32>)?,
            catalog_root: fixed(input)?,
            units: list(input, |input| {
                array(input, 2)?;
                Some(ImageUnit {
                    name: input.str().ok()?.to_owned(),
                    bytes: Zeroizing::new(input.bytes().ok()?.to_vec()),
                })
            })?,
        })
    }
}

impl ImageSuffix {
    pub fn first(&self) -> Option<u64> {
        self.records.first().map(|record| record.position)
    }

    pub fn last(&self) -> Option<u64> {
        self.records.last().map(|record| record.position)
    }

    pub fn encode(&self) -> Result<Zeroizing<Vec<u8>>> {
        if self.database.is_nil() || self.records.is_empty() {
            return Err(fault("Recovery image suffix needs its database and at least one batch"));
        }
        let mut out = Encoder::new(Vec::new());
        self.write(&mut out).map_err(|_| fault("Recovery image suffix could not be encoded"))?;
        Ok(Zeroizing::new(out.into_writer()))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut input = Decoder::new(bytes);
        Self::read(&mut input)
            .filter(|suffix| input.position() == bytes.len() && !suffix.database.is_nil() && !suffix.records.is_empty())
            .ok_or_else(|| fault("Recovery image suffix is not canonical"))
    }

    fn write(&self, out: &mut Cbor) -> std::result::Result<(), Error<Infallible>> {
        out.array(3)?
            .str(SUFFIX_DOMAIN)?
            .bytes(self.database.as_bytes())?
            .array(self.records.len() as u64)?;
        for record in &self.records {
            out.array(4)?
                .u64(record.position)?
                .u64(record.version)?
                .i64(record.system_time.0)?
                .bytes(&record.batch)?;
        }
        Ok(())
    }

    fn read(input: &mut Decoder<'_>) -> Option<Self> {
        array(input, 3)?;
        (input.str().ok()? == SUFFIX_DOMAIN).then_some(())?;
        Some(Self {
            database: uuid(input)?,
            records: list(input, |input| {
                array(input, 4)?;
                Some(ImageRecord {
                    position: input.u64().ok()?,
                    version: input.u64().ok()?,
                    system_time: Timestamp(input.i64().ok()?),
                    batch: Zeroizing::new(input.bytes().ok()?.to_vec()),
                })
            })?,
        })
    }
}

fn write_cut(out: &mut Cbor, cut: TimedCut) -> std::result::Result<(), Error<Infallible>> {
    out.array(3)?
        .bytes(&cut.basis.database_id())?
        .u64(cut.basis.version().0)?
        .i64(cut.system_time.0)?;
    Ok(())
}

fn read_cut(input: &mut Decoder<'_>) -> Option<TimedCut> {
    array(input, 3)?;
    let database = fixed::<16>(input)?;
    let version = input.u64().ok()?;
    Some(TimedCut { basis: Cut::new(database, version), system_time: Timestamp(input.i64().ok()?) })
}

/// One closure effect applied to the certified image after its basis, in committed issuer order.
#[derive(Debug)]
pub struct AppliedClosure {
    pub issuer: Uuid,
    pub position: u64,
    pub effect: Zeroizing<Vec<u8>>,
}

/// A base and contiguous suffix authenticated against one database certificate, with the closure effects applied since.
#[derive(Debug)]
pub struct CertifiedImage {
    base: ImageBase,
    suffix: Vec<ImageRecord>,
    physical: Lsn,
    logical: TimedCut,
    closures: Vec<AppliedClosure>,
}

impl CertifiedImage {
    pub fn database(&self) -> Uuid {
        self.base.database
    }

    pub fn base(&self) -> &ImageBase {
        &self.base
    }

    /// Committed batches above the base, in keeper position order.
    pub fn suffix(&self) -> &[ImageRecord] {
        &self.suffix
    }

    /// Closure effects the replacement must apply before serving, in the order they were applied.
    pub fn closures(&self) -> &[AppliedClosure] {
        &self.closures
    }

    /// Refuse an image whose database, keeper position or cut time disagrees with the certified database cut.
    pub fn check_certified(&self, cut: &DatabaseCut) -> Result<()> {
        if self.base.database != cut.bucket.database
            || self.physical != Lsn(cut.covered_position)
            || self.logical.basis.database_id() != *cut.bucket.database.as_bytes()
            || self.logical.system_time != cut.covered_time
        {
            return Err(fault("The recovery image disagrees with its certified database cut"));
        }
        Ok(())
    }
}

impl RecoveryImage for CertifiedImage {
    fn cut(&self) -> (Lsn, TimedCut) {
        (self.physical, self.logical)
    }

    fn base_issuer_marks(&self) -> &[IssuerMark] {
        &self.base.issuer_marks
    }

    fn apply_closure(&mut self, issuer: Uuid, position: u64, bytes: &[u8]) -> Result<()> {
        let previous = self.closures.iter().rev().find(|closure| closure.issuer == issuer).map(|closure| closure.position);
        let base = self.base.issuer_marks.iter().find(|mark| mark.issuer == issuer).map(|mark| mark.position);
        if issuer.is_nil() || previous.or(base).is_some_and(|after| position <= after) {
            return Err(fault("A recovery closure does not advance its issuer on the image"));
        }
        self.closures.push(AppliedClosure { issuer, position, effect: Zeroizing::new(bytes.to_vec()) });
        Ok(())
    }

    fn certified_basis_covers_retirement(&self, effect: [u8; 32]) -> Result<bool> {
        Ok(self.base.retired_effects.binary_search(&effect).is_ok())
    }
}

/// The production builder: decodes the base and suffix objects and checks their coordinates against the inventory.
#[derive(Clone, Copy, Debug, Default)]
pub struct CertifiedImageBuilder;

#[async_trait::async_trait]
impl RecoveryImageBuilder for CertifiedImageBuilder {
    type Image = CertifiedImage;

    async fn build(
        &self, bucket: &Bucket, base: &Object, suffix: &[Object], objects: Vec<Zeroizing<Vec<u8>>>,
    ) -> Result<CertifiedImage> {
        if objects.len() != suffix.len() + 1 {
            return Err(fault("Recovery image objects disagree with the certified inventory"));
        }
        let mut objects = objects.into_iter();
        let opened = ImageBase::decode(&objects.next().ok_or_else(|| fault("Recovery image has no base"))?)?;
        if opened.database != bucket.database || opened.position != base.first || base.first != base.last {
            return Err(fault("Recovery image base disagrees with its certified inventory entry"));
        }
        let mut physical = opened.position;
        let mut logical = opened.cut;
        let mut records = Vec::new();
        for (object, bytes) in suffix.iter().zip(objects) {
            let extent = ImageSuffix::decode(&bytes)?;
            if extent.database != bucket.database
                || extent.first() != Some(object.first)
                || extent.last() != Some(object.last)
            {
                return Err(fault("Recovery image suffix disagrees with its certified inventory entry"));
            }
            for record in extent.records {
                if physical.checked_add(1) != Some(record.position)
                    || record.version <= logical.basis.version().0
                    || record.system_time < logical.system_time
                {
                    return Err(fault("Recovery image suffix is not contiguous above its base"));
                }
                physical = record.position;
                logical = TimedCut { basis: Cut::new(*bucket.database.as_bytes(), record.version), system_time: record.system_time };
                records.push(record);
            }
        }
        Ok(CertifiedImage { base: opened, suffix: records, physical: Lsn(physical), logical, closures: Vec::new() })
    }
}

/// Object names of one shipment attempt. Every attempt has its own scope, so a fresh seal never meets the immutable
/// bytes of an earlier attempt, and the Cell manifest's distinct-scope rule holds per database.
pub struct ImageLayout {
    scope: String,
}

impl ImageLayout {
    pub fn new(prefix: &str, database: Uuid, through: u64, attempt: Uuid) -> Result<Self> {
        if prefix.is_empty() || prefix.ends_with('/') || database.is_nil() || attempt.is_nil() {
            return Err(fault("Invalid recovery image layout"));
        }
        Ok(Self { scope: format!("{prefix}/{}/{through:016x}-{}", database.simple(), attempt.simple()) })
    }

    pub fn certificate(&self) -> String {
        format!("{}/certificate", self.scope)
    }

    pub fn base(&self) -> String {
        format!("{}/base", self.scope)
    }

    pub fn suffix(&self, first: u64) -> String {
        format!("{}/suffix-{first:016x}", self.scope)
    }
}

/// One database's plaintext capture at the exact barrier cut, with the writer tenure and family revision it is signed at.
pub struct ImageCapture {
    pub bucket: Bucket,
    pub writer_epoch: NonZeroU64,
    pub certified: HeadIdentity,
    pub base: ImageBase,
    pub suffix: Vec<ImageSuffix>,
}

impl ImageCapture {
    /// The keeper position and logical time the capture reaches.
    pub fn through(&self) -> (u64, Timestamp) {
        self.suffix
            .iter()
            .flat_map(|extent| extent.records.last())
            .last()
            .map_or((self.base.position, self.base.cut.system_time), |record| (record.position, record.system_time))
    }
}

/// Seal one capture under the live bucket key, then prepare its signed certificate through [`prepare_shipment`].
/// The returned shipment publishes the certificate only after every object reads back from both regions.
pub async fn prepare_image_shipment(
    active: &RecoveryActivation, family: &FamilyHead, capture: ImageCapture, prefix: &str, attempt: Uuid,
    writer: &dyn Signer, custody: &dyn RecoveryCustody, authority: &dyn RecoveryAuthority,
) -> Result<CertifiedShipment> {
    let (through, through_time) = capture.through();
    let ImageCapture { bucket, writer_epoch, certified, base, suffix } = capture;
    let layout = ImageLayout::new(prefix, bucket.database, through, attempt)?;
    let live = authority.eligible_bucket(&bucket).await?;
    live.check_cut(&bucket, through)?;
    let mut sealed_objects = BTreeMap::new();
    let mut seal = |locator: String, first: u64, last: u64, plain: &[u8]| -> Result<Object> {
        let sealed = seal_object(active, &bucket, &locator, &live.key, plain)?;
        let object = Object {
            locator: locator.clone(),
            sha256: Sha256::digest(&sealed).into(),
            size: NonZeroU64::new(sealed.len() as u64).ok_or_else(|| fault("A sealed recovery object is empty"))?,
            first,
            last,
        };
        sealed_objects.insert(locator, sealed);
        Ok(object)
    };
    let base_object = seal(layout.base(), base.position, base.position, base.encode()?.as_slice())?;
    let mut suffix_objects = Vec::with_capacity(suffix.len());
    for extent in &suffix {
        let (Some(first), Some(last)) = (extent.first(), extent.last()) else {
            return Err(fault("Recovery image suffix needs at least one batch"));
        };
        suffix_objects.push(seal(layout.suffix(first), first, last, extent.encode()?.as_slice())?);
    }
    drop(seal);
    drop(live);
    let body = CertificateBody {
        bucket,
        writer_epoch,
        through,
        through_time,
        base: base_object,
        base_marks: base.issuer_marks.clone(),
        suffix: suffix_objects,
        certified,
    };
    prepare_shipment(
        active, family, body, writer, custody, authority, &layout.certificate(), &sealed_objects, &CertifiedImageBuilder,
    )
    .await
}

#[cfg(test)]
mod tests;
