//! The certified per-database recovery image: the one format of every object a database certificate inventories.
//!
//! A database certificate inventories one base object and a contiguous suffix of log objects by their plaintext digests,
//! all under one attempt scope of the Cell's recovery prefix.
//! Each region holds its own seal of every object under the bucket's outer AEAD with that region's bucket generation,
//! so destroying one region's generation erases that region's copy alone.
//! The base holds the database's plaintext catalog closure at one applied keeper position, with the logical cut, the
//! issuer marks and the retirement effects that closure already reflects; the closure also holds every file a catalog
//! publication of the suffix names, which a flush or compaction above the base root wrote.
//! Each suffix object holds the committed batches of a contiguous keeper position range above the base.
//! Every object is canonical CBOR, tagged with its format domain, and decodes only when it is consumed exactly.
//! The checked image carries no key. A replacement inherits the source's lineage, whose key reaches the replacement
//! Cell only through [`super::RecoveryAuthority::inherited_lineage`] and is wrapped there under that Cell's own key home.
//! The base also carries the source database's immutable birth facts, its lineage policy and tenant access with the explicit
//! Erase and Export ceilings, so a replacement inherits them from certified history and never from its caller.
//! It carries the family founder's stale-work bound as the source Cell's Control held it at capture, from which the
//! replacement Cell re-establishes the inherited family's founder authority.
//! It carries every region the family was taken from before, so that a loss of the source does not forget an earlier one.
//! It carries the source's erases that have no receipt yet, because the source's ledger goes with its region.
//! The base's issuer marks and retirement effects are what the closure already reflects; every closure committed to the
//! family head after them is applied to the checked image as the family erase its effect encodes
//! ([`super::family_state::FamilyEraseEffect`]), and the replacement owes each a resolution of its own history.

/// A recovery image holds an erase in its suffix, or names an open one, that the family head does not hold. Nothing would tell
/// the other databases of the family, which can hold the erased rows too, and below the base root the replacement would serve
/// them itself. So no replacement is born from the image.
pub const RECOVERY_ERASE_UNSEALED: rtdb_value::error::Code =
    rtdb_value::error::public::INCOMPLETE_HISTORY.named("rtdb.writer/recovery-erase-unsealed");

/// Recovery images that no import accepts, because an erase of whole rows has no receipt yet: one for each such image. If the
/// region is lost meanwhile, the database does not come back.
pub const RECOVERY_IMAGE_NOT_COVERED_TOTAL: &str = "rtdb_recovery_image_not_covered_total";

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod image_step;
use std::{collections::BTreeMap, num::NonZeroU64};

use rtdb_crypto::cbor::{Reader, Writer};
use rtdb_crypto::Signer;
use rtdb_domain::{
    names::CellName,
    tenant::{AccountIncarnation, KeyGrant, KeyGrants, ExtendedRights, PrincipalIdentity, DatabaseAudience},
};
use rtdb_storage_encoding::{coord::{Cut, Lsn, TimedCut}, counter::follows};
use rtdb_value::{error::Result, timestamp::Timestamp};
use rtdb_domain::birth_terms::{Audience, AudienceSeed, BirthStatement, BirthTerms};
use sha2::{Digest, Sha256};
use uuid::Uuid;
use zeroize::Zeroizing;

use rtdb_recovery_proof::{
    Bucket, CertificateBody, HeldRows, Object, cell::DatabaseCut, cose::{array, fixed, list, uuid},
    replaced::{DestroyedRegion, ReplacedRegions},
};
use crate::family_head::recovery::{
    CertifiedShipment, HeadIdentity, RecoveryActivation, RecoveryAuthority, RecoveryCustody, RecoveryImage,
    RecoveryImageBuilder, fault, prepare_shipment,
};
use super::family_state::FamilyEraseEffect;
use rtdb_recovery_proof::fence_step::closure_follows;
use crate::family_head::FamilyHead;

const BASE_DOMAIN: &str = "rtdb/recovery/image-base/v15";
const SUFFIX_DOMAIN: &str = "rtdb/recovery/image-suffix/v2";
const BINDING_DOMAIN: &str = "rtdb/recovery/image-binding/v1";

/// What makes the inventoried digest of an image object hide the object. The digest of the base and the digest of the
/// certificate, which covers every object's digest, stay in the birth of a replacement after the bucket has expired and the
/// objects are gone. A suffix object can hold one small batch, so an unsalted digest would confirm a guess of an erased row.
/// Every object draws its own salt, and the object is its only stored copy, so the salt goes with the object.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct ImageSalt([u8; 32]);

impl ImageSalt {
    /// Lets a test encode an object that it never ships. Every shipped object still draws its own.
    #[cfg(any(test, feature = "test-support"))]
    pub const FIXTURE: Self = Self([0x5a; 32]);

    pub fn draw(entropy: &dyn bijection_effects::Entropy) -> Result<Self> {
        let mut salt = [0; 32];
        entropy.fill_bytes(&mut salt).map_err(|_| rtdb_value::errors::entropy_failed())?;
        Self::checked(salt).ok_or_else(|| fault("A recovery image object has no salt"))
    }

    fn checked(salt: [u8; 32]) -> Option<Self> { (salt != [0; 32]).then_some(Self(salt)) }

    fn write(&self, out: &mut Writer) { out.bytes(&self.0); }

    /// Nothing reads a salt after the digest of the object was checked, so a reader only refuses an object without one.
    fn skip(input: &mut Reader<'_>) -> Option<()> { Self::checked(fixed(input)?).map(|_| ()) }
}

impl std::fmt::Debug for ImageSalt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("ImageSalt(..)") }
}

/// One plaintext catalog unit of the base closure, named as the source catalog names it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ImageUnit {
    pub name: String,
    /// Digest of the source unit's stored ciphertext, paired with the plaintext opened from that ciphertext.
    pub sealed_digest: [u8; 32],
    pub bytes: Zeroizing<Vec<u8>>,
}

/// The source database's tenant access as its birth decided it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ImageAccess {
    /// The source had no recorded access and served no tenant.
    Closed,
    Hidden,
    Open,
    Restricted { identities: DatabaseAudience, ceilings: KeyGrants },
}

/// The immutable birth facts of the source database, named in the realm of the Cell that served it.
/// Birth-gated rights (Erase and Export beyond an assignment root's ceiling) apply only where these facts extend them.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ImageBirth {
    pub realm: CellName,
    pub access: ImageAccess,
    /// What the source's birth states. The replacement's birth repeats it.
    pub statement: BirthStatement,
    /// The seed of the salt under which the source's birth signs its audience. The replacement keeps it, since it admits the same people.
    pub audience_seed: AudienceSeed,
}

impl ImageBirth {
    /// The same facts as the replacement Cell `to` names them: every stable assigned key keeps its audience membership
    /// and its exact ceiling ([`DatabaseAudience::rebased`]). An audience that admitted no one is closed there.
    pub fn rebased(&self, to: &CellName) -> Result<Self> {
        let access = match &self.access {
            ImageAccess::Restricted { identities, ceilings } => {
                match identities.rebased(&self.realm, to) {
                    None => ImageAccess::Closed,
                    Some(identities) => {
                        let ceilings = ceilings.rebased(&self.realm, to)?;
                        ceilings.require_within(&identities)?;
                        ImageAccess::Restricted { identities, ceilings }
                    }
                }
            }
            other => other.clone(),
        };
        Ok(Self { realm: to.clone(), access, statement: self.statement, audience_seed: self.audience_seed })
    }

    /// What the birth of a replacement in the Cell `to` signs: the source's statement, and the digest of the source's
    /// audience as that Cell names it.
    pub fn replacement_terms(&self, to: &CellName) -> Result<BirthTerms> {
        let renamed = self.rebased(to)?;
        Ok(renamed.statement.over(match &renamed.access {
            ImageAccess::Closed | ImageAccess::Hidden => Audience::Closed,
            ImageAccess::Open => Audience::Open,
            ImageAccess::Restricted { identities, ceilings } => Audience::Restricted { identities, ceilings },
        }, self.audience_seed.salt()))
    }

    fn check(&self) -> bool {
        image_step::audience_valid(match &self.access {
            ImageAccess::Restricted { identities, ceilings } => Some(ceilings.require_within(identities).is_ok()),
            ImageAccess::Closed | ImageAccess::Hidden | ImageAccess::Open => None,
        })
    }
}

/// The database's catalog closure at one applied keeper position.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ImageBase {
    pub database: Uuid,
    /// The applied keeper position the closure reflects.
    pub position: u64,
    /// The logical history cut of the closure, in the source database's own version space.
    pub cut: TimedCut,
    /// Strictly ordered retirement effects the closure already reflects.
    pub retired_effects: Vec<[u8; 32]>,
    pub catalog_root: [u8; 32],
    /// The source's framed catalog publication at `position`, whose root `catalog_root` names: the frontier, chain
    /// and fold digests and floors a catalog opens with.
    pub root_publish: Vec<u8>,
    /// Every page and file the catalog root reaches, and every file a catalog publication of the suffix names, so the
    /// suffix folds over these units alone. Strictly ordered by name.
    pub units: Vec<ImageUnit>,
    /// The source's erases at or below the certified cut that have no receipt yet, as `rtdb_erase_ledger::carried` encodes them.
    /// A source without one still says so, and an image that says nothing is refused.
    pub open_erases: Zeroizing<Vec<u8>>,
    pub birth: ImageBirth,
    /// The family founder's stale-work bound in the source Cell at capture.
    pub founder: FounderBound,
    /// The lost regions the source's own family was imported from, whose copies the replacement's erases wait for as well.
    pub replaced: ReplacedRegions,
    /// What the source's Control took of those regions: each is stated destroyed, in the order of `replaced`. The Control
    /// that imports the image signs each for its own Cell.
    pub destroyed: Vec<DestroyedRegion>,
}

/// The family founder's stale-work authority as the source Cell's Control held it when the image was captured.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FounderBound {
    /// The source Cell held no founder entry for the family.
    Unregistered,
    /// A signed founder entry with no declared bound.
    Undeclared,
    /// A signed founder entry with this declared bound, in microseconds.
    Declared(u64),
}

const FOUNDER_UNREGISTERED: u8 = 0;
const FOUNDER_UNDECLARED: u8 = 1;
const FOUNDER_DECLARED: u8 = 2;

fn write_founder(out: &mut Writer, founder: FounderBound) {
    let (tag, micros) = match founder {
        FounderBound::Unregistered => (FOUNDER_UNREGISTERED, 0),
        FounderBound::Undeclared => (FOUNDER_UNDECLARED, 0),
        FounderBound::Declared(micros) => (FOUNDER_DECLARED, micros),
    };
    out.array(2).u8(tag).u64(micros);
}

fn read_founder(input: &mut Reader<'_>) -> Option<FounderBound> {
    array(input, 2)?;
    match (input.u8()?, input.u64()?) {
        (FOUNDER_UNREGISTERED, 0) => Some(FounderBound::Unregistered),
        (FOUNDER_UNDECLARED, 0) => Some(FounderBound::Undeclared),
        (FOUNDER_DECLARED, micros) => Some(FounderBound::Declared(micros)),
        _ => None,
    }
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
    pub fn encode(&self, salt: &ImageSalt) -> Result<Zeroizing<Vec<u8>>> {
        self.check()?;
        let mut out = Writer::new();
        self.write(salt, &mut out);
        Ok(Zeroizing::new(out.finish()))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut input = Reader::new(bytes);
        let decoded = Self::read(&mut input)
            .filter(|_| input.finished())
            .ok_or_else(|| fault("Recovery image base is not canonical"))?;
        decoded.check()?;
        Ok(decoded)
    }

    fn check(&self) -> Result<()> {
        if !self.valid_base() {
            return Err(fault("Recovery image base has invalid coordinates or ordering"));
        }
        Ok(())
    }

    fn valid_base(&self) -> bool {
        image_step::base_coordinates(
            self.database.is_nil(), self.position, self.cut.basis.database_id() == *self.database.as_bytes(),
            self.cut.system_time == Timestamp::MIN,
        ) && image_step::base_contents(self.root_publish.len(), self.open_erases.len())
            && image_step::base_catalog(
                self.retired_effects.is_sorted_by(|a, b| a < b),
                self.units.is_sorted_by(|a, b| a.name < b.name),
                self.units.iter().any(|unit| unit.name.is_empty()),
                self.birth.check(), self.replaced.admits(&self.destroyed),
            )
    }

    fn write(&self, salt: &ImageSalt, out: &mut Writer) {
        out.array(15).str(BASE_DOMAIN);
        salt.write(out);
        out.bytes(self.database.as_bytes())
            .u64(self.position);
        write_cut(out, self.cut);
        out.array(self.retired_effects.len() as u64);
        for effect in &self.retired_effects {
            out.bytes(effect);
        }
        self.write_catalog(out);
    }

    fn write_catalog(&self, out: &mut Writer) {
        out.bytes(&self.catalog_root).bytes(&self.root_publish).array(self.units.len() as u64);
        for unit in &self.units {
            out.array(3).str(&unit.name).bytes(&unit.sealed_digest).bytes(&unit.bytes);
        }
        out.bytes(&self.open_erases);
        write_birth(out, &self.birth);
        write_founder(out, self.founder);
        self.replaced.write(out);
        out.array(self.destroyed.len() as u64);
        for stated in &self.destroyed {
            stated.write(out);
        }
    }

    fn read(input: &mut Reader<'_>) -> Option<Self> {
        array(input, 15)?;
        (input.str()? == BASE_DOMAIN).then_some(())?;
        ImageSalt::skip(input)?;
        Some(Self {
            database: uuid(input)?,
            position: input.u64()?,
            cut: read_cut(input)?,
            retired_effects: list(input, fixed::<32>)?,
            catalog_root: fixed(input)?,
            root_publish: input.bytes()?.to_vec(),
            units: list(input, |input| {
                array(input, 3)?;
                Some(ImageUnit {
                    name: input.str()?.to_owned(),
                    sealed_digest: fixed(input)?,
                    bytes: Zeroizing::new(input.bytes()?.to_vec()),
                })
            })?,
            open_erases: Zeroizing::new(input.bytes()?.to_vec()),
            birth: read_birth(input)?,
            founder: read_founder(input)?,
            replaced: ReplacedRegions::read(input)?,
            destroyed: list(input, DestroyedRegion::read)?,
        })
    }
}

const ACCESS_CLOSED: u8 = 0;
const ACCESS_HIDDEN: u8 = 1;
const ACCESS_OPEN: u8 = 2;
const ACCESS_RESTRICTED: u8 = 3;
const SELECTOR_LOCAL: u8 = 0;
const SELECTOR_OIDC: u8 = 1;
const SELECTOR_KEY: u8 = 2;

fn write_birth(out: &mut Writer, birth: &ImageBirth) {
    out.array(4).str(birth.realm.as_str())
        .bytes(&birth.statement.bytes()).bytes(&birth.audience_seed.bytes());
    match &birth.access {
        ImageAccess::Closed => { out.array(1).u8(ACCESS_CLOSED); }
        ImageAccess::Hidden => { out.array(1).u8(ACCESS_HIDDEN); }
        ImageAccess::Open => { out.array(1).u8(ACCESS_OPEN); }
        ImageAccess::Restricted { identities, ceilings } => {
            write_restricted(out, identities, ceilings);
        }
    }
}

fn write_restricted(out: &mut Writer, identities: &DatabaseAudience, ceilings: &KeyGrants) {
    out.array(3).u8(ACCESS_RESTRICTED).array(identities.selectors().len() as u64);
    for selector in identities.selectors() {
        write_selector(out, selector);
    }
    out.array(ceilings.entries().len() as u64);
    for ceiling in ceilings.entries() {
        out.array(3);
        write_selector(out, &ceiling.identity);
        out.bool(ceiling.rights.erase).bool(ceiling.rights.export);
    }
}

fn write_selector(out: &mut Writer, selector: &PrincipalIdentity) {
    match selector {
        PrincipalIdentity::Local { realm, subject, incarnation } =>
            out.array(4).u8(SELECTOR_LOCAL).str(realm.as_str()).str(subject).bytes(incarnation.as_bytes()),
        PrincipalIdentity::Oidc { issuer, subject } => out.array(3).u8(SELECTOR_OIDC).str(issuer).str(subject),
        PrincipalIdentity::CapabilityKey { cell, key_digest } =>
            out.array(3).u8(SELECTOR_KEY).str(cell.as_str()).bytes(key_digest),
    };
}

fn read_birth(input: &mut Reader<'_>) -> Option<ImageBirth> {
    array(input, 4)?;
    let realm = super::witness_step::decoded_field(CellName::try_from(input.str()?.to_owned()))?;
    let statement = BirthStatement::from_slice(input.bytes()?)?;
    let audience_seed = AudienceSeed::new(input.bytes()?.try_into().ok()?);
    let access = read_access(input)?;
    Some(ImageBirth { realm, access, statement, audience_seed })
}

fn read_access(input: &mut Reader<'_>) -> Option<ImageAccess> {
    let fields = input.array()?;
    Some(match (input.u8()?, fields) {
        (ACCESS_CLOSED, 1) => ImageAccess::Closed,
        (ACCESS_HIDDEN, 1) => ImageAccess::Hidden,
        (ACCESS_OPEN, 1) => ImageAccess::Open,
        (ACCESS_RESTRICTED, 3) => read_restricted(input)?,
        _ => return None,
    })
}

fn read_restricted(input: &mut Reader<'_>) -> Option<ImageAccess> {
    let selectors = list(input, read_selector)?;
    let ceilings = list(input, |input| {
        array(input, 3)?;
        let identity = read_selector(input)?;
        Some(KeyGrant { identity, rights: ExtendedRights { erase: input.bool()?, export: input.bool()? } })
    })?;
    // Canonical: both lists strictly in the order their sets keep.
    if !image_step::ordered_audience(selectors.is_sorted_by(|a, b| a < b), ceilings.is_sorted_by(|a, b| a < b)) {
        return None;
    }
    Some(ImageAccess::Restricted {
        identities: super::witness_step::decoded_field(DatabaseAudience::try_from(selectors.into_iter().collect::<std::collections::BTreeSet<_>>()))?,
        ceilings: super::witness_step::decoded_field(KeyGrants::try_from(ceilings))?,
    })
}

fn read_selector(input: &mut Reader<'_>) -> Option<PrincipalIdentity> {
    let fields = input.array()?;
    Some(match (input.u8()?, fields) {
        (SELECTOR_LOCAL, 4) => PrincipalIdentity::Local {
            realm: super::witness_step::decoded_field(CellName::try_from(input.str()?.to_owned()))?, subject: input.str()?.to_owned(),
            incarnation: AccountIncarnation::from_bytes(fixed(input)?),
        },
        (SELECTOR_OIDC, 3) => PrincipalIdentity::Oidc { issuer: input.str()?.to_owned(), subject: input.str()?.to_owned() },
        (SELECTOR_KEY, 3) => PrincipalIdentity::CapabilityKey {
            cell: super::witness_step::decoded_field(CellName::try_from(input.str()?.to_owned()))?, key_digest: fixed(input)?,
        },
        _ => return None,
    })
}

impl ImageSuffix {
    pub fn first(&self) -> Option<u64> {
        self.records.first().map(|record| record.position)
    }

    pub fn last(&self) -> Option<u64> {
        self.records.last().map(|record| record.position)
    }

    pub fn encode(&self, salt: &ImageSalt) -> Result<Zeroizing<Vec<u8>>> {
        if !image_step::suffix_valid(self.database.is_nil(), self.records.len()) {
            return Err(fault("Recovery image suffix needs its database and at least one batch"));
        }
        let mut out = Writer::new();
        self.write(salt, &mut out);
        Ok(Zeroizing::new(out.finish()))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut input = Reader::new(bytes);
        Self::read(&mut input)
            .filter(|suffix| image_step::suffix_complete(input.finished(), image_step::suffix_valid(suffix.database.is_nil(), suffix.records.len())))
            .ok_or_else(|| fault("Recovery image suffix is not canonical"))
    }

    fn write(&self, salt: &ImageSalt, out: &mut Writer) {
        out.array(4).str(SUFFIX_DOMAIN);
        salt.write(out);
        out.bytes(self.database.as_bytes())
            .array(self.records.len() as u64);
        for record in &self.records {
            out.array(4)
                .u64(record.position)
                .u64(record.version)
                .i64(record.system_time.0)
                .bytes(&record.batch);
        }
    }

    fn read(input: &mut Reader<'_>) -> Option<Self> {
        array(input, 4)?;
        (input.str()? == SUFFIX_DOMAIN).then_some(())?;
        ImageSalt::skip(input)?;
        Some(Self {
            database: uuid(input)?,
            records: list(input, |input| {
                array(input, 4)?;
                Some(ImageRecord {
                    position: input.u64()?,
                    version: input.u64()?,
                    system_time: Timestamp(input.i64()?),
                    batch: Zeroizing::new(input.bytes()?.to_vec()),
                })
            })?,
        })
    }
}

fn write_cut(out: &mut Writer, cut: TimedCut) {
    out.array(3)
        .bytes(&cut.basis.database_id())
        .u64(cut.basis.version().0)
        .i64(cut.system_time.0);
}

fn read_cut(input: &mut Reader<'_>) -> Option<TimedCut> {
    array(input, 3)?;
    let database = fixed::<16>(input)?;
    let version = input.u64()?;
    Some(TimedCut { basis: Cut::new(database, version), system_time: Timestamp(input.i64()?) })
}

/// One closure applied to the certified image after its basis, in committed issuer order: the family erase by unit its
/// issuer committed at `position` of its own log, which the source applied after the base cut or never reached.
/// A replacement born from the image owes it a resolution of its own history before it serves.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AppliedClosure {
    pub issuer: Uuid,
    pub position: u64,
    pub erase: FamilyEraseEffect,
}

/// A base and contiguous suffix authenticated against one database certificate, with the closure effects applied since.
#[derive(Debug)]
pub struct CertifiedImage {
    base: ImageBase,
    /// The plaintext digest the signed inventory records for the base object, the same for either region's seal.
    base_digest: [u8; 32],
    /// The founder of the source's fork family, as the certified bucket names it.
    lineage: Uuid,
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

    /// The family erases the replacement must apply before serving, in the order they were applied: each issuer's in
    /// advancing position.
    pub fn closures(&self) -> &[AppliedClosure] {
        &self.closures
    }

    /// The replacement owes every applied closure, in the birth root's canonical order.
    pub fn birth_closures(&self) -> Vec<AppliedClosure> {
        let mut owed = self.closures.clone();
        owed.sort_by_key(|closure| (closure.issuer, closure.position));
        owed
    }

    /// The source database's birth facts, authenticated by the base object's digest in the signed inventory.
    pub fn birth(&self) -> &ImageBirth {
        &self.base.birth
    }

    /// Refuse an image whose database, keeper position or cut time disagrees with the certified database cut, and
    /// otherwise name what a replacement born from it is bound to.
    pub fn check_certified(&self, cut: &DatabaseCut) -> Result<ImageBinding> {
        if !image_step::certified_source(
            self.base.database == cut.bucket.database,
            self.logical.basis.database_id() == *cut.bucket.database.as_bytes(),
            self.logical.system_time == cut.covered_time,
        ) || !image_step::certified_positions(
            self.physical.0, cut.covered_position, self.logical.basis.version().0, cut.covered_version,
        ) {
            return Err(fault("The recovery image disagrees with its certified database cut"));
        }
        Ok(self.binding(cut.certificate_digest))
    }

    /// What a replacement born from this image under the database certificate `certificate_digest` is bound to.
    pub fn binding(&self, certificate_digest: [u8; 32]) -> ImageBinding {
        ImageBinding {
            source: self.base.database,
            lineage: self.lineage,
            certificate_digest,
            base_digest: self.base_digest,
            position: self.physical.0,
            cut: self.logical,
        }
    }
}

/// What a replacement's birth root names in place of a source keeper checkpoint: the exact database certificate, the
/// inventoried base object and the certified cut its history begins from.
/// The replacement Cell holds no checkpoint of the source, so nothing else can anchor its birth.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ImageBinding {
    pub source: Uuid,
    /// The founder of the source's fork family, whose lineage the replacement inherits.
    pub lineage: Uuid,
    pub certificate_digest: [u8; 32],
    pub base_digest: [u8; 32],
    /// The certified keeper position of the source the image reaches.
    pub position: u64,
    /// The certified logical cut, in the source's version space.
    pub cut: TimedCut,
}

impl ImageBinding {
    /// The domain-separated digest of the canonical binding, which a birth root and a birth record carry.
    pub fn digest(&self) -> Result<[u8; 32]> {
        let mut out = Writer::new();
        self.write(&mut out);
        Ok(Sha256::digest(out.finish()).into())
    }

    fn write(&self, out: &mut Writer) {
        out.array(7)
            .str(BINDING_DOMAIN)
            .bytes(self.source.as_bytes())
            .bytes(self.lineage.as_bytes())
            .bytes(&self.certificate_digest)
            .bytes(&self.base_digest)
            .u64(self.position);
        write_cut(out, self.cut)
    }
}

impl RecoveryImage for CertifiedImage {
    fn cut(&self) -> (Lsn, TimedCut) {
        (self.physical, self.logical)
    }

    fn apply_closure(&mut self, issuer: Uuid, position: u64, bytes: &[u8]) -> Result<()> {
        let previous = self.closures.iter().rev().find(|closure| closure.issuer == issuer).map(|closure| closure.position);
        if !closure_follows(!issuer.is_nil(), previous, position) {
            return Err(fault("A recovery closure does not advance its issuer on the image"));
        }
        let erase = FamilyEraseEffect::decode(bytes)?;
        self.closures.push(AppliedClosure { issuer, position, erase });
        Ok(())
    }

    fn certified_basis_covers_retirement(&self, effect: [u8; 32]) -> Result<bool> {
        Ok(self.base.retired_effects.binary_search(&effect).is_ok())
    }
}

fn open_base(bucket: &Bucket, base: &Object, bytes: Option<Zeroizing<Vec<u8>>>) -> Result<ImageBase> {
    let opened = ImageBase::decode(&bytes.ok_or_else(|| fault("Recovery image has no base"))?)?;
    if !image_step::base_entry(opened.database == bucket.database, opened.position, base.first, base.last) {
        return Err(fault("Recovery image base disagrees with its certified inventory entry"));
    }
    Ok(opened)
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
        if !image_step::inventory_size(objects.len(), suffix.len()) {
            return Err(fault("Recovery image objects disagree with the certified inventory"));
        }
        let mut objects = objects.into_iter();
        let opened = open_base(bucket, base, objects.next())?;
        let mut physical = opened.position;
        let mut logical = opened.cut;
        let mut records = Vec::new();
        for (object, bytes) in suffix.iter().zip(objects) {
            let extent = open_extent(bucket, object, &bytes)?;
            (physical, logical) = append_extent(extent, physical, logical, &mut records)?;
        }
        Ok(CertifiedImage {
            base: opened, base_digest: base.sha256, lineage: bucket.founder, suffix: records, physical: Lsn(physical), logical, closures: Vec::new(),
        })
    }
}

fn append_extent(
    extent: ImageSuffix, mut physical: u64, mut logical: TimedCut, records: &mut Vec<ImageRecord>,
) -> Result<(u64, TimedCut)> {
    for record in extent.records {
        if !image_step::record_advances(
            follows(record.position, physical), record.version, logical.basis.version().0,
            record.system_time.0, logical.system_time.0,
        ) {
            return Err(fault("Recovery image suffix is not contiguous above its base"));
        }
        physical = record.position;
        logical = TimedCut { basis: Cut::new(*extent.database.as_bytes(), record.version), system_time: record.system_time };
        records.push(record);
    }
    Ok((physical, logical))
}

fn open_extent(bucket: &Bucket, object: &Object, bytes: &[u8]) -> Result<ImageSuffix> {
    let extent = ImageSuffix::decode(bytes)?;
    if !image_step::suffix_entry(
        extent.database == bucket.database, extent.first(), extent.last(), object.first, object.last,
    ) {
        return Err(fault("Recovery image suffix disagrees with its certified inventory entry"));
    }
    Ok(extent)
}

/// Object names of one shipment attempt, the same in both regions: each region holds its own seal of the same
/// plaintext under these names.
/// Every attempt has its own scope, so a fresh seal never meets the immutable bytes of an earlier attempt, and the Cell
/// manifest's distinct-scope rule holds per database.
pub struct ImageLayout {
    scope: String,
}

impl ImageLayout {
    pub fn new(prefix: &str, database: Uuid, through: u64, attempt: Uuid) -> Result<Self> {
        if !image_step::layout_valid(prefix.len(), prefix.ends_with('/'), database.is_nil(), attempt.is_nil()) {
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
    pub bucket_time: Timestamp,
    pub writer_epoch: NonZeroU64,
    pub certified: HeadIdentity,
    pub base: ImageBase,
    pub suffix: Vec<ImageSuffix>,
    /// The version of the newest erase of whole rows that `base` names as open ([`CertificateBody::open_erase`]).
    pub open_erase: Option<u64>,
    pub held_rows: HeldRows,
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

    /// The source's logical version at the cut the capture reaches.
    pub fn through_version(&self) -> u64 {
        let tail = self.suffix.iter().flat_map(|extent| extent.records.last()).last();
        image_step::capture_version(self.base.cut.basis.version().0, tail.map(|record| record.version))
    }
}

fn encode_inventory(
    layout: &ImageLayout, base: &ImageBase, suffix: &[ImageSuffix], entropy: &dyn bijection_effects::Entropy,
) -> Result<(BTreeMap<String, Zeroizing<Vec<u8>>>, Object, Vec<Object>)> {
    let mut objects = BTreeMap::new();
    let mut inventory = |locator: String, first: u64, last: u64, plain: Zeroizing<Vec<u8>>| -> Result<Object> {
        let object = Object::describe(locator.clone(), first, last, &plain)?;
        objects.insert(locator, plain);
        Ok(object)
    };
    let base_object = inventory(layout.base(), base.position, base.position, base.encode(&ImageSalt::draw(entropy)?)?)?;
    let mut suffix_objects = Vec::with_capacity(suffix.len());
    for extent in suffix {
        let Some((first, last)) = image_step::extent_bounds(extent.first(), extent.last()) else {
            return Err(fault("Recovery image suffix needs at least one batch"));
        };
        suffix_objects.push(inventory(layout.suffix(first), first, last, extent.encode(&ImageSalt::draw(entropy)?)?)?);
    }
    Ok((objects, base_object, suffix_objects))
}

/// Encode one capture, each object under a salt of its own, and inventory its plaintext objects, then prepare its signed
/// certificate through [`prepare_shipment`], which seals each object into each region under that region's own bucket generation.
/// The returned shipment publishes the certificate only after every object reads back from both regions.
#[allow(clippy::too_many_arguments)]
pub async fn prepare_image_shipment<'a>(
    active: &RecoveryActivation, family: &FamilyHead, capture: ImageCapture, prefix: &str, attempt: Uuid,
    entropy: &'a dyn bijection_effects::Entropy, writer: &dyn Signer, custody: &'a dyn RecoveryCustody,
    authority: &dyn RecoveryAuthority,
) -> Result<CertifiedShipment<'a>> {
    let (through, through_time) = capture.through();
    let through_version = capture.through_version();
    let ImageCapture { bucket, bucket_time, writer_epoch, certified, base, suffix, open_erase, held_rows } = capture;
    let layout = ImageLayout::new(prefix, bucket.database, through, attempt)?;
    let (objects, base_object, suffix_objects) = encode_inventory(&layout, &base, &suffix, entropy)?;
    let body = CertificateBody {
        bucket,
        writer_epoch,
        through,
        through_version,
        open_erase,
        held_rows,
        through_time,
        bucket_time,
        base: base_object,
        suffix: suffix_objects,
        certified,
    };
    prepare_shipment(
        active, family, body, entropy, writer, custody, authority, &layout.certificate(), &objects, &CertifiedImageBuilder,
    )
    .await
}

#[cfg(test)]
mod tests;
