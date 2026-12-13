//! The unified plaintext collection family (`collection/`, Pass D §3.3).
//!
//! One plaintext family with one typed key codec ([`CollectionKey`]) that refuses unknown or malformed keys on every
//! listing, and one passive IO object ([`CollectionRecords`]) exposing one writer API per record kind:
//!
//! - [`RootRegister`] (`collection/roots/<db>`): additive root evidence `{ epoch, live, pending }`, writer-epoch
//!   fenced (stale writes refused `rtdb/writer-fenced`).
//! - [`Retirement`] (`collection/retired/<db>/<at:020>-<root8>`): create-only, unfenced candidate list written by the
//!   writer before `RootPublish`, naming objects through typed [`RetiredObject`].
//! - [`SegmentRetirement`] (`collection/segment-drops/<db>/<segment>`): admitted drops and their regional settlement.
//! - [`FinalRetirement`] (`collection/final-retirement/<db>`): create-only, one per database, written only by the
//!   disposer's `Retire` arm.
//! - [`Claim`] (`collection/claims/<db>/<claimant>/<ring>/<object>`): create-only upload protection with multiple
//!   claims per object allowed; [`CollectionRecords::claim`] returns the [`Claimed<ObjectKey>`] ticket.
//! - [`StagedPayloadKey`] (`collection/staged-payload/<db>/<object>`): write-ahead key custody for a protected staged page.
//! - [`Tombstone`] (`collection/tombstone/<db>/<version>`): create-only disposal admission naming the parent and log end.
//! - [`DisposalSettled`] (`collection/disposal-settled/<db>`): permanent proof of a completed disposal.

use crate::unit_store::UnitStore;
use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use rtdb_blob::{error::Error as StorageError, key::ObjectKey};
use {rtdb_keys::names::KeyringId, rtdb_keys::names::LineageId};
use rtdb_blob::{CreateOutcome, ReplaceOutcome};
use rtdb_store::ObjectRead;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    crypt::{lineage, lineage_secrets},
    passthrough::{Passthrough, delete_missing_ok},
    unit_name::KeyFamily,
};

pub const COLLECTION_PREFIX: &str = "collection";
pub const RETIRED_PREFIX: &str = "collection/retired";
pub const PUNCTURES_PREFIX: &str = "collection/punctures";

/// Wire format version for `RootRegister`, `Retirement`, `SegmentRetirement`, `FinalRetirement`, and retirement seal records.
pub const COLLECTION_FORMAT: u8 = 1;


/// A registered root: the position it covers and its top digest.
pub type RegisteredRoot = (u64, [u8; 32]);

/// Lowercase hex encoding helper used for fixed-width storage key segments.
pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn unhex<const N: usize>(text: &str) -> Option<[u8; N]> {
    if text.len() != 2 * N {
        return None;
    }
    let mut bytes = [0u8; N];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(text.get(2 * index..2 * index + 2)?, 16).ok()?;
    }
    Some(bytes)
}

fn parse_simple_uuid(text: &str) -> Option<Uuid> {
    if text.len() != 32 || !text.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()) {
        return None;
    }
    Uuid::try_parse(text).ok()
}

fn parse_u64_dec20(text: &str) -> Option<u64> {
    if text.len() != 20 || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

fn parse_u64_hex16(text: &str) -> Option<u64> {
    if text.len() != 16 || !text.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()) {
        return None;
    }
    u64::from_str_radix(text, 16).ok()
}

fn bad_key(key: &ObjectKey, detail: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::COLLECTION_KEY, format!("Malformed collection key {}: {detail}", key.as_str()))
}

pub fn malformed_retirement() -> Anomaly {
    Anomaly::from_code(crate::errors::RETIREMENT_RECORD, "A retirement record is malformed")
}

/// Returns the owning database UUID when `key` belongs to a per-database family that is never shared across a
/// lineage (`db/<db>/roots/...`, `data/<domain>/adapter-seals/<db>/...`, `data/<domain>/erase-ledger/[<kind>/]<db>/...`).
pub fn exclusive_database(key: &ObjectKey) -> Option<Uuid> {
    let raw = key.as_str();
    if let Some(rest) = raw.strip_prefix("db/")
        && let Some((db_seg, tail)) = rest.split_once('/')
        && tail.starts_with("roots/")
    {
        return Uuid::try_parse(db_seg).ok();
    }
    if let Some(rest) = raw.strip_prefix("data/")
        && let Some((_, tail)) = rest.split_once('/')
    {
        if let Some(after) = tail.strip_prefix("adapter-seals/")
            && let Some((db_seg, _)) = after.split_once('/')
        {
            return parse_simple_uuid(db_seg);
        }
        if let Some(after) = tail.strip_prefix("erase-ledger/") {
            let mut segments = after.split('/');
            if let Some(first) = segments.next() {
                if let Some(owner) = parse_simple_uuid(first) {
                    return Some(owner);
                }
                if let Some(second) = segments.next() {
                    return parse_simple_uuid(second);
                }
            }
        }
    }
    None
}

/// Validates that `key` is a canonical storage-root-relative object key.
pub fn validate_relative_key(key: &ObjectKey) -> Result<()> {
    let raw = key.as_str();
    if raw.is_empty()
        || raw.starts_with('/')
        || raw.ends_with('/')
        || raw.contains("://")
        || raw.split('/').any(|segment| segment.is_empty() || segment == "." || segment == "..")
    {
        return Err(Anomaly::from_code(
            crate::errors::COLLECTION_KEY,
            format!("Collection record object key {raw} is not storage-root-relative"),
        ));
    }
    Ok(())
}

/// What holds an uploaded object against collection while no current root reaches it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Claimant {
    /// A database writer epoch (or a worker acting under it).
    WriterEpoch(u64),
    /// A published object named by a log record beyond the newest root.
    LogTail(u64),
    /// A rewrite/compaction job upload before publication.
    Rewrite(Uuid),
    /// An erase job's successor/patch upload until its keyring swap names it.
    EraseJob { issuer: Uuid, position: u64 },
}

impl Claimant {
    fn encode_segment(self) -> String {
        match self {
            Self::WriterEpoch(epoch) => format!("epoch.{epoch:020}"),
            Self::LogTail(position) => format!("log-tail.{position:020}"),
            Self::Rewrite(job) => format!("rewrite.{}", job.simple()),
            Self::EraseJob { issuer, position } => format!("erase-job.{}.{position:016x}", issuer.simple()),
        }
    }

    fn parse_segment(text: &str) -> Option<Self> {
        if let Some(rest) = text.strip_prefix("epoch.") {
            return parse_u64_dec20(rest).map(Self::WriterEpoch);
        }
        if let Some(rest) = text.strip_prefix("log-tail.") {
            return parse_u64_dec20(rest).map(Self::LogTail);
        }
        if let Some(rest) = text.strip_prefix("rewrite.") {
            return parse_simple_uuid(rest).map(Self::Rewrite);
        }
        if let Some(rest) = text.strip_prefix("erase-job.") {
            let (issuer, position) = rest.split_once('.')?;
            return Some(Self::EraseJob {
                issuer: parse_simple_uuid(issuer)?,
                position: parse_u64_hex16(position)?,
            });
        }
        None
    }
}

const UNSEALED_RING: &str = "-";

fn encode_ring(ring: Option<KeyringId>) -> String {
    ring.map_or_else(
        || UNSEALED_RING.to_owned(),
        |ring| format!("{}.{}", hex(&ring.lineage.0), hex(&ring.keyring)),
    )
}

fn parse_ring(text: &str) -> Option<Option<KeyringId>> {
    if text == UNSEALED_RING {
        return Some(None);
    }
    let (lineage, keyring) = text.split_once('.')?;
    if lineage.bytes().any(|b| b.is_ascii_uppercase()) || keyring.bytes().any(|b| b.is_ascii_uppercase()) {
        return None;
    }
    Some(Some(KeyringId {
        lineage: LineageId(unhex(lineage)?),
        keyring: unhex(keyring)?,
    }))
}

/// Typed key codec for the unified plaintext `collection/` family.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CollectionKey {
    RootRegister { database: Uuid },
    Retirement { database: Uuid, at: u64, root_prefix: [u8; 8] },
    SegmentRetirement { database: Uuid, segment: Uuid },
    RetirementSeals { database: Uuid, at: u64, root_prefix: [u8; 8] },
    FinalRetirement { database: Uuid },
    Claim { database: Uuid, claimant: Claimant, ring: Option<KeyringId>, object: ObjectKey },
    StagedPayload { database: Uuid, address: rtdb_value::object::PhysicalObjectName },
    Tombstone { database: Uuid, version: Uuid },
    DisposalReady { database: Uuid },
    DisposalSettled { database: Uuid },
}

impl CollectionKey {
    pub fn database(&self) -> Uuid {
        match *self {
            Self::RootRegister { database }
            | Self::Retirement { database, .. }
            | Self::SegmentRetirement { database, .. }
            | Self::RetirementSeals { database, .. }
            | Self::FinalRetirement { database }
            | Self::Claim { database, .. }
            | Self::StagedPayload { database, .. }
            | Self::Tombstone { database, .. }
            | Self::DisposalReady { database }
            | Self::DisposalSettled { database } => database,
        }
    }

    pub fn encode(&self) -> Result<ObjectKey> {
        let suffix = match self {
            Self::RootRegister { database } => format!("roots/{}", database.simple()),
            Self::Retirement { database, at, root_prefix } => {
                format!("retired/{}/{at:020}-{}", database.simple(), hex(root_prefix))
            }
            Self::SegmentRetirement { database, segment } => format!("segment-drops/{}/{}", database.simple(), segment.simple()),
            Self::RetirementSeals { database, at, root_prefix } => {
                format!("punctures/{}/{at:020}-{}", database.simple(), hex(root_prefix))
            }
            Self::FinalRetirement { database } => format!("final-retirement/{}", database.simple()),
            Self::Claim { database, claimant, ring, object } => {
                validate_relative_key(object)?;
                if exclusive_database(object).is_some_and(|owner| owner != *database) {
                    return Err(bad_key(object, "claim object belongs to another database"));
                }
                format!(
                    "claims/{}/{}/{}/{}",
                    database.simple(),
                    claimant.encode_segment(),
                    encode_ring(*ring),
                    object.as_str(),
                )
            }
            Self::DisposalReady { database } => format!("disposal-ready/{}", database.simple()),
            Self::StagedPayload { database, address } => format!("staged-payload/{}/{address}", database.simple()),
            Self::DisposalSettled { database } => format!("disposal-settled/{}", database.simple()),
            Self::Tombstone { database, version } => {
                format!("tombstone/{}/{}", database.simple(), version.simple())
            }
        };
        Ok(Passthrough::collection(&suffix)?.key().clone())
    }

    /// Parses `key` for `expected_database`, refusing malformed, non-canonical, or foreign-database keys at decode time.
    pub fn parse(key: &ObjectKey, expected_database: Uuid) -> Result<Self> {
        let raw = key.as_str();
        let rest = raw.strip_prefix("collection/").ok_or_else(|| bad_key(key, "missing collection/ prefix"))?;
        let (kind, tail) = rest.split_once('/').ok_or_else(|| bad_key(key, "missing record kind"))?;
        let parsed = match kind {
            "roots" => {
                let database = parse_simple_uuid(tail).ok_or_else(|| bad_key(key, "invalid root-register database"))?;
                Self::RootRegister { database }
            }
            "retired" => {
                let (db_seg, name_seg) = tail.split_once('/').ok_or_else(|| bad_key(key, "missing retirement name"))?;
                if name_seg.contains('/') {
                    return Err(bad_key(key, "extra path segment in retirement key"));
                }
                let database = parse_simple_uuid(db_seg).ok_or_else(|| bad_key(key, "invalid retirement database"))?;
                let (at_seg, root_seg) = name_seg.split_once('-').ok_or_else(|| bad_key(key, "missing retirement root prefix"))?;
                let at = parse_u64_dec20(at_seg).ok_or_else(|| bad_key(key, "invalid retirement position"))?;
                if root_seg.bytes().any(|b| b.is_ascii_uppercase()) {
                    return Err(bad_key(key, "uppercase hex in retirement root prefix"));
                }
                let root_prefix = unhex::<8>(root_seg).ok_or_else(|| bad_key(key, "invalid retirement root prefix"))?;
                Self::Retirement { database, at, root_prefix }
            }
            "segment-drops" => {
                let (db, id) = tail.split_once('/').ok_or_else(|| bad_key(key, "missing segment id"))?;
                let database = parse_simple_uuid(db).ok_or_else(|| bad_key(key, "invalid segment retirement database"))?;
                let segment = parse_simple_uuid(id).ok_or_else(|| bad_key(key, "invalid segment id"))?;
                Self::SegmentRetirement { database, segment }
            }
            "punctures" => {
                let (db_seg, name_seg) = tail.split_once('/').ok_or_else(|| bad_key(key, "missing puncture-seals name"))?;
                if name_seg.contains('/') {
                    return Err(bad_key(key, "extra path segment in puncture-seals key"));
                }
                let database = parse_simple_uuid(db_seg).ok_or_else(|| bad_key(key, "invalid puncture-seals database"))?;
                let (at_seg, root_seg) = name_seg.split_once('-').ok_or_else(|| bad_key(key, "missing puncture-seals root prefix"))?;
                let at = parse_u64_dec20(at_seg).ok_or_else(|| bad_key(key, "invalid puncture-seals position"))?;
                if root_seg.bytes().any(|b| b.is_ascii_uppercase()) {
                    return Err(bad_key(key, "uppercase hex in puncture-seals root prefix"));
                }
                let root_prefix = unhex::<8>(root_seg).ok_or_else(|| bad_key(key, "invalid puncture-seals root prefix"))?;
                Self::RetirementSeals { database, at, root_prefix }
            }
            "final-retirement" => {
                let database = parse_simple_uuid(tail).ok_or_else(|| bad_key(key, "invalid final-retirement database"))?;
                Self::FinalRetirement { database }
            }
            "disposal-ready" => {
                let database = parse_simple_uuid(tail).ok_or_else(|| bad_key(key, "invalid disposal database"))?;
                Self::DisposalReady { database }
            }
            "staged-payload" => {
                let (db, object) = tail.split_once('/').ok_or_else(|| bad_key(key, "missing staged payload address"))?;
                let database = parse_simple_uuid(db).ok_or_else(|| bad_key(key, "invalid staged payload database"))?;
                let address = object.parse().map_err(|_| bad_key(key, "invalid staged payload address"))?;
                Self::StagedPayload { database, address }
            }
            "disposal-settled" => {
                let database = parse_simple_uuid(tail).ok_or_else(|| bad_key(key, "invalid disposal database"))?;
                Self::DisposalSettled { database }
            }
            "claims" => {
                let mut parts = tail.splitn(4, '/');
                let (Some(db_seg), Some(claimant_seg), Some(ring_seg), Some(object_seg)) =
                    (parts.next(), parts.next(), parts.next(), parts.next())
                else {
                    return Err(bad_key(key, "incomplete claim key"));
                };
                let database = parse_simple_uuid(db_seg).ok_or_else(|| bad_key(key, "invalid claim database"))?;
                let claimant = Claimant::parse_segment(claimant_seg).ok_or_else(|| bad_key(key, "invalid claimant segment"))?;
                let ring = parse_ring(ring_seg).ok_or_else(|| bad_key(key, "invalid claim keyring segment"))?;
                let object = ObjectKey::new(object_seg.to_owned()).map_err(|_| bad_key(key, "invalid claim object key"))?;
                validate_relative_key(&object)?;
                if exclusive_database(&object).is_some_and(|owner| owner != database) {
                    return Err(bad_key(key, "claim object belongs to another database"));
                }
                Self::Claim { database, claimant, ring, object }
            }
            "tombstone" => {
                let (db_seg, ver_seg) = tail.split_once('/').ok_or_else(|| bad_key(key, "tombstone key has no version"))?;
                if ver_seg.contains('/') {
                    return Err(bad_key(key, "extra path segment in tombstone key"));
                }
                let database = parse_simple_uuid(db_seg).ok_or_else(|| bad_key(key, "invalid tombstone database"))?;
                let version = parse_simple_uuid(ver_seg).ok_or_else(|| bad_key(key, "invalid tombstone version"))?;
                Self::Tombstone { database, version }
            }
            other => return Err(bad_key(key, &format!("unknown collection record kind {other}"))),
        };
        if parsed.database() != expected_database {
            return Err(bad_key(key, "collection key belongs to another database"));
        }
        if parsed.encode()? != *key {
            return Err(bad_key(key, "non-canonical collection key"));
        }
        Ok(parsed)
    }
}

/// Typed storage-root-relative object named by a [`Retirement`] or [`FinalRetirement`].
/// The variant fixes the object's kind and validates its storage-root-relative key prefix.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", content = "key", rename_all = "snake_case")]
pub enum RetiredObject {
    CatalogPage(ObjectKey),
    PublishedObject(ObjectKey),
    RootObject(ObjectKey),
    AdapterEvidence(ObjectKey),
    EraseLedger(ObjectKey),
    ErasurePatch(ObjectKey),
}

impl RetiredObject {
    /// Classifies a storage-root-relative `key` into its typed [`RetiredObject`] variant.
    pub fn from_key(key: ObjectKey) -> Result<Self> {
        validate_relative_key(&key)?;
        match KeyFamily::of(&key)? {
            KeyFamily::CatalogPage => Ok(Self::CatalogPage(key)),
            KeyFamily::Object => Ok(Self::PublishedObject(key)),
            KeyFamily::RootOfPositions => Ok(Self::RootObject(key)),
            KeyFamily::AdapterEvidence => Ok(Self::AdapterEvidence(key)),
            KeyFamily::EraseLedger => Ok(Self::EraseLedger(key)),
            KeyFamily::ErasurePatch => Ok(Self::ErasurePatch(key)),
            other => Err(Anomaly::from_code(
                crate::errors::RETIREMENT_RECORD,
                format!("Key {} of family {:?} is not a retirable object", key.as_str(), other),
            )),
        }
    }

    pub fn key(&self) -> &ObjectKey {
        match self {
            Self::CatalogPage(key)
            | Self::PublishedObject(key)
            | Self::RootObject(key)
            | Self::AdapterEvidence(key)
            | Self::EraseLedger(key)
            | Self::ErasurePatch(key) => key,
        }
    }

    pub fn into_key(self) -> ObjectKey {
        match self {
            Self::CatalogPage(key)
            | Self::PublishedObject(key)
            | Self::RootObject(key)
            | Self::AdapterEvidence(key)
            | Self::EraseLedger(key)
            | Self::ErasurePatch(key) => key,
        }
    }

    fn validate(&self) -> Result<()> {
        let expected = Self::from_key(self.key().clone())?;
        if &expected != self {
            return Err(malformed_retirement());
        }
        Ok(())
    }
}

/// Additive root register for one database, fenced by writer epoch.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RootRegister {
    pub epoch: u64,
    pub live: Vec<RegisteredRoot>,
    pub pending: Vec<RegisteredRoot>,
    /// The catalog image home's first-split registration scan is still reading (R87 §8(b)).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    first_split_scan: Option<RegisteredRoot>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RootRegisterEnvelope {
    format: u8,
    register: RootRegister,
}

impl RootRegister {
    /// The registered roots whose `RootPublish` landed before registration.
    pub fn root_published(&self) -> impl Iterator<Item = RegisteredRoot> + '_ {
        self.live.iter().copied().filter(|root| !self.pending.contains(root))
    }

    /// All roots this register protects from collection (published, pending and held for the scan).
    pub fn walked(&self) -> impl Iterator<Item = &RegisteredRoot> {
        self.live.iter().chain(self.first_split_scan.iter())
    }

    fn encode(&self) -> Result<Bytes> {
        let bytes = serde_json::to_vec(&RootRegisterEnvelope {
            format: COLLECTION_FORMAT,
            register: self.clone(),
        })
        .map_err(|_| Anomaly::from_code(crate::errors::ROOT_REGISTRY, "Failed to encode root register"))?;
        Ok(Bytes::from(bytes))
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        #[derive(Deserialize)]
        struct Header {
            format: u8,
        }
        let header: Header = serde_json::from_slice(bytes)
            .map_err(|_| Anomaly::from_code(crate::errors::ROOT_REGISTRY, "A root register is malformed"))?;
        if header.format != COLLECTION_FORMAT {
            return Err(Anomaly::from_code(
                crate::errors::ROOT_REGISTRY_FORMAT,
                format!("Root register format {} is not known to this node", header.format),
            ));
        }
        let envelope: RootRegisterEnvelope = serde_json::from_slice(bytes)
            .map_err(|_| Anomaly::from_code(crate::errors::ROOT_REGISTRY, "A root register is malformed"))?;
        Ok(envelope.register)
    }
}

fn root_register_at(database: Uuid, epoch: u64, bytes: Option<&[u8]>) -> Result<RootRegister> {
    let current = bytes.map(RootRegister::decode).transpose()?.unwrap_or_default();
    if current.epoch > epoch {
        return Err(Anomaly::from_code(
            crate::errors::WRITER_FENCED,
            format!("Root register for {database} is at writer epoch {}, refusing stale epoch {epoch}", current.epoch),
        ));
    }
    Ok(current)
}

/// Create-only candidate retirement record written by a writer before `RootPublish`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Retirement {
    format: u8,
    pub at: u64,
    pub root: [u8; 32],
    pub retired: BTreeSet<RetiredObject>,
    pub added: BTreeSet<RetiredObject>,
}

impl Retirement {
    pub fn new(at: u64, root: [u8; 32], retired: BTreeSet<RetiredObject>, added: BTreeSet<RetiredObject>) -> Self {
        Self { format: COLLECTION_FORMAT, at, root, retired, added }
    }

    /// The record of the root at `at` with top digest `root`. An object the root adds is never one it retires, whichever image
    /// of a root of roots dropped it (SHARD-v2 §2, K11): a merge drops the merged shard's image while home re-admits its files,
    /// so each re-admitted key is added and not retired.
    pub fn from_keys(
        at: u64,
        root: [u8; 32],
        retired: impl IntoIterator<Item = ObjectKey>,
        added: impl IntoIterator<Item = ObjectKey>,
    ) -> Result<Self> {
        let added = added.into_iter().map(RetiredObject::from_key).collect::<Result<BTreeSet<_>>>()?;
        let retired = retired.into_iter().map(RetiredObject::from_key)
            .filter(|object| !object.as_ref().is_ok_and(|object| added.contains(object)))
            .collect::<Result<BTreeSet<_>>>()?;
        Ok(Self::new(at, root, retired, added))
    }

    pub fn is_empty(&self) -> bool {
        self.retired.is_empty() && self.added.is_empty()
    }

    pub fn retired_keys(&self) -> Vec<ObjectKey> {
        self.retired.iter().map(|object| object.key().clone()).collect()
    }

    pub fn added_keys(&self) -> Vec<ObjectKey> {
        self.added.iter().map(|object| object.key().clone()).collect()
    }

    fn encode(&self) -> Result<Bytes> {
        for object in self.retired.iter().chain(self.added.iter()) {
            object.validate()?;
        }
        serde_json::to_vec(self).map(Bytes::from).map_err(|_| malformed_retirement())
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        #[derive(Deserialize)]
        struct Header {
            format: u8,
        }
        let header: Header = serde_json::from_slice(bytes).map_err(|_| malformed_retirement())?;
        if header.format != COLLECTION_FORMAT {
            return Err(Anomaly::from_code(
                crate::errors::RETIREMENT_FORMAT,
                format!("Retirement record format {} is not known to this node", header.format),
            ));
        }
        let retirement: Self = serde_json::from_slice(bytes).map_err(|_| malformed_retirement())?;
        for object in retirement.retired.iter().chain(retirement.added.iter()) {
            object.validate()?;
        }
        Ok(retirement)
    }
}

/// Create-only final retirement record, one per database, written only by the disposer's `Retire` arm.
/// Together with a checked ending, it withholds own-root keep reasons for `database`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FinalRetirement {
    format: u8,
    pub database: Uuid,
    pub ending: DisposalEnd,
    pub retired: BTreeSet<RetiredObject>,
}

impl FinalRetirement {
    pub fn new(database: Uuid, ending: DisposalEnd, retired: BTreeSet<RetiredObject>) -> Self {
        Self { format: COLLECTION_FORMAT, database, ending, retired }
    }

    pub fn from_keys(database: Uuid, ending: DisposalEnd, retired: impl IntoIterator<Item = ObjectKey>) -> Result<Self> {
        let retired = retired.into_iter().map(RetiredObject::from_key).collect::<Result<BTreeSet<_>>>()?;
        Ok(Self::new(database, ending, retired))
    }

    pub fn retired_keys(&self) -> Vec<ObjectKey> {
        self.retired.iter().map(|object| object.key().clone()).collect()
    }

    fn encode(&self) -> Result<Bytes> {
        for object in &self.retired {
            object.validate()?;
        }
        serde_json::to_vec(self).map(Bytes::from).map_err(|_| malformed_retirement())
    }

    fn decode(bytes: &[u8], expected_database: Uuid) -> Result<Self> {
        #[derive(Deserialize)]
        struct Header {
            format: u8,
        }
        let header: Header = serde_json::from_slice(bytes).map_err(|_| malformed_retirement())?;
        if header.format != COLLECTION_FORMAT {
            return Err(Anomaly::from_code(
                crate::errors::RETIREMENT_FORMAT,
                format!("Final retirement record format {} is not known to this node", header.format),
            ));
        }
        let record: Self = serde_json::from_slice(bytes).map_err(|_| malformed_retirement())?;
        if record.database != expected_database {
            return Err(malformed_retirement());
        }
        for object in &record.retired {
            object.validate()?;
        }
        Ok(record)
    }
}

/// One create-only upload claim protecting `object` under `claimant`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Claim {
    pub db: Uuid,
    pub claimant: Claimant,
    pub object: ObjectKey,
    pub ring: Option<KeyringId>,
    pub key: ObjectKey,
}

/// Proof ticket returned exclusively by [`CollectionRecords::claim`] (Pass D invariant 11).
/// Pass L's sealed put takes this ticket by value so no upload can bypass claiming.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Claimed<O = ObjectKey> {
    object: O,
    claim_key: ObjectKey,
}

impl<O> Claimed<O> {
    pub fn object(&self) -> &O {
        &self.object
    }

    pub fn into_object(self) -> O {
        self.object
    }

    pub fn claim_key(&self) -> &ObjectKey {
        &self.claim_key
    }
}

/// One create-only disposal tombstone naming the disposed database's optional parent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tombstone {
    key: ObjectKey,
    database: Uuid,
    admission: DisposalAdmission,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DisposalEnd {
    /// An admitted, checked drop at this final log position.
    Dropped { end: u64 },
    /// A checked unborn fence precludes any local log.
    Unborn,
    /// Object collection after a checked loss does not certify its volatile tail.
    DeclaredLoss,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DisposalAdmission {
    parent: Option<Uuid>,
    ending: DisposalEnd,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DisposalSettled {
    pub end: u64,
    pub lease_deadline: rtdb_log::WitnessedDeadline,
}

impl Tombstone {
    pub fn parent(&self) -> Option<Uuid> {
        self.admission.parent
    }

    pub fn ending(&self) -> DisposalEnd {
        self.admission.ending
    }

    pub fn key(&self) -> &ObjectKey {
        &self.key
    }
}

/// Passive IO owner of the unified plaintext `collection/` family.
pub struct CollectionRecords<'a> {
    store: &'a UnitStore,
}

mod staged_payload;
pub use staged_payload::StagedPayloadKey;

/// One fenced log segment, admitted for drop under a covering checkpoint.
/// The immutable extent is on the physical log's position line.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentExtent {
    pub base: u64,
    pub end: u64,
    /// The segment's authenticated genesis starts this database's own log.
    #[serde(default)]
    pub begins_log: bool,
}

impl SegmentExtent {
    pub fn fenced(genesis: &logkeeper_contract::SegmentGenesis, end: logkeeper_contract::Lsn) -> Self {
        use logkeeper_contract::{Predecessor, RootBasis};

        let begins_log = matches!(&genesis.predecessor, Predecessor::Empty | Predecessor::Root {
            basis: RootBasis::Fork { .. } | RootBasis::Lost { .. }, ..
        });
        Self { base: genesis.base.0, end: end.0, begins_log }
    }
}

/// Regional tombstones are durable once acknowledged.
/// Cached key leases may survive until the stored witnessed deadline.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SegmentRetirementState {
    Pending,
    /// A refusal withdrew this attempt's authority to delete the key.
    Withdrawn,
    Settled(rtdb_log::time::WitnessedDeadline),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SegmentRetirement {
    format: u8,
    pub extent: SegmentExtent,
    pub state: SegmentRetirementState,
}

impl SegmentRetirement {
    fn pending(extent: SegmentExtent) -> Result<Self> {
        if extent.base == 0 || extent.end < extent.base - 1 {
            return Err(malformed_retirement());
        }
        Ok(Self { format: COLLECTION_FORMAT, extent, state: SegmentRetirementState::Pending })
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        let record: Self = serde_json::from_slice(bytes).map_err(|_| malformed_retirement())?;
        if record.format != COLLECTION_FORMAT {
            return Err(malformed_retirement());
        }
        Self::pending(record.extent)?;
        Ok(record)
    }

    fn encode(self) -> Result<Bytes> {
        serde_json::to_vec(&self).map(Bytes::from).map_err(|_| malformed_retirement())
    }
}

/// The first position without a gap-free covering set of settled, expired segment keys.
/// A pending or withdrawn overlapping extent can still hold its own copy of the range.
pub fn segment_collection_frontier(
    already_collected: logkeeper_contract::Lsn,
    now: rtdb_log::Witnessed,
    mut retirements: Vec<SegmentRetirement>,
) -> logkeeper_contract::Lsn {
    let first_local_position = retirements.iter().filter(|record| record.extent.begins_log)
        .map(|record| record.extent.base).min().unwrap_or(1);
    let start = already_collected.0.max(first_local_position);
    let unsettled = retirements.iter().filter(|record| record.extent.base <= record.extent.end)
        .filter(|record| match record.state {
            SegmentRetirementState::Pending | SegmentRetirementState::Withdrawn => true,
            SegmentRetirementState::Settled(until) => until.judge(now) != rtdb_log::Verdict::Past,
        })
        .filter(|record| record.extent.end >= start)
        .map(|record| record.extent.base)
        .min()
        .unwrap_or(u64::MAX);
    retirements.sort_unstable_by_key(|record| record.extent.base);
    let mut through = start;
    for record in retirements {
        if record.extent.base > through || through >= unsettled {
            break;
        }
        through = through.max(record.extent.end.saturating_add(1));
    }
    logkeeper_contract::Lsn(through.min(unsettled).max(already_collected.0))
}

/// A whole-log tile must start with an authenticated local genesis and reach the exact admitted end.
fn tiled_log_deadline(
    end: u64, mut retirements: Vec<(Uuid, SegmentRetirement)>,
) -> Option<rtdb_log::WitnessedDeadline> {
    retirements.sort_unstable_by_key(|(_, record)| (record.extent.base, record.extent.end, !record.extent.begins_log));
    let first = retirements.first()?.1.extent;
    if !first.begins_log {
        return None;
    }
    let mut through = first.base.checked_sub(1)?;
    let mut lease_deadline = rtdb_log::WitnessedDeadline::from_micros(i64::MIN);
    for (_, record) in retirements {
        if record.extent.base != through.checked_add(1)? || record.extent.end > end {
            return None;
        }
        let SegmentRetirementState::Settled(until) = record.state else { return None };
        through = record.extent.end;
        lease_deadline = lease_deadline.max(until);
    }
    (through == end).then_some(lease_deadline)
}

fn segment_retirement_prefix(database: Uuid) -> String {
    format!("collection/segment-drops/{}", database.simple())
}

impl<'a> CollectionRecords<'a> {
    pub fn new(store: &'a UnitStore) -> Self {
        Self { store }
    }

    /// All per-database prefixes under `collection/` swept during disposal.
    pub fn sweep_prefixes(database: Uuid) -> [String; 5] {
        let id = database.simple();
        [
            format!("collection/roots/{id}"),
            format!("collection/retired/{id}"),
            format!("collection/punctures/{id}"),
            format!("collection/final-retirement/{id}"),
            format!("collection/claims/{id}"),
        ]
    }

    pub fn retired_prefix(database: Uuid) -> String {
        format!("{RETIRED_PREFIX}/{}", database.simple())
    }

    pub fn claims_prefix(database: Uuid) -> String {
        format!("collection/claims/{}", database.simple())
    }

    pub fn tombstone_prefix(database: Uuid) -> String {
        format!("collection/tombstone/{}", database.simple())
    }

    // --- RootRegister (writer-epoch fenced) ---

    /// Replaces `database`'s root register under `epoch`. Refuses `rtdb/writer-fenced` if a strictly newer writer
    /// epoch has already written the register.
    pub async fn write_root_register(
        &self,
        database: Uuid,
        epoch: u64,
        live: impl IntoIterator<Item = RegisteredRoot>,
        pending: Option<RegisteredRoot>,
    ) -> Result<()> {
        let mut live: Vec<RegisteredRoot> = live.into_iter().collect();
        let mut unpublished = Vec::new();
        if let Some(pending) = pending
            && !live.contains(&pending)
        {
            unpublished.push(pending);
            live.push(pending);
        }
        let key = CollectionKey::RootRegister { database }.encode()?;
        loop {
            let observed = self.store.get_tagged(&key).await?;
            let current = root_register_at(database, epoch, observed.as_ref().map(|(bytes, _)| bytes.as_ref()))?;
            let next = RootRegister {
                epoch,
                live: live.clone(),
                pending: unpublished.clone(),
                first_split_scan: (current.epoch == epoch).then_some(current.first_split_scan).flatten(),
            };
            let encoded = next.encode()?;
            let applied = match &observed {
                None => matches!(self.store.create(&key, encoded.clone()).await?, CreateOutcome::Created(_)),
                Some((_, tag)) => matches!(self.store.replace(&key, tag, encoded.clone()).await?, ReplaceOutcome::Replaced(_)),
            };
            if applied { return Ok(()); }
        }
    }

    /// Holds this published home catalog in the collector's own root union.
    pub async fn hold_first_split_root(&self, database: Uuid, epoch: u64, root: RegisteredRoot) -> Result<()> {
        self.edit_first_split_root(database, epoch, None, Some(root)).await
    }

    /// Releases the matching hold after the scan stopped reading the catalog.
    pub async fn release_first_split_root(&self, database: Uuid, epoch: u64, root: RegisteredRoot) -> Result<()> {
        self.edit_first_split_root(database, epoch, Some(root), None).await
    }

    async fn edit_first_split_root(
        &self, database: Uuid, epoch: u64, expected: Option<RegisteredRoot>, next: Option<RegisteredRoot>,
    ) -> Result<()> {
        let key = CollectionKey::RootRegister { database }.encode()?;
        loop {
            let observed = self.store.get_tagged(&key).await?;
            let mut current = root_register_at(database, epoch, observed.as_ref().map(|(bytes, _)| bytes.as_ref()))?;
            let held = (current.epoch == epoch).then_some(current.first_split_scan).flatten();
            if held == next {
                return Ok(());
            }
            if expected.is_some() && held != expected {
                return Err(Anomaly::from_code(crate::errors::ROOT_REGISTRY, "The root register holds a different first-split scan"));
            }
            current.epoch = epoch;
            current.first_split_scan = next;
            let encoded = current.encode()?;
            let applied = match &observed {
                None => matches!(self.store.create(&key, encoded).await?, CreateOutcome::Created(_)),
                Some((_, tag)) => matches!(self.store.replace(&key, tag, encoded).await?, ReplaceOutcome::Replaced(_)),
            };
            if applied { return Ok(()); }
        }
    }

    pub async fn read_root_register(&self, database: Uuid) -> Result<Option<RootRegister>> {
        let key = CollectionKey::RootRegister { database }.encode()?;
        match self.store.read_object(&key, ObjectRead::Fresh).await {
            Ok(bytes) => RootRegister::decode(&bytes).map(Some),
            Err(StorageError::MissingObject(_)) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    pub async fn registered_epoch(&self, database: Uuid) -> Result<u64> {
        Ok(self.read_root_register(database).await?.map_or(0, |register| register.epoch))
    }

    pub async fn registered_root(&self, database: Uuid, through: u64, digest: [u8; 32]) -> Result<bool> {
        Ok(self.read_root_register(database).await?.is_some_and(|register| register.live.contains(&(through, digest))))
    }

    pub async fn has_registered_root(&self, database: Uuid) -> Result<bool> {
        Ok(self.read_root_register(database).await?.is_some_and(|register| !register.live.is_empty()))
    }

    /// Removes `database`'s root register (disposal sweep and tests only).
    pub async fn delete_root_register(&self, database: Uuid) -> Result<()> {
        let key = CollectionKey::RootRegister { database }.encode()?;
        delete_missing_ok(self.store, &key).await
    }

    // --- Retirement (create-only, unfenced) ---

    /// Writes `retirement` create-only under `collection/retired/<db>/<at>-<root8>`.
    pub async fn write_retirement(&self, database: Uuid, retirement: &Retirement) -> Result<()> {
        if retirement.is_empty() {
            return Ok(());
        }
        let root_prefix: [u8; 8] = retirement.root[..8].try_into().expect("32-byte digest has 8-byte prefix");
        let key = CollectionKey::Retirement { database, at: retirement.at, root_prefix }.encode()?;
        let bytes = retirement.encode()?;
        match self.store.put(&key, bytes).await {
            Ok(()) | Err(StorageError::ConflictingObject(_)) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    /// Lists and decodes `database`'s pending retirements, oldest root first. Refuses any unknown or malformed key.
    pub async fn retirements(&self, database: Uuid) -> Result<Vec<(ObjectKey, Retirement)>> {
        futures::TryStreamExt::try_collect(self.retirement_records(database).await?).await
    }

    /// Reads one pending retirement record at a time in root order.
    pub async fn retirement_records(&self, database: Uuid) -> Result<impl futures::Stream<Item = Result<(ObjectKey, Retirement)>> + Send + '_> {
        let prefix = ObjectKey::new(Self::retired_prefix(database))?;
        let mut keys: Vec<ObjectKey> = self.store.list(Some(&prefix)).await?.into_iter().map(|object| object.key).collect();
        keys.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        let store = self.store;
        Ok(futures::stream::try_unfold(keys.into_iter(), move |mut keys| async move {
            for key in keys.by_ref() {
                if !matches!(CollectionKey::parse(&key, database)?, CollectionKey::Retirement { .. }) {
                    return Err(bad_key(&key, "unexpected key under retired prefix"));
                }
                let bytes = match store.read_object(&key, ObjectRead::Fresh).await {
                    Ok(bytes) => bytes,
                    Err(StorageError::MissingObject(_)) => continue,
                    Err(error) => return Err(error.into()),
                };
                return Ok(Some(((key, Retirement::decode(&bytes)?), keys)));
            }
            Ok(None)
        }))
    }

    pub async fn delete_retirement(&self, key: &ObjectKey) -> Result<()> {
        delete_missing_ok(self.store, key).await
    }

    /// Commits the admission before sending the key deletion.
    /// The same admitted extent can be recorded again without resetting its settlement.
    pub async fn record_segment_drop(
        &self, database: Uuid, segment: Uuid, extent: SegmentExtent,
    ) -> Result<SegmentRetirement> {
        self.begin_segment_drop(database, segment, extent).await.map(|(retirement, _)| retirement)
    }

    /// [`Self::record_segment_drop`], also answering whether this call started a new intent.
    /// A new admission can reopen a withdrawn extent.
    /// An existing pending intent may already have sent the key deletion, so the caller may withdraw only a new intent.
    pub async fn begin_segment_drop(
        &self, database: Uuid, segment: Uuid, extent: SegmentExtent,
    ) -> Result<(SegmentRetirement, bool)> {
        let key = CollectionKey::SegmentRetirement { database, segment }.encode()?;
        let pending = SegmentRetirement::pending(extent)?;
        let pending_bytes = pending.encode()?;
        loop {
            if matches!(self.store.create(&key, pending_bytes.clone()).await?, CreateOutcome::Created(_)) {
                return Ok((pending, true));
            }
            let Some((bytes, tag)) = self.store.get_tagged(&key).await? else { continue };
            let current = SegmentRetirement::decode(&bytes)?;
            if current.extent != extent {
                return Err(malformed_retirement());
            }
            if current.state != SegmentRetirementState::Withdrawn {
                return Ok((current, false));
            }
            if matches!(self.store.replace(&key, &tag, pending_bytes.clone()).await?, ReplaceOutcome::Replaced(_)) {
                return Ok((pending, true));
            }
        }
    }

    /// Withdraws an attempt Logkeeper refused before deleting `K_S`.
    /// Keeps the extent so collection still accounts for the refused segment even if a settled extent overlaps it.
    pub async fn withdraw_segment_drop(&self, database: Uuid, segment: Uuid) -> Result<()> {
        let key = CollectionKey::SegmentRetirement { database, segment }.encode()?;
        loop {
            let Some((bytes, tag)) = self.store.get_tagged(&key).await? else { return Ok(()) };
            let mut record = SegmentRetirement::decode(&bytes)?;
            if record.state != SegmentRetirementState::Pending {
                return Ok(());
            }
            record.state = SegmentRetirementState::Withdrawn;
            if matches!(self.store.replace(&key, &tag, record.encode()?).await?, ReplaceOutcome::Replaced(_)) {
                return Ok(());
            }
        }
    }

    /// Records a successful regional deletion and the deadline for outstanding leases.
    /// Concurrent retries preserve the first recorded deadline.
    pub async fn settle_segment_drop(
        &self, database: Uuid, segment: Uuid, leases_until: rtdb_log::time::WitnessedDeadline,
    ) -> Result<()> {
        let key = CollectionKey::SegmentRetirement { database, segment }.encode()?;
        loop {
            let (bytes, tag) = self.store.get_tagged(&key).await?.ok_or_else(malformed_retirement)?;
            let mut record = SegmentRetirement::decode(&bytes)?;
            match record.state {
                SegmentRetirementState::Pending => {}
                SegmentRetirementState::Withdrawn => return Err(malformed_retirement()),
                SegmentRetirementState::Settled(_) => return Ok(()),
            }
            record.state = SegmentRetirementState::Settled(leases_until);
            if matches!(self.store.replace(&key, &tag, record.encode()?).await?, ReplaceOutcome::Replaced(_)) {
                return Ok(());
            }
        }
    }

    /// Reads the drop journal for this exact database, segment and fenced extent.
    pub async fn segment_drop(
        &self, database: Uuid, segment: Uuid, extent: SegmentExtent,
    ) -> Result<Option<SegmentRetirementState>> {
        let key = CollectionKey::SegmentRetirement { database, segment }.encode()?;
        let Some((bytes, _)) = self.store.get_tagged(&key).await? else { return Ok(None) };
        let record = SegmentRetirement::decode(&bytes)?;
        if record.extent != extent {
            return Err(malformed_retirement());
        }
        Ok(Some(record.state))
    }

    /// Loads the retirement evidence independently of Logkeeper's predecessor descriptions.
    pub async fn segment_retirements(&self, database: Uuid) -> Result<Vec<(Uuid, SegmentRetirement)>> {
        let prefix = ObjectKey::new(segment_retirement_prefix(database))?;
        let mut records = Vec::new();
        for object in self.store.list(Some(&prefix)).await? {
            let CollectionKey::SegmentRetirement { segment, .. } = CollectionKey::parse(&object.key, database)? else {
                return Err(bad_key(&object.key, "unexpected key under segment retirement prefix"));
            };
            let bytes = self.store.read_object(&object.key, ObjectRead::Fresh).await?;
            records.push((segment, SegmentRetirement::decode(&bytes)?));
        }
        Ok(records)
    }

    /// Records a drop acknowledgement after both key homes and the recovery history copy settle.
    pub async fn acknowledge_segment_drop(&self, log: &rtdb_log::DatabaseLog, segment: Uuid, extent: SegmentExtent) -> Result<()> {
        if let Some(recovery) = log.recovery_shipper() {
            recovery.retire(&log.db, logkeeper_contract::SegmentId(segment.as_u128()),
                logkeeper_contract::Lsn(extent.base), logkeeper_contract::Lsn(extent.end)).await?;
        }
        let until = log.segment_key_lease_deadline().await?;
        self.settle_segment_drop(log.database(), segment, until).await
    }

    /// Re-drives each pending drop, even when no keeper describes the segment.
    ///
    /// A pending record exists only once the drop was authorized: admitted by Logkeeper under a covering checkpoint, or
    /// by a checked terminal End. A crash may have struck before or after the key deletion and before the keepers were
    /// asked to drop the ciphertext bytes. So where `coverage` (the seated writer's newest checkpoint) covers the
    /// extent and the current predecessor chain still describes the segment, the drop is sent again through Logkeeper's
    /// `drop_segment`, which deletes `K_S` and asks every keeper to drop its bytes too. Any definite refusal there
    /// (bytes already gone, a weaker coverage than the admission's) falls back to deleting `K_S` with the key home,
    /// which the record authorizes; an unknown outcome is retried by the next resume.
    /// Reports every settled identity to the seat even when another journal entry fails.
    pub async fn resume_segment_drops(
        &self, log: &rtdb_log::DatabaseLog, coverage: Option<&logkeeper_contract::Checkpoint>,
        forget: impl FnOnce(&[logkeeper_contract::SegmentId]) + Send,
    ) -> Result<()> {
        let prefix = ObjectKey::new(segment_retirement_prefix(log.database()))?;
        let mut dropped = Vec::new();
        let mut failure = None;
        for object in self.store.list(Some(&prefix)).await? {
            let outcome = async {
                let CollectionKey::SegmentRetirement { segment, .. } = CollectionKey::parse(&object.key, log.database())? else {
                    return Err(bad_key(&object.key, "unexpected key under segment retirement prefix"));
                };
                let bytes = self.store.read_object(&object.key, ObjectRead::Fresh).await?;
                let retirement = SegmentRetirement::decode(&bytes)?;
                match retirement.state {
                    SegmentRetirementState::Withdrawn => return Ok(None),
                    SegmentRetirementState::Settled(_) => {}
                    SegmentRetirementState::Pending => self.resume_segment_drop(log, segment, retirement.extent, coverage).await?,
                }
                Ok(Some(logkeeper_contract::SegmentId(segment.as_u128())))
            }.await;
            match outcome {
                Ok(Some(segment)) => dropped.push(segment),
                Ok(None) => {}
                Err(error) => { failure.get_or_insert(error); }
            }
        }
        forget(&dropped);
        failure.map_or(Ok(()), Err)
    }

    /// Completes one exact admission whose journal entry is pending.
    pub async fn resume_segment_drop(
        &self, log: &rtdb_log::DatabaseLog, segment: Uuid, extent: SegmentExtent,
        coverage: Option<&logkeeper_contract::Checkpoint>,
    ) -> Result<()> {
        use logkeeper_contract::{Lsn, WriteError};

        if let Some(coverage) = coverage.filter(|coverage| extent.end <= coverage.through.0)
            && let Ok(Some(described)) = log.segment_holding(Lsn(extent.base)).await
            && described.id.0 == segment.as_u128()
        {
            match log.maintenance.drop_segment(&described, coverage).await {
                Ok(()) => return self.acknowledge_segment_drop(log, segment, extent).await,
                Err(WriteError::Definite(_)) => {}
                Err(error) => return Err(rtdb_log::write_error(error)),
            }
        }
        log.settle_admitted_segment_drop(segment).await?;
        self.acknowledge_segment_drop(log, segment, extent).await
    }

    // --- FinalRetirement (create-only, one per database, Disposer::Retire only) ---

    /// Writes `record` create-only under `collection/final-retirement/<db>`.
    pub async fn write_final_retirement(&self, record: &FinalRetirement) -> Result<()> {
        let key = CollectionKey::FinalRetirement { database: record.database }.encode()?;
        let bytes = record.encode()?;
        Ok(self.store.put(&key, bytes).await?)
    }

    pub async fn final_retirement(&self, database: Uuid) -> Result<Option<FinalRetirement>> {
        let key = CollectionKey::FinalRetirement { database }.encode()?;
        match self.store.read_object(&key, ObjectRead::Fresh).await {
            Ok(bytes) => FinalRetirement::decode(&bytes, database).map(Some),
            Err(StorageError::MissingObject(_)) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    pub async fn has_final_retirement(&self, database: Uuid) -> Result<bool> {
        Ok(self.final_retirement(database).await?.is_some())
    }

    pub async fn delete_final_retirement(&self, database: Uuid) -> Result<()> {
        let key = CollectionKey::FinalRetirement { database }.encode()?;
        delete_missing_ok(self.store, &key).await
    }

    // --- Claim & Claimed<ObjectKey> (create-only, multiple per object) ---

    /// Creates an upload claim for `object` under `(database, claimant, ring)` and returns its [`Claimed`] ticket.
    pub async fn claim(
        &self,
        database: Uuid,
        claimant: Claimant,
        ring: Option<KeyringId>,
        object: ObjectKey,
    ) -> Result<Claimed<ObjectKey>> {
        let claim_key = CollectionKey::Claim {
            database,
            claimant,
            ring,
            object: object.clone(),
        }
        .encode()?;
        match self.store.put(&claim_key, Bytes::from_static(&[1])).await {
            Ok(()) | Err(StorageError::ConflictingObject(_)) => Ok(Claimed { object, claim_key }),
            Err(error) => Err(error.into()),
        }
    }

    /// Lists every claim under `collection/claims/<db>/`, grouped by claimed object. Refuses any malformed key.
    pub async fn claims(&self, database: Uuid) -> Result<BTreeMap<ObjectKey, Vec<Claim>>> {
        let prefix = ObjectKey::new(Self::claims_prefix(database))?;
        let mut by_object: BTreeMap<ObjectKey, Vec<Claim>> = BTreeMap::new();
        for listed in self.store.list(Some(&prefix)).await? {
            let CollectionKey::Claim { database: listed_db, claimant, ring, object } = CollectionKey::parse(&listed.key, database)? else {
                return Err(bad_key(&listed.key, "unexpected key under claims prefix"));
            };
            by_object.entry(object.clone()).or_default().push(Claim {
                db: listed_db,
                claimant,
                object,
                ring,
                key: listed.key,
            });
        }
        Ok(by_object)
    }

    /// Whether `database` has any writer-epoch claim strictly older than `epoch`.
    pub async fn any_writer_claim_before(&self, database: Uuid, epoch: u64) -> Result<bool> {
        Ok(self.claims(database).await?.values().flatten().any(|claim| {
            matches!(claim.claimant, Claimant::WriterEpoch(claimed) if claimed < epoch)
        }))
    }

    /// Records `objects` as claimed by the log tail at `position` (`Claimant::LogTail(position)`).
    pub async fn claim_log_tail(&self, database: Uuid, position: u64, objects: &[ObjectKey]) -> Result<()> {
        for object in objects {
            self.claim(database, Claimant::LogTail(position), None, object.clone()).await?;
        }
        Ok(())
    }

    /// Returns every log-tail claim for `database`.
    pub async fn log_tail_claims(&self, database: Uuid) -> Result<Vec<Claim>> {
        let claims = self.claims(database).await?;
        Ok(claims
            .into_values()
            .flatten()
            .filter(|claim| matches!(claim.claimant, Claimant::LogTail(_)))
            .collect())
    }

    /// Releases every `Claimant::LogTail(at)` claim covered by a root at `through` (`at <= through`).
    pub async fn settle_log_tail(&self, database: Uuid, through: u64) -> Result<()> {
        for claim in self.log_tail_claims(database).await? {
            if matches!(claim.claimant, Claimant::LogTail(at) if at <= through) {
                delete_missing_ok(self.store, &claim.key).await?;
            }
        }
        Ok(())
    }

    pub async fn release_claim(&self, claim: &Claim) -> Result<()> {
        delete_missing_ok(self.store, &claim.key).await
    }

    pub async fn release_claims(&self, claims: &[Claim]) -> Result<()> {
        for claim in claims {
            delete_missing_ok(self.store, &claim.key).await?;
        }
        Ok(())
    }

    pub async fn release_claim_key(&self, key: &ObjectKey) -> Result<()> {
        delete_missing_ok(self.store, key).await
    }

    // --- Tombstone (create-only, one disposal-started fact) ---

    pub async fn write_tombstone(&self, database: Uuid, parent: Option<Uuid>, ending: DisposalEnd) -> Result<()> {
        let bytes = serde_json::to_vec(&DisposalAdmission { parent, ending }).map(Bytes::from)
            .map_err(|_| malformed_disposal())?;
        let key = CollectionKey::Tombstone { database, version: Uuid::new_v4() }.encode()?;
        match self.store.create(&key, bytes).await? {
            CreateOutcome::Created(_) => Ok(()),
            CreateOutcome::Occupied => Err(StorageError::ConflictingObject(key.to_string()).into()),
        }
    }

    /// Reads all tombstones for `database`. Refuses any unknown or malformed key under its tombstone prefix.
    pub async fn tombstones(&self, database: Uuid) -> Result<Vec<Tombstone>> {
        let prefix = ObjectKey::new(Self::tombstone_prefix(database))?;
        let mut observed = Vec::new();
        for listed in self.store.list(Some(&prefix)).await? {
            match CollectionKey::parse(&listed.key, database)? {
                CollectionKey::Tombstone { .. } => {}
                _ => return Err(bad_key(&listed.key, "unexpected key under tombstone prefix")),
            }
            match self.store.read_object(&listed.key, ObjectRead::Fresh).await {
                Ok(bytes) => {
                    let admission = serde_json::from_slice(&bytes).map_err(|_| malformed_disposal())?;
                    observed.push(Tombstone { key: listed.key, database, admission });
                }
                Err(StorageError::MissingObject(_)) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(observed)
    }

    pub async fn is_disposed(&self, database: Uuid) -> Result<bool> {
        Ok(!self.tombstones(database).await?.is_empty())
    }

    /// Deletes the specific observed tombstone key.
    pub async fn delete_tombstone(&self, tombstone: Tombstone) -> Result<()> {
        delete_missing_ok(self.store, &tombstone.key).await
    }

    pub async fn forget_tombstones(&self, observed: Vec<Tombstone>) -> Result<()> {
        for tombstone in observed {
            self.delete_tombstone(tombstone).await?;
        }
        Ok(())
    }

    pub async fn disposal_settled(&self, database: Uuid) -> Result<Option<DisposalSettled>> {
        self.read_disposal_completion(CollectionKey::DisposalSettled { database }).await
    }

    async fn read_disposal_completion(&self, key: CollectionKey) -> Result<Option<DisposalSettled>> {
        match self.store.read_object(&key.encode()?, ObjectRead::Fresh).await {
            Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes).map_err(|_| malformed_disposal())?)),
            Err(StorageError::MissingObject(_)) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    async fn write_disposal_completion(&self, key: CollectionKey, record: DisposalSettled) -> Result<()> {
        let bytes = serde_json::to_vec(&record).map(Bytes::from).map_err(|_| malformed_disposal())?;
        match self.store.create(&key.encode()?, bytes).await? {
            CreateOutcome::Created(_) => Ok(()),
            CreateOutcome::Occupied if self.read_disposal_completion(key).await? == Some(record) => Ok(()),
            CreateOutcome::Occupied => Err(malformed_disposal()),
        }
    }

    /// Preserves the settlement across a crash between removing the last tombstone and publishing the receipt.
    /// The caller has completed the object sweep and released the lineage's references.
    pub async fn prepare_disposal_completion(&self, tombstone: &Tombstone, empty_log: bool) -> Result<bool> {
        let database = tombstone.database;
        let end = match tombstone.ending() {
            DisposalEnd::Dropped { end } => end,
            DisposalEnd::Unborn => 0,
            DisposalEnd::DeclaredLoss => return Ok(false),
        };
        let retirements = self.segment_retirements(database).await?;
        let lease_deadline = if empty_log && retirements.is_empty() {
            rtdb_log::WitnessedDeadline::from_micros(i64::MIN)
        } else {
            let Some(deadline) = tiled_log_deadline(end, retirements) else { return Ok(false) };
            deadline
        };
        self.write_disposal_completion(CollectionKey::DisposalReady { database }, DisposalSettled { end, lease_deadline }).await?;
        Ok(true)
    }

    /// Publishes only a previously prepared receipt, after the last tombstone and object roots have been removed.
    pub async fn finish_disposal(&self, database: Uuid) -> Result<Option<DisposalSettled>> {
        if let Some(record) = self.disposal_settled(database).await? {
            return Ok(Some(record));
        }
        let Some(record) = self.read_disposal_completion(CollectionKey::DisposalReady { database }).await? else {
            return Ok(None);
        };
        if self.is_disposed(database).await?
            || self.has_final_retirement(database).await?
            || self.read_root_register(database).await?.is_some()
            || !self.store.list(Some(&ObjectKey::new(format!("db/{database}/roots"))?)).await?.is_empty()
        {
            return Ok(None);
        }
        self.write_disposal_completion(CollectionKey::DisposalSettled { database }, record).await?;
        Ok(Some(record))
    }

    /// Deletes the tombstone of a disposed `child` once `parent`'s lineage manifest and birth record no longer name it.
    pub async fn forget_left_child(&self, parent: Uuid, child: Uuid) -> Result<()> {
        let observed = self.tombstones(child).await?;
        if observed.is_empty()
            || lineage::has_child(self.store, parent, child).await?
            || lineage::exists(self.store, child).await?
            || lineage_secrets::has_birth(self.store, child).await?
        {
            return Ok(());
        }
        let observed = observed.into_iter().filter(|tombstone| tombstone.parent() == Some(parent)).collect();
        self.forget_tombstones(observed).await
    }
}

fn malformed_disposal() -> Anomaly {
    Anomaly::from_code(crate::errors::DISPOSAL_TOMBSTONE, "Malformed or conflicting disposal evidence")
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use super::*;

    #[test]
    fn collection_key_round_trips_every_variant_and_refuses_unknown_or_malformed_keys() {
        let db = Uuid::from_bytes([0x11; 16]);
        let issuer = Uuid::from_bytes([0x22; 16]);
        let job = Uuid::from_bytes([0x33; 16]);
        let version = Uuid::from_bytes([0x44; 16]);
        let ring = KeyringId { lineage: LineageId([0xaa; 16]), keyring: [0xbb; 16] };
        let obj = ObjectKey::new("~objects/ab/0000000000000001").unwrap();
        let cases = [
            CollectionKey::RootRegister { database: db },
            CollectionKey::Retirement { database: db, at: 42, root_prefix: [1, 2, 3, 4, 5, 6, 7, 8] },
            CollectionKey::RetirementSeals { database: db, at: 42, root_prefix: [1, 2, 3, 4, 5, 6, 7, 8] },
            CollectionKey::FinalRetirement { database: db },
            CollectionKey::Claim { database: db, claimant: Claimant::WriterEpoch(7), ring: Some(ring), object: obj.clone() },
            CollectionKey::Claim { database: db, claimant: Claimant::LogTail(9), ring: None, object: obj.clone() },
            CollectionKey::Claim { database: db, claimant: Claimant::Rewrite(job), ring: Some(ring), object: obj.clone() },
            CollectionKey::Claim { database: db, claimant: Claimant::EraseJob { issuer, position: 15 }, ring: Some(ring), object: obj },
            CollectionKey::Tombstone { database: db, version },
        ];
        let other_db = Uuid::from_bytes([0x55; 16]);
        for expected in cases {
            let encoded = expected.encode().unwrap();
            assert_eq!(KeyFamily::of(&encoded).unwrap(), KeyFamily::CollectionOfNames);
            assert_eq!(CollectionKey::parse(&encoded, db).unwrap(), expected);
            let foreign = CollectionKey::parse(&encoded, other_db).unwrap_err();
            assert_eq!(foreign.code.name, "rtdb/collection-key", "foreign database key must be refused at decode");
        }

        let foreign_root = ObjectKey::new(format!("collection/claims/{}/epoch.00000000000000000001/-/db/{other_db}/roots/00000000000000000001", db.simple())).unwrap();
        assert_eq!(CollectionKey::parse(&foreign_root, db).unwrap_err().code.name, "rtdb/collection-key");
        let foreign_seal = ObjectKey::new(format!("collection/claims/{}/epoch.00000000000000000001/-/data/test/adapter-seals/{}/pack", db.simple(), other_db.simple())).unwrap();
        assert_eq!(CollectionKey::parse(&foreign_seal, db).unwrap_err().code.name, "rtdb/collection-key");

        let bad = [
            "collection/unknown/11111111111111111111111111111111",
            "collection/roots/not-a-uuid",
            "collection/tombstone/11111111111111111111111111111111",
            "collection/retired/11111111111111111111111111111111/42-0102030405060708",
            "collection/claims/11111111111111111111111111111111/erase-pending/-/data",
            "collection/loss-released/11111111111111111111111111111111",
        ];
        assert!(ObjectKey::new("collection/claims/11111111111111111111111111111111/epoch.00000000000000000001/-/s3://bucket/obj").is_err());
        for key in bad {
            let err = CollectionKey::parse(&ObjectKey::new(key).unwrap(), db).unwrap_err();
            assert_eq!(err.code.name, "rtdb/collection-key", "{key} must be refused");
        }
    }

    #[tokio::test]
    async fn a_segment_drop_intent_survives_retry_and_never_resets_settlement() {
        use rtdb_log::time::WitnessedDeadline;

        let store = crate::memory::units();
        let db = Uuid::from_u128(1);
        let segment = Uuid::from_u128(2);
        let extent = SegmentExtent { base: 7, end: 15, begins_log: true };
        let records = CollectionRecords::new(&store);
        let pending = records.record_segment_drop(db, segment, extent).await.unwrap();
        assert_eq!(pending.state, SegmentRetirementState::Pending);
        assert!(records.settle_segment_drop(db, Uuid::from_u128(3), WitnessedDeadline::from_micros(20)).await.is_err());

        let reopened = CollectionRecords::new(&store);
        assert_eq!(reopened.segment_retirements(db).await.unwrap(), vec![(segment, pending)]);
        assert!(reopened.record_segment_drop(db, segment, SegmentExtent { end: 16, ..extent }).await.is_err());
        let deadline = WitnessedDeadline::from_micros(30);
        reopened.settle_segment_drop(db, segment, deadline).await.unwrap();
        reopened.settle_segment_drop(db, segment, WitnessedDeadline::from_micros(60)).await.unwrap();
        let settled = reopened.record_segment_drop(db, segment, extent).await.unwrap();
        assert_eq!(settled.state, SegmentRetirementState::Settled(deadline));
        assert_eq!(reopened.segment_retirements(db).await.unwrap(), vec![(segment, settled)]);
        assert!(reopened.segment_retirements(Uuid::from_u128(4)).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn disposal_receipt_requires_a_settled_tile_and_survives_tombstone_removal() {
        use rtdb_log::WitnessedDeadline;

        let store = crate::memory::units();
        let db = Uuid::from_u128(1);
        let beginnings = Uuid::from_u128(2);
        let middle = Uuid::from_u128(3);
        let tail = Uuid::from_u128(4);
        let records = CollectionRecords::new(&store);
        assert!(records.finish_disposal(db).await.unwrap().is_none());
        records.write_tombstone(db, None, DisposalEnd::Dropped { end: 15 }).await.unwrap();
        let tombstone = records.tombstones(db).await.unwrap().pop().unwrap();

        records.record_segment_drop(db, beginnings, SegmentExtent { base: 7, end: 10, begins_log: true }).await.unwrap();
        records.record_segment_drop(db, tail, SegmentExtent { base: 12, end: 15, begins_log: false }).await.unwrap();
        let first = WitnessedDeadline::from_micros(20);
        let last = WitnessedDeadline::from_micros(40);
        records.settle_segment_drop(db, beginnings, first).await.unwrap();
        records.settle_segment_drop(db, tail, last).await.unwrap();
        assert!(!records.prepare_disposal_completion(&tombstone, false).await.unwrap());

        records.record_segment_drop(db, middle, SegmentExtent { base: 11, end: 11, begins_log: false }).await.unwrap();
        assert!(!records.prepare_disposal_completion(&tombstone, false).await.unwrap());
        records.withdraw_segment_drop(db, middle).await.unwrap();
        assert!(records.settle_segment_drop(db, middle, first).await.is_err());
        assert!(!records.prepare_disposal_completion(&tombstone, false).await.unwrap());
        assert!(records.finish_disposal(db).await.unwrap().is_none());
        let (_, restarted) = records.begin_segment_drop(db, middle, SegmentExtent { base: 11, end: 11, begins_log: false }).await.unwrap();
        assert!(restarted);
        assert!(!records.prepare_disposal_completion(&tombstone, false).await.unwrap());
        records.settle_segment_drop(db, middle, first).await.unwrap();
        assert!(records.prepare_disposal_completion(&tombstone, false).await.unwrap());
        assert!(records.finish_disposal(db).await.unwrap().is_none());
        records.delete_tombstone(tombstone).await.unwrap();
        assert!(records.disposal_settled(db).await.unwrap().is_none());

        let reopened = CollectionRecords::new(&store);
        let expected = DisposalSettled { end: 15, lease_deadline: last };
        assert_eq!(reopened.finish_disposal(db).await.unwrap(), Some(expected));
        assert_eq!(reopened.disposal_settled(db).await.unwrap(), Some(expected));
        assert_eq!(records.finish_disposal(db).await.unwrap(), Some(expected));
    }

    #[tokio::test]
    async fn root_register_refuses_stale_writer_epoch_and_unknown_format() {
        let store = crate::memory::units();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(1);
        records.write_root_register(db, 5, [(10, [1; 32])], Some((12, [2; 32]))).await.unwrap();
        let current = records.read_root_register(db).await.unwrap().unwrap();
        assert_eq!(current.epoch, 5);
        assert_eq!(current.root_published().collect::<Vec<_>>(), vec![(10, [1; 32])]);

        let fenced = records.write_root_register(db, 4, [(8, [3; 32])], None).await.unwrap_err();
        assert_eq!((fenced.category(), fenced.code.name), (AnomalyCategory::Conflict, crate::errors::WRITER_FENCED.name));

        let key = CollectionKey::RootRegister { database: db }.encode().unwrap();
        let bad = br#"{"format":99,"register":{"epoch":1,"live":[],"pending":[]}}"#;
        let (_, tag) = store.get_tagged(&key).await.unwrap().unwrap();
        assert!(matches!(store.replace(&key, &tag, Bytes::from_static(bad)).await.unwrap(), ReplaceOutcome::Replaced(_)));
        let refused = records.read_root_register(db).await.unwrap_err();
        assert_eq!((refused.category(), refused.code.name), (AnomalyCategory::Unsupported, "rtdb/root-registry-format"));
    }

    #[tokio::test]
    async fn home_collection_keeps_the_scan_root_through_compaction_until_release_or_takeover() {
        let store = crate::memory::units();
        let records = CollectionRecords::new(&store);
        let database = Uuid::from_u128(1);
        let (snapshot, compacted) = ((10, [1; 32]), (20, [2; 32]));
        records.write_root_register(database, 1, [snapshot], None).await.unwrap();
        records.hold_first_split_root(database, 1, snapshot).await.unwrap();
        records.write_root_register(database, 1, [compacted], None).await.unwrap();
        let register = records.read_root_register(database).await.unwrap().unwrap();
        assert_eq!(register.walked().copied().collect::<Vec<_>>(), vec![compacted, snapshot]);
        assert_eq!(register.root_published().collect::<Vec<_>>(), vec![compacted]);
        assert!(records.release_first_split_root(database, 1, compacted).await.is_err());
        records.release_first_split_root(database, 1, snapshot).await.unwrap();
        let register = records.read_root_register(database).await.unwrap().unwrap();
        assert_eq!(register.walked().copied().collect::<Vec<_>>(), vec![compacted]);

        records.hold_first_split_root(database, 1, compacted).await.unwrap();
        records.write_root_register(database, 2, [compacted], None).await.unwrap();
        let register = records.read_root_register(database).await.unwrap().unwrap();
        assert_eq!(register.first_split_scan, None);
        assert_eq!(records.hold_first_split_root(database, 1, snapshot).await.unwrap_err().code, crate::errors::WRITER_FENCED);
    }

    /// SHARD-v2 §2, K11 (unrun): a key a root both drops from one image and adds to another, as a merge re-admits the merged
    /// shard's files at home, is recorded as added and never as retired.
    #[test]
    fn a_record_never_retires_a_key_it_adds() {
        let readmitted = ObjectKey::new("~objects/ab/0000000000000001").unwrap();
        let dropped = ObjectKey::new("~objects/ab/0000000000000002").unwrap();
        let retirement = Retirement::from_keys(7, [9; 32], [readmitted.clone(), dropped.clone()], [readmitted.clone()]).unwrap();
        assert_eq!(retirement.retired_keys(), vec![dropped]);
        assert_eq!(retirement.added_keys(), vec![readmitted]);
    }

    #[tokio::test]
    async fn retired_object_validates_kind_and_rejects_mismatched_or_non_relative_keys() {
        let data = ObjectKey::new("~objects/ab/0000000000000001").unwrap();
        let page = ObjectKey::new("catalog/ab/0000000000000001").unwrap();
        let retirement = Retirement::from_keys(7, [9; 32], [data.clone()], [page.clone()]).unwrap();
        let encoded = retirement.encode().unwrap();
        assert_eq!(Retirement::decode(&encoded).unwrap(), retirement);

        let mismatched = br#"{"format":1,"at":7,"root":[0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0],"retired":[{"kind":"catalog_page","key":"~objects/ab/1"}],"added":[]}"#;
        assert!(Retirement::decode(mismatched).is_err());

        let store = crate::memory::units();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(2);
        let final_record = FinalRetirement::from_keys(db, DisposalEnd::Unborn, [data]).unwrap();
        records.write_final_retirement(&final_record).await.unwrap();
        assert_eq!(records.final_retirement(db).await.unwrap(), Some(final_record));
    }

    #[tokio::test]
    async fn claims_support_multiple_claimants_and_refuse_malformed_listed_keys() {
        let store: Arc<UnitStore> = Arc::new(crate::memory::units());
        let records = CollectionRecords::new(store.as_ref());
        let db = Uuid::from_u128(3);
        let ring = KeyringId { lineage: LineageId([2; 16]), keyring: [3; 16] };
        let obj = ObjectKey::new("~objects/ab/0000000000000002").unwrap();

        let ticket1 = records.claim(db, Claimant::WriterEpoch(4), Some(ring), obj.clone()).await.unwrap();
        let ticket2 = records.claim(db, Claimant::LogTail(11), None, obj.clone()).await.unwrap();
        assert_eq!(ticket1.object(), &obj);
        assert_ne!(ticket1.claim_key(), ticket2.claim_key());
        assert_eq!(records.claims(db).await.unwrap()[&obj].len(), 2);

        records.settle_log_tail(db, 11).await.unwrap();
        assert_eq!(records.claims(db).await.unwrap()[&obj].len(), 1);

        let erase = crate::publication::UploadTag::erase_job(Arc::clone(&store), db, 99);
        erase.tag(&obj, ring).await.unwrap();
        assert_eq!(records.claims(db).await.unwrap()[&obj].len(), 2);
        erase.release_all().await.unwrap();
        assert_eq!(records.claims(db).await.unwrap()[&obj].len(), 1);

        let bogus = ObjectKey::new(format!("collection/claims/{}/bogus/-/x", db.simple())).unwrap();
        assert!(matches!(store.create(&bogus, Bytes::from_static(&[1])).await.unwrap(), CreateOutcome::Created(_)));
        assert_eq!(records.claims(db).await.unwrap_err().code.name, "rtdb/collection-key");
    }

    #[tokio::test]
    async fn tombstone_read_refuses_unversioned_key_and_stale_delete_keeps_replacement() {
        let store = crate::memory::units();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(4);
        let parent = Uuid::from_u128(5);
        records.write_tombstone(db, Some(parent), DisposalEnd::Unborn).await.unwrap();
        let mut observed = records.tombstones(db).await.unwrap();
        assert_eq!(observed.len(), 1);
        let first_key = observed[0].key().clone();
        delete_missing_ok(&store, &first_key).await.unwrap();
        records.write_tombstone(db, Some(parent), DisposalEnd::Unborn).await.unwrap();
        records.delete_tombstone(observed.pop().unwrap()).await.unwrap();
        assert_eq!(records.tombstones(db).await.unwrap().len(), 1);

        let bad = ObjectKey::new(format!("collection/tombstone/{}", db.simple())).unwrap();
        assert!(matches!(store.create(&bad, Bytes::new()).await.unwrap(), CreateOutcome::Created(_)));
        assert_eq!(records.tombstones(db).await.unwrap_err().code.name, "rtdb/collection-key");
    }
}
