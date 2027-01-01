//! The unified plaintext collection family (`collection/`, Pass D §3.3).
//!
//! One plaintext family with one typed key codec ([`CollectionKey`]) that refuses unknown or malformed keys on every
//! listing, and one passive IO object ([`CollectionRecords`]) exposing one writer API per record kind:
//!
//! - [`RootRegister`] (`collection/roots/<db>`): positioned coverage checkpoint and physical holds, writer-epoch
//!   fenced (stale writes refused `rtdb/writer-fenced`).
//! - [`Retirement`] (`collection/retired/<db>/<at:020>-<root>`): unfenced candidate list written by the
//!   writer before `RootPublish`, naming objects through typed [`RetiredObject`], merged monotonically if the same
//!   `(at, root)` is republished before collection deletes the prior record.
//! - [`LogRetirement`] (`collection/log-retirement/<db>`): how far the log is given up, and what of that is still owed.
//! - [`LostCut`] (`collection/lost-cut/<db>`): up to where a declared loss is continued, and which pins ended with it.
//! - [`RetiredKeyLeases`] (`collection/retired-key-leases/<db>`): bounded keeper-witnessed `L_KEY` lease deadlines
//!   for punctured/retired upload, image and payload keys.
//! - [`FinalRetirement`] (`collection/final-retirement/<db>`): create-only, one per database, written only by the
//!   disposer's `Retire` arm.
//! - [`Claim`] (`collection/claims/<db>/<claimant>/<ring>/<object>`): create-only upload protection with multiple
//!   claims per object allowed; [`CollectionRecords::claim`] returns the [`Claimed<ObjectKey>`] ticket.
//! - `collection/claims-closed/<db>`: create-only mark of a disposal, after which no writer of the database stores anything
//!   ([`ending`](rtdb_unit_store::ending)). It stays for ever.
//! - `collection/erases-closed/<db>`: the same mark for what an erase of the database stores, once no relative needs one.
//! - [`StagedPayloadKey`] (`collection/staged-payload/<db>/<object>`): write-ahead key custody for a protected staged page.
//! - [`Tombstone`] (`collection/tombstone/<db>/<version>`): create-only disposal admission naming the parent and log end.
//! - [`DisposalSettled`] (`collection/disposal-settled/<db>`): permanent proof of a completed disposal.

use rtdb_effects::plan::drive;
use rtdb_unit_store::unit_store::{UnitStore, found};
use std::{collections::{BTreeMap, BTreeSet}, convert::Infallible};

use bytes::Bytes;
use rtdb_storage_encoding::coord::{Lsn, WriterEpoch};
use rtdb_blob::Dated;
use rtdb_unit_contract::{error::Error as StorageError, key::ObjectKey};
use rtdb_keys::names::{KeyringId, UnitSeal};
use rtdb_blob::{CreateOutcome, ReplaceOutcome, Tag};
use rtdb_reclaim::decide_late_birth;
use rtdb_scalar::big_endian as word;
use rtdb_store::ObjectRead;
use rtdb_store::register::{
    decode_envelope, encode_envelope, TaggedSettlement, WriteId,
};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::ordered_hex::parse_simple_uuid};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use rtdb_unit_store::{lineage, birth_records};
use rtdb_unit_store::publication::claims::{ClaimName, Claimant, Claimed};
use rtdb_unit_contract::{collection_kind::CollectionKind, unit_name::KeyFamily};
use rtdb_unit_store::{passthrough::{Passthrough, delete_missing_ok}, retirement::{OBJECT_HELD, ObjectRetirement, RetirementProbe}};


/// Wire format version for `Retirement`, `FinalRetirement`, and retirement seal records.
pub const COLLECTION_FORMAT: u8 = 1;


#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod basis;
#[allow(clippy::indexing_slicing, clippy::unwrap_used, reason = "Verus proves every index in bounds and every unwrapped value present.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod boundary;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod codec;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod drop_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod edit;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod opening;
mod parked;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod readback;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod register;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod seal_index;
mod trim;
#[allow(clippy::indexing_slicing, clippy::unwrap_used, reason = "Verus proves every index in bounds and every unwrapped value present.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod validation;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod winners;
pub use crate::key_segment::hex;
pub use opening::WriterRoots;
pub use register::{PublishedRoot, RegisteredRoot, RootRegister};
pub(crate) use register::{Coverage, CoveredRoot};
pub use basis::TrimEvidence;
pub use edit::{ParkAdmission, StagedRoot};
pub use parked::ParkedObject;
use drop_step::{RecordAttempt, ReservationWrite};
use edit::{Edited, Refused, RootEdit};
pub use trim::{RootReadBack, TrimBasis, TrimRefusal};

#[cfg(any(test, feature = "test-support"))]
impl StagedRoot {
    /// A test's stand-in for a registration.
    pub fn fixture(database: uuid::Uuid, epoch: u64, root: RegisteredRoot) -> Self {
        Self { database: database.as_u128(), epoch, root }
    }
}

fn bad_key(key: &ObjectKey, detail: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::COLLECTION_KEY, format!("Malformed collection key {}: {detail}", key.as_str()))
}

pub fn malformed_retirement() -> Anomaly {
    Anomaly::from_code(crate::errors::RETIREMENT_RECORD, "A retirement record is malformed")
}

/// Typed key codec for the unified plaintext `collection/` family.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CollectionKey {
    RootRegister { database: Uuid },
    Retirement { database: Uuid, identity: RegisteredRoot },
    LogRetirement { database: Uuid },
    LostCut { database: Uuid },
    RetiredKeyLeases { database: Uuid },
    FinalRetirement { database: Uuid },
    ClaimsClosed { database: Uuid },
    ErasesClosed { database: Uuid },
    HeldAnswerFloor { database: Uuid },
    Claim { database: Uuid, claimant: Claimant, ring: Option<KeyringId>, object: ObjectKey },
    StagedPayload { database: Uuid, address: rtdb_storage_encoding::object::PhysicalObjectName },
    Tombstone { database: Uuid, version: Uuid },
    DisposalReady { database: Uuid },
    DisposalSettled { database: Uuid },
}

impl CollectionKey {
    pub fn database(&self) -> Uuid {
        match *self {
            Self::RootRegister { database }
            | Self::Retirement { database, .. }
            | Self::LogRetirement { database }
            | Self::LostCut { database }
            | Self::RetiredKeyLeases { database }
            | Self::FinalRetirement { database }
            | Self::ClaimsClosed { database }
            | Self::ErasesClosed { database }
            | Self::HeldAnswerFloor { database }
            | Self::Claim { database, .. }
            | Self::StagedPayload { database, .. }
            | Self::Tombstone { database, .. }
            | Self::DisposalReady { database }
            | Self::DisposalSettled { database } => database,
        }
    }

    fn register_kind(&self) -> Option<CollectionKind> {
        match self {
            Self::RootRegister { .. } => Some(CollectionKind::RootRegister),
            Self::LogRetirement { .. } => Some(CollectionKind::LogRetirement),
            Self::LostCut { .. } => Some(CollectionKind::LostCut),
            Self::RetiredKeyLeases { .. } => Some(CollectionKind::RetiredKeyLeases),
            _ => None,
        }
    }

    fn disposal_kind(&self) -> Option<CollectionKind> {
        key_step::unique_family(self.closure_kind(), self.receipt_kind())
    }

    fn closure_kind(&self) -> Option<CollectionKind> {
        match self {
            Self::FinalRetirement { .. } => Some(CollectionKind::FinalRetirement),
            Self::ClaimsClosed { .. } => Some(CollectionKind::ClaimsClosed),
            Self::ErasesClosed { .. } => Some(CollectionKind::ErasesClosed),
            Self::RootRegister { .. } | Self::LogRetirement { .. } | Self::LostCut { .. }
            | Self::RetiredKeyLeases { .. } | Self::HeldAnswerFloor { .. } | Self::DisposalReady { .. }
            | Self::DisposalSettled { .. } | Self::Retirement { .. } | Self::Claim { .. }
            | Self::StagedPayload { .. } | Self::Tombstone { .. } => None,
        }
    }

    fn receipt_kind(&self) -> Option<CollectionKind> {
        match self {
            Self::HeldAnswerFloor { .. } => Some(CollectionKind::HeldAnswerFloor),
            Self::DisposalReady { .. } => Some(CollectionKind::DisposalReady),
            Self::DisposalSettled { .. } => Some(CollectionKind::DisposalSettled),
            Self::RootRegister { .. } | Self::LogRetirement { .. } | Self::LostCut { .. }
            | Self::RetiredKeyLeases { .. } | Self::FinalRetirement { .. } | Self::ClaimsClosed { .. }
            | Self::ErasesClosed { .. } | Self::Retirement { .. } | Self::Claim { .. }
            | Self::StagedPayload { .. } | Self::Tombstone { .. } => None,
        }
    }

    fn named_kind(&self) -> CollectionKind {
        match self {
            Self::Retirement { .. } => CollectionKind::Retirement,
            Self::Claim { .. } => CollectionKind::Claim,
            Self::StagedPayload { .. } => CollectionKind::StagedPayload,
            Self::Tombstone { .. } => CollectionKind::Tombstone,
            _ => CollectionKind::RootRegister,
        }
    }

    pub fn kind(&self) -> CollectionKind {
        match key_step::unit_key_step(self.register_kind(), self.disposal_kind()) {
            Some(kind) => kind,
            None => self.named_kind(),
        }
    }

    pub fn encode(&self) -> Result<ObjectKey> {
        if let Self::Claim { database, claimant, ring, object } = self {
            return ClaimName::encode(*database, *claimant, *ring, object)
                .map_err(|_| bad_key(object, "invalid or foreign upload claim"));
        }
        let directory = self.kind().of(self.database())?;
        match self.record_name() {
            Some(name) => Ok(directory.object(name)?),
            None => Ok(directory.into_key()),
        }
    }

    fn record_name(&self) -> Option<String> {
        match self {
            Self::Retirement { identity: (at, root), .. } => Some(format!("{at:020}-{}", hex(root))),
            Self::StagedPayload { address, .. } => Some(address.to_string()),
            Self::Tombstone { version, .. } => Some(version.simple().to_string()),
            Self::Claim { .. } | Self::RootRegister { .. } | Self::LogRetirement { .. } | Self::LostCut { .. }
            | Self::RetiredKeyLeases { .. } | Self::FinalRetirement { .. } | Self::ClaimsClosed { .. }
            | Self::ErasesClosed { .. } | Self::HeldAnswerFloor { .. } | Self::DisposalReady { .. }
            | Self::DisposalSettled { .. } => None,
        }
    }

    fn parse_register_unit_key(kind: CollectionKind, database: Uuid) -> Option<Self> {
        match kind {
            CollectionKind::RootRegister => Some(Self::RootRegister { database }),
            CollectionKind::LogRetirement => Some(Self::LogRetirement { database }),
            CollectionKind::LostCut => Some(Self::LostCut { database }),
            CollectionKind::RetiredKeyLeases => Some(Self::RetiredKeyLeases { database }),
            _ => None,
        }
    }

    fn parse_disposal_unit_key(kind: CollectionKind, database: Uuid) -> Option<Self> {
        key_step::unique_family(Self::parse_closure_key(kind, database), Self::parse_receipt_key(kind, database))
    }

    fn parse_closure_key(kind: CollectionKind, database: Uuid) -> Option<Self> {
        match kind {
            CollectionKind::FinalRetirement => Some(Self::FinalRetirement { database }),
            CollectionKind::ClaimsClosed => Some(Self::ClaimsClosed { database }),
            CollectionKind::ErasesClosed => Some(Self::ErasesClosed { database }),
            CollectionKind::RootRegister | CollectionKind::LogRetirement | CollectionKind::LostCut
            | CollectionKind::RetiredKeyLeases | CollectionKind::HeldAnswerFloor | CollectionKind::DisposalReady
            | CollectionKind::DisposalSettled | CollectionKind::Retirement | CollectionKind::Claim
            | CollectionKind::StagedPayload | CollectionKind::Tombstone => None,
        }
    }

    fn parse_receipt_key(kind: CollectionKind, database: Uuid) -> Option<Self> {
        match kind {
            CollectionKind::HeldAnswerFloor => Some(Self::HeldAnswerFloor { database }),
            CollectionKind::DisposalReady => Some(Self::DisposalReady { database }),
            CollectionKind::DisposalSettled => Some(Self::DisposalSettled { database }),
            CollectionKind::RootRegister | CollectionKind::LogRetirement | CollectionKind::LostCut
            | CollectionKind::RetiredKeyLeases | CollectionKind::FinalRetirement | CollectionKind::ClaimsClosed
            | CollectionKind::ErasesClosed | CollectionKind::Retirement | CollectionKind::Claim
            | CollectionKind::StagedPayload | CollectionKind::Tombstone => None,
        }
    }

    fn parse_unit_key(kind: CollectionKind, database: Uuid, key: &ObjectKey) -> Result<Self> {
        key_step::unit_key_step(
            Self::parse_register_unit_key(kind, database),
            Self::parse_disposal_unit_key(kind, database),
        ).ok_or_else(|| bad_key(key, "missing record name"))
    }

    fn parse_retirement_key(database: Uuid, name: &str, key: &ObjectKey) -> Result<Self> {
        let (at_seg, root_seg) = name.split_once('-').ok_or_else(|| bad_key(key, "missing retirement root digest"))?;
        let at = rtdb_scalar::decimal20::parse(at_seg.as_bytes()).ok_or_else(|| bad_key(key, "invalid retirement position"))?;
        let root = rtdb_storage_encoding::ordered_hex::parse_hex_bytes::<32>(root_seg).ok_or_else(|| bad_key(key, "invalid retirement root digest"))?;
        Ok(Self::Retirement { database, identity: (at, root) })
    }

    fn parse_claim(key: &ObjectKey) -> Result<Self> {
        let ClaimName { database, claimant, ring, object } = ClaimName::parse(key)
            .map_err(|_| bad_key(key, "invalid or foreign upload claim"))?;
        Ok(Self::Claim { database, claimant, ring, object })
    }

    fn parse_named_key(kind: CollectionKind, database: Uuid, name: &str, key: &ObjectKey) -> Result<Self> {
        match kind {
            CollectionKind::Retirement => Self::parse_retirement_key(database, name, key),
            CollectionKind::StagedPayload => Ok(Self::StagedPayload { database, address: name.parse().map_err(|_| bad_key(key, "invalid staged payload address"))? }),
            CollectionKind::Claim => Self::parse_claim(key),
            CollectionKind::Tombstone => Ok(Self::Tombstone { database, version: parse_simple_uuid(name).ok_or_else(|| bad_key(key, "invalid tombstone version"))? }),
            _ => Err(bad_key(key, "extra path segment after the database")),
        }
    }

    /// Parses `key` for `expected_database`, refusing malformed, non-canonical, or foreign-database keys at decode time.
    pub fn parse(key: &ObjectKey, expected_database: Uuid) -> Result<Self> {
        let (kind, database, name) = CollectionKind::read(key).ok_or_else(|| bad_key(key, "unknown record kind or invalid database"))?;
        let parsed = match name {
            None => Self::parse_unit_key(kind, database, key)?,
            Some(name) => Self::parse_named_key(kind, database, name, key)?,
        };
        if !key_step::belongs_to_database(parsed.database().as_u128(), expected_database.as_u128()) {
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
#[serde(tag = "kind", content = "key", rename_all = "snake_case", deny_unknown_fields)]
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
        let (_, make) = Self::retirable_family(&key)?;
        Ok(make(key))
    }

    fn retirable_family(key: &ObjectKey) -> Result<(KeyFamily, fn(ObjectKey) -> Self)> {
        let family = KeyFamily::of(key)?;
        let make = key_step::unique_family(Self::data_object(family), Self::evidence_object(family))
            .ok_or_else(|| Anomaly::from_code(
                crate::errors::RETIREMENT_RECORD,
                format!("Key {} of family {:?} is not a retirable object", key.as_str(), family),
            ))?;
        Ok((family, make))
    }

    fn data_object(family: KeyFamily) -> Option<fn(ObjectKey) -> Self> {
        match family {
            KeyFamily::CatalogPage => Some(Self::CatalogPage),
            KeyFamily::Object => Some(Self::PublishedObject),
            KeyFamily::RootOfPositions => Some(Self::RootObject),
            KeyFamily::EraseLedger | KeyFamily::EraseProgress | KeyFamily::ErasurePatch
            | KeyFamily::AdapterEvidence | KeyFamily::WrappedTokenKey | KeyFamily::HeldAnswer
            | KeyFamily::ManifestOfIds | KeyFamily::CollectionOfNames => None,
        }
    }

    fn evidence_object(family: KeyFamily) -> Option<fn(ObjectKey) -> Self> {
        match family {
            KeyFamily::AdapterEvidence => Some(Self::AdapterEvidence),
            KeyFamily::EraseLedger => Some(Self::EraseLedger),
            KeyFamily::ErasurePatch => Some(Self::ErasurePatch),
            KeyFamily::Object | KeyFamily::CatalogPage | KeyFamily::EraseProgress
            | KeyFamily::WrappedTokenKey | KeyFamily::RootOfPositions | KeyFamily::HeldAnswer
            | KeyFamily::ManifestOfIds | KeyFamily::CollectionOfNames => None,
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
        let declared = match self {
            Self::CatalogPage(_) => KeyFamily::CatalogPage,
            Self::PublishedObject(_) => KeyFamily::Object,
            Self::RootObject(_) => KeyFamily::RootOfPositions,
            Self::AdapterEvidence(_) => KeyFamily::AdapterEvidence,
            Self::EraseLedger(_) => KeyFamily::EraseLedger,
            Self::ErasurePatch(_) => KeyFamily::ErasurePatch,
        };
        let (expected, _) = Self::retirable_family(self.key())?;
        if expected != declared {
            return Err(malformed_retirement());
        }
        Ok(())
    }
}

#[cfg(test)]
use crate::root_history::RootHistory;
use crate::root_history::sealed_root;

/// One successful read of the root register: the stored bytes, the register and write identity they decode to, and
/// the provider tag a replace expects.
struct ObservedRoot {
    bytes: Bytes,
    register: RootRegister,
    tag: Tag,
    write: WriteId,
}

use key_step::{RootOutcome, RootSend};
use std::ops::ControlFlow;

type RootAnswer = (Option<RegisteredRoot>, Option<StagedRoot>);
type PendingRoot = Option<(RootWrite, RootAnswer)>;

fn root_read_error(database: Uuid, error: Anomaly, unknown: bool) -> Anomaly {
    if unknown {
        rtdb_store::register::outcome_unknown(
            format!("Read-back to settle a root register write for {database} failed: {error}"),
        )
    } else {
        error
    }
}

fn root_outcome(
    database: Uuid, outcome: RootOutcome<RootWrite, RootAnswer, Anomaly>,
) -> Result<ControlFlow<RootAnswer, PendingRoot>> {
    match outcome {
        RootOutcome::Applied(answer) => Ok(ControlFlow::Break(answer)),
        RootOutcome::Retry(pending) => Ok(ControlFlow::Continue(pending)),
        RootOutcome::Uncertain(error) => Err(rtdb_store::register::outcome_unknown(
            format!("A root register create for {database} is still in flight, and the next was refused: {error}"),
        )),
        RootOutcome::Failed(error) => Err(error),
    }
}

/// One scheduled root-register edit: its exact bytes and the observed write it replaces, or none to create.
///
/// The write identity is drawn fresh for every logical edit and stored in the bytes, so the bytes of two distinct
/// edits never coincide even when their registers do (`A -> B -> A`), and a content-derived provider tag never
/// recurs while the register exists.
///
/// Scheduled bytes are not persisted bytes: a send can land with its reply lost, and a later read observes either
/// exactly these bytes or another write. An equal register written by another edit has other bytes and never
/// credits this one.
struct RootWrite {
    predecessor: Option<(Tag, Bytes)>,
    bytes: Bytes,
}

impl RootWrite {
    fn schedule(entropy: &dyn bijection_effects::Entropy, edited: &Edited, observed: Option<&ObservedRoot>) -> Result<Self> {
        let mut write = WriteId::fresh(entropy)?;
        while observed.is_some_and(|held| key_step::write_id_collides(held.write == write)) {
            write = WriteId::fresh(entropy)?;
        }
        let predecessor = observed.map(|held| (held.tag.clone(), held.bytes.clone()));
        Ok(Self { predecessor, bytes: edited.register().encode(write)? })
    }

    async fn send_raw(&self, store: &UnitStore, key: &ObjectKey) -> std::result::Result<bool, StorageError> {
        match &self.predecessor {
            None => store.create(key, self.bytes.clone()).await.map(|outcome| matches!(outcome, CreateOutcome::Created(_))),
            Some((tag, _)) => store.replace(key, tag, self.bytes.clone()).await.map(|outcome| matches!(outcome, ReplaceOutcome::Replaced(_))),
        }
    }

    /// Sends the scheduled bytes once. Only a provider error that may have applied leaves the outcome unknown.
    async fn send(&self, store: &UnitStore, key: &ObjectKey) -> Result<RootSend> {
        let reply = self.send_raw(store, key).await.map_err(|error| (error.is_unknown_write(), error));
        key_step::root_send_step(reply).map_err(Anomaly::from)
    }

    fn settle(&self, observed: Option<&ObservedRoot>) -> TaggedSettlement {
        readback::settle(
            self.predecessor.as_ref().map(|(_, bytes)| bytes.as_ref()), &self.bytes,
            observed.map(|held| held.bytes.as_ref()),
        )
    }
}

impl RootRegister {
    /// The roots this database published itself. The entry of an imported birth keeps the catalog that its image was
    /// projected into and is none of them: no root object stands for it, and the birth root answers until the first own root.
    pub fn published_objects(&self) -> impl Iterator<Item = PublishedRoot<'_>> {
        self.covered.iter().filter_map(PublishedRoot::own_object)
    }

    pub fn root_published(&self) -> impl Iterator<Item = RegisteredRoot> + '_ {
        self.published_objects().map(PublishedRoot::root)
    }

    pub fn protected(&self) -> impl Iterator<Item = &RegisteredRoot> {
        self.covered.iter().map(|record| &record.root).chain(&self.pending)
    }

    pub fn pending(&self) -> &[RegisteredRoot] { &self.pending }

    fn validate(&self) -> Result<()> {
        if !self.valid_entries() {
            return Err(Anomaly::from_code(crate::errors::ROOT_REGISTRY, "Invalid positioned root checkpoint"));
        }
        Ok(())
    }

    fn encode(&self, write: WriteId) -> Result<Bytes> {
        self.validate()?;
        Ok(Bytes::from(self.to_bytes(write.as_uuid().as_bytes())))
    }

    /// The register and the write identity its stored bytes carry. No other bytes read as the same pair.
    fn decode(bytes: &[u8]) -> Result<(Self, WriteId)> {
        let malformed = || Anomaly::from_code(crate::errors::ROOT_REGISTRY, "A root register is malformed");
        let format = *bytes.first().ok_or_else(malformed)?;
        if !key_step::format_matches(format, codec::FORMAT) {
            return Err(Anomaly::from_code(
                crate::errors::ROOT_REGISTRY_FORMAT,
                format!("Root register format {format} is not known to this node"),
            ));
        }
        let (register, write) = Self::stored(bytes).ok_or_else(malformed)?;
        let write = WriteId::from_uuid(Uuid::from_bytes(write)).ok_or_else(malformed)?;
        Ok((register, write))
    }
}

/// What a refused register edit, or the park that asked before one, answers.
fn refused_edit(database: Uuid, epoch: u64, current: &RootRegister, refused: Refused) -> Anomaly {
    match refused {
        Refused::Fenced => Anomaly::from_code(
            crate::errors::WRITER_FENCED,
            format!("Root register for {database} is at writer epoch {}, refusing stale epoch {epoch}", current.epoch),
        ),
        Refused::Regressed => Anomaly::from_code(
            crate::errors::ROOT_REGRESSED,
            format!("Epoch {epoch} would leave {database} no covered root at or past {:?}", current.newest_cut()),
        ),
        Refused::Released => Anomaly::from_code(
            crate::errors::ROOT_RELEASED,
            format!("The register of {database} released the root its writer opened from"),
        ),
    }
}

#[cfg(any(test, feature = "test-support"))]
fn test_seal(root: RegisteredRoot) -> CoveredRoot {
    CoveredRoot { root, evidence: Coverage::Seal { object: root.1 } }
}

/// Reads the root register once, decoding the value and its write identity from the same bytes the tag names.
async fn observe_root(store: &UnitStore, key: &ObjectKey) -> Result<Option<ObservedRoot>> {
    let Some((bytes, tag)) = store.get_tagged(key).await? else { return Ok(None) };
    let (register, write) = RootRegister::decode(&bytes)?;
    Ok(Some(ObservedRoot { bytes, register, tag, write }))
}

/// A pass can acknowledge only the exact retirement revision whose seals it settled.
pub struct RetirementSettlement<'a> {
    store: &'a UnitStore,
    at: u64,
    key: ObjectKey,
    tag: Tag,
    seals: Vec<(ObjectKey, UnitSeal)>,
}

fn require_unit_objects(objects: &[ObjectKey]) -> Result<()> {
    for object in objects {
        // Checkpoint objects have a separate, positioned retirement authority.
        if !rtdb_unit_contract::unit_name::is_unit(object) { return Err(malformed_retirement()); }
    }
    Ok(())
}

impl RetirementSettlement<'_> {
    pub fn at(&self) -> u64 { self.at }

    /// Bind the record revision for every decided candidate in one CAS so large retirement records
    /// do not rewrite the full record once per object. A retry inherits the reservation, including
    /// after an ambiguous erase or a lost admission-close CAS.
    pub async fn reserve_objects(&mut self, objects: &[ObjectKey]) -> Result<bool> {
        if objects.is_empty() { return Ok(true); }
        require_unit_objects(objects)?;
        let observed = self.store.get_tagged(&self.key).await?.map(|row| (row.1 == self.tag, row));
        let Some((bytes, tag)) = drop_step::reservation_revision_step(observed) else { return Ok(false) };
        let mut record = Retirement::decode(&bytes)?;
        let added: BTreeSet<&ObjectKey> = record.added.iter().map(RetiredObject::key).collect();
        let may_go: BTreeSet<&ObjectKey> =
            record.retired.iter().map(RetiredObject::key).chain(record.seals.iter().map(|(key, _)| key)).collect();
        let objects: Vec<&ObjectKey> = objects.iter().collect();
        let changed = object_names::reserve(&objects, &may_go, &added, &mut record.reserved);
        let (record, tag) = match drop_step::reservation_write_step(changed, record, tag) {
            ReservationWrite::Complete(accepted) => return Ok(accepted),
            ReservationWrite::Replace(record, tag) => (record, tag),
        };
        self.replace_reservation(record, tag).await
    }

    async fn replace_reservation(&mut self, record: Retirement, tag: Tag) -> Result<bool> {
        match self.store.replace(&self.key, &tag, record.encode()?).await? {
            ReplaceOutcome::Replaced(next) => self.tag = next,
            ReplaceOutcome::Conflict => return Ok(false),
        }
        Ok(true)
    }

    pub fn seals(&self) -> &[(ObjectKey, UnitSeal)] { &self.seals }

    pub async fn finish(self) -> Result<bool> {
        Ok(matches!(self.store.delete_tagged(&self.key, &self.tag).await?, rtdb_blob::DeleteOutcome::Deleted))
    }
}

/// Candidate retirement record written by a writer before `RootPublish`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Retirement {
    format: u8,
    pub at: u64,
    pub root: [u8; 32],
    pub retired: BTreeSet<RetiredObject>,
    pub added: BTreeSet<RetiredObject>,
    /// The seals of retired files as the superseded catalog records them, and seals captured before deletion. Retained across
    /// concurrent extensions and retries.
    seals: BTreeSet<(ObjectKey, UnitSeal)>,
    /// Exact ordinary candidates and sealed successors already committed to erase.
    reserved: BTreeSet<ObjectKey>,
}

/// Every name that one record holds, as [`object_names`] reads it.
struct Names<'a> {
    retired: Vec<&'a RetiredObject>,
    added: Vec<&'a RetiredObject>,
    reserved: Vec<&'a ObjectKey>,
    seals: Vec<&'a (ObjectKey, UnitSeal)>,
}

impl<'a> Names<'a> {
    fn of(record: &'a Retirement) -> Self {
        Self {
            retired: record.retired.iter().collect(),
            added: record.added.iter().collect(),
            reserved: record.reserved.iter().collect(),
            seals: record.seals.iter().collect(),
        }
    }

    fn side(&self) -> object_names::Side<'_, &'a RetiredObject, &'a ObjectKey, &'a (ObjectKey, UnitSeal)> {
        object_names::Side { retired: &self.retired, added: &self.added, reserved: &self.reserved, seals: &self.seals }
    }
}

/// A validated, encoded retirement ready for the writer's monotone register write.
/// A publication owns its record across tasks.
/// An immediate write borrows the caller's record.
pub struct RetirementWrite<R = Retirement> {
    key: ObjectKey,
    retirement: R,
    bytes: Bytes,
}

impl RetirementWrite {
    pub fn identity(&self) -> RegisteredRoot { self.retirement.identity() }

    /// A concurrent collector may have completed and removed the entire old
    /// register before this write. A fresh register cannot resurrect erased
    /// objects. Check after the join so a still-pending reservation also wins.
    pub async fn record_for_publication(self, store: &UnitStore) -> Result<bool> {
        let retires = self.record(store).await?;
        for object in &self.retirement.added {
            store.head_fresh(object.key()).await?;
            store.admit_object(object.key()).await?;
        }
        Ok(retires)
    }
}

impl<R: std::borrow::Borrow<Retirement>> RetirementWrite<R> {
    fn unless_empty(database: Uuid, retirement: R) -> Result<Option<Self>> {
        let record = retirement.borrow();
        if record.is_empty() { return Ok(None); }
        let key = record.record_key(database)?;
        let bytes = record.encode()?;
        Ok(Some(Self { key, retirement, bytes }))
    }

    async fn merge_existing_retirement(&self, store: &UnitStore) -> Result<RecordAttempt> {
        let Some((bytes, tag)) = store.get_tagged(&self.key).await? else { return Ok(RecordAttempt::Vanished) };
        let existing = Retirement::decode(&bytes)?;
        let Some(merged) = existing.join(self.retirement.borrow()) else { return Ok(RecordAttempt::Incompatible) };
        if merged == existing { return Ok(RecordAttempt::Unchanged(merged.retired.len())); }
        Ok(match store.replace(&self.key, &tag, merged.encode()?).await? {
            ReplaceOutcome::Replaced(_) => RecordAttempt::Replaced(merged.retired.len()),
            ReplaceOutcome::Conflict => RecordAttempt::LostRace,
        })
    }

    async fn record_once(&self, store: &UnitStore) -> Result<Option<bool>> {
        let attempt = match store.create(&self.key, self.bytes.clone()).await? {
            CreateOutcome::Created(_) => RecordAttempt::Created(self.retirement.borrow().retired.len()),
            CreateOutcome::Occupied => self.merge_existing_retirement(store).await?,
        };
        drop_step::retirement_cas_step(attempt)
            .map_err(|drop_step::RecordConflict| StorageError::ConflictingObject(self.key.to_string()).into())
    }

    /// Records this retirement under `collection/retired/<db>/<at>-<root>`.
    ///
    /// A root `(at, root)` can be republished before collection removes its prior retirement
    /// record (for example, replacing a withheld pending root or re-cutting an idle parked head).
    /// When the key is already occupied by the exact same `(at, root)`, merge `(retired, added)`
    /// monotonically under K11 (`added` excluded from `retired`) instead of failing with an
    /// immutable-object conflict; fail closed if the 32-byte digest disagrees.
    async fn record(&self, store: &UnitStore) -> Result<bool> {
        let mut backoff = store.cas_backoff();
        loop {
            backoff.wait().await;
            if let Some(done) = self.record_once(store).await? { return Ok(done); }
        }
    }
}

impl Retirement {
    pub fn prepare(self, database: Uuid) -> Result<Option<RetirementWrite>> {
        RetirementWrite::unless_empty(database, self)
    }

    fn identity(&self) -> RegisteredRoot { (self.at, self.root) }

    fn record_key(&self, database: Uuid) -> Result<ObjectKey> {
        CollectionKey::Retirement { database, identity: self.identity() }.encode()
    }

    pub fn new(at: u64, root: [u8; 32], retired: BTreeSet<RetiredObject>, added: BTreeSet<RetiredObject>) -> Self {
        let mut kept = BTreeSet::new();
        object_names::take_unadded(&mut kept, &retired.iter().collect::<Vec<_>>(), &added);
        Self { format: COLLECTION_FORMAT, at, root, retired: kept, added, seals: BTreeSet::new(), reserved: BTreeSet::new() }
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
        let retired = retired.into_iter().map(RetiredObject::from_key).collect::<Result<BTreeSet<_>>>()?;
        Ok(Self::new(at, root, retired, added))
    }

    /// Records what the retired ones of `seals` are sealed under. A stored object says so itself, but the store can lose it,
    /// and its key has to go all the same.
    pub fn sealed_by(mut self, seals: impl IntoIterator<Item = (ObjectKey, UnitSeal)>) -> Self {
        self.seals.extend(seals.into_iter().filter_map(|(key, seal)| {
            let (family, make) = RetiredObject::retirable_family(&key).ok()?;
            let object = make(key);
            key_step::keep_recorded_seal(self.retired.contains(&object), family.sealed()).then(|| (object.into_key(), seal))
        }));
        self
    }

    /// Index the seals of borrowed records only when a missing header needs one.
    /// The last entry in ledger order answers the walk.
    /// Settlement still checks that each name has exactly one seal before any deletion.
    pub fn seal_lookup<'a>(
        records: impl IntoIterator<Item = &'a Self> + Send + 'a,
    ) -> impl Fn(&ObjectKey) -> Option<UnitSeal> + Send + Sync + 'a {
        let index = std::sync::LazyLock::new(move || {
            let mut seals: BTreeMap<&ObjectKey, &UnitSeal> = BTreeMap::new();
            for record in records {
                for (key, seal) in &record.seals { seal_index::record_seal(&mut seals, key, seal); }
            }
            seals
        });
        move |key: &ObjectKey| index.get(key).map(|seal| **seal)
    }

    /// Transfer the recorded names and every captured seal in ledger order, including seals of successors.
    pub fn into_retired_parts(self) -> (
        impl ExactSizeIterator<Item = ObjectKey>, impl ExactSizeIterator<Item = (ObjectKey, UnitSeal)>,
    ) {
        (self.retired.into_iter().map(RetiredObject::into_key), self.seals.into_iter())
    }

    pub fn is_empty(&self) -> bool {
        key_step::is_record_empty(self.retired.is_empty(), self.added.is_empty())
    }

    /// The one merge of two records of one root identity `(at, root)`, or `None` for different roots or a reserved addition. A compatible record
    /// written again (a republished root, a retried write after a crash) is absorbed, and the order of writes does not
    /// matter: the join is idempotent, commutative and associative, with an added object never retired (K11). These are
    /// `Logkeeper.Settlement.Verdict.join_{idem,comm,assoc}` and `Writer.step_absorbed` as the root record
    /// (`RTDB.Writer.RootLife`) reads them; a root's retirement itself is the CutView floor passing it (`RootLife.retired`).
    pub fn join(&self, other: &Retirement) -> Option<Retirement> {
        if !register::same_root(self.identity(), other.identity()) { return None; }
        let (one, more) = (Names::of(self), Names::of(other));
        let Joined { retired, added, reserved, seals } = object_names::join(one.side(), more.side(), RetiredObject::key)?;
        Some(Self { format: COLLECTION_FORMAT, at: self.at, root: self.root, retired, added, seals, reserved })
    }

    /// Whether the record adds nothing that is reserved for its erase.
    fn adds_nothing_reserved(&self) -> bool {
        self.reserved.is_empty() || self.added.iter().all(|object| {
            object_names::none_reserved(&[object], &self.reserved, RetiredObject::key)
        })
    }

    /// Whether every sealed name has one seal.
    fn seals_each_name_once(&self) -> bool {
        object_names::once_each::<_, BTreeSet<&ObjectKey>>(&self.seals.iter().map(|(key, _)| key).collect::<Vec<_>>())
    }

    pub fn retired_keys(&self) -> Vec<ObjectKey> {
        self.retired.iter().map(|object| object.key().clone()).collect()
    }

    pub fn added_keys(&self) -> Vec<ObjectKey> {
        self.added.iter().map(|object| object.key().clone()).collect()
    }

    fn validate_objects(&self) -> Result<()> {
        self.retired.iter().chain(self.added.iter()).try_for_each(RetiredObject::validate)
    }

    fn encode(&self) -> Result<Bytes> {
        self.validate_objects()?;
        serde_json::to_vec(self).map(Bytes::from).map_err(|_| malformed_retirement())
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        #[derive(Deserialize)]
        struct Header {
            format: u8,
        }
        let header: Header = serde_json::from_slice(bytes).map_err(|_| malformed_retirement())?;
        if !key_step::format_matches(header.format, COLLECTION_FORMAT) {
            return Err(Anomaly::from_code(
                crate::errors::RETIREMENT_FORMAT,
                format!("Retirement record format {} is not known to this node", header.format),
            ));
        }
        let retirement: Self = serde_json::from_slice(bytes).map_err(|_| malformed_retirement())?;
        let retirement = drop_step::admit_retirement_step(
            retirement.adds_nothing_reserved(),
            retirement.seals.iter().all(|(key, _)| rtdb_unit_contract::unit_name::is_unit(key)),
            retirement,
        ).ok_or_else(malformed_retirement)?;
        retirement.validate_objects()?;
        Ok(retirement)
    }
}

/// Create-only final retirement record, one per database, written only by the disposer's `Retire` arm.
/// Disposal reads it; root ranking does not, so own roots are released only through disposal.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FinalRetirement {
    format: u8,
    pub database: Uuid,
    pub ending: DisposalEnd,
    /// Every lease that the database's fenced writer held ends by then. It was taken after the log had ended.
    pub lease_deadline: crate::deadline::Deadline,
    pub retired: BTreeSet<RetiredObject>,
}

impl FinalRetirement {
    pub fn new(
        database: Uuid, ending: DisposalEnd, lease_deadline: crate::deadline::Deadline, retired: BTreeSet<RetiredObject>,
    ) -> Self {
        Self { format: COLLECTION_FORMAT, database, ending, lease_deadline, retired }
    }

    pub fn from_keys(
        database: Uuid, ending: DisposalEnd, lease_deadline: crate::deadline::Deadline,
        retired: impl IntoIterator<Item = ObjectKey>,
    ) -> Result<Self> {
        let retired = retired.into_iter().map(RetiredObject::from_key).collect::<Result<BTreeSet<_>>>()?;
        Ok(Self::new(database, ending, lease_deadline, retired))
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
        if !key_step::format_matches(header.format, COLLECTION_FORMAT) {
            return Err(Anomaly::from_code(
                crate::errors::RETIREMENT_FORMAT,
                format!("Final retirement record format {} is not known to this node", header.format),
            ));
        }
        let record: Self = serde_json::from_slice(bytes).map_err(|_| malformed_retirement())?;
        if !key_step::belongs_to_database(record.database.as_u128(), expected_database.as_u128()) {
            return Err(malformed_retirement());
        }
        for object in &record.retired {
            object.validate()?;
        }
        Ok(record)
    }
}

/// One create-only upload claim protecting `object` under `claimant`. Only a listing of the claims of `db` makes one, so
/// its key is the name that states the other fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Claim {
    pub db: Uuid,
    pub claimant: Claimant,
    pub object: ObjectKey,
    pub ring: Option<KeyringId>,
    key: ObjectKey,
}

impl Claim {
    pub fn key(&self) -> &ObjectKey { &self.key }

    fn listed(database: Uuid, key: ObjectKey) -> Result<Self> {
        let CollectionKey::Claim { database: db, claimant, ring, object } = CollectionKey::parse(&key, database)? else {
            return Err(bad_key(&key, "unexpected key under claims prefix"));
        };
        Ok(Self { db, claimant, object, ring, key })
    }

    /// A claim that no listing read, for a test.
    #[cfg(any(test, feature = "test-support"))]
    pub fn assumed(db: Uuid, claimant: Claimant, ring: Option<KeyringId>, object: ObjectKey) -> Result<Self> {
        let key = CollectionKey::Claim { database: db, claimant, ring, object: object.clone() }.encode()?;
        Ok(Self { db, claimant, object, ring, key })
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
#[serde(deny_unknown_fields)]
struct DisposalAdmission {
    parent: Option<Uuid>,
    ending: DisposalEnd,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DisposalSettled {
    pub end: u64,
    pub lease_deadline: crate::deadline::Deadline,
}

impl From<Completion> for DisposalSettled {
    fn from(made: Completion) -> Self {
        Self { end: made.end, lease_deadline: crate::deadline::Deadline::from_micros(made.until) }
    }
}

impl From<DisposalSettled> for Completion {
    fn from(record: DisposalSettled) -> Self { Self { end: record.end, until: record.lease_deadline.as_micros() } }
}

impl DisposalSettled {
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

/// Project the names in one provider space in listing order, discarding the metadata of each page.
/// A failed listing takes precedence over a malformed name, even on a later page.
/// Only the completed value is evidence. A projection must keep its work in the accumulator until then.
pub async fn fold_inventory_names<T>(
    store: &UnitStore, prefix: &ObjectKey, initial: T, mut take: impl FnMut(&mut T, ObjectKey) -> Result<()>,
) -> Result<rtdb_blob::Listing<T>> {
    let archive = KeyFamily::archive_manifest_in(prefix)?.is_some();
    if !key_step::walks_whole_directory(KeyFamily::directory_space(prefix).is_some(), archive) {
        return Err(StorageError::InvalidInventory { key: prefix.to_string() }.into());
    }
    let mut pages = rtdb_blob::Gathering::begin(initial);
    let mut parsed = Ok(());
    while let Some(after) = pages.asks() {
        let answer = store.list_page(prefix, after, rtdb_blob::DEFAULT_LIST_PAGE_LIMIT).await;
        let page = pages.take(answer, Some(prefix))?;
        parsed = parsed.and_then(|()| page.entries.into_iter().try_for_each(|listed| take(pages.held(), listed.key)));
    }
    key_step::whole_walk_step(pages.finish(Some(prefix)).map_err(Anomaly::from), parsed)
}

/// All names in provider order, including repeated entries, for passes that must finish listing before reading bodies.
pub async fn inventory_names(store: &UnitStore, prefix: &ObjectKey) -> Result<Vec<ObjectKey>> {
    Ok(fold_inventory_names(store, prefix, Vec::new(), |names, key| {
        names.push(key);
        Ok(())
    }).await?.into_value())
}

/// Passive IO owner of the unified plaintext `collection/` family.
pub struct CollectionRecords<'a> {
    store: &'a UnitStore,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod create_doubt;
use create_doubt::{CREATES, CreateDoubt};
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod disposal_step;
pub use disposal_step::DisposalEnd;
use disposal_step::{Completion, LateRoot, Receipt};
use object_names::Joined;
mod ending;
pub use ending::{HistoryRelease, StoredEnding};
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_leases;
pub use key_leases::LeaseScope;
#[cfg(test)]
use key_leases::MAX_RETIRED_KEY_LEASES;
#[cfg(feature = "key-home")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod late_claim;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod late_key;
#[cfg(feature = "key-home")]
mod late_writes;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lease_edit_run;
#[cfg(feature = "key-home")]
pub use late_writes::LateWrites;
mod log_retirement;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod log_retirement_step;
pub use log_retirement::{Held, LogRetirement, RetainedFrame};
mod lost_cut;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lost_cut_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod object_names;
mod staged_payload;
pub use lost_cut::{ContinuedLoss, LostCut, MAX_LOST_PINS, PinsLost};
pub use staged_payload::StagedPayloadKey;

use rtdb_unit_store::ephemeral::WitnessChange;

impl<'a> CollectionRecords<'a> {
    pub fn new(store: &'a UnitStore) -> Self {
        Self { store }
    }

    pub async fn raise_held_answer_floor(&self, database: Uuid, floor: u64) -> Result<()> {
        Ok(self.store.change_witness_fence(database, WitnessChange::Raise(floor)).await?)
    }

    pub(crate) async fn fence_purge(&self, database: Uuid) -> Result<()> {
        Ok(self.store.change_witness_fence(database, WitnessChange::Purge).await?)
    }

    // --- RootRegister (writer-epoch fenced) ---

    /// `None` once a later cut is covered.
    pub async fn stage_boundary(
        &self, database: Uuid, writer: WriterEpoch, root: RegisteredRoot,
    ) -> Result<Option<StagedRoot>> {
        let epoch = writer.0;
        let (winner, staged) = self.edit_roots(database, epoch, RootEdit::Stage(root)).await?;
        Ok(winner.and(staged))
    }

    /// The predecessor's certified complete object binds this observation to a cut.
    pub async fn cover_boundary(
        &self, database: Uuid, writer: WriterEpoch, root: RegisteredRoot, installed: &rtdb_log::DurableRoot,
    ) -> Result<Option<RegisteredRoot>> {
        let record = sealed_root(database, root, installed)?;
        self.observe_boundary(database, writer, record, true).await
    }

    pub async fn wake_checkpoint(
        &self, database: Uuid, writer: WriterEpoch, root: RegisteredRoot, installed: &rtdb_log::DurableRoot,
    ) -> Result<Option<RegisteredRoot>> {
        self.observe_boundary(database, writer, sealed_root(database, root, installed)?, false).await
    }

    async fn observe_boundary(
        &self, database: Uuid, writer: WriterEpoch, record: CoveredRoot, requires_stage: bool,
    ) -> Result<Option<RegisteredRoot>> {
        self.edit_roots(database, writer.0, RootEdit::Boundary { record, requires_stage }).await.map(|(winner, _)| winner)
    }

    /// The one durable root-register command. Each pass reads the register once, decides the edit on that
    /// observation ([`RootRegister::edited`]) and, when it changes the register, schedules fresh bytes under the observed `(tag, write)`.
    ///
    /// - A crash or cancellation before the send leaves the observed bytes persisted.
    /// - A refused send persisted nothing and is retried from a fresh read.
    /// - A send with a lost reply is settled by one read-back of the same key: its own bytes prove the scheduled
    ///   write persisted and return its answer. Another write or absence after a replace proves its
    ///   predecessor gone for good, since no stored bytes recur, so the send is dead and the edit is recomputed.
    ///   Absence after a create leaves that create live, but the recomputed send is again a create, so at most one
    ///   of them lands and the loser's next pass observes the winner. After [`CREATES`] of them without an answer the
    ///   edit ends with `OUTCOME_UNKNOWN`, and so does any failure while one can still land. It leaves nothing behind
    ///   that stops the next caller, who reads the register again: absent, or as one of these creates left it. The exact predecessor still standing leaves
    ///   the send in flight and surfaces `OUTCOME_UNKNOWN` to the caller, whose retry schedules another identity
    ///   under the same predecessor, of which at most one lands.
    ///
    /// An edit that would lower the newest covered cut is refused as `ROOT_REGRESSED` before any send, and the stored
    /// register stands. A log prefix may already have gone on that cut. The refusal does not depend on timing, so this
    /// command never retries it. Two edits can meet it. A takeover whose replay lacks the newest covered root fails its
    /// open or restore, which withdraws the writer. A park or a restore sealed below that root would fail with the head
    /// already Cold, so each asks [`Self::admit_park`] before the step it cannot take back.
    async fn edit_roots(
        &self, database: Uuid, epoch: u64, edit: RootEdit<'_>,
    ) -> Result<RootAnswer> {
        let key = CollectionKey::RootRegister { database }.encode()?;
        self.retry_edits((CreateDoubt::none(), None), |state| self.root_attempt(database, &key, epoch, edit, state)).await
    }

    async fn retry_edits<S, T, F: std::future::Future<Output = Result<ControlFlow<T, S>>>>(
        &self, mut state: S, mut attempt: impl FnMut(S) -> F,
    ) -> Result<T> {
        let mut backoff = self.store.cas_backoff();
        loop {
            backoff.wait().await;
            match attempt(state).await? {
                ControlFlow::Break(answer) => return Ok(answer),
                ControlFlow::Continue(next) => state = next,
            }
        }
    }

    async fn root_attempt(
        &self, database: Uuid, key: &ObjectKey, epoch: u64, edit: RootEdit<'_>, (mut creates, pending): (CreateDoubt, PendingRoot),
    ) -> Result<ControlFlow<RootAnswer, (CreateDoubt, PendingRoot)>> {
        if rtdb_buggify::buggify!("reclaim_ledger::delay_root_edit") {
            rtdb_effects::yield_now().await;
        }
        let observed = match self.read_root_edit(database, key, &mut creates, pending).await? {
            ControlFlow::Break(answer) => return Ok(ControlFlow::Break(answer)),
            ControlFlow::Continue(observed) => observed,
        };
        let turn = self.send_root_edit(database, key, epoch, edit, observed, creates.is_open()).await?;
        Ok(turn.map_continue(|pending| (creates, pending)))
    }

    async fn read_root_edit(
        &self, database: Uuid, key: &ObjectKey, creates: &mut CreateDoubt, in_doubt: Option<(RootWrite, RootAnswer)>,
    ) -> Result<ControlFlow<RootAnswer, Option<ObservedRoot>>> {
        let observed = observe_root(self.store, key).await.map_err(|error|
            root_read_error(database, error, creates.unknown_on_read_error(in_doubt.is_some()))
        )?;
        let unanswered = readback::unanswered_create_step(in_doubt.as_ref().map(|(write, _)| write.predecessor.as_ref()));
        let next = creates.read(observed.is_some(), unanswered);
        let prior = in_doubt.map(|(write, answer)| (write.settle(observed.as_ref()), answer));
        match readback::resume(prior, next) {
            readback::Resume::Landed(answer) => Ok(ControlFlow::Break(answer)),
            readback::Resume::InFlight => Err(rtdb_store::register::outcome_unknown(
                format!("A root register write for {database} is still in flight over its predecessor"),
            )),
            readback::Resume::Exhausted => Err(rtdb_store::register::outcome_unknown(
                format!("{CREATES} creates of the root register of {database} went unanswered, and it is still absent"),
            )),
            readback::Resume::Decide => Ok(ControlFlow::Continue(observed)),
        }
    }

    async fn send_root_edit(
        &self, database: Uuid, key: &ObjectKey, epoch: u64, edit: RootEdit<'_>, observed: Option<ObservedRoot>, open: bool,
    ) -> Result<ControlFlow<RootAnswer, Option<(RootWrite, RootAnswer)>>> {
        let empty = RootRegister::default();
        let current = observed.as_ref().map_or(&empty, |held| &held.register);
        let edited = current.clone().edited(epoch, edit).map_err(|refused| refused_edit(database, epoch, current, refused))?;
        let staged = edit.staging().and_then(|root| edited.staged(database.as_u128(), epoch, root));
        let answer = (edited.answer(), staged);
        let Some(edited) = key_step::changed_row(edited.register() == current, edited) else {
            return Ok(ControlFlow::Break(answer));
        };
        let write = RootWrite::schedule(self.store.keys().entropy().as_ref(), &edited, observed.as_ref())?;
        let reply = write.send(self.store, key).await;
        root_outcome(database, key_step::root_reply_step(reply, write, answer, open))
    }

    /// Projects one opened writer's roots. A withheld root the register no longer holds is refused `ROOT_RELEASED` and
    /// the register stands: a delayed edit of the previous writer can release it after recovery chose it, and holding it
    /// again would not bring back a file collection deleted in between. The second answer is there where the register now
    /// holds the root this writer stages.
    pub async fn register_writer_roots(
        &self, database: Uuid, writer: WriterEpoch, roots: &WriterRoots<'_>,
    ) -> Result<(Option<RegisteredRoot>, Option<StagedRoot>)> {
        self.edit_roots(database, writer.0, RootEdit::Writer {
            history: roots.history, newest: roots.newest, staging: roots.staging, required: &roots.required,
            withheld: roots.withheld(),
        }).await
    }

    /// Refuses with `ROOT_REGRESSED` a head that `writer` parks at `through` and whose [`Self::park_checkpoint`] would
    /// lower the newest covered cut, and with `WRITER_FENCED` a writer that a later one has replaced in the register. A
    /// park asks before its fence, so the refusal leaves a Hot head, its log and its writer. A restore asks before its
    /// claim and before its record, so the refusal leaves the parked head. The answer is one read of the register:
    /// [`ParkAdmission`] says until when it holds, for whom, and what checks it again.
    pub async fn admit_park(&self, database: Uuid, writer: WriterEpoch, through: u64) -> Result<ParkAdmission> {
        let (register, epoch) = (self.read_root_register(database).await?.unwrap_or_default(), writer.0);
        register.admit_park(database.as_u128(), epoch, through)
            .map_err(|refused| refused_edit(database, epoch, &register, refused))
    }

    /// Registers a sealed head as the one covered root. `stored` exists only once the checkpoint's object is written under
    /// this epoch's claim, so the register never names an object that a recovery cannot open. `admission` says that
    /// the caller asked before its seal, and the edit decides again on the register it reads.
    pub async fn park_checkpoint(
        &self, database: Uuid, writer: WriterEpoch, root: RegisteredRoot, installed: &rtdb_log::DurableRoot,
        admission: ParkAdmission, stored: ParkedObject,
    ) -> Result<()> {
        let record = stored.registration(database.as_u128(), writer.0, root, installed, admission)
            .map_err(|refusal| Anomaly::from_code(crate::errors::ROOT_REGISTRY, match refusal {
                parked::ParkRefusal::Checkpoint => "The checkpoint must name a root at this database and physical cut",
                parked::ParkRefusal::Admission => "The sealed head was admitted for another writer or cut",
                parked::ParkRefusal::Storage => "The stored root object belongs to another sealed head",
            }))?;
        self.edit_roots(database, writer.0, RootEdit::Park(record)).await.map(drop)
    }

    /// Takes a live database's register away, as a test's stand-in for losing it. Production has no such call.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn withdraw_root_register(&self, database: Uuid) -> Result<()> {
        delete_missing_ok(self.store, &CollectionKey::RootRegister { database }.encode()?).await
    }

    /// Installs a register outright. One that ends below the stored register replaces it through a deletion, since no
    /// edit may lower the newest covered cut.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn write_root_register(
        &self, database: Uuid, epoch: u64, live: impl IntoIterator<Item = RegisteredRoot>,
        pending: impl IntoIterator<Item = RegisteredRoot>,
    ) -> Result<()> {
        let mut covered: Vec<_> = live.into_iter().map(|root| test_seal(root).recorded()).collect();
        let mut pending: Vec<_> = pending.into_iter().filter(|root| !covered.iter().any(|entry| entry.root == *root)).collect();
        covered.sort_by_key(|entry| entry.root);
        pending.sort();
        let next = RootRegister { epoch, covered, pending };
        if self.read_root_register(database).await?.is_some_and(|held| key_step::should_delete_before_install(held.permits(epoch), next.keeps_newest(held.newest_cut()))) {
            delete_missing_ok(self.store, &CollectionKey::RootRegister { database }.encode()?).await?;
        }
        self.edit_roots(database, epoch, RootEdit::Install(&next)).await.map(drop)
    }

    /// The register as one fresh tagged read of the key every root write targets.
    pub async fn read_root_register(&self, database: Uuid) -> Result<Option<RootRegister>> {
        let key = CollectionKey::RootRegister { database }.encode()?;
        Ok(observe_root(self.store, &key).await?.map(|held| held.register))
    }

    pub async fn registered_epoch(&self, database: Uuid) -> Result<u64> {
        Ok(self.read_root_register(database).await?.map_or(0, |register| register.epoch))
    }

    pub async fn registered_root(&self, database: Uuid, through: u64, digest: [u8; 32]) -> Result<bool> {
        Ok(self.read_root_register(database).await?.is_some_and(|register| register.holds((through, digest))))
    }

    pub async fn has_published_root(&self, database: Uuid) -> Result<bool> {
        Ok(self.read_root_register(database).await?.is_some_and(|register| register.root_published().next().is_some()))
    }

    pub async fn has_registered_root(&self, database: Uuid) -> Result<bool> {
        Ok(self.read_root_register(database).await?.is_some_and(|register| register.protected().next().is_some()))
    }

    /// Removes the root register of a database whose ending is stored.
    /// A disposal tombstone authorizes puncture of the former writer's staged payloads before its birth record goes. Those of
    /// a declared loss wait until its cut is recorded, and a later call retires them.
    pub async fn delete_root_register(&self, ended: &StoredEnding, time: &dyn crate::deadline::RetirementClock) -> Result<()> {
        let database = ended.database();
        let disposed = self.is_disposed(database).await?;
        if disposed && key_step::should_retire_disposed_payloads(disposed, self.awaits_lost_cut(ended).await?) {
            self.retire_disposed_payloads(database, time).await?;
        }
        let key = CollectionKey::RootRegister { database }.encode()?;
        delete_missing_ok(self.store, &key).await
    }

    async fn retire_disposed_payloads(&self, database: Uuid, time: &dyn crate::deadline::RetirementClock) -> Result<()> {
        let mut walk = rtdb_blob::ListingWalk::begin();
        let mut lineage = None;
        while let Some(page) = self.staged_payload_page(database, &mut walk).await? {
            for payload in page {
                let founder = match lineage {
                    Some(founder) => founder,
                    None => {
                        let founder = birth_records::lineage_of(self.store, database).await?;
                        lineage = Some(founder);
                        founder
                    }
                };
                let payload = key_step::staged_payload_step(payload.seal.lineage.0, founder.into_bytes(), payload)
                    .ok_or_else(|| Anomaly::from_code(crate::errors::COLLECTION_KEY, "The disposed database holds staged custody of a foreign lineage"))?;
                self.retire_staged_payload(database, payload, time).await?;
            }
        }
        Ok(())
    }

    // --- Retirement (monotone, unfenced) ---

    /// Joins `retirement` under `collection/retired/<db>/<at>-<root>`.
    pub async fn write_retirement(&self, database: Uuid, retirement: &Retirement) -> Result<()> {
        if let Some(write) = RetirementWrite::unless_empty(database, retirement)? {
            write.record(self.store).await?;
        }
        Ok(())
    }

    /// Lists and decodes `database`'s pending retirements, oldest root first. Refuses any unknown or malformed key.
    pub async fn retirements(&self, database: Uuid) -> Result<Vec<(ObjectKey, Retirement)>> {
        futures::TryStreamExt::try_collect(self.retirement_records(database).await?).await
    }

    /// Reads one pending retirement record at a time in root order.
    pub async fn retirement_records(&self, database: Uuid) -> Result<impl futures::Stream<Item = Result<(ObjectKey, Retirement)>> + Send + '_> {
        let prefix = CollectionKind::Retirement.of(database)?.into_key();
        let mut keys = inventory_names(self.store, &prefix).await?;
        keys.sort_unstable();
        let store = self.store;
        Ok(futures::stream::try_unfold(keys.into_iter(), move |mut keys| async move {
            for key in keys.by_ref() {
                let Some(record) = Self::listed_retirement(store, database, &key).await? else { continue };
                return Ok(Some(((key, record), keys)));
            }
            Ok(None)
        }))
    }

    async fn listed_retirement(store: &UnitStore, database: Uuid, key: &ObjectKey) -> Result<Option<Retirement>> {
        let CollectionKey::Retirement { identity, .. } = CollectionKey::parse(key, database)? else {
            return Err(bad_key(key, "unexpected key under retired prefix"));
        };
        let Some(bytes) = found(store.read_object(key, ObjectRead::Fresh).await)? else { return Ok(None) };
        let record = Retirement::decode(&bytes)?;
        if !register::same_root(record.identity(), identity) {
            return Err(bad_key(key, "retirement identity disagrees with its key"));
        }
        Ok(Some(record))
    }

    /// Capture puncture evidence with the candidate set in one register revision.
    /// A concurrent collector or publisher won the race on None. Re-list before deciding.
    pub async fn prepare_settlement(
        &self, key: &ObjectKey, observed: &Retirement, seals: Vec<(ObjectKey, UnitSeal)>,
    ) -> Result<Option<RetirementSettlement<'a>>> {
        let read = self.store.get_tagged(key).await?.map(|(bytes, tag)| {
            Retirement::decode(&bytes).map(|row| (&row == observed, (row, tag)))
        }).transpose()?;
        let Some((mut current, tag)) = drop_step::reservation_revision_step(read) else { return Ok(None) };
        current.seals.extend(seals);
        let replace = drop_step::seal_write_step(current.seals_each_name_once(), current.seals == observed.seals)
            .map_err(|drop_step::RecordConflict| malformed_retirement())?;
        let tag = if replace {
            match self.store.replace(key, &tag, current.encode()?).await? {
                ReplaceOutcome::Replaced(tag) => tag,
                ReplaceOutcome::Conflict => return Ok(None),
            }
        } else {
            tag
        };
        Ok(Some(RetirementSettlement { store: self.store, at: current.at, key: key.clone(), tag, seals: current.seals.into_iter().collect() }))
    }

    async fn require_independent_child(&self, child: Uuid) -> Result<()> {
        use lineage::settled_children::{ChildStanding, children_to_judge, judge_children};

        let shown = BTreeMap::from([(child, self.show_successor(child).await?)]);
        match judge_children(&children_to_judge([child]), &shown).as_slice() {
            [(_, ChildStanding::OwnRoot { .. } | ChildStanding::Disposed)] => Ok(()),
            _ => Err(Anomaly::from_code(rtdb_log::errors::LOG_BUSY, "The successor still depends on the lost log")),
        }
    }

    /// What the records of the successor `child` show. Its disposal takes its root register away, so the disposal is read last.
    async fn show_successor(&self, child: Uuid) -> Result<lineage::settled_children::ChildShown> {
        let own_root = self.read_root_register(child).await?.and_then(|register| register.newest_cut());
        let disposed = self.disposal_admitted(child).await? || lineage::lineage(self.store, child).await?.birth_refused();
        Ok(lineage::settled_children::ChildShown { own_root, disposed })
    }

    /// Gives up the log of a dropped database and takes it as far as it goes now ([`Self::retire_ended_log`]). An unborn one
    /// has no log, and that of a declared loss waits for its release ([`Self::released_loss`]) and its recorded cut
    /// ([`Self::record_lost_cut`]).
    pub async fn retire_dropped_log(
        &self, log: &dyn rtdb_log::RtdbLog, ending: &Tombstone,
    ) -> Result<LogRetirement> {
        match ending::given_up(ending) {
            Some(given_up) => self.retire_ended_log(log, &given_up).await,
            None => self.log_retirement(ending.database).await,
        }
    }

    // --- RetiredKeyLeases (bounded CAS-merged L_KEY deadlines for punctured upload/image/payload keyrings) ---

    pub async fn retired_key_leases(&self, database: Uuid) -> Result<RetiredKeyLeases> {
        let key = CollectionKey::RetiredKeyLeases { database }.encode()?;
        let Some(bytes) = found(self.store.read_object(&key, ObjectRead::Fresh).await)? else {
            return Ok(RetiredKeyLeases::default());
        };
        match LeaseRow::decode(&bytes)? {
            LeaseRow::Open(leases) => Ok(leases),
            LeaseRow::Sealed => {
                // Read in this order: Ready can still be lower before the seal.
                let ready = self.read_disposal_completion(CollectionKey::DisposalReady { database }).await?
                    .ok_or_else(malformed_disposal)?;
                Ok(RetiredKeyLeases {
                    entries: vec![RetiredKeyLease { scope: LeaseScope::Unbounded, lease_deadline: ready.lease_deadline }],
                })
            }
        }
    }

    /// One fresh arm per durable boundary. No projection evidence means every erase is held.
    pub async fn witness_retirement(
        &self, database: Uuid, scopes: &[LeaseScope], time: &dyn crate::deadline::RetirementClock,
    ) -> Result<()> {
        let scopes = LeaseScope::covering(scopes);
        let now = time.observe().await?;
        let lease_deadline = crate::deadline::Deadline::after_key_lease(now)?;
        let leases: Vec<_> = scopes.iter().copied().map(|scope| RetiredKeyLease { scope, lease_deadline }).collect();
        self.record_retired_key_leases(database, &leases, Some(now)).await
    }

    /// Merges keeper-witnessed `L_KEY` deadlines for newly punctured/retired upload, image, or payload keyrings
    /// before their claim or retirement record is deleted, pruning already-past entries when `now` is supplied.
    pub async fn record_retired_key_leases(
        &self,
        database: Uuid,
        leases: &[RetiredKeyLease],
        now: Option<crate::deadline::Observation>,
    ) -> Result<()> {
        if !key_step::has_retired_leases_to_write(leases.is_empty()) {
            return Ok(());
        }
        self.update_key_leases(database, |next| {
            next.merge(leases, now);
            Ok(())
        }).await
    }

    async fn tagged_lease_row(&self, key: &ObjectKey) -> Result<(LeaseRow, Option<Tag>)> {
        match self.store.get_tagged(key).await? {
            None => Ok((LeaseRow::Open(RetiredKeyLeases::default()), None)),
            Some((bytes, tag)) => Ok((LeaseRow::decode(&bytes)?, Some(tag))),
        }
    }

    async fn publish_lease_row(&self, key: &ObjectKey, tag: Option<&Tag>, row: LeaseRow) -> Result<bool> {
        let encoded = Bytes::from(encode_envelope(self.store.keys().entropy().as_ref(), LEASE_FORMAT, &row)?);
        Ok(match tag {
            None => matches!(self.store.create(key, encoded).await?, CreateOutcome::Created(_)),
            Some(tag) => matches!(self.store.replace(key, tag, encoded).await?, ReplaceOutcome::Replaced(_)),
        })
    }

    async fn write_tagged_bytes(&self, key: &ObjectKey, tag: Option<&Tag>, bytes: Bytes) -> Result<bool> {
        Ok(match tag {
            None => matches!(self.store.create(key, bytes).await?, CreateOutcome::Created(_)),
            Some(tag) => matches!(self.store.replace(key, tag, bytes).await?, ReplaceOutcome::Replaced(_)),
        })
    }

    async fn run_lease_edit_once(
        &self, key: &ObjectKey, update: &impl Fn(&mut RetiredKeyLeases) -> Result<()>,
    ) -> lease_edit_run::End<Anomaly> {
        let port = |act| async move {
            Ok::<_, Infallible>(self.lease_edit_act(key, update, act).await.unwrap_or_else(lease_edit_run::Told::Failed))
        };
        let Ok(end) = drive(lease_edit_run::begin(), port).await;
        end
    }

    fn update_key_leases<'b>(
        &'b self, database: Uuid, update: impl Fn(&mut RetiredKeyLeases) -> Result<()> + Send + Sync + 'b,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'b>> {
        Box::pin(async move {
            let key = CollectionKey::RetiredKeyLeases { database }.encode()?;
            self.lease_attempts((), |()| self.update_lease_once(&key, &update)).await
        })
    }

    async fn update_lease_once(&self, key: &ObjectKey, update: &impl Fn(&mut RetiredKeyLeases) -> Result<()>) -> Result<(bool, ())> {
        let end = self.run_lease_edit_once(key, update).await;
        let done = lease_edit_run::retry_step(end).transpose().map_err(lease_edit_error)?;
        Ok((done.is_some(), ()))
    }

    async fn lease_attempts<T, F: std::future::Future<Output = Result<(bool, T)>>>(
        &self, state: T, attempt: impl Fn(T) -> F,
    ) -> Result<T> {
        self.retry_edits((MAX_LEASE_CAS_ATTEMPTS, state), |(left, current)| {
            let pending = attempt(current);
            async move {
                let (done, next) = pending.await?;
                match disposal_step::lease_reply(left, done, next).ok_or_else(busy)? {
                    Ok(value) => Ok(ControlFlow::Break(value)),
                    Err(retry) => Ok(ControlFlow::Continue(retry)),
                }
            }
        }).await
    }

    /// Carries out one act of [`lease_edit_run`] on the row at `key`. An error says nothing of whether a write landed.
    async fn lease_edit_act(
        &self, key: &ObjectKey, update: &impl Fn(&mut RetiredKeyLeases) -> Result<()>,
        act: lease_edit_run::Act<(RetiredKeyLeases, Option<Tag>)>,
    ) -> Result<lease_edit_run::Told<(RetiredKeyLeases, Option<Tag>), Anomaly>> {
        use lease_edit_run::{Act, Told};
        Ok(match act {
            Act::Read => {
                let (row, tag) = self.tagged_lease_row(key).await?;
                let LeaseRow::Open(current) = row else { return Ok(Told::Sealed) };
                let mut next = current.clone();
                update(&mut next)?;
                lease_edit_run::edit_step(next == current, (next, tag))
            }
            Act::Store((next, tag)) => {
                let stored = self.publish_lease_row(key, tag.as_ref(), LeaseRow::Open(next)).await?;
                lease_edit_run::store_step(stored)
            }
        })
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
        found(self.store.read_object(&key, ObjectRead::Fresh).await)?
            .map(|bytes| FinalRetirement::decode(&bytes, database)).transpose()
    }

    pub async fn has_final_retirement(&self, database: Uuid) -> Result<bool> {
        Ok(self.final_retirement(database).await?.is_some())
    }

    #[cfg(test)]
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
        let claim = ClaimName { database, claimant, ring, object };
        match claim.publish(self.store).await {
            Ok(claimed) => Ok(claimed),
            Err(StorageError::InvalidKey(key)) => Err(Anomaly::from_code(crate::errors::COLLECTION_KEY, format!("Invalid claim object {key}"))),
            Err(error) => Err(error.into()),
        }
    }

    /// Lists every claim under `collection/claims/<db>/`, grouped by claimed object. Refuses any malformed key.
    pub async fn claims(&self, database: Uuid) -> Result<BTreeMap<ObjectKey, Vec<Claim>>> {
        Ok(self.claims_listing(database).await?.into_value())
    }

    /// Every claim of `database`, as a deletion takes them: an object that it does not name had no claim.
    pub async fn claims_listing(&self, database: Uuid) -> Result<rtdb_blob::Listing<BTreeMap<ObjectKey, Vec<Claim>>>> {
        self.fold_claims(database, BTreeMap::<ObjectKey, Vec<Claim>>::new(), |by_object, claim| {
            by_object.entry(claim.object.clone()).or_default().push(claim);
        }).await
    }

    /// The distinct names of a whole claim listing, for readers that need only membership and its observation.
    pub async fn claimed_objects(&self, database: Uuid) -> Result<rtdb_blob::Listing<BTreeSet<ObjectKey>>> {
        self.fold_claims(database, BTreeSet::<ObjectKey>::new(), |objects, claim| {
            object_names::record_claim(objects, claim.object);
        }).await
    }

    /// Remove every claimed name from an audit, returning no partial result if the listing fails.
    pub async fn unclaimed_candidates(&self, database: Uuid, candidates: BTreeSet<ObjectKey>) -> Result<BTreeSet<ObjectKey>> {
        Ok(self.fold_claims(database, candidates, |keys, claim| {
            object_names::exclude_claim(keys, claim.object);
        }).await?.into_value())
    }

    /// Project each decoded name with a borrow of the exact key that supplied it.
    /// A reader can commit to the listed bytes without retaining the release key or re-encoding it.
    /// Only a whole, validated walk returns the accumulator and its observation.
    pub async fn fold_claim_names<T>(
        &self, database: Uuid, initial: T, note: impl Fn(&mut T, ClaimName, &ObjectKey),
    ) -> Result<rtdb_blob::Listing<T>> {
        self.fold_claims(database, initial, move |state, claim| {
            let Claim { db, claimant, ring, object, key } = claim;
            note(state, ClaimName { database: db, claimant, ring, object }, &key);
        }).await
    }

    /// Keep the observation of the whole walk and only the result the caller needs.
    async fn fold_claims<T>(
        &self, database: Uuid, initial: T, mut take: impl FnMut(&mut T, Claim),
    ) -> Result<rtdb_blob::Listing<T>> {
        let prefix = CollectionKind::Claim.of(database)?.into_key();
        fold_inventory_names(self.store, &prefix, initial, |state, key| {
            Claim::listed(database, key).map(|claim| take(state, claim))
        }).await
    }

    /// Whether `database` has any writer-epoch claim strictly older than `epoch`.
    pub async fn any_writer_claim_before(&self, database: Uuid, epoch: u64) -> Result<bool> {
        Ok(self.fold_claims(database, false, |found, claim| {
            *found |= matches!(claim.claimant, Claimant::WriterEpoch { epoch: claimed, .. } if key_step::writer_claim_older(claimed.0, epoch));
        }).await?.into_value())
    }

    /// Records `objects` as claimed by the log tail at physical `position` (`Claimant::LogTail { position, projected: Version(0) }`).
    pub async fn claim_log_tail(&self, database: Uuid, position: Lsn, objects: &[ObjectKey]) -> Result<()> {
        self.claim_log_tail_with_ring(database, position, None, objects).await
    }

    /// Records `objects` as claimed by the log tail at physical `position`, preserving their publication `ring` so
    /// late-arrival keyring retirement works even if an object is missing during orphan collection.
    pub async fn claim_log_tail_with_ring(
        &self, database: Uuid, position: Lsn, ring: Option<KeyringId>, objects: &[ObjectKey],
    ) -> Result<()> {
        self.claim_projected_log_tail(database, position, rtdb_storage_encoding::coord::Version(0), ring, objects).await
    }

    /// Records `objects` as claimed by a committed log-tail record at `position` whose content reflects
    /// `projected` (e.g. a committed census snapshot): clean for erases at or below `projected`, and automatically
    /// collectable in live writer epochs once a published root covers `position`.
    pub async fn claim_projected_log_tail(
        &self, database: Uuid, position: Lsn, projected: rtdb_storage_encoding::coord::Version, ring: Option<KeyringId>, objects: &[ObjectKey],
    ) -> Result<()> {
        for object in objects {
            self.claim(database, Claimant::LogTail { position: position.0, projected }, ring, object.clone()).await?;
        }
        Ok(())
    }

    /// Returns every log-tail claim for `database`.
    pub async fn log_tail_claims(&self, database: Uuid) -> Result<Vec<Claim>> {
        let mut tails = self.fold_claims(database, Vec::new(), |tails, claim| {
            if matches!(claim.claimant, Claimant::LogTail { .. }) { tails.push(claim); }
        }).await?.into_value();
        // The grouped listing visits objects in key order and claims of each object in provider order.
        tails.sort_by(|a, b| a.object.cmp(&b.object));
        Ok(tails)
    }

    /// Replaces the claims that [`Self::claim_log_tail_with_ring`] wrote before the record at `position` committed by claims
    /// that name its version. Each object's new claim is durable before the old one goes, so none is ever without one.
    pub async fn commit_log_tail(
        &self, database: Uuid, position: Lsn, projected: rtdb_storage_encoding::coord::Version, ring: Option<KeyringId>, objects: &[ObjectKey],
    ) -> Result<()> {
        // Version 0 is the name of the claim to replace.
        if !key_step::should_commit_log_tail(projected.0) { return Ok(()); }
        self.claim_projected_log_tail(database, position, projected, ring, objects).await?;
        self.withdraw_log_tail(database, position, ring, objects).await
    }

    /// Removes the claims that [`Self::claim_log_tail_with_ring`] wrote for `objects` under `ring`, and no other claim on
    /// them: for a record that was never sent, or whose committed claims stand ([`Self::commit_log_tail`]).
    pub async fn withdraw_log_tail(
        &self, database: Uuid, position: Lsn, ring: Option<KeyringId>, objects: &[ObjectKey],
    ) -> Result<()> {
        for object in objects {
            let claimed = CollectionKey::Claim {
                database, claimant: Claimant::LogTail { position: position.0, projected: rtdb_storage_encoding::coord::Version(0) }, ring, object: object.clone(),
            }.encode()?;
            delete_missing_ok(self.store, &claimed).await?;
        }
        Ok(())
    }

    /// Removes `claims` of `database` once collection read that a current root holds their object, or that the object is
    /// deleted. Refuses all of them, and deletes none, where one is a claim of another database: what one database reads
    /// says nothing about the upload that another protects.
    pub async fn release_claims(&self, database: Uuid, claims: &[Claim]) -> Result<()> {
        let owned = CollectionKind::Claim.of(database)?;
        if let Some(foreign) = claims.iter().find(|claim| !claim.key().is_under(owned.key())) {
            return Err(StorageError::InvalidInventory { key: foreign.key().to_string() }.into());
        }
        for claim in claims {
            delete_missing_ok(self.store, claim.key()).await?;
        }
        Ok(())
    }

    /// Removes one claim whatever stands, for a test. Production has no such call.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn release_claim_key(&self, key: &ObjectKey) -> Result<()> {
        delete_missing_ok(self.store, key).await
    }

    // --- Tombstone (create-only, one disposal-started fact) ---

    pub async fn write_tombstone(&self, database: Uuid, parent: Option<Uuid>, ending: DisposalEnd) -> Result<()> {
        if rtdb_buggify::buggify!("reclaim_ledger.collection.yield_before_tombstone", 120_000) {
            rtdb_effects::yield_now().await;
        }
        self.raise_held_answer_floor(database, u64::MAX).await?;
        let bytes = serde_json::to_vec(&DisposalAdmission { parent, ending }).map(Bytes::from)
            .map_err(|_| malformed_disposal())?;
        let key = CollectionKey::Tombstone {
            database,
            version: WriteId::fresh(self.store.keys().entropy().as_ref())?.as_uuid(),
        }.encode()?;
        match self.store.create(&key, bytes).await? {
            CreateOutcome::Created(_) => Ok(()),
            CreateOutcome::Occupied => Err(StorageError::ConflictingObject(key.to_string()).into()),
        }
    }

    /// Reads all tombstones for `database`. Refuses any unknown or malformed key under its tombstone prefix.
    pub async fn tombstones(&self, database: Uuid) -> Result<Vec<Tombstone>> {
        if rtdb_buggify::buggify!("reclaim_ledger.collection.yield_before_tombstones_read", 120_000) {
            rtdb_effects::yield_now().await;
        }
        let prefix = CollectionKind::Tombstone.of(database)?.into_key();
        let mut observed = Vec::new();
        for key in inventory_names(self.store, &prefix).await? {
            observed.extend(self.listed_tombstone(database, key).await?);
        }
        Ok(observed)
    }

    async fn listed_tombstone(&self, database: Uuid, key: ObjectKey) -> Result<Option<Tombstone>> {
        let CollectionKey::Tombstone { .. } = CollectionKey::parse(&key, database)? else {
            return Err(bad_key(&key, "unexpected key under tombstone prefix"));
        };
        let Some(bytes) = found(self.store.read_object(&key, ObjectRead::Fresh).await)? else { return Ok(None) };
        let admission = serde_json::from_slice(&bytes).map_err(|_| malformed_disposal())?;
        Ok(Some(Tombstone { key, database, admission }))
    }

    pub async fn is_disposed(&self, database: Uuid) -> Result<bool> {
        Ok(!self.tombstones(database).await?.is_empty())
    }

    /// The descendants of `database` whose disposal is not recorded.
    pub async fn living_descendants(&self, database: Uuid) -> Result<Vec<Uuid>> {
        let mut living = Vec::new();
        for member in rtdb_unit_store::lineage::descendants(self.store, database).await? {
            if !self.is_disposed(member).await? { living.push(member); }
        }
        Ok(living)
    }

    /// Read in handoff order. A loss can wait on lineage with just its final retirement.
    /// The sweep removes that record under a tombstone, and removes the last tombstone
    /// only after publishing permanent readiness. Routing records may already be gone.
    pub async fn disposal_started(&self, database: Uuid) -> Result<bool> {
        Ok(self.has_final_retirement(database).await? || self.disposal_admitted(database).await?)
    }

    /// Whether this database identity has been admitted for disposal, including after its tombstone is gone.
    pub async fn disposal_admitted(&self, database: Uuid) -> Result<bool> {
        // Completion is prepared before the last tombstone is deleted and remains durable afterward.
        Ok(self.is_disposed(database).await?
            || self.read_disposal_completion(CollectionKey::DisposalReady { database }).await?.is_some())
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
        found(self.store.read_object(&key.encode()?, ObjectRead::Fresh).await)?
            .map(|bytes| serde_json::from_slice(&bytes).map_err(|_| malformed_disposal())).transpose()
    }

    async fn write_disposal_completion(&self, key: CollectionKey, record: DisposalSettled) -> Result<()> {
        let bytes = serde_json::to_vec(&record).map(Bytes::from).map_err(|_| malformed_disposal())?;
        match self.store.create(&key.encode()?, bytes).await? {
            CreateOutcome::Created(_) => Ok(()),
            CreateOutcome::Occupied => {
                let current = self.read_disposal_completion(key).await?;
                Completion::from(record).settled_write_step(current.map(Completion::from)).map_err(|_| malformed_disposal())
            }
        }
    }

    async fn write_disposal_ready_once(&self, key: &ObjectKey, record: DisposalSettled) -> Result<bool> {
        let observed = self.store.get_tagged(key).await?;
        let current = observed.as_ref().map(|(bytes, _)| serde_json::from_slice::<DisposalSettled>(bytes)).transpose()
            .map_err(|_| malformed_disposal())?;
        let next = match Completion::from(record).ready_write_step(current.map(Completion::from)) {
            Receipt::Write(next) => DisposalSettled::from(next),
            Receipt::Stands => return Ok(true),
            Receipt::Conflict => return Err(malformed_disposal()),
        };
        let bytes = serde_json::to_vec(&next).map(Bytes::from).map_err(|_| malformed_disposal())?;
        self.write_tagged_bytes(key, observed.as_ref().map(|(_, tag)| tag), bytes).await
    }

    async fn write_disposal_ready(&self, database: Uuid, record: DisposalSettled) -> Result<()> {
        let key = CollectionKey::DisposalReady { database }.encode()?;
        self.lease_attempts((), |()| async {
            if rtdb_buggify::buggify!("reclaim_ledger::delay_disposal_ready") {
                rtdb_effects::yield_now().await;
            }
            Ok((self.write_disposal_ready_once(&key, record).await?, ()))
        }).await
    }

    /// Preserves the settlement across a crash between removing the last tombstone and publishing the receipt.
    /// The caller has completed the object sweep and released the lineage's references.
    /// Retries are idempotent and monotonically advance `lease_deadline` if `RetiredKeyLeases` grew between passes.
    pub async fn prepare_disposal_completion(&self, tombstone: &Tombstone) -> Result<bool> {
        let database = tombstone.database;
        let log = self.log_retirement(database).await?;
        let leases = self.retired_key_leases(database).await?.last_micros();
        let Some(made) = disposal_step::completion(tombstone.ending(), log == LogRetirement::default(), log.whole(), leases)
            else { return Ok(false) };
        self.write_disposal_ready(database, made.into()).await?;
        Ok(true)
    }

    /// Prepares the permanent disposal completion receipt for a declared-loss database once its lost log has settled,
    /// folding any running `RetiredKeyLeases` into `lease_deadline`.
    pub async fn prepare_declared_loss_completion(
        &self, database: Uuid, end: u64, log_deadline: crate::deadline::Deadline,
    ) -> Result<()> {
        let leases = self.retired_key_leases(database).await?.last_micros();
        let made = Completion { end, until: log_deadline.as_micros() }.joined(leases);
        self.write_disposal_ready(database, made.into()).await
    }

    /// Raise permanent Ready before consuming the exact row that supplied the maximum.
    /// A competing registration invalidates the tag (or wins create). A lost reply
    /// leaves either an open row to reconsider or a fence with its bound already durable.
    async fn seal_disposal_leases(&self, database: Uuid, record: DisposalSettled) -> Result<Completion> {
        let key = CollectionKey::RetiredKeyLeases { database }.encode()?;
        self.lease_attempts(Completion::from(record), |bound| self.seal_lease_once(database, &key, bound)).await
    }

    async fn seal_lease_once(&self, database: Uuid, key: &ObjectKey, bound: Completion) -> Result<(bool, Completion)> {
        let (row, tag) = self.tagged_lease_row(key).await?;
        let LeaseRow::Open(leases) = row else { return Ok((true, bound)) };
        let made = bound.joined(leases.last_micros());
        self.write_disposal_ready(database, made.into()).await?;
        let sealed = self.publish_lease_row(key, tag.as_ref(), LeaseRow::Sealed).await?;
        Ok((sealed, made))
    }

    /// Only publish after closing admission and recording the joined deadline. A retry can resume at any of these cuts.
    pub async fn finish_disposal(&self, database: Uuid, retirement: &ObjectRetirement) -> Result<Option<DisposalSettled>> {
        if let Some(record) = self.disposal_settled(database).await? {
            return Ok(Some(record));
        }
        let Some(record) = self.ready_for_settlement(database, retirement).await? else { return Ok(None) };
        // `Ready` needs the keys alone. The receipt also waits for the keepers, which hold ciphertext until then.
        if !self.log_is_gone(database).await? { return Ok(None); }
        let bound = self.seal_disposal_leases(database, record).await?;
        let fresh = self.read_disposal_completion(CollectionKey::DisposalReady { database }).await?;
        let record = disposal_step::publication_step(bound, fresh.map(Completion::from))
            .map(DisposalSettled::from).ok_or_else(malformed_disposal)?;
        self.write_disposal_completion(CollectionKey::DisposalSettled { database }, record).await?;
        Ok(Some(record))
    }

    /// Withdraw late births only after the disposal and root registers have cleared.
    async fn ready_for_settlement(&self, database: Uuid, retirement: &ObjectRetirement) -> Result<Option<DisposalSettled>> {
        let Some(record) = self.read_disposal_completion(CollectionKey::DisposalReady { database }).await? else {
            return Ok(None);
        };
        let clear = barriers_clear(
            self.is_disposed(database), self.has_final_retirement(database),
            async { Ok(self.read_root_register(database).await?.is_some()) },
        ).await?;
        if !clear { return Ok(None); }
        let roots = if self.withdraw_late_birth(database, retirement).await? {
            Some(self.store.list(Some(&Passthrough::roots(database)?)).await?.len())
        } else {
            None
        };
        Ok(disposal_step::settlement_step(record, roots))
    }

    /// Ends the hold of `child`'s disposal on `parent`'s family once that disposal is settled. Answers false, and changes
    /// nothing, while it is not. The family lists the child until then, live or disposing.
    pub async fn release_disposed_child(&self, parent: Uuid, child: Uuid, retirement: &ObjectRetirement) -> Result<bool> {
        if self.finish_disposal(child, retirement).await?.is_none() { return Ok(false); }
        lineage::release_disposing_child(self.store, parent, child).await?;
        Ok(true)
    }

    /// Removes the birth record and the root objects that were written after `database` was swept, and answers
    /// whether its disposal is far enough for that ([`Self::disposal_completed`]). The attempt can have stopped through the
    /// whole life of the database, and what it writes would hold the receipt, and every erase of the family with it, for ever.
    /// The name of the birth root is closed in any case, so an attempt that is later still stores none.
    pub async fn withdraw_late_birth(&self, database: Uuid, retirement: &ObjectRetirement) -> Result<bool> {
        if !self.disposal_completed(database).await? { return Ok(false); }
        let birth = Passthrough::birth_root(database)?;
        // A writer can have stopped after it sent a root. The sweep deleted every root that came before it, so each
        // one listed here is late.
        let mut late: BTreeSet<ObjectKey> = self.store.list(Some(&Passthrough::roots(database)?)).await?
            .into_iter().map(|object| object.key).collect();
        let listed = !late.insert(birth.key().clone());
        for object in &late {
            self.withdraw_root(database, object, object == birth.key(), listed, retirement).await?;
        }
        birth_records::forget_birth(self.store, database).await?;
        Ok(true)
    }

    async fn withdraw_root(
        &self, database: Uuid, object: &ObjectKey, birth: bool, listed: bool, retirement: &ObjectRetirement,
    ) -> Result<()> {
        let probe = RetirementProbe::begin(self.store, object).await?;
        let completed = Dated::read(self.disposal_completed(database)).await?;
        let unneeded = decide_late_birth(database, object, &completed).ok_or_else(malformed_disposal)?;
        let closed = probe.close_after(self.store, unneeded).await?;
        match disposal_step::late_root_step(closed, birth, listed) {
            LateRoot::Retire => { retirement.retire(self.store, object).await?; }
            LateRoot::UnlistedBirth => {}
            LateRoot::Held => return Err(Anomaly::from_code(OBJECT_HELD, format!("The late root {object} was written again while its name closed"))),
        }
        Ok(())
    }

    /// Removes the birth record alone, for the attempt that wrote it and found `database` disposed. An attempt has no right to
    /// delete an object, so its birth root is for [`Self::withdraw_late_birth`].
    pub async fn withdraw_late_birth_record(&self, database: Uuid) -> Result<()> {
        if self.disposal_completed(database).await? {
            birth_records::forget_birth(self.store, database).await?;
        }
        Ok(())
    }

    /// Whether completion is prepared and no tombstone is left. Before that the disposal still reads the birth, and its
    /// sweep removes it.
    async fn disposal_completed(&self, database: Uuid) -> Result<bool> {
        Ok(!self.is_disposed(database).await?
            && self.read_disposal_completion(CollectionKey::DisposalReady { database }).await?.is_some())
    }

    /// Disposal's last step on a child. Until it runs the child is still disposed, so a pass stopped before it is
    /// repeated ([`Self::finish_disposal`]). Even an unlinked child needs a permanent storage fence before losing its
    /// last tombstone.
    pub async fn forget_left_child(&self, parent: Uuid, child: Uuid) -> Result<()> {
        let observed = self.tombstones(child).await?;
        if observed.is_empty() { return Ok(()); }
        let clear = barriers_clear(
            lineage::has_child(self.store, parent, child), lineage::exists(self.store, child),
            birth_records::has_birth(self.store, child),
        ).await?;
        if !clear { return Ok(()); }
        let ready = self.read_disposal_completion(CollectionKey::DisposalReady { database: child }).await?;
        let observed = observed.into_iter().filter(|tombstone| {
            disposal_step::child_tombstone_step(ready.is_some(), tombstone.parent().map(|id| id.as_u128()), parent.as_u128())
        }).collect();
        self.forget_tombstones(observed).await
    }
}

async fn barriers_clear(
    first: impl std::future::Future<Output = Result<bool>>,
    second: impl std::future::Future<Output = Result<bool>>,
    third: impl std::future::Future<Output = Result<bool>>,
) -> Result<bool> {
    let Some(second) = disposal_step::after_absence(first.await?, second) else { return Ok(false) };
    let Some(third) = disposal_step::after_absence(second.await?, third) else { return Ok(false) };
    Ok(!third.await?)
}

/// Contended lease rows and receipts defer to the next pass.
const MAX_LEASE_CAS_ATTEMPTS: usize = 8;

/// One key lease of a database, with the keeper's witnessed deadline.
pub type RetiredKeyLease = key_leases::Lease<crate::deadline::Deadline>;

fn is_past(now: Option<crate::deadline::Observation>) -> impl Fn(crate::deadline::Deadline) -> bool {
    move |until| crate::deadline_step::witnessed_past_step(now.map(|reading| until.judge(reading)))
}

/// Bounded monotone set of retired key-lease deadlines for one database (`collection/retired-key-leases/<db>`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetiredKeyLeases {
    pub entries: Vec<RetiredKeyLease>,
}

// Content tags can repeat even after a successful empty-row fence.
// The register envelope gives every mutation a fresh identity.
const LEASE_FORMAT: u32 = 1;

/// Keep the key occupied forever: a delayed create can outlive every journal.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum LeaseRow {
    Open(RetiredKeyLeases),
    Sealed,
}

impl LeaseRow {
    fn decode(bytes: &[u8]) -> Result<Self> {
        decode_envelope(LEASE_FORMAT, bytes).map_err(|_| malformed_retirement())
    }
}

impl RetiredKeyLeases {
    pub fn merge(&mut self, incoming: &[RetiredKeyLease], now: Option<crate::deadline::Observation>) {
        self.entries = key_leases::merged(
            &self.entries, incoming, is_past(now), crate::deadline::Deadline::as_micros,
        );
    }

    pub fn max_deadline(&self) -> Option<crate::deadline::Deadline> {
        key_leases::latest(&self.entries, crate::deadline::Deadline::as_micros)
    }

    fn last_micros(&self) -> Option<i64> { self.max_deadline().map(crate::deadline::Deadline::as_micros) }

    pub fn holds_erase(&self, reflected_at: u64, bound: u64, now: crate::deadline::Observation) -> bool {
        key_leases::erase_waits(&self.entries, reflected_at, bound, is_past(Some(now)))
    }

    pub fn holds_unbounded(&self, now: crate::deadline::Observation) -> bool {
        key_leases::every_erase_waits(&self.entries, is_past(Some(now)))
    }
}

fn busy() -> Anomaly { Anomaly::from_code(rtdb_log::errors::LOG_BUSY, "Another edit of this record is in flight") }

fn lease_edit_error(stop: lease_edit_run::Stop<Anomaly>) -> Anomaly {
    match stop {
        lease_edit_run::Stop::Failed(error) => error,
        lease_edit_run::Stop::Sealed => busy(),
        lease_edit_run::Stop::Mismatch => malformed_retirement(),
    }
}

fn malformed_disposal() -> Anomaly {
    Anomaly::from_code(crate::errors::DISPOSAL_TOMBSTONE, "Malformed or conflicting disposal evidence")
}

#[cfg(test)]
mod tests {
    use rtdb_storage_encoding::coord::{Version, WriterEpoch};
    use rtdb_keys::names::LineageId;
    use rtdb_value::error::AnomalyCategory;
    use std::sync::Arc;
    use super::*;

    #[tokio::test]
    async fn disposal_stops_before_a_later_read_failure() {
        assert!(!barriers_clear(async { Ok(true) }, async { Err(busy()) }, async { Err(busy()) }).await.unwrap());
        assert!(!barriers_clear(async { Ok(false) }, async { Ok(true) }, async { Err(busy()) }).await.unwrap());
        assert!(barriers_clear(async { Ok(false) }, async { Ok(false) }, async { Err(busy()) }).await.is_err());
    }

    #[test]
    fn published_objects_keep_seals_with_their_catalog_and_exclude_pending_twins() {
        let log = (11, [1; 32]);
        let sealed = (6, [2; 32]);
        let mut register = RootRegister {
            covered: vec![
                CoveredRoot { root: sealed, evidence: Coverage::Seal { object: [3; 32] } }.recorded(),
                CoveredRoot { root: log, evidence: Coverage::Log { publication: 14, covered: 15 } }.recorded(),
            ],
            ..RootRegister::default()
        };
        assert_eq!(register.protect((6, [4; 32])), Some(sealed));
        let write = WriteId::fresh(rtdb_effects::system::entropy().as_ref()).unwrap();
        let (read, stored) = RootRegister::decode(&register.encode(write).unwrap()).unwrap();
        assert_eq!(stored, write);
        let entries = read.published_objects().map(|entry| (entry.root(), entry.object())).collect::<Vec<_>>();
        assert_eq!(entries, vec![(sealed, Some([3; 32])), (log, None)]);
        assert!(read.publication((6, [4; 32])).is_none());
        assert!(read.publication((11, [2; 32])).is_none());
        assert!(read.published_image(sealed, &[3; 32]).is_some());
        assert!(read.published_image(sealed, &[2; 32]).is_none());
        assert!(read.published_image(log, &[3; 32]).is_some());

        let zero = (0, [5; 32]);
        for (evidence, expected) in [
            (Coverage::ImportedBirth, None),
            (Coverage::Seal { object: [6; 32] }, Some([6u8; 32])),
        ] {
            let register = RootRegister {
                covered: vec![CoveredRoot { root: zero, evidence }.recorded()],
                ..RootRegister::default()
            };
            assert!(register.publication(zero).is_some());
            assert!(register.root_published().eq(expected.map(|_| zero)));
            assert_eq!(register.published_objects().map(|entry| entry.object()).next(), expected.map(Some));
        }
    }

    fn retired_object(name: &str) -> RetiredObject {
        RetiredObject::from_key(ObjectKey::new(format!("~objects/{}/{name}", Uuid::from_u128(5).simple())).unwrap()).unwrap()
    }

    /// `RTDB.Writer.RootLife` (`Settlement.Writer.step_absorbed`, `Verdict.join_{idem,comm,assoc}`): a root's retirement
    /// record written again after a crash and a republish (`ff4f1d1413`, seed 24) is absorbed, and writes merge in any order.
    #[test]
    fn a_root_retirement_record_joins_idempotently_in_any_order_and_never_retires_what_it_adds() {
        let (a, b, c) = (retired_object("a"), retired_object("b"), retired_object("c"));
        let first = Retirement::new(7, [1; 32], [a.clone(), b.clone()].into(), BTreeSet::new());
        let second = Retirement::new(7, [1; 32], [c.clone()].into(), [b.clone()].into());
        let third = Retirement::new(7, [1; 32], BTreeSet::new(), [a.clone()].into());
        assert_eq!(first.join(&first), Some(first.clone()));
        assert_eq!(first.join(&second), second.join(&first));
        assert_eq!(
            first.join(&second).unwrap().join(&third),
            first.join(&second.join(&third).unwrap()),
        );
        let merged = first.join(&second).unwrap();
        assert_eq!(merged.retired, [a.clone(), c].into());
        assert_eq!(merged.added, [b].into());
        assert_eq!(merged.join(&first), Some(merged.clone()), "a retried first write is absorbed");
        assert_eq!(first.join(&Retirement::new(7, [2; 32], BTreeSet::new(), BTreeSet::new())), None);
        assert_eq!(first.join(&Retirement::new(8, [1; 32], BTreeSet::new(), BTreeSet::new())), None);
    }

    #[test]
    fn ambiguous_and_unknown_families_choose_no_constructor() {
        assert_eq!(key_step::unique_family(Some(1), Some(2)), None);
        assert_eq!(key_step::unique_family(None::<u8>, None), None);
        assert_eq!(key_step::unique_family(Some(1), None), Some(1));
        assert_eq!(key_step::unique_family(None, Some(2)), Some(2));
    }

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
            CollectionKey::LogRetirement { database: db },
            CollectionKey::RetiredKeyLeases { database: db },
            CollectionKey::Retirement { database: db, identity: (42, [3; 32]) },
            CollectionKey::FinalRetirement { database: db },
            CollectionKey::ClaimsClosed { database: db },
            CollectionKey::ErasesClosed { database: db },
            CollectionKey::Claim { database: db, claimant: Claimant::WriterEpoch { epoch: WriterEpoch(7), projected: Version(12), expires: 99 }, ring: Some(ring), object: obj.clone() },
            CollectionKey::Claim { database: db, claimant: Claimant::LogTail { position: 9, projected: Version(12) }, ring: None, object: obj.clone() },
            CollectionKey::Claim { database: db, claimant: Claimant::Rewrite(job), ring: Some(ring), object: obj.clone() },
            CollectionKey::Claim { database: db, claimant: Claimant::EraseJob { issuer, position: 15, expires: 42 }, ring: Some(ring), object: obj },
            CollectionKey::Tombstone { database: db, version },
            CollectionKey::StagedPayload { database: db, address: "~objects/00000000000040008000000000000001/00".parse().unwrap() },
            CollectionKey::LostCut { database: db },
            CollectionKey::HeldAnswerFloor { database: db },
            CollectionKey::DisposalReady { database: db },
            CollectionKey::DisposalSettled { database: db },
        ];
        for kind in CollectionKind::ALL {
            assert!(cases.iter().any(|case| case.kind() == *kind), "{kind:?} has no case");
        }
        let other_db = Uuid::from_bytes([0x55; 16]);
        for expected in cases {
            let encoded = expected.encode().unwrap();
            let (kind, database, name) = CollectionKind::read(&encoded).unwrap();
            let projections = [expected.register_kind(), expected.disposal_kind()];
            assert_eq!(projections.iter().flatten().count(), usize::from(name.is_none()));
            assert_eq!(projections.into_iter().flatten().next(), name.is_none().then_some(kind));
            assert_eq!(database, db);
            assert_eq!(KeyFamily::of(&encoded).unwrap(), KeyFamily::CollectionOfNames);
            assert_eq!(CollectionKey::parse(&encoded, db).unwrap(), expected);
            let foreign = CollectionKey::parse(&encoded, other_db).unwrap_err();
            assert_eq!(foreign.code.name, "rtdb/collection-key", "foreign database key must be refused at decode");
        }

        let foreign_root = ObjectKey::new(format!("collection/claims/{}/epoch.00000000000000000001.00000000000000000000.00000000000000000000/-/db/{other_db}/roots/00000000000000000001", db.simple())).unwrap();
        assert_eq!(CollectionKey::parse(&foreign_root, db).unwrap_err().code.name, "rtdb/collection-key");
        let foreign_seal = ObjectKey::new(format!("collection/claims/{}/epoch.00000000000000000001.00000000000000000000.00000000000000000000/-/data/test/adapter-seals/{}/pack", db.simple(), other_db.simple())).unwrap();
        assert_eq!(CollectionKey::parse(&foreign_seal, db).unwrap_err().code.name, "rtdb/collection-key");

        let bad = [
            "collection/unknown/11111111111111111111111111111111",
            "collection/roots/not-a-uuid",
            "collection/tombstone/11111111111111111111111111111111",
            "collection/retired/11111111111111111111111111111111/42-0102030405060708",
            "collection/claims/11111111111111111111111111111111/erase-pending/-/data",
            "collection/claims/11111111111111111111111111111111/epoch.00000000000000000007/-/data",
            "collection/claims/11111111111111111111111111111111/epoch.00000000000000000007.00000000000000000012/-/data",
            "collection/claims/11111111111111111111111111111111/log-tail.00000000000000000009/-/data",
            "collection/loss-released/11111111111111111111111111111111",
            "collection/roots/11111111111111111111111111111111/extra",
            "collection/log-retirement/11111111111111111111111111111111/extra",
            "collection/tombstone/11111111111111111111111111111111/44444444444444444444444444444444/extra",
        ];
        assert!(ObjectKey::new("collection/claims/11111111111111111111111111111111/epoch.00000000000000000001.00000000000000000000.00000000000000000000/-/s3://bucket/obj").is_err());
        for key in bad {
            let err = CollectionKey::parse(&ObjectKey::new(key).unwrap(), db).unwrap_err();
            assert_eq!(err.code.name, "rtdb/collection-key", "{key} must be refused");
        }
    }

    #[tokio::test]
    async fn a_stored_ending_is_read_through_the_handoff_and_refused_when_its_records_disagree() {
        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let (lost, dropped) = (Uuid::from_u128(1), Uuid::from_u128(2));
        assert_eq!(records.stored_ending(lost).await.unwrap(), None);

        records.write_final_retirement(&FinalRetirement::from_keys(lost, DisposalEnd::DeclaredLoss, crate::deadline::Deadline::from_micros(0), []).unwrap()).await.unwrap();
        let ended = records.stored_ending(lost).await.unwrap().unwrap();
        records.write_tombstone(lost, None, DisposalEnd::DeclaredLoss).await.unwrap();
        assert_eq!(records.stored_ending(lost).await.unwrap(), Some(ended));
        records.delete_final_retirement(lost).await.unwrap();
        assert_eq!(records.stored_ending(lost).await.unwrap(), Some(ended), "the tombstone answers once the retirement is gone");

        records.write_final_retirement(&FinalRetirement::from_keys(dropped, DisposalEnd::Dropped { end: 4 }, crate::deadline::Deadline::from_micros(0), []).unwrap()).await.unwrap();
        records.write_tombstone(dropped, None, DisposalEnd::Dropped { end: 5 }).await.unwrap();
        assert!(records.stored_ending(dropped).await.is_err());
    }

    #[tokio::test]
    async fn foreign_staged_custody_is_refused_before_retirement_and_stays_listed() {
        use rtdb_storage_encoding::{object::PhysicalObjectName, key_id::{ProtectedUnits, KeyId}};

        let store = rtdb_unit_store::memory::units();
        let db = Uuid::from_u128(1);
        birth_records::write_birth(&store, db, db).await.unwrap();
        let records = CollectionRecords::new(&store);
        let payload = StagedPayloadKey {
            address: PhysicalObjectName { database_id: db, sequence: 3 },
            epoch: 1,
            seal: UnitSeal { lineage: LineageId(Uuid::from_u128(2).into_bytes()), keyring: [2; 16], object: 3 },
            units: ProtectedUnits::new(BTreeSet::from([KeyId([4; 32])])).unwrap(),
        };
        records.claim_staged_payload(db, payload.clone()).await.unwrap();
        records.write_tombstone(db, None, DisposalEnd::Dropped { end: 5 }).await.unwrap();
        let ended = records.stored_ending(db).await.unwrap().unwrap();
        let time = RetirementRounds(Default::default());
        assert_eq!(records.delete_root_register(&ended, &time).await.unwrap_err().code, crate::errors::COLLECTION_KEY);
        assert_eq!(records.staged_payload_page(db, &mut rtdb_blob::ListingWalk::begin()).await.unwrap(), Some(vec![payload]));
    }

    #[tokio::test]
    async fn terminal_root_removal_punctures_staged_custody_after_the_tombstone() {
        use rtdb_keys::keyrings::{Leaf, PublicationKeys};
        use rtdb_storage_encoding::{object::PhysicalObjectName, key_id::{ProtectedUnits, KeyId}};

        let store = rtdb_unit_store::memory::units();
        let db = Uuid::from_u128(1);
        let founder = Uuid::from_u128(2);
        birth_records::write_birth(&store, founder, founder).await.unwrap();
        birth_records::write_birth(&store, db, founder).await.unwrap();
        let address = PhysicalObjectName { database_id: db, sequence: 3 };
        let object = ObjectKey::new(address.to_string()).unwrap();
        let publication = PublicationKeys::new(Arc::clone(store.keys()), LineageId(founder.into_bytes()));
        let seal = publication.assign(&object).await.unwrap().seal;
        let leaf = Leaf { object: u32::from(seal.object), page: 0 };
        let records = CollectionRecords::new(&store);
        records.claim_staged_payload(db, StagedPayloadKey {
            address, epoch: 1, seal,
            units: ProtectedUnits::new(BTreeSet::from([KeyId([4; 32])])).unwrap(),
        }).await.unwrap();

        let time = RetirementRounds(std::sync::Mutex::new([Some(10), None].into()));
        assert_eq!(records.stored_ending(db).await.unwrap(), None, "a live database gives nothing to delete its register with");
        assert_eq!(records.staged_payload_page(db, &mut rtdb_blob::ListingWalk::begin()).await.unwrap().unwrap().len(), 1);
        assert!(store.keys().fresh(&object, seal).await.unwrap().page_key(leaf).is_ok());

        // The cut of the lost database is not recorded, so its payload stays and the clock is not asked.
        let lost = Uuid::from_u128(4);
        birth_records::write_birth(&store, lost, founder).await.unwrap();
        let uncut = PhysicalObjectName { database_id: lost, sequence: 3 };
        let uncut_key = ObjectKey::new(uncut.to_string()).unwrap();
        let uncut_seal = publication.assign(&uncut_key).await.unwrap().seal;
        records.claim_staged_payload(lost, StagedPayloadKey {
            address: uncut, epoch: 1, seal: uncut_seal,
            units: ProtectedUnits::new(BTreeSet::from([KeyId([4; 32])])).unwrap(),
        }).await.unwrap();
        records.write_tombstone(lost, Some(founder), DisposalEnd::DeclaredLoss).await.unwrap();
        let loss = records.stored_ending(lost).await.unwrap().unwrap();
        records.delete_root_register(&loss, &time).await.unwrap();
        assert_eq!(records.staged_payload_page(lost, &mut rtdb_blob::ListingWalk::begin()).await.unwrap().unwrap().len(), 1);
        let kept = Leaf { object: u32::from(uncut_seal.object), page: 0 };
        assert!(store.keys().fresh(&uncut_key, uncut_seal).await.unwrap().page_key(kept).is_ok());

        records.write_tombstone(db, Some(founder), DisposalEnd::Dropped { end: 5 }).await.unwrap();
        let ended = records.stored_ending(db).await.unwrap().unwrap();
        assert_eq!((ended.database(), ended.ending()), (db, DisposalEnd::Dropped { end: 5 }));
        assert!(records.delete_root_register(&ended, &time).await.is_err());
        assert!(store.keys().fresh(&object, seal).await.unwrap().page_key(leaf).is_err());
        assert_eq!(records.staged_payload_page(db, &mut rtdb_blob::ListingWalk::begin()).await.unwrap().unwrap().len(), 1);
        let before = records.retired_key_leases(db).await.unwrap().max_deadline().unwrap();
        assert!(time.0.lock().unwrap().is_empty());
        let restarted = RetirementRounds(std::sync::Mutex::new([Some(1_000_000_000), Some(1_000_000_001)].into()));
        records.delete_root_register(&ended, &restarted).await.unwrap();
        assert!(records.retired_key_leases(db).await.unwrap().max_deadline().unwrap() > before);
        assert!(records.staged_payload_page(db, &mut rtdb_blob::ListingWalk::begin()).await.unwrap().unwrap().is_empty());
        assert!(store.keys().fresh(&object, seal).await.unwrap().page_key(leaf).is_err());
    }

    #[tokio::test]
    async fn disposal_stays_started_across_disposal_handoffs() {
        let (store, retirement) = rtdb_unit_store::memory::units_and_retirement();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(1);
        let ending = DisposalEnd::DeclaredLoss;
        assert!(!records.disposal_started(db).await.unwrap());
        records.write_final_retirement(&FinalRetirement::from_keys(db, ending, crate::deadline::Deadline::from_micros(0), []).unwrap()).await.unwrap();
        assert!(!records.disposal_admitted(db).await.unwrap());
        assert!(records.disposal_started(db).await.unwrap());
        records.write_tombstone(db, None, ending).await.unwrap();
        records.delete_final_retirement(db).await.unwrap();
        assert!(records.disposal_started(db).await.unwrap());
        records.prepare_declared_loss_completion(db, 7, crate::deadline::Deadline::from_micros(20)).await.unwrap();
        records.forget_tombstones(records.tombstones(db).await.unwrap()).await.unwrap();
        let reopened = CollectionRecords::new(&store);
        assert!(reopened.disposal_started(db).await.unwrap());
        assert!(reopened.finish_disposal(db, &retirement).await.unwrap().is_some());
        assert!(reopened.disposal_started(db).await.unwrap());
        assert!(!reopened.disposal_started(Uuid::from_u128(2)).await.unwrap());
    }

    /// Unrun. A create attempt that stopped through the whole life of its database writes the birth again after the sweep.
    /// Negative control: without the withdrawal the listing under `roots` holds the receipt for ever.
    #[tokio::test]
    async fn a_birth_written_after_the_sweep_does_not_hold_the_receipt() {
        let (store, retirement) = rtdb_unit_store::memory::units_and_retirement();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(1);
        let late = async || {
            Passthrough::birth_root(db).unwrap().write(&store, Bytes::from_static(b"late")).await.unwrap();
            Passthrough::misnamed_root(db, "00000000000000000007").unwrap().write(&store, Bytes::from_static(b"late root")).await.unwrap();
            birth_records::write_birth(&store, db, db).await.unwrap();
        };
        let born = async || (
            !store.list(Some(&ObjectKey::new(format!("db/{db}/roots")).unwrap())).await.unwrap().is_empty(),
            birth_records::has_birth(&store, db).await.unwrap(),
        );
        records.write_tombstone(db, None, DisposalEnd::DeclaredLoss).await.unwrap();
        records.prepare_declared_loss_completion(db, 7, crate::deadline::Deadline::from_micros(20)).await.unwrap();
        late().await;
        assert!(records.finish_disposal(db, &retirement).await.unwrap().is_none());
        assert_eq!(born().await, (true, true), "the disposal still reads both under its tombstone");

        records.forget_tombstones(records.tombstones(db).await.unwrap()).await.unwrap();
        let receipt = records.finish_disposal(db, &retirement).await.unwrap();
        assert!(receipt.is_some());
        assert_eq!(born().await, (false, false));

        // An attempt that is later still finds the name of the birth root closed, and its record goes by its timer.
        let refused = Passthrough::birth_root(db).unwrap().write(&store, Bytes::from_static(b"late")).await.unwrap_err();
        assert_eq!(Anomaly::from(refused).code, rtdb_unit_store::retirement::ADMISSION_CLOSED);
        birth_records::write_birth(&store, db, db).await.unwrap();
        assert!(records.withdraw_late_birth(db, &retirement).await.unwrap());
        assert_eq!((born().await, records.finish_disposal(db, &retirement).await.unwrap()), ((false, false), receipt));
    }

    /// Unrun. The name of the birth root is closed although no birth root was stored, and a child whose late birth held its
    /// receipt leaves its parent's family at the parent's next pass.
    #[tokio::test]
    async fn a_disposal_that_a_late_birth_held_ends_by_itself_and_closes_the_name() {
        let (store, retirement) = rtdb_unit_store::memory::units_and_retirement();
        let records = CollectionRecords::new(&store);
        let (parent, child, unborn) = (Uuid::from_u128(1), Uuid::from_u128(2), Uuid::from_u128(3));
        let deadline = crate::deadline::Deadline::from_micros(20);
        records.prepare_declared_loss_completion(child, 7, deadline).await.unwrap();
        let birth = Passthrough::birth_root(child).unwrap();
        birth.write(&store, Bytes::from_static(b"late")).await.unwrap();
        lineage::hold_disposing_child(&store, parent, child).await.unwrap();
        assert!(delete_missing_ok(&store, birth.key()).await.is_err(), "the store deletes no root object");
        assert!(records.release_disposed_child(parent, child, &retirement).await.unwrap());
        assert!(records.disposal_settled(child).await.unwrap().is_some());
        assert!(lineage::disposing_children(&store, parent).await.unwrap().is_empty());

        records.prepare_declared_loss_completion(unborn, 0, deadline).await.unwrap();
        assert!(records.finish_disposal(unborn, &retirement).await.unwrap().is_some());
        assert!(Passthrough::birth_root(unborn).unwrap().write(&store, Bytes::from_static(b"late")).await.is_err());
    }

    #[tokio::test]
    async fn a_disposal_is_ready_once_the_keys_are_gone_and_settled_once_the_keepers_are_too() {
        use crate::deadline::Deadline;

        let (store, retirement) = rtdb_unit_store::memory::units_and_retirement();
        let db = Uuid::from_u128(1);
        let records = CollectionRecords::new(&store);
        assert!(records.finish_disposal(db, &retirement).await.unwrap().is_none());
        records.write_tombstone(db, None, DisposalEnd::Dropped { end: 15 }).await.unwrap();
        let tombstone = records.tombstones(db).await.unwrap().pop().unwrap();
        assert!(!records.prepare_disposal_completion(&tombstone).await.unwrap(), "nothing says that the log is given up");

        records.end_log_for_test(db, 15, None).await;
        assert!(!records.prepare_disposal_completion(&tombstone).await.unwrap(), "retirement is still pending");
        let last = Deadline::from_micros(40);
        records.end_log_for_test(db, 15, Some(last)).await;
        assert!(records.prepare_disposal_completion(&tombstone).await.unwrap());
        assert!(records.finish_disposal(db, &retirement).await.unwrap().is_none());
        records.delete_tombstone(tombstone).await.unwrap();
        let reopened = CollectionRecords::new(&store);
        let expected = DisposalSettled { end: 15, lease_deadline: last };
        assert_eq!(reopened.finish_disposal(db, &retirement).await.unwrap(), Some(expected));
        assert_eq!(reopened.disposal_settled(db).await.unwrap(), Some(expected));
        assert!(reopened.log_retirement(db).await.unwrap().is_gone(), "a node that slept through it all finds the log gone");
        assert_eq!(records.finish_disposal(db, &retirement).await.unwrap(), Some(expected));
    }

    #[tokio::test]
    async fn an_added_root_is_pending_until_published_and_drops_no_other_root() {
        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(1);
        let (held, cut, boundary) = ((6, [1; 32]), (8, [2; 32]), (10, [3; 32]));
        records.write_root_register(db, 5, [held], Some(cut)).await.unwrap();
        let published = async || records.read_root_register(db).await.unwrap().unwrap().root_published().collect::<Vec<_>>();

        assert!(records.stage_boundary(db, WriterEpoch(5), boundary).await.unwrap().is_some());
        assert_eq!(published().await, vec![held], "no reader takes a root whose object has not landed for a published one");
        assert!(records.registered_root(db, boundary.0, boundary.1).await.unwrap(), "a pending root is protected from collection");
        assert!(records.observe_boundary(db, WriterEpoch(5), test_seal(boundary), true).await.unwrap().is_some());
        assert!(records.stage_boundary(db, WriterEpoch(5), boundary).await.unwrap().is_some());
        assert_eq!(published().await, vec![held, boundary], "a published root never returns to pending");
        assert!(records.registered_root(db, cut.0, cut.1).await.unwrap(), "another cut's pending root stays protected");

        let fenced = records.observe_boundary(db, WriterEpoch(4), test_seal((12, [4; 32])), true).await.unwrap_err();
        assert_eq!(fenced.code.name, crate::errors::WRITER_FENCED.name);
    }

    fn logged(root: RegisteredRoot) -> RootHistory {
        let mut history = RootHistory::default();
        history.publish(root.0 + 1, root).unwrap();
        history.cover(root.0 + 2, root.0 + 1, root).unwrap();
        history
    }

    /// C02-5: two recoveries derive different roots at one position. Whichever publishes first is the position's root for
    /// both, across a retry of either, and a publication at another position is untouched.
    #[tokio::test]
    async fn racing_publications_at_one_position_converge_on_the_first_published() {
        let db = Uuid::from_u128(1);
        let (below, left, right) = ((6, [1; 32]), (10, [2; 32]), (10, [3; 32]));
        for (first, second) in [(left, right), (right, left)] {
            let store = rtdb_unit_store::memory::units();
            let records = CollectionRecords::new(&store);
            records.write_root_register(db, 5, [below], None).await.unwrap();
            for root in [left, right] {
                assert_eq!(records.stage_boundary(db, WriterEpoch(5), root).await.unwrap().map(|staged| staged.root()), Some(root));
            }
            assert_eq!(records.observe_boundary(db, WriterEpoch(5), test_seal(first), true).await.unwrap(), Some(first));
            for _ in 0..2 {
                assert_eq!(records.observe_boundary(db, WriterEpoch(5), test_seal(second), true).await.unwrap(), Some(first), "the loser continues the published root");
                assert_eq!(records.observe_boundary(db, WriterEpoch(5), test_seal(first), true).await.unwrap(), Some(first));
            }
            let register = records.read_root_register(db).await.unwrap().unwrap();
            assert_eq!(register.root_published().collect::<Vec<_>>(), vec![below, first]);
            assert!(register.protected().any(|root| *root == second), "an erase job still finds the loser's files");

            let parked = (15, [4; 32]);
            let selected = records.register_writer_roots(db, WriterEpoch(5), &WriterRoots::fixture(&logged(first), Some(first), Some(parked), &BTreeSet::from([first.0]))).await.unwrap().0;
            assert_eq!(selected, Some(first));
            let key = CollectionKey::RootRegister { database: db }.encode().unwrap();
            let (bytes, tag) = store.get_tagged(&key).await.unwrap().unwrap();
            let (staged, _) = RootRegister::decode(&bytes).unwrap();
            assert_eq!(staged.root_published().collect::<Vec<_>>(), [first]);
            assert_eq!(staged.pending, [second, parked]);
            assert_eq!(records.observe_boundary(db, WriterEpoch(5), test_seal(second), true).await.unwrap(), Some(first));
            assert_eq!(store.get_tagged(&key).await.unwrap(), Some((bytes, tag)));

            records.write_root_register(db, 5, [parked], None).await.unwrap();
            assert_eq!(records.observe_boundary(db, WriterEpoch(5), test_seal(second), true).await.unwrap(), None);
            let cold = records.read_root_register(db).await.unwrap().unwrap();
            assert_eq!(cold.protected().copied().collect::<Vec<_>>(), [parked]);
            assert!(cold.pending.is_empty());
        }
    }

    #[test]
    fn the_first_writer_can_stage_a_root_but_an_empty_checkpoint_cannot_publish_it() {
        let register = RootRegister::default();
        assert_eq!(register.epoch, 0);
        assert!(register.covered.is_empty());
        assert!(register.pending.is_empty());
        let history = crate::root_history::RootCheckpoint::default().resume(0).unwrap();
        assert_eq!(history, RootHistory::default());
        assert_eq!(history.newest_covered(None), None);

        let root = (0, [1; 32]);
        let (staged, answer) = register.for_writer(1, &history, Some(root), None, &BTreeSet::new());
        assert_eq!(answer, None);
        assert_eq!(staged.pending(), &[root]);
        assert!(staged.publication(root).is_none());
    }

    #[test]
    fn a_delayed_stage_cannot_demote_the_covered_identity() {
        let root = (7, [1; 32]);
        let required = BTreeSet::from([7]);
        let old = RootHistory::default();
        let (staged, _) = RootRegister::default().for_writer(2, &old, None, Some(root), &required);
        let (covered, _) = staged.for_writer(2, &logged(root), Some(root), None, &required);
        assert!(covered.pending().is_empty());
        assert_eq!(covered.for_writer(2, &old, Some(root), Some(root), &required), (covered, Some(root)));
    }

    #[test]
    fn restored_register_reprojects_after_partial_collection_and_a_lost_reply() {
        let (old, basis, pending) = ((1, [1; 32]), (4, [2; 32]), (7, [3; 32]));
        let mut history = logged(old);
        history.publish(5, basis).unwrap();
        history.cover(6, 5, basis).unwrap();
        history.publish(8, pending).unwrap();
        let required = BTreeSet::from([1, 4]);
        let checkpoint = history.checkpoint(8, &required);
        let (before, winner) = RootRegister::default().for_writer(2, &history, Some(pending), None, &required);
        assert_eq!(winner, None);
        assert_eq!(before.pending(), &[pending]);
        let (restored, _) = RootRegister::decode(&before.encode(WriteId::fresh(rtdb_effects::system::entropy().as_ref()).unwrap()).unwrap()).unwrap();
        let mut resumed = checkpoint.resume(8).unwrap();
        restored.resume_seals(&mut resumed);
        assert_eq!(restored.covered, resumed.projection(8, &required).into_iter().map(CoveredRoot::recorded).collect::<Vec<_>>());
        assert!(!resumed.covers(pending));
        resumed.cover(10, 8, pending).unwrap();
        history.cover(10, 8, pending).unwrap();
        let remaining = BTreeSet::from([4]);
        let (after, selected) = restored.for_writer(3, &resumed, Some(pending), None, &remaining);
        assert_eq!(selected, Some(pending));
        let replay = history.checkpoint(10, &remaining).resume(10).unwrap();
        assert_eq!(after.covered, replay.projection(10, &remaining).into_iter().map(CoveredRoot::recorded).collect::<Vec<_>>());
        assert_eq!(after.root_published().collect::<Vec<_>>(), [basis, pending]);
        assert_eq!(after.for_writer(3, &resumed, Some(pending), None, &remaining).0, after);
        let mut withheld = checkpoint.resume(8).unwrap();
        after.resume_seals(&mut withheld);
        assert!(!withheld.covers(pending));
        assert_eq!(after.for_writer(4, &withheld, Some(pending), None, &remaining).1, None);
    }

    #[tokio::test]
    async fn repeated_writer_requests_store_one_pending_order_and_keep_the_write_tag() {
        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(1);
        let key = CollectionKey::RootRegister { database: db }.encode().unwrap();
        let (newest, staged, rival) = ((7, [1; 32]), (9, [2; 32]), (9, [3; 32]));
        let required = BTreeSet::from([9]);
        let history = RootHistory::default();
        let project = async || records.register_writer_roots(db, WriterEpoch(2), &WriterRoots::fixture(&history, Some(newest), Some(staged), &required)).await.unwrap().0;
        assert_eq!(project().await, None);
        let (bytes, tag) = store.get_tagged(&key).await.unwrap().unwrap();
        assert_eq!(RootRegister::decode(&bytes).unwrap().0.pending(), &[newest, staged]);
        assert_eq!(project().await, None);
        assert_eq!(store.get_tagged(&key).await.unwrap(), Some((bytes, tag)));
        let swapped = RootRegister::default().for_writer(2, &history, Some(staged), Some(newest), &required).0;
        assert_eq!(swapped.pending(), &[newest, staged], "the order of the uploads is not stored");

        assert_eq!(records.stage_boundary(db, WriterEpoch(2), rival).await.unwrap().map(|staged| staged.root()), Some(rival));
        assert_eq!(records.observe_boundary(db, WriterEpoch(2), test_seal(staged), true).await.unwrap(), Some(staged));
        assert_eq!(project().await, None);
        let current = records.read_root_register(db).await.unwrap().unwrap();
        assert_eq!(current.pending(), &[newest, rival]);
        let (successor, answer) = current.for_writer(3, &history, Some(rival), None, &required);
        assert_eq!(answer, Some(staged));
        assert_eq!(successor.pending(), &[rival]);
    }

    #[tokio::test]
    async fn hot_replacement_reselects_the_boundary_winner_and_pending_files_after_a_tag_conflict() {
        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(1);
        let key = CollectionKey::RootRegister { database: db }.encode().unwrap();
        let (prior, proposed, rival, staged) = ((3, [1; 32]), (9, [2; 32]), (9, [3; 32]), (9, [4; 32]));
        let required = BTreeSet::from([3, 9]);
        let newest = Some(proposed);
        assert!(records.stage_boundary(db, WriterEpoch(2), proposed).await.unwrap().is_some());
        let (before, tag) = store.get_tagged(&key).await.unwrap().unwrap();
        let (stale, selected) = RootRegister::decode(&before).unwrap().0.for_writer(2, &logged(proposed), newest, None, &required);
        assert_eq!(selected, Some(proposed));
        for root in [prior, rival] {
            assert!(records.stage_boundary(db, WriterEpoch(2), root).await.unwrap().is_some());
            assert!(records.observe_boundary(db, WriterEpoch(2), test_seal(root), true).await.unwrap().is_some());
        }
        assert!(records.stage_boundary(db, WriterEpoch(2), staged).await.unwrap().is_some());
        assert_eq!(store.replace(&key, &tag, stale.encode(WriteId::fresh(rtdb_effects::system::entropy().as_ref()).unwrap()).unwrap()).await.unwrap(), ReplaceOutcome::Conflict);

        let selected = records.register_writer_roots(db, WriterEpoch(2), &WriterRoots::fixture(&logged(proposed), newest, None, &required)).await.unwrap().0;
        assert_eq!(selected, Some(rival));
        let current = records.read_root_register(db).await.unwrap().unwrap();
        assert_eq!(current.root_published().collect::<Vec<_>>(), [prior, rival]);
        assert_eq!(current.pending, [proposed, staged]);
        let mut replayed = logged(proposed);
        current.resume_seals(&mut replayed);
        assert!(replayed.covers(rival));
        assert!(!replayed.covers(proposed));
        assert_eq!(current.for_writer(2, &replayed, newest, None, &required).0, current);
        assert_eq!(records.observe_boundary(db, WriterEpoch(2), test_seal(proposed), true).await.unwrap(), Some(rival));

        let later = (11, [5; 32]);
        let next = Some(later);
        records.register_writer_roots(db, WriterEpoch(3), &WriterRoots::fixture(&RootHistory::default(), Some(proposed), Some(later), &required)).await.unwrap();
        let takeover = records.read_root_register(db).await.unwrap().unwrap();
        assert_eq!(takeover.root_published().collect::<Vec<_>>(), [prior, rival]);
        assert_eq!(takeover.pending, [proposed, later]);
        assert_eq!(records.register_writer_roots(db, WriterEpoch(2), &WriterRoots::fixture(&logged(proposed), newest, None, &required)).await.unwrap_err().code, crate::errors::WRITER_FENCED);
        assert_eq!(records.register_writer_roots(db, WriterEpoch(3), &WriterRoots::fixture(&logged(later), next, None, &BTreeSet::from([9]))).await.unwrap().0, Some(later));
        let after = records.read_root_register(db).await.unwrap().unwrap();
        assert_eq!(after.root_published().collect::<Vec<_>>(), [rival, later]);
        assert!(!after.protected().any(|root| *root == prior));
    }

    #[tokio::test]
    async fn a_sealed_winner_excludes_the_hot_rival_before_and_after_replay() {
        let (a, b) = ((7, [1; 32]), (7, [2; 32]));
        let store = rtdb_unit_store::memory::units();
        let db = Uuid::from_u128(1);
        let records = CollectionRecords::new(&store);
        records.stage_boundary(db, WriterEpoch(2), a).await.unwrap();
        assert_eq!(records.observe_boundary(db, WriterEpoch(2), test_seal(a), true).await.unwrap(), Some(a));
        let installed = records.read_root_register(db).await.unwrap().unwrap();
        let mut hot = RootHistory::default();
        hot.publish(10, b).unwrap();
        hot.cover(12, 10, b).unwrap();
        let mut before = RootHistory::default();
        installed.resume_seals(&mut before);
        before.publish(10, b).unwrap();
        before.cover(12, 10, b).unwrap();
        let mut takeover = hot.clone();
        installed.resume_seals(&mut takeover);
        assert_eq!(before, takeover);
        assert!(takeover.covers(a));
        assert!(!takeover.covers(b));
        let restored = takeover.checkpoint(12, &BTreeSet::new()).resume(12).unwrap();
        assert_eq!(restored, takeover);

        let other = Uuid::from_u128(2);
        let required = BTreeSet::from([7]);
        records.stage_boundary(other, WriterEpoch(2), a).await.unwrap();
        assert_eq!(records.register_writer_roots(other, WriterEpoch(2), &WriterRoots::fixture(&hot, Some(b), None, &required)).await.unwrap().0, Some(b));
        assert_eq!(records.observe_boundary(other, WriterEpoch(2), test_seal(a), true).await.unwrap(), Some(b));
        let late = records.read_root_register(other).await.unwrap().unwrap();
        late.resume_seals(&mut hot);
        assert!(hot.covers(b));
        assert!(!hot.covers(a));
        assert_eq!(late.root_published().collect::<Vec<_>>(), [b]);
    }

    #[test]
    fn register_forgets_control_times_while_history_keeps_their_visibility() {
        let root = (0, [1; 32]);
        let birth = RootHistory::imported_birth(root.1);
        let early = logged(root);
        let mut late = RootHistory::default();
        late.publish(8, root).unwrap();
        late.cover(9, 8, root).unwrap();
        let required = BTreeSet::new();
        assert_ne!(birth.checkpoint(0, &required), early.checkpoint(0, &required));
        assert_ne!(early.checkpoint(2, &required), late.checkpoint(2, &required));

        let write = WriteId::fresh(rtdb_effects::system::entropy().as_ref()).unwrap();
        let project = |history: &RootHistory| {
            let (book, reply) = RootRegister::default().for_writer(2, history, Some(root), None, &required);
            assert_eq!(reply, Some(root));
            book.encode(write).unwrap()
        };
        let encoded = project(&birth);
        assert_eq!(project(&early), encoded);
        assert_eq!(project(&late), encoded);
        let (held, _) = RootRegister::decode(&encoded).unwrap();
        assert!(held.published_image(root, &[2; 32]).is_some());
        assert!(held.holds(root) && held.root_published().next().is_none(), "the birth catalog is kept and is no root of its own");
        let mut sealed = late.clone();
        sealed.resume_seal(test_seal(root));
        let installed = project(&sealed);
        assert_ne!(installed, encoded);
        let (strict, _) = RootRegister::decode(&installed).unwrap();
        assert!(strict.published_image(root, &root.1).is_some());
        assert_eq!(strict.root_published().collect::<Vec<_>>(), [root], "a sealed root names an object wherever it lies");
        assert!(strict.published_image(root, &[2; 32]).is_none());
    }

    #[test]
    fn compact_register_refuses_impossible_positions_and_missing_evidence() {
        use register::{ImageConstraint, RegisteredEntry};
        let entry = |at, evidence| RootRegister {
            covered: vec![RegisteredEntry { root: (at, [1; 32]), evidence }],
            ..RootRegister::default()
        };
        let write = WriteId::fresh(rtdb_effects::system::entropy().as_ref()).unwrap();
        let catalog = ImageConstraint::Catalog;
        let seal = ImageConstraint::Seal { object: [9; 32] };
        let last = entry(u64::MAX - 2, catalog).encode(write).unwrap();
        assert!(entry(u64::MAX - 1, catalog).encode(write).is_err());
        assert!(entry(u64::MAX - 1, seal).encode(write).is_ok());
        assert!(entry(u64::MAX, seal).encode(write).is_err());
        assert!(entry(2, ImageConstraint::Seal { object: crate::root_history::coverage::NO_ROOT }).encode(write).is_err());
        let refusal = |bytes: &[u8]| RootRegister::decode(bytes).unwrap_err().code;
        // The evidence tag follows the format, write, epoch, count and root.
        let mut unknown = last.to_vec();
        assert_eq!(std::mem::replace(&mut unknown[73], 2), 0);
        assert_eq!(refusal(&unknown), crate::errors::ROOT_REGISTRY);
        let mut longer = last.to_vec();
        longer.push(0);
        assert_eq!(refusal(&longer), crate::errors::ROOT_REGISTRY);
        for end in 1..last.len() {
            assert_eq!(refusal(&last[..end]), crate::errors::ROOT_REGISTRY);
        }
        let mut nil = last.to_vec();
        nil[1..17].fill(0);
        assert_eq!(refusal(&nil), crate::errors::ROOT_REGISTRY);
        let mut older = last.to_vec();
        older[0] = codec::FORMAT - 1;
        assert_eq!(refusal(&older), crate::errors::ROOT_REGISTRY_FORMAT);
    }

    #[test]
    fn writer_merges_register_and_replay_and_consumes_each_request_once() {
        let (newest, staged, floor, tip) = ((3, [1; 32]), (7, [2; 32]), (12, [3; 32]), (16, [4; 32]));
        let mut history = RootHistory::default();
        for root in [newest, staged, floor, tip] {
            history.publish(root.0 + 1, root).unwrap();
            history.cover(root.0 + 2, root.0 + 1, root).unwrap();
        }
        let checkpoint = history.checkpoint(18, &BTreeSet::from([3, 7, 12]));
        let installed = CoveredRoot { root: (3, [5; 32]), evidence: Coverage::Seal { object: [6; 32] } };
        let earlier = CoveredRoot { root: (7, [7; 32]), evidence: Coverage::Log { publication: 9, covered: 10 } };
        let highest = test_seal((21, [8; 32]));
        let prior = RootRegister {
            epoch: 2,
            covered: vec![installed.recorded(), earlier.recorded(), highest.recorded()],
            pending: vec![newest, (3, [9; 32])],
        };
        prior.validate().unwrap();
        let required = BTreeSet::from([12]);
        for epoch in [2, 3] {
            let (book, reply) = prior.for_writer(epoch, &history, Some(newest), Some(staged), &required);
            assert_eq!(reply, Some(installed.root));
            let published = book.root_published().collect::<Vec<_>>();
            if epoch == 2 {
                assert_eq!(published, [installed.root, earlier.root, floor, highest.root]);
                assert_eq!(book.pending(), &[newest, staged]);
            } else {
                assert_eq!(published, [installed.root, staged, floor, highest.root]);
                assert_eq!(book.pending(), &[newest]);
            }
            let bytes = book.encode(WriteId::fresh(rtdb_effects::system::entropy().as_ref()).unwrap()).unwrap();
            let (installed_book, _) = RootRegister::decode(&bytes).unwrap();
            let mut restored = checkpoint.resume(18).unwrap();
            installed_book.resume_seals(&mut restored);
            assert!(restored.covers(installed.root));
            assert!(!restored.covers(newest));
            assert_eq!(installed_book.for_writer(epoch, &restored, Some(newest), Some(staged), &required), (book, reply));
        }
    }

    #[test]
    fn only_installed_objects_distinguish_valid_registers_on_recovery() {
        let winner = (7, [1; 32]);
        let rival = (7, [2; 32]);
        let other = (4, [3; 32]);
        let older = test_seal((2, [4; 32])).recorded();
        let seal = CoveredRoot { root: winner, evidence: Coverage::Seal { object: [5; 32] } }.recorded();
        let first = RootRegister {
            epoch: 5,
            covered: vec![
                CoveredRoot { root: (0, [7; 32]), evidence: Coverage::ImportedBirth }.recorded(),
                older,
                CoveredRoot { root: (4, [6; 32]), evidence: Coverage::Log { publication: 8, covered: 9 } }.recorded(),
                seal,
            ],
            pending: vec![rival],
        };
        let mut second = RootRegister { epoch: 6, covered: vec![older, seal], ..RootRegister::default() };
        let restore = |register: &RootRegister, prior: &RootHistory| {
            register.validate().unwrap();
            let mut next = prior.clone();
            register.resume_seals(&mut next);
            let once = next.clone();
            register.resume_seals(&mut next);
            assert_eq!(next, once);
            next
        };
        let empty = RootHistory::default();
        let basis = restore(&first, &empty);
        assert_eq!(basis, restore(&second, &empty));
        assert!(basis.covers(winner) && basis.covers(older.root));
        assert!(!basis.covers(rival) && !basis.covers((4, [6; 32])) && !basis.covers((0, [7; 32])));
        let mut hot = RootHistory::default();
        hot.publish(10, other).unwrap();
        hot.cover(11, 10, other).unwrap();
        hot.publish(12, rival).unwrap();
        hot.cover(13, 12, rival).unwrap();
        let mut landed = restore(&first, &hot);
        assert_eq!(landed, restore(&second, &hot));
        assert!(landed.covers(other) && landed.covers(winner) && !landed.covers(rival));
        landed.cover(14, 12, rival).unwrap();
        assert_eq!(landed, restore(&first, &hot));
        second.covered[1].evidence = register::ImageConstraint::Seal { object: [9; 32] };
        assert_ne!(basis, restore(&second, &empty));
        assert_ne!(landed, restore(&second, &hot));
    }

    #[test]
    fn a_matching_catalog_retry_cannot_replace_the_installed_object() {
        let root = (7, [1; 32]);
        let first = CoveredRoot { root, evidence: Coverage::Seal { object: [2; 32] } };
        let twin = CoveredRoot { root, evidence: Coverage::Seal { object: [3; 32] } };
        let mut register = RootRegister::default();
        assert_eq!(register.stage(1, root), Some(root));
        assert!(register.published_image(root, &[2; 32]).is_none());
        assert_eq!(register.boundary(1, first, true), Some(root));
        let installed = register.clone();
        assert_eq!(register.stage(1, root), Some(root));
        assert_eq!(register.boundary(1, twin, true), Some(root));
        assert_eq!(register, installed);
        assert!(register.published_image(root, &[2; 32]).is_some());
        assert!(register.published_image(root, &[3; 32]).is_none());
        assert!(!register.permits(0));
    }

    #[test]
    fn boundary_retry_distinguishes_the_incumbent_a_staged_loser_and_a_newer_cut() {
        let (a, b, later) = ((7, [1; 32]), (7, [2; 32]), (9, [3; 32]));
        let mut register = RootRegister { epoch: 5, pending: vec![a, b], ..RootRegister::default() };
        assert_eq!(register.boundary(5, test_seal(a), true), Some(a));
        assert_eq!(register.pending(), &[b]);
        let won = register.clone();
        assert_eq!(register.boundary(5, test_seal(a), true), Some(a));
        assert_eq!(register, won);
        assert_eq!(register.boundary(5, test_seal(b), true), Some(a));
        assert_eq!(register, won);
        assert_eq!(register.boundary(6, test_seal(b), true), None);
        assert_eq!(register, won);
        register.covered.push(test_seal(later).recorded());
        let advanced = register.clone();
        assert_eq!(register.boundary(5, test_seal(a), true), None);
        assert_eq!(register, advanced);
        register.covered.reverse();
        assert_eq!(register.validate().unwrap_err().code, crate::errors::ROOT_REGISTRY);
    }

    #[tokio::test]
    async fn delayed_writerless_promotion_cannot_revive_an_unprotected_catalog() {
        let store = rtdb_unit_store::memory::units();
        let db = Uuid::from_u128(1);
        let records = CollectionRecords::new(&store);
        let (root, parked) = ((3, [1; 32]), (11, [2; 32]));
        assert!(records.stage_boundary(db, WriterEpoch(2), root).await.unwrap().is_some());
        records.register_writer_roots(db, WriterEpoch(2), &WriterRoots::fixture(&RootHistory::default(), None, None, &BTreeSet::new())).await.unwrap();
        assert_eq!(records.observe_boundary(db, WriterEpoch(2), test_seal(root), true).await.unwrap(), None);
        assert!(records.stage_boundary(db, WriterEpoch(2), root).await.unwrap().is_some());
        records.write_root_register(db, 2, [parked], None).await.unwrap();
        assert_eq!(records.stage_boundary(db, WriterEpoch(2), root).await.unwrap(), None);
        assert_eq!(records.observe_boundary(db, WriterEpoch(2), test_seal(root), true).await.unwrap(), None);
        let current = records.read_root_register(db).await.unwrap().unwrap();
        assert_eq!(current.root_published().collect::<Vec<_>>(), [parked]);
        assert!(current.pending.is_empty());
    }

    #[tokio::test]
    async fn an_open_cannot_hold_again_a_root_the_register_released() {
        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(1);
        let key = CollectionKey::RootRegister { database: db }.encode().unwrap();
        let (published, staged, rival) = ((3, [1; 32]), (7, [2; 32]), (7, [3; 32]));
        let required = BTreeSet::new();
        let history = logged(published);
        let edit = async |epoch, history: &RootHistory, newest, staging| records.register_writer_roots(
            db, WriterEpoch(epoch), &WriterRoots::fixture(history, Some(newest), staging, &required),
        ).await;
        edit(1, &history, published, Some(staged)).await.unwrap();
        let held = records.read_root_register(db).await.unwrap().unwrap();
        assert!([published, staged, (2, [9; 32])].into_iter().all(|root| held.supplies(root)));
        assert!(!held.supplies(rival), "another catalog at a pending cut is not the held one");

        edit(1, &history, published, None).await.unwrap();
        let released = store.get_tagged(&key).await.unwrap().unwrap();
        assert!(!records.read_root_register(db).await.unwrap().unwrap().supplies(staged));
        assert_eq!(edit(2, &history, staged, None).await.unwrap_err().code, crate::errors::ROOT_RELEASED);
        assert_eq!(store.get_tagged(&key).await.unwrap().unwrap(), released, "a refused open writes nothing");
        edit(2, &history, published, None).await.unwrap();

        let later = (9, [4; 32]);
        edit(2, &logged(later), later, None).await.unwrap();
        let superseded = records.read_root_register(db).await.unwrap().unwrap();
        assert!(superseded.supplies(published) && !superseded.holds(published), "a later cut is published and the older root is released");
        assert_eq!(edit(3, &RootHistory::default(), published, None).await.unwrap_err().code, crate::errors::ROOT_RELEASED);
        assert_eq!(records.read_root_register(db).await.unwrap().unwrap(), superseded);
    }

    #[tokio::test]
    async fn a_withheld_open_keeps_the_latest_winner_even_off_the_boundary_set() {
        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(1);
        let (old, pending, replacement) = ((7, [1; 32]), (8, [2; 32]), (10, [3; 32]));
        let required = BTreeSet::new();
        assert!(records.observe_boundary(db, WriterEpoch(1), test_seal(old), false).await.unwrap().is_some());
        assert!(records.stage_boundary(db, WriterEpoch(1), pending).await.unwrap().is_some());
        let opened = Some(pending);
        assert_eq!(records.register_writer_roots(db, WriterEpoch(2), &WriterRoots::fixture(&RootHistory::default(), opened, Some(replacement), &required)).await.unwrap().0, None);
        let current = records.read_root_register(db).await.unwrap().unwrap();
        assert_eq!(current.root_published().collect::<Vec<_>>(), [old]);
        assert_eq!(current.pending, [pending, replacement]);
        records.register_writer_roots(db, WriterEpoch(2), &WriterRoots::fixture(&logged(replacement), Some(replacement), None, &required)).await.unwrap();
        assert_eq!(records.read_root_register(db).await.unwrap().unwrap().root_published().collect::<Vec<_>>(), [replacement]);
    }

    /// A takeover whose replay lacks the newest covered root, and a park below it, would let the root go that an
    /// earlier trim rests on. Both are refused with the stored bytes untouched, and the replay that holds the root lands.
    #[tokio::test]
    async fn an_edit_that_lowers_the_newest_covered_cut_is_refused_and_leaves_the_register() {
        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(1);
        let key = CollectionKey::RootRegister { database: db }.encode().unwrap();
        let (older, newest) = ((4, [1; 32]), (7, [2; 32]));
        let required = BTreeSet::new();
        let mut history = logged(older);
        history.publish(8, newest).unwrap();
        history.cover(9, 8, newest).unwrap();
        let open = async |epoch, history: &RootHistory| records.register_writer_roots(
            db, WriterEpoch(epoch), &WriterRoots::fixture(history, None, None, &required),
        ).await;
        open(2, &history).await.unwrap();
        let stored = store.get_tagged(&key).await.unwrap().unwrap();

        for short in [RootHistory::default(), logged(older)] {
            let refused = open(3, &short).await.unwrap_err();
            assert_eq!(refused.code, crate::errors::ROOT_REGRESSED);
            assert_eq!(store.get_tagged(&key).await.unwrap().unwrap(), stored);
        }
        open(2, &RootHistory::default()).await.unwrap();
        assert_eq!(store.get_tagged(&key).await.unwrap().unwrap(), stored, "the same epoch keeps its own entries");
        let parked = records.edit_roots(db, 3, RootEdit::Park(test_seal(older))).await.unwrap_err();
        assert_eq!(parked.code, crate::errors::ROOT_REGRESSED);
        let admit = async |db, epoch, at| records.admit_park(db, WriterEpoch(epoch), at).await;
        assert_eq!(admit(db, 3, older.0).await.unwrap_err().code, crate::errors::ROOT_REGRESSED);
        assert_eq!(admit(db, 1, newest.0).await.unwrap_err().code, crate::errors::WRITER_FENCED);
        assert!(admit(db, 3, newest.0).await.unwrap().belongs_to(3));
        assert!(!admit(db, 3, newest.0 + 1).await.unwrap().belongs_to(4));
        admit(Uuid::from_u128(2), 1, 0).await.unwrap();
        assert_eq!(store.get_tagged(&key).await.unwrap().unwrap(), stored);

        open(3, &history).await.unwrap();
        let held = records.read_root_register(db).await.unwrap().unwrap();
        assert_eq!((held.epoch, held.root_published().collect::<Vec<_>>()), (3, vec![newest]));
        records.edit_roots(db, 4, RootEdit::Park(test_seal(newest))).await.unwrap();
        assert!(records.registered_root(db, newest.0, newest.1).await.unwrap());
    }

    #[test]
    fn a_failed_root_read_preserves_uncertainty_until_an_exact_readback() {
        use readback::{Resume, resume};
        let mut creates = CreateDoubt::none();
        assert!(!creates.unknown_on_read_error(false));
        assert!(creates.unknown_on_read_error(true));
        for _ in 1..CREATES {
            let prior = readback::settle(None, b"sent", None);
            assert!(matches!(resume(Some((prior, 7)), creates.read(false, true)), Resume::Decide));
            assert!(creates.unknown_on_read_error(false));
        }
        assert!(matches!(resume(Some((TaggedSettlement::Superseded, 7)), creates.read(false, true)), Resume::Exhausted));
        let standing = readback::settle(Some(b"old"), b"sent", Some(b"old"));
        assert!(matches!(resume(Some((standing, 7)), creates.read(true, false)), Resume::InFlight));
        let own = readback::settle(Some(b"old"), b"sent", Some(b"sent"));
        assert!(matches!(resume(Some((own, 7)), creates.read(true, false)), Resume::Landed(7)));
        assert!(!creates.unknown_on_read_error(false));
    }

    #[tokio::test]
    async fn an_edit_whose_creates_go_unanswered_ends_unknown_and_leaves_the_next_caller_able_to_go_on() {
        let units = rtdb_unit_store::memory::MemoryUnits::new();
        let probe = rtdb_blob::probe::Probe::new();
        let store = units.reader(|inner| probe.decorate(inner));
        let records = CollectionRecords::new(&store);
        let (db, root) = (Uuid::from_u128(1), (4, [1; 32]));
        probe.stop_writes_after(0);
        let ended = records.edit_roots(db, 3, RootEdit::Park(test_seal(root))).await.unwrap_err();
        assert_eq!(ended.code, rtdb_store::errors::OUTCOME_UNKNOWN);
        assert_eq!(probe.failures(), u64::from(CREATES));
        assert!(records.read_root_register(db).await.unwrap().is_none());

        probe.resume_writes();
        records.edit_roots(db, 3, RootEdit::Park(test_seal(root))).await.unwrap();
        assert!(records.registered_root(db, root.0, root.1).await.unwrap());
    }

    #[tokio::test]
    async fn a_malformed_inventory_cannot_nominate_a_winner_or_supply_a_cas_predecessor() {
        let db = Uuid::from_u128(1);
        let (a, b) = ((11, [1; 32]), (11, [2; 32]));
        for (live, pending) in [
            (vec![a, b], vec![]), (vec![a], vec![a]), (vec![a, a], vec![]), (vec![a], vec![b, b]),
        ] {
            let store = rtdb_unit_store::memory::units();
            let records = CollectionRecords::new(&store);
            let key = CollectionKey::RootRegister { database: db }.encode().unwrap();
            let register = RootRegister {
                epoch: 3, covered: live.into_iter().map(|root| test_seal(root).recorded()).collect(), pending,
            };
            let bytes = Bytes::from(register.to_bytes(WriteId::fresh(rtdb_effects::system::entropy().as_ref()).unwrap().as_uuid().as_bytes()));
            let CreateOutcome::Created(tag) = store.create(&key, bytes.clone()).await.unwrap() else { panic!("fresh store") };
            assert_eq!(records.read_root_register(db).await.unwrap_err().code, crate::errors::ROOT_REGISTRY);
            assert_eq!(records.observe_boundary(db, WriterEpoch(3), test_seal(b), true).await.unwrap_err().code, crate::errors::ROOT_REGISTRY);
            assert_eq!(store.get_tagged(&key).await.unwrap(), Some((bytes, tag)));
        }
    }

    #[test]
    fn register_validation_keeps_every_pending_catalog_byte_and_the_physical_position() {
        let root = (u64::MAX - 1, [0; 32]);
        let mut register = RootRegister {
            covered: vec![CoveredRoot { root, evidence: Coverage::Seal { object: [9; 32] } }.recorded()],
            pending: vec![(0, root.1)],
            ..RootRegister::default()
        };
        for i in (0..32).rev() {
            let mut other = root;
            other.1[i] = 1;
            register.pending.push(other);
        }
        let write = WriteId::fresh(rtdb_effects::system::entropy().as_ref()).unwrap();
        let encoded = register.encode(write).unwrap();
        assert_eq!(encoded.len(), 1 + 16 + 8 + (8 + 73) + (8 + 33 * 40));
        assert_eq!(RootRegister::decode(&encoded).unwrap(), (register.clone(), write));
        assert_eq!(register.encode(write).unwrap(), encoded);
        register.pending.push(root);
        assert!(register.encode(write).is_err());
        let first = register.pending[0];
        *register.pending.last_mut().unwrap() = first;
        assert!(register.encode(write).is_err());
    }

    #[tokio::test]
    async fn a_delayed_edit_cannot_land_on_an_equal_register_with_content_derived_tags() {
        let leaf = rtdb_blob::memory::MemoryBlobStore::content_tagged("root-register-aba");
        let store = rtdb_unit_store::memory::units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings());
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(1);
        let (root, upload) = ((5, [1; 32]), (8, [2; 32]));
        let key = CollectionKey::RootRegister { database: db }.encode().unwrap();
        records.write_root_register(db, 2, [root], None).await.unwrap();
        let (settled, settled_tag) = store.get_tagged(&key).await.unwrap().unwrap();
        records.write_root_register(db, 2, [root], Some(upload)).await.unwrap();
        let (held, held_tag) = store.get_tagged(&key).await.unwrap().unwrap();
        let delayed = RootRegister::decode(&settled).unwrap().0.encode(WriteId::fresh(rtdb_effects::system::entropy().as_ref()).unwrap()).unwrap();

        records.write_root_register(db, 2, [root], None).await.unwrap();
        let (again_settled, again_settled_tag) = store.get_tagged(&key).await.unwrap().unwrap();
        assert_eq!(RootRegister::decode(&again_settled).unwrap().0, RootRegister::decode(&settled).unwrap().0);
        assert_ne!((again_settled, again_settled_tag), (settled, settled_tag));

        records.write_root_register(db, 2, [root], Some(upload)).await.unwrap();
        let (reheld, reheld_tag) = store.get_tagged(&key).await.unwrap().unwrap();
        assert_eq!(RootRegister::decode(&reheld).unwrap().0, RootRegister::decode(&held).unwrap().0);
        assert_ne!(reheld_tag, held_tag, "an equal register is stored under fresh bytes");
        assert_eq!(store.replace(&key, &held_tag, delayed).await.unwrap(), ReplaceOutcome::Conflict);
        let current = records.read_root_register(db).await.unwrap().unwrap();
        assert_eq!(current.protected().copied().collect::<Vec<_>>(), [root, upload], "the second hold still protects the upload");
    }

    #[test]
    fn root_write_settles_by_its_own_bytes_never_by_an_equal_register() {
        let register = RootRegister { epoch: 2, pending: vec![(5, [1; 32])], ..RootRegister::default() };
        let observe = |write| ObservedRoot {
            bytes: register.encode(write).unwrap(), register: register.clone(), tag: Tag(format!("{write}")), write,
        };
        let predecessor = observe(WriteId::fresh(rtdb_effects::system::entropy().as_ref()).unwrap());
        let Ok(edited) = register.clone().edited(2, RootEdit::Install(&register)) else { panic!("the register is of this epoch") };
        let write = RootWrite::schedule(rtdb_effects::system::entropy().as_ref(), &edited, Some(&predecessor)).unwrap();
        let (stored, identity) = RootRegister::decode(&write.bytes).unwrap();
        assert_ne!(identity, predecessor.write);
        assert_eq!(stored, register);
        assert_eq!(write.settle(Some(&observe(identity))), TaggedSettlement::Landed);
        let mut rival = observe(identity);
        rival.register.epoch += 1;
        rival.bytes = rival.register.encode(identity).unwrap();
        assert_eq!(write.settle(Some(&rival)), TaggedSettlement::Superseded, "another register is not this proposal");
        assert_eq!(write.settle(Some(&predecessor)), TaggedSettlement::Resend);
        assert_eq!(write.settle(Some(&observe(WriteId::fresh(rtdb_effects::system::entropy().as_ref()).unwrap()))), TaggedSettlement::Superseded, "an equal register from another write");
        assert_eq!(write.settle(None), TaggedSettlement::Superseded);
        let create = RootWrite::schedule(rtdb_effects::system::entropy().as_ref(), &edited, None).unwrap();
        assert!(create.predecessor.is_none());
        assert_eq!(create.settle(None), TaggedSettlement::Superseded, "a deletable register's absence proves nothing");
    }

    #[tokio::test]
    async fn root_register_refuses_stale_writer_epoch_and_unknown_format() {
        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(1);
        records.write_root_register(db, 5, [(10, [1; 32])], Some((12, [2; 32]))).await.unwrap();
        let current = records.read_root_register(db).await.unwrap().unwrap();
        assert_eq!(current.epoch, 5);
        assert_eq!(current.root_published().collect::<Vec<_>>(), vec![(10, [1; 32])]);

        let fenced = records.write_root_register(db, 4, [(8, [3; 32])], None).await.unwrap_err();
        assert_eq!((fenced.category(), fenced.code.name), (AnomalyCategory::Conflict, crate::errors::WRITER_FENCED.name));

        let key = CollectionKey::RootRegister { database: db }.encode().unwrap();
        let bad = &[99];
        let (_, tag) = store.get_tagged(&key).await.unwrap().unwrap();
        assert!(matches!(store.replace(&key, &tag, Bytes::from_static(bad)).await.unwrap(), ReplaceOutcome::Replaced(_)));
        let refused = records.read_root_register(db).await.unwrap_err();
        assert_eq!((refused.category(), refused.code.name), (AnomalyCategory::Unsupported, "rtdb/root-registry-format"));
    }

    #[tokio::test]
    async fn only_an_accepted_boundary_takeover_changes_the_register() {
        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(1);
        let (older, boundary, later) = ((6, [1; 32]), (8, [2; 32]), (10, [3; 32]));
        assert_eq!(records.stage_boundary(db, WriterEpoch(1), boundary).await.unwrap().map(|staged| staged.root()), Some(boundary));
        assert_eq!(records.observe_boundary(db, WriterEpoch(2), test_seal(boundary), true).await.unwrap(), None);
        assert_eq!(records.registered_epoch(db).await.unwrap(), 1);
        assert!(records.registered_root(db, boundary.0, boundary.1).await.unwrap());
        assert!(!records.has_published_root(db).await.unwrap());
        assert_eq!(records.observe_boundary(db, WriterEpoch(1), test_seal(boundary), true).await.unwrap(), Some(boundary));
        assert_eq!(records.stage_boundary(db, WriterEpoch(2), older).await.unwrap(), None);
        assert_eq!(records.registered_epoch(db).await.unwrap(), 1);
        assert_eq!(records.stage_boundary(db, WriterEpoch(2), later).await.unwrap().map(|staged| staged.root()), Some(later));
        assert_eq!(records.observe_boundary(db, WriterEpoch(3), test_seal(later), false).await.unwrap(), Some(later));
        let current = records.read_root_register(db).await.unwrap().unwrap();
        assert_eq!(current.epoch, 3);
        assert_eq!(current.root_published().collect::<Vec<_>>(), [boundary, later]);
    }

    /// SHARD-v2 §2, K11 (unrun): a key a root both drops from one image and adds to another, as a merge re-admits the merged
    /// shard's files at home, is recorded as added and never as retired.
    #[test]
    fn a_record_never_retires_a_key_it_adds() {
        let readmitted = ObjectKey::new("~objects/ab/0000000000000001").unwrap();
        let dropped = ObjectKey::new("~objects/ab/0000000000000002").unwrap();
        let retirement = Retirement::from_keys(7, [9; 32], [readmitted.clone(), dropped.clone()], [readmitted.clone()]).unwrap();
        assert_eq!(retirement.retired_keys(), vec![dropped]);
        assert_eq!(retirement.added_keys(), vec![readmitted.clone()]);
        let seal = UnitSeal { lineage: LineageId([1; 16]), keyring: [2; 16], object: 3 };
        let sealed = retirement.sealed_by([(readmitted, seal), (ObjectKey::new("~objects/ab/0000000000000002").unwrap(), seal)]);
        assert_eq!(sealed.seals.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>(), sealed.retired_keys(), "only a retired object loses its key");
    }

    #[test]
    fn missing_headers_share_one_lazy_lookup_in_record_order_without_hiding_seal_conflicts() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let key = retired_object("retired").into_key();
        let other = retired_object("other").into_key();
        let unknown = retired_object("absent").into_key();
        let seal = |object| UnitSeal { lineage: LineageId([2; 16]), keyring: [3; 16], object };
        let first = Retirement::from_keys(1, [1; 32], [key.clone(), other.clone()], []).unwrap()
            .sealed_by([(key.clone(), seal(8)), (other.clone(), seal(4))]);
        let last = Retirement::from_keys(2, [2; 32], [key.clone()], []).unwrap()
            .sealed_by([(key.clone(), seal(3)), (key.clone(), seal(1))]);
        let seen = AtomicUsize::new(0);
        let lookup = Retirement::seal_lookup([&first, &last].into_iter().inspect(|_| { seen.fetch_add(1, Ordering::Relaxed); }));
        assert_eq!(seen.load(Ordering::Relaxed), 0);
        assert_eq!(lookup(&unknown), None);
        assert_eq!(lookup(&key), Some(seal(3)));
        assert_eq!(lookup(&other), Some(seal(4)));
        assert_eq!(seen.load(Ordering::Relaxed), 2);
        assert!(!last.seals_each_name_once());
        assert_eq!(Retirement::seal_lookup([&last, &first])(&key), Some(seal(8)));
        assert_eq!(Retirement::seal_lookup([])(&key), None);
    }

    #[test]
    fn consuming_a_retirement_moves_the_keys_and_includes_seals_left_by_a_prior_pass() {
        let name = retired_object("retired");
        let seal = UnitSeal { lineage: LineageId([2; 16]), keyring: [3; 16], object: 1 };
        let mut record = Retirement::new(1, [4; 32], BTreeSet::from([name]), BTreeSet::from([retired_object("added")]));
        record.seals.insert((retired_object("successor").into_key(), seal));
        let name_buffer = record.retired.first().unwrap().key().as_str().as_ptr();
        let seal_buffer = record.seals.first().unwrap().0.as_str().as_ptr();
        let (names, seals) = record.into_retired_parts();
        let names: Vec<_> = names.collect();
        let seals: Vec<_> = seals.collect();
        assert_eq!(names, [retired_object("retired").into_key()]);
        assert_eq!(seals, [(retired_object("successor").into_key(), seal)]);
        assert_eq!(names[0].as_str().as_ptr(), name_buffer);
        assert_eq!(seals[0].0.as_str().as_ptr(), seal_buffer);
    }

    #[test]
    fn retirement_validation_and_seals_agree_with_every_key_family_and_reject_crossed_tags() {
        let cases: [(&str, fn(ObjectKey) -> RetiredObject); 6] = [
            ("catalog/a/page", RetiredObject::CatalogPage),
            ("~objects/a/file", RetiredObject::PublishedObject),
            ("db/a/roots/r", RetiredObject::RootObject),
            ("data/d/adapter-seals/a/run", RetiredObject::AdapterEvidence),
            ("data/d/erase-ledger/a/record", RetiredObject::EraseLedger),
            ("data/d/patches/a/row", RetiredObject::ErasurePatch),
        ];
        let seal = UnitSeal { lineage: LineageId([1; 16]), keyring: [2; 16], object: 3 };
        let mut keys = Vec::new();
        for (path, make) in cases {
            let key = ObjectKey::new(path).unwrap();
            let expected = make(key.clone());
            assert_eq!(RetiredObject::from_key(key.clone()).unwrap(), expected);
            for (_, other) in cases {
                let tagged = other(key.clone());
                assert_eq!(tagged.validate().is_ok(), tagged == expected);
            }
            keys.push(key);
        }
        let record = Retirement::from_keys(7, [1; 32], keys.clone(), []).unwrap();
        let expected: BTreeMap<_, _> = keys.iter().filter(|key| rtdb_unit_contract::unit_name::is_unit(key))
            .cloned().map(|key| (key, seal)).collect();
        for path in ["collection/other", "data/d/erase-progress/a/record", "catalog/other", "unknown/x"] {
            keys.push(ObjectKey::new(path).unwrap());
        }
        let record = record.sealed_by(keys.into_iter().map(|key| (key, seal)));
        assert_eq!(record.seals.iter().cloned().collect::<BTreeMap<_, _>>(), expected);
        let lookup = Retirement::seal_lookup([&record]);
        for object in &record.retired {
            assert_eq!(lookup(object.key()), expected.get(object.key()).copied());
        }
        assert_eq!(Retirement::decode(&record.encode().unwrap()).unwrap(), record);
    }

    #[test]
    fn a_reserved_addition_is_refused_even_at_the_end_of_a_large_record() {
        let mut record = Retirement::from_keys(8, [2; 32], [],
            (0..256).map(|seq| ObjectKey::new(format!("catalog/a/{seq:04}")).unwrap())).unwrap();
        assert!(record.adds_nothing_reserved());
        record.reserved.insert(ObjectKey::new("catalog/a/other").unwrap());
        assert!(record.adds_nothing_reserved());
        record.reserved.insert(ObjectKey::new("catalog/a/0255").unwrap());
        assert!(!record.adds_nothing_reserved());
        assert_eq!(Retirement::decode(&record.encode().unwrap()).unwrap_err().code, crate::errors::RETIREMENT_RECORD);
    }

    #[test]
    fn retirement_decode_rejects_reserved_additions_and_plaintext_seals() {
        let added = ObjectKey::new("catalog/ab/0000000000000001").unwrap();
        let mut record = Retirement::from_keys(7, [9; 32], [], [added.clone()]).unwrap();
        record.reserved.insert(added);
        assert!(Retirement::decode(&record.encode().unwrap()).is_err());
        record.reserved.clear();
        let key = CollectionKey::RootRegister { database: Uuid::from_u128(2) }.encode().unwrap();
        let seal = UnitSeal { lineage: LineageId([1; 16]), keyring: [2; 16], object: 3 };
        record.seals.insert((key, seal));
        assert!(Retirement::decode(&record.encode().unwrap()).is_err());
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

        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(2);
        let final_record = FinalRetirement::from_keys(db, DisposalEnd::Unborn, crate::deadline::Deadline::from_micros(0), [data]).unwrap();
        let foreign = Uuid::from_u128(db.as_u128() ^ (1u128 << 127));
        assert!(FinalRetirement::decode(&final_record.encode().unwrap(), foreign).is_err());
        records.write_final_retirement(&final_record).await.unwrap();
        assert_eq!(records.final_retirement(db).await.unwrap(), Some(final_record));
    }

    #[tokio::test]
    async fn a_name_fold_needs_one_complete_provider_directory() {
        let store = rtdb_unit_store::memory::units();
        for directory in ["unknown/x", "data/z/adapter-seals/a"] {
            let prefix = ObjectKey::new(directory).unwrap();
            let result = fold_inventory_names(&store, &prefix, (), |_, _| Ok(())).await;
            assert_eq!(result.unwrap_err().code, rtdb_unit_contract::error::INVALID_INVENTORY);
        }
        let prefix = CollectionKind::Claim.of(Uuid::from_u128(3)).unwrap().into_key();
        let before = rtdb_blob::Observed::now();
        let empty = fold_inventory_names(&store, &prefix, false, |seen, _| { *seen = true; Ok(()) }).await.unwrap();
        assert!(empty.since().follows(before));
        assert!(!empty.into_value());
    }

    #[tokio::test]
    async fn claim_queries_keep_the_whole_walk_and_the_order_within_each_object() {
        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(3);
        let [a, b] = [1, 2].map(|n| ObjectKey::new(format!("~objects/ab/{n:016}")).unwrap());
        assert!(!records.any_writer_claim_before(db, u64::MAX).await.unwrap());
        for i in 0..rtdb_blob::DEFAULT_LIST_PAGE_LIMIT {
            let claimant = Claimant::WriterEpoch { epoch: WriterEpoch(4), projected: Version(i as u64), expires: 0 };
            let key = CollectionKey::Claim { database: db, claimant, ring: None, object: b.clone() }.encode().unwrap();
            store.put(&key, Bytes::from_static(&[1])).await.unwrap();
        }
        for (position, object) in [(1, &b), (2, &a), (3, &b)] {
            records.claim_log_tail(db, Lsn(position), std::slice::from_ref(object)).await.unwrap();
        }
        let before = rtdb_blob::Observed::now();
        let claims = records.claims_listing(db).await.unwrap();
        assert!(claims.since().follows(before));
        assert!(!claims.since().follows(rtdb_blob::Observed::now()));
        assert_eq!(claims[&b].len(), rtdb_blob::DEFAULT_LIST_PAGE_LIMIT + 2);
        let names = records.claimed_objects(db).await.unwrap();
        assert!(names.since().follows(claims.answered()));
        assert!(!names.since().follows(rtdb_blob::Observed::now()));
        assert_eq!(names.into_value(), claims.keys().cloned().collect());
        let folded = records.fold_claim_names(db, BTreeSet::new(), |names, name, key| {
            assert_eq!(key, &ClaimName::encode(name.database, name.claimant, name.ring, &name.object).unwrap());
            names.insert(key.clone());
        }).await.unwrap();
        assert!(folded.since().follows(claims.answered()));
        assert_eq!(folded.into_value(), claims.values().flatten().map(|claim| claim.key().clone()).collect());
        let other = ObjectKey::new("~objects/ab/0000000000000003").unwrap();
        let candidates = [b.clone(), other.clone(), a.clone()].into();
        assert_eq!(records.unclaimed_candidates(db, candidates).await.unwrap(), BTreeSet::from([other]));
        assert!(!records.any_writer_claim_before(db, 4).await.unwrap());
        assert!(records.any_writer_claim_before(db, 5).await.unwrap());
        let expected: Vec<_> = claims.into_value().into_values().flatten()
            .filter(|claim| matches!(claim.claimant, Claimant::LogTail { .. })).collect();
        assert_eq!(expected.len(), 3);
        assert_eq!(records.log_tail_claims(db).await.unwrap(), expected);

        let bad = CollectionKind::Claim.of(db).unwrap().object("zz/-/x").unwrap();
        store.put(&bad, Bytes::from_static(&[1])).await.unwrap();
        assert_eq!(records.any_writer_claim_before(db, 5).await.unwrap_err().code, crate::errors::COLLECTION_KEY);
        assert_eq!(records.log_tail_claims(db).await.unwrap_err().code, crate::errors::COLLECTION_KEY);
        assert_eq!(records.claims_listing(db).await.unwrap_err().code, crate::errors::COLLECTION_KEY);
        assert_eq!(records.claimed_objects(db).await.unwrap_err().code, crate::errors::COLLECTION_KEY);
        assert_eq!(records.fold_claim_names(db, (), |_, _, _| {}).await.unwrap_err().code, crate::errors::COLLECTION_KEY);
        assert_eq!(records.unclaimed_candidates(db, BTreeSet::new()).await.unwrap_err().code, crate::errors::COLLECTION_KEY);
    }

    #[tokio::test]
    async fn release_checks_every_stored_name_even_when_the_fields_say_the_same_database() {
        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let (db, sibling) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let object = ObjectKey::new("~objects/ab/0000000000000002").unwrap();
        for owner in [db, sibling] {
            records.claim_log_tail(owner, Lsn(1), std::slice::from_ref(&object)).await.unwrap();
        }
        let mut batch = records.log_tail_claims(db).await.unwrap();
        let mut foreign = records.log_tail_claims(sibling).await.unwrap().pop().unwrap();
        foreign.db = db;
        batch.push(foreign);
        assert!(records.release_claims(db, &batch).await.is_err());
        assert_eq!(records.log_tail_claims(db).await.unwrap().len(), 1);
        assert_eq!(records.log_tail_claims(sibling).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn claims_support_multiple_claimants_and_refuse_malformed_listed_keys() {
        let store: Arc<UnitStore> = Arc::new(rtdb_unit_store::memory::units());
        let records = CollectionRecords::new(store.as_ref());
        let db = Uuid::from_u128(3);
        let ring = KeyringId { lineage: LineageId([2; 16]), keyring: [3; 16] };
        let obj = ObjectKey::new("~objects/ab/0000000000000002").unwrap();

        let ticket1 = records.claim(db, Claimant::WriterEpoch { epoch: WriterEpoch(4), projected: Version(0), expires: 0 }, Some(ring), obj.clone()).await.unwrap();
        let ticket2 = records.claim(db, Claimant::LogTail { position: 11, projected: Version(0) }, None, obj.clone()).await.unwrap();
        assert_eq!(ticket1.object(), &obj);
        assert_ne!(ticket1.claim_key(), ticket2.claim_key());
        assert_eq!(records.claims(db).await.unwrap()[&obj].len(), 2);

        records.release_claim_key(ticket2.claim_key()).await.unwrap();
        assert_eq!(records.claims(db).await.unwrap()[&obj].len(), 1);

        // The same object, claimed by two databases of one family: neither releases the claim of the other.
        let sibling = Uuid::from_u128(4);
        records.claim(sibling, Claimant::LogTail { position: 11, projected: Version(0) }, None, obj.clone()).await.unwrap();
        let own = records.claims(db).await.unwrap().remove(&obj).unwrap();
        let foreign = records.claims(sibling).await.unwrap().remove(&obj).unwrap();
        assert!(records.release_claims(db, &[own.clone(), foreign.clone()].concat()).await.is_err());
        assert_eq!(records.claims(db).await.unwrap()[&obj], own);
        assert_eq!(records.claims(sibling).await.unwrap()[&obj], foreign);
        records.release_claims(sibling, &foreign).await.unwrap();
        assert!(records.claims(sibling).await.unwrap().is_empty());
        assert_eq!(records.claims(db).await.unwrap()[&obj], own);

        let erase = rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(&store), db, 99);
        erase.tag(&obj, ring).await.unwrap();
        assert_eq!(records.claims(db).await.unwrap()[&obj].len(), 2);
        erase.release_all().await.unwrap();
        assert_eq!(records.claims(db).await.unwrap()[&obj].len(), 1);

        let bogus = ObjectKey::new(format!("collection/claims/{}/bogus/-/x", db.simple())).unwrap();
        assert!(matches!(store.create(&bogus, Bytes::from_static(&[1])).await.unwrap(), CreateOutcome::Created(_)));
        assert_eq!(records.claims(db).await.unwrap_err().code.name, "rtdb/collection-key");
    }

    /// Unrun. An object keeps a claim from its upload until a root holds it, also across a stop in between.
    #[tokio::test]
    async fn a_committed_log_tail_replaces_its_own_claim_and_no_other() {
        let store: Arc<UnitStore> = Arc::new(rtdb_unit_store::memory::units());
        let records = CollectionRecords::new(store.as_ref());
        let db = Uuid::from_u128(3);
        let [ring, other] = [3, 4].map(|id| KeyringId { lineage: LineageId([2; 16]), keyring: [id; 16] });
        let page = ObjectKey::new("~objects/ab/0000000000000002").unwrap();
        let pages = std::slice::from_ref(&page);
        let held = async || {
            let mut claims = records.claims(db).await.unwrap();
            claims.remove(&page).unwrap_or_default().into_iter().map(|claim| (claim.claimant, claim.ring)).collect::<Vec<_>>()
        };
        for ring in [ring, other] { records.claim_log_tail_with_ring(db, Lsn(11), Some(ring), pages).await.unwrap(); }

        records.commit_log_tail(db, Lsn(11), rtdb_storage_encoding::coord::Version(0), Some(ring), pages).await.unwrap();
        assert_eq!(held().await.len(), 2, "without a version there is nothing to put in the claim's place");
        for _ in 0..2 {
            records.commit_log_tail(db, Lsn(11), rtdb_storage_encoding::coord::Version(9), Some(ring), pages).await.unwrap();
            let claims = held().await;
            assert_eq!(claims.len(), 2);
            assert!(claims.contains(&(Claimant::LogTail { position: 11, projected: Version(9) }, Some(ring))));
            assert!(claims.contains(&(Claimant::LogTail { position: 11, projected: Version(0) }, Some(other))), "another upload's claim stays");
        }
        records.withdraw_log_tail(db, Lsn(11), Some(other), pages).await.unwrap();
        assert_eq!(held().await, [(Claimant::LogTail { position: 11, projected: Version(9) }, Some(ring))]);
    }

    #[tokio::test]
    async fn tombstone_read_refuses_unversioned_key_and_stale_delete_keeps_replacement() {
        let store = rtdb_unit_store::memory::units();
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
        records.write_tombstone(db, Some(parent), DisposalEnd::Unborn).await.unwrap();
        let directory = CollectionKind::Tombstone.of(db).unwrap().into_key();
        let listed = store.list(Some(&directory)).await.unwrap();
        let stones = records.tombstones(db).await.unwrap();
        assert_eq!(stones.len(), 2);
        assert!(stones.iter().map(Tombstone::key).eq(listed.iter().map(|object| &object.key)));

        let bad = ObjectKey::new(format!("collection/tombstone/{}", db.simple())).unwrap();
        assert!(matches!(store.create(&bad, Bytes::new()).await.unwrap(), CreateOutcome::Created(_)));
        assert_eq!(records.tombstones(db).await.unwrap_err().code.name, "rtdb/collection-key");
    }

    struct RetirementRounds(std::sync::Mutex<std::collections::VecDeque<Option<i64>>>);

    #[async_trait::async_trait]
    impl crate::deadline::RetirementClock for RetirementRounds {
        async fn observe(&self) -> Result<crate::deadline::Observation> {
            self.0.lock().unwrap().pop_front().expect("unexpected clock request")
                .map(crate::deadline::Observation::exact)
                .ok_or_else(|| rtdb_log::StorageRefusal::Transient.anomaly())
        }
    }

    /// X08-3: retired key-lease records preserve monotone L_KEY deadlines per scope, prune past entries on write,
    /// and collapse conservatively to `Unbounded` above MAX_RETIRED_KEY_LEASES.
    #[tokio::test]
    async fn retired_key_leases_merge_prune_and_bound_entries() {
        let db = Uuid::from_u128(9);
        let witness_at = crate::deadline::Observation::exact;
        let until = crate::deadline::Deadline::from_micros;
        let (store, retirement) = rtdb_unit_store::memory::units_and_retirement();
        let records = CollectionRecords::new(&store);

        let w100 = witness_at(100);
        records.record_retired_key_leases(db, &[
            RetiredKeyLease { scope: LeaseScope::OrphanProjected { projected: 5 }, lease_deadline: until(200) },
            RetiredKeyLease { scope: LeaseScope::RetirementAt { at: 10 }, lease_deadline: until(150) },
        ], Some(w100)).await.unwrap();
        let stored = records.retired_key_leases(db).await.unwrap();
        assert!(stored.holds_erase(10, 12, w100), "projected 5 < reflected 10 holds until 200");
        assert!(!stored.holds_erase(5, 8, w100), "projected 5 >= reflected 5 and retirement 10 > bound 8");
        assert!(!stored.holds_unbounded(w100));

        let w200 = witness_at(200);
        assert!(!stored.holds_erase(10, 12, w200), "once keeper lower bound reaches deadline, lease is past");

        let w250 = witness_at(250);
        let overflow: Vec<_> = (1..=(MAX_RETIRED_KEY_LEASES as u64 + 5))
            .map(|i| RetiredKeyLease { scope: LeaseScope::OrphanProjected { projected: i }, lease_deadline: until(300 + i as i64) })
            .collect();
        records.record_retired_key_leases(db, &overflow, Some(w250)).await.unwrap();
        let collapsed = records.retired_key_leases(db).await.unwrap();
        assert_eq!(collapsed.entries, vec![RetiredKeyLease {
            scope: LeaseScope::Unbounded,
            lease_deadline: until(300 + MAX_RETIRED_KEY_LEASES as i64 + 5),
        }]);
        assert!(collapsed.holds_unbounded(w250));

        let later = 300 + MAX_RETIRED_KEY_LEASES as i64 + 5;
        records.record_retired_key_leases(db, &[
            RetiredKeyLease { scope: LeaseScope::Unbounded, lease_deadline: until(later - 1) },
        ], None).await.unwrap();
        let reopened = records.retired_key_leases(db).await.unwrap();
        assert_eq!(reopened.max_deadline(), Some(until(later)));
        assert!(reopened.holds_unbounded(witness_at(later - 1)));
        let elapsed = witness_at(later);
        assert!(!reopened.holds_unbounded(elapsed));
        let lease_key = CollectionKey::RetiredKeyLeases { database: db }.encode().unwrap();
        let (stale, tag) = records.tagged_lease_row(&lease_key).await.unwrap();
        records.record_retired_key_leases(db, &[
            RetiredKeyLease { scope: LeaseScope::Unbounded, lease_deadline: until(later + 1) },
        ], None).await.unwrap();
        let extended = records.retired_key_leases(db).await.unwrap();
        assert!(extended.holds_unbounded(elapsed));
        assert!(!records.publish_lease_row(&lease_key, tag.as_ref(), stale).await.unwrap());
        let current = CollectionRecords::new(&store).retired_key_leases(db).await.unwrap();
        assert_eq!(current.max_deadline(), Some(until(later + 1)));
        let after_extension = witness_at(later + 1);
        assert!(!current.holds_unbounded(after_extension));

        let child = Uuid::from_u128(10);
        let ready = DisposalSettled { end: 7, lease_deadline: until(200) };
        records.prepare_declared_loss_completion(child, ready.end, ready.lease_deadline).await.unwrap();
        let key = CollectionKey::RetiredKeyLeases { database: child }.encode().unwrap();
        let (_, absent) = records.tagged_lease_row(&key).await.unwrap();
        assert!(absent.is_none());
        let late = RetiredKeyLease { scope: LeaseScope::RetirementAt { at: 9 }, lease_deadline: until(300) };
        records.record_retired_key_leases(child, &[late], None).await.unwrap();
        assert!(!records.publish_lease_row(&key, absent.as_ref(), LeaseRow::Sealed).await.unwrap());
        records.seal_disposal_leases(child, ready).await.unwrap();
        let reopened = CollectionRecords::new(&store);
        let leases = reopened.retired_key_leases(child).await.unwrap();
        assert!(leases.holds_unbounded(w250));
        assert!(leases.holds_erase(1, 1, w250));
        assert!(reopened.disposal_settled(child).await.unwrap().is_none());
        let cold = CollectionRecords::new(&store);
        let receipt = cold.finish_disposal(child, &retirement).await.unwrap().unwrap();
        assert_eq!(receipt.lease_deadline, until(300));
        assert_eq!(cold.finish_disposal(child, &retirement).await.unwrap(), Some(receipt));
        assert!(cold.retired_key_leases(child).await.unwrap().holds_unbounded(w250));
        assert!(!cold.retired_key_leases(child).await.unwrap().holds_unbounded(after_extension));
    }

    #[tokio::test]
    async fn sealed_name_excludes_a_delayed_create_even_after_settlement() {
        let (store, retirement) = rtdb_unit_store::memory::units_and_retirement();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(33);
        let key = CollectionKey::RetiredKeyLeases { database: db }.encode().unwrap();
        let (_, tag) = records.tagged_lease_row(&key).await.unwrap();
        assert!(tag.is_none());
        let late = RetiredKeyLease { scope: LeaseScope::Unbounded, lease_deadline: crate::deadline::Deadline::from_micros(900) };
        let delayed = LeaseRow::Open(RetiredKeyLeases { entries: vec![late] });
        records.prepare_declared_loss_completion(db, 3, crate::deadline::Deadline::from_micros(200)).await.unwrap();
        assert!(records.finish_disposal(db, &retirement).await.unwrap().is_some());
        assert!(!records.publish_lease_row(&key, tag.as_ref(), delayed).await.unwrap());
        assert!(matches!(records.tagged_lease_row(&key).await.unwrap().0, LeaseRow::Sealed));
        assert!(records.record_retired_key_leases(db, &[late], None).await.is_err());
    }

    #[tokio::test]
    async fn a_seal_without_its_permanent_ready_evidence_refuses_lease_reads() {
        let (store, retirement) = rtdb_unit_store::memory::units_and_retirement();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(35);
        let key = CollectionKey::RetiredKeyLeases { database: db }.encode().unwrap();
        assert!(records.publish_lease_row(&key, None, LeaseRow::Sealed).await.unwrap());
        assert!(records.retired_key_leases(db).await.is_err());
        assert!(records.finish_disposal(db, &retirement).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn disposal_ready_retry_is_idempotent_and_monotone_across_key_lease_changes() {
        use crate::deadline::Deadline;

        let until = Deadline::from_micros;
        let (store, retirement) = rtdb_unit_store::memory::units_and_retirement();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(19);
        records.write_tombstone(db, None, DisposalEnd::Dropped { end: 10 }).await.unwrap();
        let tombstone = records.tombstones(db).await.unwrap().pop().unwrap();
        assert!(!records.prepare_disposal_completion(&tombstone).await.unwrap());
        records.end_log_for_test(db, 10, Some(until(50))).await;

        // First prepare records key lease 100.
        records.record_retired_key_leases(db, &[
            RetiredKeyLease { scope: LeaseScope::Unbounded, lease_deadline: until(100) },
        ], None).await.unwrap();
        assert!(records.prepare_disposal_completion(&tombstone).await.unwrap());

        // Retry after another key lease advances deadline to 200 succeeds and monotonically raises DisposalReady.
        records.record_retired_key_leases(db, &[
            RetiredKeyLease { scope: LeaseScope::Unbounded, lease_deadline: until(200) },
        ], None).await.unwrap();
        assert!(records.prepare_disposal_completion(&tombstone).await.unwrap());

        // Retry after RetiredKeyLeases prunes the expired entry (so max_deadline drops to 120) keeps 200 without failing.
        let pruned = RetiredKeyLeases {
            entries: vec![RetiredKeyLease { scope: LeaseScope::OrphanProjected { projected: 1 }, lease_deadline: until(120) }],
        };
        let leases_key = CollectionKey::RetiredKeyLeases { database: db }.encode().unwrap();
        let (_, tag) = store.get_tagged(&leases_key).await.unwrap().unwrap();
        let bytes = Bytes::from(encode_envelope(rtdb_effects::system::entropy().as_ref(), LEASE_FORMAT, &LeaseRow::Open(pruned)).unwrap());
        assert!(matches!(store.replace(&leases_key, &tag, bytes).await.unwrap(), ReplaceOutcome::Replaced(_)));
        assert!(records.prepare_disposal_completion(&tombstone).await.unwrap());

        // One finisher reads Ready before the last registration. Another
        // can lose its response after sealing the leases.
        let stale = records.read_disposal_completion(CollectionKey::DisposalReady { database: db }).await.unwrap().unwrap();
        assert_eq!(stale.lease_deadline, until(200));
        records.record_retired_key_leases(db, &[
            RetiredKeyLease { scope: LeaseScope::Unbounded, lease_deadline: until(300) },
        ], None).await.unwrap();
        records.delete_tombstone(tombstone).await.unwrap();
        let (old, tag) = store.get_tagged(&leases_key).await.unwrap().unwrap();
        assert_eq!(records.seal_disposal_leases(db, stale).await.unwrap(), Completion { end: 10, until: 300 });
        assert!(records.disposal_settled(db).await.unwrap().is_none());
        assert!(matches!(store.replace(&leases_key, &tag, old).await.unwrap(), ReplaceOutcome::Conflict));
        let records = CollectionRecords::new(&store);
        assert!(records.record_retired_key_leases(db, &[
            RetiredKeyLease { scope: LeaseScope::Unbounded, lease_deadline: until(400) },
        ], None).await.is_err());
        assert_eq!(records.seal_disposal_leases(db, stale).await.unwrap(), Completion::from(stale));
        assert_eq!(records.finish_disposal(db, &retirement).await.unwrap(), Some(DisposalSettled { end: 10, lease_deadline: until(300) }));
    }

    #[test]
    fn the_final_ready_read_must_cover_the_sealed_lease_and_the_same_end() {
        let prepared = Completion { end: 10, until: 200 };
        let bound = prepared.joined(Some(300)).joined(Some(120));
        assert_eq!(bound, Completion { end: 10, until: 300 });
        assert!(disposal_step::publishable(bound, bound));
        assert!(disposal_step::publishable(bound, Completion { end: 10, until: 301 }));
        assert!(!disposal_step::publishable(bound, Completion { end: 10, until: 299 }));
        assert!(!disposal_step::publishable(bound, Completion { end: 11, until: 301 }));
    }

    #[test]
    fn a_prepared_publication_keeps_the_key_allocations_and_encodes_the_same_record_as_an_immediate_write() {
        let db = Uuid::from_u128(914);
        let lost = retired_object("lost");
        let seal = UnitSeal { lineage: LineageId([1; 16]), keyring: [2; 16], object: 3 };
        let record = Retirement::new(60, [9; 32], [lost.clone()].into(), [retired_object("added")].into())
            .sealed_by([(lost.into_key(), seal)]);
        assert_eq!(record.clone().sealed_by([]), record);
        let retired = record.retired.first().unwrap().key().as_str().as_ptr();
        let added = record.added.first().unwrap().key().as_str().as_ptr();
        let RetirementWrite { key, retirement, bytes } = RetirementWrite::unless_empty(db, &record).unwrap().unwrap();
        assert!(std::ptr::eq(retirement, &record));
        let prepared = record.prepare(db).unwrap().unwrap();
        assert_eq!(prepared.identity(), (60, [9; 32]));
        assert_eq!(prepared.key, key);
        assert_eq!(prepared.bytes, bytes);
        assert_eq!(prepared.retirement.retired.first().unwrap().key().as_str().as_ptr(), retired);
        assert_eq!(prepared.retirement.added.first().unwrap().key().as_str().as_ptr(), added);
        assert_eq!(Retirement::decode(&bytes).unwrap(), prepared.retirement);
        assert!(Retirement::from_keys(60, [9; 32], [], []).unwrap().prepare(db).unwrap().is_none());
    }

    #[test]
    fn retirement_retries_only_an_unstable_row() {
        use drop_step::{RecordConflict, retirement_cas_step};

        assert_eq!(retirement_cas_step(RecordAttempt::Vanished), Ok(None));
        assert_eq!(retirement_cas_step(RecordAttempt::LostRace), Ok(None));
        assert_eq!(retirement_cas_step(RecordAttempt::Incompatible), Err(RecordConflict));
        assert_eq!(retirement_cas_step(RecordAttempt::Created(0)), Ok(Some(false)));
        assert_eq!(retirement_cas_step(RecordAttempt::Unchanged(1)), Ok(Some(true)));
        assert_eq!(retirement_cas_step(RecordAttempt::Replaced(2)), Ok(Some(true)));
    }

    #[tokio::test]
    async fn pending_retirements_keep_the_full_root_order_across_provider_pages() {
        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(913);
        let count = rtdb_blob::DEFAULT_LIST_PAGE_LIMIT + 3;
        let roots: Vec<_> = (0..count).map(|i| (1 + (i / 2) as u64, [(i % 2) as u8; 32])).collect();
        for &(at, root) in roots.iter().rev() {
            let record = Retirement::new(at, root, [retired_object("page")].into(), BTreeSet::new());
            store.put(&record.record_key(db).unwrap(), record.encode().unwrap()).await.unwrap();
        }
        let listed = records.retirements(db).await.unwrap();
        assert!(listed.iter().map(|(_, record)| record.identity()).eq(roots));
        let prefix = CollectionKind::Retirement.of(db).unwrap().into_key();
        let malformed = prefix.join(&ObjectKey::new("zzz").unwrap()).unwrap();
        store.put(&malformed, Bytes::new()).await.unwrap();
        assert_eq!(records.retirements(db).await.unwrap_err().code, crate::errors::COLLECTION_KEY);
    }

    #[tokio::test]
    async fn retirement_republish_joins_by_full_identity_and_preserves_the_tag_on_retry() {
        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(914);
        let digest = [0xAA; 32];
        let old_page = ObjectKey::new("catalog/0000000000000000000000000000000000000000000000000000000000000001/c000000000000001").unwrap();
        let cur_page = ObjectKey::new("catalog/0000000000000000000000000000000000000000000000000000000000000001/c000000000000002").unwrap();
        let extra_retired = ObjectKey::new("catalog/0000000000000000000000000000000000000000000000000000000000000001/c000000000000003").unwrap();

        let first = Retirement::from_keys(60, digest, [old_page.clone()], [cur_page.clone()]).unwrap();
        assert!(first.prepare(db).unwrap().unwrap().record(&store).await.unwrap());

        // Republishing the same `(at, root)` (e.g., replacing a withheld pending root on an idle DB)
        // produces `{ retired: [], added: [cur_page] }` and must succeed while keeping `old_page` retired.
        let republish = Retirement::from_keys(60, digest, [], [cur_page.clone()]).unwrap().prepare(db).unwrap().unwrap();
        assert!(republish.record(&store).await.unwrap());
        let stored = records.retirements(db).await.unwrap();
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].1.retired_keys(), vec![old_page.clone()]);
        assert_eq!(stored[0].1.added_keys(), vec![cur_page.clone()]);

        // Expanding retired objects from another transition into the exact same `(at, root)` merges monotonically.
        let expanded = Retirement::from_keys(60, digest, [extra_retired.clone()], [cur_page.clone()]).unwrap();
        assert!(expanded.prepare(db).unwrap().unwrap().record(&store).await.unwrap());
        let stored = records.retirements(db).await.unwrap();
        assert_eq!(stored[0].1.retired_keys(), vec![old_page, extra_retired]);
        assert_eq!(stored[0].1.added_keys(), vec![cur_page.clone()]);

        let key = &stored[0].0;
        let before = store.get_tagged(key).await.unwrap();
        assert!(republish.record(&store).await.unwrap());
        assert_eq!(store.get_tagged(key).await.unwrap(), before);

        let mut sibling = digest;
        sibling[31] ^= 0xFF;
        let other = Retirement::from_keys(60, sibling, [], [cur_page]).unwrap();
        assert_eq!(stored[0].1.join(&other), None);
        assert!(!other.clone().prepare(db).unwrap().unwrap().record(&store).await.unwrap());
        let all = records.retirements(db).await.unwrap();
        assert_eq!(all.len(), 2);
        assert!(all.contains(&stored[0]));
        assert!(all.iter().any(|(_, record)| *record == other));
    }

    #[tokio::test]
    async fn reserve_objects_binds_multiple_candidates_in_one_cas_and_rejects_added_or_stale() {
        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(915);
        let digest = [0xBB; 32];
        let k1 = ObjectKey::new("catalog/0000000000000000000000000000000000000000000000000000000000000001/c000000000000001").unwrap();
        let k2 = ObjectKey::new("catalog/0000000000000000000000000000000000000000000000000000000000000001/c000000000000002").unwrap();
        let added = ObjectKey::new("catalog/0000000000000000000000000000000000000000000000000000000000000001/c000000000000003").unwrap();
        let unknown = ObjectKey::new("catalog/0000000000000000000000000000000000000000000000000000000000000001/c000000000000004").unwrap();

        let retirement = Retirement::from_keys(70, digest, [k1.clone(), k2.clone()], [added.clone()]).unwrap();
        assert!(retirement.prepare(db).unwrap().unwrap().record(&store).await.unwrap());
        let (key, observed) = records.retirements(db).await.unwrap().into_iter().next().unwrap();

        let mut settlement = records.prepare_settlement(&key, &observed, vec![]).await.unwrap().unwrap();
        let mut stale = records.prepare_settlement(&key, &observed, vec![]).await.unwrap().unwrap();

        // Rejects any batch containing an added or unknown key without mutating the record.
        let before = store.get_tagged(&key).await.unwrap();
        assert!(!settlement.reserve_objects(&[k1.clone(), added.clone()]).await.unwrap());
        assert!(!settlement.reserve_objects(&[k1.clone(), unknown]).await.unwrap());
        assert_eq!(store.get_tagged(&key).await.unwrap(), before);

        // Reserves both retired objects in one CAS.
        assert!(settlement.reserve_objects(&[k1.clone(), k2.clone()]).await.unwrap());
        let after_first = store.get_tagged(&key).await.unwrap().unwrap();
        assert_ne!(after_first.1, before.unwrap().1);
        let stored = Retirement::decode(&after_first.0).unwrap();
        assert!(stored.reserved.contains(&k1));
        assert!(stored.reserved.contains(&k2));
        assert!(records.prepare_settlement(&key, &observed, vec![]).await.unwrap().is_none());

        // Idempotent retry on already-reserved objects does not rewrite the register.
        assert!(settlement.reserve_objects(&[k1.clone(), k2.clone()]).await.unwrap());
        assert_eq!(store.get_tagged(&key).await.unwrap().unwrap().1, after_first.1);

        // A stale settlement handle sees the moved tag and refuses.
        assert!(!stale.reserve_objects(&[k1]).await.unwrap());
    }
}
