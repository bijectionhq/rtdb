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
//! - [`SegmentRetirement`] (`collection/segment-drops/<db>/<segment>`): fenced extent, sender authority, withdrawal and regional settlement.
//! - [`KeeperRelease`](keeper_release::KeeperRelease) (`collection/keeper-journal/<db>/<segment>`): each store's settlement, indexed under `keeper-release/<db>/<segment>/<pool>` while owed.
//! - `collection/keeper-registration/<db>` closes permanently before final journal cleanup.
//! - [`LogKeysRetired`] (`collection/log-keys-retired/<db>`): create-only proof that no key of an ended log is left.
//! - [`LostCut`] (`collection/lost-cut/<db>`): up to where a declared loss is continued, and which pins ended with it.
//! - [`KeySweepCursor`] (`collection/key-sweep/<db>`): restartable lexicographic cursor bound to a stable live or terminal sweep scope.
//! - `collection/segment-demand/<db>`: fresh write identity advertising possible segment work.
//! - [`RetiredKeyLeases`] (`collection/retired-key-leases/<db>`): bounded keeper-witnessed `L_KEY` lease deadlines
//!   for punctured/retired upload, image, payload, and unjournalled pre-barrier keys.
//! - [`FinalRetirement`] (`collection/final-retirement/<db>`): create-only, one per database, written only by the
//!   disposer's `Retire` arm.
//! - [`Claim`] (`collection/claims/<db>/<claimant>/<ring>/<object>`): create-only upload protection with multiple
//!   claims per object allowed; [`CollectionRecords::claim`] returns the [`Claimed<ObjectKey>`] ticket.
//! - `collection/claims-closed/<db>`: create-only mark of a disposal, after which no writer of the database stores anything
//!   ([`ending`](rtdb_unit_store::publication::ending)). It stays for ever.
//! - `collection/erases-closed/<db>`: the same mark for what an erase of the database stores, once no relative needs one.
//! - [`StagedPayloadKey`] (`collection/staged-payload/<db>/<object>`): write-ahead key custody for a protected staged page.
//! - [`Tombstone`] (`collection/tombstone/<db>/<version>`): create-only disposal admission naming the parent and log end.
//! - [`DisposalSettled`] (`collection/disposal-settled/<db>`): permanent proof of a completed disposal.

use rtdb_effects::plan::drive;
use rtdb_unit_store::unit_store::UnitStore;
use std::{collections::{BTreeMap, BTreeSet}, convert::Infallible};

use bytes::Bytes;
use logkeeper_contract::{Lsn, Refusal, SegmentId, SegmentRef, WriteError};
use rtdb_blob::{Dated, error::Error as StorageError, key::ObjectKey};
use rtdb_domain::{names::PoolName, placement::DbRef};
use rtdb_log::{AppendAuthority, DatabaseLog, TrimBasis, settled_children::SettledChildren, database_scope::{HistoryGivenUp, RegionalSegmentDrop, SegmentKeepers, TerminalSegments}, segment_log::{DropCoveredError, DropDisposition}};
use rtdb_keys::names::{KeyringId, LineageId, UnitSeal};
use rtdb_blob::{CreateOutcome, ReplaceOutcome, Tag};
use rtdb_reclaim::decide_late_birth;
use rtdb_store::ObjectRead;
use rtdb_store::register::{
    decode_envelope, encode_envelope, TaggedSettlement, WriteId,
};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, ordered_hex::parse_simple_uuid};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use rtdb_lineage::{lineage, birth_records};
use rtdb_unit_store::publication::claims::{ClaimName, Claimant, Claimed};
use rtdb_unit_store::{
    collection_kind::CollectionKind, passthrough::{Passthrough, delete_missing_ok},
    retirement::{OBJECT_HELD, ObjectRetirement, RetirementProbe}, unit_name::KeyFamily,
};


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
mod collection_w35_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod collection_w36_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod collection_w40_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod drop_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod edit;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_step;
mod opening;
mod parked;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod readback;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod register;
mod trim;
#[allow(clippy::indexing_slicing, clippy::unwrap_used, reason = "Verus proves every index in bounds and every unwrapped value present.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod validation;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod winners;
pub use opening::WriterRoots;
pub use register::{PublishedRoot, RegisteredRoot, RootRegister};
pub(crate) use register::{Coverage, CoveredRoot};
pub use basis::TrimEvidence;
pub use edit::{ParkAdmission, StagedRoot};
pub use parked::ParkedObject;
use edit::{Edited, Refused, RootEdit};
use crate::seal_archive::{KeptRecords, SegmentRange};
pub use trim::TrimRefusal;

/// Lowercase hex encoding helper used for fixed-width storage key segments.
pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn bad_key(key: &ObjectKey, detail: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::COLLECTION_KEY, format!("Malformed collection key {}: {detail}", key.as_str()))
}

pub fn malformed_retirement() -> Anomaly {
    Anomaly::from_code(crate::errors::RETIREMENT_RECORD, "A retirement record is malformed")
}

/// Keep the first permanent refusal even when a transient sibling answered earlier.
fn recovery_error(first: Option<Anomaly>, next: Anomaly) -> Anomaly {
    let keeps = collection_w36_step::keeps_held(first.as_ref().map(is_final), is_final(&next));
    collection_w36_step::chosen(first, next, keeps)
}

/// Whether no retry can pass `error`.
fn is_final(error: &Anomaly) -> bool { error.retry() == rtdb_value::error::Retry::Never }

fn is_final_drop(error: &DropCoveredError) -> bool {
    match error {
        DropCoveredError::Log(error) => is_final(&rtdb_log::segment_log::segment_log_error(error.clone())),
        DropCoveredError::Evidence(error) => is_final(error),
    }
}

fn failed_drop(refusal: DropCoveredError, follow: DropCoveredError) -> DropCoveredError {
    let keeps = collection_w36_step::keeps_first(is_final_drop(&refusal), is_final_drop(&follow));
    collection_w36_step::chosen(Some(refusal), follow, keeps)
}

fn record_recovery_error(failure: &mut Option<Anomaly>, error: Anomaly) {
    *failure = Some(recovery_error(failure.take(), error));
}

/// Typed key codec for the unified plaintext `collection/` family.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CollectionKey {
    RootRegister { database: Uuid },
    Retirement { database: Uuid, identity: RegisteredRoot },
    SegmentRetirement { database: Uuid, segment: Uuid },
    KeeperJournal { database: Uuid, segment: Uuid },
    KeeperRegistration { database: Uuid },
    KeeperRelease { database: Uuid, segment: Uuid, pool: String },
    LogKeysRetired { database: Uuid },
    LostCut { database: Uuid },
    KeySweepCursor { database: Uuid },
    SegmentDropCursor { database: Uuid },
    WriterDropCursor { database: Uuid },
    RetiredKeyLeases { database: Uuid },
    SegmentDemand { database: Uuid },
    FinalRetirement { database: Uuid },
    ClaimsClosed { database: Uuid },
    ErasesClosed { database: Uuid },
    HeldAnswerFloor { database: Uuid },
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
            | Self::KeeperJournal { database, .. }
            | Self::KeeperRegistration { database }
            | Self::KeeperRelease { database, .. }
            | Self::LogKeysRetired { database }
            | Self::LostCut { database }
            | Self::KeySweepCursor { database }
            | Self::SegmentDropCursor { database }
            | Self::WriterDropCursor { database }
            | Self::RetiredKeyLeases { database }
            | Self::SegmentDemand { database }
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
            Self::LogKeysRetired { .. } => Some(CollectionKind::LogKeysRetired),
            Self::LostCut { .. } => Some(CollectionKind::LostCut),
            Self::RetiredKeyLeases { .. } => Some(CollectionKind::RetiredKeyLeases),
            Self::KeeperRegistration { .. } => Some(CollectionKind::KeeperRegistration),
            _ => None,
        }
    }

    fn cursor_kind(&self) -> Option<CollectionKind> {
        match self {
            Self::KeySweepCursor { .. } => Some(CollectionKind::KeySweepCursor),
            Self::SegmentDropCursor { .. } => Some(CollectionKind::SegmentDropCursor),
            Self::WriterDropCursor { .. } => Some(CollectionKind::WriterDropCursor),
            _ => None,
        }
    }

    fn disposal_kind(&self) -> Option<CollectionKind> {
        match self {
            Self::SegmentDemand { .. } => Some(CollectionKind::SegmentDemand),
            Self::FinalRetirement { .. } => Some(CollectionKind::FinalRetirement),
            Self::ClaimsClosed { .. } => Some(CollectionKind::ClaimsClosed),
            Self::ErasesClosed { .. } => Some(CollectionKind::ErasesClosed),
            Self::HeldAnswerFloor { .. } => Some(CollectionKind::HeldAnswerFloor),
            Self::DisposalReady { .. } => Some(CollectionKind::DisposalReady),
            Self::DisposalSettled { .. } => Some(CollectionKind::DisposalSettled),
            _ => None,
        }
    }

    fn named_kind(&self) -> CollectionKind {
        match self {
            Self::Retirement { .. } => CollectionKind::Retirement,
            Self::SegmentRetirement { .. } => CollectionKind::SegmentRetirement,
            Self::KeeperJournal { .. } => CollectionKind::KeeperJournal,
            Self::KeeperRelease { .. } => CollectionKind::KeeperRelease,
            Self::Claim { .. } => CollectionKind::Claim,
            Self::StagedPayload { .. } => CollectionKind::StagedPayload,
            Self::Tombstone { .. } => CollectionKind::Tombstone,
            _ => CollectionKind::RootRegister,
        }
    }

    pub fn kind(&self) -> CollectionKind {
        match key_step::unit_key_step(self.register_kind(), self.cursor_kind(), self.disposal_kind()) {
            Some(kind) => kind,
            None => self.named_kind(),
        }
    }

    pub fn encode(&self) -> Result<ObjectKey> {
        let directory = self.kind().of(self.database())?;
        let name = match self {
            Self::Claim { database, claimant, ring, object } => {
                return ClaimName::encode(*database, *claimant, *ring, object)
                    .map_err(|_| bad_key(object, "invalid or foreign upload claim"));
            }
            Self::Retirement { identity: (at, root), .. } => format!("{at:020}-{}", hex(root)),
            Self::SegmentRetirement { segment, .. } | Self::KeeperJournal { segment, .. } => segment.simple().to_string(),
            Self::KeeperRelease { segment, pool, .. } => format!("{}/{pool}", segment.simple()),
            Self::StagedPayload { address, .. } => address.to_string(),
            Self::Tombstone { version, .. } => version.simple().to_string(),
            Self::RootRegister { .. } | Self::LogKeysRetired { .. } | Self::LostCut { .. } | Self::KeySweepCursor { .. }
            | Self::SegmentDropCursor { .. } | Self::WriterDropCursor { .. } | Self::RetiredKeyLeases { .. } | Self::SegmentDemand { .. }
            | Self::FinalRetirement { .. } | Self::ClaimsClosed { .. } | Self::ErasesClosed { .. } | Self::HeldAnswerFloor { .. }
            | Self::KeeperRegistration { .. } | Self::DisposalReady { .. } | Self::DisposalSettled { .. } => return Ok(directory.into_key()),
        };
        Ok(directory.object(name)?)
    }

    fn parse_register_unit_key(kind: CollectionKind, database: Uuid) -> Option<Self> {
        match kind {
            CollectionKind::RootRegister => Some(Self::RootRegister { database }),
            CollectionKind::LogKeysRetired => Some(Self::LogKeysRetired { database }),
            CollectionKind::LostCut => Some(Self::LostCut { database }),
            CollectionKind::RetiredKeyLeases => Some(Self::RetiredKeyLeases { database }),
            CollectionKind::KeeperRegistration => Some(Self::KeeperRegistration { database }),
            _ => None,
        }
    }

    fn parse_cursor_unit_key(kind: CollectionKind, database: Uuid) -> Option<Self> {
        match kind {
            CollectionKind::KeySweepCursor => Some(Self::KeySweepCursor { database }),
            CollectionKind::SegmentDropCursor => Some(Self::SegmentDropCursor { database }),
            CollectionKind::WriterDropCursor => Some(Self::WriterDropCursor { database }),
            _ => None,
        }
    }

    fn parse_disposal_unit_key(kind: CollectionKind, database: Uuid) -> Option<Self> {
        match kind {
            CollectionKind::SegmentDemand => Some(Self::SegmentDemand { database }),
            CollectionKind::FinalRetirement => Some(Self::FinalRetirement { database }),
            CollectionKind::ClaimsClosed => Some(Self::ClaimsClosed { database }),
            CollectionKind::ErasesClosed => Some(Self::ErasesClosed { database }),
            CollectionKind::HeldAnswerFloor => Some(Self::HeldAnswerFloor { database }),
            CollectionKind::DisposalReady => Some(Self::DisposalReady { database }),
            CollectionKind::DisposalSettled => Some(Self::DisposalSettled { database }),
            _ => None,
        }
    }

    fn parse_unit_key(kind: CollectionKind, database: Uuid, key: &ObjectKey) -> Result<Self> {
        key_step::unit_key_step(
            Self::parse_register_unit_key(kind, database),
            Self::parse_cursor_unit_key(kind, database),
            Self::parse_disposal_unit_key(kind, database),
        ).ok_or_else(|| bad_key(key, "missing record name"))
    }

    fn parse_retirement_key(database: Uuid, name: &str, key: &ObjectKey) -> Result<Self> {
        let (at_seg, root_seg) = name.split_once('-').ok_or_else(|| bad_key(key, "missing retirement root digest"))?;
        let at = rtdb_value::decimal20::parse(at_seg.as_bytes()).ok_or_else(|| bad_key(key, "invalid retirement position"))?;
        let root = rtdb_value::ordered_hex::parse_hex_bytes::<32>(root_seg).ok_or_else(|| bad_key(key, "invalid retirement root digest"))?;
        Ok(Self::Retirement { database, identity: (at, root) })
    }

    fn parse_named_key(kind: CollectionKind, database: Uuid, name: &str, key: &ObjectKey) -> Result<Self> {
        match kind {
            CollectionKind::Retirement => Self::parse_retirement_key(database, name, key),
            CollectionKind::SegmentRetirement => Ok(Self::SegmentRetirement { database, segment: parse_simple_uuid(name).ok_or_else(|| bad_key(key, "invalid segment id"))? }),
            CollectionKind::KeeperJournal => Ok(Self::KeeperJournal { database, segment: parse_simple_uuid(name).ok_or_else(|| bad_key(key, "invalid keeper journal segment"))? }),
            CollectionKind::KeeperRelease => {
                let (id, pool) = name.split_once('/').ok_or_else(|| bad_key(key, "invalid keeper release name"))?;
                let segment = parse_simple_uuid(id).ok_or_else(|| bad_key(key, "invalid keeper release segment"))?;
                let pool = PoolName::try_from(pool.to_owned()).map_err(|_| bad_key(key, "invalid keeper release pool"))?;
                Ok(Self::KeeperRelease { database, segment, pool: pool.as_str().to_owned() })
            }
            CollectionKind::StagedPayload => Ok(Self::StagedPayload { database, address: name.parse().map_err(|_| bad_key(key, "invalid staged payload address"))? }),
            CollectionKind::Claim => {
                let ClaimName { database, claimant, ring, object } = ClaimName::parse(key).map_err(|_| bad_key(key, "invalid or foreign upload claim"))?;
                Ok(Self::Claim { database, claimant, ring, object })
            }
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

#[cfg(test)]
use crate::root_history::RootHistory;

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
    fn schedule(edited: &Edited, observed: Option<&ObservedRoot>) -> Result<Self> {
        let mut write = WriteId::fresh();
        while observed.is_some_and(|held| key_step::write_id_collides(held.write == write)) {
            write = WriteId::fresh();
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
        let (ok_applied, unknown_write, err) = match self.send_raw(store, key).await {
            Ok(applied) => (Some(applied), false, None),
            Err(error) => (None, error.is_unknown_write(), Some(error)),
        };
        match (key_step::classify_root_send(ok_applied, unknown_write), err) {
            (key_step::RootSendReply::Applied, _) => Ok(RootSend::Applied),
            (key_step::RootSendReply::Refused, _) => Ok(RootSend::Refused),
            (key_step::RootSendReply::Unknown, _) => Ok(RootSend::Unknown),
            (key_step::RootSendReply::Fatal, Some(error)) => Err(error.into()),
            (key_step::RootSendReply::Fatal, None) => Err(malformed_retirement()),
        }
    }

    fn settle(&self, observed: Option<&ObservedRoot>) -> TaggedSettlement {
        readback::settle(
            self.predecessor.as_ref().map(|(_, bytes)| bytes.as_ref()), &self.bytes,
            observed.map(|held| held.bytes.as_ref()),
        )
    }
}

impl RootRegister {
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

pub(crate) fn sealed_root(database: Uuid, root: RegisteredRoot, checkpoint: &logkeeper_contract::Checkpoint) -> Result<CoveredRoot> {
    CoveredRoot::from_checkpoint(database.as_u128(), root, checkpoint).ok_or_else(|| {
        Anomaly::from_code(crate::errors::ROOT_REGISTRY, "The checkpoint must name a root at this database and physical cut")
    })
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
        if !rtdb_unit_store::unit_name::is_unit(object) { return Err(malformed_retirement()); }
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
        let Some((bytes, tag)) = self.store.get_tagged(&self.key).await? else { return Ok(false) };
        if tag != self.tag { return Ok(false); }
        let mut record = Retirement::decode(&bytes)?;
        let added: BTreeSet<&ObjectKey> = record.added.iter().map(RetiredObject::key).collect();
        let may_go: BTreeSet<&ObjectKey> =
            record.retired.iter().map(RetiredObject::key).chain(record.seals.iter().map(|(key, _)| key)).collect();
        let objects: Vec<&ObjectKey> = objects.iter().collect();
        let Some(changed) = object_names::reserve(&objects, &may_go, &added, &mut record.reserved) else { return Ok(false) };
        if changed {
            match self.store.replace(&self.key, &tag, record.encode()?).await? {
                ReplaceOutcome::Replaced(next) => self.tag = next,
                ReplaceOutcome::Conflict => return Ok(false),
            }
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
pub struct RetirementWrite {
    key: ObjectKey,
    retirement: Retirement,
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

    async fn merge_existing_retirement(&self, store: &UnitStore) -> Result<(bool, bool, bool, bool, bool)> {
        let Some((existing_bytes, tag)) = store.get_tagged(&self.key).await? else { return Ok((false, false, false, false, false)); };
        let existing = Retirement::decode(&existing_bytes)?;
        let Some(merged) = existing.join(&self.retirement) else { return Ok((true, false, false, false, false)); };
        let same = merged == existing;
        let replaced = !same && matches!(store.replace(&self.key, &tag, merged.encode()?).await?, ReplaceOutcome::Replaced(_));
        Ok((true, true, same, replaced, !merged.retired.is_empty()))
    }

    async fn record_once(&self, store: &UnitStore) -> Result<Option<bool>> {
        let created = matches!(store.create(&self.key, self.bytes.clone()).await?, CreateOutcome::Created(_));
        let (has_existing, merged_present, merged_same, replaced, retired_non_empty) = if created {
            (false, false, false, false, !self.retirement.retired.is_empty())
        } else {
            self.merge_existing_retirement(store).await?
        };
        match drop_step::retirement_cas_step(created, has_existing, merged_present, merged_same, replaced, retired_non_empty) {
            drop_step::RecordCasOutcome::Done(retired) => Ok(Some(retired)),
            drop_step::RecordCasOutcome::Retry => Ok(None),
            drop_step::RecordCasOutcome::Conflict => Err(StorageError::ConflictingObject(self.key.to_string()).into()),
        }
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
    pub fn prepare(&self, database: Uuid) -> Result<Option<RetirementWrite>> {
        if self.is_empty() { return Ok(None); }
        let key = CollectionKey::Retirement { database, identity: self.identity() }.encode()?;
        Ok(Some(RetirementWrite { key, retirement: self.clone(), bytes: self.encode()? }))
    }

    fn identity(&self) -> RegisteredRoot { (self.at, self.root) }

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
        let retired: BTreeSet<&ObjectKey> = self.retired.iter().map(RetiredObject::key).collect();
        self.seals.extend(seals.into_iter().filter(|(key, _)| key_step::keep_recorded_seal(retired.contains(key), rtdb_unit_store::unit_name::is_unit(key))));
        self
    }

    /// The seal of each object that the record knows one of.
    pub fn recorded_seals(&self) -> BTreeMap<ObjectKey, UnitSeal> { self.seals.iter().cloned().collect() }

    pub fn is_empty(&self) -> bool {
        key_step::is_record_empty(self.retired.is_empty(), self.added.is_empty())
    }

    /// The one merge of two records of one root identity `(at, root)`, or `None` for different roots or a reserved addition. A compatible record
    /// written again (a republished root, a retried write after a crash) is absorbed, and the order of writes does not
    /// matter: the join is idempotent, commutative and associative, with an added object never retired (K11). These are
    /// `Logkeeper.Settlement.Verdict.join_{idem,comm,assoc}` and `Writer.step_absorbed` as the root record
    /// (`RTDB.Writer.RootLife`) reads them; a root's retirement itself is the CutView floor passing it (`RootLife.retired`).
    pub fn join(&self, other: &Retirement) -> Option<Retirement> {
        if self.identity() != other.identity() { return None; }
        let (one, more) = (Names::of(self), Names::of(other));
        let Joined { retired, added, reserved, seals } = object_names::join(one.side(), more.side(), RetiredObject::key)?;
        Some(Self { format: COLLECTION_FORMAT, at: self.at, root: self.root, retired, added, seals, reserved })
    }

    /// Whether the record adds nothing that is reserved for its erase.
    fn adds_nothing_reserved(&self) -> bool {
        object_names::none_reserved(&self.added.iter().collect::<Vec<_>>(), &self.reserved, RetiredObject::key)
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
        if !key_step::format_matches(header.format, COLLECTION_FORMAT) {
            return Err(Anomaly::from_code(
                crate::errors::RETIREMENT_FORMAT,
                format!("Retirement record format {} is not known to this node", header.format),
            ));
        }
        let retirement: Self = serde_json::from_slice(bytes).map_err(|_| malformed_retirement())?;
        if !retirement.adds_nothing_reserved() { return Err(malformed_retirement()); }
        if retirement.seals.iter().any(|(key, _)| !rtdb_unit_store::unit_name::is_unit(key)) {
            return Err(malformed_retirement());
        }
        for object in retirement.retired.iter().chain(retirement.added.iter()) {
            object.validate()?;
        }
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
    pub lease_deadline: rtdb_log::WitnessedDeadline,
    pub retired: BTreeSet<RetiredObject>,
}

impl FinalRetirement {
    pub fn new(
        database: Uuid, ending: DisposalEnd, lease_deadline: rtdb_log::WitnessedDeadline, retired: BTreeSet<RetiredObject>,
    ) -> Self {
        Self { format: COLLECTION_FORMAT, database, ending, lease_deadline, retired }
    }

    pub fn from_keys(
        database: Uuid, ending: DisposalEnd, lease_deadline: rtdb_log::WitnessedDeadline,
        retired: impl IntoIterator<Item = ObjectKey>,
    ) -> Result<Self> {
        let retired = retired.into_iter().map(RetiredObject::from_key).collect::<Result<BTreeSet<_>>>()?;
        Ok(Self::new(database, ending, lease_deadline, retired))
    }

    /// The database that nothing reads again, when a declared loss released its roots. `None` while the last write of its
    /// fenced writer can still land. A dropped one waits for its [`DisposalSettled`].
    pub fn unread_loss(&self, now: rtdb_log::Witnessed) -> Option<rtdb_log::deadline::UnreadHead> {
        if self.ending != DisposalEnd::DeclaredLoss { return None; }
        rtdb_log::deadline::UnreadHead::of_settled(self.database, self.lease_deadline, now)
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
        if record.database != expected_database {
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
    pub lease_deadline: rtdb_log::WitnessedDeadline,
}

impl From<Completion> for DisposalSettled {
    fn from(made: Completion) -> Self {
        Self { end: made.end, lease_deadline: rtdb_log::WitnessedDeadline::from_micros(made.until) }
    }
}

impl From<DisposalSettled> for Completion {
    fn from(record: DisposalSettled) -> Self { Self { end: record.end, until: record.lease_deadline.as_micros() } }
}

impl From<LogKeysRetired> for Completion {
    fn from(proof: LogKeysRetired) -> Self { Self { end: proof.end, until: proof.lease_deadline.as_micros() } }
}

impl DisposalSettled {
    /// What this receipt proves of `database`, the one it was read for: nothing reads it again. `None` while its writer's last write can still land.
    pub fn unread(&self, database: Uuid, now: rtdb_log::Witnessed) -> Option<rtdb_log::deadline::UnreadHead> {
        rtdb_log::deadline::UnreadHead::of_settled(database, self.lease_deadline, now)
    }
}

/// The checked terminal chain settled or a complete regional sweep accounted for unknown ancestry.
/// Its leases end by `lease_deadline`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogKeysRetired {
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

/// The pending lease is durable. Before the log accepts it, the ledger must
/// also account for the keepers of the exact key that the listing found.
#[derive(Debug)]
pub struct RegisteredSegment {
    database: Uuid,
    segment: SegmentId,
    barrier_base: Lsn,
    drop_limit: Lsn,
}

/// Passive IO owner of the unified plaintext `collection/` family.
pub struct CollectionRecords<'a> {
    store: &'a UnitStore,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod create_doubt;
use create_doubt::{CREATES, CreateDoubt};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod demand_run;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod disposal_step;
pub use disposal_step::DisposalEnd;
use disposal_step::{Completion, Receipt};
use drop_gate::{Gate, Opening};
use key_sweep::Swept;
use object_names::Joined;
mod ending;
pub use ending::StoredEnding;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod drop_gate;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod frontier;
pub mod keeper_release;
use keeper_release::{DropsCompleted, journal_settles_log};
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_leases;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_sweep;
pub use key_leases::LeaseScope;
#[cfg(test)]
use key_leases::MAX_RETIRED_KEY_LEASES;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod late_claim;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod late_key;
mod late_writes;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lease_edit_run;
pub use late_writes::LateWrites;
mod lost_cut;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lost_cut_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod object_names;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod release;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod release_row_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod retirement;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod send_drop_run;
mod staged_payload;
pub use retirement::{SegmentExtent, SegmentRetirementState, SweepStep, settles_before_barrier, sweep_step};
#[cfg(test)]
use retirement::SEGMENT_RETIREMENT_FORMAT;
use retirement::{Edit as DropEdit, Live as LiveDrop, extent_matches};
pub use lost_cut::{LostCut, MAX_LOST_PINS, PinsLost};
pub use staged_payload::StagedPayloadKey;

type KeeperReceipt = rtdb_log::KeeperJournaled<SegmentKeepers>;

impl SegmentExtent {
    pub fn fenced(genesis: &logkeeper_contract::SegmentGenesis, end: logkeeper_contract::Lsn) -> Self {
        use logkeeper_contract::Predecessor;

        let begins_log = matches!(&genesis.predecessor, Predecessor::Empty { .. });
        let predecessor = match &genesis.predecessor {
            Predecessor::Segment { id, .. } => Some(id.0),
            Predecessor::Checkpoint(cp) if cp.log_ref.same_log(&genesis.log_ref) => Some(cp.genesis().id().0),
            _ => None,
        };
        Self { base: genesis.base.0, end: end.0, begins_log, predecessor }
    }
}

/// A single segment journal row with the keeper's witnessed lease deadline.
pub type SegmentRetirement = retirement::Row<rtdb_log::WitnessedDeadline>;

impl SegmentRetirement {
    fn decode(bytes: &[u8]) -> Result<Self> {
        let record: Self = serde_json::from_slice(bytes).map_err(|_| malformed_retirement())?;
        if !retirement::well_formed(record) {
            return Err(malformed_retirement());
        }
        Ok(record)
    }

    fn encode(self) -> Result<Bytes> {
        serde_json::to_vec(&self).map(Bytes::from).map_err(|_| malformed_retirement())
    }
}

/// The segments that `standing` or a row of `journal` names and that no settled row ended.
fn owed_a_drop(standing: impl Iterator<Item = u128>, journal: &[(Uuid, SegmentRetirement)]) -> BTreeSet<u128> {
    let standing: Vec<u128> = standing.collect();
    drop_gate::owed(&standing, journal, |segment| segment.as_u128()).into_iter().collect()
}

/// The first position without a gap-free covering set of settled, expired segment keys.
/// A pending, withdrawn, or unexpired overlapping extent (including an unsettled empty segment)
/// can still hold its own copy of the range.
///
/// Without an authenticated beginning the frontier stays at one.
/// Only evidence in this journal can advance the physical frontier.
pub fn segment_collection_frontier(
    now: rtdb_log::Witnessed,
    retirements: &[(Uuid, SegmentRetirement)],
) -> logkeeper_contract::Lsn {
    logkeeper_contract::Lsn(frontier::collection(
        retirements, |id| id.as_u128(), |until| until.judge(now) == rtdb_log::DeadlineVerdict::Past,
    ))
}

/// The extent of one segment of an ended log. A segment whose genesis no keeper answers for never begins the log: what
/// lies before it is unknown, so only [`LogKeysRetired`] accounts for such a log.
fn terminal_extent(candidate: &rtdb_log::database_scope::TerminalSegment) -> SegmentExtent {
    match candidate.opened() {
        Some(segment) => SegmentExtent::fenced(&segment.genesis, candidate.end()),
        None => SegmentExtent { base: candidate.base().0, end: candidate.end().0, begins_log: false, predecessor: None },
    }
}

/// A complete key listing accounts for all segments at its checked end.
/// Otherwise the journal must cover every row through the exact final
/// identity, even when the last segment has no durable position of its own.
fn ended_log_deadline(
    end: u64,
    terminal: Uuid,
    retirements: &[(Uuid, SegmentRetirement)],
    whole: Option<LogKeysRetired>,
) -> Option<rtdb_log::WitnessedDeadline> {
    if let Some(whole) = whole {
        return Completion::from(whole).at(end).map(rtdb_log::WitnessedDeadline::from_micros);
    }
    frontier::terminal(
        terminal.as_u128(), end, retirements, |id| id.as_u128(), rtdb_log::WitnessedDeadline::as_micros,
    ).map(rtdb_log::WitnessedDeadline::from_micros)
}

/// What the drop journal says of a log that ended in a declared loss.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LostLog {
    /// The loss names no segment, so nothing says which keys are left.
    Unnamed,
    /// A segment, sealed or lost, has no acknowledged drop.
    Held,
    /// Every segment's key is tombstoned in both regions, and every lease on one ends by this deadline.
    Settled(rtdb_log::WitnessedDeadline),
}

/// Maximum rows discovered, read, followed or returned to the writer in one journal turn.
pub const MAX_SEGMENT_DROP_RETRIES_PER_PASS: usize = 16;

/// Scheduling budget for one regional probe, follow with readback, or keeper handover.
/// Expiry abandons the reply. A landed mutation remains discoverable under the same durable hold.
const KEY_RECOVERY_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

async fn recover_key_step<T>(log: &DatabaseLog, work: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    logkeeper_effects::within(log.monotonic().as_ref(), KEY_RECOVERY_WAIT, work).await
        .unwrap_or_else(|| Err(rtdb_log::log_error(Refusal::Unreachable)))
}

enum RecoveryEvent {
    Probed(usize, rtdb_log::SegmentKeyState),
    HandedOver(Result<Option<Uuid>>),
}

type RecoveryWork<'a> = futures::stream::FuturesUnordered<futures::future::BoxFuture<'a, RecoveryEvent>>;

/// One pass owns the scanned prefix and separates new confirmations from durable publications.
#[derive(Default)]
struct LeaseRecovery {
    pending: Vec<Uuid>,
    scanned: BTreeMap<usize, bool>,
    cursor: usize,
    follows: usize,
    batch: Vec<Uuid>,
    published: Vec<Uuid>,
    failure: Option<Anomaly>,
}

impl LeaseRecovery {
    /// The row decoder bounds the pass. Each name can reach handover independently.
    fn start_probes<'a>(&self, log: &'a DatabaseLog, work: &RecoveryWork<'a>) {
        use rtdb_log::SegmentKeyState;

        for (index, &id) in self.pending.iter().enumerate() {
            work.push(Box::pin(async move {
                // A timed-out probe fills its slot without authorizing a follow.
                let probe = log.segment_key_state(&log.db, SegmentId(id.as_u128()));
                let state = logkeeper_effects::within(log.monotonic().as_ref(), KEY_RECOVERY_WAIT, probe).await
                    .unwrap_or(SegmentKeyState::Inaccessible(Refusal::Unreachable));
                RecoveryEvent::Probed(index, state)
            }));
        }
    }

    fn note_handover(&mut self, result: Result<Option<Uuid>>) {
        match result {
            Ok(Some(id)) => self.batch.push(id),
            Ok(None) => {}
            Err(error) => record_recovery_error(&mut self.failure, error),
        }
    }
}

/// A scheduling hint only. The age and checkpoint implement Brent's cycle detection across
/// process restarts without accumulating every provider token. A partial traversal never clears dues.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DropScan {
    after: rtdb_blob::ListContinuation,
    checkpoint: rtdb_blob::ListContinuation,
    interval: u64,
    age: u64,
    pending: usize,
}

impl DropScan {
    fn restore(bytes: Option<&Bytes>) -> Result<Option<Self>> {
        let Some(bytes) = bytes else { return Ok(None) };
        let (_, saved) = serde_json::from_slice::<(Uuid, Option<Self>)>(bytes).map_err(|_| malformed_retirement())?;
        let Some(scan) = saved else { return Ok(None) };
        if !drop_step::resumable_scan(
            !scan.after.as_str().is_empty(), !scan.checkpoint.as_str().is_empty(), scan.interval.is_power_of_two(),
            scan.age, scan.interval, scan.pending, MAX_SEGMENT_DROP_RETRIES_PER_PASS,
        ) {
            return Err(malformed_retirement());
        }
        Ok(Some(scan))
    }

    fn advance(previous: Option<Self>, after: rtdb_blob::ListContinuation, pending: usize) -> Result<Self> {
        if after.as_str().is_empty() { return Err(malformed_retirement()); }
        let lap = previous.as_ref().map(|old| collection_w40_step::Lap { age: old.age, interval: old.interval });
        let repeats = previous.as_ref().is_some_and(|old| old.after == after || old.checkpoint == after);
        match (collection_w40_step::turn(lap, repeats), previous) {
            (collection_w40_step::Turn::Checkpoint { interval }, _) =>
                Ok(Self { checkpoint: after.clone(), after, interval, age: 0, pending }),
            (collection_w40_step::Turn::Further { age }, Some(old)) => Ok(Self { after, age, pending, ..old }),
            (collection_w40_step::Turn::Further { .. } | collection_w40_step::Turn::Refused, _) => Err(malformed_retirement()),
        }
    }
}

/// The databases that go on from the ended log of `head`.
fn named_successors(head: &logkeeper_contract::Versioned<logkeeper_contract::Head>) -> Result<Vec<Uuid>> {
    use rtdb_log::ended::{HeadEnd, head_end};

    match head_end(head).map_err(rtdb_log::log_error)? {
        Some(HeadEnd::Split { children }) => Ok(children.into_iter().map(|child| child.successor.db).collect()),
        Some(HeadEnd::Lost { successor }) => Ok(successor.into_iter().map(|successor| successor.db).collect()),
        Some(HeadEnd::Dropped | HeadEnd::Decided(_)) => Ok(Vec::new()),
        None => Err(rtdb_log::log_error(Refusal::InvalidBasis)),
    }
}

/// How many rows of the segment journal one pass reads at once.
const SEGMENT_JOURNAL_READS: usize = 16;

/// Returns the immediate same-database predecessor `(id, base, end)` named by `segment`'s genesis,
/// or `None` if `segment` begins this database's log or its checkpoint is of another one.
pub fn immediate_local_predecessor(
    segment: &SegmentRef,
    db: &DbRef,
) -> Option<(SegmentId, u64, u64)> {
    match &segment.genesis.predecessor {
        logkeeper_contract::Predecessor::Segment { id, base, end, .. } => {
            Some((*id, base.0, end.0))
        }
        logkeeper_contract::Predecessor::Checkpoint(cp) if rtdb_log::log_address::names(&cp.log_ref, db) => {
            let header = cp.genesis();
            Some((header.id(), header.base.0, cp.through.0))
        }
        _ => None,
    }
}

/// Whether `retirements` already tiles every local predecessor strictly before `segment`,
/// authorizing a live drop of `segment` without risking an unjournalled predecessor gap (F06-09).
pub fn predecessor_drop_admitted(
    retirements: &[(Uuid, SegmentRetirement)],
    segment: &SegmentRef,
    db: &DbRef,
    extent: SegmentExtent,
) -> bool {
    match drop_step::admit_predecessor_extent(
        segment.consistent(),
        rtdb_log::log_address::names(segment.log_ref(), db),
        extent == SegmentExtent::fenced(&segment.genesis, Lsn(extent.end)),
        extent.begins_log,
    ) {
        drop_step::PredecessorAdmit::Invalid => return false,
        drop_step::PredecessorAdmit::BeginsLog => return true,
        drop_step::PredecessorAdmit::CheckJournal => {}
    }
    let Some((pred_id, pred_base, pred_end)) = immediate_local_predecessor(segment, db) else {
        return false;
    };
    journal_tiles_predecessor_prefix(retirements, Uuid::from_u128(pred_id.0), pred_base, pred_end)
}

/// Whether the durable drop journal alone proves a gap-free `Settled` prefix covering every
/// position from an authenticated local log start (`begins_log == true`) through `barrier_end`
/// (with `barrier` itself `Settled` at `[barrier_base..=barrier_end]` and zero `Pending` or
/// withdrawn rows overlapping `..=barrier_end` or `barrier`).
///
/// Fast-path guard for purged-barrier recovery and live drop admission: returns `true` on normal
/// logs where all segments through `barrier` already settled oldest-first, avoiding any key-home
/// scan; returns `false` whenever an earlier segment (such as a live `S1` behind a purged `S2`) or
/// overlapping copy is missing from the journal or unsettled.
pub fn journal_tiles_predecessor_prefix(
    retirements: &[(Uuid, SegmentRetirement)],
    barrier: Uuid,
    barrier_base: u64,
    barrier_end: u64,
) -> bool {
    frontier::predecessor(barrier.as_u128(), barrier_base, barrier_end, retirements, |id| id.as_u128())
}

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
        &self, database: Uuid, authority: AppendAuthority, root: RegisteredRoot,
    ) -> Result<Option<StagedRoot>> {
        let epoch = authority.epoch.0;
        let (winner, staged) = self.edit_roots(database, epoch, RootEdit::Stage(root)).await?;
        Ok(winner.and(staged))
    }

    /// The predecessor's certified complete object binds this observation to a cut.
    pub async fn cover_boundary(
        &self, database: Uuid, authority: AppendAuthority, root: RegisteredRoot, checkpoint: &logkeeper_contract::Checkpoint,
    ) -> Result<Option<RegisteredRoot>> {
        let record = sealed_root(database, root, checkpoint)?;
        self.observe_boundary(database, authority, record, true).await
    }

    pub async fn wake_checkpoint(
        &self, database: Uuid, authority: AppendAuthority, root: RegisteredRoot, checkpoint: &logkeeper_contract::Checkpoint,
    ) -> Result<Option<RegisteredRoot>> {
        self.observe_boundary(database, authority, sealed_root(database, root, checkpoint)?, false).await
    }

    async fn observe_boundary(
        &self, database: Uuid, authority: AppendAuthority, record: CoveredRoot, requires_stage: bool,
    ) -> Result<Option<RegisteredRoot>> {
        self.edit_roots(database, authority.epoch.0, RootEdit::Boundary { record, requires_stage }).await.map(|(winner, _)| winner)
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
        let mut backoff = self.store.cas_backoff();
        let mut in_doubt = None;
        let mut creates = CreateDoubt::none();
        loop {
            backoff.wait().await;
            if rtdb_buggify::buggify!("reclaim_ledger::delay_root_edit") {
                rtdb_effects::yield_now().await;
            }
            let observed = match self.read_root_edit(database, &key, &mut creates, in_doubt).await? {
                ControlFlow::Break(answer) => return Ok(answer),
                ControlFlow::Continue(observed) => observed,
            };
            match self.send_root_edit(database, &key, epoch, edit, observed, creates.is_open()).await? {
                ControlFlow::Break(answer) => return Ok(answer),
                ControlFlow::Continue(pending) => in_doubt = pending,
            }
        }
    }

    async fn read_root_edit(
        &self, database: Uuid, key: &ObjectKey, creates: &mut CreateDoubt, in_doubt: Option<(RootWrite, RootAnswer)>,
    ) -> Result<ControlFlow<RootAnswer, Option<ObservedRoot>>> {
        let observed = observe_root(self.store, key).await.map_err(|error| {
            if creates.unknown_on_read_error(in_doubt.is_some()) {
                rtdb_store::register::outcome_unknown(
                    format!("Read-back to settle a root register write for {database} failed: {error}"),
                )
            } else {
                error
            }
        })?;
        let unanswered = in_doubt.as_ref().is_some_and(|(write, _)| write.predecessor.is_none());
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
        if edited.register() == current { return Ok(ControlFlow::Break(answer)); }
        let write = RootWrite::schedule(&edited, observed.as_ref())?;
        let reply = write.send(self.store, key).await;
        match key_step::root_reply_step(reply, write, answer, open) {
            RootOutcome::Applied(answer) => Ok(ControlFlow::Break(answer)),
            RootOutcome::Retry(pending) => Ok(ControlFlow::Continue(pending)),
            RootOutcome::Uncertain(error) => Err(rtdb_store::register::outcome_unknown(
                format!("A root register create for {database} is still in flight, and the next was refused: {error}"),
            )),
            RootOutcome::Failed(error) => Err(error),
        }
    }

    /// Projects one opened writer's roots. A withheld root the register no longer holds is refused `ROOT_RELEASED` and
    /// the register stands: a delayed edit of the previous writer can release it after recovery chose it, and holding it
    /// again would not bring back a file collection deleted in between. The second answer is there where the register now
    /// holds the root this writer stages.
    pub async fn register_writer_roots(
        &self, database: Uuid, authority: AppendAuthority, roots: &WriterRoots<'_>,
    ) -> Result<(Option<RegisteredRoot>, Option<StagedRoot>)> {
        self.edit_roots(database, authority.epoch.0, RootEdit::Writer {
            history: roots.history, newest: roots.newest, staging: roots.staging, required: &roots.required,
            withheld: roots.withheld(),
        }).await
    }

    /// Refuses with `ROOT_REGRESSED` a head that `authority` seals at `through` and whose [`Self::park_checkpoint`] would
    /// lower the newest covered cut, and with `WRITER_FENCED` a writer that a later one has replaced in the register. A
    /// park asks before its fence, so the refusal leaves a Hot head, its log and its writer. A restore asks before its
    /// claim and before its record, so the refusal leaves the parked head. The answer is one read of the register:
    /// [`ParkAdmission`] says until when it holds, for whom, and what checks it again.
    pub async fn admit_park(&self, database: Uuid, authority: AppendAuthority, through: u64) -> Result<ParkAdmission> {
        let (register, epoch) = (self.read_root_register(database).await?.unwrap_or_default(), authority.epoch.0);
        register.admit_park(database.as_u128(), epoch, through)
            .map_err(|refused| refused_edit(database, epoch, &register, refused))
    }

    /// Registers a sealed head as the one covered root. `stored` exists only once the checkpoint's object is written under
    /// this epoch's claim, so the register never names an object that a recovery cannot open. `admission` says that
    /// the caller asked before its seal, and the edit decides again on the register it reads.
    pub async fn park_checkpoint(
        &self, database: Uuid, authority: AppendAuthority, root: RegisteredRoot, checkpoint: &logkeeper_contract::Checkpoint,
        admission: ParkAdmission, stored: ParkedObject,
    ) -> Result<()> {
        let record = stored.registration(database.as_u128(), authority.epoch.0, root, checkpoint, admission)
            .map_err(|refusal| Anomaly::from_code(crate::errors::ROOT_REGISTRY, match refusal {
                parked::ParkRefusal::Checkpoint => "The checkpoint must name a root at this database and physical cut",
                parked::ParkRefusal::Admission => "The sealed head was admitted for another writer or cut",
                parked::ParkRefusal::Storage => "The stored root object belongs to another sealed head",
            }))?;
        self.edit_roots(database, authority.epoch.0, RootEdit::Park(record)).await.map(drop)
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
    pub async fn delete_root_register(&self, ended: &StoredEnding, time: &rtdb_log::KeeperTime) -> Result<()> {
        let database = ended.database();
        let disposed = self.is_disposed(database).await?;
        if disposed && key_step::should_retire_disposed_payloads(disposed, self.awaits_lost_cut(ended).await?) {
            self.retire_disposed_payloads(database, time).await?;
        }
        let key = CollectionKey::RootRegister { database }.encode()?;
        delete_missing_ok(self.store, &key).await
    }

    async fn retire_disposed_payloads(&self, database: Uuid, time: &rtdb_log::KeeperTime) -> Result<()> {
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
                if payload.seal.lineage.0 != founder.into_bytes() {
                    return Err(Anomaly::from_code(crate::errors::COLLECTION_KEY, "The disposed database holds staged custody of a foreign lineage"));
                }
                self.retire_staged_payload(database, payload, time).await?;
            }
        }
        Ok(())
    }

    // --- Retirement (monotone, unfenced) ---

    /// Joins `retirement` under `collection/retired/<db>/<at>-<root>`.
    pub async fn write_retirement(&self, database: Uuid, retirement: &Retirement) -> Result<()> {
        if let Some(write) = retirement.prepare(database)? {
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
        let mut keys: Vec<ObjectKey> = self.store.list(Some(&prefix)).await?.into_iter().map(|object| object.key).collect();
        keys.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        let store = self.store;
        Ok(futures::stream::try_unfold(keys.into_iter(), move |mut keys| async move {
            for key in keys.by_ref() {
                let CollectionKey::Retirement { identity, .. } = CollectionKey::parse(&key, database)? else {
                    return Err(bad_key(&key, "unexpected key under retired prefix"));
                };
                let bytes = match store.read_object(&key, ObjectRead::Fresh).await {
                    Ok(bytes) => bytes,
                    Err(StorageError::MissingObject(_)) => continue,
                    Err(error) => return Err(error.into()),
                };
                let record = Retirement::decode(&bytes)?;
                if record.identity() != identity {
                    return Err(bad_key(&key, "retirement identity disagrees with its key"));
                }
                return Ok(Some(((key, record), keys)));
            }
            Ok(None)
        }))
    }

    /// Capture puncture evidence with the candidate set in one register revision.
    /// A concurrent collector or publisher won the race on None. Re-list before deciding.
    pub async fn prepare_settlement(
        &self, key: &ObjectKey, observed: &Retirement, seals: Vec<(ObjectKey, UnitSeal)>,
    ) -> Result<Option<RetirementSettlement<'a>>> {
        let Some((bytes, tag)) = self.store.get_tagged(key).await? else { return Ok(None) };
        let mut current = Retirement::decode(&bytes)?;
        if &current != observed { return Ok(None); }
        current.seals.extend(seals);
        // The same name cannot change sealing identity across retries.
        if !current.seals_each_name_once() { return Err(malformed_retirement()); }
        let tag = if !drop_step::seals_require_replace(current == *observed) {
            tag
        } else {
            match self.store.replace(key, &tag, current.encode()?).await? {
                ReplaceOutcome::Replaced(tag) => tag,
                ReplaceOutcome::Conflict => return Ok(None),
            }
        };
        Ok(Some(RetirementSettlement { store: self.store, at: current.at, key: key.clone(), tag, seals: current.seals.into_iter().collect() }))
    }

    /// Recompute the decision against the observed row after every lost CAS.
    /// A retry cannot create a missing row or send against an older admission.
    async fn edit_segment_drop(
        &self, database: Uuid, segment: Uuid, edit: DropEdit<rtdb_log::WitnessedDeadline>,
    ) -> Result<Option<SegmentRetirement>> {
        let key = CollectionKey::SegmentRetirement { database, segment }.encode()?;
        let mut backoff = self.store.cas_backoff();
        loop {
            backoff.wait().await;
            if matches!(edit, DropEdit::Send(_, _)) && rtdb_buggify::buggify!("reclaim_ledger::delay_segment_drop_registration") {
                rtdb_effects::yield_now().await;
            }
            if let std::ops::ControlFlow::Break(row) = self.try_segment_drop(&key, edit).await? {
                return Ok(row);
            }
        }
    }

    async fn try_segment_drop(
        &self, key: &ObjectKey, edit: DropEdit<rtdb_log::WitnessedDeadline>,
    ) -> Result<std::ops::ControlFlow<Option<SegmentRetirement>>> {
        use drop_step::JournalWrite;
        use std::ops::ControlFlow;

        let observed = self.store.get_tagged(key).await?;
        let current = observed.as_ref().map(|(bytes, _)| SegmentRetirement::decode(bytes)).transpose()?;
        let proposed = retirement::decide(current, edit).map_err(|_| malformed_retirement())?;
        let tag = observed.map(|(_, tag)| tag);
        let installed = match drop_step::journal_write_step(proposed, proposed == current, tag) {
            JournalWrite::Complete(row) => return Ok(ControlFlow::Break(row)),
            JournalWrite::Create(row) => matches!(self.store.create(key, row.encode()?).await?, CreateOutcome::Created(_)),
            JournalWrite::Replace(row, tag) => matches!(self.store.replace(key, &tag, row.encode()?).await?, ReplaceOutcome::Replaced(_)),
        };
        Ok(if installed { ControlFlow::Break(proposed) } else { ControlFlow::Continue(()) })
    }

    /// Record outstanding work without creating live sender authority.
    /// Retain the strongest authenticated ancestry and any existing deadline.
    pub async fn record_outstanding_segment_drop(
        &self, database: Uuid, segment: Uuid, extent: SegmentExtent,
    ) -> Result<SegmentRetirement> {
        self.edit_segment_drop(database, segment, DropEdit::Observe(extent)).await?.ok_or_else(malformed_retirement)
    }

    /// Seed a settled extent for collection fixtures.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn settle_segment_drop(
        &self, database: Uuid, segment: Uuid, extent: SegmentExtent, leases_until: rtdb_log::WitnessedDeadline,
    ) -> Result<()> {
        self.edit_segment_drop(database, segment, DropEdit::Settle(extent, leases_until)).await?
            .map(drop).ok_or_else(malformed_retirement)
    }

    /// Reads the drop journal for this exact database, segment and fenced extent.
    pub async fn segment_drop(
        &self, database: Uuid, segment: Uuid, extent: SegmentExtent,
    ) -> Result<Option<SegmentRetirementState<rtdb_log::WitnessedDeadline>>> {
        let key = CollectionKey::SegmentRetirement { database, segment }.encode()?;
        let Some((bytes, _)) = self.store.get_tagged(&key).await? else { return Ok(None) };
        let record = SegmentRetirement::decode(&bytes)?;
        if !extent_matches(record.extent, extent) {
            return Err(malformed_retirement());
        }
        Ok(Some(record.state))
    }

    /// Load unsettled rows ordered oldest-first by extent.
    pub async fn outstanding_segment_drops(&self, database: Uuid) -> Result<Vec<(Uuid, SegmentRetirement)>> {
        let mut records: Vec<_> = self.segment_retirements(database).await?.into_iter()
            .filter(|(_, record)| record.state.deadline().is_none())
            .collect();
        records.sort_unstable_by_key(|(segment, record)| (record.extent.base, record.extent.end, *segment));
        Ok(records)
    }

    /// The segments of a database with a live `head` whose drop is still owed: those that a head installed, the one that
    /// `head` names, and each unsettled row of the journal, less what the journal settled.
    ///
    /// The order of the two reads matters. A drop stores its journal row before the installed record forgets the segment, so
    /// a segment that has left the record is already in the journal. A segment in neither never held a record, or its key was
    /// found by a listing, which needs no description of it.
    pub async fn segments_owed_a_drop(&self, log: &DatabaseLog, head: &logkeeper_contract::Head) -> Result<BTreeSet<u128>> {
        let named = match head {
            logkeeper_contract::Head::Open { genesis, .. } => Some(genesis.id().0),
            logkeeper_contract::Head::Sealed { .. } => head.checkpoint().map(|checkpoint| checkpoint.genesis().id().0),
            logkeeper_contract::Head::Ended { .. } => return Ok(BTreeSet::new()),
        };
        let installed = log.installed_keepers().await.map_err(rtdb_log::log_error)?;
        let journal = self.segment_retirements(log.database()).await?;
        Ok(owed_a_drop(installed.iter().map(|kept| kept.segment.0).chain(named), &journal))
    }

    /// Loads the retirement evidence independently of Logkeeper's predecessor descriptions.
    /// Every call lists the journal, so a row that is gone is not in the answer.
    pub async fn segment_retirements(&self, database: Uuid) -> Result<Vec<(Uuid, SegmentRetirement)>> {
        let prefix = CollectionKind::SegmentRetirement.of(database)?.into_key();
        let mut records = Vec::new();
        let mut walk = rtdb_blob::ListingWalk::begin();
        while let Some(after) = walk.asks() {
            let page = self.store.list_page(&prefix, after, rtdb_blob::DEFAULT_LIST_PAGE_LIMIT).await?;
            walk.advance(page.next, Some(&prefix))?;
            for row in self.segment_rows(database, &page.entries).await { records.push(row?); }
        }
        Ok(records)
    }

    /// The listed rows of the segment journal, in the order of the listing, each with its own error.
    async fn segment_rows(&self, database: Uuid, listed: &[rtdb_blob::BlobMeta]) -> Vec<Result<(Uuid, SegmentRetirement)>> {
        let mut rows = Vec::with_capacity(listed.len());
        for listed in listed.chunks(SEGMENT_JOURNAL_READS) {
            rows.extend(futures::future::join_all(listed.iter().map(|row| self.segment_row(database, row))).await);
        }
        rows
    }

    /// One listed row. A settled one that this process read under the listed tag is not read again: rows stay until the
    /// disposal of the database, and only a refined extent, which gives the row another tag, still changes it.
    async fn segment_row(&self, database: Uuid, listed: &rtdb_blob::BlobMeta) -> Result<(Uuid, SegmentRetirement)> {
        let CollectionKey::SegmentRetirement { segment, .. } = CollectionKey::parse(&listed.key, database)? else {
            return Err(bad_key(&listed.key, "unexpected key under segment retirement prefix"));
        };
        if let Some(bytes) = self.store.remembered_row(&listed.key, &listed.tag) {
            return Ok((segment, SegmentRetirement::decode(&bytes)?));
        }
        let Some((bytes, tag)) = self.store.get_tagged(&listed.key).await? else {
            return Err(StorageError::MissingObject(listed.key.to_string()).into());
        };
        let row = SegmentRetirement::decode(&bytes)?;
        if drop_step::should_remember_settled_row(row.state.deadline().is_some()) { self.store.remember_row(listed.key.clone(), tag, bytes); }
        Ok((segment, row))
    }

    /// Terminal deletion and a live sender cannot pass an incomplete predecessor.
    async fn acknowledge_segment_drop(
        &self, log: &DatabaseLog, extent: SegmentExtent, acknowledgement: RegionalSegmentDrop,
    ) -> Result<()> {
        if self.advance_segment_drop(log, extent, acknowledgement).await? != DropDisposition::Dropped {
            return Err(rtdb_log::log_error(Refusal::Busy));
        }
        Ok(())
    }

    /// Records settlement only after the exact key and its recovery slots acknowledge retirement.
    async fn advance_segment_drop(
        &self, log: &DatabaseLog, extent: SegmentExtent, acknowledgement: RegionalSegmentDrop,
    ) -> Result<DropDisposition> {
        let recovery = log.retire_segment_recovery(acknowledgement, Lsn(extent.base), Lsn(extent.end));
        let Some(segment) = recover_key_step(log, recovery).await? else { return Ok(DropDisposition::Pending); };
        if extent.base > extent.end { recover_key_step(log, self.take_over_listed(log, segment)).await?; }
        let until = recover_key_step(log, log.segment_key_lease_deadline()).await?;
        let settlement = self.edit_segment_drop(log.database(), Uuid::from_u128(segment.0), DropEdit::Settle(extent, until));
        recover_key_step(log, settlement).await?.ok_or_else(malformed_retirement)?;
        Ok(DropDisposition::Dropped)
    }

    /// Recheck a prepared send or admit and prepare fresh work, always below `basis`, which the caller decided for this
    /// attempt. A prepared send names no checkpoint of its own, so it goes out again under the root registered now.
    /// The preparation callback runs only after predecessor and keeper admission and must complete before sender
    /// authority is installed. It answers with the archive's account of the segment, which must cover all of it: the basis
    /// answers a recovery, and the archive answers whoever still asks for a frame.
    pub async fn drop_journalled_segment<Prepare>(
        &self, log: &DatabaseLog, segment: &SegmentRef, end: Lsn, basis: &TrimBasis,
        unheld: &dyn logkeeper_contract::UnheldSource, prepare: impl FnOnce() -> Prepare + Send,
    ) -> std::result::Result<DropDisposition, DropCoveredError>
    where
        Prepare: std::future::Future<Output = Result<KeptRecords>> + Send,
    {
        let segment_id = Uuid::from_u128(segment.id.0);
        let extent = SegmentExtent::fenced(&segment.genesis, end);
        let state = self.segment_drop(log.database(), segment_id, extent).await.map_err(DropCoveredError::Evidence)?;
        let prepared = match drop_gate::opening(state) {
            Opening::Dropped => return Ok(DropDisposition::Dropped),
            Opening::StillNeeded => return Ok(DropDisposition::StillNeeded),
            Opening::Follow => {
                return self.reconcile_segment_drop_if_tombstoned(log, segment.id, extent).await.map_err(DropCoveredError::Evidence);
            }
            Opening::Judge { prepared } => prepared,
        };
        let retirements = self.segment_retirements(log.database()).await.map_err(DropCoveredError::Evidence)?;
        let oldest = predecessor_drop_admitted(&retirements, segment, &log.db, extent);
        match drop_gate::gate(prepared, basis.covers(&rtdb_log::log_address::log_ref(&log.db), end), oldest) {
            Gate::StillNeeded => Ok(DropDisposition::StillNeeded),
            Gate::Follow => self.reconcile_segment_drop(log, segment.id, extent).await.map_err(DropCoveredError::Evidence),
            Gate::Retry => self.send_segment_drop(log, segment, extent, basis, unheld, LiveDrop::Retry).await,
            Gate::Admit => self.admit_segment_drop(log, segment, extent, basis, unheld, prepare).await,
        }
    }

    async fn admit_segment_drop<Prepare>(
        &self, log: &DatabaseLog, segment: &SegmentRef, extent: SegmentExtent, basis: &TrimBasis,
        unheld: &dyn logkeeper_contract::UnheldSource, prepare: impl FnOnce() -> Prepare + Send,
    ) -> std::result::Result<DropDisposition, DropCoveredError>
    where
        Prepare: std::future::Future<Output = Result<KeptRecords>> + Send,
    {
        let end = Lsn(extent.end);
        let admission = logkeeper_contract::admit_drop(
            log.head_reads().as_ref(), log.segments().as_ref(), segment, basis.named(), unheld, log.verifier.as_ref(),
        ).await;
        match admission {
            Ok(()) => {}
            Err(Refusal::Needed { .. }) => return Ok(DropDisposition::StillNeeded),
            Err(error) => return Err(DropCoveredError::Log(rtdb_log::segment_log::log_error(error))),
        }
        let kept = prepare().await.map_err(DropCoveredError::Evidence)?;
        if !kept.covers(SegmentRange { first: segment.genesis.base, last: end, segment: segment.id.0 }) {
            return Err(DropCoveredError::Evidence(malformed_retirement()));
        }
        self.send_segment_drop(log, segment, extent, basis, unheld, LiveDrop::Prepared).await
    }

    /// The permanent lease seal precedes reclamation of the segment
    /// journal. Read it after registration so a delayed create can never
    /// restore live authority once a sweep can have removed the row.
    async fn segment_sends_open(&self, database: Uuid) -> Result<bool> {
        let key = CollectionKey::RetiredKeyLeases { database }.encode()?;
        let (row, tag) = self.tagged_lease_row(&key).await?;
        match row {
            LeaseRow::Sealed => Ok(false),
            LeaseRow::Open(_) if tag.is_some() => Ok(true),
            // A tagged miss alone need not certify absence. Publication
            // creates an open row only if no competing seal won.
            LeaseRow::Open(leases) => self.publish_lease_row(&key, None, LeaseRow::Open(leases)).await,
        }
    }

    /// [`send_drop_run`] decides each step.
    async fn send_segment_drop(
        &self, log: &DatabaseLog, segment: &SegmentRef, extent: SegmentExtent, basis: &TrimBasis,
        unheld: &dyn logkeeper_contract::UnheldSource, request: LiveDrop,
    ) -> std::result::Result<DropDisposition, DropCoveredError> {
        let port = |act| async move {
            Ok::<_, Infallible>(
                self.send_drop_act(log, segment, extent, basis, unheld, request, act).await.unwrap_or_else(send_drop_run::Told::Failed),
            )
        };
        let Ok(end) = drive(send_drop_run::begin(), port).await;
        match end {
            Ok(send_drop_run::Sent::Dropped) => Ok(DropDisposition::Dropped),
            Ok(send_drop_run::Sent::StillNeeded) => Ok(DropDisposition::StillNeeded),
            Ok(send_drop_run::Sent::Pending) => Ok(DropDisposition::Pending),
            Err(send_drop_run::Unfinished::Failed(error)) => Err(error),
            Err(send_drop_run::Unfinished::RefusedAndFailed { refusal, follow }) => Err(failed_drop(refusal, follow)),
            Err(send_drop_run::Unfinished::Mismatch) => Err(DropCoveredError::Evidence(malformed_retirement())),
        }
    }

    /// Carries out one act of [`send_drop_run`]. An error says nothing of whether a write or the drop landed.
    async fn send_drop_act(
        &self, log: &DatabaseLog, segment: &SegmentRef, extent: SegmentExtent, basis: &TrimBasis,
        unheld: &dyn logkeeper_contract::UnheldSource, request: LiveDrop,
        act: send_drop_run::Act<RegionalSegmentDrop, KeeperReceipt>,
    ) -> std::result::Result<send_drop_run::Told<RegionalSegmentDrop, DropCoveredError, KeeperReceipt>, DropCoveredError> {
        use send_drop_run::{Act, Told};
        let id = Uuid::from_u128(segment.id.0);
        match act {
            Act::Admit => {
                let row = self.edit_segment_drop(log.database(), id, DropEdit::Send(extent, request))
                    .await.map_err(DropCoveredError::Evidence)?;
                Ok(send_drop_run::admission(row.map(|row| row.state)))
            }
            Act::Open => Ok(Told::Open(self.segment_sends_open(log.database()).await.map_err(DropCoveredError::Evidence)?)),
            Act::Owe => self.owe_segment_drop(log, segment, extent).await.map(Told::Owed),
            Act::Drop(receipt) => Self::issue_segment_drop(log, segment, extent, basis, unheld, receipt).await,
            Act::Settle(acknowledgement) => self.settle_sent_drop(log, extent, Some(acknowledgement)).await,
            Act::Reconcile => {
                let followed = recover_key_step(log, log.reconcile_segment_drop(segment.id)).await.map_err(DropCoveredError::Evidence)?;
                self.settle_sent_drop(log, extent, followed).await
            }
            Act::Withdraw(generation) => self.edit_segment_drop(log.database(), id, DropEdit::Withdraw(generation))
                .await.map(|_| Told::Withdrawn).map_err(DropCoveredError::Evidence),
        }
    }

    /// The absence of a key says nothing about bytes still held by a keeper.
    async fn owe_segment_drop(
        &self, log: &DatabaseLog, segment: &SegmentRef, extent: SegmentExtent,
    ) -> std::result::Result<KeeperReceipt, DropCoveredError> {
        let kept = SegmentKeepers::of(segment)
            .map_err(|refusal| DropCoveredError::Log(rtdb_log::segment_log::log_error(refusal)))?;
        if send_drop_run::keep_genesis(extent) {
            self.require_keeper_journal(kept).await
        } else {
            self.take_over_segment(log, kept).await
        }.map_err(DropCoveredError::Evidence)
    }

    async fn issue_segment_drop(
        log: &DatabaseLog, segment: &SegmentRef, extent: SegmentExtent, basis: &TrimBasis,
        unheld: &dyn logkeeper_contract::UnheldSource, receipt: KeeperReceipt,
    ) -> std::result::Result<send_drop_run::Told<RegionalSegmentDrop, DropCoveredError, KeeperReceipt>, DropCoveredError> {
        use send_drop_run::{Refused, Told};
        Ok(match log.drop_covered_segment(segment, Lsn(extent.end), basis, unheld, &receipt).await {
            Ok(acknowledgement) => Told::Gone(acknowledgement),
            Err(WriteError::Definite(Refusal::Needed { .. })) => Told::Refused(Refused::Needed),
            Err(WriteError::Definite(Refusal::NotFound)) => Told::Refused(Refused::NotFound),
            Err(WriteError::Definite(refusal)) =>
                Told::Refused(Refused::Other(DropCoveredError::Log(rtdb_log::segment_log::log_error(refusal)))),
            Err(error) => return Err(DropCoveredError::Log(rtdb_log::segment_log::write_error(error))),
        })
    }

    async fn settle_sent_drop(
        &self, log: &DatabaseLog, extent: SegmentExtent, followed: Option<RegionalSegmentDrop>,
    ) -> std::result::Result<send_drop_run::Told<RegionalSegmentDrop, DropCoveredError, KeeperReceipt>, DropCoveredError> {
        let settlement = match followed {
            Some(acknowledgement) => Some(self.acknowledge_segment_drop(log, extent, acknowledgement).await.map_err(DropCoveredError::Evidence)),
            None => None,
        };
        send_drop_run::settlement_step(settlement)
    }

    /// Reconcile one journal page. An unfinished traversal contributes at least one pending
    /// obligation. Only a finished traversal can report zero, and this hint never certifies a drop.
    pub async fn reconcile_segment_drops(&self, log: &DatabaseLog) -> Result<usize> {
        let cursor = CollectionKey::SegmentDropCursor { database: log.database() }.encode()?;
        let (residual, journal) = futures::future::join(
            self.recover_segment_leases(log), self.finish_segment_drops(log, cursor, None),
        ).await;
        match journal {
            Ok(pending) => residual.map(|()| pending),
            Err(error) => Err(recovery_error(residual.err(), error)),
        }
    }

    /// The writer gets an independent walk so the collector cannot consume its prefix evidence.
    pub async fn settle_segment_drops(&self, log: &DatabaseLog, forget: impl FnOnce(&[SegmentId]) + Send) -> Result<()> {
        let cursor = CollectionKey::WriterDropCursor { database: log.database() }.encode()?;
        let mut dropped = Vec::new();
        let result = self.finish_segment_drops(log, cursor, Some(&mut dropped)).await;
        forget(&dropped);
        result.map(drop)
    }

    async fn save_segment_drop_cursor(
        &self, cursor: &ObjectKey, observed: Option<&Tag>, next: Option<DropScan>,
    ) -> Result<()> {
        // Even wrap to the start needs a fresh identity on content-tagged stores.
        let turn = (WriteId::fresh().as_uuid(), next);
        let bytes = Bytes::from(serde_json::to_vec(&turn).map_err(|_| malformed_retirement())?);
        if !self.write_tagged_bytes(cursor, observed, bytes).await? {
            // A winner already paid for this turn. Never claim completion on its behalf.
            return Err(rtdb_log::log_error(Refusal::Busy));
        }
        Ok(())
    }

    async fn finish_segment_drops(
        &self, log: &DatabaseLog, cursor: ObjectKey, mut dropped: Option<&mut Vec<SegmentId>>,
    ) -> Result<usize> {
        let database = log.database();
        let prefix = CollectionKind::SegmentRetirement.of(database)?.into_key();
        let observed = recover_key_step(log, async { Ok(self.store.get_tagged(&cursor).await?) }).await?;
        let tag = observed.as_ref().map(|(_, tag)| tag);
        let resumed = DropScan::restore(observed.as_ref().map(|(bytes, _)| bytes))?;
        let page = self.drop_window(log, &prefix, &cursor, tag, resumed.as_ref()).await?;
        let mut failure = None;
        let selected = self.select_drop_rows(log, &page.entries, dropped.as_deref_mut(), &mut failure).await;
        let pending = self.follow_drop_rows(log, selected, dropped, &mut failure).await;
        let prior = resumed.as_ref().map_or(0, |scan| scan.pending);
        let (saved, reported) = drop_step::page_backlog(prior, pending, failure.is_some(), page.next.is_some())
            .ok_or_else(malformed_retirement)?;
        if drop_step::should_advance_drop_cursor(resumed.is_some(), page.next.is_some()) {
            let next = match page.next.map(|after| DropScan::advance(resumed, after, saved)).transpose() {
                Ok(next) => next,
                Err(error) => {
                    record_recovery_error(&mut failure, error);
                    None
                }
            };
            if let Err(error) = recover_key_step(log, self.save_segment_drop_cursor(&cursor, tag, next)).await {
                record_recovery_error(&mut failure, error);
            }
        }
        failure.map_or(Ok(reported), Err)
    }

    async fn drop_window(
        &self, log: &DatabaseLog, prefix: &ObjectKey, cursor: &ObjectKey, tag: Option<&Tag>, resumed: Option<&DropScan>,
    ) -> Result<rtdb_blob::ListPage> {
        let after = resumed.map(|scan| &scan.after);
        let listed = recover_key_step(log, async {
            Ok(self.store.list_page(prefix, after, MAX_SEGMENT_DROP_RETRIES_PER_PASS).await?)
        }).await;
        let page = match listed {
            Ok(page) => page,
            Err(error) => {
                // A provider can invalidate a saved continuation. Restart on the next turn.
                if resumed.is_some() {
                    let reset = self.save_segment_drop_cursor(cursor, tag, None);
                    if let Err(save) = recover_key_step(log, reset).await { return Err(recovery_error(Some(error), save)); }
                }
                return Err(error);
            }
        };
        if let drop_step::WindowDecision::Oversized = drop_step::window_overflow(page.entries.len(), MAX_SEGMENT_DROP_RETRIES_PER_PASS) {
            return Err(malformed_retirement());
        }
        Ok(page)
    }

    async fn select_drop_rows(
        &self, log: &DatabaseLog, entries: &[rtdb_blob::BlobMeta], mut dropped: Option<&mut Vec<SegmentId>>,
        failure: &mut Option<Anomaly>,
    ) -> Vec<(Uuid, SegmentExtent)> {
        let database = log.database();
        let mut selected = Vec::new();
        let reads = entries.iter().map(|entry| recover_key_step(log, self.segment_row(database, entry)));
        for row in futures::future::join_all(reads).await {
            match row {
                Ok((segment, retirement)) => match retirement.state {
                    SegmentRetirementState::Settled(_) => {
                        if let Some(out) = &mut dropped { out.push(SegmentId(segment.as_u128())); }
                    }
                    SegmentRetirementState::Withdrawn(_) => {}
                    SegmentRetirementState::Pending | SegmentRetirementState::First(_)
                    | SegmentRetirementState::Shared | SegmentRetirementState::Terminal => selected.push((segment, retirement.extent)),
                },
                Err(error) => record_recovery_error(failure, error),
            }
        }
        selected.sort_unstable_by_key(|(id, extent)| (extent.base, extent.end, *id));
        selected
    }

    async fn follow_drop_rows(
        &self, log: &DatabaseLog, selected: Vec<(Uuid, SegmentExtent)>, mut dropped: Option<&mut Vec<SegmentId>>,
        failure: &mut Option<Anomaly>,
    ) -> usize {
        let mut pending = 0;
        let follows = selected.into_iter().map(|(segment, extent)| async move {
            let id = SegmentId(segment.as_u128());
            (id, self.reconcile_segment_drop(log, id, extent).await)
        });
        for (id, result) in futures::future::join_all(follows).await {
            match result {
                Ok(DropDisposition::Dropped) => {
                    if let Some(out) = &mut dropped { out.push(id); }
                }
                Ok(DropDisposition::Pending) => pending += 1,
                Ok(DropDisposition::StillNeeded) => {}
                Err(error) => record_recovery_error(failure, error),
            }
        }
        pending
    }

    /// Follows an already-present key tombstone to both key-home regions and settles the journal row.
    pub async fn reconcile_segment_drop_if_tombstoned(
        &self, log: &DatabaseLog, segment: SegmentId, extent: SegmentExtent,
    ) -> Result<DropDisposition> {
        self.reconcile_segment_drop(log, segment, extent).await
    }

    /// Persists and settles an already-confirmed two-region tombstone observation (such as
    /// `Tombstoned { opened: Some(older) }` or `Tombstoned { opened: None }`), preserving any
    /// previously authenticated `begins_log: true` while monotonically upgrading `false -> true`
    /// whenever an authenticated genesis proves it. Never invents `begins_log: true` from absence.
    pub async fn settle_observed_tombstone(
        &self, log: &DatabaseLog, segment: SegmentId, extent: SegmentExtent,
    ) -> Result<DropDisposition> {
        let Some(acknowledgement) = recover_key_step(log, log.confirm_tombstoned_segment_drop(segment)).await? else {
            return Ok(DropDisposition::Pending);
        };
        let id = Uuid::from_u128(segment.0);
        let edit = self.edit_segment_drop(log.database(), id, DropEdit::End(extent));
        let record = recover_key_step(log, edit).await?.ok_or_else(malformed_retirement)?;
        if drop_step::needs_tombstone_acknowledgement(record.state.deadline().is_some()) {
            return self.advance_segment_drop(log, record.extent, acknowledgement).await;
        }
        Ok(DropDisposition::Dropped)
    }

    /// Settles a journalled segment retirement row (including a previously `Withdrawn` row) ONLY
    /// after domain-scoped two-region retirement observation (`SegmentKeyState::Tombstoned`) proves
    /// the key is permanently tombstoned in both key-home regions.
    ///
    /// Used after bounded pre-barrier orphan retirement behind a positively tombstoned and
    /// keeper-purged barrier segment. Returns `Ok(DropDisposition::Pending)` without mutating the
    /// journal if regional tombstone confirmation is absent or unsettled.
    pub async fn settle_pre_barrier_drop(
        &self, log: &DatabaseLog, segment: SegmentId, extent: SegmentExtent,
    ) -> Result<DropDisposition> {
        self.settle_observed_tombstone(log, segment, extent).await
    }

    async fn reconcile_segment_drop(&self, log: &DatabaseLog, segment: SegmentId, extent: SegmentExtent) -> Result<DropDisposition> {
        let Some(acknowledgement) = recover_key_step(log, log.reconcile_segment_drop(segment)).await? else {
            return Ok(DropDisposition::Pending);
        };
        self.advance_segment_drop(log, extent, acknowledgement).await
    }

    /// Whether every successor that the end of `parent`'s log in `head` names, a child of a split or the successor of a declared
    /// loss, has a covered root of its own or is disposed. `Busy` while one is not, or cannot be read. A drop names none, so
    /// it settles without a read, and an ordinary fork never counts: it reads the patches of `parent` and never its log.
    pub async fn settled_children(
        &self, parent: Uuid, head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<SettledChildren> {
        use rtdb_lineage::lineage::settled_children::{ChildStanding, children_to_judge, judge_children};
        use rtdb_log::settled_children;

        let children = children_to_judge(named_successors(head)?);
        let mut shown = BTreeMap::new();
        for child in &children {
            match self.show_successor(*child).await {
                Ok(seen) => { shown.insert(*child, seen); }
                Err(error) => tracing::warn!(database = %parent, successor = %child, code = %error.code,
                    "Could not read a successor of an ended database, so its segment keys stay"),
            }
        }
        let edges: Vec<_> = judge_children(&children, &shown).into_iter().map(|(child, standing)| (child, match standing {
            ChildStanding::OwnRoot { through } => settled_children::ChildStanding::OwnRoot { through: Lsn(through) },
            ChildStanding::Disposed => settled_children::ChildStanding::Disposed,
            ChildStanding::Unsettled => settled_children::ChildStanding::Unsettled,
        })).collect();
        SettledChildren::of(parent, head, &edges).map_err(rtdb_log::log_error)
    }

    /// What the records of the successor `child` show. Its disposal takes its root register away, so the disposal is read last.
    async fn show_successor(&self, child: Uuid) -> Result<lineage::settled_children::ChildShown> {
        let own_root = self.read_root_register(child).await?.and_then(|register| register.newest_cut());
        let disposed = self.disposal_admitted(child).await? || lineage::lineage(self.store, child).await?.birth_refused();
        Ok(lineage::settled_children::ChildShown { own_root, disposed })
    }

    /// Retires only the exact local extents reached from a checked dropped ending, once `children` need none of them.
    pub async fn retire_terminal_segments(
        &self, log: &DatabaseLog, ending: &Tombstone, children: &SettledChildren,
    ) -> Result<()> {
        let Some(given_up) = ending::given_up(ending) else { return Ok(()) };
        if !collection_w35_step::names_log(ending.database.as_u128(), log.database().as_u128()) {
            return Err(malformed_retirement());
        }
        self.retire_local_segments(log, &given_up, children).await
    }

    /// Drops the keys of every segment a released declared loss left, the lost one among them. Only once its cut is recorded
    /// ([`Self::record_lost_cut`]).
    pub async fn retire_lost_segments(&self, log: &DatabaseLog, released: &HistoryGivenUp, children: &SettledChildren) -> Result<()> {
        self.retire_local_segments(log, released, children).await
    }

    /// Whether the drop journal accounts for the whole log that `head`, a declared loss, ended.
    pub async fn lost_log(&self, log: &DatabaseLog, head: &logkeeper_contract::Versioned<logkeeper_contract::Head>) -> Result<LostLog> {
        if !self.retired_key_leases(log.database()).await?.pending_segments.is_empty() {
            return Ok(LostLog::Held);
        }
        let Some(lost) = log.lost_segment(head).await.map_err(rtdb_log::log_error)? else { return Ok(LostLog::Unnamed) };
        let lost = Uuid::from_u128(lost.id.0);
        let whole = self.log_keys_retired(log.database()).await?;
        let end = head.value.recorded().0;
        if whole.is_some() {
            return Ok(ended_log_deadline(end, lost, &[], whole).map_or(LostLog::Held, LostLog::Settled));
        }
        let recorded = !log.terminal_roster_page(None).await.map_err(rtdb_log::log_error)?.0.is_empty();
        let retirements = self.segment_retirements(log.database()).await?;
        let outside = self.owes_outside_journal(log.database(), &retirements).await?;
        let tiled = ended_log_deadline(end, lost, &retirements, None);
        let settled = journal_settles_log(tiled.is_some(), recorded, outside);
        Ok(match (drop_step::judge_lost_settlement(tiled.is_some(), settled), tiled) {
            (drop_step::LostSettlement::Settled, Some(deadline)) => LostLog::Settled(deadline),
            _ => LostLog::Held,
        })
    }

    /// Retires the ended log and every key it can still have. Every extent it opens is journalled before its key is deleted.
    /// A log without a segment of its own is listed too, since a restore that no head names can leave a key. The log is
    /// settled once [`Self::log_keys_retired`] answers.
    async fn retire_local_segments(&self, log: &DatabaseLog, given_up: &HistoryGivenUp, children: &SettledChildren) -> Result<()> {
        let end = given_up.end().0;
        self.recover_segment_leases(log).await?;
        let (local, ended) = match log.terminal_segments(given_up, children).await.map_err(rtdb_log::log_error)? {
            TerminalSegments::Unconfirmed => return Ok(()),
            TerminalSegments::Local { segments, ended } => (segments, ended),
        };
        // The chain ends at the first segment that no keeper describes, while the installed record names every segment. The
        // head is a checked End, so no later segment can be installed.
        let inventory = self.take_over_installed(log, ended).await?;
        let terminal = local.first().map(|candidate| Uuid::from_u128(candidate.id().0));
        self.drop_terminal_chain(log, &inventory, local).await?;
        self.settle_terminal_keys(log, &inventory, end, terminal).await
    }

    async fn drop_terminal_chain(
        &self, log: &DatabaseLog, inventory: &rtdb_log::JournaledEnd<rtdb_log::database_scope::EndedLog>,
        local: Vec<rtdb_log::database_scope::TerminalSegment>,
    ) -> Result<()> {
        let settled: BTreeSet<Uuid> = self.segment_retirements(log.database()).await?.into_iter()
            .filter(|(_, row)| row.state.deadline().is_some()).map(|(segment, _)| segment).collect();
        let mut pending = Vec::new();
        for candidate in local {
            let id = Uuid::from_u128(candidate.id().0);
            // The keepers' debt is durable before the journal names the segment. Its key can already be gone, and a later
            // pass settles a journalled segment from the tombstone alone.
            let receipt = if settled.contains(&id) {
                None
            } else {
                Some(self.require_keeper_journal(candidate.keepers().map_err(rtdb_log::log_error)?).await?)
            };
            // Even a named-only predecessor has a checked range. The
            // tagged decision retains any earlier authenticated ancestry.
            let extent = terminal_extent(&candidate);
            let record = self.edit_segment_drop(log.database(), id, DropEdit::End(extent)).await?
                .ok_or_else(malformed_retirement)?;
            let drop = retirement::terminal_drop_step(record, receipt).map_err(|_| malformed_retirement())?;
            if let Some((extent, receipt)) = drop {
                pending.push((candidate, extent, receipt));
            }
        }
        // `terminal_segments` walks newest-first from the final head; delete keys oldest-first so
        // an interrupted disposal pass retires older predecessors before newer segments.
        pending.reverse();
        for (candidate, extent, receipt) in pending {
            let acknowledgement = log.drop_terminal_segment(inventory.ended(), &candidate, &receipt).await?;
            self.acknowledge_segment_drop(log, extent, acknowledgement).await?;
        }
        Ok(())
    }

    async fn settle_terminal_keys(
        &self, log: &DatabaseLog, inventory: &rtdb_log::JournaledEnd<rtdb_log::database_scope::EndedLog>,
        end: u64, terminal: Option<Uuid>,
    ) -> Result<()> {
        // A numeric end cannot distinguish an omitted last empty segment.
        let whole = self.log_keys_retired(log.database()).await?;
        let pending_empty = self.retired_key_leases(log.database()).await?.pending_segments.is_empty();
        if drop_step::may_settle_from_journal(whole.is_none(), pending_empty) {
            let rows = self.segment_retirements(log.database()).await?;
            let outside = self.owes_outside_journal(log.database(), &rows).await?;
            let tiled = terminal.and_then(|last| ended_log_deadline(end, last, &rows, None));
            // The recorded members became rows above.
            if journal_settles_log(tiled.is_some(), false, outside)
                && let Some(lease_deadline) = tiled
            {
                self.record_log_keys_retired(log.database(), LogKeysRetired { end, lease_deadline }).await?;
                return Ok(());
            }
        }
        if key_sweep::needs_sweep(whole.is_some(), pending_empty) {
            self.terminal_sweep(log, inventory, end).await?;
        }
        Ok(())
    }

    async fn terminal_sweep(
        &self, log: &DatabaseLog, inventory: &rtdb_log::JournaledEnd<rtdb_log::database_scope::EndedLog>, end: u64,
    ) -> Result<()> {
        let scope = KeySweepScope::Terminal { end };
        let observed = self.key_sweep_cursor(log.database()).await?;
        let tag = observed.as_ref().map(|(_, tag)| tag);
        let saved = observed.as_ref().map(|(cursor, _)| (cursor.scope == scope, cursor.after, cursor.saw_work));
        let (after, prior_work) = key_step::terminal_cursor_step(saved);
        let after = after.map(|id| SegmentId(id.as_u128()));
        let mut attempted = after;
        let page = log.retire_remaining_keys_page(
            inventory,
            &mut attempted,
            rtdb_log::MAX_KEY_DISCOVERY_PAGE,
            rtdb_log::MAX_TERMINAL_KEY_DELETES_PER_PASS,
        ).await;
        let page = match page {
            Ok(page) => page,
            Err(error) => return Err(self.failed_key_sweep(log.database(), tag, scope, after, attempted, error).await),
        };
        self.recover_segment_leases(log).await?;
        let waiting = if key_sweep::check_leases(page.reconciliation_complete, page.next_after.is_some()) {
            Some(!self.retired_key_leases(log.database()).await?.pending_segments.is_empty())
        } else {
            None
        };
        let action = key_sweep::after_page(
            page.reconciliation_complete, page.next_after.is_some(), waiting, prior_work, page.saw_work, after.is_none(),
        );
        self.finish_terminal_page(log, inventory, end, tag, page.next_after, action).await
    }

    async fn finish_terminal_page(
        &self, log: &DatabaseLog, inventory: &rtdb_log::JournaledEnd<rtdb_log::database_scope::EndedLog>,
        end: u64, tag: Option<&Tag>, next_after: Option<SegmentId>, action: Swept,
    ) -> Result<()> {
        let scope = KeySweepScope::Terminal { end };
        let cursor = |after, saw_work| KeySweepCursor { format: COLLECTION_FORMAT, scope, after, saw_work };
        let clean = match action {
            Swept::Wait => return Ok(()),
            Swept::Next { saw_work } => {
                let next = next_after.map(|id| Uuid::from_u128(id.0));
                return self.save_key_sweep_cursor(log.database(), tag, cursor(next, saw_work)).await;
            }
            // A missing key is absent from both listings too. Revisit the
            // namespace until the named obligation settles positively.
            Swept::Again => return self.clear_key_sweep_cursor(log.database(), tag).await,
            Swept::Verify => {
                let verify = log.retire_remaining_keys_page(
                    inventory,
                    &mut None,
                    rtdb_log::MAX_KEY_DISCOVERY_PAGE,
                    0,
                ).await?;
                key_sweep::clean(verify.reconciliation_complete, verify.next_after.is_some(), verify.saw_work)
            }
            Swept::Restart => false,
            Swept::Clean => true,
        };
        if !clean {
            return self.save_key_sweep_cursor(log.database(), tag, cursor(None, false)).await;
        }
        // Read after the clean final listing, so it bounds a lease taken before the listing found it gone.
        let lease_deadline = log.segment_key_lease_deadline().await?;
        self.record_log_keys_retired(log.database(), LogKeysRetired { end, lease_deadline }).await?;
        self.clear_key_sweep_cursor(log.database(), tag).await?;
        Ok(())
    }

    pub async fn key_sweep_cursor(&self, database: Uuid) -> Result<Option<(KeySweepCursor, Tag)>> {
        let key = CollectionKey::KeySweepCursor { database }.encode()?;
        let Some((bytes, tag)) = self.store.get_tagged(&key).await? else { return Ok(None) };
        let cursor: KeySweepCursor = serde_json::from_slice(&bytes).map_err(|_| malformed_retirement())?;
        if !key_step::format_matches(cursor.format, COLLECTION_FORMAT) { return Err(malformed_retirement()); }
        Ok(Some((cursor, tag)))
    }

    /// A failed attempt can advance only a dirty cursor.
    /// A concurrent cursor winner must never turn a permanent key refusal into a retryable conflict.
    pub async fn failed_key_sweep(
        &self, database: Uuid, tag: Option<&Tag>, scope: KeySweepScope, after: Option<SegmentId>,
        attempted: Option<SegmentId>, error: Anomaly,
    ) -> Anomaly {
        if matches!(drop_step::sweep_error_cursor(attempted != after), drop_step::SweepErrorAction::KeepCursor) {
            return error;
        }
        let cursor = KeySweepCursor {
            format: COLLECTION_FORMAT, scope, after: attempted.map(|id| Uuid::from_u128(id.0)), saw_work: true,
        };
        match self.save_key_sweep_cursor(database, tag, cursor).await {
            Ok(()) => error,
            Err(save) => recovery_error(Some(error), save),
        }
    }

    /// The page belongs to exactly the observation that supplied its starting position.
    pub async fn save_key_sweep_cursor(&self, database: Uuid, tag: Option<&Tag>, cursor: KeySweepCursor) -> Result<()> {
        if !key_step::format_matches(cursor.format, COLLECTION_FORMAT) { return Err(malformed_retirement()); }
        let key = CollectionKey::KeySweepCursor { database }.encode()?;
        let encoded = serde_json::to_vec(&cursor).map(Bytes::from).map_err(|_| malformed_retirement())?;
        if self.write_tagged_bytes(&key, tag, encoded).await? { Ok(()) } else { Err(rtdb_log::log_error(Refusal::Busy)) }
    }

    pub async fn clear_key_sweep_cursor(&self, database: Uuid, tag: Option<&Tag>) -> Result<()> {
        let Some(tag) = tag else { return Ok(()) };
        let key = CollectionKey::KeySweepCursor { database }.encode()?;
        match self.store.delete_tagged(&key, tag).await? {
            rtdb_blob::DeleteOutcome::Deleted => Ok(()),
            rtdb_blob::DeleteOutcome::Missing | rtdb_blob::DeleteOutcome::Conflict => Err(rtdb_log::log_error(Refusal::Busy)),
        }
    }

    pub async fn log_keys_retired(&self, database: Uuid) -> Result<Option<LogKeysRetired>> {
        match self.store.read_object(&CollectionKey::LogKeysRetired { database }.encode()?, ObjectRead::Fresh).await {
            Ok(bytes) => serde_json::from_slice(&bytes).map(Some).map_err(|_| malformed_retirement()),
            Err(StorageError::MissingObject(_)) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    /// The first record stands: a later listing of the same ended log proves the same fact with a later deadline.
    async fn record_log_keys_retired(&self, database: Uuid, record: LogKeysRetired) -> Result<()> {
        let bytes = serde_json::to_vec(&record).map(Bytes::from).map_err(|_| malformed_retirement())?;
        match self.store.create(&CollectionKey::LogKeysRetired { database }.encode()?, bytes).await? {
            CreateOutcome::Created(_) => Ok(()),
            CreateOutcome::Occupied => {
                let held_end = self.log_keys_retired(database).await?.map(|held| held.end);
                if key_step::log_keys_conflict_ok(held_end, record.end) { Ok(()) } else { Err(malformed_retirement()) }
            }
        }
    }

    // --- RetiredKeyLeases (bounded CAS-merged L_KEY deadlines for punctured upload/image/payload keyrings) ---

    /// LIST supplies names only. Reopen each row independently so an unreadable
    /// neighbour cannot suppress a later registration on the same page.
    pub async fn segment_lease_page(
        &self, after: Option<&rtdb_blob::ListContinuation>,
    ) -> Result<(Vec<Result<Uuid>>, Option<rtdb_blob::ListContinuation>)> {
        let directory = CollectionKind::SegmentDemand.directory()?;
        // The pass keeps its place in a register between two pages, so this walk knows that one place alone.
        let mut walk = rtdb_blob::ListingWalk::resume(after.cloned()).map_err(|_| bad_key(&directory, "empty place of the lease pass"))?;
        let page = self.store.list_page(&directory, after, 16).await?;
        walk.advance(page.next.clone(), Some(&directory))?;
        let databases = page.entries.into_iter().map(|entry| {
            match CollectionKind::read(&entry.key) {
                Some((CollectionKind::SegmentDemand, database, None)) => Ok(database),
                _ => Err(bad_key(&entry.key, "invalid segment demand database")),
            }
        }).collect();
        Ok((databases, page.next))
    }

    /// Publish after reading the empty lease tag, before attempting its CAS.
    /// Even an existing hint needs a fresh identity: a cleaner may hold its tag.
    async fn advertise_segment_demand(&self, database: Uuid) -> Result<bool> {
        let key = CollectionKey::SegmentDemand { database }.encode()?;
        let bytes = Bytes::copy_from_slice(WriteId::fresh().as_uuid().as_bytes());
        Ok(match self.store.get_tagged(&key).await? {
            None => matches!(self.store.create(&key, bytes).await?, CreateOutcome::Created(_)),
            Some((_, tag)) => matches!(self.store.replace(&key, &tag, bytes).await?, ReplaceOutcome::Replaced(_)),
        })
    }

    /// The hint is never evidence for a send. Fence an empty row (including
    /// absence) before deleting the observed hint, so an earlier advertisement
    /// cannot authorize a delayed empty-to-pending CAS after cleanup.
    pub async fn segment_collection_due(&self, database: Uuid) -> Result<bool> {
        let port = |act| async move {
            Ok::<_, Infallible>(self.demand_act(database, act).await.unwrap_or_else(demand_run::Told::Failed))
        };
        let Ok(end) = drive(demand_run::begin(), port).await;
        end.map_err(|unfinished| match unfinished {
            demand_run::Unfinished::Failed(error) => error,
            demand_run::Unfinished::Mismatch => malformed_retirement(),
        })
    }

    /// Carries out one act of [`demand_run`]. An error says nothing of whether a write landed.
    async fn demand_act(
        &self, database: Uuid, act: demand_run::Act<(RetiredKeyLeases, Option<Tag>), Tag>,
    ) -> Result<demand_run::Told<(RetiredKeyLeases, Option<Tag>), Tag, Anomaly>> {
        use demand_run::{Act, Told};
        let key = CollectionKey::RetiredKeyLeases { database }.encode()?;
        let hint = CollectionKey::SegmentDemand { database }.encode()?;
        Ok(match act {
            Act::ReadRow => match self.tagged_lease_row(&key).await? {
                (LeaseRow::Sealed, _) => Told::Sealed,
                (LeaseRow::Open(leases), tag) => demand_run::open_row(leases.pending_segments.len(), (leases, tag)),
            },
            Act::ReadHint => demand_run::hint_step(self.store.get_tagged(&hint).await?.map(|(_, tag)| tag)),
            // The same row under a fresh write, so its tag is another one.
            Act::Fence((leases, tag), observed) => {
                let installed = self.publish_lease_row(&key, tag.as_ref(), LeaseRow::Open(leases)).await?;
                demand_run::fence_result(installed, observed)
            }
            // A conflict leaves the successor for another pass.
            Act::Unhint(observed) => {
                let _ = self.store.delete_tagged(&hint, &observed).await?;
                Told::Unhinted
            }
        })
    }

    pub async fn retired_key_leases(&self, database: Uuid) -> Result<RetiredKeyLeases> {
        let key = CollectionKey::RetiredKeyLeases { database }.encode()?;
        match self.store.read_object(&key, ObjectRead::Fresh).await {
            Ok(bytes) => match LeaseRow::decode(&bytes)? {
                LeaseRow::Open(leases) => Ok(leases),
                LeaseRow::Sealed => {
                    // Read in this order: Ready can still be lower before the seal.
                    let ready = self.read_disposal_completion(CollectionKey::DisposalReady { database }).await?
                        .ok_or_else(malformed_disposal)?;
                    Ok(RetiredKeyLeases {
                        pending_segments: Vec::new(),
                        entries: vec![RetiredKeyLease { scope: LeaseScope::Unbounded, lease_deadline: ready.lease_deadline }],
                    })
                }
            },
            Err(StorageError::MissingObject(_)) => Ok(RetiredKeyLeases::default()),
            Err(error) => Err(error.into()),
        }
    }

    /// One fresh arm per durable boundary. No projection evidence means every erase is held.
    pub async fn witness_retirement(
        &self, database: Uuid, scopes: &[LeaseScope], time: &rtdb_log::KeeperTime,
    ) -> Result<()> {
        let scopes = LeaseScope::covering(scopes);
        let now = time.witness_scope().await?;
        let lease_deadline = rtdb_log::WitnessedDeadline::after_key_lease(now)?;
        let leases: Vec<_> = scopes.iter().copied().map(|scope| RetiredKeyLease { scope, lease_deadline }).collect();
        self.record_retired_key_leases(database, &leases, Some(now)).await
    }

    /// Merges keeper-witnessed `L_KEY` deadlines for newly punctured/retired upload, image, or payload keyrings
    /// before their claim or retirement record is deleted, pruning already-past entries when `now` is supplied.
    pub async fn record_retired_key_leases(
        &self,
        database: Uuid,
        leases: &[RetiredKeyLease],
        now: Option<rtdb_log::Witnessed>,
    ) -> Result<()> {
        if !key_step::has_retired_leases_to_write(leases.is_empty()) {
            return Ok(());
        }
        self.update_key_leases(database, |next| {
            next.merge(leases, now);
            Ok(())
        }).await
    }

    /// Reopen the authoritative row for this candidate even if it was absent
    /// from the walk's original journal snapshot.
    pub async fn register_segment_lease(
        &self, database: Uuid, segment: SegmentId, barrier_base: Lsn, drop_limit: Lsn,
    ) -> Result<RegisteredSegment> {
        let key = CollectionKey::SegmentRetirement { database, segment: Uuid::from_u128(segment.0) }.encode()?;
        if let Some((bytes, _)) = self.store.get_tagged(&key).await? {
            let extent = SegmentRetirement::decode(&bytes)?.extent;
            if !key_sweep::below(extent.base, extent.end, barrier_base.0, drop_limit.0) {
                return Err(rtdb_log::log_error(Refusal::Busy));
            }
        }
        self.update_key_leases(database, |next| {
            let id = Uuid::from_u128(segment.0);
            if !key_sweep::add(&mut next.pending_segments, id, rtdb_log::MAX_KEY_DISCOVERY_PAGE, |id| id.as_u128()) {
                return Err(rtdb_log::log_error(Refusal::Busy));
            }
            Ok(())
        }).await?;
        Ok(RegisteredSegment { database, segment, barrier_base, drop_limit })
    }

    pub async fn journal_listed(&self, log: &DatabaseLog, registration: RegisteredSegment) -> Result<rtdb_log::ListedRetirement> {
        let RegisteredSegment { database, segment, barrier_base, drop_limit } = registration;
        if !collection_w35_step::names_log(database.as_u128(), log.database().as_u128()) { return Err(malformed_retirement()); }
        self.owe_listed(log, segment).await?;
        Ok(rtdb_log::release_evidence::listed_retirement(rtdb_log::log_address::log_ref(&log.db), segment, barrier_base, drop_limit))
    }

    /// Probe by name even if a completed delete removed the key from both listings.
    pub async fn recover_segment_leases(&self, log: &DatabaseLog) -> Result<()> {
        use futures::StreamExt;

        let pending = recover_key_step(log, self.retired_key_leases(log.database())).await?.pending_segments;
        let mut work = RecoveryWork::new();
        let mut pass = LeaseRecovery { pending, ..LeaseRecovery::default() };
        pass.start_probes(log, &work);
        loop {
            let Some(events) = work.by_ref().ready_chunks(rtdb_log::MAX_KEY_DISCOVERY_PAGE).next().await else { break };
            for event in events {
                match event {
                    RecoveryEvent::Probed(index, state) => self.accept_probe(log, &work, &mut pass, index, state)?,
                    RecoveryEvent::HandedOver(result) => pass.note_handover(result),
                }
            }
            self.dispatch_follows(log, &mut work, &mut pass).await?;
            self.publish_batch(log, &mut pass).await;
        }
        pass.failure.map_or(Ok(()), Err)
    }

    fn accept_probe<'b>(
        &'b self, log: &'b DatabaseLog, work: &RecoveryWork<'b>, pass: &mut LeaseRecovery,
        index: usize, state: rtdb_log::SegmentKeyState,
    ) -> Result<()> {
        use rtdb_log::SegmentKeyState;

        let id = *pass.pending.get(index).ok_or_else(malformed_retirement)?;
        pass.scanned.insert(index, matches!(state, SegmentKeyState::Unsettled));
        match state {
            SegmentKeyState::Tombstoned => work.push(Box::pin(async move {
                let handover = self.take_over_listed(log, SegmentId(id.as_u128()));
                RecoveryEvent::HandedOver(recover_key_step(log, handover).await.map(|()| Some(id)))
            })),
            SegmentKeyState::Inaccessible(refusal) => {
                record_recovery_error(&mut pass.failure, rtdb_log::log_error(refusal));
            }
            SegmentKeyState::Live | SegmentKeyState::Missing | SegmentKeyState::Unsettled => {}
        }
        Ok(())
    }

    /// First poll each follow in durable row order even when probes finished out of order.
    async fn dispatch_follows<'b>(
        &'b self, log: &'b DatabaseLog, work: &mut RecoveryWork<'b>, pass: &mut LeaseRecovery,
    ) -> Result<()> {
        while let Some(unsettled) = pass.scanned.remove(&pass.cursor) {
            let id = *pass.pending.get(pass.cursor).ok_or_else(malformed_retirement)?;
            pass.cursor += 1;
            let Some((count, rotate)) = key_step::follow_step(
                unsettled, pass.follows, rtdb_log::MAX_RESIDUAL_ORPHAN_DELETES_PER_PASS, pass.cursor, pass.pending.len(),
            ) else { continue };
            self.poll_follow(log, work, pass, id).await;
            pass.follows = count;
            if rotate {
                let prefix = pass.pending.get(..pass.cursor).ok_or_else(malformed_retirement)?;
                let served = key_sweep::unconfirmed(prefix, &pass.published, |id| id.as_u128());
                let rotation = self.update_key_leases(log.database(), |next| {
                    next.rotate_served_prefix(&served);
                    Ok(())
                });
                if let Err(error) = recover_key_step(log, rotation).await {
                    record_recovery_error(&mut pass.failure, error);
                }
            }
        }
        Ok(())
    }

    async fn poll_follow<'b>(
        &'b self, log: &'b DatabaseLog, work: &mut RecoveryWork<'b>, pass: &mut LeaseRecovery, id: Uuid,
    ) {
        use futures::FutureExt;
        use std::task::Poll;

        let mut follow = Box::pin(async move {
            let segment = SegmentId(id.as_u128());
            if recover_key_step(log, log.reconcile_segment_drop(segment)).await?.is_none() { return Ok(None); }
            recover_key_step(log, self.take_over_listed(log, segment)).await?;
            Ok(Some(id))
        });
        match futures::poll!(&mut follow) {
            Poll::Pending => work.push(Box::pin(follow.map(RecoveryEvent::HandedOver))),
            Poll::Ready(result) => pass.note_handover(result),
        }
    }

    async fn publish_batch(&self, log: &DatabaseLog, pass: &mut LeaseRecovery) {
        let batch = std::mem::take(&mut pass.batch);
        if batch.is_empty() { return; }
        // Never reuse a witness from before this batch's last confirmation.
        let publication = async {
            let lease_deadline = log.segment_key_lease_deadline().await?;
            self.update_key_leases(log.database(), |next| {
                next.pending_segments = key_sweep::unconfirmed(&next.pending_segments, &batch, |id| id.as_u128());
                next.merge(&[RetiredKeyLease { scope: LeaseScope::Unbounded, lease_deadline }], None);
                Ok(())
            }).await
        };
        match recover_key_step(log, publication).await {
            Ok(()) => pass.published.extend(batch),
            Err(error) => record_recovery_error(&mut pass.failure, error),
        }
    }

    async fn tagged_lease_row(&self, key: &ObjectKey) -> Result<(LeaseRow, Option<Tag>)> {
        match self.store.get_tagged(key).await? {
            None => Ok((LeaseRow::Open(RetiredKeyLeases::default()), None)),
            Some((bytes, tag)) => Ok((LeaseRow::decode(&bytes)?, Some(tag))),
        }
    }

    async fn publish_lease_row(&self, key: &ObjectKey, tag: Option<&Tag>, row: LeaseRow) -> Result<bool> {
        let encoded = Bytes::from(encode_envelope(LEASE_FORMAT, &row)?);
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
        &self, database: Uuid, key: &ObjectKey, update: &impl Fn(&mut RetiredKeyLeases) -> Result<()>,
    ) -> lease_edit_run::End<Anomaly> {
        let port = |act| async move {
            Ok::<_, Infallible>(self.lease_edit_act(database, key, update, act).await.unwrap_or_else(lease_edit_run::Told::Failed))
        };
        let Ok(end) = drive(lease_edit_run::begin(), port).await;
        end
    }

    fn update_key_leases<'b>(
        &'b self, database: Uuid, update: impl Fn(&mut RetiredKeyLeases) -> Result<()> + Send + Sync + 'b,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'b>> {
        Box::pin(async move {
            let key = CollectionKey::RetiredKeyLeases { database }.encode()?;
            let mut backoff = self.store.cas_backoff();
            for _ in 0..MAX_KEY_SWEEP_CAS_ATTEMPTS {
                backoff.wait().await;
                match self.run_lease_edit_once(database, &key, &update).await {
                    Ok(()) => return Ok(()),
                    Err(lease_edit_run::Unfinished::Moved) => {}
                    Err(lease_edit_run::Unfinished::Sealed) => break,
                    Err(other) => return Err(lease_edit_error(other)),
                }
            }
            Err(rtdb_log::log_error(Refusal::Busy))
        })
    }

    /// Carries out one act of [`lease_edit_run`] on the row at `key`. An error says nothing of whether a write landed.
    async fn lease_edit_act(
        &self, database: Uuid, key: &ObjectKey, update: &impl Fn(&mut RetiredKeyLeases) -> Result<()>,
        act: lease_edit_run::Act<(RetiredKeyLeases, Option<Tag>)>,
    ) -> Result<lease_edit_run::Told<(RetiredKeyLeases, Option<Tag>), Anomaly>> {
        use lease_edit_run::{Act, Told};
        Ok(match act {
            Act::Read => {
                let (row, tag) = self.tagged_lease_row(key).await?;
                let LeaseRow::Open(current) = row else { return Ok(Told::Sealed) };
                let mut next = current.clone();
                update(&mut next)?;
                if next == current { return Ok(Told::Same); }
                let first = current.pending_segments.is_empty() && !next.pending_segments.is_empty();
                Told::Changed { first, row: (next, tag) }
            }
            Act::Hint(row) => if self.advertise_segment_demand(database).await? { Told::Hinted(row) } else { Told::Moved },
            Act::Store((next, tag)) =>
                if self.publish_lease_row(key, tag.as_ref(), LeaseRow::Open(next)).await? { Told::Stored } else { Told::Moved },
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
        match self.store.read_object(&key, ObjectRead::Fresh).await {
            Ok(bytes) => FinalRetirement::decode(&bytes, database).map(Some),
            Err(StorageError::MissingObject(_)) => Ok(None),
            Err(error) => Err(error.into()),
        }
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
        let prefix = CollectionKind::Claim.of(database)?.into_key();
        let mut by_object: BTreeMap<ObjectKey, Vec<Claim>> = BTreeMap::new();
        let listing = self.store.listing(&prefix).await?;
        for listed in listing.iter() {
            let CollectionKey::Claim { database: listed_db, claimant, ring, object } = CollectionKey::parse(&listed.key, database)? else {
                return Err(bad_key(&listed.key, "unexpected key under claims prefix"));
            };
            by_object.entry(object.clone()).or_default().push(Claim {
                db: listed_db,
                claimant,
                object,
                ring,
                key: listed.key.clone(),
            });
        }
        Ok(listing.with(by_object))
    }

    /// Whether `database` has any writer-epoch claim strictly older than `epoch`.
    pub async fn any_writer_claim_before(&self, database: Uuid, epoch: u64) -> Result<bool> {
        Ok(self.claims(database).await?.values().flatten().any(|claim| {
            matches!(claim.claimant, Claimant::WriterEpoch { epoch: claimed, .. } if key_step::writer_claim_older(claimed.0, epoch))
        }))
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
        self.claim_projected_log_tail(database, position, rtdb_value::coord::Version(0), ring, objects).await
    }

    /// Records `objects` as claimed by a committed log-tail record at `position` whose content reflects
    /// `projected` (e.g. a committed census snapshot): clean for erases at or below `projected`, and automatically
    /// collectable in live writer epochs once a published root covers `position`.
    pub async fn claim_projected_log_tail(
        &self, database: Uuid, position: Lsn, projected: rtdb_value::coord::Version, ring: Option<KeyringId>, objects: &[ObjectKey],
    ) -> Result<()> {
        for object in objects {
            self.claim(database, Claimant::LogTail { position: position.0, projected }, ring, object.clone()).await?;
        }
        Ok(())
    }

    /// Returns every log-tail claim for `database`.
    pub async fn log_tail_claims(&self, database: Uuid) -> Result<Vec<Claim>> {
        let claims = self.claims(database).await?;
        Ok(claims
            .into_values()
            .flatten()
            .filter(|claim| matches!(claim.claimant, Claimant::LogTail { .. }))
            .collect())
    }

    /// Replaces the claims that [`Self::claim_log_tail_with_ring`] wrote before the record at `position` committed by claims
    /// that name its version. Each object's new claim is durable before the old one goes, so none is ever without one.
    pub async fn commit_log_tail(
        &self, database: Uuid, position: Lsn, projected: rtdb_value::coord::Version, ring: Option<KeyringId>, objects: &[ObjectKey],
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
                database, claimant: Claimant::LogTail { position: position.0, projected: rtdb_value::coord::Version(0) }, ring, object: object.clone(),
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
        let keys = claims.iter().map(|claim| owned.admit(claim.key.clone())).collect::<std::result::Result<Vec<_>, _>>()?;
        for key in &keys {
            delete_missing_ok(self.store, key).await?;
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
            version: Uuid::from_bytes(rtdb_effects::entropy::random_uuid_bytes()),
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

    /// The descendants of `database` whose disposal is not recorded.
    pub async fn living_descendants(&self, database: Uuid) -> Result<Vec<Uuid>> {
        let mut living = Vec::new();
        for member in rtdb_lineage::lineage::descendants(self.store, database).await? {
            if !self.is_disposed(member).await? { living.push(member); }
        }
        Ok(living)
    }

    /// Read in handoff order. A loss can wait on lineage with just its final retirement.
    /// The sweep removes that record under a tombstone, and removes the last tombstone
    /// only after publishing permanent readiness. Routing records may already be gone.
    pub async fn fork_staging_closed(&self, database: Uuid) -> Result<bool> {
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

    async fn write_disposal_ready_once(&self, key: &ObjectKey, record: DisposalSettled) -> Result<bool> {
        let observed = self.store.get_tagged(key).await?;
        let current = observed.as_ref().map(|(bytes, _)| serde_json::from_slice::<DisposalSettled>(bytes)).transpose()
            .map_err(|_| malformed_disposal())?;
        let (next, action) = match Completion::from(record).over(current.map(Completion::from)) {
            Receipt::Create => (Some(record), drop_step::ready_write_action(true, false, false)),
            Receipt::Raise(next) => (Some(next.into()), drop_step::ready_write_action(false, true, false)),
            Receipt::Stands => (None, drop_step::ready_write_action(false, false, true)),
            Receipt::Conflict => (None, drop_step::ready_write_action(false, false, false)),
        };
        let next = match (action, next) {
            (drop_step::ReadyWriteAction::Write, Some(next)) => next,
            (drop_step::ReadyWriteAction::Stands, _) => return Ok(true),
            _ => return Err(malformed_disposal()),
        };
        let bytes = serde_json::to_vec(&next).map(Bytes::from).map_err(|_| malformed_disposal())?;
        self.write_tagged_bytes(key, observed.as_ref().map(|(_, tag)| tag), bytes).await
    }

    async fn write_disposal_ready(&self, database: Uuid, record: DisposalSettled) -> Result<()> {
        let key = CollectionKey::DisposalReady { database }.encode()?;
        let mut backoff = self.store.cas_backoff();
        for _ in 0..MAX_KEY_SWEEP_CAS_ATTEMPTS {
            backoff.wait().await;
            if rtdb_buggify::buggify!("reclaim_ledger::delay_disposal_ready") {
                rtdb_effects::yield_now().await;
            }
            if self.write_disposal_ready_once(&key, record).await? { return Ok(()); }
        }
        Err(rtdb_log::log_error(Refusal::Busy))
    }

    /// Preserves the settlement across a crash between removing the last tombstone and publishing the receipt.
    /// The caller has completed the object sweep and released the lineage's references.
    /// Retries are idempotent and monotonically advance `lease_deadline` if `RetiredKeyLeases` grew between passes.
    pub async fn prepare_disposal_completion(&self, tombstone: &Tombstone) -> Result<bool> {
        let database = tombstone.database;
        let whole = self.log_keys_retired(database).await?;
        let retirements = self.segment_retirements(database).await?;
        let key_leases = self.retired_key_leases(database).await?;
        let Some(made) = disposal_step::completion(
            tombstone.ending(), retirements.is_empty(), whole.map(Completion::from), !key_leases.pending_segments.is_empty(),
            key_leases.last_micros(),
        ) else { return Ok(false) };
        self.write_disposal_ready(database, made.into()).await?;
        Ok(true)
    }

    /// Prepares the permanent disposal completion receipt for a declared-loss database once its lost log has settled,
    /// folding any outstanding `RetiredKeyLeases` into `lease_deadline`.
    pub async fn prepare_declared_loss_completion(
        &self, database: Uuid, end: u64, log_deadline: rtdb_log::WitnessedDeadline,
    ) -> Result<()> {
        let leases = self.retired_key_leases(database).await?;
        let made = Completion { end, until: log_deadline.as_micros() }
            .joined(!leases.pending_segments.is_empty(), leases.last_micros())
            .ok_or_else(|| rtdb_log::log_error(Refusal::Busy))?;
        self.write_disposal_ready(database, made.into()).await
    }

    /// Raise permanent Ready before consuming the exact row that supplied the maximum.
    /// A competing registration invalidates the tag (or wins create). A lost reply
    /// leaves either an open row to reconsider or a fence with its bound already durable.
    async fn seal_disposal_leases(&self, database: Uuid, record: DisposalSettled) -> Result<Option<Completion>> {
        let key = CollectionKey::RetiredKeyLeases { database }.encode()?;
        let mut backoff = self.store.cas_backoff();
        let mut bound = Completion::from(record);
        for _ in 0..MAX_KEY_SWEEP_CAS_ATTEMPTS {
            backoff.wait().await;
            let (row, tag) = self.tagged_lease_row(&key).await?;
            let LeaseRow::Open(leases) = row else { return Ok(Some(bound)) };
            let joined = bound.joined(!leases.pending_segments.is_empty(), leases.last_micros());
            let Some(made) = joined else { return Ok(None) };
            self.write_disposal_ready(database, made.into()).await?;
            if self.publish_lease_row(&key, tag.as_ref(), LeaseRow::Sealed).await? {
                return Ok(Some(made));
            }
            bound = made;
        }
        Err(rtdb_log::log_error(Refusal::Busy))
    }

    /// Only publish after closing admission, recording the joined deadline
    /// and sweeping the journals. A retry can resume at any of these cuts.
    pub async fn finish_disposal(&self, database: Uuid, retirement: &ObjectRetirement) -> Result<Option<DisposalSettled>> {
        if let Some(record) = self.disposal_settled(database).await? {
            return Ok(Some(record));
        }
        let Some(record) = self.ready_for_settlement(database, retirement).await? else { return Ok(None) };
        // `Ready` is written only once every segment key of the log is settled, and permanently.
        let Some(drops) = self.drops_completed(database, true).await? else { return Ok(None) };
        let Some(bound) = self.seal_disposal_leases(database, record).await? else { return Ok(None) };
        self.sweep_segment_journals(database).await?;
        let fresh = self.read_disposal_completion(CollectionKey::DisposalReady { database }).await?;
        let record = disposal_step::publication_step(bound, fresh.map(Completion::from))
            .map(DisposalSettled::from).ok_or_else(malformed_disposal)?;
        self.write_disposal_settled(drops, record).await?;
        Ok(Some(record))
    }

    /// Withdraw late births only after the disposal and root registers have cleared.
    async fn ready_for_settlement(&self, database: Uuid, retirement: &ObjectRetirement) -> Result<Option<DisposalSettled>> {
        let Some(record) = self.read_disposal_completion(CollectionKey::DisposalReady { database }).await? else {
            return Ok(None);
        };
        if self.is_disposed(database).await?
            || self.has_final_retirement(database).await?
            || self.read_root_register(database).await?.is_some()
            || !self.withdraw_late_birth(database, retirement).await?
            || !self.store.list(Some(&Passthrough::roots(database)?)).await?.is_empty()
        {
            return Ok(None);
        }
        Ok(Some(record))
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
            let probe = RetirementProbe::begin(self.store, object).await?;
            let completed = Dated::read(self.disposal_completed(database)).await?;
            let unneeded = decide_late_birth(database, object, &completed).ok_or_else(malformed_disposal)?;
            if probe.close_after(self.store, unneeded).await? {
                retirement.retire(self.store, object).await?;
            } else if listed || object != birth.key() {
                return Err(Anomaly::from_code(OBJECT_HELD, format!("The late root {object} was written again while its name closed")));
            }
        }
        birth_records::forget_birth(self.store, database).await?;
        Ok(true)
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

    /// Forgets the ended database for good. It takes the proof that its keys and then its keepers gave up everything.
    async fn write_disposal_settled(&self, drops: DropsCompleted, record: DisposalSettled) -> Result<()> {
        self.write_disposal_completion(CollectionKey::DisposalSettled { database: drops.database() }, record).await
    }

    async fn sweep_keeper_journal(&self, database: Uuid) -> Result<()> {
        self.seal_keeper_registration(database).await?;
        let releases = CollectionKind::KeeperJournal.of(database)?.into_key();
        for object in self.store.list(Some(&releases)).await? {
            let CollectionKey::KeeperJournal { .. } = CollectionKey::parse(&object.key, database)? else {
                return Err(bad_key(&object.key, "unexpected record in keeper journal"));
            };
            delete_missing_ok(self.store, &object.key).await?;
        }
        Ok(())
    }

    async fn sweep_segment_journals(&self, database: Uuid) -> Result<()> {
        self.sweep_keeper_journal(database).await?;
        let prefix = CollectionKind::SegmentRetirement.of(database)?.into_key();
        for object in self.store.list(Some(&prefix)).await? {
            let CollectionKey::SegmentRetirement { .. } = CollectionKey::parse(&object.key, database)? else {
                return Err(bad_key(&object.key, "unexpected record in disposal journal"));
            };
            delete_missing_ok(self.store, &object.key).await?;
        }
        delete_missing_ok(self.store, &CollectionKey::LogKeysRetired { database }.encode()?).await?;
        delete_missing_ok(self.store, &CollectionKey::KeySweepCursor { database }.encode()?).await?;
        delete_missing_ok(self.store, &CollectionKey::SegmentDropCursor { database }.encode()?).await?;
        delete_missing_ok(self.store, &CollectionKey::WriterDropCursor { database }.encode()?).await?;
        Ok(())
    }

    /// Disposal's last step on a child. Until it runs the child is still disposed, so a pass stopped before it is
    /// repeated ([`Self::finish_disposal`]). Even an unlinked child needs a permanent storage fence before losing its
    /// last tombstone.
    pub async fn forget_left_child(&self, parent: Uuid, child: Uuid) -> Result<()> {
        let observed = self.tombstones(child).await?;
        if observed.is_empty()
            || lineage::has_child(self.store, parent, child).await?
            || lineage::exists(self.store, child).await?
            || birth_records::has_birth(self.store, child).await?
            || self.read_disposal_completion(CollectionKey::DisposalReady { database: child }).await?.is_none()
        {
            return Ok(());
        }
        let observed = observed.into_iter().filter(|tombstone| tombstone.parent() == Some(parent)).collect();
        self.forget_tombstones(observed).await
    }
}

/// Contended navigation or custody records defer to the next pass.
const MAX_KEY_SWEEP_CAS_ATTEMPTS: usize = 8;

/// Stable scope that a persisted [`KeySweepCursor`] belongs to. A scope change resets the cursor
/// to the beginning of the database's segment-key namespace.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum KeySweepScope {
    EndedNode { node: Uuid },
    LivePreBarrier {
        barrier: Uuid,
        head_segment: Uuid,
        head_version: u64,
        writer_epoch: u64,
        checkpoint_root: [u8; 32],
        checkpoint_segment: Uuid,
        checkpoint_through: u64,
        drop_limit: u64,
        barrier_base: u64,
        barrier_end: u64,
    },
    Terminal {
        end: u64,
    },
}

/// Restartable bounded key-sweep cursor persisted at `collection/key-sweep/<db>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeySweepCursor {
    pub format: u8,
    pub scope: KeySweepScope,
    pub after: Option<Uuid>,
    pub saw_work: bool,
}

/// One key lease of a database, with the keeper's witnessed deadline.
pub type RetiredKeyLease = key_leases::Lease<rtdb_log::WitnessedDeadline>;

fn is_past(now: rtdb_log::Witnessed) -> impl Fn(rtdb_log::WitnessedDeadline) -> bool {
    move |until| until.judge(now) == rtdb_log::DeadlineVerdict::Past
}

/// Bounded monotone set of retired key-lease deadlines for one database (`collection/retired-key-leases/<db>`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetiredKeyLeases {
    /// Registered before any residual delete. Only regional confirmation and a
    /// subsequent witnessed deadline may remove a segment from this set.
    /// Array order is durable service order. A retry keeps its position.
    pub pending_segments: Vec<Uuid>,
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
        let row: Self = decode_envelope(LEASE_FORMAT, bytes).map_err(|_| malformed_retirement())?;
        if let Self::Open(leases) = &row {
            let pending = &leases.pending_segments;
            let unique_len = pending.iter().collect::<BTreeSet<_>>().len();
            if !key_step::lease_pending_well_formed(pending.len(), unique_len, rtdb_log::MAX_KEY_DISCOVERY_PAGE) {
                return Err(malformed_retirement());
            }
        }
        Ok(row)
    }
}

impl RetiredKeyLeases {
    fn rotate_served_prefix(&mut self, served: &[Uuid]) {
        self.pending_segments = key_sweep::rotated(&self.pending_segments, served, |id| id.as_u128());
    }

    pub fn merge(&mut self, incoming: &[RetiredKeyLease], now: Option<rtdb_log::Witnessed>) {
        self.entries = key_leases::merged(
            &self.entries, incoming, |until| now.is_some_and(|now| is_past(now)(until)), rtdb_log::WitnessedDeadline::as_micros,
        );
    }

    pub fn max_deadline(&self) -> Option<rtdb_log::WitnessedDeadline> {
        key_leases::latest(&self.entries, rtdb_log::WitnessedDeadline::as_micros)
    }

    fn last_micros(&self) -> Option<i64> { self.max_deadline().map(rtdb_log::WitnessedDeadline::as_micros) }

    pub fn holds_erase(&self, reflected_at: u64, bound: u64, now: rtdb_log::Witnessed) -> bool {
        key_leases::erase_waits(!self.pending_segments.is_empty(), &self.entries, reflected_at, bound, is_past(now))
    }

    pub fn holds_unbounded(&self, now: rtdb_log::Witnessed) -> bool {
        key_leases::every_erase_waits(!self.pending_segments.is_empty(), &self.entries, is_past(now))
    }
}

fn lease_edit_error(unfinished: lease_edit_run::Unfinished<Anomaly>) -> Anomaly {
    match unfinished {
        lease_edit_run::Unfinished::Failed(error) => error,
        lease_edit_run::Unfinished::Moved | lease_edit_run::Unfinished::Sealed => rtdb_log::log_error(Refusal::Busy),
        lease_edit_run::Unfinished::Mismatch => malformed_retirement(),
    }
}

fn malformed_disposal() -> Anomaly {
    Anomaly::from_code(crate::errors::DISPOSAL_TOMBSTONE, "Malformed or conflicting disposal evidence")
}

#[cfg(test)]
mod tests {
    use rtdb_value::coord::{Version, WriterEpoch};
    use std::sync::Arc;
    use super::*;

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
        let write = WriteId::fresh();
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

    /// P6-10-ended-log-keys: a predecessor known only by name never closes the tile, whatever its base. The complete key
    /// listing closes the log, at the end it was read for and no other.
    #[tokio::test]
    async fn an_unread_predecessor_closes_the_log_only_through_the_complete_key_listing() {
        let until = rtdb_log::WitnessedDeadline::from_micros;
        let rows = |base| {
            let row = |id, extent| (Uuid::from_u128(id), SegmentRetirement {
                format: SEGMENT_RETIREMENT_FORMAT, extent, state: SegmentRetirementState::Settled(until(5)),
            });
            vec![
                row(1, SegmentExtent { base, end: 10, begins_log: false, predecessor: None }),
                row(2, SegmentExtent { base: 11, end: 20, begins_log: false, predecessor: None }),
            ]
        };
        let whole = LogKeysRetired { end: 20, lease_deadline: until(9) };
        for base in [1, 6] {
            assert_eq!(ended_log_deadline(20, Uuid::from_u128(2), &rows(base), None), None, "an older segment may still have its key");
            assert_eq!(ended_log_deadline(20, Uuid::from_u128(2), &rows(base), Some(whole)), Some(until(9)));
        }
        assert_eq!(ended_log_deadline(21, Uuid::from_u128(2), &rows(1), Some(whole)), None, "the listing was read for another end");

        let store = rtdb_unit_store::memory::units();
        let (records, db) = (CollectionRecords::new(&store), Uuid::from_u128(3));
        assert_eq!(records.log_keys_retired(db).await.unwrap(), None);
        records.record_log_keys_retired(db, whole).await.unwrap();
        records.record_log_keys_retired(db, LogKeysRetired { lease_deadline: until(40), ..whole }).await.unwrap();
        assert_eq!(records.log_keys_retired(db).await.unwrap(), Some(whole), "a second pass keeps the first deadline");
        assert!(records.record_log_keys_retired(db, LogKeysRetired { end: 21, ..whole }).await.is_err());
    }

    /// P5-10-lost-log-destruction: a segment lost above the durable point has an empty extent, and its drop still counts.
    #[test]
    fn a_lost_segment_with_no_durable_position_holds_the_tile_until_it_settles() {
        let until = rtdb_log::WitnessedDeadline::from_micros;
        let row = |base, end, begins_log, state| (Uuid::from_u128(u128::from(base)), SegmentRetirement {
            format: SEGMENT_RETIREMENT_FORMAT, extent: SegmentExtent { base, end, begins_log, predecessor: (!begins_log).then_some(1) }, state,
        });
        let sealed = || row(1, 10, true, SegmentRetirementState::Settled(until(5)));
        let lost = |state| row(11, 10, false, state);
        let pending = lost(SegmentRetirementState::Pending);
        let terminal = lost(SegmentRetirementState::Settled(until(9)));
        assert_eq!(ended_log_deadline(10, pending.0, &[sealed(), pending], None), None);
        assert_eq!(ended_log_deadline(10, terminal.0, &[sealed(), terminal], None), Some(until(9)));
        assert_eq!(ended_log_deadline(10, terminal.0, &[terminal], None), None, "the sealed predecessor is not dropped");
        assert_eq!(ended_log_deadline(10, terminal.0, &[sealed()], None), None, "the last empty segment is missing");
        assert_eq!(ended_log_deadline(10, sealed().0, &[sealed(), terminal], None), None, "the previous end also equals ten");
        assert_eq!(ended_log_deadline(11, terminal.0, &[sealed(), terminal], None), None, "the terminal position differs");
    }

    #[test]
    fn a_segment_owes_its_drop_until_its_row_is_settled() {
        let extent = SegmentExtent { base: 1, end: 4, begins_log: false, predecessor: None };
        let row = |id: u128, state| (Uuid::from_u128(id), SegmentRetirement { format: SEGMENT_RETIREMENT_FORMAT, extent, state });
        let settled = SegmentRetirementState::Settled(rtdb_log::WitnessedDeadline::from_micros(9));
        let journal = [
            row(1, settled), row(2, SegmentRetirementState::Pending), row(3, SegmentRetirementState::Withdrawn(0)), row(4, settled),
        ];
        assert_eq!(owed_a_drop([4, 5].into_iter(), &journal), BTreeSet::from([2, 3, 5]), "a settled row ends what an installation recorded");
        assert_eq!(owed_a_drop(std::iter::empty(), &journal[..1]), BTreeSet::new());
    }

    #[test]
    fn journal_tiles_predecessor_prefix_separates_tiled_history_from_purged_barrier_gaps() {
        let until = rtdb_log::WitnessedDeadline::from_micros;
        let row = |id: u128, base, end, begins_log, state| {
            (Uuid::from_u128(id), SegmentRetirement {
                format: SEGMENT_RETIREMENT_FORMAT,
                extent: SegmentExtent { base, end, begins_log, predecessor: (!begins_log).then_some(id - 1) },
                state,
            })
        };
        let initial = row(1, 1, 0, true, SegmentRetirementState::Settled(until(11)));
        let empty = row(2, 1, 0, false, SegmentRetirementState::Settled(until(20)));
        let barrier = row(3, 1, 5, false, SegmentRetirementState::Settled(until(12)));
        let linked_prefix = |rows: &[(Uuid, SegmentRetirement)]| {
            frontier::linked_indices(rows.len(), None, frontier::link_reader(rows, |id| id.as_u128()))
        };
        let shuffled = [empty, initial, barrier];
        assert_eq!(linked_prefix(&shuffled), Some(vec![1, 0, 2]));
        let link = frontier::link_reader(&shuffled, |id| id.as_u128());
        assert_eq!(frontier::linked_indices(3, Some(2), link), Some(vec![]));
        assert_eq!(linked_prefix(&[initial, empty, empty]), None);
        assert_eq!(linked_prefix(&[initial, empty, (barrier.0, empty.1)]), None);
        assert_eq!(linked_prefix(&[initial, (barrier.0, initial.1)]), None);
        let gapped = row(3, 2, 5, false, SegmentRetirementState::Settled(until(12)));
        assert_eq!(linked_prefix(&[empty, initial, gapped]), Some(vec![1, 0]));
        let overflow = row(3, 1, u64::MAX, false, SegmentRetirementState::Settled(until(12)));
        assert_eq!(linked_prefix(&[empty, initial, overflow]), None);
        assert!(journal_tiles_predecessor_prefix(&[barrier, empty, initial], barrier.0, 1, 5));
        assert!(journal_tiles_predecessor_prefix(&[empty, initial], empty.0, 1, 0));
        assert_eq!(ended_log_deadline(5, barrier.0, &shuffled, None), Some(until(20)));
        assert!(!journal_tiles_predecessor_prefix(&[initial, barrier], barrier.0, 1, 5));
        assert_eq!(ended_log_deadline(5, barrier.0, &[initial, barrier], None), None);
        assert_eq!(ended_log_deadline(5, barrier.0, &[initial, (Uuid::from_u128(9), empty.1), barrier], None), None);
        assert!(!journal_tiles_predecessor_prefix(&[barrier, empty], barrier.0, 1, 5));
        let interrupted = row(2, 1, 0, false, SegmentRetirementState::Pending);
        assert!(!journal_tiles_predecessor_prefix(&[initial, interrupted, barrier], barrier.0, 1, 5));
        let earlier = row(1, 1, 0, true, SegmentRetirementState::Withdrawn(0));
        let later = row(3, 1, 5, false, SegmentRetirementState::Pending);
        assert!(!journal_tiles_predecessor_prefix(&[earlier, empty, barrier], empty.0, 1, 0));
        assert!(journal_tiles_predecessor_prefix(&[initial, empty, later], empty.0, 1, 0));
        assert!(!journal_tiles_predecessor_prefix(&shuffled, empty.0, 1, 5));
        assert!(!journal_tiles_predecessor_prefix(&shuffled, barrier.0, 1, 0));
        assert!(!journal_tiles_predecessor_prefix(&shuffled, barrier.0, 0, 5));
        // Single settled segment starting the log tiles cleanly.
        assert!(journal_tiles_predecessor_prefix(
            &[row(1, 1, 5, true, SegmentRetirementState::Settled(until(10)))],
            Uuid::from_u128(1), 1, 5,
        ));
        // Contiguous settled prefix from `begins_log: true` through barrier tiles cleanly.
        assert!(journal_tiles_predecessor_prefix(
            &[
                row(1, 1, 5, true, SegmentRetirementState::Settled(until(10))),
                row(2, 6, 10, false, SegmentRetirementState::Settled(until(12))),
            ],
            Uuid::from_u128(2), 6, 10,
        ));
        // Fork child starting at base > 1 tiles cleanly when its first local segment has `begins_log: true`.
        assert!(journal_tiles_predecessor_prefix(
            &[
                row(1, 50, 60, true, SegmentRetirementState::Settled(until(10))),
                row(2, 61, 70, false, SegmentRetirementState::Settled(until(12))),
            ],
            Uuid::from_u128(2), 61, 70,
        ));
        // Unrecorded S1 behind purged S2 (`begins_log: false`) does NOT tile.
        assert!(!journal_tiles_predecessor_prefix(
            &[row(2, 6, 10, false, SegmentRetirementState::Settled(until(12)))],
            Uuid::from_u128(2), 6, 10,
        ));
        // Pending or Withdrawn S1 behind settled S2 does NOT tile.
        for state in [
            SegmentRetirementState::Pending, SegmentRetirementState::Withdrawn(0),
            SegmentRetirementState::First(3), SegmentRetirementState::Shared, SegmentRetirementState::Terminal,
        ] {
            assert!(!journal_tiles_predecessor_prefix(
                &[
                    row(1, 1, 5, true, state),
                    row(2, 6, 10, false, SegmentRetirementState::Settled(until(12))),
                ],
                Uuid::from_u128(2), 6, 10,
            ));
        }
        // `begins_log: false` even at base 1 never closes the prefix (P6-10-ended-log-keys).
        assert!(!journal_tiles_predecessor_prefix(
            &[row(1, 1, 5, false, SegmentRetirementState::Settled(until(10)))],
            Uuid::from_u128(1), 1, 5,
        ));
    }

    #[test]
    fn restored_scan_reserves_a_full_page_and_both_extra_obligations() {
        let limit = usize::MAX - MAX_SEGMENT_DROP_RETRIES_PER_PASS - 2;
        let mut scan = DropScan::advance(None, rtdb_blob::ListContinuation::new("a"), limit).unwrap();
        let restore = |scan: &DropScan| {
            let bytes = Bytes::from(serde_json::to_vec(&(Uuid::nil(), Some(scan))).unwrap());
            DropScan::restore(Some(&bytes))
        };
        assert_eq!(restore(&scan).unwrap().unwrap().pending, limit);
        scan.pending += 1;
        assert!(restore(&scan).is_err());
        scan.pending = 0;
        scan.age = scan.interval;
        assert!(restore(&scan).is_err());
        scan.interval = 3;
        assert!(restore(&scan).is_err());
    }

    #[test]
    fn drop_backlog_carries_failures_but_only_reports_continuations() {
        use drop_step::page_backlog;
        assert_eq!(page_backlog(2, 3, true, true), Some((6, 7)));
        assert_eq!(page_backlog(6, 0, false, false), Some((6, 6)));
        assert_eq!(page_backlog(0, 0, false, true), Some((0, 1)));
        assert_eq!(page_backlog(usize::MAX - 2, 0, true, true), Some((usize::MAX - 1, usize::MAX)));
        assert_eq!(page_backlog(usize::MAX - 1, 0, true, true), None);
        assert_eq!(page_backlog(usize::MAX, 1, false, false), None);
    }

    #[test]
    fn drop_scan_rejects_empty_repeated_and_cyclic_provider_tokens_across_restarts() {
        use rtdb_blob::ListContinuation;
        assert!(DropScan::advance(None, ListContinuation::new(""), 0).is_err());
        let next = |scan, token: &'static str| DropScan::advance(scan, ListContinuation::new(token), 1);
        let scan = next(None, "a").unwrap();
        assert!(next(Some(scan), "a").is_err());
        let scan = next(None, "a").unwrap();
        let scan = next(Some(scan), "b").unwrap();
        let saved = serde_json::to_vec(&scan).unwrap();
        let scan = next(Some(serde_json::from_slice(&saved).unwrap()), "a").unwrap();
        assert!(next(Some(scan), "b").is_err());
    }

    #[tokio::test]
    async fn finish_segment_drops_bounds_retries_per_pass_and_preserves_pending_backlog() {
        use logkeeper_contract::{ClockBounds, SegmentId};
        use rtdb_log::{CellLimits, PoolLog};

        let db = Uuid::from_u128(906);
        let clock = Arc::new(AuthenticTestClock::new(ClockBounds::DEFAULT));
        let scope = placed_in("test");
        let log = PoolLog::over(
            std::sync::Arc::new(logkeeper_effects::Host::new()),
            Arc::clone(&clock),
            Arc::clone(&clock) as Arc<dyn logkeeper_contract::SegmentKeys>,
            Arc::new(logkeeper_contract::NoneRetired::new(Arc::clone(&clock) as _)),
            CellLimits::TEST_DEFAULT,
            scope,
        )
        .database(db);

        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let total = MAX_SEGMENT_DROP_RETRIES_PER_PASS + 5;
        for i in 1..=total {
            let base = (i as u64 - 1) * 10 + 1;
            let end = base + 9;
            records.record_outstanding_segment_drop(
                db,
                Uuid::from_u128(i as u128),
                SegmentExtent { base, end, begins_log: i == 1, predecessor: None },
            ).await.unwrap();
        }
        let pending = records.reconcile_segment_drops(&log).await.unwrap();
        assert_eq!(pending, MAX_SEGMENT_DROP_RETRIES_PER_PASS + 1, "the continuation keeps collection due");
        assert_eq!(
            clock.followed.lock().unwrap().len(),
            MAX_SEGMENT_DROP_RETRIES_PER_PASS,
            "one pass retries at most MAX_SEGMENT_DROP_RETRIES_PER_PASS rows",
        );
        let expected_order: Vec<_> = (1..=MAX_SEGMENT_DROP_RETRIES_PER_PASS)
            .map(|i| SegmentId(i as u128))
            .collect();
        assert_eq!(*clock.followed.lock().unwrap(), expected_order, "oldest-first order preserved");
        clock.followed.lock().unwrap().clear();
        let reopened = CollectionRecords::new(&store);
        assert_eq!(reopened.reconcile_segment_drops(&log).await.unwrap(), total);
        let seen = clock.followed.lock().unwrap();
        assert_eq!(*seen, (17..=21).map(SegmentId).collect::<Vec<_>>());
        drop(seen);
        for i in 1..=total {
            let base = (i as u64 - 1) * 10 + 1;
            records.settle_segment_drop(
                db, Uuid::from_u128(i as u128),
                SegmentExtent { base, end: base + 9, begins_log: i == 1, predecessor: None },
                rtdb_log::WitnessedDeadline::from_micros(50),
            ).await.unwrap();
        }
        let mut first = Vec::new();
        reopened.settle_segment_drops(&log, |ids| first.extend_from_slice(ids)).await.unwrap();
        assert_eq!(first, expected_order);
        assert_eq!(records.reconcile_segment_drops(&log).await.unwrap(), 1);
        let mut rest = Vec::new();
        records.settle_segment_drops(&log, |ids| rest.extend_from_slice(ids)).await.unwrap();
        assert_eq!(rest, (17..=21).map(SegmentId).collect::<Vec<_>>());
        assert_eq!(reopened.reconcile_segment_drops(&log).await.unwrap(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stalled_first_probe_and_full_window_of_stalled_follows_cannot_starve_recovery() {
        use logkeeper_contract::ClockBounds;
        use tokio::time::{Instant, timeout};

        let db = Uuid::from_u128(907);
        let mut clock = AuthenticTestClock::new(ClockBounds::DEFAULT);
        clock.stall_recovery = true;
        clock.set_target_lower(100);
        let clock = Arc::new(clock);
        let reopen = || rtdb_log::PoolLog::over(
            Arc::new(logkeeper_effects::Host::new()), clock.clone(), clock.clone(),
            Arc::new(logkeeper_contract::NoneRetired::new(Arc::clone(&clock) as _)),
            rtdb_log::CellLimits::TEST_DEFAULT,
            placed_in("test"),
        ).database(db);
        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        for id in 1..=20 {
            records.register_segment_lease(db, SegmentId(id), Lsn(3), Lsn(5)).await.unwrap();
        }

        records.record_outstanding_segment_drop(
            db, Uuid::from_u128(21), SegmentExtent { base: 1, end: 2, begins_log: true, predecessor: None },
        ).await.unwrap();

        let started = Instant::now();
        let first = timeout(KEY_RECOVERY_WAIT * 3, records.reconcile_segment_drops(&reopen())).await.unwrap();
        assert_eq!(first, Err(rtdb_log::log_error(Refusal::StorageDenied {
            operation: logkeeper_contract::ObjectOperation::Get, object: "secondary".into(),
        })));
        assert!(started.elapsed() >= KEY_RECOVERY_WAIT * 2);
        let mut follows = clock.followed.lock().unwrap().clone();
        assert_eq!(follows.iter().filter(|id| id.0 == 21).count(), 1);
        follows.retain(|id| id.0 != 21);
        assert_eq!(follows, (2..=17).map(SegmentId).collect::<Vec<_>>());
        let after = records.retired_key_leases(db).await.unwrap();
        assert_eq!(after.pending_segments, [18, 20].into_iter().chain(1..=17).map(Uuid::from_u128).collect::<Vec<_>>());
        assert_eq!(after.entries.len(), 1);
        assert_eq!(after.entries[0].scope, LeaseScope::Unbounded);

        let restarted = CollectionRecords::new(&store);
        let second = timeout(KEY_RECOVERY_WAIT * 3, restarted.recover_segment_leases(&reopen())).await.unwrap();
        assert_eq!(second, Err(rtdb_log::log_error(Refusal::Unreachable)));
        let after = restarted.retired_key_leases(db).await.unwrap();
        assert_eq!(after.pending_segments.len(), 18);
        assert!(after.pending_segments.contains(&Uuid::from_u128(1)));
        assert!(after.pending_segments.contains(&Uuid::from_u128(20)));
        assert!(!after.pending_segments.contains(&Uuid::from_u128(18)));
        assert!(!after.pending_segments.contains(&Uuid::from_u128(19)));
        assert_eq!(&clock.followed.lock().unwrap()[17..19], &[SegmentId(18), SegmentId(20)]);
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
            CollectionKey::LogKeysRetired { database: db },
            CollectionKey::KeySweepCursor { database: db },
            CollectionKey::SegmentDropCursor { database: db },
            CollectionKey::WriterDropCursor { database: db },
            CollectionKey::RetiredKeyLeases { database: db },
            CollectionKey::SegmentDemand { database: db },
            CollectionKey::KeeperRelease { database: db, segment: job, pool: "pool-1".to_owned() },
            CollectionKey::KeeperJournal { database: db, segment: job },
            CollectionKey::KeeperRegistration { database: db },
            CollectionKey::Retirement { database: db, identity: (42, [3; 32]) },
            CollectionKey::FinalRetirement { database: db },
            CollectionKey::ClaimsClosed { database: db },
            CollectionKey::ErasesClosed { database: db },
            CollectionKey::Claim { database: db, claimant: Claimant::WriterEpoch { epoch: WriterEpoch(7), projected: Version(12), expires: 99 }, ring: Some(ring), object: obj.clone() },
            CollectionKey::Claim { database: db, claimant: Claimant::LogTail { position: 9, projected: Version(12) }, ring: None, object: obj.clone() },
            CollectionKey::Claim { database: db, claimant: Claimant::Rewrite(job), ring: Some(ring), object: obj.clone() },
            CollectionKey::Claim { database: db, claimant: Claimant::EraseJob { issuer, position: 15, expires: 42 }, ring: Some(ring), object: obj },
            CollectionKey::Tombstone { database: db, version },
            CollectionKey::SegmentRetirement { database: db, segment: job },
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
            let projections = [expected.register_kind(), expected.cursor_kind(), expected.disposal_kind()];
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
            "collection/keeper-release/11111111111111111111111111111111/33333333333333333333333333333333/pool-1/extra",
            "collection/segment-drops/11111111111111111111111111111111",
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

        records.write_final_retirement(&FinalRetirement::from_keys(lost, DisposalEnd::DeclaredLoss, rtdb_log::WitnessedDeadline::from_micros(0), []).unwrap()).await.unwrap();
        let ended = records.stored_ending(lost).await.unwrap().unwrap();
        records.write_tombstone(lost, None, DisposalEnd::DeclaredLoss).await.unwrap();
        assert_eq!(records.stored_ending(lost).await.unwrap(), Some(ended));
        records.delete_final_retirement(lost).await.unwrap();
        assert_eq!(records.stored_ending(lost).await.unwrap(), Some(ended), "the tombstone answers once the retirement is gone");

        records.write_final_retirement(&FinalRetirement::from_keys(dropped, DisposalEnd::Dropped { end: 4 }, rtdb_log::WitnessedDeadline::from_micros(0), []).unwrap()).await.unwrap();
        records.write_tombstone(dropped, None, DisposalEnd::Dropped { end: 5 }).await.unwrap();
        assert!(records.stored_ending(dropped).await.is_err());
    }

    #[tokio::test]
    async fn terminal_root_removal_punctures_staged_custody_after_the_tombstone() {
        use rtdb_keys::keyrings::{Leaf, PublicationKeys};
        use rtdb_value::{object::PhysicalObjectName, key_id::{ProtectedUnits, KeyId}};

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

        use logkeeper_contract::ClockBounds;
        let mut clock = AuthenticTestClock::new(ClockBounds::DEFAULT);
        clock.refuse_round = Some(2);
        let clock = Arc::new(clock);
        clock.set_target_lower(10);
        let scope = placed_in("cell");
        let log = rtdb_log::DatabaseLog::over(
            std::sync::Arc::new(logkeeper_effects::Host::new()),
            Arc::clone(&clock),
            Arc::clone(&clock) as Arc<dyn logkeeper_contract::SegmentKeys>,
            Arc::new(logkeeper_contract::NoneRetired::new(Arc::clone(&clock) as _)),
            rtdb_log::CellLimits::TEST_DEFAULT, &scope, db,
        );
        let time = rtdb_log::KeeperTime::new(&log);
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
        clock.set_target_lower(1_000_000_000);
        let restarted = rtdb_log::KeeperTime::new(&log);
        records.delete_root_register(&ended, &restarted).await.unwrap();
        assert!(records.retired_key_leases(db).await.unwrap().max_deadline().unwrap() > before);
        assert!(records.staged_payload_page(db, &mut rtdb_blob::ListingWalk::begin()).await.unwrap().unwrap().is_empty());
        assert!(store.keys().fresh(&object, seal).await.unwrap().page_key(leaf).is_err());
    }

    #[tokio::test]
    async fn a_segment_drop_intent_survives_retry_and_never_resets_settlement() {
        use rtdb_log::time::WitnessedDeadline;

        let store = rtdb_unit_store::memory::units();
        let db = Uuid::from_u128(1);
        let segment = Uuid::from_u128(2);
        let extent = SegmentExtent { base: 7, end: 15, begins_log: true, predecessor: None };
        let records = CollectionRecords::new(&store);
        let pending = records.record_outstanding_segment_drop(db, segment, extent).await.unwrap();
        assert_eq!(pending.state, SegmentRetirementState::Pending);
        assert!(records.settle_segment_drop(db, Uuid::from_u128(3), extent, WitnessedDeadline::from_micros(20)).await.is_err());

        let reopened = CollectionRecords::new(&store);
        assert_eq!(reopened.segment_retirements(db).await.unwrap(), vec![(segment, pending)]);
        assert!(reopened.record_outstanding_segment_drop(db, segment, SegmentExtent { end: 16, ..extent }).await.is_err());
        let deadline = WitnessedDeadline::from_micros(30);
        assert!(reopened.settle_segment_drop(db, segment, SegmentExtent { end: 16, ..extent }, deadline).await.is_err());
        let different = SegmentExtent { begins_log: false, predecessor: Some(1), ..extent };
        assert!(reopened.settle_segment_drop(db, segment, different, deadline).await.is_err());
        assert!(reopened.segment_drop(db, segment, SegmentExtent { predecessor: Some(1), ..extent }).await.is_err());
        assert_eq!(reopened.segment_retirements(db).await.unwrap(), vec![(segment, pending)]);
        reopened.settle_segment_drop(db, segment, extent, deadline).await.unwrap();
        reopened.settle_segment_drop(db, segment, extent, WitnessedDeadline::from_micros(60)).await.unwrap();
        let settled = reopened.record_outstanding_segment_drop(db, segment, extent).await.unwrap();
        assert_eq!(settled.state, SegmentRetirementState::Settled(deadline));
        assert_eq!(reopened.segment_retirements(db).await.unwrap(), vec![(segment, settled)]);
        assert!(reopened.segment_retirements(Uuid::from_u128(4)).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_settled_row_is_read_once_and_every_other_row_each_time() {
        use rtdb_log::time::WitnessedDeadline;

        let store = rtdb_unit_store::memory::units();
        let db = Uuid::from_u128(1);
        let records = CollectionRecords::new(&store);
        let extent = |at: u64| SegmentExtent { base: at, end: at, begins_log: false, predecessor: None };
        let segment = |at: u64| Uuid::from_u128(u128::from(at));
        for at in 1..=40 {
            records.record_outstanding_segment_drop(db, segment(at), extent(at)).await.unwrap();
            if at != 9 { records.settle_segment_drop(db, segment(at), extent(at), WitnessedDeadline::from_micros(30)).await.unwrap(); }
        }
        let remembered = async |at| {
            let key = CollectionKey::SegmentRetirement { database: db, segment: segment(at) }.encode().unwrap();
            let (_, tag) = store.get_tagged(&key).await.unwrap().unwrap();
            store.remembered_row(&key, &tag).is_some()
        };
        assert!(!remembered(1).await, "a row that this process only wrote is read");
        let first = records.segment_retirements(db).await.unwrap();
        assert_eq!(first.len(), 40);
        assert!(remembered(1).await && remembered(40).await);
        assert!(!remembered(9).await, "an unsettled row is read each time");
        assert_eq!(records.segment_retirements(db).await.unwrap(), first);

        // A settled row whose extent is refined has another tag.
        let refined = SegmentExtent { begins_log: true, ..extent(1) };
        let refined = records.record_outstanding_segment_drop(db, segment(1), refined).await.unwrap();
        assert!(!remembered(1).await);
        records.settle_segment_drop(db, segment(9), extent(9), WitnessedDeadline::from_micros(30)).await.unwrap();
        let second = records.segment_retirements(db).await.unwrap();
        assert!(second.contains(&(segment(1), refined)));
        assert!(second.iter().all(|(_, row)| row.state.deadline().is_some()));

        // A row that is gone is not given from memory.
        let key = CollectionKey::SegmentRetirement { database: db, segment: segment(2) }.encode().unwrap();
        store.delete(&key).await.unwrap();
        assert_eq!(records.segment_retirements(db).await.unwrap().len(), 39);
    }

    #[tokio::test]
    async fn a_process_that_lost_its_seat_sees_what_the_successor_wrote_over_a_remembered_row() {
        use rtdb_log::time::WitnessedDeadline;

        let leaf = rtdb_blob::memory::MemoryBlobStore::content_tagged("journal-takeover");
        let mount = || rtdb_unit_store::memory::units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings());
        let (former, successor) = (mount(), mount());
        let (db, segment) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let extent = SegmentExtent { base: 7, end: 15, begins_log: false, predecessor: None };
        let records = CollectionRecords::new(&former);
        records.record_outstanding_segment_drop(db, segment, extent).await.unwrap();
        records.settle_segment_drop(db, segment, extent, WitnessedDeadline::from_micros(30)).await.unwrap();
        let remembered = records.segment_retirements(db).await.unwrap();

        let refined = SegmentExtent { begins_log: true, ..extent };
        let written = CollectionRecords::new(&successor).record_outstanding_segment_drop(db, segment, refined).await.unwrap();
        assert_ne!(remembered, vec![(segment, written)]);
        assert_eq!(records.segment_retirements(db).await.unwrap(), vec![(segment, written)]);
    }

    #[test]
    fn a_refused_live_drop_and_a_failed_follow_keep_the_permanent_error() {
        use rtdb_effects::plan::Next;
        use send_drop_run::{Act, Refused, SendDropRun, Stage, Told, Unfinished};
        let denied = rtdb_log::segment_log::log_error(Refusal::StorageDenied {
            operation: logkeeper_contract::ObjectOperation::Get, object: "secondary".into(),
        });
        let drop = SendDropRun { stage: Stage::Dropping(None) };
        let request = drop.on::<(), ()>(Told::Refused(Refused::Other(DropCoveredError::Log(denied.clone()))));
        let Next::Ask(Act::Reconcile, run) = request else { panic!("expected a follow") };
        let failed = run.on::<(), ()>(Told::Failed(DropCoveredError::Evidence(rtdb_log::log_error(Refusal::Busy))));
        let Next::Done(Err(Unfinished::RefusedAndFailed { refusal, follow })) = failed else {
            panic!("expected both failures")
        };
        assert!(matches!(failed_drop(refusal, follow), DropCoveredError::Log(error) if error == denied));

        let first = DropCoveredError::Log(rtdb_log::SegmentLogError::Unavailable);
        let second = DropCoveredError::Evidence(malformed_retirement());
        assert!(matches!(failed_drop(first, second), DropCoveredError::Evidence(error) if error == malformed_retirement()));
    }

    #[test]
    fn a_delayed_refusal_never_withdraws_a_readmitted_or_shared_drop() {
        use rtdb_log::WitnessedDeadline;
        use SegmentRetirementState::{First, Settled, Shared, Terminal, Withdrawn};
        use send_drop_run::{Told, admission, keep_genesis};

        let span = SegmentExtent { base: 7, end: 15, begins_log: true, predecessor: None };
        let apply = |row: Option<SegmentRetirement>, edit| match retirement::decide(row, edit) {
            Ok(Some(next)) => Some(next),
            Ok(None) => row,
            Err(_) => panic!("a valid span was refused"),
        };
        let run = |edits: &[DropEdit<WitnessedDeadline>]| {
            edits.iter().fold(None, |row, edit| apply(row, *edit)).map(|row| row.state)
        };
        let prepared = DropEdit::Send(span, LiveDrop::Prepared);
        let retry = DropEdit::Send(span, LiveDrop::Retry);
        let deadline = WitnessedDeadline::from_micros(20);

        let admit = |edits: &[DropEdit<WitnessedDeadline>]| admission::<_, (), (), ()>(run(edits));
        assert!(matches!(admit(&[retry]), Told::Barred));
        assert!(matches!(admit(&[prepared, retry]), Told::Admitted { only: None }));
        assert!(matches!(admit(&[prepared, DropEdit::Withdraw(0), prepared]), Told::Admitted { only: Some(1) }));
        assert!(matches!(admit(&[DropEdit::End(span), retry]), Told::Barred));
        assert!(matches!(admit(&[prepared, DropEdit::Settle(span, deadline), retry]), Told::Settled));
        assert!(keep_genesis(SegmentExtent { end: 6, ..span }));
        assert!(!keep_genesis(SegmentExtent { end: 7, ..span }));

        assert_eq!(run(&[retry]), None);
        assert_eq!(run(&[prepared, DropEdit::Withdraw(0), retry]), Some(Withdrawn(0)));
        assert_eq!(run(&[prepared, DropEdit::Withdraw(0), prepared, DropEdit::Withdraw(0)]), Some(First(1)));
        assert_eq!(run(&[prepared, retry, DropEdit::Withdraw(0)]), Some(Shared));
        assert_eq!(run(&[prepared, DropEdit::Withdraw(0), DropEdit::Settle(span, deadline)]), Some(Withdrawn(0)));
        assert_eq!(
            run(&[prepared, DropEdit::Withdraw(0), DropEdit::End(span), DropEdit::Settle(span, deadline)]),
            Some(Settled(deadline)),
        );
        assert_eq!(run(&[prepared, DropEdit::End(span), prepared, DropEdit::Withdraw(0)]), Some(Terminal));
        let settled = [prepared, DropEdit::Settle(span, deadline)];
        for edit in [prepared, retry, DropEdit::Withdraw(0), DropEdit::End(span), DropEdit::Settle(span, WitnessedDeadline::from_micros(60))] {
            assert_eq!(run(&[settled[0], settled[1], edit]), Some(Settled(deadline)));
        }
        let exhausted = SegmentRetirement { format: SEGMENT_RETIREMENT_FORMAT, extent: span, state: Withdrawn(u128::MAX) };
        assert!(matches!(retirement::decide(Some(exhausted), prepared), Ok(None)));
    }

    #[tokio::test]
    async fn fork_staging_stays_closed_across_disposal_handoffs() {
        let (store, retirement) = rtdb_unit_store::memory::units_and_retirement();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(1);
        let ending = DisposalEnd::DeclaredLoss;
        assert!(!records.fork_staging_closed(db).await.unwrap());
        records.write_final_retirement(&FinalRetirement::from_keys(db, ending, rtdb_log::WitnessedDeadline::from_micros(0), []).unwrap()).await.unwrap();
        assert!(!records.disposal_admitted(db).await.unwrap());
        assert!(records.fork_staging_closed(db).await.unwrap());
        records.write_tombstone(db, None, ending).await.unwrap();
        records.delete_final_retirement(db).await.unwrap();
        assert!(records.fork_staging_closed(db).await.unwrap());
        records.prepare_declared_loss_completion(db, 7, rtdb_log::WitnessedDeadline::from_micros(20)).await.unwrap();
        records.forget_tombstones(records.tombstones(db).await.unwrap()).await.unwrap();
        let reopened = CollectionRecords::new(&store);
        assert!(reopened.fork_staging_closed(db).await.unwrap());
        assert!(reopened.finish_disposal(db, &retirement).await.unwrap().is_some());
        assert!(reopened.fork_staging_closed(db).await.unwrap());
        assert!(!reopened.fork_staging_closed(Uuid::from_u128(2)).await.unwrap());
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
        records.prepare_declared_loss_completion(db, 7, rtdb_log::WitnessedDeadline::from_micros(20)).await.unwrap();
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
        let deadline = rtdb_log::WitnessedDeadline::from_micros(20);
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
    async fn disposal_receipt_requires_a_settled_tile_and_survives_tombstone_removal() {
        use rtdb_log::WitnessedDeadline;

        let (store, retirement) = rtdb_unit_store::memory::units_and_retirement();
        let db = Uuid::from_u128(1);
        let beginnings = Uuid::from_u128(2);
        let middle = Uuid::from_u128(3);
        let tail = Uuid::from_u128(4);
        let records = CollectionRecords::new(&store);
        assert!(records.finish_disposal(db, &retirement).await.unwrap().is_none());
        records.write_tombstone(db, None, DisposalEnd::Dropped { end: 15 }).await.unwrap();
        let tombstone = records.tombstones(db).await.unwrap().pop().unwrap();

        let first_span = SegmentExtent { base: 7, end: 10, begins_log: true, predecessor: None };
        records.record_outstanding_segment_drop(db, beginnings, first_span).await.unwrap();
        let last_span = SegmentExtent { base: 12, end: 15, begins_log: false, predecessor: Some(middle.as_u128()) };
        records.record_outstanding_segment_drop(db, tail, last_span).await.unwrap();
        let first = WitnessedDeadline::from_micros(20);
        let last = WitnessedDeadline::from_micros(40);
        records.settle_segment_drop(db, beginnings, first_span, first).await.unwrap();
        records.settle_segment_drop(db, tail, last_span, last).await.unwrap();
        assert!(!records.prepare_disposal_completion(&tombstone).await.unwrap());

        let span = SegmentExtent { base: 11, end: 11, begins_log: false, predecessor: Some(beginnings.as_u128()) };
        records.record_outstanding_segment_drop(db, middle, span).await.unwrap();
        assert!(!records.prepare_disposal_completion(&tombstone).await.unwrap());
        let sent = records.edit_segment_drop(db, middle, DropEdit::Send(span, LiveDrop::Prepared)).await.unwrap().unwrap();
        assert_eq!(sent.state, SegmentRetirementState::First(0));
        records.edit_segment_drop(db, middle, DropEdit::Withdraw(0)).await.unwrap().unwrap();
        assert!(records.settle_segment_drop(db, middle, span, first).await.is_err());
        assert!(!records.prepare_disposal_completion(&tombstone).await.unwrap());
        assert!(records.finish_disposal(db, &retirement).await.unwrap().is_none());
        let sent = records.edit_segment_drop(db, middle, DropEdit::Send(span, LiveDrop::Prepared)).await.unwrap().unwrap();
        assert_eq!(sent.state, SegmentRetirementState::First(1));
        records.edit_segment_drop(db, middle, DropEdit::Withdraw(0)).await.unwrap().unwrap();
        assert_eq!(records.segment_drop(db, middle, span).await.unwrap(), Some(SegmentRetirementState::First(1)));
        assert!(!records.prepare_disposal_completion(&tombstone).await.unwrap());
        records.settle_segment_drop(db, middle, span, first).await.unwrap();
        assert!(!records.prepare_disposal_completion(&tombstone).await.unwrap());
        records.record_log_keys_retired(db, LogKeysRetired { end: 15, lease_deadline: last }).await.unwrap();
        assert!(records.prepare_disposal_completion(&tombstone).await.unwrap());
        assert!(records.finish_disposal(db, &retirement).await.unwrap().is_none());
        records.delete_tombstone(tombstone).await.unwrap();
        assert!(records.disposal_settled(db).await.unwrap().is_none());

        let reopened = CollectionRecords::new(&store);
        let expected = DisposalSettled { end: 15, lease_deadline: last };
        assert_eq!(reopened.finish_disposal(db, &retirement).await.unwrap(), Some(expected));
        assert_eq!(reopened.disposal_settled(db).await.unwrap(), Some(expected));
        assert!(reopened.segment_retirements(db).await.unwrap().is_empty());
        assert_eq!(records.finish_disposal(db, &retirement).await.unwrap(), Some(expected));
    }

    #[tokio::test]
    async fn a_retry_sender_prevents_the_first_sender_from_withdrawing_the_extent() {
        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(1);
        let segment = Uuid::from_u128(2);
        let extent = SegmentExtent { base: 1, end: 1, begins_log: true, predecessor: None };
        let sent = records.edit_segment_drop(db, segment, DropEdit::Send(extent, LiveDrop::Prepared)).await.unwrap().unwrap();
        assert_eq!(sent.state, SegmentRetirementState::First(0));
        let reopened = CollectionRecords::new(&store);
        let retried = reopened.edit_segment_drop(db, segment, DropEdit::Send(extent, LiveDrop::Retry)).await.unwrap().unwrap();
        assert_eq!(retried.state, SegmentRetirementState::Shared);
        records.edit_segment_drop(db, segment, DropEdit::Withdraw(0)).await.unwrap().unwrap();
        assert_eq!(reopened.segment_drop(db, segment, extent).await.unwrap(), Some(SegmentRetirementState::Shared));
    }

    #[tokio::test]
    async fn a_delayed_journal_create_after_disposal_cannot_authorize_a_live_send() {
        let store = rtdb_unit_store::memory::units();
        let db = Uuid::from_u128(1);
        let id = Uuid::from_u128(2);
        let records = CollectionRecords::new(&store);
        let span = SegmentExtent { base: 1, end: 1, begins_log: true, predecessor: None };
        let request = DropEdit::Send(span, LiveDrop::Prepared);
        records.edit_segment_drop(db, id, request).await.unwrap().unwrap();
        assert!(records.segment_sends_open(db).await.unwrap());
        let ready = DisposalSettled { end: 1, lease_deadline: rtdb_log::WitnessedDeadline::from_micros(1) };
        records.prepare_declared_loss_completion(db, ready.end, ready.lease_deadline).await.unwrap();
        assert!(records.seal_disposal_leases(db, ready).await.unwrap().is_some());
        records.sweep_segment_journals(db).await.unwrap();
        let reopened = CollectionRecords::new(&store);
        let stale = reopened.edit_segment_drop(db, id, request).await.unwrap().unwrap();
        assert!(stale.state.prepared());
        assert!(!reopened.segment_sends_open(db).await.unwrap());
    }

    #[test]
    fn exhausted_journal_generation_survives_reopen_and_allows_only_terminal_progress() {
        let span = SegmentExtent { base: 1, end: 0, begins_log: true, predecessor: None };
        let row = SegmentRetirement {
            format: SEGMENT_RETIREMENT_FORMAT,
            extent: span,
            state: SegmentRetirementState::Withdrawn(u128::MAX),
        };
        let reopened = SegmentRetirement::decode(&row.encode().unwrap()).unwrap();
        assert_eq!(reopened, row);
        let fresh = DropEdit::Send(span, LiveDrop::Prepared);
        assert!(matches!(retirement::decide(Some(reopened), fresh), Ok(None)));
        let ended = retirement::decide(Some(reopened), DropEdit::End(span));
        assert!(matches!(ended, Ok(Some(record)) if record.state == SegmentRetirementState::Terminal));
    }

    #[tokio::test]
    async fn stale_retry_cannot_create_or_reopen_unprepared_and_terminal_rows() {
        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(1);
        let segment = Uuid::from_u128(2);
        let extent = SegmentExtent { base: 1, end: 1, begins_log: true, predecessor: None };
        let retry = DropEdit::Send(extent, LiveDrop::Retry);
        assert!(records.edit_segment_drop(db, segment, retry).await.unwrap().is_none());
        assert!(records.segment_retirements(db).await.unwrap().is_empty());
        records.record_outstanding_segment_drop(db, segment, extent).await.unwrap();
        let pending = records.edit_segment_drop(db, segment, retry).await.unwrap().unwrap();
        assert_eq!(pending.state, SegmentRetirementState::Pending);
        let prepare = DropEdit::Send(extent, LiveDrop::Prepared);
        records.edit_segment_drop(db, segment, prepare).await.unwrap().unwrap();
        records.edit_segment_drop(db, segment, DropEdit::Withdraw(0)).await.unwrap().unwrap();
        let withdrawn = records.edit_segment_drop(db, segment, retry).await.unwrap().unwrap();
        assert_eq!(withdrawn.state, SegmentRetirementState::Withdrawn(0));
        let named = SegmentExtent { begins_log: false, ..extent };
        let wrong = SegmentExtent { end: 2, ..named };
        assert!(records.edit_segment_drop(db, segment, DropEdit::End(wrong)).await.is_err());
        assert_eq!(records.segment_drop(db, segment, extent).await.unwrap(), Some(withdrawn.state));
        let terminal = records.edit_segment_drop(db, segment, DropEdit::End(named)).await.unwrap().unwrap();
        assert_eq!(terminal.extent, extent);
        for edit in [retry, prepare, DropEdit::Withdraw(0)] {
            let refused = records.edit_segment_drop(db, segment, edit).await.unwrap().unwrap();
            assert_eq!(refused.state, SegmentRetirementState::Terminal);
            assert!(!refused.state.prepared());
        }
    }

    #[tokio::test]
    async fn outstanding_segment_drop_preserves_order_refines_begins_log_and_tracks_sender() {
        use rtdb_log::time::WitnessedDeadline;

        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(9);
        let older = Uuid::from_u128(0xff);
        let newer = Uuid::from_u128(0x01);
        let unknown_origin = SegmentExtent { base: 1, end: 5, begins_log: false, predecessor: None };
        let authenticated = SegmentExtent { base: 1, end: 5, begins_log: true, predecessor: None };

        let recorded = records.record_outstanding_segment_drop(db, older, unknown_origin).await.unwrap();
        assert_eq!(recorded.state, SegmentRetirementState::Pending);
        assert!(!recorded.extent.begins_log);
        assert!(!recorded.state.prepared());
        assert_eq!(records.segment_drop(db, older, authenticated).await.unwrap(), Some(SegmentRetirementState::Pending));

        // Recording a newer segment with a smaller UUID still lists oldest-first by extent base.
        records.record_outstanding_segment_drop(db, newer, SegmentExtent { base: 6, end: 10, begins_log: false, predecessor: None }).await.unwrap();
        let ordered: Vec<_> = records.outstanding_segment_drops(db).await.unwrap().into_iter().map(|(id, _)| id).collect();
        assert_eq!(ordered, vec![older, newer]);

        // Authenticated genesis refines `begins_log: false -> true`; downgrading back to false is refused.
        let refined = records.record_outstanding_segment_drop(db, older, authenticated).await.unwrap();
        assert!(refined.extent.begins_log);
        assert!(records.segment_drop(db, older, unknown_origin).await.is_err());
        assert!(records.record_outstanding_segment_drop(db, older, SegmentExtent { base: 1, end: 6, begins_log: false, predecessor: None }).await.is_err());

        // Recording outstanding work on an already-settled row never resets its deadline or downgrades begins_log.
        let deadline = WitnessedDeadline::from_micros(50);
        records.settle_segment_drop(db, older, authenticated, deadline).await.unwrap();
        let kept = records.record_outstanding_segment_drop(db, older, unknown_origin).await.unwrap();
        assert_eq!(kept.state, SegmentRetirementState::Settled(deadline));
        assert!(kept.extent.begins_log);
        assert_eq!(
            records.outstanding_segment_drops(db).await.unwrap().into_iter().map(|(id, _)| id).collect::<Vec<_>>(),
            vec![newer],
        );
    }

    fn logged(root: RegisteredRoot) -> RootHistory {
        let mut history = RootHistory::default();
        history.publish(root.0 + 1, root).unwrap();
        history.cover(root.0 + 2, root.0 + 1, root).unwrap();
        history
    }

    #[test]
    fn fresh_cut_selects_only_the_covered_catalog_and_keeps_a_rival_pending() {
        let old = (20, [1; 32]);
        let cut = (24, [2; 32]);
        let rival = (24, [3; 32]);
        let required = BTreeSet::from([20, 24]);
        let mut history = logged(old);
        let (stage, selected) = RootRegister::default().for_writer(3, &history, Some(old), Some(cut), &required);
        assert_eq!(selected, Some(old));
        assert_eq!(stage.pending(), &[cut]);
        history.publish(28, cut).unwrap();
        assert_eq!(stage.for_writer(3, &history, Some(cut), None, &required), (stage.clone(), None));
        history.cover(29, 28, cut).unwrap();
        let (book, winner) = stage.for_writer(3, &history, Some(cut), Some(rival), &required);
        assert_eq!(winner, Some(cut));
        assert_eq!(book.pending(), &[rival]);
        assert_eq!(book.for_writer(3, &history, Some(rival), None, &required), (book.clone(), Some(cut)));
    }

    #[tokio::test]
    async fn an_added_root_is_pending_until_published_and_drops_no_other_root() {
        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(1);
        let (held, cut, boundary) = ((6, [1; 32]), (8, [2; 32]), (10, [3; 32]));
        records.write_root_register(db, 5, [held], Some(cut)).await.unwrap();
        let published = async || records.read_root_register(db).await.unwrap().unwrap().root_published().collect::<Vec<_>>();

        assert!(records.stage_boundary(db, AppendAuthority::fixture(5), boundary).await.unwrap().is_some());
        assert_eq!(published().await, vec![held], "no reader takes a root whose object has not landed for a published one");
        assert!(records.registered_root(db, boundary.0, boundary.1).await.unwrap(), "a pending root is protected from collection");
        assert!(records.observe_boundary(db, AppendAuthority::fixture(5), test_seal(boundary), true).await.unwrap().is_some());
        assert!(records.stage_boundary(db, AppendAuthority::fixture(5), boundary).await.unwrap().is_some());
        assert_eq!(published().await, vec![held, boundary], "a published root never returns to pending");
        assert!(records.registered_root(db, cut.0, cut.1).await.unwrap(), "another cut's pending root stays protected");

        let fenced = records.observe_boundary(db, AppendAuthority::fixture(4), test_seal((12, [4; 32])), true).await.unwrap_err();
        assert_eq!(fenced.code.name, crate::errors::WRITER_FENCED.name);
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
                assert_eq!(records.stage_boundary(db, AppendAuthority::fixture(5), root).await.unwrap().map(|staged| staged.root()), Some(root));
            }
            assert_eq!(records.observe_boundary(db, AppendAuthority::fixture(5), test_seal(first), true).await.unwrap(), Some(first));
            for _ in 0..2 {
                assert_eq!(records.observe_boundary(db, AppendAuthority::fixture(5), test_seal(second), true).await.unwrap(), Some(first), "the loser continues the published root");
                assert_eq!(records.observe_boundary(db, AppendAuthority::fixture(5), test_seal(first), true).await.unwrap(), Some(first));
            }
            let register = records.read_root_register(db).await.unwrap().unwrap();
            assert_eq!(register.root_published().collect::<Vec<_>>(), vec![below, first]);
            assert!(register.protected().any(|root| *root == second), "an erase job still finds the loser's files");

            let parked = (15, [4; 32]);
            let selected = records.register_writer_roots(db, AppendAuthority::fixture(5), &WriterRoots::fixture(&logged(first), Some(first), Some(parked), &BTreeSet::from([first.0]))).await.unwrap().0;
            assert_eq!(selected, Some(first));
            let key = CollectionKey::RootRegister { database: db }.encode().unwrap();
            let (bytes, tag) = store.get_tagged(&key).await.unwrap().unwrap();
            let (staged, _) = RootRegister::decode(&bytes).unwrap();
            assert_eq!(staged.root_published().collect::<Vec<_>>(), [first]);
            assert_eq!(staged.pending, [second, parked]);
            assert_eq!(records.observe_boundary(db, AppendAuthority::fixture(5), test_seal(second), true).await.unwrap(), Some(first));
            assert_eq!(store.get_tagged(&key).await.unwrap(), Some((bytes, tag)));

            records.write_root_register(db, 5, [parked], None).await.unwrap();
            assert_eq!(records.observe_boundary(db, AppendAuthority::fixture(5), test_seal(second), true).await.unwrap(), None);
            let cold = records.read_root_register(db).await.unwrap().unwrap();
            assert_eq!(cold.protected().copied().collect::<Vec<_>>(), [parked]);
            assert!(cold.pending.is_empty());
        }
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
        let (restored, _) = RootRegister::decode(&before.encode(WriteId::fresh()).unwrap()).unwrap();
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
        let project = async || records.register_writer_roots(db, AppendAuthority::fixture(2), &WriterRoots::fixture(&history, Some(newest), Some(staged), &required)).await.unwrap().0;
        assert_eq!(project().await, None);
        let (bytes, tag) = store.get_tagged(&key).await.unwrap().unwrap();
        assert_eq!(RootRegister::decode(&bytes).unwrap().0.pending(), &[newest, staged]);
        assert_eq!(project().await, None);
        assert_eq!(store.get_tagged(&key).await.unwrap(), Some((bytes, tag)));
        let swapped = RootRegister::default().for_writer(2, &history, Some(staged), Some(newest), &required).0;
        assert_eq!(swapped.pending(), &[newest, staged], "the order of the uploads is not stored");

        assert_eq!(records.stage_boundary(db, AppendAuthority::fixture(2), rival).await.unwrap().map(|staged| staged.root()), Some(rival));
        assert_eq!(records.observe_boundary(db, AppendAuthority::fixture(2), test_seal(staged), true).await.unwrap(), Some(staged));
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
        assert!(records.stage_boundary(db, AppendAuthority::fixture(2), proposed).await.unwrap().is_some());
        let (before, tag) = store.get_tagged(&key).await.unwrap().unwrap();
        let (stale, selected) = RootRegister::decode(&before).unwrap().0.for_writer(2, &logged(proposed), newest, None, &required);
        assert_eq!(selected, Some(proposed));
        for root in [prior, rival] {
            assert!(records.stage_boundary(db, AppendAuthority::fixture(2), root).await.unwrap().is_some());
            assert!(records.observe_boundary(db, AppendAuthority::fixture(2), test_seal(root), true).await.unwrap().is_some());
        }
        assert!(records.stage_boundary(db, AppendAuthority::fixture(2), staged).await.unwrap().is_some());
        assert_eq!(store.replace(&key, &tag, stale.encode(WriteId::fresh()).unwrap()).await.unwrap(), ReplaceOutcome::Conflict);

        let selected = records.register_writer_roots(db, AppendAuthority::fixture(2), &WriterRoots::fixture(&logged(proposed), newest, None, &required)).await.unwrap().0;
        assert_eq!(selected, Some(rival));
        let current = records.read_root_register(db).await.unwrap().unwrap();
        assert_eq!(current.root_published().collect::<Vec<_>>(), [prior, rival]);
        assert_eq!(current.pending, [proposed, staged]);
        let mut replayed = logged(proposed);
        current.resume_seals(&mut replayed);
        assert!(replayed.covers(rival));
        assert!(!replayed.covers(proposed));
        assert_eq!(current.for_writer(2, &replayed, newest, None, &required).0, current);
        assert_eq!(records.observe_boundary(db, AppendAuthority::fixture(2), test_seal(proposed), true).await.unwrap(), Some(rival));

        let later = (11, [5; 32]);
        let next = Some(later);
        records.register_writer_roots(db, AppendAuthority::fixture(3), &WriterRoots::fixture(&RootHistory::default(), Some(proposed), Some(later), &required)).await.unwrap();
        let takeover = records.read_root_register(db).await.unwrap().unwrap();
        assert_eq!(takeover.root_published().collect::<Vec<_>>(), [prior, rival]);
        assert_eq!(takeover.pending, [proposed, later]);
        assert_eq!(records.register_writer_roots(db, AppendAuthority::fixture(2), &WriterRoots::fixture(&logged(proposed), newest, None, &required)).await.unwrap_err().code, crate::errors::WRITER_FENCED);
        assert_eq!(records.register_writer_roots(db, AppendAuthority::fixture(3), &WriterRoots::fixture(&logged(later), next, None, &BTreeSet::from([9]))).await.unwrap().0, Some(later));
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
        records.stage_boundary(db, AppendAuthority::fixture(2), a).await.unwrap();
        assert_eq!(records.observe_boundary(db, AppendAuthority::fixture(2), test_seal(a), true).await.unwrap(), Some(a));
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
        records.stage_boundary(other, AppendAuthority::fixture(2), a).await.unwrap();
        assert_eq!(records.register_writer_roots(other, AppendAuthority::fixture(2), &WriterRoots::fixture(&hot, Some(b), None, &required)).await.unwrap().0, Some(b));
        assert_eq!(records.observe_boundary(other, AppendAuthority::fixture(2), test_seal(a), true).await.unwrap(), Some(b));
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

        let write = WriteId::fresh();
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
        let write = WriteId::fresh();
        let catalog = ImageConstraint::Catalog;
        let seal = ImageConstraint::Seal { object: [9; 32] };
        let last = entry(u64::MAX - 2, catalog).encode(write).unwrap();
        assert!(entry(u64::MAX - 1, catalog).encode(write).is_err());
        assert!(entry(u64::MAX - 1, seal).encode(write).is_ok());
        assert!(entry(u64::MAX, seal).encode(write).is_err());
        assert!(entry(2, ImageConstraint::Seal { object: logkeeper_contract::NO_ROOT }).encode(write).is_err());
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
            let bytes = book.encode(WriteId::fresh()).unwrap();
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
        assert!(records.stage_boundary(db, AppendAuthority::fixture(2), root).await.unwrap().is_some());
        records.register_writer_roots(db, AppendAuthority::fixture(2), &WriterRoots::fixture(&RootHistory::default(), None, None, &BTreeSet::new())).await.unwrap();
        assert_eq!(records.observe_boundary(db, AppendAuthority::fixture(2), test_seal(root), true).await.unwrap(), None);
        assert!(records.stage_boundary(db, AppendAuthority::fixture(2), root).await.unwrap().is_some());
        records.write_root_register(db, 2, [parked], None).await.unwrap();
        assert_eq!(records.stage_boundary(db, AppendAuthority::fixture(2), root).await.unwrap(), None);
        assert_eq!(records.observe_boundary(db, AppendAuthority::fixture(2), test_seal(root), true).await.unwrap(), None);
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
            db, AppendAuthority::fixture(epoch), &WriterRoots::fixture(history, Some(newest), staging, &required),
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
        assert!(records.observe_boundary(db, AppendAuthority::fixture(1), test_seal(old), false).await.unwrap().is_some());
        assert!(records.stage_boundary(db, AppendAuthority::fixture(1), pending).await.unwrap().is_some());
        let opened = Some(pending);
        assert_eq!(records.register_writer_roots(db, AppendAuthority::fixture(2), &WriterRoots::fixture(&RootHistory::default(), opened, Some(replacement), &required)).await.unwrap().0, None);
        let current = records.read_root_register(db).await.unwrap().unwrap();
        assert_eq!(current.root_published().collect::<Vec<_>>(), [old]);
        assert_eq!(current.pending, [pending, replacement]);
        records.register_writer_roots(db, AppendAuthority::fixture(2), &WriterRoots::fixture(&logged(replacement), Some(replacement), None, &required)).await.unwrap();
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
            db, AppendAuthority::fixture(epoch), &WriterRoots::fixture(history, None, None, &required),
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
        let admit = async |db, epoch, at| records.admit_park(db, AppendAuthority::fixture(epoch), at).await;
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
            let bytes = Bytes::from(register.to_bytes(WriteId::fresh().as_uuid().as_bytes()));
            let CreateOutcome::Created(tag) = store.create(&key, bytes.clone()).await.unwrap() else { panic!("fresh store") };
            assert_eq!(records.read_root_register(db).await.unwrap_err().code, crate::errors::ROOT_REGISTRY);
            assert_eq!(records.observe_boundary(db, AppendAuthority::fixture(3), test_seal(b), true).await.unwrap_err().code, crate::errors::ROOT_REGISTRY);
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
        let write = WriteId::fresh();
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
        let delayed = RootRegister::decode(&settled).unwrap().0.encode(WriteId::fresh()).unwrap();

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
        let predecessor = observe(WriteId::fresh());
        let Ok(edited) = register.clone().edited(2, RootEdit::Install(&register)) else { panic!("the register is of this epoch") };
        let write = RootWrite::schedule(&edited, Some(&predecessor)).unwrap();
        let (stored, identity) = RootRegister::decode(&write.bytes).unwrap();
        assert_ne!(identity, predecessor.write);
        assert_eq!(stored, register);
        assert_eq!(write.settle(Some(&observe(identity))), TaggedSettlement::Landed);
        let mut rival = observe(identity);
        rival.register.epoch += 1;
        rival.bytes = rival.register.encode(identity).unwrap();
        assert_eq!(write.settle(Some(&rival)), TaggedSettlement::Superseded, "another register is not this proposal");
        assert_eq!(write.settle(Some(&predecessor)), TaggedSettlement::Resend);
        assert_eq!(write.settle(Some(&observe(WriteId::fresh()))), TaggedSettlement::Superseded, "an equal register from another write");
        assert_eq!(write.settle(None), TaggedSettlement::Superseded);
        let create = RootWrite::schedule(&edited, None).unwrap();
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
        assert_eq!(records.stage_boundary(db, AppendAuthority::fixture(1), boundary).await.unwrap().map(|staged| staged.root()), Some(boundary));
        assert_eq!(records.observe_boundary(db, AppendAuthority::fixture(2), test_seal(boundary), true).await.unwrap(), None);
        assert_eq!(records.registered_epoch(db).await.unwrap(), 1);
        assert!(records.registered_root(db, boundary.0, boundary.1).await.unwrap());
        assert!(!records.has_published_root(db).await.unwrap());
        assert_eq!(records.observe_boundary(db, AppendAuthority::fixture(1), test_seal(boundary), true).await.unwrap(), Some(boundary));
        assert_eq!(records.stage_boundary(db, AppendAuthority::fixture(2), older).await.unwrap(), None);
        assert_eq!(records.registered_epoch(db).await.unwrap(), 1);
        assert_eq!(records.stage_boundary(db, AppendAuthority::fixture(2), later).await.unwrap().map(|staged| staged.root()), Some(later));
        assert_eq!(records.observe_boundary(db, AppendAuthority::fixture(3), test_seal(later), false).await.unwrap(), Some(later));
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
        assert_eq!(sealed.recorded_seals().into_keys().collect::<Vec<_>>(), sealed.retired_keys(), "only a retired object loses its key");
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
        let final_record = FinalRetirement::from_keys(db, DisposalEnd::Unborn, rtdb_log::WitnessedDeadline::from_micros(0), [data]).unwrap();
        records.write_final_retirement(&final_record).await.unwrap();
        assert_eq!(records.final_retirement(db).await.unwrap(), Some(final_record));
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

        records.commit_log_tail(db, Lsn(11), rtdb_value::coord::Version(0), Some(ring), pages).await.unwrap();
        assert_eq!(held().await.len(), 2, "without a version there is nothing to put in the claim's place");
        for _ in 0..2 {
            records.commit_log_tail(db, Lsn(11), rtdb_value::coord::Version(9), Some(ring), pages).await.unwrap();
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

        let bad = ObjectKey::new(format!("collection/tombstone/{}", db.simple())).unwrap();
        assert!(matches!(store.create(&bad, Bytes::new()).await.unwrap(), CreateOutcome::Created(_)));
        assert_eq!(records.tombstones(db).await.unwrap_err().code.name, "rtdb/collection-key");
    }

    /// F13-9: a drop names no successor, so a live fork without a root never holds its segments. A split's children do, each
    /// until a covered root of its own.
    #[tokio::test(start_paused = true)]
    async fn only_the_successors_an_end_names_hold_its_segments() {
        use rtdb_lineage::lineage::{Birth, BornOn};
        use rtdb_log::{memory::KeeperCell, succession::{SplitChild, Successor}, terminal::LogEnding};

        let keepers = KeeperCell::new(std::time::Duration::from_millis(100), Arc::new(logkeeper_testkit::MemorySegmentKeys::new())).unwrap();
        let (log, heads) = keepers.scoped_handle(1);
        let logs = rtdb_log::PoolLog::new(log, keepers.verifier(), rtdb_log::CellLimits::TEST_DEFAULT, keepers.scope())
            .with_scoped_heads(heads);
        let ended = async |database: Uuid, ending: LogEnding| {
            let log = logs.database(database);
            let born = log.create(Bytes::from_static(b"root")).await.unwrap();
            let evidence = serde_json::json!({"predecessor": born.version.0}).to_string();
            log.seal_terminal_at(born.version, ending, Lsn(0), Bytes::from(evidence)).await.unwrap();
            log.head().await.unwrap()
        };
        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let [dropped, fork, split, left, right] = [1, 2, 3, 4, 5].map(Uuid::from_u128);

        lineage::record_child(&store, dropped, fork, Birth::Fork { at: 7, as_of: None }, None, BornOn::default()).await.unwrap();
        let head = ended(dropped, LogEnding::Drop { through: Lsn(0) }).await;
        assert!(records.settled_children(dropped, &head).await.is_ok(), "a live fork without a root holds no segment of its parent");

        let children = [left, right].map(|db| SplitChild { successor: Successor { pool: logs.scope.pool.clone(), db }, filter: [4; 32] });
        let head = ended(split, LogEnding::Split { expected_end: Lsn(0), children: children.to_vec() }).await;
        let settled = async || records.settled_children(split, &head).await.map(drop).map_err(|error| error.category());
        let busy = Err(rtdb_value::error::AnomalyCategory::Busy);

        records.write_root_register(left, 1, [(6, [1; 32])], None).await.unwrap();
        assert_eq!(settled().await, busy, "the other child has no root");
        let unreadable = CollectionKey::RootRegister { database: right }.encode().unwrap();
        store.create(&unreadable, Bytes::from_static(b"not a register")).await.unwrap();
        assert_eq!(settled().await, busy, "nobody can tell what the other child needs");
        records.withdraw_root_register(right).await.unwrap();
        records.write_root_register(right, 1, [(8, [2; 32])], None).await.unwrap();
        assert_eq!(settled().await, Ok(()));
    }

    fn placed_in(cell: &str) -> rtdb_domain::placement::Scope {
        rtdb_domain::placement::Scope {
            cell: cell.to_owned().try_into().unwrap(),
            pool: rtdb_domain::placement::PoolId::new("dom".to_owned().try_into().unwrap(), "pool".to_owned().try_into().unwrap()),
        }
    }

    /// Authentic test clock that signs real Ed25519 3-zone `SignedWitness` quorums
    /// and feeds them through `DatabaseLog::over` -> `KeeperTime::witness_scope()`
    /// so tests exercise the real production verification pipeline with zero legacy
    /// `Witnessed` constructors or visibility overrides (F14-07).
    struct AuthenticTestClock {
        stall_recovery: bool,
        followed: std::sync::Mutex<Vec<logkeeper_contract::SegmentId>>,
        keepers: [(logkeeper_contract::KeeperId, logkeeper_contract::Zone, logkeeper_contract::Signer); 3],
        clock_bounds: logkeeper_contract::ClockBounds,
        raw_at_us: std::sync::atomic::AtomicI64,
        next_nonce: std::sync::atomic::AtomicU64,
        refuse_round: Option<u64>,
    }

    struct TestKeeperSigner<'a> {
        id: logkeeper_contract::KeeperId,
        signer: &'a logkeeper_contract::Signer,
    }

    impl logkeeper_contract::IdentitySigner for TestKeeperSigner<'_> {
        fn node(&self) -> logkeeper_contract::NodeId {
            logkeeper_contract::NodeId(self.id.0)
        }

        fn sign(
            &self,
            kind: logkeeper_contract::SignKind,
            bytes: &[u8],
        ) -> std::io::Result<logkeeper_contract::IdentitySignature> {
            logkeeper_contract::IdentitySignature::new(
                vec![self.signer.public_key().to_vec()],
                logkeeper_contract::ED25519,
                self.signer.sign(kind, bytes).to_vec(),
            )
        }
    }

    impl AuthenticTestClock {
        fn new(clock_bounds: logkeeper_contract::ClockBounds) -> Self {
            use logkeeper_contract::{KeeperId, Signer, Zone};
            Self {
                keepers: [
                    (KeeperId(1), Zone::new("az1").unwrap(), Signer::from_seed(&[1u8; 32])),
                    (KeeperId(2), Zone::new("az2").unwrap(), Signer::from_seed(&[2u8; 32])),
                    (KeeperId(3), Zone::new("az3").unwrap(), Signer::from_seed(&[3u8; 32])),
                ],
                clock_bounds,
                raw_at_us: std::sync::atomic::AtomicI64::new(0),
                next_nonce: std::sync::atomic::AtomicU64::new(1),
                refuse_round: None,
                stall_recovery: false,
                followed: Default::default(),
            }
        }

        fn set_target_lower(&self, lower_us: i64) {
            let ahead = i64::try_from(self.clock_bounds.max_ahead_us).unwrap();
            self.raw_at_us.store(lower_us + ahead, std::sync::atomic::Ordering::Relaxed);
        }
    }

    impl logkeeper_contract::IdentityVerifier for AuthenticTestClock {
        fn replication(&self) -> logkeeper_contract::Replication {
            logkeeper_contract::Replication::Standard
        }

        fn verify_identity(
            &self,
            keeper: logkeeper_contract::KeeperId,
            _at_ms: u64,
            kind: logkeeper_contract::SignKind,
            bytes: &[u8],
            signature: &logkeeper_contract::IdentitySignature,
        ) -> Option<logkeeper_contract::Zone> {
            let (_, zone, signer) = self.keepers.iter().find(|(id, _, _)| *id == keeper)?;
            if signature.scheme != logkeeper_contract::ED25519 {
                return None;
            }
            let sig = <&[u8; 64]>::try_from(signature.signature()).ok()?;
            logkeeper_contract::verify_signature(&signer.public_key(), kind, bytes, sig)
                .then(|| zone.clone())
        }

        fn verify_keeper_node(
            &self,
            _keeper: logkeeper_contract::KeeperId,
            _cluster: &logkeeper_contract::ClusterId,
            _at_ms: u64,
            _kind: logkeeper_contract::SignKind,
            _bytes: &[u8],
            _signature: &logkeeper_contract::IdentitySignature,
        ) -> bool {
            false
        }

        fn verify_caller(
            &self,
            _at_ms: u64,
            _kind: logkeeper_contract::SignKind,
            _bytes: &[u8],
            _signature: &logkeeper_contract::IdentitySignature,
        ) -> Option<logkeeper_contract::Caller> {
            None
        }

        fn snapshot(&self) -> Option<Arc<dyn logkeeper_contract::IdentityVerifier>> { None }
    }

    impl logkeeper_contract::Clock for AuthenticTestClock {
        fn witness<'a>(
            &'a self,
            group: &'a logkeeper_contract::GroupRef,
        ) -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::ReadResult<logkeeper_contract::Witnessed>> {
            let at_us = self.raw_at_us.load(std::sync::atomic::Ordering::Relaxed);
            let seq = self.next_nonce.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if self.refuse_round == Some(seq) {
                return Box::pin(async { Err(logkeeper_contract::Refusal::Unreachable) });
            }
            let mut nonce = [0u8; 32];
            nonce[..8].copy_from_slice(&seq.to_be_bytes());
            let answers: Vec<logkeeper_contract::SignedWitness> = self
                .keepers
                .iter()
                .map(|(id, zone, signer)| {
                    logkeeper_contract::SignedWitness::sign(
                        &TestKeeperSigner { id: *id, signer },
                        logkeeper_contract::StoreIncarnation::volatile(*id),
                        &group.cluster,
                        zone,
                        at_us,
                        self.clock_bounds,
                        &nonce,
                    )
                    .expect("valid Ed25519 witness signature")
                })
                .collect();
            Box::pin(async move { Ok(logkeeper_contract::Witnessed::of(nonce, answers)) })
        }
    }

    impl logkeeper_contract::LogNode for AuthenticTestClock {
        fn log_node(&self) -> logkeeper_contract::NodeId { logkeeper_contract::NodeId(1) }
    }

    impl logkeeper_contract::Heads for AuthenticTestClock {
        fn birth<'a>(&'a self, _: &'a logkeeper_contract::LogRef, _: logkeeper_contract::Birth)
            -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::WriteResult<logkeeper_contract::Versioned<logkeeper_contract::Head>>> {
            unimplemented!("clock-only witness test harness")
        }
        fn seal(&self, _: logkeeper_contract::SealEnvelope)
            -> logkeeper_contract::BoxFuture<'_, logkeeper_contract::WriteResult<logkeeper_contract::Sealed>> {
            unimplemented!("clock-only witness test harness")
        }
        fn set_annex<'a>(&'a self, _: &'a logkeeper_contract::LogRef, _: logkeeper_contract::HeadVersion, _: Bytes)
            -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::WriteResult<logkeeper_contract::Versioned<logkeeper_contract::Head>>> {
            unimplemented!("clock-only witness test harness")
        }
    }

    impl logkeeper_contract::HeadReads for AuthenticTestClock {
        fn head<'a>(&'a self, _: &'a logkeeper_contract::LogRef)
            -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::ReadResult<Option<logkeeper_contract::Versioned<logkeeper_contract::Head>>>> {
            unimplemented!("clock-only witness test harness")
        }
        fn fresh<'a>(&'a self, _: &'a logkeeper_contract::LogRef)
            -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::ReadResult<logkeeper_contract::Fresh>> {
            unimplemented!("clock-only witness test harness")
        }
        fn feed<'a>(&'a self, _: &'a logkeeper_contract::LogRef, _: logkeeper_contract::Lsn, _: usize)
            -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::ReadResult<logkeeper_contract::Feed>> {
            unimplemented!("clock-only witness test harness")
        }
    }

    impl logkeeper_contract::SegmentReads for AuthenticTestClock {
        fn query<'a>(&'a self, _: &'a logkeeper_contract::SegmentRef)
            -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::ReadResult<logkeeper_contract::Query>> {
            unimplemented!("clock-only witness test harness")
        }
        fn read<'a>(&'a self, _: &'a logkeeper_contract::SegmentRef, _: logkeeper_contract::Lsn, _: usize)
            -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::ReadResult<logkeeper_contract::AcceptedPage>> {
            unimplemented!("clock-only witness test harness")
        }
        fn read_sealed<'a>(&'a self, _: &'a logkeeper_contract::SegmentRef, _: &'a logkeeper_contract::NamedCheckpoint, _: logkeeper_contract::Lsn, _: usize)
            -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::ReadResult<logkeeper_contract::AcceptedPage>> {
            unimplemented!("clock-only witness test harness")
        }
        fn predecessor<'a>(&'a self, _: &'a logkeeper_contract::SegmentRef)
            -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::ReadResult<Option<logkeeper_contract::SegmentRef>>> {
            unimplemented!("clock-only witness test harness")
        }
        fn genesis<'a>(&'a self, _: &'a logkeeper_contract::LogRef, _: logkeeper_contract::SegmentId, _: &'a [logkeeper_contract::Member])
            -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::ReadResult<logkeeper_contract::SegmentRef>> {
            unimplemented!("clock-only witness test harness")
        }
        fn latest_seal<'a>(&'a self, _: &'a logkeeper_contract::SegmentRef)
            -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::ReadResult<Option<logkeeper_contract::BatchSeal>>> {
            unimplemented!("clock-only witness test harness")
        }
        fn seals_after<'a>(&'a self, _: &'a logkeeper_contract::SegmentRef, _: logkeeper_contract::Lsn, _: logkeeper_contract::Lsn, _: usize)
            -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::ReadResult<Vec<logkeeper_contract::BatchSeal>>> {
            unimplemented!("clock-only witness test harness")
        }
        fn seal_holding<'a>(&'a self, _: &'a logkeeper_contract::SegmentRef, _: logkeeper_contract::Lsn)
            -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::ReadResult<logkeeper_contract::BatchSeal>> {
            unimplemented!("clock-only witness test harness")
        }
        fn plain_batch<'a>(&'a self, _: &'a logkeeper_contract::SegmentRef, _: logkeeper_contract::Lsn)
            -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::ReadResult<logkeeper_contract::PlainBatch>> {
            unimplemented!("clock-only witness test harness")
        }
        fn plain_batch_sealed<'a>(&'a self, _: &'a logkeeper_contract::SegmentRef, _: &'a logkeeper_contract::NamedCheckpoint, _: logkeeper_contract::Lsn)
            -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::ReadResult<logkeeper_contract::PlainBatch>> {
            unimplemented!("clock-only witness test harness")
        }
        fn recovery_bound<'a>(&'a self, _: &'a logkeeper_contract::SegmentRef, _: &'a logkeeper_contract::BatchSeal)
            -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::ReadResult<logkeeper_contract::BatchSeal>> {
            unimplemented!("clock-only witness test harness")
        }
        fn stamp<'a>(&'a self, _: &'a logkeeper_contract::SegmentRef)
            -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::ReadResult<logkeeper_contract::Stamps>> {
            unimplemented!("clock-only witness test harness")
        }
        fn open_votes<'a>(&'a self, _: &'a logkeeper_contract::SegmentRef, _: usize)
            -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::ReadResult<Option<(logkeeper_contract::Lsn, logkeeper_contract::HeldVotes)>>> {
            unimplemented!("clock-only witness test harness")
        }
        fn quorum_fence<'a>(&'a self, _: &'a logkeeper_contract::SegmentRef)
            -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::ReadResult<logkeeper_contract::QuorumFenceOutcome>> {
            unimplemented!("clock-only witness test harness")
        }
    }

    impl logkeeper_contract::Maintenance for AuthenticTestClock {
        fn fence<'a>(&'a self, _: &'a logkeeper_contract::SegmentRef)
            -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::WriteResult<logkeeper_contract::FenceCertificate>> {
            unimplemented!("clock-only witness test harness")
        }
        fn drop_segment_past<'a>(&'a self, _: &'a logkeeper_contract::SegmentRef, _: &'a logkeeper_contract::NamedCheckpoint, _: &'a dyn logkeeper_contract::UnheldSource)
            -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::WriteResult<()>> {
            unimplemented!("clock-only witness test harness")
        }
        fn drop_parked_orphan_key<'a>(
            &'a self, _: &'a logkeeper_contract::LogRef, _: logkeeper_contract::SegmentId,
            _: logkeeper_contract::ParkedEvidence<'a>,
        ) -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::WriteResult<()>> {
            unimplemented!("clock-only witness test harness")
        }
        fn release<'a>(&'a self, _: &'a logkeeper_contract::LogRef, _: logkeeper_contract::SegmentId, _: &'a [logkeeper_contract::Member])
            -> logkeeper_contract::BoxFuture<'a, logkeeper_contract::ReadResult<logkeeper_contract::ReleaseAnswer>> {
            unimplemented!("clock-only witness test harness")
        }
    }

    impl logkeeper_contract::SegmentKeys for AuthenticTestClock {
        fn retirement_log<'a>(
            &'a self, _: &'a logkeeper_contract::ScopeId, _: Option<logkeeper_contract::LogId>,
        ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<Option<logkeeper_contract::LogId>, logkeeper_contract::SegmentKeyObservationError>> {
            panic!("unexpected retirement_log in isolated test port")
        }

        fn list_page<'a>(
            &'a self, _: logkeeper_contract::LogId, _: Option<logkeeper_contract::SegmentId>, _: usize, _: std::time::Duration,
        ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<logkeeper_contract::ListedSegmentKeyPage, logkeeper_contract::SegmentKeyError>> {
            panic!("unexpected list_page in isolated test port")
        }

        fn inspect_live<'a>(
            &'a self, _: logkeeper_contract::LogId, _: logkeeper_contract::SegmentId,
        ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<Option<logkeeper_contract::ListedSegmentKey>, logkeeper_contract::SegmentKeyError>> {
            panic!("unexpected inspect_live in isolated test port")
        }

        fn retirement_candidates<'a>(
            &'a self, _: &'a logkeeper_contract::ScopeId, _: logkeeper_contract::LogId, _: Option<logkeeper_contract::SegmentId>, _: usize,
        ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<(Vec<logkeeper_contract::SegmentId>, Option<logkeeper_contract::SegmentId>), logkeeper_contract::SegmentKeyObservationError>> {
            panic!("unexpected retirement_candidates in isolated test port")
        }

        fn create<'a>(&'a self, _: &'a logkeeper_contract::LogRef, _: logkeeper_contract::SegmentId, _: logkeeper_contract::HeadVersion, _: &'a logkeeper_contract::Key32)
            -> logkeeper_contract::BoxFuture<'a, std::result::Result<(), logkeeper_contract::SegmentKeyError>> {
            unimplemented!("clock-only witness test harness")
        }
        fn get<'a>(&'a self, _: &'a logkeeper_contract::LogRef, _: logkeeper_contract::SegmentId)
            -> logkeeper_contract::BoxFuture<'a, std::result::Result<logkeeper_contract::SegmentKey, logkeeper_contract::SegmentKeyError>> {
            unimplemented!("clock-only witness test harness")
        }
        fn delete<'a>(&'a self, _: &'a logkeeper_contract::DeadKey)
            -> logkeeper_contract::BoxFuture<'a, std::result::Result<(), logkeeper_contract::SegmentKeyError>> {
            unimplemented!("clock-only witness test harness")
        }
        fn follow_retirement<'a>(&'a self, _: &'a logkeeper_contract::ScopeId, _: logkeeper_contract::LogId, id: logkeeper_contract::SegmentId)
            -> logkeeper_contract::BoxFuture<'a, std::result::Result<bool, logkeeper_contract::SegmentKeyObservationError>> {
            Box::pin(async move {
                self.followed.lock().unwrap().push(id);
                if !self.stall_recovery { return Ok(false); }
                match id.0 {
                    2..=17 => std::future::pending().await,
                    18 | 20 => Ok(true),
                    21 => Err(logkeeper_contract::SegmentKeyObservationError::Denied {
                        operation: logkeeper_contract::ObjectOperation::Get, object: "secondary".into(),
                    }),
                    _ => panic!("followed an unconfirmed or fully retired key"),
                }
            })
        }

        fn observe_retirement<'a>(&'a self, _: &'a logkeeper_contract::ScopeId, _: logkeeper_contract::LogId, id: logkeeper_contract::SegmentId)
            -> logkeeper_contract::BoxFuture<'a, std::result::Result<logkeeper_contract::SegmentKeyRetirement, logkeeper_contract::SegmentKeyObservationError>> {
            use logkeeper_contract::SegmentKeyRetirement::{Retired, Unsettled};
            assert!(self.stall_recovery);
            Box::pin(async move {
                let followed = self.followed.lock().unwrap().contains(&id);
                match (id.0, followed) {
                    (1, _) | (20, true) => std::future::pending().await,
                    (18, true) | (19, _) => Ok(Retired),
                    _ => Ok(Unsettled),
                }
            })
        }
        fn list<'a>(&'a self, _: logkeeper_contract::LogId)
            -> logkeeper_contract::BoxFuture<'a, std::result::Result<Vec<logkeeper_contract::ListedSegmentKey>, logkeeper_contract::SegmentKeyError>> {
            unimplemented!("clock-only witness test harness")
        }
    }

    /// X08-3: retired key-lease records preserve monotone L_KEY deadlines per scope, prune past entries on write,
    /// and collapse conservatively to `Unbounded` above MAX_RETIRED_KEY_LEASES.
    #[tokio::test]
    async fn retired_key_leases_merge_prune_and_bound_entries() {
        use logkeeper_contract::ClockBounds;
        use rtdb_value::timestamp::Timestamp;

        let db = Uuid::from_u128(9);
        let clock = Arc::new(AuthenticTestClock::new(ClockBounds::DEFAULT));
        let scope = placed_in("cell");
        let db_log = rtdb_log::DatabaseLog::over(
            std::sync::Arc::new(logkeeper_effects::Host::new()),
            Arc::clone(&clock),
            Arc::clone(&clock) as Arc<dyn logkeeper_contract::SegmentKeys>,
            Arc::new(logkeeper_contract::NoneRetired::new(Arc::clone(&clock) as _)),
            rtdb_log::CellLimits::TEST_DEFAULT,
            &scope,
            db,
        );
        let keeper_time = rtdb_log::KeeperTime::new(&db_log);
        let witness_at = |target_lower: i64| {
            let clock = Arc::clone(&clock);
            let keeper_time = keeper_time.clone();
            async move {
                clock.set_target_lower(target_lower);
                let witnessed = keeper_time.witness_scope().await.unwrap();
                assert_eq!(witnessed.lower(), Timestamp(target_lower));
                assert!(witnessed.is_online());
                witnessed
            }
        };

        let until = rtdb_log::WitnessedDeadline::from_micros;
        let (store, retirement) = rtdb_unit_store::memory::units_and_retirement();
        let records = CollectionRecords::new(&store);

        let w100 = witness_at(100).await;
        records.record_retired_key_leases(db, &[
            RetiredKeyLease { scope: LeaseScope::OrphanProjected { projected: 5 }, lease_deadline: until(200) },
            RetiredKeyLease { scope: LeaseScope::RetirementAt { at: 10 }, lease_deadline: until(150) },
        ], Some(w100)).await.unwrap();
        let stored = records.retired_key_leases(db).await.unwrap();
        assert!(stored.holds_erase(10, 12, w100), "projected 5 < reflected 10 holds until 200");
        assert!(!stored.holds_erase(5, 8, w100), "projected 5 >= reflected 5 and retirement 10 > bound 8");
        assert!(!stored.holds_unbounded(w100));

        let w200 = witness_at(200).await;
        assert!(!stored.holds_erase(10, 12, w200), "once keeper lower bound reaches deadline, lease is past");

        let w250 = witness_at(250).await;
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
        assert!(reopened.holds_unbounded(witness_at(later - 1).await));
        let elapsed = witness_at(later).await;
        assert!(!reopened.holds_unbounded(elapsed));
        let lease_key = CollectionKey::RetiredKeyLeases { database: db }.encode().unwrap();
        let (stale, tag) = records.tagged_lease_row(&lease_key).await.unwrap();
        records.record_retired_key_leases(db, &[
            RetiredKeyLease { scope: LeaseScope::Unbounded, lease_deadline: until(later + 1) },
        ], None).await.unwrap();
        let extended = records.retired_key_leases(db).await.unwrap();
        assert!(extended.holds_unbounded(elapsed));
        records.register_segment_lease(db, SegmentId(17), Lsn(3), Lsn(5)).await.unwrap();
        assert!(!records.publish_lease_row(&lease_key, tag.as_ref(), stale).await.unwrap());
        let current = CollectionRecords::new(&store).retired_key_leases(db).await.unwrap();
        assert_eq!(current.pending_segments, vec![Uuid::from_u128(17)]);
        assert_eq!(current.max_deadline(), Some(until(later + 1)));
        let after_extension = witness_at(later + 1).await;
        assert!(!extended.holds_unbounded(after_extension));
        assert!(current.holds_unbounded(after_extension));

        let child = Uuid::from_u128(10);
        let ready = DisposalSettled { end: 7, lease_deadline: until(200) };
        records.prepare_declared_loss_completion(child, ready.end, ready.lease_deadline).await.unwrap();
        let key = CollectionKey::RetiredKeyLeases { database: child }.encode().unwrap();
        let (_, absent) = records.tagged_lease_row(&key).await.unwrap();
        assert!(absent.is_none());
        let late = RetiredKeyLease { scope: LeaseScope::RetirementAt { at: 9 }, lease_deadline: until(300) };
        records.record_retired_key_leases(child, &[late], None).await.unwrap();
        assert!(!records.publish_lease_row(&key, absent.as_ref(), LeaseRow::Sealed).await.unwrap());
        assert!(records.seal_disposal_leases(child, ready).await.unwrap().is_some());
        let reopened = CollectionRecords::new(&store);
        let leases = reopened.retired_key_leases(child).await.unwrap();
        assert!(leases.holds_unbounded(w250));
        assert!(leases.holds_erase(1, 1, w250));
        assert!(reopened.disposal_settled(child).await.unwrap().is_none());
        reopened.sweep_segment_journals(child).await.unwrap();
        let cold = CollectionRecords::new(&store);
        let receipt = cold.finish_disposal(child, &retirement).await.unwrap().unwrap();
        assert_eq!(receipt.lease_deadline, until(300));
        assert_eq!(cold.finish_disposal(child, &retirement).await.unwrap(), Some(receipt));
        assert!(cold.retired_key_leases(child).await.unwrap().holds_unbounded(w250));
        assert!(!cold.retired_key_leases(child).await.unwrap().holds_unbounded(after_extension));
    }

    #[test]
    fn an_open_row_releases_only_the_sampled_hint_after_a_successful_fence() {
        use demand_run::{Act, DemandRun, Stage, Told, fence_result, open_row};
        use rtdb_effects::plan::Next;
        let reading = || DemandRun { stage: Stage::ReadingRow };
        assert!(matches!(reading().on(open_row::<_, u64, ()>(1, 23)), Next::Done(Ok(true))));
        for installed in [false, true] {
            let Next::Ask(Act::ReadHint, run) = reading().on(open_row::<_, u64, ()>(0, 23)) else { panic!() };
            let Next::Ask(Act::Fence(23, observed), run) = run.on(Told::<_, u64, ()>::Hint(41)) else { panic!() };
            let next = run.on(fence_result::<_, _, ()>(installed, observed));
            if installed {
                assert!(matches!(next, Next::Ask(Act::Unhint(41), _)));
            } else {
                assert!(matches!(next, Next::Done(Ok(false))));
            }
        }
    }

    #[tokio::test]
    async fn demand_cleanup_fences_a_delayed_create_and_an_identical_empty_replacement() {
        let leaf = rtdb_blob::memory::MemoryBlobStore::content_tagged("segment-demand");
        let store = rtdb_unit_store::memory::units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings());
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(17);
        let key = CollectionKey::RetiredKeyLeases { database: db }.encode().unwrap();
        let hint = CollectionKey::SegmentDemand { database: db }.encode().unwrap();
        for present in [false, true] {
            let (_, old) = records.tagged_lease_row(&key).await.unwrap();
            assert_eq!(old.is_some(), present);
            assert!(records.advertise_segment_demand(db).await.unwrap());
            assert!(!records.segment_collection_due(db).await.unwrap());
            let delayed = LeaseRow::Open(RetiredKeyLeases {
                pending_segments: vec![Uuid::from_u128(7)], entries: vec![],
            });
            assert!(!records.publish_lease_row(&key, old.as_ref(), delayed).await.unwrap());
            assert!(store.get_tagged(&hint).await.unwrap().is_none());
        }
        assert!(records.advertise_segment_demand(db).await.unwrap());
        let (_, observed) = store.get_tagged(&hint).await.unwrap().unwrap();
        let (empty, tag) = records.tagged_lease_row(&key).await.unwrap();
        assert!(records.publish_lease_row(&key, tag.as_ref(), empty).await.unwrap());
        records.register_segment_lease(db, SegmentId(7), Lsn(3), Lsn(5)).await.unwrap();
        assert!(matches!(store.delete_tagged(&hint, &observed).await.unwrap(), rtdb_blob::DeleteOutcome::Conflict));
        assert!(CollectionRecords::new(&store).segment_collection_due(db).await.unwrap());
    }

    #[tokio::test]
    async fn failed_advertisement_cannot_publish_and_failed_registration_leaves_only_a_hint() {
        let units = rtdb_unit_store::memory::MemoryUnits::new();
        let probe = rtdb_blob::probe::Probe::new();
        let store = units.reader(|inner| probe.decorate(inner));
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(3);
        for family in ["segment-demand", "retired-key-leases"] {
            probe.fail_next_write(family);
            assert!(records.register_segment_lease(db, SegmentId(7), Lsn(3), Lsn(5)).await.is_err());
            assert!(records.retired_key_leases(db).await.unwrap().pending_segments.is_empty());
            let (page, _) = records.segment_lease_page(None).await.unwrap();
            assert_eq!(page.len(), usize::from(family == "retired-key-leases"));
            assert!(!records.segment_collection_due(db).await.unwrap());
            assert!(records.segment_lease_page(None).await.unwrap().0.is_empty());
        }
        assert_eq!(probe.failures(), 2);
    }

    #[tokio::test]
    async fn one_registration_among_ten_thousand_lease_rows_takes_one_demand_page() {
        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let deadline = RetiredKeyLease {
            scope: LeaseScope::Unbounded, lease_deadline: rtdb_log::WitnessedDeadline::from_micros(100),
        };
        for n in 1..10_000 {
            records.record_retired_key_leases(Uuid::from_u128(n), &[deadline], None).await.unwrap();
        }
        let db = Uuid::from_u128(10_000);
        for id in [7, 7, 8] {
            records.register_segment_lease(db, SegmentId(id), Lsn(3), Lsn(5)).await.unwrap();
        }
        let (page, next) = CollectionRecords::new(&store).segment_lease_page(None).await.unwrap();
        assert!(next.is_none());
        assert_eq!(page.into_iter().collect::<Result<Vec<_>>>().unwrap(), [db]);
        assert!(records.segment_collection_due(db).await.unwrap());
        assert_eq!(records.retired_key_leases(db).await.unwrap().pending_segments,
            [Uuid::from_u128(7), Uuid::from_u128(8)]);
    }

    #[tokio::test]
    async fn sealed_name_excludes_a_delayed_create_even_after_settlement() {
        let (store, retirement) = rtdb_unit_store::memory::units_and_retirement();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(33);
        let key = CollectionKey::RetiredKeyLeases { database: db }.encode().unwrap();
        let (_, tag) = records.tagged_lease_row(&key).await.unwrap();
        assert!(tag.is_none());
        let delayed = LeaseRow::Open(RetiredKeyLeases {
            pending_segments: vec![Uuid::from_u128(1)], entries: Vec::new(),
        });
        records.prepare_declared_loss_completion(db, 3, rtdb_log::WitnessedDeadline::from_micros(200)).await.unwrap();
        assert!(records.finish_disposal(db, &retirement).await.unwrap().is_some());
        assert!(!records.publish_lease_row(&key, tag.as_ref(), delayed).await.unwrap());
        assert!(matches!(records.tagged_lease_row(&key).await.unwrap().0, LeaseRow::Sealed));
        assert!(records.register_segment_lease(db, SegmentId(1), Lsn(3), Lsn(5)).await.is_err());
    }

    #[tokio::test]
    async fn registration_between_ready_raise_and_seal_blocks_the_stale_finisher() {
        let (store, retirement) = rtdb_unit_store::memory::units_and_retirement();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(34);
        let key = CollectionKey::RetiredKeyLeases { database: db }.encode().unwrap();
        let until = rtdb_log::WitnessedDeadline::from_micros;
        records.prepare_declared_loss_completion(db, 3, until(200)).await.unwrap();
        records.record_retired_key_leases(db, &[
            RetiredKeyLease { scope: LeaseScope::Unbounded, lease_deadline: until(300) },
        ], None).await.unwrap();
        let (_, tag) = records.tagged_lease_row(&key).await.unwrap();
        records.write_disposal_ready(db, DisposalSettled { end: 3, lease_deadline: until(300) }).await.unwrap();
        records.register_segment_lease(db, SegmentId(1), Lsn(3), Lsn(5)).await.unwrap();
        assert!(!records.publish_lease_row(&key, tag.as_ref(), LeaseRow::Sealed).await.unwrap());
        let cold = CollectionRecords::new(&store);
        assert!(cold.finish_disposal(db, &retirement).await.unwrap().is_none());
        assert_eq!(cold.retired_key_leases(db).await.unwrap().pending_segments, [Uuid::from_u128(1)]);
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
        use rtdb_log::WitnessedDeadline;

        let until = WitnessedDeadline::from_micros;
        let (store, retirement) = rtdb_unit_store::memory::units_and_retirement();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(19);
        records.write_tombstone(db, None, DisposalEnd::Dropped { end: 10 }).await.unwrap();
        let tombstone = records.tombstones(db).await.unwrap().pop().unwrap();
        let seg = Uuid::from_u128(20);
        let extent = SegmentExtent { base: 1, end: 10, begins_log: true, predecessor: None };
        records.record_outstanding_segment_drop(db, seg, extent).await.unwrap();
        records.settle_segment_drop(db, seg, extent, until(50)).await.unwrap();

        assert!(!records.prepare_disposal_completion(&tombstone).await.unwrap());
        records.record_log_keys_retired(db, LogKeysRetired { end: 10, lease_deadline: until(50) }).await.unwrap();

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
            pending_segments: Vec::new(),
            entries: vec![RetiredKeyLease { scope: LeaseScope::OrphanProjected { projected: 1 }, lease_deadline: until(120) }],
        };
        let leases_key = CollectionKey::RetiredKeyLeases { database: db }.encode().unwrap();
        let (_, tag) = store.get_tagged(&leases_key).await.unwrap().unwrap();
        let bytes = Bytes::from(encode_envelope(LEASE_FORMAT, &LeaseRow::Open(pruned)).unwrap());
        assert!(matches!(store.replace(&leases_key, &tag, bytes).await.unwrap(), ReplaceOutcome::Replaced(_)));
        assert!(records.prepare_disposal_completion(&tombstone).await.unwrap());

        // One finisher reads Ready before the last registration. Another
        // can lose its response after sweeping every transient journal.
        let stale = records.read_disposal_completion(CollectionKey::DisposalReady { database: db }).await.unwrap().unwrap();
        assert_eq!(stale.lease_deadline, until(200));
        records.record_retired_key_leases(db, &[
            RetiredKeyLease { scope: LeaseScope::Unbounded, lease_deadline: until(300) },
        ], None).await.unwrap();
        records.delete_tombstone(tombstone).await.unwrap();
        let (old, tag) = store.get_tagged(&leases_key).await.unwrap().unwrap();
        assert_eq!(records.seal_disposal_leases(db, stale).await.unwrap(), Some(Completion { end: 10, until: 300 }));
        records.sweep_segment_journals(db).await.unwrap();
        assert!(records.disposal_settled(db).await.unwrap().is_none());
        assert!(matches!(store.replace(&leases_key, &tag, old).await.unwrap(), ReplaceOutcome::Conflict));
        let records = CollectionRecords::new(&store);
        assert!(records.register_segment_lease(db, SegmentId(99), Lsn(3), Lsn(5)).await.is_err());
        assert!(records.record_retired_key_leases(db, &[
            RetiredKeyLease { scope: LeaseScope::Unbounded, lease_deadline: until(400) },
        ], None).await.is_err());
        assert_eq!(records.seal_disposal_leases(db, stale).await.unwrap(), Some(Completion::from(stale)));
        assert_eq!(records.finish_disposal(db, &retirement).await.unwrap(), Some(DisposalSettled { end: 10, lease_deadline: until(300) }));
    }

    #[test]
    fn the_final_ready_read_must_cover_the_sealed_lease_and_the_same_end() {
        let prepared = Completion { end: 10, until: 200 };
        let raced = prepared.joined(false, Some(300)).unwrap();
        let bound = raced.joined(false, Some(120)).unwrap();
        assert_eq!(bound, Completion { end: 10, until: 300 });
        assert!(disposal_step::publishable(bound, bound));
        assert!(disposal_step::publishable(bound, Completion { end: 10, until: 301 }));
        assert!(!disposal_step::publishable(bound, Completion { end: 10, until: 299 }));
        assert!(!disposal_step::publishable(bound, Completion { end: 11, until: 301 }));
    }

    #[tokio::test]
    async fn segment_collection_frontier_never_fabricates_begins_log_and_blocks_empty_unsettled_and_lease_boundary() {
        use logkeeper_contract::{ClockBounds, Lsn};
        use rtdb_log::WitnessedDeadline;
        use rtdb_value::timestamp::Timestamp;

        let db = Uuid::from_u128(911);
        let clock = Arc::new(AuthenticTestClock::new(ClockBounds::DEFAULT));
        let scope = placed_in("test");
        let db_log = rtdb_log::DatabaseLog::over(
            std::sync::Arc::new(logkeeper_effects::Host::new()),
            Arc::clone(&clock),
            Arc::clone(&clock) as Arc<dyn logkeeper_contract::SegmentKeys>,
            Arc::new(logkeeper_contract::NoneRetired::new(Arc::clone(&clock) as _)),
            rtdb_log::CellLimits::TEST_DEFAULT,
            &scope,
            db,
        );
        let keeper_time = rtdb_log::KeeperTime::new(&db_log);
        let witness_at = |target_lower: i64| {
            let clock = Arc::clone(&clock);
            let keeper_time = keeper_time.clone();
            async move {
                clock.set_target_lower(target_lower);
                let witnessed = keeper_time.witness_scope().await.unwrap();
                assert_eq!(witnessed.lower(), Timestamp(target_lower));
                witnessed
            }
        };

        let until = WitnessedDeadline::from_micros;
        let row = |base: u64, end, begins_log, state| (Uuid::from_u128(base.into()), SegmentRetirement {
            format: SEGMENT_RETIREMENT_FORMAT,
            extent: SegmentExtent { base, end, begins_log, predecessor: (base == 10).then_some(1) },
            state,
        });

        // Keeper time only rises, so the earlier instant is read first.
        let at_99 = witness_at(99).await;
        let w100 = witness_at(100).await;
        // Settled row at base=1 with begins_log=false MUST NOT fabricate a log start!
        assert_eq!(
            segment_collection_frontier(w100, &[row(1, 9, false, SegmentRetirementState::Settled(until(50)))]),
            Lsn(1),
            "begins_log=false at base=1 must never advance the live frontier"
        );
        // Unjournalled S1 (1..=9) behind settled S2 (10..=15, begins_log=false) stays honestly at Lsn(1).
        assert_eq!(
            segment_collection_frontier(w100, &[row(10, 15, false, SegmentRetirementState::Settled(until(50)))]),
            Lsn(1),
        );
        // Authentic begins_log=true S1 + S2 advances ONLY once now.lower() reaches deadline (exact boundary).
        let tiled = vec![
            row(1, 9, true, SegmentRetirementState::Settled(until(100))),
            row(10, 15, false, SegmentRetirementState::Settled(until(50))),
        ];
        assert_eq!(segment_collection_frontier(at_99, &tiled), Lsn(1), "deadline - 1 still holds");
        assert_eq!(segment_collection_frontier(w100, &tiled), Lsn(16), "exact deadline is DeadlineVerdict::Past");

        let mut blocked_at_start = tiled.clone();
        let initial_empty = row(1, 0, false, SegmentRetirementState::Withdrawn(0)).1;
        blocked_at_start.push((Uuid::from_u128(77), initial_empty));
        assert_eq!(segment_collection_frontier(w100, &blocked_at_start), Lsn(1));

        // An unsettled empty segment (base=8, end=7) overlapping [1..=9] blocks the frontier at Lsn(8).
        let mut with_empty = tiled;
        with_empty.push(row(8, 7, false, SegmentRetirementState::Pending));
        assert_eq!(
            segment_collection_frontier(w100, &with_empty),
            Lsn(8),
            "unsettled empty segment must block the collection frontier at its base"
        );

        // journal_tiles_predecessor_prefix rejects an unsettled overlapping copy starting at barrier_base.
        let s1 = Uuid::from_u128(1);
        let s2 = Uuid::from_u128(2);
        let rival_s2 = Uuid::from_u128(3);
        let overlapping = vec![
            (s1, row(1, 9, true, SegmentRetirementState::Settled(until(50))).1),
            (s2, row(10, 15, false, SegmentRetirementState::Settled(until(50))).1),
            (rival_s2, row(10, 15, false, SegmentRetirementState::Pending).1),
        ];
        assert!(!journal_tiles_predecessor_prefix(&overlapping, s2, 10, 15));
    }

    #[test]
    fn a_terminal_listing_needs_the_entire_prefix_and_a_final_lease_read() {
        use key_sweep::{after_page, check_leases, clean, needs_sweep};
        assert!(needs_sweep(true, false));
        assert!(needs_sweep(false, true));
        assert!(!needs_sweep(true, true));
        assert!(!check_leases(false, false));
        assert!(!check_leases(true, true));
        assert!(check_leases(true, false));
        assert_eq!(after_page(false, false, None, false, false, true), Swept::Wait);
        let Swept::Next { saw_work } = after_page(true, true, None, false, true, true) else { panic!() };
        assert_eq!(after_page(true, true, None, saw_work, false, false), Swept::Next { saw_work: true });
        assert_eq!(after_page(true, false, Some(false), saw_work, false, false), Swept::Restart);
        for waiting in [None, Some(true)] {
            assert_eq!(after_page(true, false, waiting, false, false, true), Swept::Again);
        }
        assert_eq!(after_page(true, false, Some(false), false, true, true), Swept::Verify);
        assert!(!clean(true, true, false));
        assert!(!clean(true, false, true));
        assert_eq!(after_page(true, false, Some(false), false, false, false), Swept::Clean);
    }

    #[test]
    fn a_recovery_outage_cannot_hide_a_permanent_refusal() {
        let denied = rtdb_log::log_error(Refusal::StorageDenied {
            operation: logkeeper_contract::ObjectOperation::Get, object: "secondary".into(),
        });
        for first in [Refusal::Unreachable, Refusal::Busy] {
            let mut failure = Some(rtdb_log::log_error(first));
            record_recovery_error(&mut failure, denied.clone());
            record_recovery_error(&mut failure, rtdb_log::log_error(Refusal::Unreachable));
            assert_eq!(failure, Some(denied.clone()));
        }
        assert_eq!(recovery_error(Some(denied.clone()), malformed_retirement()), denied);
        let busy = rtdb_log::log_error(Refusal::Busy);
        assert_eq!(recovery_error(Some(busy.clone()), rtdb_log::log_error(Refusal::Unreachable)), busy);
    }

    #[test]
    fn only_landed_rotations_survive_reopening_the_lease_row() {
        let ids = (1..=64).map(Uuid::from_u128).collect::<Vec<_>>();
        let mut row = RetiredKeyLeases { pending_segments: ids.clone(), entries: Vec::new() };
        let budget = rtdb_log::MAX_RESIDUAL_ORPHAN_DELETES_PER_PASS;
        let reopen = |bytes: &[u8]| match LeaseRow::decode(bytes).unwrap() {
            LeaseRow::Open(row) => row,
            LeaseRow::Sealed => panic!("a rotation must leave discovery open"),
        };
        let mut stored = encode_envelope(LEASE_FORMAT, &LeaseRow::Open(row.clone())).unwrap();
        for _ in 0..4 {
            row = reopen(&stored);
            assert_eq!(&row.pending_segments[..budget], &ids[..budget]);
            row.rotate_served_prefix(&ids[..budget]);
            // Process lost after the calls return, before replacement.
        }
        for served in ids[..48].chunks_exact(budget) {
            row = reopen(&stored);
            row.rotate_served_prefix(served);
            stored = encode_envelope(LEASE_FORMAT, &LeaseRow::Open(row.clone())).unwrap();
        }
        row = reopen(&stored);
        assert_eq!(&row.pending_segments[..budget], &ids[48..]);

        // The last name is inaccessible. Sixteen others return, so
        // the scanned prefix includes that name without a call to it.
        let crossed = row.pending_segments[..=budget].to_vec();
        row.rotate_served_prefix(&crossed);
        assert_eq!(row.pending_segments[62], ids[63]);
        assert!(!row.pending_segments[..budget].contains(&ids[63]));
        assert_eq!(row.pending_segments.len(), 64);
    }

    #[test]
    fn concurrent_lease_rotation_rechecks_the_served_prefix_and_preserves_arrivals() {
        let ids = (1..=49).map(Uuid::from_u128).collect::<Vec<_>>();
        let mut leases = RetiredKeyLeases { pending_segments: ids[..48].to_vec(), entries: Vec::new() };
        let slow = &ids[..16];
        leases.pending_segments.push(ids[48]);
        leases.rotate_served_prefix(slow);
        assert_eq!(&leases.pending_segments[..33], &ids[16..]);
        leases.rotate_served_prefix(&ids[16..32]);
        let advanced = leases.clone();
        leases.rotate_served_prefix(slow);
        assert_eq!(leases, advanced);
        leases.pending_segments.remove(0);
        let removed = leases.clone();
        leases.rotate_served_prefix(&ids[32..48]);
        assert_eq!(leases, removed);
        leases.pending_segments.push(ids[48]);
        assert!(LeaseRow::decode(&encode_envelope(LEASE_FORMAT, &LeaseRow::Open(leases)).unwrap()).is_err());
    }

    #[tokio::test]
    async fn full_residual_custody_allows_retries_but_defers_new_sends() {
        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(913);
        for id in 1..=rtdb_log::MAX_KEY_DISCOVERY_PAGE {
            records.register_segment_lease(db, SegmentId(id as u128), Lsn(3), Lsn(5)).await.unwrap();
        }
        let before = records.retired_key_leases(db).await.unwrap();
        records.register_segment_lease(db, SegmentId(1), Lsn(3), Lsn(5)).await.unwrap();
        let deferred = records.register_segment_lease(db, SegmentId(999), Lsn(3), Lsn(5)).await.unwrap_err();
        assert_eq!(deferred.code, rtdb_log::log_error(Refusal::Busy).code);
        assert_eq!(records.retired_key_leases(db).await.unwrap(), before);
    }

    #[tokio::test]
    async fn a_failed_key_sweep_preserves_a_denial_across_both_cursor_races() {
        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(915);
        let denied = rtdb_log::log_error(Refusal::StorageDenied {
            operation: logkeeper_contract::ObjectOperation::Get, object: "secondary".into(),
        });
        let scope = KeySweepScope::Terminal { end: 9 };
        let first = Some(SegmentId(1));
        let next = Some(SegmentId(2));
        let loser = Some(SegmentId(3));
        assert_eq!(records.failed_key_sweep(db, None, scope.clone(), None, None, denied.clone()).await, denied);
        assert!(records.key_sweep_cursor(db).await.unwrap().is_none());

        assert_eq!(records.failed_key_sweep(db, None, scope.clone(), None, first, denied.clone()).await, denied);
        assert_eq!(records.failed_key_sweep(db, None, scope.clone(), None, loser, denied.clone()).await, denied);
        let (initial, tag) = records.key_sweep_cursor(db).await.unwrap().unwrap();
        assert_eq!(initial, KeySweepCursor {
            format: COLLECTION_FORMAT, scope: scope.clone(), after: Some(Uuid::from_u128(1)), saw_work: true,
        });

        assert_eq!(records.failed_key_sweep(db, Some(&tag), scope.clone(), first, next, denied.clone()).await, denied);
        assert_eq!(records.failed_key_sweep(db, Some(&tag), scope, first, loser, denied.clone()).await, denied);
        let (winner, _) = records.key_sweep_cursor(db).await.unwrap().unwrap();
        assert_eq!(winner, KeySweepCursor { after: Some(Uuid::from_u128(2)), ..initial });
    }

    #[tokio::test]
    async fn key_sweep_cursor_persists_resumes_and_clears_on_disposal() {
        let store = rtdb_unit_store::memory::units();
        let records = CollectionRecords::new(&store);
        let db = Uuid::from_u128(912);
        assert!(records.key_sweep_cursor(db).await.unwrap().is_none());

        let scope = KeySweepScope::LivePreBarrier {
            barrier: Uuid::from_u128(2),
            head_segment: Uuid::from_u128(3),
            head_version: 7,
            writer_epoch: 7,
            checkpoint_root: [1; 32],
            checkpoint_segment: Uuid::from_u128(3),
            checkpoint_through: 15,
            drop_limit: 15,
            barrier_base: 10,
            barrier_end: 15,
        };
        let first = KeySweepCursor {
            format: COLLECTION_FORMAT,
            scope: scope.clone(),
            after: Some(Uuid::from_u128(42)),
            saw_work: true,
        };
        records.save_key_sweep_cursor(db, None, first.clone()).await.unwrap();
        let (held, tag) = records.key_sweep_cursor(db).await.unwrap().unwrap();
        assert_eq!(held, first);

        let advanced = KeySweepCursor {
            format: COLLECTION_FORMAT,
            scope,
            after: Some(Uuid::from_u128(99)),
            saw_work: true,
        };
        records.save_key_sweep_cursor(db, Some(&tag), advanced.clone()).await.unwrap();
        assert!(records.save_key_sweep_cursor(db, Some(&tag), first).await.is_err());
        assert!(records.clear_key_sweep_cursor(db, Some(&tag)).await.is_err());
        assert_eq!(records.key_sweep_cursor(db).await.unwrap().unwrap().0, advanced);

        records.sweep_segment_journals(db).await.unwrap();
        assert!(records.key_sweep_cursor(db).await.unwrap().is_none());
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
        let republish = Retirement::from_keys(60, digest, [], [cur_page.clone()]).unwrap();
        assert!(republish.prepare(db).unwrap().unwrap().record(&store).await.unwrap());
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
        assert!(republish.prepare(db).unwrap().unwrap().record(&store).await.unwrap());
        assert_eq!(store.get_tagged(key).await.unwrap(), before);

        let mut sibling = digest;
        sibling[31] ^= 0xFF;
        let other = Retirement::from_keys(60, sibling, [], [cur_page]).unwrap();
        assert!(!other.prepare(db).unwrap().unwrap().record(&store).await.unwrap());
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

        // Idempotent retry on already-reserved objects does not rewrite the register.
        assert!(settlement.reserve_objects(&[k1.clone(), k2.clone()]).await.unwrap());
        assert_eq!(store.get_tagged(&key).await.unwrap().unwrap().1, after_first.1);

        // A stale settlement handle sees the moved tag and refuses.
        assert!(!stale.reserve_objects(&[k1]).await.unwrap());
    }
}
