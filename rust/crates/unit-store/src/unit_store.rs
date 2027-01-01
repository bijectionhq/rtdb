//! A store whose units, the objects under `~objects/`, `catalog/`, `data/<domain>/erase-ledger/` and
//! `data/<domain>/patches/`, are sealed under
//! publication keyrings.
//! Reads open them under the keyring their header names; writes seal them under the publication the writer's handle
//! names.
//! An object of a plaintext [`KeyFamily`] passes through unchanged, and a key in no family is refused.
//! With [`ReadTiers`], units are read through the node's disk cache and its zone's peers as stored, sealed; every other
//! object is read from the provider alone.
//!
//! A scan reads a unit's ranges through the store and opens only the frames it covers. With a [`PlaintextCache`], a whole unit's opened bytes are kept for the lease of the
//! keyring that opened them (DEC-E6).

use std::{collections::BTreeMap, io::{Read, Seek, SeekFrom}, ops::Range, path::Path, sync::Arc, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use sha2::{Digest, Sha256};
use crate::artefact_io::{ArtefactStager, LocalArtefactStager};
use rtdb_recovery_proof::replaced::ControlStatements;
#[cfg(feature = "key-home")]
use rtdb_keys::keyrings::{KeyringCommit, ObjectErasure};
use rtdb_keys::keyrings::{Keyring, PublicationKeys, RangeLease, UnitKeyrings};
use rtdb_storage_encoding::page_layout::{PageLayout, Paging};
use {rtdb_keys::names::KeyringId, rtdb_keys::names::LineageId, rtdb_keys::names::UnitSeal};

pub use super::nvme_cache::CacheHint;
pub use super::plaintext_cache::PlaintextTier;
use super::plaintext_cache::{CacheInsertion, EntryTag, ExpectedDigest, PlaintextCache};
use rtdb_keys::unit::{self, FIXED_BYTES, UnitHeader};
use rtdb_store::{ExpectedObject, ObjectRead, StoredObject, digest_mismatch, sha256, wrong_size};
use rtdb_blob::{
    CreateOutcome, ReadContext, ReadContextSource, ReplaceOutcome, Tag,
    read_reservation::{ObjectReadAllocation, ReadReservation, RetainedBytes},
};
use rtdb_unit_contract::{FamilySpace, error::Error, error::Result, key::ObjectKey};
use rtdb_unit_contract::unit_name::{KeyFamily, UnitName, is_unit};
use rtdb_unit_contract::page_view::{PageView, UnitSource};
use crate::answer_step::unless;
use crate::copy_trust::{FromCopy, stands};
use rtdb_unit_contract::writer_kind::{Announcement, announcement};
use rtdb_blob::digest_step::digest_is;
use crate::damaged::StoredKind;
use rtdb_unit_contract::recovery_point::{Reached, Recorded, Shipment};

/// Ordinary operations must leave both permanent registers to their dedicated writers.
fn mutation_family(key: &ObjectKey) -> Result<KeyFamily> {
    rtdb_unit_contract::permanent::mutation(key)
        .map_err(|()| Error::InvalidKey(key.to_string()))?
        .ok_or_else(|| Error::UnsealedKeyFamily { key: key.to_string() })
}
use crate::unit_store_step::{
    ListDispatch, PeerCopyOutcome, PutSpace, PutSpaceAction, ReadVerifyKind, ReadVerifyOutcome,
    self as step, RecoveryShipGate, SealerPrecheck, chunk_open_continues,
    list_appends_manifest, list_dispatch, page_executor, peer_copy_outcome, put_occupied_admitted,
    put_space_action, read_allocation, recovery_ship_gate, scan_range_valid,
    scan_ranges_contiguous, scan_window_complete, scan_window_eligible,
    sealer_precheck, unit_length_matches_header, use_tiered_view, valid_byte_range,
    valid_register_slice, verify_read_outcome, view_needs_header_check,
};
use crate::{
    SealedPages, StoredUnit,
    object_store::{ScanRange, ScanRead},
};
use rtdb_read_tiers::ReadTiers;
use rtdb_storage_encoding::algebra::cut;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unit_store_w35_step;

/// A unit sealed under a publication keyring leased for it, ready to store. Only a [`Sealer`] builds one, and
/// [`UnitStore`] writes a unit's family to its inner store from nothing else.
struct SealedUnit<'a> {
    name: &'a UnitName,
    body: Bytes,
    stored: StoredUnit,
    layout: PageLayout,
}

enum UnitCreate {
    Created(StoredUnit),
    Occupied(PageLayout),
}

struct SealedFile {
    body: Bytes,
    stored: StoredUnit,
    layout: PageLayout,
    plaintext_digest: [u8; 32],
}

impl SealedFile {
    fn source_layout(file: &rtdb_scratch::ScratchFile, name: &ObjectKey, pager: &dyn Paging)
        -> Result<(rtdb_scratch::ScratchReader, PageLayout)>
    {
        let io = |error| Error::io(file.path(), error);
        let mut reader = file.open().map_err(io)?;
        let layout = pager.layout(&mut reader, file.len()).map_err(|error| malformed(name, error))?;
        reader.seek(SeekFrom::Start(0)).map_err(io)?;
        if !step::tiles_source(layout.length(), file.len()) {
            return Err(Error::MalformedUnit { key: name.to_string(), reason: "The page layout does not tile the source".into() });
        }
        Ok((reader, layout))
    }

    /// Seals a unit's plaintext from a scratch file. No other local file is a source, so a unit's plaintext is on the
    /// local disk only under a key that dies with the process.
    fn seal(
        parent: &Path, file: &rtdb_scratch::ScratchFile, name: &ObjectKey, pager: &'static dyn Paging,
        assigned: &rtdb_keys::keyrings::AssignedKeyring,
    ) -> Result<std::result::Result<Self, unit::LeaseEnded>> {
        let io = |error| Error::io(file.path(), error);
        let length = file.len();
        let (mut source, layout) = Self::source_layout(file, name, pager)?;
        let reader = &mut unit::SeekableSource(&mut source);
        if !assigned.has_live_lease() { return Ok(Err(unit::LeaseEnded)); }
        let stager = LocalArtefactStager(parent);
        let directory = stager.directory().map_err(io)?;
        let path = directory.path().join("ciphertext");
        let mut output = stager.create(&path).map_err(|error| Error::io(&path, error))?;
        let seal = assigned.seal;
        let sealed = match unit::seal_stream(assigned, seal, name, &layout, reader, &mut output)? {
            Ok(sealed) => sealed,
            Err(ended) => return Ok(Err(ended)),
        };
        drop(output);
        let ciphertext = stager.open(&path).map_err(|error| Error::io(&path, error))?;
        let mut bytes = Vec::new();
        ciphertext.take(sealed.sealed_length.saturating_add(1)).read_to_end(&mut bytes)
            .map_err(|error| Error::io(&path, error))?;
        rtdb_blob::publish::verify_source(name, &bytes, sealed.sealed_digest, sealed.sealed_length)?;
        let stored = StoredUnit {
            sha256: sealed.sealed_digest, length,
            sealed: Some(SealedPages { seal, pages: layout.page_count() as u32 }),
        };
        Ok(Ok(SealedFile {
            body: Bytes::from(bytes),
            stored, layout, plaintext_digest: sealed.plaintext_digest,
        }))
    }
}

/// One publication's sealer: each unit it seals takes its ordinal and a fresh lease of the publication's keyring from
/// [`PublicationKeys::assign`], checked again before each chunk is encrypted and leased again if it has ended, so
/// nothing is sealed under a keyring retired or a lineage destroyed past `L_KEY`.
struct Sealer<'a> {
    name: &'a UnitName,
    keys: &'a PublicationKeys,
}

impl<'a> Sealer<'a> {
    async fn seal(&self, pager: &dyn Paging, plaintext: &Bytes) -> Result<SealedUnit<'a>> {
        let name = self.name;
        let key = name.key();
        let layout = pager.layout_bytes(plaintext).map_err(|error| malformed(key, error))?;
        let mut assigned = self.keys.assign(key).await?;
        for _ in step::sealing_rounds() {
            assigned = self.keys.renewed(key, assigned).await?;
            let seal = assigned.seal;
            let Ok(sealed) = unit::seal(&assigned, seal, key, &layout, plaintext)? else { continue };
            let stored = StoredUnit {
                sha256: sha256(&sealed), length: plaintext.len() as u64,
                sealed: Some(SealedPages { seal, pages: layout.page_count() as u32 }),
            };
            return Ok(SealedUnit { name, body: sealed, stored, layout });
        }
        Err(lease_ended(key))
    }

    async fn seal_source(
        &self, parent: &Path, pager: &'static dyn Paging, source: &rtdb_scratch::ScratchFile, io: &rtdb_blob::IoRegion,
        ctx: &ReadContext,
    ) -> Result<(SealedUnit<'a>, [u8; 32])> {
        let name = self.name;
        let mut assigned = self.keys.assign(name.key()).await?;
        for _ in step::sealing_rounds() {
            assigned = self.keys.renewed(name.key(), assigned).await?;
            let object = name.key().clone();
            let source = source.clone();
            let parent = parent.to_owned();
            let (sealed, assignment) = io.run(ctx, move || {
                let sealed = SealedFile::seal(&parent, &source, &object, pager, &assigned)?;
                Ok((sealed, assigned))
            }).await?;
            if let Ok(SealedFile { body, stored, layout, plaintext_digest }) = sealed {
                return Ok((SealedUnit { name, body, stored, layout }, plaintext_digest));
            }
            assigned = assignment;
        }
        Err(lease_ended(name.key()))
    }
}

/// The refusal of a seal whose publication keyring's lease ended before encryption, after it was leased again.
fn lease_ended(key: &ObjectKey) -> Error {
    Error::KeyLeaseExpired { key: key.to_string() }
}



fn malformed(key: &ObjectKey, error: rtdb_value::error::Anomaly) -> Error {
    Error::MalformedUnit { key: key.to_string(), reason: error.message.unwrap_or_else(|| error.code.name.to_owned()) }
}

/// Whether `key` names a unit, refusing a key in no family.
fn sealed_family(key: &ObjectKey) -> Result<bool> { Ok(KeyFamily::of(key)?.sealed()) }

/// Puts `part`, which opened, behind `bytes`, of which there will be at most `most`. A header can state any length before a
/// page has opened under it, so the room follows what opened. The buffer that is left is wiped.
fn append_opened(bytes: &mut zeroize::Zeroizing<Vec<u8>>, part: &[u8], most: usize) {
    let needed = bytes.len() + part.len();
    if needed > bytes.capacity() {
        let mut larger = zeroize::Zeroizing::new(Vec::with_capacity(needed.max(most.min(needed.saturating_mul(2)))));
        larger.extend_from_slice(bytes);
        *bytes = larger;
    }
    bytes.extend_from_slice(part);
}

/// A unit opened under a keyring lease, with an insertion for the cache that admitted it.
struct Leased {
    plaintext: Bytes,
    lineage: LineageId,
    lease: RangeLease,
    insertion: Option<(CacheInsertion, [u8; 32])>,
}

/// Whether `error` says that bytes are not those that a record gives, or can no longer be compared with it.
fn unlike_record(error: &Error) -> bool {
    // A damaged header can also name a keyring that does not exist or is another lineage's.
    matches!(error, Error::CorruptUnit { .. } | Error::InvalidRange { .. } | Error::KeyPunctured { .. }
        | Error::UnitKeyMissing { .. } | Error::ForeignKeyring { .. })
}

/// What `error`, from a read over a copy, says of the copy. What the storage below did not say itself is the copy's.
fn from_copy(error: &Error) -> FromCopy {
    match error {
        Error::MissingObject(_) | Error::Io { .. } | Error::Closed(_) | Error::MemoryLimit { .. } | Error::MessageTooLarge { .. }
        | Error::ReadQueueFull | Error::ReadTransferLimit { .. } | Error::IoLaneFull | Error::Remote { .. }
        | Error::KeyLeaseExpired { .. } | Error::ErasedUnderView | Error::ReadLeaseExpired { .. } | Error::KeyHomeBusy { .. }
        | Error::KeyHomeUnsettled { .. } | Error::KeyHomeConflict { .. } => FromCopy::Refused,
        // The key home can deny a name that no keyring has, and a damaged header can give such a name.
        Error::KeyPunctured { .. } | Error::UnitKeyMissing { .. } | Error::ForeignKeyring { .. } | Error::PermissionDenied { .. }
        | Error::KeyHomeDamaged { .. } | Error::KeyHomeInvalid { .. } => FromCopy::NoKey,
        _ => FromCopy::Broken,
    }
}

/// Only the provider's missing-object refusal establishes absence.
pub fn found<T>(read: Result<T>) -> Result<Option<T>> {
    unless(read, |error| matches!(error, Error::MissingObject(_)))
}

/// The recovery bucket gave the copy up for good, so no copy stands there and none arrives.
fn withdrawn(error: &Error) -> bool { matches!(error, Error::ErasedUnderView) }

/// What a cached or peer-served copy opened to.
enum Opened { Verified(Leased), Mismatched }

#[async_trait]
pub(crate) trait UploadClaimer: Send + Sync {
    fn database(&self) -> uuid::Uuid;
    fn covers(&self, destination: &UnitStore) -> bool;
    async fn tag(&self, key: &ObjectKey, ring: KeyringId) -> Result<()>;
}

/// The publication a writer seals under, and the origin tag it records each upload with.
#[derive(Clone)]
struct Sealing {
    keys: Arc<PublicationKeys>,
    tag: Option<Arc<dyn UploadClaimer>>,
}

/// Independent regional custody for the original sealed bytes of an immutable object.
#[async_trait]
pub trait RecoveryCopies: Send + Sync {
    /// This name must identify one immutable, never-versioned bucket across remounts.
    fn bucket_name(&self) -> &str;
    async fn ship(&self, key: &ObjectKey, sealed: Bytes) -> Result<()>;
    /// The shipped bytes of `key`, where a copy stands.
    async fn read(&self, key: &ObjectKey) -> Result<Option<Bytes>>;
    async fn retire(&self, key: &ObjectKey) -> Result<()>;
}

/// The source seal authenticated by the recovery image and the replacement memory seal written for that same unit.
pub(super) struct RecoveryDigest {
    pub(super) source: [u8; 32],
    pub(super) staged: [u8; 32],
}

#[derive(Clone)]
pub struct UnitStore {
    scratch_parent: Arc<Path>,
    inner: Arc<ProviderBackend>,
    recovery_history: Option<Arc<dyn RecoveryCopies>>,
    statement_roots: Option<Arc<dyn ControlStatements>>,
    recovery_digests: Option<Arc<BTreeMap<ObjectKey, RecoveryDigest>>>,
    keys: Arc<UnitKeyrings>,
    sealing: Option<Sealing>,
    tiers: Option<Arc<ReadTiers>>,
    nvme: Option<crate::nvme_cache::Scoped>,
    cache_hint: CacheHint,
    plaintext: Option<Arc<PlaintextCache>>,
    lineage: Option<LineageId>,
    read_ctx: ReadContextSource,
    local_io: Arc<rtdb_blob::IoRegion>,
    damaged: Arc<crate::damaged::DamagedObjects>,
    sent: Arc<crate::sent_copies::SentCopies>,
    rows: Arc<crate::remembered_rows::RememberedRows>,
}

/// Page reads submitted from synchronous decisions, including decisions on other threads.
/// Dropping the owner cancels outstanding reads on the opening executor.
pub struct PageReads {
    executor: Arc<dyn bijection_effects::Monotonic>,
    tasks: bijection_effects::Tasks,
}

impl PageReads {
    pub fn start(&self, read: impl Future<Output = ()> + Send + 'static) {
        // A refused submission drops the read, releasing its reserved answer slot.
        drop(self.tasks.spawn(self.executor.as_ref(), read));
    }
}

impl UnitStore {
    /// Consumes a provider leaf's [`rtdb_blob::OpenedProvider`], moving its private
    /// [`rtdb_blob::UnitSpace`] permanently inside `UnitStore` and returning the remaining
    /// disjoint spaces ([`rtdb_blob::ProviderSpaces`]) alongside the opened store
    /// (Pass L §3.1, §3.3, invariant 5).
    ///
    /// Sealed families write ONLY through [`UnitStore::put_unit`]/[`UnitStore::put_unit_scratch`]
    /// into the private `UnitSpace`; non-unit families route strictly to `ImmutableSpace` or
    /// `RegisterSpace`, and generic `put_file` is refused.
    pub fn open_provider(
        scratch_parent: &Path,
        opened: rtdb_blob::OpenedProvider,
        keys: Arc<UnitKeyrings>,
        plaintext: PlaintextTier,
    ) -> Result<(Self, rtdb_blob::ProviderSpaces)> {
        let plaintext = match plaintext {
            PlaintextTier::Off => None,
            PlaintextTier::On { config, budget, page_lock } => {
                PlaintextCache::enable(keys.entropy().as_ref(), &config, budget, page_lock)?
            }
        };
        opened.open_units(|units, immutable, registers, leases| {
            let backend = Arc::new(ProviderBackend {
                units, immutable, registers, leases, retry_sequence: std::sync::atomic::AtomicU64::new(0),
            });
            Ok(Self {
                scratch_parent: Arc::from(scratch_parent),
                inner: backend,
                local_io: rtdb_blob::IoRegion::new(Arc::clone(keys.monotonic())),
                recovery_history: None,
                statement_roots: None,
                recovery_digests: None,
                keys,
                sealing: None,
                tiers: None,
                nvme: None,
                cache_hint: CacheHint::Normal,
                plaintext,
                lineage: None,
                read_ctx: ReadContextSource::fixed(ReadContext::foreground()),
                damaged: Arc::default(),
                sent: Arc::default(),
                rows: Arc::default(),
            })
        })
    }

    pub fn scratch_parent(&self) -> &Path { &self.scratch_parent }

    pub fn page_reads(&self) -> PageReads {
        let clock = self.keys().monotonic();
        let executor = Arc::clone(page_executor(clock.on_current_runtime().as_ref(), clock));
        PageReads { executor, tasks: bijection_effects::Tasks::new() }
    }

    /// Counts each damaged object that a reader finds on `incidents`. Stores cloned from this one share what was told.
    pub fn with_damage_told_to(self, incidents: Arc<dyn rtdb_observe::IncidentSink>) -> Self {
        Self { damaged: Arc::new(crate::damaged::DamagedObjects::telling(incidents)), ..self }
    }

    /// What the readers of this storage domain tell of a damaged object.
    pub fn damaged_objects(&self) -> &crate::damaged::DamagedObjects { &self.damaged }

    /// Attaches the recovery history medium to the node that publishes and retires closures.
    pub fn with_recovery_history(self, recovery_history: impl RecoveryCopies + 'static) -> Self {
        Self { recovery_history: Some(Arc::new(recovery_history)), sent: Arc::default(), ..self }
    }

    /// Registers the trust root that judges the signed statements this node acts on. A node without one acts on none.
    pub fn with_statement_roots(self, roots: Arc<dyn ControlStatements>) -> Self {
        Self { statement_roots: Some(roots), ..self }
    }

    pub fn statement_roots(&self) -> Option<&dyn ControlStatements> {
        self.statement_roots.as_deref()
    }

    pub(crate) fn ephemeral_parts(&self) -> (Arc<ProviderBackend>, ReadContextSource, Arc<dyn bijection_effects::Entropy>) {
        (Arc::clone(&self.inner), self.read_ctx.clone(), Arc::clone(self.keys().entropy()))
    }

    /// The immutable bucket used by transfer registration and retirement.
    pub fn recovery_bucket(&self) -> Option<&str> {
        self.recovery_history.as_ref().map(|history| history.bucket_name())
    }

    pub fn has_recovery_history(&self) -> bool {
        self.recovery_history.is_some()
    }

    pub(super) fn with_recovery_digests(self, digests: BTreeMap<ObjectKey, RecoveryDigest>) -> Self {
        Self { recovery_digests: Some(Arc::new(digests)), ..self }
    }

    /// Opens a source unit for certification and records the digest of the same provider ciphertext.
    pub async fn read_for_recovery(&self, name: &UnitName) -> Result<(Bytes, [u8; 32])> {
        let key = name.key();
        let sealed = self.inner.read_object(key, ObjectRead::Fresh, &self.read_ctx.current()).await?;
        let plaintext = self.open_sealed(key, &sealed).await?;
        Ok((plaintext, sha256(&sealed)))
    }

    /// Sends the original stored bytes of an object that a checked recovery image reaches, once they are the bytes that the
    /// object's name records. Bytes that are not are never sent, and only a whole copy of an earlier shipment then holds
    /// the object. A sealed family retains its existing unit header and ciphertext.
    async fn ship_recovery_loaded(&self, history: &dyn RecoveryCopies, reached: &Reached, stored: Bytes) -> Result<Shipment> {
        let Reached { key, recorded } = reached;
        let held = self.hold_to_record(key, recorded, &stored).await;
        if let Some(error) = step::matching_copy(held, unlike_record)? {
            let error = self.damaged.found(key, StoredKind::Object, error.into());
            return Ok(if self.copy_is_recorded(history, key, recorded).await? { Shipment::Held } else { Shipment::Missing(error) });
        }
        let shipment = self.send_copy(history, key, stored).await?;
        if let Shipment::Held = shipment { self.sent.add(reached); }
        Ok(shipment)
    }

    async fn ship_from_provider(&self, history: &dyn RecoveryCopies, reached: &Reached) -> Result<Shipment> {
        let key = &reached.key;
        let read_ctx = self.read_ctx.current();
        let Some(stored) = found(self.inner.read_object(key, ObjectRead::Fresh, &read_ctx).await)? else {
            return Ok(Shipment::Missing(Error::MissingObject(key.to_string()).into()));
        };
        self.ship_recovery_loaded(history, reached, stored).await
    }

    pub fn ship_recovery_object<'a>(&'a self, reached: &'a Reached) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Shipment>> + Send + 'a>> {
        Box::pin(async move {
            let Reached { key, .. } = reached;
            let family_ships = if self.recovery_history.is_some() { KeyFamily::of(key)?.ships_to_recovery() } else { false };
            match (recovery_ship_gate(self.recovery_history.is_some(), family_ships), &self.recovery_history) {
                (RecoveryShipGate::LocalHistory, _) => self.require_local_history(key).await.map(|()| Shipment::Held),
                (RecoveryShipGate::InvalidFamily, _) | (_, None) => Err(Error::InvalidKey(key.to_string())),
                (RecoveryShipGate::Ship, Some(history)) => self.ship_from_provider(history.as_ref(), reached).await,
            }
        })
    }

    /// Whether this process saw the copy of `reached` arrive whole. `false` says nothing: another process may have sent it.
    pub fn saw_recovery_copy(&self, reached: &Reached) -> bool { self.sent.contain(reached) }

    /// Whether the recovery history holds the recorded bytes of `reached`. A copy that differs raises its incident.
    pub async fn recovery_copy_is_whole(&self, Reached { key, recorded }: &Reached) -> Result<bool> {
        let Some(history) = &self.recovery_history else { return Ok(false) };
        self.copy_is_recorded(history.as_ref(), key, recorded).await
    }

    /// Announces that the root object `root` may be sent from now on. The sender reads afterwards whether the root is still
    /// the newest, so whoever replaces it and then asks [`Self::recovery_point_may_stand`] learns of the shipment.
    pub async fn announce_recovery_point(&self, root: &ObjectKey) -> Result<()> {
        if KeyFamily::of(root)? != KeyFamily::RootOfPositions { return Err(Error::InvalidKey(root.to_string())); }
        match &self.recovery_history {
            Some(history) => self.register_transfer(root, history.bucket_name()).await,
            None => Ok(()),
        }
    }

    /// Whether the recovery history holds a copy of the root object `root`, whole or damaged, or may still get one. An
    /// announced shipment can arrive at any time, until the copy is withdrawn.
    pub async fn recovery_point_may_stand(&self, root: &ObjectKey) -> Result<bool> {
        let Some(history) = &self.recovery_history else { return Ok(false) };
        if !self.transfer_registered(root, history.bucket_name()).await? { return Ok(false); }
        Ok(unless(history.read(root).await, withdrawn)?.is_some())
    }

    /// Takes the recovery copy of a root object back, and with it the claim that the point of that root is complete. The name
    /// stays taken, so no shipment brings the claim back. The object in the serving region stays.
    pub async fn withdraw_recovery_point(&self, root: &ObjectKey) -> Result<()> {
        if KeyFamily::of(root)? != KeyFamily::RootOfPositions { return Err(Error::InvalidKey(root.to_string())); }
        match &self.recovery_history {
            Some(history) => history.retire(root).await,
            None => Ok(()),
        }
    }

    /// Whether the recovery history holds the bytes of `key` that its name records, from an earlier shipment.
    async fn copy_is_recorded(&self, history: &dyn RecoveryCopies, key: &ObjectKey, recorded: &Recorded) -> Result<bool> {
        if !self.transfer_registered(key, history.bucket_name()).await? { return Ok(false); }
        let Some(copy) = unless(history.read(key).await, withdrawn)?.flatten() else { return Ok(false) };
        let held = self.hold_to_record(key, recorded, &copy).await;
        if let Some(error) = step::matching_copy(held, unlike_record)? {
            self.damaged.found(key, StoredKind::RecoveryCopy, error.into());
            return Ok(false);
        }
        Ok(true)
    }

    async fn open_until_erased(&self, key: &ObjectKey, stored: &[u8], digest: &[u8; 32]) -> Result<()> {
        let opened = self.opens_to(key, stored, digest).await;
        if let Err(Error::KeyPunctured { .. }) = &opened {
            return self.open_what_is_left(key, stored).await;
        }
        opened
    }

    /// Holds the stored bytes of `key` to what the object that names it records of them.
    async fn hold_to_record(&self, key: &ObjectKey, recorded: &Recorded, stored: &[u8]) -> Result<()> {
        match recorded {
            Recorded::Stored(digest) => step::checked_digest(digest_is(digest, &sha256(stored)), ()).ok_or_else(|| digest_mismatch(key)),
            Recorded::Opened(digest) => self.opens_to(key, stored, digest).await,
            Recorded::OpenedUntilErased(digest) => self.open_until_erased(key, stored, digest).await,
            Recorded::SealAlone => self.open_what_is_left(key, stored).await,
        }
    }

    async fn opens_to(&self, key: &ObjectKey, sealed: &[u8], expected: &[u8; 32]) -> Result<()> {
        match self.opened(key, sealed, expected).await? {
            Opened::Verified(_) => Ok(()),
            Opened::Mismatched => Err(digest_mismatch(key)),
        }
    }

    /// Opens each chunk of a unit whose page still has its key. A punctured page holds nothing that a reader could take for
    /// something else.
    async fn open_what_is_left(&self, key: &ObjectKey, sealed: &[u8]) -> Result<()> {
        let header = UnitHeader::parse(key, sealed)?;
        if !unit_length_matches_header(sealed.len() as u64, header.sealed_length()) {
            return Err(corrupt_length(key));
        }
        let (keyring, lease) = match self.range_lease(key, header.seal).await {
            Err(Error::KeyPunctured { .. }) => return Ok(()),
            leased => leased?,
        };
        for chunk in 0..header.chunk_count() {
            open_remaining_chunk(&header, &keyring, &lease, key, chunk, sealed)?;
        }
        Ok(())
    }

    async fn ship_copy(&self, key: &ObjectKey, bytes: Bytes) -> Result<()> {
        let Some(history) = &self.recovery_history else { return self.require_local_history(key).await };
        match self.send_copy(history.as_ref(), key, bytes).await? {
            Shipment::Held => Ok(()),
            Shipment::Missing(_) => Err(Error::ConflictingObject(key.to_string())),
        }
    }

    /// Sends checked bytes. The names of the recovery history are create-only, so other bytes under `key` stay, and the
    /// comparison of each later shipment tells of them.
    async fn send_copy(&self, history: &dyn RecoveryCopies, key: &ObjectKey, bytes: Bytes) -> Result<Shipment> {
        self.register_transfer(key, history.bucket_name()).await?;
        match history.ship(key, bytes).await {
            Ok(()) => Ok(Shipment::Held),
            Err(Error::ConflictingObject(_)) => {
                let differs = rtdb_value::error::Anomaly::from_code(rtdb_unit_contract::errors::RECOVERY_COPY_DIFFERS,
                    "The recovery history holds other bytes under the object's name");
                Ok(Shipment::Missing(self.damaged.found(key, StoredKind::RecoveryCopy, differs)))
            }
            Err(error) => Err(error),
        }
    }

    pub(crate) async fn retire_recovery_copy(&self, key: &ObjectKey, bucket: &str) -> Result<()> {
        let history = self.recovery_history.as_ref().filter(|history| history.bucket_name() == bucket)
            .ok_or_else(|| Error::RecoveryNotMounted { key: key.to_string(), bucket: bucket.to_owned() })?;
        history.retire(key).await
    }

    /// Share a ciphertext ring across stores while isolating their physical namespaces.
    pub fn with_nvme_cache(self, cache: Arc<crate::nvme_cache::NvmeCache>, scope: ObjectKey) -> Self {
        Self { nvme: Some(crate::nvme_cache::Scoped { cache, scope }), ..self }
    }

    /// Select NVMe admission for reads through this handle, including nested page reads.
    pub fn with_cache_hint(self, cache_hint: CacheHint) -> Self {
        Self { cache_hint, ..self }
    }

    fn keep_sealed(&self, key: &ObjectKey, bytes: &Bytes) {
        if let Some(cache) = &self.nvme { cache.keep(key, None, bytes, self.cache_hint); }
    }

    /// Attaches a node-local [`rtdb_read_tiers::DiskCache`] as sealed-byte read tiers over this
    /// store's underlying provider without exposing `UnitSpace`.
    pub fn with_disk_cache(self, cache: Arc<rtdb_read_tiers::DiskCache>, namespace: ObjectKey) -> Self {
        let blob: Arc<dyn rtdb_blob::BlobStore> = Arc::new(UnitInnerBlob(Arc::clone(&self.inner)));
        let tiers = Arc::new(ReadTiers::new(cache, namespace, blob, self.local_io.child()));
        Self { tiers: Some(tiers), ..self }
    }

    /// The same store, refusing `rtdb/foreign-keyring` on every read of a unit sealed under a keyring outside the fork
    /// family `lineage`.
    pub fn confined_to(self, lineage: LineageId) -> LineageStore {
        LineageStore { units: Self { lineage: Some(lineage), ..self }, lineage }
    }

    /// Punctures every page of `object` in the keyring `seal` names, and drops this node's plaintext of it before
    /// returning; every other node stops serving it once its lease of the keyring ends.
    pub async fn puncture_object(&self, object: &ObjectKey, seal: UnitSeal) -> Result<()> {
        let punctured = self.keys.puncture_object(object, seal).await;
        self.forget_objects([object]);
        punctured
    }

    /// Applies `edits` to the keyring `ring` names, as [`UnitKeyrings::erase`] does, and drops this node's plaintext of
    /// every object they name before returning.
    #[cfg(feature = "key-home")]
    pub async fn erase(&self, ring: KeyringId, generation: std::num::NonZeroU64, edits: &[ObjectErasure]) -> Result<KeyringCommit> {
        let erased = self.keys.erase(ring, generation, edits).await;
        self.forget_objects(edits.iter().map(|edit| &edit.object));
        erased
    }

    fn forget_objects<'a>(&self, objects: impl IntoIterator<Item = &'a ObjectKey>) {
        match (&self.nvme, &self.plaintext) {
            (Some(disk), Some(ram)) => ram.evict_objects(objects.into_iter().inspect(|key| disk.forget(key))),
            (Some(disk), None) => for key in objects { disk.forget(key); },
            (None, Some(ram)) => ram.evict_objects(objects),
            (None, None) => {}
        }
    }

    /// `key`'s plaintext from the cache, while the lease of the keyring that opened it runs.
    fn cached(&self, key: &ObjectKey, expected: Option<ExpectedDigest<'_>>) -> Option<Bytes> {
        let cache = self.plaintext.as_ref().filter(|_| is_unit(key))?;
        cache.get(key, expected, self.lineage)
    }

    /// Keeps `key`'s verified plaintext for the lease of the keyring that opened it, and returns it.
    fn remember(&self, key: &ObjectKey, leased: Leased) -> Bytes {
        if let (Some(cache), Some((insertion, sealed_digest))) =
            (&self.plaintext, &leased.insertion)
        {
            cache.insert(
                insertion,
                key,
                &leased.plaintext,
                *sealed_digest,
                EntryTag { lineage: leased.lineage },
                leased.lease,
            );
        }
        leased.plaintext
    }

    async fn nvme_whole(&self, key: &ObjectKey) -> Option<Bytes> {
        self.nvme.as_ref()?.get(key, None).await
    }

    /// The tiers `key` is read through, when it may be read from a copy.
    fn tiers(&self, key: &ObjectKey) -> Option<&Arc<ReadTiers>> {
        self.tiers.as_ref().filter(|_| is_unit(key))
    }

    /// `read` of a unit through its tiers, then from the provider alone, with the copy forgotten, when what the tiers
    /// served is not to be believed: [`stands`].
    async fn tiered<'a, T, F, R>(&'a self, key: &'a ObjectKey, read: F) -> Result<T>
    where F: Fn(ByteSource<'a>) -> R, R: std::future::Future<Output = Result<T>> {
        if !self.keeps_scan_ranges(key) {
            return read(ByteSource::Direct(&self.inner, &self.read_ctx)).await;
        }
        match read(ByteSource::Cached(self)).await {
            Err(error) if !stands(from_copy(&error)) => {
                self.forget(key).await?;
                read(ByteSource::Direct(&self.inner, &self.read_ctx)).await
            }
            result => result,
        }
    }

    async fn opened(&self, key: &ObjectKey, sealed: &[u8], expected: &[u8; 32]) -> Result<Opened> {
        match self.open_leased(key, sealed).await {
            Ok(leased) if sha256(&leased.plaintext) == *expected => Ok(Opened::Verified(leased)),
            Ok(_) | Err(Error::CorruptUnit { .. }) => Ok(Opened::Mismatched),
            Err(error) => Err(error),
        }
    }

    pub fn keys(&self) -> &Arc<UnitKeyrings> {
        &self.keys
    }

    pub(crate) fn next_retry_sequence(&self) -> u64 {
        self.inner.retry_sequence.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }

    /// Bytes of opened plaintext currently held in this store's plaintext tier (zero when the tier is off).
    pub fn plaintext_resident_bytes(&self) -> usize {
        self.plaintext.as_ref().map_or(0, |cache| cache.resident_bytes())
    }

    /// The backing provider's byte length of a concrete stored object.
    pub async fn physical_size(&self, key: &ObjectKey) -> Result<u64> {
        let ctx = self.read_ctx.current();
        Ok(self.inner.head_fresh(key, &ctx).await?.size)
    }

    /// Keep the writer's upload claim and lineage while isolating a pure run.
    pub fn cold_publication(
        &self, scope: rtdb_storage_encoding::key_id::KeyId,
    ) -> Result<(Self, Arc<PublicationKeys>)> {
        let sealing = self.sealing.as_ref().ok_or_else(|| Error::InvalidKey("unsealed cold publication".into()))?;
        let keys = Arc::new(PublicationKeys::for_compartment(Arc::clone(&self.keys), sealing.keys.lineage(), scope));
        let store = Self {
            sealing: Some(Sealing { keys: Arc::clone(&keys), tag: sealing.tag.clone() }),
            ..self.clone()
        };
        Ok((store, keys))
    }

    pub(crate) fn with_sealing(
        &self, keys: Arc<PublicationKeys>, tag: Option<Arc<dyn UploadClaimer>>,
    ) -> Arc<UnitStore> {
        Arc::new(Self { sealing: Some(Sealing { keys, tag }), ..self.clone() })
    }

    /// The database that this store's upload claims name; `None` for a store that makes no claim.
    pub fn claims_for(&self) -> Option<uuid::Uuid> {
        self.sealing.as_ref().and_then(|sealing| sealing.tag.as_ref()).map(|tag| tag.database())
    }

    #[cfg(test)]
    pub(crate) fn untagged_sealing(&self, keys: Arc<PublicationKeys>) -> Arc<UnitStore> {
        Arc::new(Self { sealing: Some(Sealing { keys, tag: None }), ..self.clone() })
    }

    /// An untagged writer under a new publication keyring of the fork family `lineage`.
    #[cfg(test)]
    pub(crate) fn untagged_publication(&self, lineage: rtdb_keys::names::LineageId) -> Arc<UnitStore> {
        self.untagged_sealing(Arc::new(PublicationKeys::new(Arc::clone(&self.keys), lineage)))
    }

    fn sealing_flags(&self) -> (bool, bool, bool) {
        match &self.sealing {
            Some(sealing) => (true, sealing.keys.belongs_to(&self.keys), self.lineage.is_none_or(|id| id == sealing.keys.lineage())),
            None => (false, false, true),
        }
    }

    fn check_sealer_precheck(&self, key: &ObjectKey) -> Result<KeyFamily> {
        let is_page_view = PageView::parse(key)?.is_some();
        let (has_sealing, belongs_to_keys, lineage_matches) = self.sealing_flags();
        let family = if is_page_view { None } else { Some(KeyFamily::of(key)?) };
        let decision = sealer_precheck(is_page_view, has_sealing, belongs_to_keys, lineage_matches, family.is_some_and(KeyFamily::sealed));
        Self::checked_family(key, family, decision)
    }

    fn checked_family(key: &ObjectKey, family: Option<KeyFamily>, decision: SealerPrecheck) -> Result<KeyFamily> {
        match decision {
            SealerPrecheck::InvalidKey => Err(Error::InvalidKey(key.to_string())),
            SealerPrecheck::ForeignKeyring => Err(Error::ForeignKeyring { key: key.to_string() }),
            SealerPrecheck::UnsealedFamily => Err(Error::UnsealedKeyFamily { key: key.to_string() }),
            SealerPrecheck::UntaggedUpload => Err(Error::UntaggedUpload { key: key.to_string() }),
            SealerPrecheck::Ready => family.ok_or_else(|| Error::InvalidKey(key.to_string())),
        }
    }

    /// The publication `key` is sealed under, after tagging `key` when collection lists its family. Only a handle
    /// from [`UnitStore::sealing`] carries a tag, so every other store refuses those families.
    async fn sealer<'a>(&'a self, name: &'a UnitName) -> Result<Sealer<'a>> {
        let key = name.key();
        let family = self.check_sealer_precheck(key)?;
        let Some(sealing) = &self.sealing else { return Err(Error::UntaggedUpload { key: key.to_string() }) };
        self.tag_upload(key, family, sealing).await?;
        let keys = sealing.keys.as_ref();
        Ok(Sealer { name, keys })
    }

    async fn tag_upload(&self, key: &ObjectKey, family: KeyFamily, sealing: &Sealing) -> Result<()> {
        if let Some(tag) = step::claim_tag(matches!(announcement(family), Announcement::Claim), sealing.tag.as_ref()) {
            if !tag.covers(self) {
                return Err(Error::UntaggedUpload { key: key.to_string() });
            }
            tag.tag(key, sealing.keys.ring()?).await?;
        }
        Ok(())
    }

    /// A collision returns the layout used for this exact sealing attempt.
    /// Never reconstruct it from a possibly changed file after the provider answers.
    async fn store(&self, unit: SealedUnit<'_>) -> Result<UnitCreate> {
        let key = unit.name.key();
        let written = self.store_announced(key, self.inner.put_sealed(key, unit.body.clone())).await;
        Ok(match unless(written, |error| matches!(error, Error::ConflictingObject(_)))? {
            Some(()) => {
                if let Some(cache) = &self.nvme { cache.keep(key, None, &unit.body, CacheHint::Normal); }
                UnitCreate::Created(unit.stored)
            }
            None => UnitCreate::Occupied(unit.layout),
        })
    }

    async fn range_lease(&self, key: &ObjectKey, seal: UnitSeal) -> Result<(Arc<Keyring>, RangeLease)> {
        self.check_lineage(key, seal)?;
        self.keys.range_lease(key, seal).await
    }

    fn check_lineage(&self, key: &ObjectKey, seal: UnitSeal) -> Result<()> {
        if self.lineage.is_some_and(|lineage| lineage != seal.lineage) {
            return Err(Error::ForeignKeyring { key: key.to_string() });
        }
        Ok(())
    }

    async fn open_sealed(&self, key: &ObjectKey, sealed: &[u8]) -> Result<Bytes> {
        Ok(self.open_leased(key, sealed).await?.plaintext)
    }

    async fn open_leased(&self, key: &ObjectKey, sealed: &[u8]) -> Result<Leased> {
        let header = UnitHeader::parse(key, sealed)?;
        let insertion = self
            .plaintext
            .as_ref()
            .filter(|_| is_unit(key))
            .map(|cache| cache.insertion());
        let (keyring, lease) = self.range_lease(key, header.seal).await?;
        Ok(Leased {
            plaintext: unit::open_with_header(unit::Opening::Cached(&keyring, &lease), key, &header, sealed)?,
            lineage: header.seal.lineage,
            lease,
            insertion: insertion.map(|permit| (permit, sha256(sealed))),
        })
    }

    /// A stored unit's header and chunk table: its fixed header, then the table it sizes.
    async fn header(source: ByteSource<'_>, key: &ObjectKey) -> Result<UnitHeader> {
        Self::read_header(source, key).await.map(|(header, _)| header)
    }

    async fn read_header(source: ByteSource<'_>, key: &ObjectKey) -> Result<(UnitHeader, Bytes)> {
        let fixed = source.read_range(key, 0..FIXED_BYTES as u64).await?;
        let table = unit::header_bytes(key, &fixed)?;
        if table == FIXED_BYTES { return Ok((UnitHeader::parse(key, &fixed)?, fixed)); }
        let mut bytes = fixed.to_vec();
        bytes.extend_from_slice(&source.read_range(key, FIXED_BYTES as u64..table as u64).await?);
        Ok((UnitHeader::parse(key, &bytes)?, bytes.into()))
    }

    /// The stored unit `source`'s header, read at the provider: its seal, its pages and the plaintext each covers.
    /// A page view's is its base unit's, whose pages and plaintext each covers it keeps.
    pub async fn header_of_source(&self, source: UnitSource<'_>) -> Result<UnitHeader> {
        let base = source.base();
        if !sealed_family(base)? { return Err(Error::InvalidKey(base.to_string())); }
        Self::header(ByteSource::Direct(&self.inner, &self.read_ctx), base).await
    }

    /// The stored unit `key`'s header, read at the provider: its seal, its pages and the plaintext each covers.
    /// A page view's is its base unit's, whose pages and plaintext each covers it keeps.
    pub async fn header_of(&self, key: &ObjectKey) -> Result<UnitHeader> {
        if !sealed_family(key)? { return Err(Error::InvalidKey(key.to_string())); }
        match PageView::parse(key)? {
            Some(view) => self.header_of_source(UnitSource::View(&view)).await,
            None => self.header_of_source(UnitSource::Unit(key)).await,
        }
    }

    /// Whether storing a unit at `key` failed with `error` because the name holds one that says something else or does not
    /// open. A missing key can also be this writer's own, so the name must hold an object.
    pub async fn holds_another_unit(&self, key: &ObjectKey, error: &Error) -> Result<bool> {
        match error {
            Error::ConflictingObject(_) | Error::CorruptUnit { .. } => Ok(true),
            Error::KeyPunctured { .. } | Error::UnitKeyMissing { .. } => match self.header_of(key).await {
                Ok(_) | Err(Error::CorruptUnit { .. }) => Ok(true),
                Err(Error::MissingObject(_)) => Ok(false),
                Err(error) => Err(error),
            },
            _ => Ok(false),
        }
    }

    /// What the stored unit `key` is sealed under, read from its header at the provider.
    pub async fn seal_of(&self, key: &ObjectKey) -> Result<UnitSeal> {
        Ok(self.header_of(key).await?.seal)
    }

    /// Preserves the closure's sealed bytes in recovery history and covers each unit on the keyring that sealed it
    /// (`UnitKeyrings::cover`), in both regions, before the erase ledger can advance its masking mark.
    pub async fn publish_erase_closure(&self, names: impl IntoIterator<Item = ObjectKey>) -> Result<()> {
        let mut units = Vec::new();
        for key in names {
            if KeyFamily::of(&key)? != KeyFamily::EraseLedger {
                return Err(Error::InvalidKey(key.to_string()));
            }
            let ctx = self.read_ctx.current();
            let sealed = self.inner.read_object(&key, ObjectRead::Fresh, &ctx).await?;
            let seal = UnitHeader::parse(&key, &sealed)?.seal;
            self.open_sealed(&key, &sealed).await?;
            self.ship_copy(&key, sealed).await?;
            units.push((key, seal));
        }
        self.keys.cover(&units).await
    }

    /// Puts the erase ledger's unit `key`, which this store lost, back from its recovery copy with the bytes that were shipped.
    /// Answers whether there was a copy. Sealed anew, the unit would have other bytes than its copy, and
    /// [`Self::publish_erase_closure`] would refuse it for good.
    pub async fn restore_from_recovery(&self, key: &ObjectKey) -> Result<bool> {
        if KeyFamily::of(key)? != KeyFamily::EraseLedger {
            return Err(Error::InvalidKey(key.to_string()));
        }
        let Some(history) = &self.recovery_history else { return Ok(false) };
        if !self.transfer_registered(key, history.bucket_name()).await? { return Ok(false); }
        let Some(sealed) = history.read(key).await? else { return Ok(false) };
        self.open_sealed(key, &sealed).await?;
        self.store_announced(key, self.inner.put_sealed(key, sealed)).await?;
        Ok(true)
    }

    /// `range` of `view`: each page its overlay names read from the patch page in its place, every other page from
    /// its base. A view is authenticated page by page by the seals it opens under, since its bytes match no one stored
    /// digest.
    pub async fn read_view_range(&self, view: &PageView, range: Range<u64>) -> Result<Bytes> {
        self.read_view_prepared(view, Some(range), false).await
    }

    async fn read_view_prepared(&self, view: &PageView, range: Option<Range<u64>>, fresh: bool) -> Result<Bytes> {
        if use_tiered_view(self.keeps_scan_ranges(view.base()), fresh) {
            if let Some(bytes) = self.try_view_copy(view, range.clone()).await? { return Ok(bytes); }
            self.forget(view.base()).await?;
            for patch in view.pages().values() { self.forget(&patch.patch).await?; }
        }
        Ok(self.compose_view(view, range, true).await?.0)
    }

    async fn try_view_copy(&self, view: &PageView, range: Option<Range<u64>>) -> Result<Option<Bytes>> {
        let copy = self.compose_view(view, range, false).await;
        let Some((bytes, placed_by)) = unless(copy, |error| !stands(from_copy(error)))? else { return Ok(None) };
        let verified = match placed_by {
            None => None,
            Some(header) => Some(self.header_of_source(UnitSource::View(view)).await? == header),
        };
        Ok(step::view_copy(verified, bytes))
    }

    /// `range` of `view`, and the header of its base where no page of the base opened under it.
    async fn compose_view(&self, view: &PageView, range: Option<Range<u64>>, fresh: bool) -> Result<(Bytes, Option<UnitHeader>)> {
        let base = self.prepare_unit(view.base(), fresh).await?;
        let (range, most) = composed_range(view.base(), range, base.header.plaintext_length())?;
        let (bytes, base_opened) = self.compose_pages(&base, view, range, most, fresh).await?;
        Ok((Bytes::from_owner(bytes), view_needs_header_check(base_opened).then_some(base.header)))
    }

    /// The bytes of `range` over the pages of `view`, which are `most`, and whether a page of `base` opened among them.
    async fn compose_pages(
        &self, base: &UnitReader<'_>, view: &PageView, range: Range<u64>, most: usize, fresh: bool,
    ) -> Result<(zeroize::Zeroizing<Vec<u8>>, bool)> {
        let mut base_opened = false;
        let mut bytes = zeroize::Zeroizing::new(Vec::new());
        let mut patches = BTreeMap::new();
        let mut at = range.start;
        while at < range.end {
            let page = page_at(&base.header, view.base(), at)?;
            let pages = page_range(&base.header, view.base(), page)?;
            match view.pages().get(&page) {
                None => {
                    let end = Self::base_span_end(base, view, page, pages.end, range.end)?;
                    append_opened(&mut bytes, &base.read(at..end).await?, most);
                    base_opened = true;
                    at = end;
                }
                Some(patch) => {
                    let end = unit_store_w35_step::part_end(range.end, pages.end);
                    let patched = self.prepared_patch(&mut patches, &patch.patch, fresh).await?;
                    let replaced = page_range(&patched.header, &patch.patch, patch.page)?;
                    let from = step::patch_offset(pages.start, pages.end, replaced.start, replaced.end, at)
                        .ok_or_else(|| Error::CorruptUnit {
                            key: patch.patch.to_string(),
                            reason: format!("patch page {} differs in length from page {page} of {}", patch.page, view.base()),
                        })?;
                    append_opened(&mut bytes, &patched.read(from..from + (end - at)).await?, most);
                    at = end;
                }
            }
        }
        Ok((bytes, base_opened))
    }

    fn base_span_end(base: &UnitReader<'_>, view: &PageView, page: u32, page_end: u64, limit: u64) -> Result<u64> {
        let mut end = unit_store_w35_step::part_end(limit, page_end);
        let mut next = page + 1;
        while step::coalesce_base(end, limit, view.pages().contains_key(&next)) {
            end = unit_store_w35_step::part_end(limit, page_range(&base.header, view.base(), next)?.end);
            next += 1;
        }
        Ok(end)
    }

    /// The reader of the patch unit `key`, which a view prepares once however many of its pages it takes.
    async fn prepared_patch<'a, 'p>(
        &'a self, patches: &'p mut BTreeMap<&'a ObjectKey, UnitReader<'a>>, key: &'a ObjectKey, fresh: bool,
    ) -> Result<&'p UnitReader<'a>> {
        Ok(match patches.entry(key) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => entry.insert(self.prepare_unit(key, fresh).await?),
        })
    }

    /// The length of a view's base unit, with the limit that [`Self::head`] names.
    pub async fn view_length(&self, view: &PageView) -> Result<u64> {
        Ok(self.prepare_unit(view.base(), false).await?.header.plaintext_length())
    }

    pub async fn read_view(&self, view: &PageView) -> Result<Bytes> {
        self.read_view_prepared(view, None, false).await
    }

    /// Prepares authenticated range reads over one concrete unit with one shared header. The header is the provider's:
    /// a reader uses its lengths before any page has opened under it.
    pub async fn unit_reader<'a>(&'a self, key: &'a ObjectKey) -> Result<UnitReader<'a>> {
        Ok(UnitReader { fresh: false, ..self.prepare_unit(key, true).await? })
    }

    async fn prepare_unit<'a>(&'a self, key: &'a ObjectKey, fresh: bool) -> Result<UnitReader<'a>> {
        if !sealed_family(key)? || PageView::parse(key)?.is_some() { return Err(Error::InvalidKey(key.to_string())); }
        let header = if fresh {
            Self::header(ByteSource::Direct(&self.inner, &self.read_ctx), key).await?
        } else {
            self.tiered(key, move |source| Self::header(source, key)).await?
        };
        Ok(UnitReader { store: self, key, header, fresh })
    }

    /// Reads either a plain unit or a typed [`PageView`], whole or over `range`.
    pub async fn read_source(&self, source: UnitSource<'_>, range: Option<Range<u64>>) -> Result<Bytes> {
        match (source, range) {
            (UnitSource::Unit(key), None) => self.read_whole(key).await,
            (UnitSource::Unit(key), Some(range)) => self.read_range(key, range).await,
            (UnitSource::View(view), None) => self.read_view(view).await,
            (UnitSource::View(view), Some(range)) => self.read_view_range(view, range).await,
        }
    }

    async fn open_expecting_peer(&self, tiers: &ReadTiers, key: &ObjectKey, expected: &[u8; 32]) -> Option<Leased> {
        let sealed = tiers.peer(key).await?;
        let opened = self.opened(key, &sealed, expected).await;
        let verified = matches!(opened, Ok(Opened::Verified(_)));
        match (peer_copy_outcome(verified), opened) {
            (PeerCopyOutcome::KeepAndReturn, Ok(Opened::Verified(plaintext))) => {
                self.keep_sealed(key, &sealed);
                tiers.keep(key, &sealed);
                Some(plaintext)
            }
            _ => {
                tracing::warn!(%key, "A zone peer's copy does not open to its expected digest; reading the provider");
                None
            }
        }
    }

    async fn open_expecting_provider(&self, tiers: Option<&Arc<ReadTiers>>, key: &ObjectKey, expected: &[u8; 32]) -> Result<Leased> {
        let ctx = self.read_ctx.current();
        let sealed = self.inner.read_object(key, ObjectRead::Whole, &ctx).await?;
        match self.opened(key, &sealed, expected).await? {
            Opened::Verified(plaintext) => {
                self.keep_sealed(key, &sealed);
                if let Some(tiers) = tiers { tiers.keep(key, &sealed); }
                Ok(plaintext)
            }
            Opened::Mismatched => Err(digest_mismatch(key)),
        }
    }

    /// A refusal that stands stops the read. Only an untrusted copy is a cache miss.
    async fn open_local_copy(&self, key: &ObjectKey, sealed: &[u8], expected: &[u8; 32]) -> Result<Option<Leased>> {
        let opened = self.opened(key, sealed, expected).await;
        match unless(opened, |error| !stands(from_copy(error)))? {
            Some(Opened::Verified(plaintext)) => Ok(Some(plaintext)),
            Some(Opened::Mismatched) | None => Ok(None),
        }
    }

    async fn open_nvme_copy(&self, key: &ObjectKey, expected: &[u8; 32]) -> Result<Option<Leased>> {
        let Some(cache) = &self.nvme else { return Ok(None) };
        let Some(sealed) = cache.get(key, None).await else { return Ok(None) };
        let opened = self.open_local_copy(key, &sealed, expected).await?;
        if opened.is_none() { cache.forget(key); }
        Ok(opened)
    }

    /// Reads a unit from this node's cache, then the zone peer its rank prefers, then the provider, keeping a peer's
    /// copy only once it opens to `expected`; a copy that does not is forgotten and the next tier read.
    async fn open_expecting(&self, key: &ObjectKey, expected: &[u8; 32]) -> Result<Leased> {
        if let Some(plaintext) = self.open_nvme_copy(key, expected).await? { return Ok(plaintext); }
        let tiers = self.tiers(key);
        if let Some((tiers, sealed)) = Self::local_candidate(tiers, key).await {
            if let Some(plaintext) = self.open_local_copy(key, &sealed, expected).await? {
                self.keep_sealed(key, &sealed);
                return Ok(plaintext);
            }
            tiers.forget(key).await;
        }
        self.open_expecting_beyond(tiers, key, expected).await
    }

    async fn local_candidate<'a>(tiers: Option<&'a Arc<ReadTiers>>, key: &ObjectKey) -> Option<(&'a ReadTiers, Bytes)> {
        let tiers = tiers?.as_ref();
        Some((tiers, tiers.local(key).await?))
    }

    /// The tiers past this node: the zone peer where there is one, then the provider.
    async fn open_expecting_beyond(&self, tiers: Option<&Arc<ReadTiers>>, key: &ObjectKey, expected: &[u8; 32]) -> Result<Leased> {
        if let Some(tiers) = tiers
            && let Some(plaintext) = self.open_expecting_peer(tiers, key, expected).await
        {
            return Ok(plaintext);
        }
        self.open_expecting_provider(tiers, key, expected).await
    }

    /// The tiered read [`ObjectRead::Sealed`] describes.
    async fn open_expecting_sealed(&self, key: &ObjectKey, expected: &ExpectedObject) -> Result<Leased> {
        let matches = |sealed: &Bytes| digest_is(&expected.sha256, &sha256(sealed));
        if let Some(sealed) = self.nvme_matching(key, matches).await {
            return self.open_leased(key, &sealed).await;
        }
        let Some(tiers) = self.tiers(key) else { return self.open_sealed_provider(None, key, matches).await };
        if let Some(sealed) = Self::local_matching(tiers, key, matches).await {
            return self.open_leased(key, &sealed).await;
        }
        self.open_sealed_beyond(tiers, key, expected, matches).await
    }

    async fn nvme_matching(&self, key: &ObjectKey, matches: impl Fn(&Bytes) -> bool) -> Option<Bytes> {
        let cache = self.nvme.as_ref()?;
        let sealed = cache.get(key, None).await?;
        if matches(&sealed) { return Some(sealed); }
        cache.forget(key);
        None
    }

    async fn local_matching(tiers: &ReadTiers, key: &ObjectKey, matches: impl Fn(&Bytes) -> bool) -> Option<Bytes> {
        let sealed = tiers.local(key).await?;
        if matches(&sealed) { return Some(sealed); }
        tiers.forget(key).await;
        None
    }

    /// [`Self::open_expecting_sealed`] past the copy of this node: a fetch of the stated length into its cache, or the copy
    /// of a zone peer, and then the provider.
    async fn open_sealed_beyond(
        &self, tiers: &Arc<ReadTiers>, key: &ObjectKey, expected: &ExpectedObject,
        matches: impl Fn(&Bytes) -> bool + Copy + Send + Sync,
    ) -> Result<Leased> {
        if expected.length.is_some() {
            self.prefetch_sealed(key, expected).await?;
            if let Some(sealed) = Self::local_matching(tiers, key, matches).await {
                return self.open_leased(key, &sealed).await;
            }
        } else if let Some(sealed) = Self::peer_matching(tiers, key, matches).await {
            tiers.keep(key, &sealed);
            return self.open_leased(key, &sealed).await;
        }
        self.open_sealed_provider(Some(tiers), key, matches).await
    }

    async fn peer_matching(tiers: &ReadTiers, key: &ObjectKey, matches: impl Fn(&Bytes) -> bool) -> Option<Bytes> {
        let sealed = tiers.peer(key).await?;
        if matches(&sealed) { return Some(sealed); }
        tracing::warn!(%key, "A zone peer's copy does not match its catalog digest; reading the provider");
        None
    }

    /// [`Self::open_expecting_sealed`] from the provider, whose bytes `tiers` keep once they match.
    async fn open_sealed_provider(
        &self, tiers: Option<&Arc<ReadTiers>>, key: &ObjectKey, matches: impl Fn(&Bytes) -> bool + Copy + Send + Sync,
    ) -> Result<Leased> {
        let ctx = self.read_ctx.current();
        let sealed = self.inner.read_object(key, ObjectRead::Whole, &ctx).await?;
        if !matches(&sealed) { return Err(digest_mismatch(key)); }
        self.keep_sealed(key, &sealed);
        if let Some(tiers) = tiers {
            tiers.keep(key, &sealed);
        }
        self.open_leased(key, &sealed).await
    }


}

/// A short-lived reader of authenticated ranges from one immutable unit.
pub struct UnitReader<'a> {
    store: &'a UnitStore,
    key: &'a ObjectKey,
    header: UnitHeader,
    fresh: bool,
}

impl UnitReader<'_> {
    /// Where the unit holds `page` in its plaintext.
    pub fn page_range(&self, page: u32) -> Result<Range<u64>> { page_range(&self.header, self.key, page) }

    /// The logical length from the same unit header that bounds each range.
    pub fn plaintext_length(&self) -> u64 { self.header.plaintext_length() }

    pub async fn read(&self, range: Range<u64>) -> Result<Bytes> {
        let frames = self.header.covering(self.key, &range)?;
        if frames.is_empty() { return Ok(Bytes::new()); }
        let key = self.key;
        let physical = self.header.physical(&frames);
        if self.fresh {
            self.read_at(range, ByteSource::Direct(&self.store.inner, &self.store.read_ctx).read_range(key, physical)).await
        } else {
            self.store.tiered(key, |source| self.read_at(range.clone(), source.read_range(key, physical.clone()))).await
        }
    }

    async fn read_at(&self, range: Range<u64>, read: impl std::future::Future<Output = Result<Bytes>>) -> Result<Bytes> {
        let sealed = read.await?;
        let (keyring, lease) = self.store.range_lease(self.key, self.header.seal).await?;
        unit::open_range(unit::Opening::Cached(&keyring, &lease), self.key, &self.header, range, &sealed)
    }

}

/// One unit read through from its first stored byte to its last, opened as it is read.
///
/// The bytes hashed are the bytes opened. What the parts hold is the published object only once [`Self::next`] has
/// answered `None`, so a reader keeps them apart until then.
pub struct PublishedStream<'a> {
    store: &'a UnitStore,
    key: &'a ObjectKey,
    published: [u8; 32],
    header: UnitHeader,
    hashed: Sha256,
    next: usize,
}

impl PublishedStream<'_> {
    /// The sealed bytes one request reads, unless one chunk is larger.
    const TRANSFER_TARGET: u64 = 512 * 1024;

    /// The logical length the unit's header states.
    pub fn plaintext_length(&self) -> u64 { self.header.plaintext_length() }

    /// The memory the next part takes while it is opened: its sealed bytes and its plaintext.
    pub fn part_allocation(&self) -> Result<usize> {
        if self.next >= self.header.chunk_count() { return Ok(0); }
        let sealed = self.header.physical(&self.header.transfer(self.next, Self::TRANSFER_TARGET));
        usize::try_from((sealed.end - sealed.start).saturating_mul(2))
            .map_err(|_| Error::Unsupported("A unit's chunk exceeds addressable memory".into()))
    }

    /// The next part of the plaintext, or `None` after the last one if the stored bytes hash to the published digest.
    /// Other bytes are refused, and this node's copy of them is dropped, so that a later read asks the provider.
    pub async fn next(&mut self) -> Result<Option<zeroize::Zeroizing<Vec<u8>>>> {
        let (store, key, header) = (self.store, self.key, &self.header);
        if self.next >= header.chunk_count() {
            if digest_is(&self.published, &self.hashed.clone().finalize().into()) { return Ok(None); }
            store.forget(key).await?;
            return Err(digest_mismatch(key));
        }
        let chunks = header.transfer(self.next, Self::TRANSFER_TARGET);
        let end = chunks.end;
        let (sealed, plaintext) = store.tiered(key, |source| {
            let chunks = chunks.clone();
            async move {
                let sealed = source.read_range(key, header.physical(&chunks)).await?;
                let (keyring, lease) = store.range_lease(key, header.seal).await?;
                let plaintext = header.open_chunks(unit::Opening::Cached(&keyring, &lease), key, chunks, &sealed)?;
                Ok((sealed, plaintext))
            }
        }).await?;
        self.hashed.update(&sealed);
        self.next = end;
        Ok(Some(plaintext))
    }
}

/// A [`UnitStore`] confined to one fork family, which only [`UnitStore::confined_to`] makes.
/// Every fork of a family seals under the founder's lineage, so a fork child reads the units it inherits from its
/// ancestors, and a loss successor, itself a fork, reads its lost predecessor's; a unit of any other family is refused
/// `rtdb/foreign-keyring`, whether it is read from the provider, a disk or peer tier, or the plaintext cache.
#[derive(Clone)]
pub struct LineageStore {
    units: UnitStore,
    lineage: LineageId,
}

impl LineageStore {
    /// The fork family this store reads.
    pub fn lineage(&self) -> LineageId { self.lineage }

    /// The confined store, shared.
    pub fn store(&self) -> Arc<UnitStore> { Arc::new(self.units.clone()) }

    pub fn keys(&self) -> &Arc<UnitKeyrings> { self.units.keys() }

    /// The confined store, as a unit store.
    pub fn units(&self) -> &UnitStore { &self.units }
}

impl UnitStore {
    async fn read_whole(&self, key: &ObjectKey) -> Result<Bytes> {
        if !sealed_family(key)? {
            let ctx = self.read_ctx.current();
            return self.inner.read_object(key, ObjectRead::Whole, &ctx).await;
        }
        if let Some(view) = PageView::parse(key)? { return self.read_view(&view).await }
        if let Some(plaintext) = self.cached(key, None) {
            return Ok(plaintext);
        }
        let leased = self.tiered(key, move |source| async move { self.open_leased(key, &source.read_whole(key).await?).await }).await?;
        Ok(self.remember(key, leased))
    }

    /// Reads a unit from this node's cache, then the zone peer its rank prefers, then the provider, keeping a peer's
    /// copy only once it opens to `expected`; a copy that does not is forgotten and the next tier read.
    async fn read_expecting(&self, key: &ObjectKey, expected: &[u8; 32]) -> Result<Bytes> {
        if !sealed_family(key)? {
            let ctx = self.read_ctx.current();
            return self.inner.read_object(key, ObjectRead::Expecting(expected), &ctx).await;
        }
        if let Some(view) = PageView::parse(key)? {
            let bytes = self.read_view(&view).await?;
            return step::checked_digest(sha256(&bytes) == *expected, bytes).ok_or_else(|| digest_mismatch(key));
        }
        if let Some(plaintext) = self.cached(key, Some(ExpectedDigest::Plaintext(expected))) {
            return Ok(plaintext);
        }
        let leased = self.open_expecting(key, expected).await?;
        Ok(self.remember(key, leased))
    }

    /// The digest of the bytes this store holds for the object `expected` records: a restored line's own copy has another.
    fn stored_digest(&self, key: &ObjectKey, expected: &ExpectedObject) -> Result<[u8; 32]> {
        let Some(digests) = &self.recovery_digests else { return Ok(expected.sha256) };
        digests.get(key).filter(|digest| digest.source == expected.sha256).map(|digest| digest.staged)
            .ok_or_else(|| digest_mismatch(key))
    }

    /// Opens the unit `key` to be read once from its first byte to its last, and held to `expected` at the end.
    /// A page view is refused, since no stored digest covers its bytes.
    pub async fn published_stream<'a>(&'a self, key: &'a ObjectKey, expected: &ExpectedObject) -> Result<PublishedStream<'a>> {
        if !sealed_family(key)? || PageView::parse(key)?.is_some() { return Err(Error::InvalidKey(key.to_string())); }
        let published = self.stored_digest(key, expected)?;
        let (header, bytes) = Self::read_header(ByteSource::Direct(&self.inner, &self.read_ctx), key).await?;
        Ok(PublishedStream { store: self, key, published, header, hashed: Sha256::new_with_prefix(bytes), next: 0 })
    }

    /// Reads a unit's stored bytes from this node's cache, then the zone peer its rank prefers, then the provider,
    /// taking the first copy that hashes to `expected` and dropping one that does not, and opens them.
    /// With its length known, the peer's copy is fetched in ranges by [`Self::prefetch_sealed`], whatever its
    /// size; without it, in one request of at most [`rtdb_read_tiers::peer_cache::MAX_PEER_RANGE_BYTES`].
    pub(crate) async fn read_sealed(
        &self,
        key: &ObjectKey,
        expected: &ExpectedObject,
    ) -> Result<(Bytes, Option<RangeLease>)> {
        if !sealed_family(key)? {
            let ctx = self.read_ctx.current();
            return self.inner.read_object(key, ObjectRead::Sealed(expected), &ctx).await.map(|bytes| (bytes, None));
        }
        if PageView::parse(key)?.is_some() {
            return Err(Error::Unsupported("A page view has no sealed representation".into()));
        }
        let expected = &ExpectedObject { sha256: self.stored_digest(key, expected)?, ..*expected };
        if let Some(cache) = self.plaintext.as_ref().filter(|_| is_unit(key))
            && let Some((bytes, lease)) = cache.get_leased(key, Some(ExpectedDigest::Sealed(&expected.sha256)), self.lineage)
        {
            return Ok((bytes, Some(lease)));
        }
        let leased = self.open_expecting_sealed(key, expected).await?;
        let lease = leased.lease.clone();
        Ok((self.remember(key, leased), Some(lease)))
    }

    async fn read_fresh(&self, key: &ObjectKey) -> Result<Bytes> {
        if let Some(view) = PageView::parse(key)? { return self.read_view_prepared(&view, None, true).await }
        let sealed = sealed_family(key)?;
        let ctx = self.read_ctx.current();
        let bytes = self.inner.read_object(key, ObjectRead::Fresh, &ctx).await?;
        if !sealed { return Ok(bytes); }
        self.open_sealed(key, &bytes).await
    }

    async fn read_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
        Ok(self.leased_range(key, range).await?.0)
    }

    async fn leased_range(&self, key: &ObjectKey, range: Range<u64>) -> Result<(Bytes, Option<RangeLease>)> {
        if !sealed_family(key)? {
            let ctx = self.read_ctx.current();
            return self.inner.read_object(key, ObjectRead::Range(range), &ctx).await.map(|bytes| (bytes, None));
        }
        if let Some(view) = PageView::parse(key)? { return self.read_view_range(&view, range).await.map(|bytes| (bytes, None)) }
        let range = &range;
        self.tiered(key, move |source| async move {
            let header = Self::header(source, key).await?;
            let frames = header.covering(key, range)?;
            if frames.is_empty() { return Ok((Bytes::new(), None)); }
            let sealed = source.read_range(key, header.physical(&frames)).await?;
            let (keyring, lease) = self.range_lease(key, header.seal).await?;
            unit::open_range(unit::Opening::Cached(&keyring, &lease), key, &header, range.clone(), &sealed).map(|bytes| (bytes, Some(lease)))
        }).await
    }
}

/// The object operations every holder of a unit store calls: reads of every family, unit publication, the
/// plaintext families' create-only and tag-CAS writes, and the reserved reads a scan admits before it reads (Pass L
/// §3.3: the sealed store is `UnitStore`, the one owner of every unit and plaintext object it reads and writes).
impl UnitStore {
    /// Logical size, which a copy on this node may tell. Nothing has opened under the header of that copy, so a damaged one
    /// can tell a wrong length. A caller has to read a trailer or a digest at that length: then a wrong length fails the
    /// read and never shortens an answer. A caller that takes the length as the end of what it reads asks
    /// [`Self::head_fresh`].
    pub async fn head(&self, key: &ObjectKey) -> Result<StoredObject> {
        if !sealed_family(key)? {
            let ctx = self.read_ctx.current();
            return self.inner.head(key, &ctx).await;
        }
        if let Some(view) = PageView::parse(key)? {
            return Ok(StoredObject { key: key.clone(), size: self.view_length(&view).await? });
        }
        let length = self.tiered(key, move |store| async move { Ok(Self::header(store, key).await?.plaintext_length()) }).await?;
        Ok(StoredObject { key: key.clone(), size: length })
    }

    /// Current logical size from the provider. A view has the length of its base unit.
    pub async fn head_fresh(&self, key: &ObjectKey) -> Result<StoredObject> {
        let ctx = self.read_ctx.current();
        if !sealed_family(key)? {
            return self.inner.head_fresh(key, &ctx).await;
        }
        let view = PageView::parse(key)?;
        let base = view.as_ref().map_or(key, PageView::base);
        let meta = self.inner.head_fresh(base, &ctx).await?;
        let fixed = self.inner.units.read(base, Some(0..FIXED_BYTES as u64), &ctx).await?;
        if meta.size != unit::stored_length(base, &fixed)? {
            return Err(Error::CorruptUnit { key: base.to_string(), reason: "The unit's length differs from its header's".into() });
        }
        Ok(StoredObject { key: key.clone(), size: unit::plaintext_length(base, &fixed)? })
    }

    /// Reads an object's bytes as `read` asks; see [`ObjectRead`] for what each variant may be served from.
    pub fn read_object<'a>(&'a self, key: &'a ObjectKey, read: ObjectRead<'a>) -> futures::future::BoxFuture<'a, Result<Bytes>> {
        Box::pin(async move {
            match read {
                ObjectRead::Whole => self.read_whole(key).await,
                ObjectRead::Expecting(expected) => self.read_expecting(key, expected).await,
                ObjectRead::Sealed(expected) => self.read_sealed(key, expected).await.map(|(bytes, _)| bytes),
                ObjectRead::Fresh | ObjectRead::FreshExact(_) => self.read_uncached(key, read).await,
                ObjectRead::Range(range) => self.read_range(key, range).await,
            }
        })
    }

    async fn read_uncached(&self, key: &ObjectKey, read: ObjectRead<'_>) -> Result<Bytes> {
        if let ObjectRead::FreshExact(length) = read { return self.read_fresh_exact(key, length).await; }
        self.read_fresh(key).await
    }

    /// [`ObjectRead::FreshExact`]: the provider cannot check the size in the same response, so it is read first.
    async fn read_fresh_exact(&self, key: &ObjectKey, length: usize) -> Result<Bytes> {
        if self.head_fresh(key).await?.size != length as u64 {
            return Err(wrong_size(key, length));
        }
        let bytes = self.read_fresh(key).await?;
        if bytes.len() != length { return Err(wrong_size(key, length)); }
        Ok(bytes)
    }

    /// Typed registers on the same mount as the unit store's admission records.
    pub fn register_family<T>(&self, family: rtdb_register_schema::register::RegisterFamily) -> rtdb_store::register::Register<T> {
        rtdb_store::register::RegisterStore::new(self.inner.registers.clone()).family(family)
    }

    pub(crate) fn admission_mount(&self) -> &rtdb_blob::RegisterSpace { &self.inner.registers }

    /// Fresh bytes of a plaintext-family object and the tag a [`Self::replace`] or [`Self::delete_tagged`] of them
    /// names, from one observation.
    pub async fn get_tagged(&self, key: &ObjectKey) -> Result<Option<(Bytes, Tag)>> {
        let ctx = self.read_ctx.current();
        self.inner.get_tagged(key, &ctx).await
    }

    /// Remembers `bytes` as the row `key` under the `tag` that [`Self::get_tagged`] gave with them. The caller has decoded
    /// them and will not look at the row again while it keeps that tag.
    pub fn remember_row(&self, key: ObjectKey, tag: Tag, bytes: Bytes) { self.rows.add(key, tag, bytes); }

    /// The bytes that this process read of the row `key` under `tag`, which the caller took from a listing. `None` says
    /// nothing about the row: the caller reads it.
    pub fn remembered_row(&self, key: &ObjectKey, tag: &Tag) -> Option<Bytes> { self.rows.under(key, tag) }

    /// Creates the plaintext-family object `key` holding `bytes` iff it is absent.
    pub async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> {
        let family = mutation_family(key)?;
        if family == KeyFamily::RootOfPositions {
            return self.create_root(key, bytes).await;
        }
        match family.space() {
            FamilySpace::Immutable => self.inner.immutable.create(key, bytes).await,
            FamilySpace::Register => self.inner.registers.create(key, bytes).await,
            FamilySpace::Unit | FamilySpace::Lease => Err(Error::InvalidKey(key.to_string())),
        }
    }

    /// One root permit authorizes exactly one strict provider create.
    async fn create_root(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> {
        self.store_announced(key, self.inner.immutable.create(key, bytes)).await
    }

    async fn put_in_space(&self, family: KeyFamily, key: &ObjectKey, bytes: Bytes) -> Result<()> {
        match put_space_action(put_space_of(family.space())) {
            PutSpaceAction::PublishImmutable => self.inner.immutable.publish(key, bytes).await.map(drop),
            PutSpaceAction::CreateRegister => self.put_register(key, bytes).await,
            PutSpaceAction::RejectInvalid => Err(Error::InvalidKey(key.to_string())),
        }
    }

    async fn put_register(&self, key: &ObjectKey, bytes: Bytes) -> Result<()> {
        let created = matches!(self.inner.registers.create(key, bytes.clone()).await?, CreateOutcome::Created(_));
        if put_occupied_admitted(created, false, false) { return Ok(()); }
        let existing = self.inner.registers.get_tagged(key, &ReadContext::foreground()).await?;
        let matches = existing.as_ref().is_some_and(|(stored, _)| *stored == bytes);
        if put_occupied_admitted(false, existing.is_some(), matches) { Ok(()) } else { Err(Error::ConflictingObject(key.to_string())) }
    }

    /// Publishes the plaintext-family object `key`, accepting an identical existing object as a completed retry; a
    /// key holding other bytes is `Error::ConflictingObject`.
    pub async fn put(&self, key: &ObjectKey, bytes: Bytes) -> Result<()> {
        let family = mutation_family(key)?;
        if family == KeyFamily::RootOfPositions {
            // ImmutableSpace::publish can resend after an unknown result.
            return match self.create_root(key, bytes.clone()).await? {
                CreateOutcome::Created(_) => Ok(()),
                CreateOutcome::Occupied => self.accept_same_root(key, &bytes).await,
            };
        }
        self.put_in_space(family, key, bytes).await
    }

    /// Accepts an occupied root only where it holds `bytes`.
    async fn accept_same_root(&self, key: &ObjectKey, bytes: &Bytes) -> Result<()> {
        if self.read_fresh(key).await? == *bytes { Ok(()) } else { Err(Error::ConflictingObject(key.to_string())) }
    }

    /// Replaces the register `key` iff its tag is still `tag`.
    pub async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        if mutation_family(key)?.space() != FamilySpace::Register {
            return Err(Error::InvalidKey(key.to_string()));
        }
        self.inner.registers.replace(key, tag, bytes).await
    }

    /// Deletes the register `key` iff its tag is still `tag`, reporting whether it was deleted,
    /// already absent, or conflicted with another tag.
    pub async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<rtdb_blob::DeleteOutcome> {
        let family = mutation_family(key)?;
        if family.space() != FamilySpace::Register {
            return Err(Error::InvalidKey(key.to_string()));
        }
        rtdb_unit_contract::collection_kind::require_removable(family, key)?;
        self.inner.registers.delete_tagged(key, tag).await
    }

    /// The object names reported under a directory. A listing may observe concurrent writes or deletions.
    pub async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>> {
        let ctx = self.read_ctx.current();
        self.inner.list(directory, &ctx).await
    }

    /// Every object under `directory`, with the place at which the listing began. A caller that deletes because a name is
    /// absent takes this value. A directory of no known family is refused, where [`Self::list`] finds nothing in it, and so
    /// is a signed archive's, whose manifest register no page names.
    pub async fn listing(&self, directory: &ObjectKey) -> Result<rtdb_blob::Listing<Vec<rtdb_blob::BlobMeta>>> {
        if KeyFamily::directory_space(directory).is_none() || KeyFamily::archive_manifest_in(directory)?.is_some() {
            return Err(Error::InvalidInventory { key: directory.to_string() });
        }
        let mut pages = rtdb_blob::Gathering::begin(Vec::new());
        while let Some(after) = pages.asks() {
            let answer = self.list_page(directory, after, rtdb_blob::DEFAULT_LIST_PAGE_LIMIT).await;
            let page = pages.take(answer, Some(directory))?;
            pages.held().extend(page.entries);
        }
        pages.finish(Some(directory))
    }

    /// One unordered page in the directory's provider space, with the provider's opaque continuation.
    pub async fn list_page(
        &self, directory: &ObjectKey, after: Option<&rtdb_blob::ListContinuation>, limit: usize,
    ) -> Result<rtdb_blob::ListPage> {
        self.inner.list_page(directory, after, limit, &self.read_ctx.current()).await
    }

    pub async fn delete(&self, key: &ObjectKey) -> Result<()> {
        let family = mutation_family(key)?;
        if PageView::parse(key)?.is_some() { return Err(Error::InvalidKey(key.to_string())) }
        if family.space() != FamilySpace::Register {
            return Err(Error::Unsupported(
                "Units, immutable objects and leases are retired only through RetirementHandle".into(),
            ));
        }
        rtdb_unit_contract::collection_kind::require_removable(family, key)?;
        let ctx = ReadContext::foreground();
        if let Some((_, tag)) = self.inner.registers.get_tagged(key, &ctx).await? {
            let deleted = self.inner.registers.delete_tagged(key, &tag).await?;
            step::checked_delete(deleted.is_absent()).ok_or_else(|| Error::RegisterChanged { key: key.to_string() })?;
        }
        Ok(())
    }

    /// Publishes the unit `name`: a data file, catalog page or derived artefact, laid out in pages as `pager` declares,
    /// sealed under this store's publication keyring.
    /// A pager can also serve the blocking file and scratch-file sealing jobs.
    pub async fn put_unit(&self, name: &UnitName, pager: &dyn Paging, bytes: Bytes) -> Result<StoredUnit> {
        let sealer = self.sealer(name).await?;
        let unit = sealer.seal(pager, &bytes).await?;
        match self.store(unit).await? {
            UnitCreate::Created(stored) => Ok(stored),
            UnitCreate::Occupied(layout) => {
                let digest = sha256(&bytes);
                drop(bytes);
                self.existing_stream(sealer, layout, digest).await
            }
        }
    }

    /// Stores a unit from a sealed scratch file, the only kind of local file it takes.
    pub async fn put_unit_scratch(&self, name: &UnitName, pager: &'static dyn Paging, source: &rtdb_scratch::ScratchFile) -> Result<StoredUnit> {
        let ctx = self.read_ctx.current();
        let sealer = self.sealer(name).await?;
        let (unit, digest) = sealer.seal_source(self.scratch_parent(), pager, source, &self.local_io, &ctx).await?;
        match self.store(unit).await? {
            UnitCreate::Created(stored) => Ok(stored),
            UnitCreate::Occupied(layout) => self.existing_stream(sealer, layout, digest).await,
        }
    }

    async fn stream_digests(&self, source: ByteSource<'_>, key: &ObjectKey, header: &UnitHeader, bytes: Bytes)
        -> Result<([u8; 32], [u8; 32])>
    {
        const TRANSFER_TARGET: u64 = 1 << 20;
        let mut sealed_digest = Sha256::new_with_prefix(bytes);
        let mut plaintext_digest = Sha256::new();
        let mut start = 0;
        while start < header.chunk_count() {
            let chunks = header.transfer(start, TRANSFER_TARGET);
            let end = chunks.end;
            let sealed = source.read_range(key, header.physical(&chunks)).await?;
            let (keyring, lease) = self.range_lease(key, header.seal).await?;
            let plaintext = header.open_chunks(unit::Opening::Cached(&keyring, &lease), key, chunks, &sealed)?;
            sealed_digest.update(&sealed);
            plaintext_digest.update(&*plaintext);
            start = end;
        }
        let observed: [u8; 32] = plaintext_digest.finalize().into();
        Ok((sealed_digest.finalize().into(), observed))
    }

    /// A retry from a file compares opened chunks and computes the stored receipt with bounded working buffers.
    async fn existing_stream(&self, sealer: Sealer<'_>, layout: PageLayout, expected: [u8; 32]) -> Result<StoredUnit> {
        let key = sealer.name.key();
        let ctx = self.read_ctx.current();
        let source = ByteSource::Direct(&self.inner, &self.read_ctx);
        let (header, bytes) = Self::read_header(source, key).await?;
        self.check_lineage(key, header.seal)?;
        let header = step::checked_layout(header.matches_layout(&layout), header)
            .ok_or_else(|| Error::ConflictingObject(key.to_string()))?;
        drop(layout);
        let length = header.plaintext_length();
        if !unit_length_matches_header(self.inner.head_fresh(key, &ctx).await?.size, header.sealed_length()) {
            return Err(Error::CorruptUnit { key: key.to_string(), reason: "The unit's length differs from its header's".into() });
        }
        let (sealed_digest, observed) = self.stream_digests(source, key, &header, bytes).await?;
        if observed != expected {
            return Err(Error::ConflictingObject(key.to_string()));
        }
        let seal = sealer.keys.adopt(key, header.seal).await?;
        self.require_open_name(key).await?;
        Ok(StoredUnit {
            sha256: sealed_digest, length,
            sealed: Some(SealedPages { seal, pages: header.page_count() }),
        })
    }

    /// The same store, its reads run under `ctx` instead of task-locals (Pass G §3.2).
    pub fn with_read_context(&self, ctx: &ReadContext) -> Self {
        self.with_read_context_source(&ReadContextSource::fixed(ctx.clone()))
    }

    /// The same store, its reads run under `source` overlaid on its own (Pass G §3.2).
    pub fn with_read_context_source(&self, source: &ReadContextSource) -> Self {
        Self { read_ctx: self.read_ctx.overlay(source), ..self.clone() }
    }

    /// Fills this node's cache with a unit from the zone peer its rank prefers, in ranges, where the cache holds
    /// none of it and `expected` records its length; the copy is kept only once its stored bytes match.
    pub async fn prefetch_sealed(&self, key: &ObjectKey, expected: &ExpectedObject) -> Result<()> {
        if PageView::parse(key)?.is_some() { return Ok(()) }
        let Some(tiers) = self.tiers(key) else { return Ok(()) };
        if step::prefetch_needed(expected.length.is_some(), tiers.holds(key)) {
            Self::prefetch_peer(tiers, key, expected).await;
        }
        Ok(())
    }

    async fn prefetch_peer(tiers: &ReadTiers, key: &ObjectKey, expected: &ExpectedObject) {
        // A unit's stored length follows from its fixed header; the fill checks the whole copy against `expected`.
        let Some(fixed) = tiers.peer_prefix(key, FIXED_BYTES as u64).await else { return };
        let Ok(stored) = unit::stored_length(key, &fixed) else { return };
        tiers.fill_from_peer(key, stored, &expected.sha256).await;
    }

    /// Drops this node's sealed copy of a unit from its read tiers, leaving the provider's object untouched.
    pub async fn forget(&self, key: &ObjectKey) -> Result<()> {
        if let Some(cache) = &self.nvme { cache.forget(key); }
        if let Some(tiers) = self.tiers(key) { tiers.forget(key).await; }
        Ok(())
    }

    /// Whether a windowed scan can reuse sealed ranges from a local tier.
    /// Bypass scans can still hit previously admitted ranges.
    pub fn keeps_scan_ranges(&self, key: &ObjectKey) -> bool {
        crate::unit_store_step::scan_cache_available(self.nvme.is_some(), self.tiers.is_some(), is_unit(key))
    }

    /// Retains the allocation charge during the read and with the returned bytes.
    pub async fn get_reserved_range(&self, key: &ObjectKey, range: Range<u64>, reservation: ReadReservation) -> Result<RetainedBytes> {
        reservation.check_range(&range)?;
        reservation.finish(self.read_object(key, ObjectRead::Range(range)).await?)
    }

    /// How much storage the pool must admit before reading the object body.
    pub fn whole_object_allocation(&self, _key: &ObjectKey, length: usize) -> Result<ObjectReadAllocation> {
        let (retained_bytes, scratch_bytes) = read_allocation(length);
        Ok(ObjectReadAllocation { retained_bytes, scratch_bytes })
    }

    /// How much storage an exact whole-object read must admit before reading the body.
    pub fn exact_object_allocation(&self, key: &ObjectKey, length: usize) -> Result<ObjectReadAllocation> {
        self.whole_object_allocation(key, length)
    }

    /// Reads a whole immutable object of the reserved length.
    pub async fn get_reserved_object(&self, key: &ObjectKey, reservation: ReadReservation) -> Result<RetainedBytes> {
        self.get_reserved_range(key, 0..reservation.length() as u64, reservation).await
    }

    /// Reserves the requested plaintext bytes. A shared scan window has its own scratch reservation.
    pub fn scan_range_allocation(&self, key: &ObjectKey, length: usize) -> Result<ObjectReadAllocation> {
        self.whole_object_allocation(key, length)
    }

    /// Reads part of an object without filling a whole-object disk cache on a miss.
    pub async fn get_reserved_scan_range(&self, key: &ObjectKey, range: Range<u64>, reservation: ReadReservation) -> Result<RetainedBytes> {
        self.clone().with_cache_hint(CacheHint::Bypass).get_reserved_range(key, range, reservation).await
    }

    async fn get_reserved_scan_range_with_length(
        &self, key: &ObjectKey, length: u64, range: Range<u64>, reservation: ReadReservation,
    ) -> Result<(RetainedBytes, Option<RangeLease>)> {
        if !valid_byte_range(range.start, range.end, length) {
            return Err(Error::InvalidRange { key: key.to_string(), start: range.start, end: range.end, length });
        }
        reservation.check_range(&range)?;
        let (bytes, lease) = self.leased_range(key, range).await?;
        Ok((reservation.finish(bytes)?, lease))
    }

    async fn open_scan_range(
        store: Arc<Self>, key: ObjectKey, length: u64, window: Option<Arc<ScanWindow>>,
        ScanRange { range, reservation }: ScanRange,
    ) -> Result<(RetainedBytes, Option<RangeLease>)> {
        if let Some(window) = window {
            reservation.check_range(&range)?;
            let opened = window.open(&store, &key, range.clone()).await;
            if let Some((bytes, lease)) = unless(opened, |error| !stands(from_copy(error)))? {
                return Ok((reservation.finish(bytes)?, Some(lease)));
            }
            store.forget(&key).await?;
        }
        store.get_reserved_scan_range_with_length(&key, length, range, reservation).await
    }

    /// Reads each range in order under its own reservation. Adjacent ranges may share a sealed read;
    /// each range opens and checks its chunks only when the scan reaches it.
    pub fn get_reserved_scan_ranges(self: Arc<Self>, read: ScanRead) -> futures::stream::BoxStream<'static, Result<(RetainedBytes, Option<RangeLease>)>> {
        use futures::{StreamExt, stream};
        let store = Arc::new((*self).clone().with_cache_hint(CacheHint::Bypass));
        stream::once(async move {
            let window = match store.coalesced_scan_window(&read).await { Ok(w) => w.map(Arc::new), Err(_) => None };
            let (key, length) = (read.key, read.length);
            stream::iter(read.ranges).then(move |entry| Self::open_scan_range(Arc::clone(&store), key.clone(), length, window.clone(), entry))
        }).flatten().boxed()
    }

    async fn stored_range(&self, key: &ObjectKey, range: Range<u64>, ctx: &ReadContext) -> Result<Bytes> {
        if let Some(cache) = &self.nvme && let Some(hit) = cache.get(key, Some(range.clone())).await {
            return Ok(hit);
        }
        let bytes = match self.tiers(key) {
            Some(tiers) => tiers.read_range(key, range.clone(), ctx).await?,
            None => self.inner.read_object(key, ObjectRead::Range(range.clone()), ctx).await?,
        };
        if let Some(cache) = &self.nvme { cache.keep(key, Some(range), &bytes, self.cache_hint); }
        Ok(bytes)
    }

    async fn read_coalesced_window(&self, read: &ScanRead, window: Range<u64>) -> Result<Option<ScanWindow>> {
        let key = &read.key;
        let header = self.tiered(key, |source| Self::header(source, key)).await?;
        let physical = header.physical(&header.covering(key, &window)?);
        let Ok(bytes) = usize::try_from(physical.end - physical.start) else { return Ok(None); };
        let Ok(scratch) = read.scratch.reserve(bytes) else { return Ok(None); };
        let ctx = self.read_ctx.current().with_retained_owner(scratch.clone());
        let sealed = self.stored_range(key, physical.clone(), &ctx).await?;
        if !scan_window_complete(sealed.len(), bytes) { return Ok(None); }
        Ok(Some(ScanWindow { header, physical_start: physical.start, sealed, _scratch: scratch }))
    }

    async fn coalesced_scan_window(&self, read: &ScanRead) -> Result<Option<ScanWindow>> {
        let key = &read.key;
        let eligible = scan_window_eligible(self.keeps_scan_ranges(key), read.ranges.len(), sealed_family(key)?, PageView::parse(key)?.is_some());
        let (true, Some(window)) = (eligible, contiguous_scan_span(&read.ranges, read.length)) else { return Ok(None); };
        self.read_coalesced_window(read, window).await
    }
}

struct ScanWindow {
    header: UnitHeader,
    physical_start: u64,
    sealed: Bytes,
    _scratch: Arc<rtdb_budget::memory::MemoryReservation>,
}

impl ScanWindow {
    async fn open(&self, store: &UnitStore, key: &ObjectKey, range: Range<u64>) -> Result<(Bytes, RangeLease)> {
        let chunks = self.header.covering(key, &range)?;
        let physical = self.header.physical(&chunks);
        let start = (physical.start - self.physical_start) as usize;
        let end = (physical.end - self.physical_start) as usize;
        let sealed = self.sealed.get(start..end)
            .ok_or_else(|| Error::Task(format!("a scan range of {key} is outside its window")))?;
        let (keyring, lease) = store.range_lease(key, self.header.seal).await?;
        unit::open_range(unit::Opening::Cached(&keyring, &lease), key, &self.header, range, sealed).map(|bytes| (bytes, lease))
    }
}


fn corrupt_length(key: &ObjectKey) -> Error {
    Error::CorruptUnit { key: key.to_string(), reason: "The unit's length differs from its header's".into() }
}

fn open_remaining_chunk(
    header: &UnitHeader, keyring: &Keyring, lease: &RangeLease, key: &ObjectKey, chunk: usize, sealed: &[u8],
) -> Result<()> {
    let chunks = chunk..chunk + 1;
    let physical = header.physical(&chunks);
    let start = usize::try_from(physical.start).map_err(|_| corrupt_length(key))?;
    let end = usize::try_from(physical.end).map_err(|_| corrupt_length(key))?;
    let bytes = sealed.get(start..end).ok_or_else(|| corrupt_length(key))?;
    let opened = header.open_chunks(unit::Opening::Cached(keyring, lease), key, chunks, bytes);
    let punctured = matches!(&opened, Err(Error::KeyPunctured { .. }));
    if chunk_open_continues(opened.is_ok(), punctured) { Ok(()) } else { opened.map(drop) }
}

fn put_space_of(space: FamilySpace) -> PutSpace {
    match space {
        FamilySpace::Immutable => PutSpace::Immutable,
        FamilySpace::Register => PutSpace::Register,
        FamilySpace::Unit | FamilySpace::Lease => PutSpace::UnitOrLease,
    }
}

fn contiguous_scan_span(ranges: &[ScanRange], length: u64) -> Option<Range<u64>> {
    let [first, .., last] = ranges else { return None };
    let valid = ranges.iter().all(|e| scan_range_valid(e.range.start, e.range.end, length));
    let contiguous = ranges.iter().zip(ranges.iter().skip(1)).all(|(a, b)| scan_ranges_contiguous(a.range.end, b.range.start));
    step::scan_span(valid, contiguous, first.range.start..last.range.end)
}

fn verify_provider_read(key: &ObjectKey, read: ObjectRead<'_>, bytes: Bytes) -> Result<Bytes> {
    let (kind, digest_ok, expected_len) = match read {
        ObjectRead::Expecting(expected) => (ReadVerifyKind::Digest, sha256(&bytes) == *expected, 0),
        ObjectRead::Sealed(expected) => (ReadVerifyKind::Digest, sha256(&bytes) == expected.sha256, 0),
        ObjectRead::FreshExact(length) => (ReadVerifyKind::ExactLength, true, length),
        ObjectRead::Fresh | ObjectRead::Whole | ObjectRead::Range(_) => (ReadVerifyKind::None, true, 0),
    };
    let outcome = verify_read_outcome(kind, digest_ok, bytes.len(), expected_len);
    provider_bytes(key, bytes, expected_len, outcome)
}

fn provider_bytes(key: &ObjectKey, bytes: Bytes, expected_len: usize, outcome: ReadVerifyOutcome) -> Result<Bytes> {
    match outcome {
        ReadVerifyOutcome::Ok => Ok(bytes),
        ReadVerifyOutcome::DigestMismatch => Err(digest_mismatch(key)),
        ReadVerifyOutcome::LengthMismatch => Err(Error::CorruptUnit {
            key: key.to_string(),
            reason: format!("expected {expected_len} bytes, got {}", bytes.len()),
        }),
    }
}

/// The range that a read of a view of `length` bytes names, all of it by default, and how many bytes that is.
fn composed_range(base: &ObjectKey, range: Option<Range<u64>>, length: u64) -> Result<(Range<u64>, usize)> {
    let range = range.unwrap_or(0..length);
    let invalid = || Error::InvalidRange { key: base.to_string(), start: range.start, end: range.end, length };
    if !valid_byte_range(range.start, range.end, length) { return Err(invalid()); }
    let most = usize::try_from(range.end - range.start).map_err(|_| invalid())?;
    Ok((range, most))
}

/// The page of `header` that holds byte `offset` of its plaintext.
fn page_at(header: &UnitHeader, key: &ObjectKey, offset: u64) -> Result<u32> {
    let pages = header.page_count();
    let page = cut::try_partition_places(0, pages as usize, |page| {
        page_range(header, key, page as u32).map(|range| range.end <= offset)
    })? as u32;
    if page == pages {
        return Err(Error::InvalidRange { key: key.to_string(), start: offset, end: offset.saturating_add(1), length: header.plaintext_length() });
    }
    Ok(page)
}

fn page_range(header: &UnitHeader, key: &ObjectKey, page: u32) -> Result<Range<u64>> {
    header.page_range(page).ok_or_else(|| Error::CorruptUnit { key: key.to_string(), reason: format!("no page {page}") })
}

#[derive(Clone, Copy)]
enum ByteSource<'a> {
    Direct(&'a ProviderBackend, &'a ReadContextSource),
    Cached(&'a UnitStore),
}

impl ByteSource<'_> {
    async fn read_whole(self, key: &ObjectKey) -> Result<Bytes> {
        match self {
            Self::Direct(store, ctx) => store.read_object(key, ObjectRead::Whole, &ctx.current()).await,
            Self::Cached(store) => {
                if let Some(hit) = store.nvme_whole(key).await { return Ok(hit); }
                let ctx = store.read_ctx.current();
                let bytes = match store.tiers(key) {
                    Some(tiers) => tiers.read_whole(key, &ctx).await?,
                    None => store.inner.read_object(key, ObjectRead::Whole, &ctx).await?,
                };
                store.keep_sealed(key, &bytes);
                Ok(bytes)
            }
        }
    }

    async fn read_range(self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
        match self {
            Self::Direct(store, ctx) => store.read_object(key, ObjectRead::Range(range), &ctx.current()).await,
            Self::Cached(store) => store.stored_range(key, range, &store.read_ctx.current()).await,
        }
    }
}

/// Private backend holding the provider's disjoint spaces once `UnitStore::open_provider` consumes
/// `OpenedProvider`. Only `UnitStore::store(SealedUnit)` writes to `units`, and only
/// [`crate::ephemeral::EphemeralCustody`] writes to `leases`.
pub(crate) struct ProviderBackend {
    retry_sequence: std::sync::atomic::AtomicU64,
    units: rtdb_blob::UnitSpace,
    immutable: rtdb_blob::ImmutableSpace,
    registers: rtdb_blob::RegisterSpace,
    pub(crate) leases: rtdb_blob::LeaseSpace,
}

impl ProviderBackend {
    async fn put_sealed(&self, key: &ObjectKey, bytes: Bytes) -> Result<()> {
        let _ = self.units.publish(key, bytes).await?;
        Ok(())
    }

    pub(crate) async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<StoredObject> {
        match KeyFamily::of(key)?.space() {
            FamilySpace::Unit => {
                let meta = self.units.head(key, ctx).await?;
                Ok(StoredObject { key: meta.key, size: meta.size })
            }
            FamilySpace::Immutable => {
                let meta = self.immutable.head(key, ctx).await?;
                Ok(StoredObject { key: meta.key, size: meta.size })
            }
            FamilySpace::Register => {
                let (bytes, _) = self.registers.get_tagged(key, ctx).await?.ok_or_else(|| Error::MissingObject(key.to_string()))?;
                Ok(StoredObject { key: key.clone(), size: bytes.len() as u64 })
            }
            FamilySpace::Lease => {
                let meta = self.leases.head(key, ctx).await?;
                Ok(StoredObject { key: meta.key, size: meta.size })
            }
        }
    }

    pub(crate) async fn head_fresh(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<StoredObject> {
        self.head(key, ctx).await
    }

    async fn read_register(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> Result<Bytes> {
        let (all, _) = self.registers.get_tagged(key, ctx).await?.ok_or_else(|| Error::MissingObject(key.to_string()))?;
        let Some(r) = range else { return Ok(all); };
        let invalid = || Error::InvalidRange { key: key.to_string(), start: r.start, end: r.end, length: all.len() as u64 };
        let start = usize::try_from(r.start).map_err(|_| invalid())?;
        let end = usize::try_from(r.end).map_err(|_| invalid())?;
        if !valid_register_slice(start, end, all.len()) { return Err(invalid()); }
        Ok(all.slice(start..end))
    }

    pub(crate) async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>, ctx: &ReadContext) -> Result<Bytes> {
        let range = match &read { ObjectRead::Range(r) => Some(r.clone()), _ => None };
        let bytes = match KeyFamily::of(key)?.space() {
            FamilySpace::Unit => self.units.read(key, range, ctx).await?,
            FamilySpace::Immutable => self.immutable.read(key, range, ctx).await?,
            FamilySpace::Lease => self.leases.read(key, range, ctx).await?,
            FamilySpace::Register => self.read_register(key, range, ctx).await?,
        };
        verify_provider_read(key, read, bytes)
    }

    pub(crate) async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, Tag)>> {
        match KeyFamily::of(key)?.space() {
            FamilySpace::Unit | FamilySpace::Lease => Err(Error::InvalidKey(key.to_string())),
            FamilySpace::Register => self.registers.get_tagged(key, ctx).await,
            FamilySpace::Immutable => self.immutable.get_tagged(key, ctx).await,
        }
    }

    async fn list_all_spaces(&self, ctx: &ReadContext) -> Result<Vec<rtdb_blob::BlobMeta>> {
        let mut entries = self.units.list_all(None, ctx).await?;
        entries.extend(self.immutable.list_all(None, ctx).await?);
        entries.extend(self.registers.list_all(None, ctx).await?);
        entries.extend(self.leases.list_all(None, ctx).await?);
        Ok(entries)
    }

    async fn list_directory_space(&self, space: FamilySpace, directory: &ObjectKey, ctx: &ReadContext) -> Result<Vec<rtdb_blob::BlobMeta>> {
        match space {
            FamilySpace::Unit => self.units.list_all(Some(directory), ctx).await,
            FamilySpace::Immutable => self.immutable.list_all(Some(directory), ctx).await,
            FamilySpace::Register => self.registers.list_all(Some(directory), ctx).await,
            FamilySpace::Lease => self.leases.list_all(Some(directory), ctx).await,
        }
    }

    async fn list(&self, directory: Option<&ObjectKey>, ctx: &ReadContext) -> Result<Vec<StoredObject>> {
        let space = directory.and_then(KeyFamily::directory_space);
        let entries = match (list_dispatch(directory.is_some(), space.is_some()), directory, space) {
            (ListDispatch::AllSpaces, _, _) => self.list_all_spaces(ctx).await?,
            (ListDispatch::OneSpace, Some(dir), Some(space)) => self.list_directory_space(space, dir, ctx).await?,
            _ => return Ok(Vec::new()),
        };
        let mut listed: Vec<_> = entries.into_iter().map(|meta| StoredObject { key: meta.key, size: meta.size }).collect();
        self.append_manifest(directory, ctx, &mut listed).await?;
        Ok(listed)
    }

    async fn append_manifest(&self, directory: Option<&ObjectKey>, ctx: &ReadContext, listed: &mut Vec<StoredObject>) -> Result<()> {
        let manifest = directory.map(KeyFamily::archive_manifest_in).transpose()?.flatten();
        if list_appends_manifest(directory.is_some(), manifest.is_some()) && let Some(manifest) = manifest {
            listed.extend(found(self.head(&manifest, ctx).await)?);
        }
        Ok(())
    }

    pub(crate) async fn list_page(
        &self,
        directory: &ObjectKey,
        after: Option<&rtdb_blob::ListContinuation>,
        limit: usize,
        ctx: &ReadContext,
    ) -> Result<rtdb_blob::ListPage> {
        let Some(space) = KeyFamily::directory_space(directory) else { return Ok(rtdb_blob::ListPage { entries: Vec::new(), next: None }) };
        let page = self.directory_page(space, directory, after, limit, ctx).await?;
        if !step::listing_valid(page.entries.len(), limit, page.next.as_ref().map(|next| Some(next) == after)) {
            return Err(Error::InvalidInventory { key: directory.to_string() });
        }
        Ok(page)
    }

    async fn directory_page(&self, space: FamilySpace, directory: &ObjectKey, after: Option<&rtdb_blob::ListContinuation>,
        limit: usize, ctx: &ReadContext) -> Result<rtdb_blob::ListPage> {
        match space {
            FamilySpace::Unit => self.units.list_page(Some(directory), after, limit, ctx).await,
            FamilySpace::Immutable => self.immutable.list_page(Some(directory), after, limit, ctx).await,
            FamilySpace::Register => self.registers.list_page(Some(directory), after, limit, ctx).await,
            FamilySpace::Lease => self.leases.list_page(Some(directory), after, limit, ctx).await,
        }
    }
}

/// Read-only `BlobStore` adapter over the provider backend for attaching `ReadTiers` without leaking `UnitSpace`.
struct UnitInnerBlob(Arc<ProviderBackend>);

#[async_trait]
impl rtdb_blob::BlobStore for UnitInnerBlob {
    fn namespace(&self) -> &rtdb_blob::NamespaceId {
        static NS: std::sync::OnceLock<rtdb_blob::NamespaceId> = std::sync::OnceLock::new();
        NS.get_or_init(|| rtdb_blob::NamespaceId::from_probe("unit-store-read-tiers"))
    }

    async fn create(&self, _key: &ObjectKey, _bytes: Bytes) -> Result<rtdb_blob::CreateOutcome> {
        Err(Error::Unsupported("read-tiers adapter is read-only".into()))
    }

    async fn replace(&self, _key: &ObjectKey, _tag: &rtdb_blob::Tag, _bytes: Bytes) -> Result<rtdb_blob::ReplaceOutcome> {
        Err(Error::Unsupported("read-tiers adapter is read-only".into()))
    }

    async fn delete_tagged(&self, _key: &ObjectKey, _tag: &rtdb_blob::Tag) -> Result<rtdb_blob::DeleteOutcome> {
        Err(Error::Unsupported("read-tiers adapter is read-only".into()))
    }

    async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> Result<Bytes> {
        match range {
            Some(r) => self.0.read_object(key, ObjectRead::Range(r), ctx).await,
            None => self.0.read_object(key, ObjectRead::Whole, ctx).await,
        }
    }

    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<rtdb_blob::BlobMeta> {
        let obj = self.0.head(key, ctx).await?;
        Ok(rtdb_blob::BlobMeta {
            key: obj.key,
            size: obj.size,
            tag: rtdb_blob::Tag(String::new()),
            sha256: None,
            version: None,
        })
    }

    async fn get_tagged(&self, _key: &ObjectKey, _ctx: &ReadContext) -> Result<Option<(Bytes, rtdb_blob::Tag)>> {
        Err(Error::Unsupported("read-tiers adapter is read-only".into()))
    }

    async fn list_page(
        &self,
        _prefix: Option<&ObjectKey>,
        _continuation: Option<&rtdb_blob::ListContinuation>,
        _limit: usize,
        _ctx: &ReadContext,
    ) -> Result<rtdb_blob::ListPage> {
        Err(Error::Unsupported("read-tiers adapter is read-only".into()))
    }

    async fn stage(&self, _key: &ObjectKey, _payload: rtdb_blob::StagePayload) -> Result<rtdb_blob::UploadToken> {
        Err(Error::Unsupported("read-tiers adapter is read-only".into()))
    }

    async fn complete(&self, _token: &rtdb_blob::UploadToken) -> Result<rtdb_blob::CreateOutcome> {
        Err(Error::Unsupported("read-tiers adapter is read-only".into()))
    }

    async fn abort(&self, _token: &rtdb_blob::UploadToken) -> Result<rtdb_blob::AbortOutcome> {
        Err(Error::Unsupported("read-tiers adapter is read-only".into()))
    }

    async fn completed(&self, _token: &rtdb_blob::UploadToken) -> Result<Option<rtdb_blob::BlobMeta>> {
        Err(Error::Unsupported("read-tiers adapter is read-only".into()))
    }
    /// It answers no tagged read.
    fn certifies_tagged_absence(&self) -> bool { false }
}

#[cfg(test)]
mod tests {
    mod nvme_tests;

    use crate::publication::UploadTag;
    use rtdb_budget::memory::MemoryBudget;

    use rtdb_keys::names::LineageId;

    use super::*;
    use rtdb_blob::{BlobStore as _, memory::MemoryBlobStore};
    use rtdb_keys::memory::{ManualLeaseClock, memory_keyrings};

    #[test]
    fn page_reads_use_the_opening_runtime_when_available() {
        let clock = Arc::new(1);
        let bound = Arc::new(2);
        assert!(Arc::ptr_eq(page_executor(Some(&bound), &clock), &bound));
        assert!(Arc::ptr_eq(page_executor(None, &clock), &clock));
    }

    #[tokio::test(start_paused = true)]
    async fn a_page_read_submitted_off_runtime_runs_until_its_owner_drops() {
        let store = std::thread::scope(|scope| scope.spawn(crate::memory::units).join().unwrap());
        let reads = store.page_reads();
        let clock = Arc::clone(&reads.executor);
        let (started, running) = tokio::sync::oneshot::channel();
        let (mut release, wait) = tokio::sync::oneshot::channel::<()>();
        std::thread::scope(|scope| {
            scope.spawn(|| reads.start(async move {
                started.send(std::thread::current().id()).unwrap();
                wait.await.unwrap();
            }));
        });
        let thread = bijection_effects::within(clock.as_ref(), Duration::from_secs(1), running).await.unwrap().unwrap();
        assert_eq!(thread, std::thread::current().id());
        assert!(!release.is_closed());
        drop(reads);
        assert!(bijection_effects::within(clock.as_ref(), Duration::from_secs(1), release.closed()).await.is_some());
    }

    #[test]
    fn a_refused_page_read_releases_its_answer_without_running() {
        let reads = crate::memory::units().page_reads();
        let (answer, mut received) = tokio::sync::oneshot::channel();
        reads.start(async move { answer.send(()).unwrap(); });
        assert_eq!(received.try_recv(), Err(tokio::sync::oneshot::error::TryRecvError::Closed));
    }

    const LINEAGE: LineageId = LineageId([6; 16]);

    #[test]
    fn only_a_missing_object_reads_as_none() {
        assert_eq!(found(Ok(3)).unwrap(), Some(3));
        assert_eq!(found::<u8>(Err(Error::MissingObject("a".into()))).unwrap(), None);
        assert!(matches!(found::<u8>(Err(Error::ReadQueueFull)), Err(Error::ReadQueueFull)));
    }

    #[test]
    fn a_unit_name_is_made_only_of_a_sealed_familys_key() {
        for unit in ["~objects/a/0", "catalog/a", "data/d/erase-ledger/a", "data/d/patches/a"] {
            let key = ObjectKey::new(unit).unwrap();
            assert_eq!(UnitName::of(&key).unwrap().map(|name| name.key().clone()), Some(key));
        }
        for plaintext in ["collection/roots/a", "collection/claims/a", "collection/tombstone/a", "lineage/a", "~rtdb-v1/a"] {
            assert_eq!(UnitName::of(&ObjectKey::new(plaintext).unwrap()).unwrap(), None, "{plaintext}");
        }
        assert!(matches!(UnitName::of(&ObjectKey::new("elsewhere/a").unwrap()), Err(Error::UnsealedKeyFamily { .. })));
        assert!(matches!(UnitName::new(ObjectKey::new("collection/a").unwrap()), Err(Error::InvalidKey(_))));
    }

    fn name(key: &ObjectKey) -> UnitName { UnitName::new(key.clone()).unwrap() }

    /// The provider leaf under a store opened at the storage root, addressed by the domain-relative key of an object
    /// in the space its family lives in.
    struct Raw(Arc<MemoryBlobStore>);

    impl Raw {
        fn at(key: &ObjectKey) -> ObjectKey {
            let space = KeyFamily::of(key).map_or(FamilySpace::Unit, KeyFamily::space);
            ObjectKey::new(space.prefix()).unwrap().join(key).unwrap()
        }

        async fn read_object(&self, key: &ObjectKey, _: ObjectRead<'_>) -> Result<Bytes> {
            self.0.read(&Self::at(key), None, &ReadContext::foreground()).await
        }

        async fn delete(&self, key: &ObjectKey) -> Result<()> {
            let at = Self::at(key);
            if let Some((_, tag)) = self.0.get_tagged(&at, &ReadContext::foreground()).await? {
                self.0.delete_tagged(&at, &tag).await?;
            }
            Ok(())
        }

        async fn put(&self, key: &ObjectKey, bytes: Bytes) -> Result<()> {
            match self.0.create(&Self::at(key), bytes).await? {
                rtdb_blob::CreateOutcome::Created(_) => Ok(()),
                rtdb_blob::CreateOutcome::Occupied => Err(Error::ConflictingObject(key.to_string())),
            }
        }

        async fn overwrite(&self, key: &ObjectKey, bytes: Bytes) {
            self.delete(key).await.unwrap();
            self.put(key, bytes).await.unwrap();
        }

        /// Every object the leaf holds, named by its domain-relative key.
        async fn list(&self, _: Option<&ObjectKey>) -> Result<Vec<StoredObject>> {
            let entries = rtdb_blob::list_all(&*self.0, None, rtdb_blob::DEFAULT_LIST_PAGE_LIMIT, &ReadContext::foreground()).await?;
            Ok(entries.into_iter().map(|meta| {
                let (_, key) = meta.key.as_str().split_once('/').expect("every object lives in a space");
                StoredObject { key: ObjectKey::new(key).unwrap(), size: meta.size }
            }).collect())
        }
    }

    #[tokio::test]
    async fn refused_entropy_leaves_the_publication_unallocated() {
        use bijection_effects::{Entropy, EntropyFailed};
        struct Refuse;
        impl Entropy for Refuse {
            fn fill_bytes(&self, _: &mut [u8]) -> std::result::Result<(), EntropyFailed> { Err(EntropyFailed) }
        }
        let host = rtdb_effects::system::effects();
        let effects = rtdb_effects::Effects::new(host.monotonic().clone(), host.wall().clone(), Arc::new(Refuse), None);
        use rtdb_keys::keyrings::{LineageSecrets, PublicationKeyHome, key_runtime};
        let home = PublicationKeyHome::open(
            "test",
            rtdb_keys::memory::memory_bucket("primary"),
            rtdb_keys::memory::memory_bucket("replica"),
            key_runtime(&effects),
        ).await.unwrap();
        let kms = rtdb_keys::memory::memory_kms(&rtdb_keys::DataKey::new([7; 32]), effects.entropy().clone());
        let keys = Arc::new(UnitKeyrings::new(Arc::new(LineageSecrets::new(Arc::new(home), kms))));
        let (_, refusing) = open_at_root(keys.clone(), PlaintextTier::Off);
        assert!(refusing.object_allocator().is_err());
        let publication = PublicationKeys::new(keys.clone(), LINEAGE);
        assert!(publication.ring().is_err());
        assert!(publication.assign(&ObjectKey::new("~objects/a/0").unwrap()).await.is_err());
        assert!(publication.ring().is_err());
    }

    #[test]
    fn publication_draws_replay_outside_the_executor_scope() {
        use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
        let draw = |seed| {
            let runtime = DeterministicEffects::new(Seed(seed), FaultPlan::empty()).unwrap();
            let effects = runtime.effects();
            let keys = rtdb_keys::memory::memory_keyrings_on(
                Arc::new(ManualLeaseClock::default()), rtdb_keys::keyrings::key_runtime(&effects),
            ).unwrap();
            let next = || PublicationKeys::new(keys.clone(), LINEAGE).ring().unwrap().keyring;
            (next(), next())
        };
        let pair = draw(47);
        assert_ne!(pair.0, pair.1);
        assert_eq!(pair, draw(47));
        assert_ne!(pair, draw(48));
    }

    #[test]
    fn retries_share_one_open_and_never_advance_the_lease_clock() {
        use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
        let runtime = DeterministicEffects::new(Seed(47), FaultPlan::empty()).unwrap();
        let effects = runtime.effects();
        runtime.block_on(async {
            let lease = Arc::new(ManualLeaseClock::default());
            let keys = rtdb_keys::memory::memory_keyrings_on(lease, rtdb_keys::keyrings::key_runtime(&effects)).unwrap();
            let (_, store) = open_at_root(keys.clone(), PlaintextTier::Off);
            let (_, other) = open_at_root(keys.clone(), PlaintextTier::Off);
            let mut first = store.cas_backoff();
            let _second = store.clone().cas_backoff();
            assert_eq!(store.inner.retry_sequence.load(std::sync::atomic::Ordering::Relaxed), 2);
            assert_eq!(other.inner.retry_sequence.load(std::sync::atomic::Ordering::Relaxed), 0);
            let leased_at = keys.clock().now();
            let start = effects.monotonic().now();
            first.wait().await;
            assert_eq!(effects.monotonic().now(), start);
            first.wait().await;
            assert!(effects.monotonic().now() > start);
            assert_eq!(keys.clock().now(), leased_at);
        });
    }

    async fn store() -> (Raw, UnitStore, Arc<ManualLeaseClock>) {
        let clock = Arc::new(ManualLeaseClock::default());
        let keys = memory_keyrings(clock.clone()).unwrap();
        let (raw, store) = open_at_root(keys, PlaintextTier::Off);
        (raw, store, clock)
    }

    /// A store opened over a fresh provider leaf at the storage root.
    fn open_at_root(keys: Arc<UnitKeyrings>, tier: PlaintextTier) -> (Raw, UnitStore) {
        let blob = MemoryBlobStore::new("ns-unit-store");
        let (opened, _) = blob.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &rtdb_unit_contract::StorageRoot::root()).unwrap();
        let (store, _) = UnitStore::open_provider(&std::env::temp_dir(), opened, keys, tier).unwrap();
        (Raw(blob), store)
    }

    /// Punctures every page of `unit`'s object in the keyring that sealed it, from this node.
    async fn puncture(store: &UnitStore, raw: &Raw, unit: &ObjectKey) {
        let seal = UnitHeader::parse(unit, &raw.read_object(unit, ObjectRead::Whole).await.unwrap()).unwrap().seal;
        store.puncture_object(unit, seal).await.unwrap();
    }

    /// Punctures every page of `unit`'s object from another node, whose keyrings share this one's key home and clock.
    async fn puncture_elsewhere(store: &UnitStore, raw: &Raw, unit: &ObjectKey, clock: &Arc<ManualLeaseClock>) {
        let seal = UnitHeader::parse(unit, &raw.read_object(unit, ObjectRead::Whole).await.unwrap()).unwrap().seal;
        let elsewhere = UnitKeyrings::with_clock(Arc::clone(store.keys().lineages().unwrap()), clock.clone());
        elsewhere.puncture_object(unit, seal).await.unwrap();
    }

    /// A store opened over a provider leaf, with the leaf's raw bytes and its remaining disjoint spaces.
    async fn provider_store() -> (Arc<rtdb_blob::memory::MemoryBlobStore>, UnitStore, rtdb_blob::ProviderSpaces, rtdb_blob::RetirementHandle) {
        let blob = rtdb_blob::memory::MemoryBlobStore::new("ns-unit-store");
        let (opened, retirement) = blob.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &rtdb_unit_contract::StorageRoot::root()).unwrap();
        let keys = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
        let (store, spaces) = UnitStore::open_provider(&std::env::temp_dir(), opened, keys, PlaintextTier::Off).unwrap();
        (blob, store, spaces, retirement)
    }

    #[tokio::test]
    async fn a_sibling_provider_root_cannot_claim_a_checkpoint_page_for_this_mount() {
        use rtdb_storage_encoding::coord::WriterEpoch;
        let (raw, store, _, _) = provider_store().await;
        let root = rtdb_unit_contract::StorageRoot::prefixed(ObjectKey::new("other").unwrap());
        let (opened, _) = raw.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &root).unwrap();
        let (other, _) = UnitStore::open_provider(&std::env::temp_dir(), opened, Arc::clone(store.keys()), PlaintextTier::Off).unwrap();
        let database = uuid::Uuid::from_u128(17);
        let page = ObjectKey::new(format!("catalog/{}/page", database.simple())).unwrap();
        let publication = store.clone().confined_to(LINEAGE);
        let foreign = UploadTag::writer(Arc::new(other), database, WriterEpoch(1)).fresh_tracked();
        let (_, writer) = publication.publication(foreign.clone());
        let bytes = Bytes::from_static(b"checkpoint");
        assert!(matches!(writer.put_unit(&name(&page), &rtdb_storage_encoding::page_layout::FIXED, bytes.clone()).await,
            Err(Error::UntaggedUpload { .. })));
        assert!(foreign.claimed().unwrap().is_empty());
        assert!(matches!(store.head_fresh(&page).await, Err(Error::MissingObject(_))));

        let (opened, _) = raw.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &rtdb_unit_contract::StorageRoot::root()).unwrap();
        let (same, _) = UnitStore::open_provider(&std::env::temp_dir(), opened, Arc::clone(store.keys()), PlaintextTier::Off).unwrap();
        let tag = UploadTag::writer(Arc::new(same), database, WriterEpoch(1)).fresh_tracked();
        let (_, writer) = publication.publication(tag.clone());
        let stored = writer.put_unit(&name(&page), &rtdb_storage_encoding::page_layout::FIXED, bytes).await.unwrap();
        let claims = tag.claimed().unwrap();
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].object, page);
        assert_eq!(claims[0].ring, Some(stored.sealed.unwrap().seal.ring()));
    }

    /// Unrun.
    #[tokio::test]
    async fn a_renewed_job_claims_its_earlier_uploads_again_and_its_later_ones_once() {
        use rtdb_unit_contract::collection_kind::CollectionKind;
        use crate::publication::{claims::{ClaimName, Claimant}, lease::UploadLease};
        use rtdb_storage_encoding::coord::{Version, WriterEpoch};

        let (_, store, _, _) = provider_store().await;
        let database = uuid::Uuid::from_u128(17);
        let lease = UploadLease::until(10);
        let tag = UploadTag::writer_leased(Arc::new(store.clone()), database, WriterEpoch(1), 10).projected_at(Version(3)).under(&lease);
        let (_, writer) = store.clone().confined_to(LINEAGE).publication(tag);
        let page = |at: &str| ObjectKey::new(format!("catalog/{}/{at}", database.simple())).unwrap();
        writer.put_unit(&name(&page("first")), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"first")).await.unwrap();
        assert!(lease.renew(10).await.is_err(), "an end is never repeated or moved back");
        lease.renew(20).await.unwrap();
        writer.put_unit(&name(&page("second")), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"second")).await.unwrap();

        let prefix = CollectionKind::Claim.of(database).unwrap().into_key();
        let claims: Vec<_> = store.listing(&prefix).await.unwrap().iter().map(|listed| ClaimName::parse(&listed.key).unwrap()).collect();
        let ends = |object: ObjectKey| claims.iter().filter(|claim| claim.object == object).map(|claim| match claim.claimant {
            Claimant::WriterEpoch { epoch: WriterEpoch(1), projected: Version(3), expires } => expires,
            other => panic!("{other:?}"),
        }).collect::<std::collections::BTreeSet<_>>();
        assert_eq!(ends(page("first")), [10, 20].into());
        assert_eq!(ends(page("second")), [20].into());
        assert!(claims.iter().all(|claim| claim.ring == claims[0].ring && claim.ring.is_some()));
    }

    #[tokio::test]
    async fn the_first_admission_installs_a_positive_revision_in_its_own_mount() {
        use crate::retirement::RetirementProbe;
        let (raw, store, _, _) = provider_store().await;
        let key = ObjectKey::new("~objects/db/first").unwrap();
        store.admit_object(&key).await.unwrap();
        let other_root = rtdb_unit_contract::StorageRoot::prefixed(ObjectKey::new("other").unwrap());
        let (opened, _) = raw.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &other_root).unwrap();
        let (other, _) = UnitStore::open_provider(&std::env::temp_dir(), opened, Arc::clone(store.keys()), PlaintextTier::Off).unwrap();
        let old = RetirementProbe::begin(&store, &key).await.unwrap();
        assert!(old.close(&other).await.is_err());
        let sampled = RetirementProbe::begin(&store, &key).await.unwrap();
        store.admit_object(&key).await.unwrap();
        assert!(!sampled.close(&store).await.unwrap());
        assert!(RetirementProbe::begin(&store, &key).await.unwrap().close(&store).await.unwrap());
        other.admit_object(&key).await.unwrap();
    }

    #[tokio::test]
    async fn a_lost_reply_cannot_be_discharged_by_another_send() {
        use crate::retirement::RetirementProbe;
        let (_, store, _, _) = provider_store().await;
        let key = ObjectKey::new("data/d/erase-ledger/00000000000000000000000000000001/9").unwrap();
        let old = RetirementProbe::begin(&store, &key).await.unwrap();
        let (send, sent, reply) = crate::retirement::held_send();
        let mut unknown = std::pin::pin!(store.store_announced(&key, send));
        tokio::select! {
            _ = &mut unknown => panic!("the send has no reply yet"),
            reached = sent => reached.unwrap(),
        }
        assert!(!old.close(&store).await.unwrap());
        store.store_announced(&key, async { Ok(()) }).await.unwrap();
        let restart = store.clone();
        assert!(!RetirementProbe::begin(&restart, &key).await.unwrap().close(&restart).await.unwrap());
        reply.send(()).unwrap();
        unknown.await.unwrap();
        assert!(RetirementProbe::begin(&restart, &key).await.unwrap().close(&restart).await.unwrap());
        assert!(store.store_announced(&key, async { Ok(()) }).await.is_err());
    }

    fn opens_to(key: &ObjectKey, plaintext: &[u8]) -> Reached {
        Reached { key: key.clone(), recorded: Recorded::Opened(sha256(plaintext)) }
    }

    fn held(shipment: Shipment) {
        if let Shipment::Missing(error) = shipment { panic!("the recovery point misses the object: {error}") }
    }

    fn missing(shipment: Shipment) -> rtdb_value::error::Anomaly {
        match shipment {
            Shipment::Missing(error) => error,
            Shipment::Held => panic!("the recovery point counts the object as held"),
        }
    }

    #[derive(Clone, Default)]
    struct RecoveryBucket {
        name: Option<&'static str>,
        lose_reply: bool,
        copies: Arc<parking_lot::Mutex<std::collections::BTreeMap<ObjectKey, Bytes>>>,
        unavailable: Arc<std::sync::atomic::AtomicBool>,
    }

    impl RecoveryBucket {
        fn get(&self, key: &ObjectKey) -> Bytes { self.copies.lock()[key].clone() }

        fn check_available(&self, key: &ObjectKey) -> Result<()> {
            if self.unavailable.load(std::sync::atomic::Ordering::Relaxed) {
                return Err(Error::Remote { key: key.to_string(), message: "Recovery storage is unavailable".into() });
            }
            Ok(())
        }
    }

    #[async_trait]
    impl RecoveryCopies for RecoveryBucket {
        fn bucket_name(&self) -> &str { self.name.unwrap_or("history") }

        async fn ship(&self, key: &ObjectKey, sealed: Bytes) -> Result<()> {
            self.check_available(key)?;
            let mut copies = self.copies.lock();
            match copies.entry(key.clone()) {
                std::collections::btree_map::Entry::Vacant(slot) => { slot.insert(sealed); }
                std::collections::btree_map::Entry::Occupied(slot) if slot.get().is_empty() => return Err(Error::ErasedUnderView),
                std::collections::btree_map::Entry::Occupied(slot) if slot.get() != &sealed => return Err(Error::ConflictingObject(key.to_string())),
                std::collections::btree_map::Entry::Occupied(_) => {}
            }
            if self.lose_reply {
                return Err(Error::Remote { key: key.to_string(), message: "Recovery transfer reply lost".into() });
            }
            Ok(())
        }

        async fn read(&self, key: &ObjectKey) -> Result<Option<Bytes>> {
            self.check_available(key)?;
            match self.copies.lock().get(key) {
                Some(copy) if copy.is_empty() => Err(Error::ErasedUnderView),
                copy => Ok(copy.cloned()),
            }
        }

        async fn retire(&self, key: &ObjectKey) -> Result<()> {
            self.check_available(key)?;
            self.copies.lock().insert(key.clone(), Bytes::new());
            Ok(())
        }
    }

    #[tokio::test]
    async fn erase_closure_publication_and_retirement_wait_for_the_recovery_copy() {
        use std::sync::atomic::Ordering;

        let (_, store, _, retirement) = provider_store().await;
        let replica = RecoveryBucket::default();
        replica.unavailable.store(true, Ordering::Relaxed);
        let store = store.with_recovery_history(replica.clone());
        let key = ObjectKey::new("data/d/erase-ledger/00000000000000000000000000000001/0000000000000001").unwrap();
        store.untagged_publication(LINEAGE).put_unit(&name(&key), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"closure")).await.unwrap();

        assert!(matches!(store.publish_erase_closure([key.clone()]).await, Err(Error::Remote { .. })));
        replica.unavailable.store(false, Ordering::Relaxed);
        store.publish_erase_closure([key.clone()]).await.unwrap();
        let sealed = replica.get(&key);
        assert_eq!(&store.open_sealed(&key, &sealed).await.unwrap()[..], b"closure");

        let retirement = crate::retirement::ObjectRetirement::new(Arc::new(retirement));
        assert!(rtdb_unit_store::retirement::RetirementProbe::begin(&store, &key).await.unwrap().close(&store).await.unwrap());
        replica.unavailable.store(true, Ordering::Relaxed);
        assert!(retirement.retire(&store, &key).await.is_err());
        assert_eq!(replica.get(&key), sealed);
        assert_eq!(store.retirement_state(&key).await.unwrap(), crate::retirement::RetirementState::Owed);
        assert!(store.read_object(&key, ObjectRead::Whole).await.is_ok());

        replica.unavailable.store(false, Ordering::Relaxed);
        retirement.retire(&store, &key).await.unwrap();
        assert!(replica.get(&key).is_empty());
        assert!(matches!(store.read_object(&key, ObjectRead::Whole).await, Err(Error::MissingObject(_))));
        assert!(matches!(replica.ship(&key, sealed).await, Err(Error::ErasedUnderView)));
        replica.unavailable.store(true, Ordering::Relaxed);
        retirement.retire(&store, &key).await.unwrap();
        assert_eq!(store.retirement_state(&key).await.unwrap(), crate::retirement::RetirementState::Settled);
    }

    #[tokio::test]
    async fn lost_checkpoint_transfer_binds_retirement_to_the_original_bucket_across_reopen() {
        use crate::retirement::{ObjectRetirement, RetirementProbe};

        let (raw, local, _, handle) = provider_store().await;
        let history = RecoveryBucket { lose_reply: true, ..Default::default() };
        let writer = local.clone().with_recovery_history(history.clone());
        let key = ObjectKey::new("catalog/shared").unwrap();
        writer.untagged_publication(LINEAGE).put_unit(
            &name(&key), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"shared page"),
        ).await.unwrap();
        let page = opens_to(&key, b"shared page");
        let stale = RetirementProbe::begin(&local, &key).await.unwrap();
        assert!(writer.ship_recovery_object(&page).await.is_err());
        let copy = history.get(&key);
        assert!(!copy.is_empty());
        assert!(!stale.close(&local).await.unwrap());
        drop(writer);

        let (opened, _) = raw.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &rtdb_unit_contract::StorageRoot::root()).unwrap();
        let (reopened, _) = UnitStore::open_provider(&std::env::temp_dir(), opened, Arc::clone(local.keys()), PlaintextTier::Off).unwrap();
        let replacement = RecoveryBucket { name: Some("replacement"), ..Default::default() };
        let wrong = reopened.clone().with_recovery_history(replacement.clone());
        assert!(wrong.ship_recovery_object(&page).await.is_err());
        assert!(reopened.ship_recovery_object(&page).await.is_err());
        let original = reopened.clone().with_recovery_history(RecoveryBucket { lose_reply: false, ..history.clone() });
        held(original.ship_recovery_object(&page).await.unwrap());
        assert!(RetirementProbe::begin(&original, &key).await.unwrap().close(&original).await.unwrap());
        let retirement = ObjectRetirement::new(Arc::new(handle));
        for store in [&reopened, &wrong] {
            let refused = retirement.retire(store, &key).await.unwrap_err();
            assert_eq!(refused.context["bucket"], history.bucket_name());
            assert_eq!(refused.effect(), rtdb_value::error::OutcomeEffect::NotApplied);
        }
        assert!(replacement.copies.lock().is_empty());
        assert_eq!(history.get(&key), copy);
        assert!(original.ship_recovery_object(&page).await.is_err());
        retirement.retire(&original, &key).await.unwrap();
        assert!(history.get(&key).is_empty());
        assert!(matches!(original.head_fresh(&key).await, Err(Error::MissingObject(_))));
        for store in [&reopened, &wrong] {
            retirement.retire(store, &key).await.unwrap();
            assert!(store.register_transfer(&key, history.bucket_name()).await.is_err());
            assert!(store.store_announced(&key, async { Ok(()) }).await.is_err());
        }
        assert!(replacement.copies.lock().is_empty());
    }

    #[tokio::test]
    async fn local_close_does_not_authorize_an_identical_object_on_a_new_mount() {
        let (_, local, _, handle) = provider_store().await;
        let history = RecoveryBucket::default();
        let key = ObjectKey::new("db/00000000-0000-0000-0000-000000000001/roots/1").unwrap();
        let bytes = Bytes::from_static(b"same root");
        local.put(&key, bytes.clone()).await.unwrap();
        history.ship(&key, bytes.clone()).await.unwrap();
        assert!(crate::retirement::RetirementProbe::begin(&local, &key).await.unwrap().close(&local).await.unwrap());
        let mounted = local.with_recovery_history(history.clone());
        let retirement = crate::retirement::ObjectRetirement::new(Arc::new(handle));
        retirement.retire(&mounted, &key).await.unwrap();
        assert_eq!(history.get(&key), bytes);
        assert!(mounted.register_transfer(&key, history.bucket_name()).await.is_err());
    }

    #[tokio::test]
    async fn abandoned_registration_still_fences_a_delayed_ship_after_close() {
        let (_, local, _, handle) = provider_store().await;
        let history = RecoveryBucket::default();
        let key = ObjectKey::new("db/00000000-0000-0000-0000-000000000001/roots/1").unwrap();
        local.put(&key, Bytes::from_static(b"root")).await.unwrap();
        local.register_transfer(&key, history.bucket_name()).await.unwrap();
        let retirement = crate::retirement::ObjectRetirement::new(Arc::new(handle));
        assert!(crate::retirement::RetirementProbe::begin(&local, &key).await.unwrap().close(&local).await.unwrap());
        assert!(retirement.retire(&local, &key).await.is_err());
        let mounted = local.with_recovery_history(history.clone());
        retirement.retire(&mounted, &key).await.unwrap();
        assert!(matches!(history.ship(&key, Bytes::from_static(b"root")).await, Err(Error::ErasedUnderView)));
    }

    #[tokio::test]
    async fn root_creation_invalidates_a_probe_and_cannot_reopen_after_retirement() {
        use crate::retirement::{ObjectRetirement, RetirementProbe};
        let (raw, store, _, handle) = provider_store().await;
        let key = ObjectKey::new("db/00000000-0000-0000-0000-000000000001/roots/2").unwrap();
        let body = Bytes::from_static(b"unpublished");
        let probe = RetirementProbe::begin(&store, &key).await.unwrap();
        store.put(&key, body.clone()).await.unwrap();
        assert!(!probe.close(&store).await.unwrap());
        let retirement = ObjectRetirement::new(Arc::new(handle));
        assert!(retirement.retire(&store, &key).await.is_err());
        assert_eq!(store.read_fresh(&key).await.unwrap(), body);
        assert!(RetirementProbe::begin(&store, &key).await.unwrap().close(&store).await.unwrap());
        retirement.retire(&store, &key).await.unwrap();
        let (opened, _) = raw.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &rtdb_unit_contract::StorageRoot::root()).unwrap();
        let (reopened, _) = UnitStore::open_provider(&std::env::temp_dir(), opened, Arc::clone(store.keys()), PlaintextTier::Off).unwrap();
        assert!(reopened.put(&key, body.clone()).await.is_err());
        assert!(reopened.create(&key, body.clone()).await.is_err());
        assert!(matches!(reopened.head_fresh(&key).await, Err(Error::MissingObject(_))));

        // A provider that stores a late create cannot turn it into authority, and the next retirement deletes it.
        reopened.inner.immutable.create(&key, body.clone()).await.unwrap();
        assert!(reopened.name_is_closed(&key).await.unwrap());
        retirement.retire(&reopened, &key).await.unwrap();
        assert!(matches!(reopened.head_fresh(&key).await, Err(Error::MissingObject(_))));
    }

    #[tokio::test]
    async fn an_unanswered_root_create_holds_no_name_and_its_late_object_goes_again() {
        use crate::retirement::ObjectRetirement;
        let (_, store, _, handle) = provider_store().await;
        let key = ObjectKey::new("db/00000000-0000-0000-0000-000000000001/roots/3").unwrap();
        let body = Bytes::from_static(b"root");
        let lost = store.store_announced(&key, async {
            store.inner.immutable.create(&key, body.clone()).await?;
            Err::<(), _>(Error::Remote { key: key.to_string(), message: "lost reply".into() })
        }).await.unwrap_err();
        assert!(lost.is_unknown_write());
        store.put(&key, body.clone()).await.unwrap();
        assert!(!store.name_is_closed(&key).await.unwrap());
        let retirement = ObjectRetirement::new(Arc::new(handle));
        assert!(crate::retirement::RetirementProbe::begin(&store, &key).await.unwrap().close(&store).await.unwrap());
        retirement.retire(&store, &key).await.unwrap();
        store.inner.immutable.create(&key, body).await.unwrap();
        assert!(store.name_is_closed(&key).await.unwrap(), "no reader takes the late object");
        retirement.retire(&store, &key).await.unwrap();
        assert!(matches!(store.head_fresh(&key).await, Err(Error::MissingObject(_))));
    }

    #[tokio::test]
    async fn root_transfer_closes_before_source_deletion_even_without_a_sealed_unit() {
        let (_, local, _, handle) = provider_store().await;
        let history = RecoveryBucket::default();
        let store = local.clone().with_recovery_history(history.clone());
        let key = ObjectKey::new("db/00000000-0000-0000-0000-000000000001/roots/1").unwrap();
        store.put(&key, Bytes::from_static(b"root")).await.unwrap();
        let root = Reached { key: key.clone(), recorded: Recorded::Stored(sha256(b"root")) };
        held(store.ship_recovery_object(&root).await.unwrap());
        let retirement = crate::retirement::ObjectRetirement::new(Arc::new(handle));
        assert!(crate::retirement::RetirementProbe::begin(&local, &key).await.unwrap().close(&local).await.unwrap());
        assert!(retirement.retire(&local, &key).await.is_err());
        assert_eq!(&history.get(&key)[..], b"root");
        assert!(store.ship_recovery_object(&root).await.is_err());
        retirement.retire(&store, &key).await.unwrap();
        assert!(history.get(&key).is_empty());
    }

    #[tokio::test]
    async fn an_announced_root_may_stand_until_it_is_withdrawn_and_its_late_shipment_is_refused() {
        let (_, local, _, _) = provider_store().await;
        let history = RecoveryBucket::default();
        let store = local.with_recovery_history(history.clone());
        let key = ObjectKey::new("db/00000000-0000-0000-0000-000000000001/roots/1").unwrap();
        store.put(&key, Bytes::from_static(b"root")).await.unwrap();
        assert!(!store.recovery_point_may_stand(&key).await.unwrap(), "nobody announced a shipment");
        store.announce_recovery_point(&key).await.unwrap();
        assert!(history.copies.lock().is_empty());
        assert!(store.recovery_point_may_stand(&key).await.unwrap());

        store.withdraw_recovery_point(&key).await.unwrap();
        assert!(!store.recovery_point_may_stand(&key).await.unwrap());
        let root = Reached { key: key.clone(), recorded: Recorded::Stored(sha256(b"root")) };
        assert!(matches!(store.ship_recovery_object(&root).await, Err(Error::ErasedUnderView)));
        assert!(history.get(&key).is_empty());
        assert!(matches!(store.announce_recovery_point(&ObjectKey::new("catalog/a").unwrap()).await, Err(Error::InvalidKey(_))));
    }

    #[tokio::test]
    async fn checkpoint_dependencies_ship_with_their_original_seal() {
        let (raw, store, _) = store().await;
        let replica = RecoveryBucket::default();
        let store = store.with_recovery_history(replica.clone());
        let key = ObjectKey::new("catalog/a").unwrap();
        store.untagged_publication(LINEAGE).put_unit(&name(&key), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"page")).await.unwrap();

        held(store.ship_recovery_object(&opens_to(&key, b"page")).await.unwrap());
        let recovered = replica.get(&key);
        assert_eq!(recovered, raw.read_object(&key, ObjectRead::Whole).await.unwrap());
        assert_ne!(recovered, Bytes::from_static(b"page"));
        assert!(matches!(store.ship_recovery_object(&opens_to(&ObjectKey::new("collection/roots/a").unwrap(), b"")).await, Err(Error::InvalidKey(_))));
    }

    #[tokio::test]
    async fn damaged_bytes_are_never_shipped_and_the_point_is_told_what_it_misses() {
        let (raw, store, _) = store().await;
        let recorder = Arc::new(rtdb_observe::recording::IncidentRecorder::default());
        let replica = RecoveryBucket::default();
        let store = store.with_damage_told_to(recorder.clone()).with_recovery_history(replica.clone());
        let key = ObjectKey::new("~objects/a/1").unwrap();
        let stored = store.untagged_publication(LINEAGE).put_unit(&name(&key), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"rows")).await.unwrap();
        let whole = raw.read_object(&key, ObjectRead::Whole).await.unwrap();
        let mut damaged = whole.to_vec();
        *damaged.last_mut().unwrap() ^= 1;
        let object = |recorded| Reached { key: key.clone(), recorded };
        let records = [Recorded::Stored(stored.sha256), Recorded::Opened(sha256(b"rows")), Recorded::OpenedUntilErased(sha256(b"rows")), Recorded::SealAlone];

        raw.overwrite(&key, damaged.into()).await;
        for recorded in records {
            let lost = missing(store.ship_recovery_object(&object(recorded)).await.unwrap());
            assert_eq!((lost.code, &lost.context["key"]), (rtdb_unit_contract::error::CORRUPT_UNIT, &serde_json::json!(key.to_string())));
        }
        assert!(replica.copies.lock().is_empty());
        assert_eq!(recorder.count(crate::damaged::OBJECT_DAMAGED_TOTAL), 1, "one object is told once");

        raw.overwrite(&key, whole.clone()).await;
        for recorded in records { held(store.ship_recovery_object(&object(recorded)).await.unwrap()); }
        assert_eq!(replica.get(&key), whole);
        let other = missing(store.ship_recovery_object(&object(Recorded::Stored([0; 32]))).await.unwrap());
        assert_eq!(other.code, rtdb_unit_contract::error::CORRUPT_UNIT, "whole bytes are not those of another record");
    }

    #[tokio::test]
    async fn a_whole_copy_holds_a_damaged_object_and_a_damaged_copy_is_told() {
        let (raw, store, _) = store().await;
        let recorder = Arc::new(rtdb_observe::recording::IncidentRecorder::default());
        let replica = RecoveryBucket::default();
        let store = store.with_damage_told_to(recorder.clone()).with_recovery_history(replica.clone());
        let key = ObjectKey::new("~objects/a/1").unwrap();
        let stored = store.untagged_publication(LINEAGE).put_unit(&name(&key), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"rows")).await.unwrap();
        let object = Reached { key: key.clone(), recorded: Recorded::Stored(stored.sha256) };
        held(store.ship_recovery_object(&object).await.unwrap());
        let whole = replica.get(&key);

        replica.copies.lock().insert(key.clone(), Bytes::from_static(b"damaged copy"));
        let differs = missing(store.ship_recovery_object(&object).await.unwrap());
        assert_eq!((differs.code, &differs.context["key"]), (rtdb_unit_contract::errors::RECOVERY_COPY_DIFFERS, &serde_json::json!(key.to_string())));
        assert_eq!(&replica.get(&key)[..], b"damaged copy", "the name takes no other bytes");
        raw.overwrite(&key, Bytes::from_static(b"damaged")).await;
        assert_eq!(missing(store.ship_recovery_object(&object).await.unwrap()).code, rtdb_unit_contract::error::CORRUPT_UNIT);

        replica.copies.lock().insert(key.clone(), whole.clone());
        held(store.ship_recovery_object(&object).await.unwrap());
        assert_eq!(replica.get(&key), whole);
        let told: Vec<_> = recorder.take().into_iter().map(|incident| incident.detail).collect();
        assert_eq!(told.len(), 2, "the copy and the object are told apart, and each once: {told:?}");
    }

    #[tokio::test]
    async fn an_erased_page_is_shipped_only_where_its_name_can_outlive_it() {
        let (raw, store, _) = store().await;
        let replica = RecoveryBucket::default();
        let store = store.with_recovery_history(replica.clone());
        let key = ObjectKey::new("~objects/a/1").unwrap();
        let stored = store.untagged_publication(LINEAGE).put_unit(&name(&key), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"staged")).await.unwrap();
        puncture(&store, &raw, &key).await;
        let object = |recorded| Reached { key: key.clone(), recorded };

        assert_eq!(missing(store.ship_recovery_object(&object(Recorded::Opened(sha256(b"staged")))).await.unwrap()).code, rtdb_unit_contract::error::UNIT_UNREADABLE);
        assert!(replica.copies.lock().is_empty());
        for recorded in [Recorded::OpenedUntilErased(sha256(b"staged")), Recorded::SealAlone, Recorded::Stored(stored.sha256)] {
            held(store.ship_recovery_object(&object(recorded)).await.unwrap());
        }
        assert_eq!(replica.get(&key), raw.read_object(&key, ObjectRead::Whole).await.unwrap());
    }

    #[tokio::test]
    async fn the_recovery_copy_stops_opening_under_its_replica_keyring_after_a_puncture() {
        use bijection_object_store::Bucket;
        use rtdb_keys::keyrings::{LineageSecrets, PublicationKeyHome};

        let primary: Arc<dyn Bucket> = rtdb_keys::memory::memory_bucket("primary");
        let replica_keys: Arc<dyn Bucket> = rtdb_keys::memory::memory_bucket("replica");
        let home = PublicationKeyHome::open("test", primary, replica_keys.clone(), rtdb_keys::keyrings::key_runtime(&rtdb_effects::system::effects())).await.unwrap();
        let kms: Arc<rtdb_keys::custody::DomainKey> = rtdb_keys::memory::memory_kms(&rtdb_keys::DataKey::new([7; 32]), rtdb_effects::system::entropy());
        let clock = Arc::new(ManualLeaseClock::default());
        let keys = Arc::new(UnitKeyrings::with_clock(
            Arc::new(LineageSecrets::with_clock(Arc::new(home), kms.clone(), clock.clone())), clock.clone(),
        ));
        let (_, store) = open_at_root(keys, PlaintextTier::Off);
        let history = RecoveryBucket::default();
        let store = store.with_recovery_history(history.clone());
        let key = ObjectKey::new("data/d/erase-ledger/00000000000000000000000000000001/0000000000000001").unwrap();
        store.untagged_publication(LINEAGE).put_unit(&name(&key), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"closure")).await.unwrap();
        store.publish_erase_closure([key.clone()]).await.unwrap();
        let sealed = history.get(&key);

        let replica_home = PublicationKeyHome::open("test", replica_keys, rtdb_keys::memory::memory_bucket("new-replica"), rtdb_keys::keyrings::key_runtime(&rtdb_effects::system::effects())).await.unwrap();
        let replica_lineage = Arc::new(LineageSecrets::with_clock(Arc::new(replica_home), kms, clock.clone()));
        let replica_store = || open_at_root(
            Arc::new(UnitKeyrings::with_clock(replica_lineage.clone(), clock.clone())), PlaintextTier::Off,
        ).1;
        assert_eq!(&replica_store().open_sealed(&key, &sealed).await.unwrap()[..], b"closure");

        let seal = UnitHeader::parse(&key, &sealed).unwrap().seal;
        store.puncture_object(&key, seal).await.unwrap();
        assert!(matches!(replica_store().open_sealed(&key, &sealed).await, Err(Error::KeyPunctured { .. })));
    }

    #[tokio::test]
    async fn a_family_inventory_uses_only_its_own_space_and_retains_native_continuations() {
        let (blob, store, _, _) = provider_store().await;
        let directory = ObjectKey::new("collection").unwrap();
        let first = ObjectKey::new("collection/claims/a").unwrap();
        let second = ObjectKey::new("collection/claims/b").unwrap();
        for name in [&first, &second] {
            store.put(name, Bytes::from_static(b"record")).await.unwrap();
        }
        let wrong_space = ObjectKey::new("units/collection/claims/other").unwrap();
        blob.create(&wrong_space, Bytes::from_static(b"wrong space")).await.unwrap();

        let page = store.list_page(&directory, None, 1).await.unwrap();
        assert_eq!(page.entries.len(), 1);
        let cursor = page.next.expect("another provider page");
        let rest = store.list_page(&directory, Some(&cursor), 1).await.unwrap();
        assert!(rest.next.is_none());
        let keys: std::collections::BTreeSet<_> = page.entries.into_iter().chain(rest.entries).map(|meta| meta.key).collect();
        assert_eq!(keys, [first, second].into_iter().collect());
        assert_eq!(store.list(Some(&directory)).await.unwrap().len(), 2);
    }

    fn scratch(plaintext: &[u8]) -> rtdb_scratch::ScratchFile {
        rtdb_scratch::ScratchRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), u64::MAX).unwrap().seal_bytes(plaintext).unwrap()
    }

    #[tokio::test]
    async fn a_file_retry_authenticates_the_existing_unit_and_refuses_different_plaintext() {
        let (_, store, _, _) = provider_store().await;
        let key = ObjectKey::new("~objects/a/file-retry").unwrap();
        let name = name(&key);
        let source = scratch(&vec![4; (1 << 20) + 32]);
        let first = store.untagged_publication(LINEAGE)
            .put_unit_scratch(&name, &rtdb_storage_encoding::page_layout::FIXED, &source).await.unwrap();
        let retry = store.untagged_publication(LINEAGE);
        let again = retry.put_unit_scratch(&name, &rtdb_storage_encoding::page_layout::FIXED, &source).await.unwrap();
        assert_eq!(again.sha256, first.sha256);
        assert_eq!(again.sealed.unwrap().seal, first.sealed.unwrap().seal);
        let ring = first.sealed.unwrap().seal.ring();
        assert_eq!(store.keys().recorded_objects(ring).await.unwrap(), Some(vec![key.to_string()]));

        assert!(matches!(
            retry.put_unit_scratch(&name, &rtdb_storage_encoding::page_layout::FIXED, &scratch(&vec![5; (1 << 20) + 32])).await,
            Err(Error::ConflictingObject(_))
        ));
    }

    #[tokio::test]
    async fn identical_plaintext_cannot_move_a_chunk_to_another_column_on_retry() {
        use rtdb_storage_encoding::page_layout::{Chunk, ChunkOf, ReadSeek};

        struct Column(u16);
        impl Paging for Column {
            fn layout(&self, _: &mut dyn ReadSeek, length: u64) -> rtdb_value::error::Result<PageLayout> {
                PageLayout::new(vec![vec![Chunk { length: length.try_into().unwrap(), of: ChunkOf::Column(self.0) }]])
            }
        }

        let (_, store, _) = store().await;
        let key = ObjectKey::new("~objects/a/column-retry").unwrap();
        let name = name(&key);
        let bytes = Bytes::from_static(b"same bytes");
        let first = store.untagged_publication(LINEAGE).put_unit(&name, &Column(0), bytes.clone()).await.unwrap();
        let source = scratch(&bytes);
        let retry = store.untagged_publication(LINEAGE);
        assert!(matches!(retry.put_unit_scratch(&name, &Column(1), &source).await, Err(Error::ConflictingObject(_))));
        assert!(matches!(retry.put_unit(&name, &Column(1), bytes).await, Err(Error::ConflictingObject(_))));
        assert_eq!(retry.put_unit_scratch(&name, &Column(0), &source).await.unwrap(), first);
    }

    #[tokio::test]
    async fn an_upload_retry_authenticates_empty_chunks_as_well_as_plaintext() {
        use rtdb_storage_encoding::page_layout::{Chunk, ChunkOf, PageLayout, ReadSeek};

        struct TrailingChunk;
        impl Paging for TrailingChunk {
            fn layout(&self, _: &mut dyn ReadSeek, length: u64) -> rtdb_value::error::Result<PageLayout> {
                PageLayout::new(vec![vec![
                    Chunk { length: u32::try_from(length).unwrap(), of: ChunkOf::Page },
                    Chunk { length: 0, of: ChunkOf::Column(0) },
                ]])
            }
        }

        let (raw, store, _) = store().await;
        let cases: [(&str, &'static dyn Paging, Bytes); 2] = [
            ("~objects/a/empty-retry", &rtdb_storage_encoding::page_layout::FIXED, Bytes::new()),
            ("~objects/a/trailing-chunk-retry", &TrailingChunk, Bytes::from_static(b"one nonempty chunk")),
        ];
        for (key, pager, plaintext) in cases {
            let key = ObjectKey::new(key).unwrap();
            let name = name(&key);
            let first = store.untagged_publication(LINEAGE).put_unit(&name, pager, plaintext.clone()).await.unwrap();
            let retry = store.untagged_publication(LINEAGE);
            assert_eq!(retry.put_unit(&name, pager, plaintext.clone()).await.unwrap().sha256, first.sha256);

            let mut sealed = raw.read_object(&key, ObjectRead::Whole).await.unwrap().to_vec();
            *sealed.last_mut().unwrap() ^= 1;
            raw.delete(&key).await.unwrap();
            raw.put(&key, Bytes::from(sealed)).await.unwrap();
            assert!(matches!(retry.put_unit(&name, pager, plaintext).await, Err(Error::CorruptUnit { .. })));
        }
    }

    #[tokio::test]
    async fn a_torn_source_or_stored_unit_never_adopts_the_original_output() {
        let (raw, store, _) = store().await;
        let key = ObjectKey::new("~objects/a/torn-retry").unwrap();
        let name = name(&key);
        let source = scratch(&vec![6; (1 << 20) + 32]);
        store.untagged_publication(LINEAGE)
            .put_unit_scratch(&name, &rtdb_storage_encoding::page_layout::FIXED, &source).await.unwrap();
        let retry = store.untagged_publication(LINEAGE);

        assert!(matches!(
            retry.put_unit_scratch(&name, &rtdb_storage_encoding::page_layout::FIXED, &scratch(&vec![6; 1 << 20])).await,
            Err(Error::ConflictingObject(_))
        ));

        let mut sealed = raw.read_object(&key, ObjectRead::Whole).await.unwrap().to_vec();
        sealed.truncate(sealed.len() - 1);
        raw.delete(&key).await.unwrap();
        raw.put(&key, Bytes::from(sealed)).await.unwrap();
        assert!(matches!(
            retry.put_unit_scratch(&name, &rtdb_storage_encoding::page_layout::FIXED, &source).await,
            Err(Error::CorruptUnit { .. })
        ));
        assert!(store.read_object(&key, ObjectRead::Whole).await.is_err());
    }

    #[tokio::test]
    async fn swapped_sealed_outputs_with_equal_layouts_authenticate_under_neither_name() {
        let (raw, store, _) = store().await;
        let data = ObjectKey::new("~objects/a/0").unwrap();
        let metadata = ObjectKey::new("~objects/a/1").unwrap();
        let data_bytes = Bytes::from_static(b"material rows");
        let metadata_bytes = Bytes::from_static(b"receipt index");
        let publication = store.untagged_publication(LINEAGE);
        publication.put_unit(&name(&data), &rtdb_storage_encoding::page_layout::FIXED, data_bytes.clone()).await.unwrap();
        publication.put_unit(&name(&metadata), &rtdb_storage_encoding::page_layout::FIXED, metadata_bytes.clone()).await.unwrap();

        let sealed_data = raw.read_object(&data, ObjectRead::Whole).await.unwrap();
        let sealed_metadata = raw.read_object(&metadata, ObjectRead::Whole).await.unwrap();
        assert_eq!(sealed_data.len(), sealed_metadata.len());
        raw.delete(&data).await.unwrap();
        raw.delete(&metadata).await.unwrap();
        raw.put(&data, sealed_metadata).await.unwrap();
        raw.put(&metadata, sealed_data).await.unwrap();

        assert!(store.read_object(&data, ObjectRead::Whole).await.is_err());
        assert!(store.read_object(&metadata, ObjectRead::Whole).await.is_err());
        let retry = store.untagged_publication(LINEAGE);
        assert!(retry.put_unit(&name(&data), &rtdb_storage_encoding::page_layout::FIXED, data_bytes).await.is_err());
        assert!(retry.put_unit(&name(&metadata), &rtdb_storage_encoding::page_layout::FIXED, metadata_bytes).await.is_err());
    }

    #[tokio::test]
    async fn a_provider_opened_store_keeps_units_immutable_objects_and_registers_in_their_own_spaces() {
        let (blob, store, spaces, _) = provider_store().await;
        let ctx = ReadContext::foreground();

        let unit = ObjectKey::new("~objects/a/0").unwrap();
        store.untagged_publication(LINEAGE).put_unit(&name(&unit), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"unit")).await.unwrap();
        assert!(blob.head(&ObjectKey::new("units/~objects/a/0").unwrap(), &ctx).await.is_ok(), "a unit lives in the unit space");
        assert_eq!(&store.read_object(&unit, ObjectRead::Whole).await.unwrap()[..], b"unit");

        let root = ObjectKey::new("db/00000000-0000-0000-0000-000000000001/roots/00000000000000000001").unwrap();
        store.put(&root, Bytes::from_static(b"root")).await.unwrap();
        assert_eq!(&spaces.immutable.read(&root, None, &ctx).await.unwrap()[..], b"root", "a root object is a plain immutable object");
        store.put(&root, Bytes::from_static(b"root")).await.expect("an identical retry is a completed write");

        let register = ObjectKey::new(format!("collection/roots/{}", uuid::Uuid::from_u128(1).simple())).unwrap();
        let CreateOutcome::Created(first) = store.create(&register, Bytes::from_static(b"one")).await.unwrap() else {
            panic!("an absent register is created in the register space");
        };
        assert!(matches!(store.create(&register, Bytes::from_static(b"other")).await.unwrap(), CreateOutcome::Occupied));
        let ReplaceOutcome::Replaced(_) = store.replace(&register, &first, Bytes::from_static(b"two")).await.unwrap() else {
            panic!("a swap under the observed tag lands");
        };
        assert!(matches!(store.replace(&register, &first, Bytes::from_static(b"three")).await.unwrap(), ReplaceOutcome::Conflict));
        assert!(matches!(store.replace(&root, &first, Bytes::from_static(b"root")).await, Err(Error::InvalidKey(_))), "only a register is replaced");
        assert_eq!(&spaces.registers.get_tagged(&register, &ctx).await.unwrap().unwrap().0[..], b"two");
        store.delete(&register).await.unwrap();
        assert!(spaces.registers.get_tagged(&register, &ctx).await.unwrap().is_none());

        let elsewhere = ObjectKey::new("placed-reclaim/domain/elsewhere/x").unwrap();
        assert!(matches!(store.create(&elsewhere, Bytes::from_static(b"x")).await, Err(Error::UnsealedKeyFamily { .. })),
            "a register outside the unit store's families belongs in the domain's register store");
    }

    #[tokio::test]
    async fn a_unit_sealed_under_a_keyring_outside_the_lineage_is_refused_on_read() {
        let (_, store, _) = store().await;
        let (own, foreign) = (ObjectKey::new("~objects/a/0").unwrap(), ObjectKey::new("~objects/b/0").unwrap());
        store.untagged_publication(LINEAGE).put_unit(&name(&own), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"own")).await.unwrap();
        store.untagged_publication(LineageId([7; 16])).put_unit(&name(&foreign), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"foreign")).await.unwrap();

        let confined = store.clone().confined_to(LINEAGE).store();
        assert_eq!(&confined.read_object(&own, ObjectRead::Whole).await.unwrap()[..], b"own");
        assert!(matches!(confined.read_object(&foreign, ObjectRead::Whole).await, Err(Error::ForeignKeyring { .. })));
        assert!(matches!(confined.read_object(&foreign, ObjectRead::Range(0..1)).await, Err(Error::ForeignKeyring { .. })));
        assert_eq!(&store.read_object(&foreign, ObjectRead::Whole).await.unwrap()[..], b"foreign", "an unconfined store opens every lineage's units");
    }

    #[tokio::test]
    async fn a_unit_another_lineage_left_in_the_plaintext_cache_is_refused_to_a_confined_reader() {
        let (_, store, _) = cached_store().await;
        let foreign = ObjectKey::new("~objects/b/0").unwrap();
        store.untagged_publication(LineageId([7; 16])).put_unit(&name(&foreign), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"foreign")).await.unwrap();
        assert_eq!(&store.read_object(&foreign, ObjectRead::Whole).await.unwrap()[..], b"foreign", "the unconfined read caches the unit's plaintext");

        let confined = store.confined_to(LINEAGE).store();
        assert!(matches!(confined.read_object(&foreign, ObjectRead::Whole).await, Err(Error::ForeignKeyring { .. })));
    }

    #[tokio::test]
    async fn an_erasure_patch_is_sealed_under_its_publication_in_its_domain() {
        let (raw, store, _) = store().await;
        let notice = ObjectKey::new("data/erasures/patches/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/0000000000000001").unwrap();
        let body = Bytes::from_static(b"erasure patch");
        let publication = Arc::new(PublicationKeys::new(Arc::clone(store.keys()), LINEAGE));
        store.untagged_sealing(Arc::clone(&publication)).put_unit(&name(&notice), &rtdb_storage_encoding::page_layout::FIXED, body.clone()).await.unwrap();

        let sealed = raw.read_object(&notice, ObjectRead::Whole).await.unwrap();
        assert_eq!(UnitHeader::parse(&notice, &sealed).unwrap().seal, UnitSeal { lineage: LINEAGE, keyring: publication.ring().unwrap().keyring, object: 0 });
        assert_eq!(store.read_object(&notice, ObjectRead::Whole).await.unwrap(), body);
    }

    #[tokio::test]
    async fn units_are_sealed_at_rest_under_their_publication_and_open_by_range_while_control_objects_pass_through() {
        let (raw, store, _) = store().await;
        let publication = Arc::new(PublicationKeys::new(Arc::clone(store.keys()), LINEAGE));
        let writer = store.untagged_sealing(Arc::clone(&publication));
        let (unit, other) = (ObjectKey::new("~objects/a/0").unwrap(), ObjectKey::new("~objects/a/1").unwrap());
        let body: Vec<u8> = (0..100_000u32).map(|byte| byte as u8).collect();
        let stored = writer.put_unit(&name(&unit), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from(body.clone())).await.unwrap();
        let seal = UnitSeal { lineage: LINEAGE, keyring: publication.ring().unwrap().keyring, object: 0 };

        let at_rest = raw.read_object(&unit, ObjectRead::Whole).await.unwrap();
        assert_eq!((stored.sha256, stored.length, stored.sealed), (sha256(&at_rest), body.len() as u64, Some(SealedPages { seal, pages: 2 })),
            "the digest covers the sealed bytes, the length the plaintext");
        assert!(at_rest.windows(16).all(|window| window != &body[..16]), "no plaintext is at rest");
        assert_eq!(&store.read_object(&unit, ObjectRead::Whole).await.unwrap()[..], &body[..]);
        assert_eq!(&store.read_object(&unit, ObjectRead::Range(70_000..70_100)).await.unwrap()[..], &body[70_000..70_100]);
        assert_eq!(store.head(&unit).await.unwrap().size, body.len() as u64);
        assert_eq!(writer.put_unit(&name(&other), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"x")).await.unwrap().sealed.map(|sealed| sealed.seal), Some(UnitSeal { object: 1, ..seal }),
            "the publication's next object takes the next ordinal");

        assert!(store.put_unit(&name(&unit), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"x")).await.is_err(), "a store without a publication writes no unit");
        writer.put_unit(&name(&unit), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from(body)).await.expect("a retry of the same plaintext is a completed write");
        assert!(matches!(writer.put_unit(&name(&unit), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"other")).await, Err(Error::ConflictingObject(_))));

        let control = ObjectKey::new("collection/roots/x").unwrap();
        store.put(&control, Bytes::from_static(b"plain")).await.unwrap();
        assert_eq!(&raw.read_object(&control, ObjectRead::Whole).await.unwrap()[..], b"plain");
    }

    #[tokio::test]
    async fn a_unit_read_through_is_held_to_the_digest_of_its_stored_bytes() {
        let (_, store, _) = store().await;
        let key = ObjectKey::new("~objects/a/streamed").unwrap();
        let plaintext = Bytes::from(vec![3; 2 << 20]);
        let stored = store.untagged_publication(LINEAGE).put_unit(&name(&key), &rtdb_storage_encoding::page_layout::FIXED, plaintext.clone()).await.unwrap();
        let object = ExpectedObject { sha256: stored.sha256, length: Some(stored.length) };
        let mut stream = store.published_stream(&key, &object).await.unwrap();
        let mut read = Vec::new();
        while let Some(part) = stream.next().await.unwrap() { read.extend_from_slice(&part); }
        assert_eq!(read, plaintext);
        let another = ExpectedObject { sha256: [7; 32], ..object };
        let mut stream = store.published_stream(&key, &another).await.unwrap();
        let refused = loop {
            match stream.next().await {
                Ok(Some(_)) => {}
                Ok(None) => panic!("another digest was taken for the object's"),
                Err(error) => break error,
            }
        };
        assert!(matches!(refused, Error::CorruptUnit { .. }), "{refused}");
    }

    #[tokio::test]
    async fn whole_exact_and_scan_reads_charge_only_the_bytes_they_retain() {
        let (_, store, _) = store().await;
        let key = ObjectKey::new("~objects/t/0").unwrap();
        for length in [0, 1, usize::MAX] {
            let expected = ObjectReadAllocation { retained_bytes: length, scratch_bytes: 0 };
            assert_eq!(store.whole_object_allocation(&key, length).unwrap(), expected);
            assert_eq!(store.exact_object_allocation(&key, length).unwrap(), expected);
            assert_eq!(store.scan_range_allocation(&key, length).unwrap(), expected);
        }
    }

    #[tokio::test]
    async fn a_scanned_range_whose_sealed_chunk_was_tampered_fails_to_open_and_is_never_served() {
        use futures::StreamExt;
        let (raw, store, _) = store().await;
        let unit = ObjectKey::new("~objects/t/0").unwrap();
        let body: Vec<u8> = (0..100_000u32).map(|byte| byte as u8).collect();
        store.untagged_publication(LINEAGE).put_unit(&name(&unit), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from(body.clone())).await.unwrap();
        let sealed = raw.read_object(&unit, ObjectRead::Whole).await.unwrap();
        let header = UnitHeader::parse(&unit, &sealed).unwrap();
        let (kept, tampered) = (0..100, 70_000..70_100);
        let chunks = header.physical(&header.covering(&unit, &tampered).unwrap());
        assert!(header.physical(&header.covering(&unit, &kept).unwrap()).end <= chunks.start);
        let mut at_rest = sealed.to_vec();
        at_rest[chunks.start as usize] ^= 1;
        raw.delete(&unit).await.unwrap();
        raw.put(&unit, Bytes::from(at_rest)).await.unwrap();

        let pool = crate::cache::BufferPool::new(Arc::new(store), 1 << 20, rtdb_effects::system::monotonic());
        let memory = MemoryBudget::new(1 << 20);
        let served = pool.scan_ranges(&unit, body.len() as u64, [kept, tampered], &memory).unwrap().collect::<Vec<_>>().await;
        assert_eq!(served[0].as_ref().unwrap().as_slice(), &body[..100], "an untouched chunk still opens");
        assert!(matches!(served[1], Err(Error::CorruptUnit { .. })), "the tampered chunk fails its AEAD open and serves no bytes");
    }

    #[tokio::test]
    async fn a_unit_declared_arrow_that_does_not_parse_is_refused_and_never_stored() {
        let (raw, store, _) = store().await;
        let writer = store.untagged_sealing(Arc::new(PublicationKeys::new(Arc::clone(store.keys()), LINEAGE)));
        let unit = ObjectKey::new("~objects/a/0").unwrap();
        let garbage = Bytes::from(vec![7; 4096]);
        assert!(matches!(writer.put_unit(&name(&unit), &rtdb_format::ipc::pages::ARROW_FILE, garbage.clone()).await, Err(Error::MalformedUnit { .. })));
        let staged = scratch(&garbage);
        assert!(matches!(writer.put_unit_scratch(&name(&unit), &rtdb_format::ipc::pages::ARROW_FILE, &staged).await, Err(Error::MalformedUnit { .. })));
        assert!(matches!(raw.read_object(&unit, ObjectRead::Whole).await, Err(Error::MissingObject(_))), "nothing reaches the provider");
        assert_eq!(writer.put_unit(&name(&unit), &rtdb_storage_encoding::page_layout::FIXED, garbage).await.unwrap().sealed.map(|sealed| sealed.pages), Some(1));
    }

    #[tokio::test]
    async fn a_raw_write_to_a_sealed_family_refuses_even_under_a_publication() {
        let (raw, store, _) = store().await;
        let writer = store.untagged_publication(LINEAGE);
        for key in ["~objects/a/0", "catalog/ab/0000000000000001", "data/d/erase-ledger/a", "data/d/patches/a"] {
            let key = ObjectKey::new(key).unwrap();
            for store in [&*writer, &store as &UnitStore] {
                assert!(matches!(store.put(&key, Bytes::from_static(b"x")).await, Err(Error::InvalidKey(_))), "{key} is put only as a unit");
                assert!(matches!(store.create(&key, Bytes::from_static(b"x")).await, Err(Error::InvalidKey(_))), "{key} is created only as a unit");
            }
            assert!(raw.read_object(&key, ObjectRead::Whole).await.is_err(), "and nothing reached the provider");
        }
        assert!(matches!(store.put_unit(&name(&ObjectKey::new("~objects/a/0").unwrap()), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"x")).await,
            Err(Error::UntaggedUpload { .. })), "a store with no publication still writes no unit");
    }

    #[tokio::test]
    async fn a_key_in_no_family_is_refused_and_never_reaches_the_provider() {
        let (raw, store, _) = store().await;
        let writer = store.untagged_publication(LINEAGE);
        for key in ["tables/public$docs/term-directory/pages/00.arrow", "ordered-index/v2/x", "data/d/other", "~objects", "catalog"] {
            let key = ObjectKey::new(key).unwrap();
            let refused = writer.put(&key, Bytes::from_static(b"plaintext")).await.unwrap_err();
            assert!(matches!(&refused, Error::UnsealedKeyFamily { .. }), "{key} is refused");
            let anomaly = rtdb_value::error::Anomaly::from(refused);
            assert_eq!((anomaly.code.name, anomaly.category()), ("rtdb/unsealed-key-family", rtdb_value::error::AnomalyCategory::Fault));
            assert!(matches!(store.read_object(&key, ObjectRead::Whole).await, Err(Error::UnsealedKeyFamily { .. })));
            assert!(matches!(store.delete(&key).await, Err(Error::UnsealedKeyFamily { .. })));
        }
        assert!(raw.list(None).await.unwrap().iter().all(|object| KeyFamily::of(&object.key).is_ok()));
    }

    #[test]
    fn every_key_the_domain_writes_has_a_family() {
        let families = [
            ("~objects/0123/0", KeyFamily::Object),
            ("catalog/ab/0000000000000001", KeyFamily::CatalogPage),
            ("data/d/erase-ledger/ab/0000000000000001", KeyFamily::EraseLedger),
            ("data/d/erase-ledger/pages/ab/0000000000000001/00000001.00000001", KeyFamily::EraseLedger),
            ("data/d/erase-progress/ab/0000000000000001/0123", KeyFamily::EraseProgress),
            ("data/d/patches/ab/0123", KeyFamily::ErasurePatch),
            ("data/d/adapter-seals/ab/cuts/0000000000000001", KeyFamily::AdapterEvidence),
            ("data/d/adapter-seals/ab/manifest", KeyFamily::ManifestOfIds),
            ("~rtdb-v1/ab/keys/0000000000000001", KeyFamily::WrappedTokenKey),
            ("db/ab/roots/00000000000000000001", KeyFamily::RootOfPositions),
            ("lineage/ab/0000000000000001", KeyFamily::ManifestOfIds),
            ("collection/roots/ab", KeyFamily::CollectionOfNames),
            ("collection/claims/ab/epoch.00000000000000000001.00000000000000000000/-/x", KeyFamily::CollectionOfNames),
            ("collection/tombstone/ab/cd", KeyFamily::CollectionOfNames),
            ("collection/retired/ab/00000000000000000001-0102030405060708", KeyFamily::CollectionOfNames),
            ("collection/final-retirement/ab", KeyFamily::CollectionOfNames),
        ];
        for (key, family) in families {
            assert_eq!(KeyFamily::of(&ObjectKey::new(key).unwrap()).unwrap(), family, "{key}");
        }
        assert!(KeyFamily::of(&ObjectKey::new("db/ab/other").unwrap()).is_err());
        for gone in ["lost/ab", "unit-keys/ab/0000000000000001", "data/d/ledger/key", "data/d/ledger/domain/0000000000000001", "roots/ab", "unrooted/ab", "disposed/ab", "tags/ab"] {
            assert!(KeyFamily::of(&ObjectKey::new(gone).unwrap()).is_err(), "{gone}: legacy families are gone");
        }
    }

    #[tokio::test]
    async fn a_range_stalled_on_ciphertext_must_reopen_after_retirement() {
        let (raw, store, clock) = store().await;
        let key = ObjectKey::new("~objects/b/0").unwrap();
        store.untagged_publication(LINEAGE).put_unit(&name(&key), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"forgettable")).await.unwrap();
        let reader = store.unit_reader(&key).await.unwrap();
        assert_eq!(reader.plaintext_length(), b"forgettable".len() as u64);
        assert_eq!(&reader.read(0..4).await.unwrap()[..], b"forg");
        let (ring, lease) = store.range_lease(&key, reader.header.seal).await.unwrap();
        let physical = reader.header.physical(&reader.header.covering(&key, &(0..4)).unwrap());
        let sealed = raw.read_object(&key, ObjectRead::Whole).await.unwrap().slice(physical.start as usize..physical.end as usize);
        let stalled = reader.read_at(0..4, async {
            puncture_elsewhere(&store, &raw, &key, &clock).await;
            clock.advance(rtdb_keys::keyrings::L_KEY);
            Ok(sealed.clone())
        });
        assert!(matches!(stalled.await, Err(Error::KeyPunctured { .. })));
        let stale = unit::Opening::Cached(&ring, &lease);
        assert!(matches!(unit::open_range(stale, &key, &reader.header, 0..4, &sealed), Err(Error::KeyLeaseExpired { .. })));
        assert!(matches!(store.read_range(&key, 0..4).await, Err(Error::KeyPunctured { .. })));
    }

    #[tokio::test]
    async fn a_punctured_objects_units_refuse_as_erased_once_the_keyring_lease_ends() {
        let (raw, store, clock) = store().await;
        let unit = ObjectKey::new("~objects/b/0").unwrap();
        store.untagged_publication(LINEAGE).put_unit(&name(&unit), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"forgettable")).await.unwrap();

        assert_eq!(&store.read_object(&unit, ObjectRead::Whole).await.unwrap()[..], b"forgettable");
        puncture_elsewhere(&store, &raw, &unit, &clock).await;
        assert_eq!(&store.read_object(&unit, ObjectRead::Whole).await.unwrap()[..], b"forgettable", "a leased keyring serves until its lease ends");
        clock.advance(rtdb_keys::keyrings::L_KEY);
        let erased = store.read_object(&unit, ObjectRead::Whole).await.unwrap_err();
        assert!(matches!(&erased, Error::KeyPunctured { .. }));
        assert_eq!(rtdb_value::error::Anomaly::from(erased).code.name, "rtdb/unit-unreadable");
        assert_eq!(rtdb_value::error::Anomaly::from(store.read_object(&unit, ObjectRead::Range(0..4)).await.unwrap_err()).code.name, "rtdb/unit-unreadable");
    }

    #[tokio::test]
    async fn a_page_view_reads_its_patched_page_from_the_patch_and_every_other_page_from_its_base_once_that_page_is_punctured() {
        use std::collections::BTreeMap;
        use rtdb_keys::keyrings::LeafPuncture;
        use rtdb_unit_contract::page_view::PatchPage;
        let page = rtdb_storage_encoding::page_layout::FIXED_PAGE_BYTES as usize;
        let (raw, store, _) = store().await;
        let (base, patch) = (ObjectKey::new("~objects/b/1").unwrap(), ObjectKey::new("data/d/patches/i/0000000000000001-p.pages").unwrap());
        let original: Vec<u8> = (0..3 * page).map(|byte| (byte / page) as u8 + 1).collect();
        store.untagged_publication(LINEAGE).put_unit(&name(&base), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from(original.clone())).await.unwrap();
        let replacement: Vec<u8> = (0..2 * page).map(|byte| if byte < page { 0 } else { 0xee }).collect();
        store.untagged_publication(LINEAGE).put_unit(&name(&patch), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from(replacement)).await.unwrap();

        let page_view = PageView::new(base.clone(), BTreeMap::from([(1, PatchPage { patch, page: 1 })])).unwrap();
        let view = page_view.key().unwrap();
        let seal = UnitHeader::parse(&base, &raw.read_object(&base, ObjectRead::Whole).await.unwrap()).unwrap().seal;
        store.erase(seal.ring(), std::num::NonZeroU64::MIN, &[ObjectErasure::puncture(base.clone(), seal, LeafPuncture::page(1))])
            .await.unwrap();

        let mut expected = original.clone();
        expected[page..2 * page].fill(0xee);
        assert_eq!(&store.read_view(&page_view).await.unwrap()[..], &expected[..]);
        assert_eq!(&store.read_source(UnitSource::View(&page_view), None).await.unwrap()[..], &expected[..]);
        assert_eq!(store.view_length(&page_view).await.unwrap(), original.len() as u64);
        assert_eq!(&store.read_view_range(&page_view, (page as u64 - 4)..(page as u64 + 4)).await.unwrap()[..], &[1, 1, 1, 1, 0xee, 0xee, 0xee, 0xee]);
        assert_eq!(&store.read_source(UnitSource::View(&page_view), Some((page as u64 - 4)..(page as u64 + 4))).await.unwrap()[..], &[1, 1, 1, 1, 0xee, 0xee, 0xee, 0xee]);
        assert_eq!(store.header_of_source(UnitSource::View(&page_view)).await.unwrap().seal, seal);
        assert_eq!(&store.read_object(&view, ObjectRead::Whole).await.unwrap()[..], &expected[..]);
        let digest = sha256(&expected);
        assert_eq!(store.read_object(&view, ObjectRead::Expecting(&digest)).await.unwrap(), expected);
        assert!(store.read_object(&view, ObjectRead::Expecting(&sha256(&original))).await.is_err());
        let sealed = ExpectedObject { sha256: digest, length: Some(original.len() as u64) };
        assert!(matches!(store.read_object(&view, ObjectRead::Sealed(&sealed)).await, Err(Error::Unsupported(_))));
        assert_eq!(store.head_fresh(&view).await.unwrap().size, original.len() as u64);
        assert_eq!(store.head(&view).await.unwrap().size, original.len() as u64);
        assert_eq!(&store.read_object(&view, ObjectRead::Range((page as u64 - 4)..(page as u64 + 4))).await.unwrap()[..], &[1, 1, 1, 1, 0xee, 0xee, 0xee, 0xee]);
        assert_eq!(&store.read_object(&base, ObjectRead::Range(0..4)).await.unwrap()[..], &[1; 4], "the base's other pages open for everyone");
        assert!(matches!(store.read_object(&base, ObjectRead::Range(page as u64..page as u64 + 4)).await, Err(Error::KeyPunctured { .. })),
            "the patched page of the base opens for no one");
        assert!(UnitName::new(view).is_err(),
            "a view is read and never stored");
    }

    /// A store whose keyrings lease on a clock the test moves, keeping plaintext in a cache.
    async fn cached_store() -> (Raw, UnitStore, Arc<ManualLeaseClock>) {
        use crate::plaintext_cache::{MmapMut, PageLock, PlaintextCacheConfig};
        struct Granted;
        impl PageLock for Granted {
            fn lock(&self, _: &MmapMut) -> std::io::Result<()> { Ok(()) }
            fn unlock(&self, _: &MmapMut) {}
        }
        let clock = Arc::new(ManualLeaseClock::default());
        let keys = memory_keyrings(clock.clone()).unwrap();
        let config = PlaintextCacheConfig { hugepages: false, memory_bytes: 1 << 20, spill: None, swap_encrypted: false };
        let tier = PlaintextTier::On { config, budget: MemoryBudget::new(1 << 20), page_lock: Arc::new(Granted) };
        let (raw, store) = open_at_root(keys, tier);
        (raw, store, clock)
    }

    #[tokio::test]
    async fn a_hot_unit_is_opened_once_within_its_keyring_lease() {
        let (raw, store, clock) = cached_store().await;
        let unit = ObjectKey::new("~objects/c/0").unwrap();
        store.untagged_publication(LINEAGE).put_unit(&name(&unit), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"hot page")).await.unwrap();
        assert_eq!(&store.read_object(&unit, ObjectRead::Whole).await.unwrap()[..], b"hot page");
        let sealed = raw.read_object(&unit, ObjectRead::Whole).await.unwrap();
        raw.delete(&unit).await.unwrap();
        for _ in 0..3 {
            assert_eq!(&store.read_object(&unit, ObjectRead::Whole).await.unwrap()[..], b"hot page", "served without reading or opening the unit again");
        }
        clock.advance(rtdb_keys::keyrings::L_KEY);
        assert!(store.read_object(&unit, ObjectRead::Whole).await.is_err(), "past the lease the cached plaintext is not served");
        raw.put(&unit, sealed).await.unwrap();
        assert_eq!(&store.read_object(&unit, ObjectRead::Whole).await.unwrap()[..], b"hot page");
    }

    #[tokio::test]
    async fn a_cached_unit_checks_plaintext_and_sealed_digests() {
        let (raw, store, _) = cached_store().await;
        let unit = ObjectKey::new("~objects/c/1").unwrap();
        let plaintext = Bytes::from_static(b"verified hot page");
        let stored = store.untagged_publication(LINEAGE).put_unit(&name(&unit), &rtdb_storage_encoding::page_layout::FIXED, plaintext.clone()).await.unwrap();
        assert_eq!(store.read_object(&unit, ObjectRead::Whole).await.unwrap(), plaintext);
        let expected = ExpectedObject { sha256: stored.sha256, length: Some(stored.length) };
        let wrong = ExpectedObject { sha256: [0; 32], ..expected };

        assert!(matches!(store.read_object(&unit, ObjectRead::Expecting(&[0; 32])).await, Err(Error::CorruptUnit { .. })));
        assert!(matches!(store.read_object(&unit, ObjectRead::Sealed(&wrong)).await, Err(Error::CorruptUnit { .. })));
        raw.delete(&unit).await.unwrap();
        assert_eq!(store.read_object(&unit, ObjectRead::Expecting(&sha256(&plaintext))).await.unwrap(), plaintext);
        assert_eq!(store.read_object(&unit, ObjectRead::Sealed(&expected)).await.unwrap(), plaintext);
    }

    #[tokio::test]
    async fn a_punctured_objects_cached_plaintext_refuses_as_erased_once_the_lease_ends() {
        let (raw, store, clock) = cached_store().await;
        let unit = ObjectKey::new("~objects/d/0").unwrap();
        store.untagged_publication(LINEAGE).put_unit(&name(&unit), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"forgettable")).await.unwrap();
        assert_eq!(&store.read_object(&unit, ObjectRead::Whole).await.unwrap()[..], b"forgettable");

        puncture_elsewhere(&store, &raw, &unit, &clock).await;
        assert_eq!(&store.read_object(&unit, ObjectRead::Whole).await.unwrap()[..], b"forgettable", "another node's puncture reaches the cache with the lease");
        clock.advance(rtdb_keys::keyrings::L_KEY);
        for _ in 0..2 {
            assert_eq!(rtdb_value::error::Anomaly::from(store.read_object(&unit, ObjectRead::Whole).await.unwrap_err()).code.name, "rtdb/unit-unreadable");
        }
    }

    #[tokio::test]
    async fn a_buffer_pool_over_sealed_units_serves_nothing_of_a_punctured_object_past_the_lease() {
        let (raw, store, clock) = cached_store().await;
        let unit = ObjectKey::new("~objects/e/0").unwrap();
        store.untagged_publication(LINEAGE).put_unit(&name(&unit), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"forgettable")).await.unwrap();
        let pool = crate::cache::BufferPool::new(Arc::new(store.clone()), 1 << 20, rtdb_effects::system::monotonic());
        assert_eq!(pool.get(&unit).await.unwrap().as_slice(), b"forgettable");

        let wire = pool.scan_known_range(&unit, 11, 0..4, pool.read_memory()).await.unwrap();
        let lease = wire.decoded_lease().unwrap();
        assert!(lease.admits(&pool, &unit));
        pool.invalidate(&unit).await.unwrap();
        lease.publish(&pool, &unit, || panic!("an invalidated fill was published"));

        puncture_elsewhere(&store, &raw, &unit, &clock).await;
        clock.advance(rtdb_keys::keyrings::L_KEY);
        assert!(!lease.admits(&pool, &unit));
        let refused = pool.get(&unit).await.err().unwrap();
        assert_eq!(rtdb_value::error::Anomaly::from(refused).code.name, "rtdb/unit-unreadable");
    }

    #[tokio::test]
    async fn a_puncture_stops_the_node_that_ran_it_serving_the_object_at_once() {
        let (raw, store, _clock) = cached_store().await;
        let unit = ObjectKey::new("~objects/f/0").unwrap();
        store.untagged_publication(LINEAGE).put_unit(&name(&unit), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"forgettable")).await.unwrap();
        let pool = crate::cache::BufferPool::new(Arc::new(store.clone()), 1 << 20, rtdb_effects::system::monotonic());
        assert_eq!(pool.get(&unit).await.unwrap().as_slice(), b"forgettable");

        puncture(&store, &raw, &unit).await;
        assert_eq!(rtdb_value::error::Anomaly::from(store.read_object(&unit, ObjectRead::Whole).await.unwrap_err()).code.name, "rtdb/unit-unreadable");
        assert_eq!(rtdb_value::error::Anomaly::from(pool.get(&unit).await.err().unwrap()).code.name, "rtdb/unit-unreadable");
    }

    #[tokio::test]
    async fn open_provider_confines_unit_space_seals_units_and_routes_non_units_to_disjoint_spaces() {
        use rtdb_unit_contract::StorageRoot;

        let raw = MemoryBlobStore::new("ns-provider-confined");
        let (opened, _retirement) = raw.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::parse("data/test").unwrap()).unwrap();
        let clock = Arc::new(ManualLeaseClock::default());
        let keys = memory_keyrings(clock).unwrap();
        let (store, spaces) = UnitStore::open_provider(&std::env::temp_dir(), opened, keys, PlaintextTier::Off).unwrap();

        // Sealed unit writes go strictly through Sealer into `units/` as ciphertext.
        let unit = ObjectKey::new("~objects/a/0").unwrap();
        let plaintext = Bytes::from_static(b"provider-confined-unit-plaintext");
        let writer = store.untagged_publication(LINEAGE);
        writer.put_unit(&name(&unit), &rtdb_storage_encoding::page_layout::FIXED, plaintext.clone()).await.unwrap();
        assert_eq!(store.read_object(&unit, ObjectRead::Whole).await.unwrap(), plaintext);
        let ctx = ReadContext::foreground();
        let full_unit = ObjectKey::new("data/test/units/~objects/a/0").unwrap();
        let stored_bytes = raw.read(&full_unit, None, &ctx).await.unwrap();
        assert_ne!(stored_bytes, plaintext, "units/ holds only sealed ciphertext");

        // A plaintext put or create to a sealed family is refused.
        let unsealed = ObjectKey::new("~objects/a/unsealed").unwrap();
        assert!(matches!(writer.put(&unsealed, Bytes::from_static(b"raw")).await, Err(Error::InvalidKey(_))));
        assert!(matches!(writer.create(&unsealed, Bytes::from_static(b"raw")).await, Err(Error::InvalidKey(_))));
        assert!(matches!(raw.read(&ObjectKey::new("data/test/units/~objects/a/unsealed").unwrap(), None, &ctx).await, Err(Error::MissingObject(_))));

        // Non-unit families route to their own disjoint spaces, never `units/`.
        let root_obj = ObjectKey::new("db/00000000-0000-0000-0000-000000000001/roots/0001").unwrap();
        store.put(&root_obj, Bytes::from_static(b"gone")).await.unwrap();
        assert_eq!(spaces.immutable.read(&root_obj, None, &ctx).await.unwrap(), Bytes::from_static(b"gone"));
        assert!(matches!(raw.read(&ObjectKey::new("data/test/units/db/00000000-0000-0000-0000-000000000001/roots/0001").unwrap(), None, &ctx).await, Err(Error::MissingObject(_))));

        let reg_key = ObjectKey::new("collection/roots/db-1").unwrap();
        store.put(&reg_key, Bytes::from_static(b"reg-v1")).await.unwrap();
        assert_eq!(spaces.registers.get_tagged(&reg_key, &ctx).await.unwrap().unwrap().0, Bytes::from_static(b"reg-v1"));
        assert!(matches!(raw.read(&ObjectKey::new("data/test/units/collection/roots/db-1").unwrap(), None, &ctx).await, Err(Error::MissingObject(_))));
    }

    #[tokio::test]
    async fn adoption_refuses_a_publication_bound_to_another_key_home() {
        let (_, store, _) = cached_store().await;
        let (_, foreign, _) = cached_store().await;
        let unit = ObjectKey::new("catalog/01/0000000000000008").unwrap();
        let body = Bytes::from_static(b"page");
        let winner = store.untagged_publication(LINEAGE).put_unit(&name(&unit), &rtdb_storage_encoding::page_layout::FIXED, body.clone()).await.unwrap();
        let keys = Arc::new(PublicationKeys::new(Arc::clone(foreign.keys()), LINEAGE));
        let other = store.untagged_sealing(keys);
        assert!(matches!(other.put_unit(&name(&unit), &rtdb_storage_encoding::page_layout::FIXED, body).await, Err(Error::ForeignKeyring { .. })));
        assert_eq!(store.keys().recorded_objects(winner.sealed.unwrap().seal.ring()).await.unwrap(), Some(vec![]));
    }

    #[tokio::test]
    async fn adopting_an_existing_unit_covers_the_winner_and_refuses_a_retired_keyring() {
        let (_, store, clock) = cached_store().await;
        let unit = ObjectKey::new("catalog/01/0000000000000008").unwrap();
        let plaintext = Bytes::from_static(b"deterministic-catalog-page-bytes");

        let first_store = store.untagged_publication(LINEAGE);
        let first = first_store
            .put_unit(&name(&unit), &rtdb_storage_encoding::page_layout::FIXED, plaintext.clone())
            .await
            .unwrap();
        let r1 = first.sealed.expect("unit sealed").seal.ring();
        assert_eq!(store.keys().recorded_objects(r1).await.unwrap(), Some(Vec::new()));

        let second_store = store.untagged_publication(LINEAGE);
        let adopted = second_store
            .put_unit(&name(&unit), &rtdb_storage_encoding::page_layout::FIXED, plaintext.clone())
            .await
            .unwrap();
        assert_eq!(adopted.sealed.expect("unit sealed").seal.ring(), r1);
        assert_eq!(
            store.keys().recorded_objects(r1).await.unwrap(),
            Some(vec![unit.to_string()])
        );

        store.keys().retire(r1).await.unwrap();
        let third_store = store.untagged_publication(LINEAGE);
        assert!(matches!(
            third_store.put_unit(&name(&unit), &rtdb_storage_encoding::page_layout::FIXED, plaintext.clone()).await,
            Err(Error::KeyPunctured { .. })
        ));
        clock.advance(rtdb_keys::keyrings::L_KEY);
        assert!(
            third_store
                .put_unit(&name(&unit), &rtdb_storage_encoding::page_layout::FIXED, plaintext)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn covering_names_a_unit_on_its_sealing_keyring_once_and_refuses_a_copy_or_a_retired_keyring() {
        let (_, store, _) = cached_store().await;
        let unit = ObjectKey::new("catalog/01/0000000000000011").unwrap();
        let plaintext = Bytes::from_static(b"deterministic-catalog-page-bytes");
        let sealed = store.untagged_publication(LINEAGE)
            .put_unit(&name(&unit), &rtdb_storage_encoding::page_layout::FIXED, plaintext)
            .await
            .unwrap()
            .sealed
            .expect("unit sealed");
        let r1 = sealed.seal.ring();

        store.keys().cover(&[(unit.clone(), sealed.seal)]).await.unwrap();
        store.keys().cover(&[(unit.clone(), sealed.seal)]).await.unwrap();
        assert_eq!(store.keys().recorded_objects(r1).await.unwrap(), Some(vec![unit.to_string()]));

        let copy = ObjectKey::new("catalog/01/0000000000000012").unwrap();
        assert!(matches!(store.keys().cover(&[(copy, sealed.seal)]).await, Err(Error::ConflictingObject(_))),
            "an ordinal covers one unit; a byte copy under another name is never covered");

        store.keys().retire(r1).await.unwrap();
        assert!(matches!(store.keys().cover(&[(unit.clone(), sealed.seal)]).await, Err(Error::KeyPunctured { .. })));
    }

    #[tokio::test]
    async fn an_adopting_publication_names_the_adopted_unit_only_on_its_original_keyring() {
        let (_, store, _) = cached_store().await;
        let unit = ObjectKey::new("catalog/01/0000000000000009").unwrap();
        let own = ObjectKey::new("catalog/01/0000000000000010").unwrap();
        let plaintext = Bytes::from_static(b"deterministic-catalog-page-bytes");

        let first_keys = Arc::new(PublicationKeys::new(Arc::clone(store.keys()), LINEAGE));
        let first = store.untagged_sealing(Arc::clone(&first_keys));
        let r1 = first.put_unit(&name(&unit), &rtdb_storage_encoding::page_layout::FIXED, plaintext.clone()).await.unwrap()
            .sealed.expect("unit sealed").seal.ring();
        let retried = first.put_unit(&name(&unit), &rtdb_storage_encoding::page_layout::FIXED, plaintext.clone()).await.unwrap();
        assert_eq!(retried.sealed.expect("unit sealed").seal.ring(), r1, "a retry of its own upload keeps its keyring");
        first_keys.publish().await.unwrap();
        assert_eq!(store.keys().recorded_objects(r1).await.unwrap(), Some(vec![unit.to_string()]));

        let second_keys = Arc::new(PublicationKeys::new(Arc::clone(store.keys()), LINEAGE));
        let second = store.untagged_sealing(Arc::clone(&second_keys));
        let adopted = second.put_unit(&name(&unit), &rtdb_storage_encoding::page_layout::FIXED, plaintext).await.unwrap();
        assert_eq!(adopted.sealed.expect("unit sealed").seal.ring(), r1);
        second.put_unit(&name(&own), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"own-page")).await.unwrap();
        second_keys.publish().await.unwrap();

        assert_eq!(
            store.keys().recorded_objects(second_keys.ring().unwrap()).await.unwrap(),
            Some(vec![own.to_string()]),
            "the adopting publication's keyring names what it sealed and not the adopted unit"
        );
        assert_eq!(store.keys().recorded_objects(r1).await.unwrap(), Some(vec![unit.to_string()]));
    }
}
