//! Physical object retirement for pass D's collector (Pass L §3.1, invariant 9).
//!
//! [`ObjectRetirement`] wraps the provider's [`RetirementHandle`], and it is the only way collection deletes a unit, an
//! immutable object or a register. A role that holds none (a writer, a compaction worker) cannot retire an object.

use bytes::Bytes;
use rtdb_blob::{CreateOutcome, ReplaceOutcome, Tag, error::{Error, Result as StorageResult}};

mod admission;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod codec;
mod permanent;
pub(crate) use permanent::FLOOR;
use admission::{Admission, Change, Closing, LateSend, Payment, RecoveryTarget, Request};

use crate::unit_store::UnitStore;
use std::sync::Arc;

use rtdb_blob::{Dated, EraseOutcome, RetirementHandle, key::ObjectKey};
use rtdb_reclaim::{Abandoned, Unneeded, decide_abandoned};
use rtdb_value::error::{Anomaly, Code, ConflictKind, Kind, Result, UnavailableKind};

use crate::{ephemeral::EphemeralCustody, publication::ending::require_open_name_owner, unit_name::{Custody, KeyFamily}};

/// A validated, closed or settled register permanently excludes this name.
/// No other storage conflict licenses selection of a replacement name.
pub const ADMISSION_CLOSED: Code = Code::new("rtdb.storage/admission-closed", Kind::Conflict(ConflictKind::Conflict));

/// The error code returned when a provider refuses physical deletion because an object hold is still active.
pub const OBJECT_HELD: Code = Code::new("rtdb.storage/object-held", Kind::Unavailable(UnavailableKind::Unavailable));

/// The collector's right to physically delete retired object keys: every deletion is routed by
/// [`KeyFamily::space`] through the provider's [`RetirementHandle`], refusing active retention holds as `Unavailable`.
#[derive(Clone)]
pub struct ObjectRetirement(Arc<RetirementHandle>);

/// Evidence that this node deleted the object it names. [`ObjectRetirement::retire`] and
/// [`ObjectRetirement::retire_ungated`] alone form one, after the provider answered. A closed name takes no object again.
/// An object whose family closes no name can be written again.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Retired(ObjectKey);

impl Retired {
    pub fn object(&self) -> &ObjectKey { &self.0 }
}

impl ObjectRetirement {
    pub fn new(handle: Arc<RetirementHandle>) -> Self { Self(handle) }

    /// Physically retires `key` through the provider's [`RetirementHandle`]. The closed name is the evidence: an open
    /// name is refused, and so is a family that closes none, which [`Self::retire_ungated`] deletes.
    ///
    /// This node's copy of `key` is dropped before and after the provider erases it, as a store's delete drops it.
    /// An object under an active provider hold (`EraseOutcome::Held`) is refused as `Unavailable`
    /// so the collector never counts it as deleted and retries on the next pass.
    pub async fn retire(&self, store: &UnitStore, key: &ObjectKey) -> Result<Retired> {
        let family = mutation_family(key)?;
        if !self.0.covers_registers(store.admission_mount()) {
            return Err(Error::InvalidKey(key.to_string()).into());
        }
        // Never sample a new revision here. The collector must close the
        // revision it observed before checking reachability and claims.
        if !family.requires_close() { return Err(Error::InvalidKey(key.to_string()).into()); }
        self.pay(store, key, family, Request::Retire).await?;
        Ok(Retired(key.clone()))
    }

    /// Physically deletes an object whose family closes no name, such as a register or a lease. Nothing fences a creation
    /// that comes after the readings, so the evidence is that of an ended database, where such a creation serves nobody.
    pub async fn retire_ungated(&self, store: &UnitStore, abandoned: Abandoned) -> Result<Retired> {
        let key = abandoned.object();
        let family = mutation_family(key)?;
        if family.requires_close() || !self.0.covers_registers(store.admission_mount()) {
            return Err(Error::InvalidKey(key.to_string()).into());
        }
        if family.custody() == Custody::Ephemeral {
            self.retire_lease(&store.ephemeral_custody(), key).await?;
            return Ok(Retired(key.clone()));
        }
        store.forget(key).await?;
        self.erase(key, family).await?;
        store.forget(key).await?;
        Ok(Retired(key.clone()))
    }

    /// Scan one historical root name. Skipping work does not acknowledge absence.
    /// Use the target and comparison tag from the very read that selects the debt.
    pub async fn resume_if_owed(&self, store: &UnitStore, key: &ObjectKey) -> Result<()> {
        let family = KeyFamily::of(key)?;
        if family != KeyFamily::RootOfPositions || !self.0.covers_registers(store.admission_mount()) {
            return Err(Error::InvalidKey(key.to_string()).into());
        }
        self.pay(store, key, family, Request::Resume).await
    }

    async fn pay(&self, store: &UnitStore, key: &ObjectKey, family: KeyFamily, request: Request) -> Result<()> {
        let register = admission_key(key)?;
        let sample = Admission::read(store, &register).await?;
        let (target, tag) = match Admission::payment(sample, request) {
            Payment::Erase(target, tag) => (target, tag),
            Payment::Verify => {
                store.forget(key).await?;
                // A send that outlived the close can store its bytes at a free name. No reader takes them.
                if matches!(store.head_fresh(key).await, Err(Error::MissingObject(_))) { return Ok(()); }
                self.erase(key, family).await?;
                return require_absence(store, key).await;
            }
            Payment::Skip => return Ok(()),
            Payment::Missing => return Err(Error::MissingObject(register.to_string()).into()),
            Payment::Held => return Err(Anomaly::from_code(
                OBJECT_HELD, format!("Unit {key} has no closed retirement reservation"),
            )),
        };
        store.forget(key).await?;
        if let RecoveryTarget::Bucket(bucket) = &target {
            if !family.ships_to_recovery() || bucket.is_empty() { return Err(Error::InvalidKey(key.to_string()).into()); }
            store.retire_recovery_copy(key, bucket).await?;
        }
        self.erase(key, family).await?;
        store.forget(key).await?;
        require_absence(store, key).await?;
        let bytes = Admission::Settled.encode(&register)?;
        if store.admission_mount().replace(&register, &tag, bytes).await? == ReplaceOutcome::Conflict {
            return Err(Error::ConflictingObject(key.to_string()).into());
        }
        Ok(())
    }

    /// Check the mount even when a purge will enumerate no entries.
    pub fn covers_custody(&self, custody: &EphemeralCustody) -> bool {
        custody.covered_by(&self.0)
    }

    /// Physically retires the lease `key` (a record in ephemeral custody) through the provider's [`RetirementHandle`]. A
    /// lease is never cached nor shipped to recovery, so nothing else holds a copy; the erase itself is durable, so a
    /// retired lease never reappears. A key in durable custody is refused: it is retired with its store.
    pub async fn retire_lease(&self, custody: &EphemeralCustody, key: &ObjectKey) -> Result<()> {
        let family = KeyFamily::of(key)?;
        if !custody.covered_by(&self.0) || family.custody() != Custody::Ephemeral { return Err(rtdb_blob::error::Error::InvalidKey(key.to_string()).into()); }
        self.erase(key, family).await?;
        // An all-versions scan can race a conditional fill between listing and deleting the marker.
        match custody.head_fresh(key).await {
            Err(rtdb_blob::error::Error::MissingObject(_)) => Ok(()),
            Ok(_) => Err(Anomaly::from_code(OBJECT_HELD, format!("Lease {key} remains after retirement"))),
            Err(error) => Err(error.into()),
        }
    }

    /// Erases `key` in its family's space, refusing an active hold as `Unavailable`.
    async fn erase(&self, key: &ObjectKey, family: KeyFamily) -> Result<()> {
        match self.0.erase(family.space(), key).await? {
            EraseOutcome::Settled => Ok(()),
            EraseOutcome::Held { until } => Err(Anomaly::from_code(
                OBJECT_HELD,
                format!("Object {key} is held until {until:?} and cannot be deleted yet"),
            )),
        }
    }
}

async fn require_absence(store: &UnitStore, key: &ObjectKey) -> Result<()> {
    match store.head_fresh(key).await {
        Err(Error::MissingObject(_)) => Ok(()),
        Ok(_) => Err(Anomaly::from_code(OBJECT_HELD, format!("Unit {key} remains after retirement"))),
        Err(error) => Err(error.into()),
    }
}

/// Ordinary operations must leave both permanent registers to their dedicated writers.
pub(crate) fn mutation_family(key: &ObjectKey) -> StorageResult<KeyFamily> {
    permanent::mutation(key)
        .map_err(|()| Error::InvalidKey(key.to_string()))?
        .ok_or_else(|| Error::UnsealedKeyFamily { key: key.to_string() })
}

/// One register per physical name in the provider root, shared across databases,
/// root digests and retirement records. Never remove it, even after completion.
/// Changing the bytes on every admission also fences content-derived provider tags.
fn admission_key(object: &ObjectKey) -> StorageResult<ObjectKey> {
    if crate::page_view::PageView::parse(object)?.is_some() {
        return Err(Error::InvalidKey(object.to_string()));
    }
    match permanent::gated(object) {
        Some(true) => ObjectKey::new(permanent::ADMISSION)?.join(object),
        Some(false) => Err(Error::InvalidKey(object.to_string())),
        None => Err(Error::UnsealedKeyFamily { key: object.to_string() }),
    }
}

/// A pass tells a settled register by its listed size, which includes this tag, and does not read it. A later version whose
/// tag has the same length must give no other state a body of one byte.
const ADMISSION_REGISTER: &[u8] = rtdb_value::format_tag::named(b"rtdb/object-admission/v1\0");

/// How many registers a pass reads at once.
const ADMISSION_READS: usize = 16;

/// Whether the listing shows a settled register. No edit leaves that state, so an older listing is right about it too.
fn listed_settled(row: &rtdb_blob::BlobMeta) -> bool {
    row.size.checked_sub(ADMISSION_REGISTER.len() as u64).is_some_and(Admission::settled_length)
}

/// The register that holds the admission encoded as `record`.
fn stored(record: Vec<u8>) -> Bytes { [ADMISSION_REGISTER, &record].concat().into() }

impl Admission {
    fn require_open(object: &ObjectKey, sample: &Option<(Self, Tag)>) -> StorageResult<()> {
        if Self::retired(sample) {
            return Err(Anomaly::from_code(ADMISSION_CLOSED, format!("Admission has closed for {object}")).into());
        }
        Ok(())
    }

    fn encode(&self, key: &ObjectKey) -> StorageResult<Bytes> {
        self.payload().map(stored).ok_or_else(|| Error::ConflictingObject(key.to_string()))
    }

    async fn read(store: &UnitStore, key: &ObjectKey) -> StorageResult<Option<(Self, Tag)>> {
        let Some((bytes, tag)) = store.get_tagged(key).await? else { return Ok(None); };
        let bytes = rtdb_value::format_tag::body(ADMISSION_REGISTER, &bytes).ok_or_else(|| Error::ConflictingObject(key.to_string()))?;
        let state = Self::restore(bytes, |raw| std::str::from_utf8(raw).ok().map(str::to_owned))
            .ok_or_else(|| Error::ConflictingObject(key.to_string()))?;
        Ok(Some((state, tag)))
    }
}

/// What an unanswered send to a name of `family` can still do after the close. A writer claims each upload of the four
/// sealed families under the keyring that seals it before it sends, and collection gives up a claim only once that keyring
/// opens the object no more. A root opens without a key, but no reader of a listed root takes one whose name is closed
/// ([`UnitStore::name_is_closed`]), and the writer publishes a root only after its answer. The bytes of every other family
/// open, or have no claim that names their keyring.
fn late_send(family: KeyFamily) -> LateSend {
    match family {
        KeyFamily::Object | KeyFamily::CatalogPage | KeyFamily::ErasurePatch | KeyFamily::AdapterEvidence
            | KeyFamily::RootOfPositions => LateSend::Unreadable,
        KeyFamily::EraseLedger | KeyFamily::EraseProgress | KeyFamily::WrappedTokenKey | KeyFamily::HeldAnswer
            | KeyFamily::ManifestOfIds | KeyFamily::CollectionOfNames => LateSend::Readable,
    }
}

/// The observation must precede the reach and claim probes. Closing a newer
/// revision would silently authorize deletion against obsolete evidence.
pub struct RetirementProbe {
    mount: rtdb_blob::RegisterSpace,
    object: ObjectKey,
    register: ObjectKey,
    observed: (Admission, Tag),
    at: rtdb_blob::Observed,
}

impl RetirementProbe {
    pub async fn begin(store: &UnitStore, object: &ObjectKey) -> StorageResult<Self> {
        let register = admission_key(object)?;
        let initial = Admission::initial();
        let observed = match store.admission_mount().create(&register, initial.encode(&register)?).await? {
            CreateOutcome::Created(tag) => (initial, tag),
            CreateOutcome::Occupied => Admission::read(store, &register).await?
                .ok_or_else(|| Error::MissingObject(register.to_string()))?,
        };
        let at = rtdb_blob::Observed::now();
        Ok(Self { mount: store.admission_mount().clone(), object: object.clone(), register, observed, at })
    }

    pub fn object(&self) -> &ObjectKey { &self.object }

    pub fn has_pending_send(&self) -> bool {
        self.observed.0.pending()
    }

    /// Closes the name for a deletion that rests on what the store did not name, and uses the evidence up. Evidence
    /// about another object is refused. A reading that began before this probe answered may miss a protection taken in
    /// between, so the name stays open and a later pass reads again.
    pub async fn close_after(self, store: &UnitStore, unneeded: Unneeded) -> StorageResult<bool> {
        if !unneeded.names(&self.object) { return Err(Error::InvalidKey(self.object.to_string())); }
        if !unneeded.follows(self.at) { return Ok(false); }
        let late = late_send(KeyFamily::of(&self.object)?);
        self.close_name(store, late).await
    }

    /// [`Self::close_after`] for a name of a database that `ended` shows to be disposed. Nothing reads what an unanswered
    /// send stores there later, so it holds no name.
    pub async fn close_ended(self, store: &UnitStore, unneeded: Unneeded, ended: &Dated<bool>) -> StorageResult<bool> {
        if !unneeded.names(&self.object) { return Err(Error::InvalidKey(self.object.to_string())); }
        if !unneeded.follows(self.at) || decide_abandoned(unneeded, ended).is_none() { return Ok(false); }
        self.close_name(store, LateSend::Unreadable).await
    }

    /// Closes the name with no evidence, for a test that needs a closed name and decides nothing. Production has no such
    /// call.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn close(self, store: &UnitStore) -> StorageResult<bool> {
        let late = late_send(KeyFamily::of(&self.object)?);
        self.close_name(store, late).await
    }

    async fn close_name(self, store: &UnitStore, late: LateSend) -> StorageResult<bool> {
        let mount = store.admission_mount();
        if !store.shares_admission_mount(&self.mount) {
            return Err(Error::InvalidKey(self.object.to_string()));
        }
        let (state, tag) = self.observed;
        match state.closing(tag, late).ok_or_else(|| Error::ConflictingObject(self.register.to_string()))? {
            Closing::AlreadyClosed => Ok(true),
            Closing::Pending => Ok(false),
            Closing::Compare(tag, bytes) =>
                Ok(matches!(mount.replace(&self.register, &tag, stored(bytes)).await?, ReplaceOutcome::Replaced(_))),
        }
    }
}

/// One permit per physical create. Cancellation, process loss and unknown
/// replies leave the count outstanding. A later successful retry accounts
/// only for its own send, even when it found the expected bytes.
pub(crate) struct PendingCreate<'a> {
    store: &'a UnitStore,
    object: &'a ObjectKey,
}

impl PendingCreate<'_> {
    pub(crate) async fn answer(self, error: Option<&Error>) -> StorageResult<()> {
        if error.is_some_and(Error::is_unknown_write) {
            return Ok(());
        }
        self.store.change_admission(self.object, Change::Answer).await
    }
}

/// Read-only projection of a permanent admission. No observation here
/// authorizes closing an open name or recreating a missing register.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetirementState {
    Open,
    Owed,
    Settled,
}

impl UnitStore {
    pub async fn retirement_state(&self, object: &ObjectKey) -> StorageResult<RetirementState> {
        let register = admission_key(object)?;
        let (state, _) = Admission::read(self, &register).await?
            .ok_or_else(|| Error::MissingObject(register.to_string()))?;
        Ok(match state {
            Admission::Open { .. } => RetirementState::Open,
            Admission::Closed { .. } => RetirementState::Owed,
            Admission::Settled => RetirementState::Settled,
        })
    }

    /// Whether `object` was given up for good. What lies under such a name is on its way out, or a send that outlived the
    /// close stored it. A reader that found the object in a list asks after it read the bytes, and then a late object is
    /// always seen as one. A name without a register was never closed.
    pub async fn name_is_closed(&self, object: &ObjectKey) -> StorageResult<bool> {
        Ok(Admission::retired(&Admission::read(self, &admission_key(object)?).await?))
    }

    /// Return the fold only after explicit exhaustion of the inventory.
    /// Keep the accumulator in this future so a failed listing drops it.
    pub async fn fold_admission_names<T>(
        &self, directory: &ObjectKey, state: T, step: impl Fn(T, ObjectKey) -> T,
    ) -> StorageResult<T> {
        self.fold_admissions(directory, state, |state, name, _| step(state, name)).await
    }

    /// `step` also takes whether the name is settled.
    async fn fold_admissions<T>(
        &self, directory: &ObjectKey, mut state: T, step: impl Fn(T, ObjectKey, bool) -> T,
    ) -> StorageResult<T> {
        let root = ObjectKey::new(permanent::ADMISSION)?;
        let prefix = root.join(directory)?;
        let mut after = None;
        let mut cursors = rtdb_blob::object::ListingCursors::default();
        loop {
            let page = self.list_page(&prefix, after.as_ref(), rtdb_blob::DEFAULT_LIST_PAGE_LIMIT).await?;
            cursors.observe(page.next.as_ref(), Some(&prefix))?;
            for row in page.entries {
                let object = permanent::project(&row.key, &root, directory)
                    .map_err(|key| Error::UnsealedKeyFamily { key: key.to_string() })?
                    .ok_or_else(|| Error::InvalidKey(row.key.to_string()))?;
                state = step(state, object, listed_settled(&row));
            }
            after = page.next;
            if after.is_none() { return Ok(state); }
        }
    }

    /// The names under `directory` that the listing does not show as settled. No register is read, so one that is
    /// unavailable does not keep the other closed names from being revisited.
    pub async fn unsettled_names(&self, directory: &ObjectKey) -> StorageResult<Vec<ObjectKey>> {
        self.fold_admissions(directory, Vec::new(), |mut names, object, settled| {
            if !settled { names.push(object); }
            names
        }).await
    }

    /// A failed read cannot be treated as removal because these rows are never deleted.
    pub async fn unsettled_admissions(&self, directory: &ObjectKey) -> StorageResult<Vec<ObjectKey>> {
        let mut owed = Vec::new();
        for names in self.unsettled_names(directory).await?.chunks(ADMISSION_READS) {
            let states = futures::future::join_all(names.iter().map(|object| self.retirement_state(object))).await;
            for (object, state) in names.iter().zip(states) {
                if state? != RetirementState::Settled { owed.push(object.clone()); }
            }
        }
        Ok(owed)
    }

    pub(crate) fn shares_admission_mount(&self, other: &rtdb_blob::RegisterSpace) -> bool {
        let mount = self.admission_mount();
        mount.namespace() == other.namespace() && mount.prefix() == other.prefix()
    }

    /// Announces one send under `object`. Every object that has an admission is created through this. A name that is its own
    /// announcement is asked for the mark of its database afterwards, so a disposal that wrote the mark lists the name or
    /// this refuses. A refused send never leaves, so it is answered.
    pub(crate) async fn begin_create<'a>(&'a self, object: &'a ObjectKey) -> StorageResult<PendingCreate<'a>> {
        self.change_admission(object, Change::Send).await?;
        let pending = PendingCreate { store: self, object };
        if let Err(refused) = require_open_name_owner(self, object).await {
            pending.answer(None).await?;
            return Err(refused);
        }
        Ok(pending)
    }

    /// Every admission, including the first, installs a positive revision.
    /// Readers of the pending hold and the caller race on this same name.
    pub async fn admit_object(&self, object: &ObjectKey) -> StorageResult<()> {
        self.change_admission(object, Change::Admit).await
    }

    /// A delayed transfer cannot overwrite a recovery tombstone. Its destination
    /// stays owed through closure even if the transfer never returns.
    pub(crate) async fn register_transfer(&self, object: &ObjectKey, bucket: &str) -> StorageResult<()> {
        if !admission::destination(bucket) { return Err(Error::InvalidKey(object.to_string())); }
        self.change_admission(object, Change::Ship(bucket)).await
    }

    /// Whether a transfer of `object` to `bucket` was registered. Every transfer registers before it sends, so without one the
    /// bucket holds no copy.
    pub(crate) async fn transfer_registered(&self, object: &ObjectKey, bucket: &str) -> StorageResult<bool> {
        let sample = Admission::read(self, &admission_key(object)?).await?;
        Ok(matches!(sample, Some((Admission::Open { target: RecoveryTarget::Bucket(held), .. }, _)) if held == bucket))
    }

    pub(crate) async fn require_local_history(&self, object: &ObjectKey) -> StorageResult<()> {
        match Admission::read(self, &admission_key(object)?).await? {
            None | Some((Admission::Open { target: RecoveryTarget::Local, .. }, _)) => Ok(()),
            _ => Err(Error::ConflictingObject(object.to_string())),
        }
    }

    async fn change_admission(&self, object: &ObjectKey, change: Change<'_>) -> StorageResult<()> {
        let key = admission_key(object)?;
        let conflict = || Error::ConflictingObject(object.to_string());
        let mut backoff = self.cas_backoff();
        loop {
            backoff.wait().await;
            let sample = Admission::read(self, &key).await?;
            // An answer to a closed name refuses the upload, so nothing publishes it.
            if matches!(change, Change::Admit | Change::Send | Change::Answer) {
                Admission::require_open(object, &sample)?;
            }
            let (tag, bytes) = Admission::edit(sample, change).ok_or_else(conflict)?;
            let bytes = stored(bytes);
            let mount = self.admission_mount();
            let installed = match tag {
                None => matches!(mount.create(&key, bytes).await?, CreateOutcome::Created(_)),
                Some(tag) => matches!(mount.replace(&key, &tag, bytes).await?, ReplaceOutcome::Replaced(_)),
            };
            if installed { return Ok(()); }
        }
    }

    pub(crate) async fn require_open_name(&self, object: &ObjectKey) -> StorageResult<()> {
        let key = admission_key(object)?;
        Admission::require_open(object, &Admission::read(self, &key).await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ephemeral::{WitnessChange, WitnessFence};
    use rtdb_blob::{BlobStore as _, StorageRoot, memory::MemoryBlobStore};

    #[test]
    fn listing_recovers_only_names_in_the_gate_and_the_requested_subtree() {
        let root = ObjectKey::new(permanent::ADMISSION).unwrap();
        let project = |raw: &str, directory: &str| {
            let row = ObjectKey::new(format!("{}/{raw}", root.as_str())).unwrap();
            permanent::project(&row, &root, &ObjectKey::new(directory).unwrap())
        };
        let page = ObjectKey::new("catalog/δ/1").unwrap();
        assert_eq!(project(page.as_str(), "catalog/δ"), Ok(Some(page.clone())));
        assert_eq!(project(page.as_str(), "catalog/δ2"), Ok(None));
        assert_eq!(project("collection/plain", "collection"), Ok(None));
        assert_eq!(project("keys/internal", "catalog"), Ok(None));
        assert_eq!(project("other/name", "other"), Err(ObjectKey::new("other/name").unwrap()));
    }

    #[test]
    fn only_a_closed_sample_can_pay_and_keeps_its_target_and_tag() {
        let missing = || None::<(Admission, u64)>;
        let open = || Some((Admission::initial(), 3u64));
        let settled = || Some((Admission::Settled, 5u64));
        assert!(matches!(Admission::payment(missing(), Request::Resume), Payment::Missing));
        assert!(matches!(Admission::payment(missing(), Request::Retire), Payment::Held));
        assert!(matches!(Admission::payment(open(), Request::Resume), Payment::Skip));
        assert!(matches!(Admission::payment(open(), Request::Retire), Payment::Held));
        assert!(matches!(Admission::payment(settled(), Request::Resume), Payment::Skip));
        assert!(matches!(Admission::payment(settled(), Request::Retire), Payment::Verify));
        for request in [Request::Resume, Request::Retire] {
            let target = RecoveryTarget::Bucket("original".into());
            let state = Some((Admission::Closed { target }, 4u64));
            assert!(matches!(Admission::payment(state, request),
                Payment::Erase(RecoveryTarget::Bucket(bucket), 4) if bucket == "original"));
        }
    }

    #[tokio::test]
    async fn rejected_names_leave_neither_claim_nor_permanent_admission() {
        use crate::page_view::{PageView, PatchPage};
        use crate::publication::claims::{ClaimName, Claimant};

        let store = crate::memory::units();
        let home = ObjectKey::new(permanent::ADMISSION).unwrap();
        let catalog = ObjectKey::new("catalog/a/0").unwrap();
        let patch = PatchPage { patch: ObjectKey::new("data/d/patches/a").unwrap(), page: 0 };
        let overlay = PageView::new(catalog, [(0, patch)].into()).unwrap().key().unwrap();
        for object in [
            ObjectKey::new("collection/root").unwrap(),
            ObjectKey::new("data/d/adapter-seals/issuer/manifest").unwrap(),
            ObjectKey::new("held-answers/db/cut/digest").unwrap(),
            ObjectKey::new("unknown/name").unwrap(),
            overlay,
        ] {
            let register = home.join(&object).unwrap();
            let database = uuid::Uuid::nil();
            let claimant = Claimant::LogTail { position: 1, projected: rtdb_value::coord::Version(0) };
            let claim = ClaimName::encode(database, claimant, None, &object).unwrap();
            let name = ClaimName { database, claimant, ring: None, object: object.clone() };
            assert!(name.publish(&store).await.is_err());
            assert!(store.admit_object(&object).await.is_err());
            assert!(RetirementProbe::begin(&store, &object).await.is_err());
            assert!(store.get_tagged(&claim).await.unwrap().is_none());
            assert!(store.get_tagged(&register).await.unwrap().is_none());
        }
    }

    #[tokio::test]
    async fn the_last_revision_stays_available_for_the_pending_reply() {
        let leaf = MemoryBlobStore::content_tagged("last-reply");
        let store = crate::memory::units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings());
        let object = ObjectKey::new("data/d/erase-ledger/00000000000000000000000000000001/9").unwrap();
        let key = admission_key(&object).unwrap();
        let before = Admission::Open { revision: u64::MAX - 2, sends: 0, target: RecoveryTarget::Local };
        let bytes = before.encode(&key).unwrap();
        assert!(matches!(store.admission_mount().create(&key, bytes).await.unwrap(), CreateOutcome::Created(_)));

        let stale = RetirementProbe::begin(&store, &object).await.unwrap();
        let send = store.begin_create(&object).await.unwrap();
        let active = RetirementProbe::begin(&store, &object).await.unwrap();
        assert!(active.has_pending_send());
        assert!(!active.close(&store).await.unwrap());
        assert!(store.begin_create(&object).await.is_err());
        assert!(store.admit_object(&object).await.is_err());
        assert!(store.register_transfer(&object, "other").await.is_err());
        send.answer(None).await.unwrap();
        assert!(matches!(
            Admission::read(&store, &key).await.unwrap(),
            Some((Admission::Open { revision: u64::MAX, sends: 0, .. }, _))
        ));
        assert!(!stale.close(&store).await.unwrap());
        assert!(matches!(store.begin_create(&object).await, Err(Error::ConflictingObject(_))));
        assert!(matches!(store.admit_object(&object).await, Err(Error::ConflictingObject(_))));
        assert!(RetirementProbe::begin(&store, &object).await.unwrap().close(&store).await.unwrap());
        assert_eq!(Anomaly::from(store.admit_object(&object).await.unwrap_err()).code, ADMISSION_CLOSED);
    }

    #[tokio::test]
    async fn an_admission_register_of_another_version_opens_and_closes_nothing() {
        let leaf = MemoryBlobStore::content_tagged("other-admission");
        let store = crate::memory::units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings());
        let record = Admission::initial().payload().unwrap();
        for (index, other) in [record.clone(), [b"rtdb/object-admission/v2\0".as_slice(), &record].concat()].into_iter().enumerate() {
            let object = ObjectKey::new(format!("catalog/other-{index}")).unwrap();
            let key = admission_key(&object).unwrap();
            assert!(matches!(store.admission_mount().create(&key, other.into()).await.unwrap(), CreateOutcome::Created(_)));
            assert!(matches!(store.admit_object(&object).await, Err(Error::ConflictingObject(_))));
            assert!(matches!(store.require_open_name(&object).await, Err(Error::ConflictingObject(_))));
            assert!(RetirementProbe::begin(&store, &object).await.is_err());
        }
    }

    #[tokio::test]
    async fn only_a_valid_terminal_sample_permits_selecting_another_name() {
        let leaf = MemoryBlobStore::content_tagged("terminal-admission");
        let store = crate::memory::units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings());
        for (index, terminal) in [Admission::Closed { target: RecoveryTarget::Local }, Admission::Settled]
            .into_iter().enumerate()
        {
            let object = ObjectKey::new(format!("catalog/terminal-{index}")).unwrap();
            let key = admission_key(&object).unwrap();
            let bytes = terminal.encode(&key).unwrap();
            assert!(matches!(store.admission_mount().create(&key, bytes).await.unwrap(), CreateOutcome::Created(_)));
            for error in [
                store.require_open_name(&object).await.unwrap_err(),
                store.admit_object(&object).await.unwrap_err(),
                store.begin_create(&object).await.err().unwrap(),
            ] {
                assert!(!error.is_unknown_write());
                assert_eq!(Anomaly::from(error).code, ADMISSION_CLOSED);
            }
            assert!(matches!(store.register_transfer(&object, "other").await, Err(Error::ConflictingObject(_))));
        }
    }

    #[test]
    fn exact_admission_records_refuse_truncation_or_a_different_lifecycle() {
        let local = RecoveryTarget::Local;
        let bucket = || RecoveryTarget::Bucket("é".to_owned());
        let decode = |bytes: &[u8]| Admission::restore(bytes, |raw| std::str::from_utf8(raw).ok().map(str::to_owned));
        for (state, expected) in [
            (Admission::initial(), vec![10, 0, 0, 0]),
            (Admission::Open { revision: 128, sends: 7, target: bucket() }, vec![10, 2, 0xc3, 0xa9, 128, 1, 7]),
            (Admission::Closed { target: local }, vec![18, 0]),
            (Admission::Closed { target: bucket() }, vec![18, 2, 0xc3, 0xa9]),
            (Admission::Settled, vec![0]),
        ] {
            let bytes = state.payload().unwrap();
            assert_eq!(bytes, expected);
            assert_eq!(decode(&bytes).unwrap().payload().unwrap(), expected);
            // A new state has to say here whether a pass may skip it by its size, and then belongs in the table above.
            let skipped = match &state {
                Admission::Settled => true,
                Admission::Open { .. } | Admission::Closed { .. } => false,
            };
            assert_eq!(Admission::settled_length(bytes.len() as u64), skipped);
            for end in 0..bytes.len() { assert!(decode(&bytes[..end]).is_none()); }
            for tag in [0, 10, 18, 255] {
                if tag == bytes[0] { continue; }
                let mut other = bytes.clone();
                other[0] = tag;
                assert!(decode(&other).is_none());
            }
            let mut extended = bytes;
            extended.push(0);
            assert!(decode(&extended).is_none());
        }
        let wide = Admission::Open { revision: 1 << 63, sends: 1 << 56, target: bucket() };
        assert_eq!(wide.payload().unwrap().len(), 2 + 2 + 19);
        let empty = Admission::Closed { target: RecoveryTarget::Bucket(String::new()) };
        assert!(empty.payload().is_none());
    }

    #[tokio::test]
    async fn malformed_admission_counters_and_destinations_cannot_authorize_retirement() {
        let leaf = MemoryBlobStore::content_tagged("invalid-admission");
        let store = crate::memory::units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings());
        let mut exhausted = vec![10, 0];
        rtdb_value::varint::append(&mut exhausted, u64::MAX);
        exhausted.push(1);
        for (index, invalid) in [
            vec![10, 0, 0, 1],
            exhausted,
            vec![10, 1, b'x', 1, 1],
            vec![18, 1, 0xff],
            vec![10, 0, 0x80, 0, 0],
            vec![18, 0, 0, 0],
            vec![0, 0],
            vec![],
        ].into_iter().enumerate() {
            let object = ObjectKey::new(format!("catalog/invalid-{index}")).unwrap();
            let key = admission_key(&object).unwrap();
            let bytes = Bytes::from(invalid);
            assert!(matches!(store.admission_mount().create(&key, bytes).await.unwrap(), CreateOutcome::Created(_)));
            assert!(matches!(RetirementProbe::begin(&store, &object).await, Err(Error::ConflictingObject(_))));
            assert!(matches!(store.admit_object(&object).await, Err(Error::ConflictingObject(_))));
        }
    }

    #[tokio::test]
    async fn a_pass_reads_every_name_that_is_not_settled_and_no_settled_one() {
        let leaf = MemoryBlobStore::content_tagged("settled-names");
        let store = crate::memory::units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings());
        let directory = ObjectKey::new("catalog").unwrap();
        let name = |at: u32| ObjectKey::new(format!("catalog/{at}")).unwrap();
        let (_, deletion) = leaf.open_with_retirement(&StorageRoot::root()).unwrap();
        let retirement = ObjectRetirement::new(Arc::new(deletion));
        for at in 1..=40 {
            store.admit_object(&name(at)).await.unwrap();
            assert!(RetirementProbe::begin(&store, &name(at)).await.unwrap().close(&store).await.unwrap());
        }
        // A pass that stops after the close leaves the name closed, at any place of the order.
        for at in (1..=40).filter(|at| *at != 7) { retirement.retire(&store, &name(at)).await.unwrap(); }
        assert_eq!(store.unsettled_names(&directory).await.unwrap(), [name(7)]);
        // A name that is opened late sorts below every settled one.
        store.admit_object(&name(0)).await.unwrap();
        let reopened = crate::memory::units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings());
        assert_eq!(reopened.unsettled_admissions(&directory).await.unwrap(), [name(0), name(7)]);
        // A register that no pass can read stops only a pass that reads it.
        let damaged = |body: &[u8]| Bytes::from([ADMISSION_REGISTER, body].concat());
        let mount = store.admission_mount();
        mount.create(&admission_key(&name(41)).unwrap(), damaged(&[99])).await.unwrap();
        assert_eq!(store.unsettled_admissions(&directory).await.unwrap(), [name(0), name(7)], "a settled size is not read");
        mount.create(&admission_key(&name(42)).unwrap(), damaged(&[99, 99])).await.unwrap();
        assert!(store.unsettled_admissions(&directory).await.is_err());
    }

    #[tokio::test]
    async fn lost_erase_reply_keeps_both_fences_across_reopen() {
        let leaf = MemoryBlobStore::content_tagged("retired");
        let open = || crate::memory::units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings());
        let store = open();
        let db = uuid::Uuid::nil();
        let object = ObjectKey::new("catalog/retired").unwrap();
        let (_, deletion) = leaf.open_with_retirement(&StorageRoot::root()).unwrap();
        let retirement = ObjectRetirement::new(Arc::new(deletion));
        store.change_witness_fence(db, WitnessChange::Purge).await.unwrap();
        leaf.create(&crate::unit_name::stored_key(&object).unwrap(), Bytes::from_static(b"sealed")).await.unwrap();
        store.admit_object(&object).await.unwrap();
        assert!(RetirementProbe::begin(&store, &object).await.unwrap().close(&store).await.unwrap());
        // The provider applies the erase. No caller records the response.
        retirement.0.erase(rtdb_blob::FamilySpace::Unit, &object).await.unwrap();
        let reopened = open();
        for key in [admission_key(&object).unwrap(), WitnessFence::key(db).unwrap()] {
            let (bytes, tag) = reopened.get_tagged(&key).await.unwrap().unwrap();
            assert!(matches!(reopened.create(&key, Bytes::new()).await, Err(Error::InvalidKey(_))));
            assert!(matches!(reopened.put(&key, bytes.clone()).await, Err(Error::InvalidKey(_))));
            assert!(reopened.replace(&key, &tag, Bytes::new()).await.is_err());
            assert!(reopened.delete_tagged(&key, &tag).await.is_err());
            assert!(reopened.delete(&key).await.is_err());
            assert!(retirement.retire(&reopened, &key).await.is_err());
            assert_eq!(reopened.get_tagged(&key).await.unwrap().unwrap().0, bytes);
        }
        assert!(reopened.admit_object(&object).await.is_err());
        let directory = ObjectKey::new("catalog").unwrap();
        assert_eq!(reopened.unsettled_admissions(&directory).await.unwrap(), [object.clone()]);
        retirement.retire(&reopened, &object).await.unwrap();
        assert!(open().unsettled_admissions(&directory).await.unwrap().is_empty());
        assert!(reopened.begin_create(&object).await.is_err());
    }
}
