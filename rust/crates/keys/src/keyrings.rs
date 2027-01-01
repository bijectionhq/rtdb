//! The key home as the unit store reaches it: one keyring per publication, sealed under its fork family's
//! lineage key.
//!
//! - [`UnitKeyrings`] resolves the keyring a unit's header names, and keeps it for at most [`L_KEY`] on the boot-time
//!   lease clock, checked before every use, so a puncture or a retired keyring stops opening on every node within it.
//! - [`PublicationKeys`] is one publication's keyring as its writer fills it: created, create-only, before the first
//!   object it covers is uploaded. Publication registers its own names in one update.
//!   Adoption registers the winning seal on its original keyring before returning.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use bijection_effects::{Entropy, Monotonic};
#[cfg(feature = "key-home")]
use rtdb_value::error::Anomaly;
use uuid::Uuid;
pub use bijection_effects::Key32;

/// Maximum life of a cached publication key, measured on the lease clock.
pub const L_KEY: Duration = Duration::from_secs(30);
/// Maximum interval between checks for a key that has been withdrawn.
pub const KEY_WATCH: Duration = Duration::from_secs(5);

/// A cache uses the end of time once its suspend-aware clock stops answering.
/// No existing or newly issued key lease can be live at that point.
pub trait KeyLeaseTime: Send + Sync {
    fn now(&self) -> Duration;
}

impl KeyLeaseTime for bijection_effects::LeaseClock {
    fn now(&self) -> Duration { self.now().unwrap_or(Duration::MAX) }
}

#[cfg(feature = "key-home")]
pub fn key_lease_time(runtime: &keyhome::KeyRuntime) -> Arc<dyn KeyLeaseTime> {
    Arc::new(bijection_effects::LeaseClock::new(runtime.monotonic.clone()))
}
#[cfg(feature = "key-home")]
pub(crate) use swap_answer::HomeRefusal;

#[cfg(feature = "key-home")]
mod custody;
#[cfg(feature = "key-home")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod edit_step;
mod ggm;
#[cfg(feature = "key-home")]
mod keyring;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod keyrings_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lease_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod slot_users;
pub(crate) mod leases;
use leases::{Leases, ends_by, runs};
#[cfg(feature = "key-home")]
mod lineage_secrets;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ordinal_step;
mod page;
#[cfg(feature = "key-home")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ring_step;
#[cfg(feature = "key-home")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod swap_answer;

pub use ggm::{Leaf, LeafError, PAGE_BITS};
#[cfg(feature = "key-home")]
pub use keyring::{CondemnedRing, KeptRing, RingInventory};
#[cfg(feature = "key-home")]
pub use lineage_secrets::{HomeMedium, LineageSecrets, PublicationKeyHome, ReplicaLineageKeys};
#[cfg(feature = "key-home")]
pub(crate) use lineage_secrets::held_state;
pub use page::PageKey;
#[cfg(feature = "key-home")]
use edit_step::SuccessorStep;
#[cfg(feature = "key-home")]
use keyring::{KeyringName, Keyrings, Mutation, Settled, SwapClosure, UpdateOutcome};
#[cfg(feature = "key-home")]
use keyrings_step::{BatchEditGate, Write};
use ordinal_step::{Ordinal, Stored};
#[cfg(feature = "key-home")]
use ring_step::{Bind, Copies};
use {crate::names::KeyringId, crate::names::LineageId, crate::names::UnitSeal};

use rtdb_unit_contract::{error::Error, key::ObjectKey, error::Result};
use rtdb_storage_encoding::ordered_hex::hex_bytes;

/// What replaces `leaf`'s page for the databases in `scope`: entry `page` of the patch object `patch`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Successor {
    pub patch: String,
    pub page: u32,
    /// The database whose lineage subtree the successor applies to: that database and every descendant of it.
    pub scope: [u8; 16],
    /// The segment ordinal of `scope` the erase job recorded it under, so that which segment named a patch is read from
    /// the compare-and-swap that named it, not from the patch's tag.
    pub segment: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Keyring {
    /// Every swap generation up to this one is closed: no erase at or below it changes the keyring. It only rises.
    closed_through: u64,
    cover: ggm::Cover,
    punctures: BTreeSet<ggm::Subtree>,
    successors: BTreeMap<Leaf, BTreeSet<Successor>>,
    /// The name of each object the keyring covers, by ordinal, so that a whole object is found without listing.
    names: BTreeMap<u32, String>,
}

impl Keyring {
    pub fn page_key(&self, leaf: Leaf) -> std::result::Result<PageKey, LeafError> {
        Ok(PageKey::derive(&self.cover.leaf(leaf)?, leaf))
    }
}

/// The plaintext lineage key of one source fork family, from the recovery-region replica of the source key home.
/// Only this crate reads its bytes, to wrap it under the replacement Cell's key home.
#[derive(PartialEq)]
pub struct LineageKey {
    founder: Uuid,
    key: Key32,
}

impl LineageKey {
    pub fn new(founder: Uuid, key: Key32) -> Self {
        Self { founder, key }
    }

    /// The founder whose fork family the key belongs to: the certified bucket's founder.
    pub fn founder(&self) -> Uuid {
        self.founder
    }
}

impl std::fmt::Debug for LineageKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("LineageKey").field("founder", &self.founder).finish_non_exhaustive()
    }
}

/// Preserve the storage outcome, including a write whose acknowledgement was lost.
#[cfg(feature = "key-home")]
pub fn custody_error(key: impl Into<String>, error: keyhome::Error) -> Anomaly {
    home_error(key.into(), error).into()
}

/// A punctured family secret means the last member has gone.
#[cfg(feature = "key-home")]
pub fn lineage_error(founder: Uuid, error: keyhome::Error) -> Anomaly {
    match home_refusal(&error) {
        HomeRefusal::Retired => Anomaly::from_code(crate::errors::LINEAGE_DESTROYED,
            format!("The fork family of {founder} was destroyed with its last member")),
        HomeRefusal::Missing | HomeRefusal::Busy | HomeRefusal::Unanswered | HomeRefusal::Other => {
            custody_error(format!("lineage of {founder}"), error)
        }
    }
}

/// `error`, met while sealing or opening `object`, as a storage error.
#[cfg(feature = "key-home")]
pub fn key_error(object: &ObjectKey, error: keyhome::Error) -> Error {
    home_error(object.to_string(), error)
}

#[cfg(feature = "key-home")]
fn home_error_tag(error: &keyhome::Error) -> keyrings_step::HomeErrorTag {
    use {keyhome::Error as E, keyrings_step::HomeErrorTag as Tag};
    match error {
        E::Unavailable(_) => Tag::Unavailable,
        E::Unsettled(_) => Tag::Unsettled,
        E::Busy(_) => Tag::Busy,
        E::Conflict => Tag::Conflict,
        E::Punctured | E::Denied { .. } | E::NotFound(_) | E::Corrupt(_) | E::Diverged(_)
        | E::Unsupported(_) | E::Versioned(_) | E::Invalid(_) => home_rejection_tag(error),
    }
}

#[cfg(feature = "key-home")]
fn home_rejection_tag(error: &keyhome::Error) -> keyrings_step::HomeErrorTag {
    use keyrings_step::HomeErrorTag as Tag;
    match error {
        keyhome::Error::Punctured => Tag::Punctured,
        keyhome::Error::Denied { .. } => Tag::Denied,
        keyhome::Error::NotFound(_) => Tag::NotFound,
        _ => Tag::Integrity,
    }
}

#[cfg(feature = "key-home")]
fn home_availability_error(key: String, error: keyhome::Error) -> Error {
    match error {
        keyhome::Error::Unavailable(message) => Error::Remote { key, message },
        keyhome::Error::Unsettled(message) => Error::KeyHomeUnsettled { key, message },
        keyhome::Error::Busy(message) => Error::KeyHomeBusy { key, message },
        keyhome::Error::Conflict => Error::KeyHomeConflict { key },
        other => Error::KeyHomeInvalid { key, reason: other.to_string() },
    }
}

#[cfg(feature = "key-home")]
fn home_integrity_error(key: String, error: keyhome::Error) -> Error {
    match error {
        keyhome::Error::Corrupt(reason) | keyhome::Error::Diverged(reason) => Error::KeyHomeDamaged { key, reason },
        keyhome::Error::Unsupported(reason) => Error::Unsupported(reason),
        keyhome::Error::Versioned(bucket) => Error::Unsupported(format!("Key-home bucket {bucket} retains versions")),
        keyhome::Error::Invalid(reason) => Error::KeyHomeInvalid { key, reason },
        other => Error::KeyHomeInvalid { key, reason: other.to_string() },
    }
}

#[cfg(feature = "key-home")]
fn home_protocol_error(key: String, error: keyhome::Error) -> Error {
    match error {
        keyhome::Error::Punctured => Error::KeyPunctured { key },
        keyhome::Error::Denied { operation, object } => Error::PermissionDenied {
            key: object, message: format!("The key home denied {}", operation.name()),
        },
        keyhome::Error::NotFound(_) => Error::UnitKeyMissing { key },
        other => Error::KeyHomeInvalid { key, reason: other.to_string() },
    }
}

#[cfg(feature = "key-home")]
fn home_error(key: String, error: keyhome::Error) -> Error {
    match keyrings_step::home_error_class(home_error_tag(&error)) {
        keyrings_step::HomeErrorClass::Availability => home_availability_error(key, error),
        keyrings_step::HomeErrorClass::Integrity => home_integrity_error(key, error),
        keyrings_step::HomeErrorClass::Protocol => home_protocol_error(key, error),
    }
}

#[cfg(feature = "key-home")]
fn keyring_error(ring: KeyringId, error: keyhome::Error) -> Error {
    home_error(format!("keyring {}", hex_bytes(&ring.keyring)), error)
}

#[cfg(feature = "key-home")]
pub(crate) fn home_refusal(error: &keyhome::Error) -> HomeRefusal {
    match keyrings_step::home_refusal_class(home_error_tag(error)) {
        keyrings_step::HomeRefusalClass::Missing => HomeRefusal::Missing,
        keyrings_step::HomeRefusalClass::Retired => HomeRefusal::Retired,
        keyrings_step::HomeRefusalClass::Busy => HomeRefusal::Busy,
        keyrings_step::HomeRefusalClass::Unanswered => HomeRefusal::Unanswered,
        keyrings_step::HomeRefusalClass::Other => HomeRefusal::Other,
    }
}

fn expired_keyring_read(object: &ObjectKey) -> Error {
    Error::KeyLeaseExpired { key: object.to_string() }
}

#[cfg(feature = "key-home")]
fn keyring_name(id: [u8; 16]) -> KeyringName {
    KeyringName::of_id(id)
}

// Only the lease slot owns this list. Readers hold weak references so outstanding
// reads cannot extend a lease or retain key material after a local puncture.
type Eviction = dyn Fn() + Send + Sync;

#[derive(Default)]
struct Dependents(Vec<std::sync::Weak<Eviction>>);

impl Drop for Dependents {
    fn drop(&mut self) {
        for evict in self.0.iter().filter_map(std::sync::Weak::upgrade) {
            evict();
        }
    }
}

#[derive(Clone)]
pub struct RangeLease {
    active: std::sync::Weak<()>,
    dependents: std::sync::Weak<parking_lot::Mutex<Dependents>>,
    clock: Arc<dyn KeyLeaseTime>,
    until: Duration,
}

impl RangeLease {
    pub fn until(&self) -> Duration { self.until }

    pub fn live(&self) -> bool {
        self.active.strong_count() != 0 && runs(self.clock.now(), self.until)
    }

    /// The cache keeps the callback alive only as long as it retains the page.
    pub fn on_expiry(&self, evict: &Arc<Eviction>) -> bool {
        let Some(owner) = self.dependents.upgrade() else { return false };
        let mut entries = owner.lock();
        if !self.live() { return false; }
        if entries.0.len() == entries.0.capacity() {
            entries.0.retain(|entry| entry.strong_count() != 0);
        }
        entries.0.push(Arc::downgrade(evict));
        true
    }
}

/// What a lease slot holds for as long as the lease runs. Dropping its last copy ends every [`RangeLease`] of it, then
/// runs their evictions, so an eviction always finds the lease ended.
#[derive(Clone, Default)]
pub struct LeaseOwner {
    // Registration can briefly hold the list while a concurrent puncture
    // drops the slot. Keep liveness independent of that temporary reference.
    // Fields drop in this order.
    active: Arc<()>,
    dependents: Arc<parking_lot::Mutex<Dependents>>,
}

impl LeaseOwner {
    pub fn lease(&self, clock: &Arc<dyn KeyLeaseTime>, until: Duration) -> RangeLease {
        RangeLease {
            active: Arc::downgrade(&self.active),
            dependents: Arc::downgrade(&self.dependents),
            clock: Arc::clone(clock),
            until,
        }
    }
}

#[derive(Clone)]
struct HeldRing {
    keyring: Arc<Keyring>,
    owner: LeaseOwner,
}

impl HeldRing {
    fn open(self, clock: &Arc<dyn KeyLeaseTime>, until: Duration) -> (Arc<Keyring>, RangeLease) {
        let lease = self.owner.lease(clock, until);
        (self.keyring, lease)
    }
}

/// Fix key generation, CAS backoff and cleanup to the same runtime at open.
#[cfg(feature = "key-home")]
pub fn key_runtime(effects: &rtdb_effects::Effects) -> keyhome::KeyRuntime {
    keyhome::KeyRuntime { monotonic: effects.monotonic().clone(), entropy: effects.entropy().clone() }
}

/// Live directory heads have no published units. Only a home can open or create a publication.
enum Source {
    Live { monotonic: Arc<dyn Monotonic>, entropy: Arc<dyn Entropy> },
    #[cfg(feature = "key-home")]
    Home(Keyrings),
}

/// Passive key access and lease cache for one unit store.
pub struct UnitKeyrings {
    source: Source,
    clock: Arc<dyn KeyLeaseTime>,
    leases: Leases<KeyringId, HeldRing>,
}

impl UnitKeyrings {
    /// Directory heads use the clock and entropy ports without publishing sealed units.
    pub fn live(effects: &rtdb_effects::Effects) -> Self {
        let clock: Arc<dyn KeyLeaseTime> = Arc::new(bijection_effects::LeaseClock::new(effects.monotonic().clone()));
        Self {
            leases: Leases::new(clock.clone(), effects.monotonic().clone()),
            source: Source::Live { monotonic: effects.monotonic().clone(), entropy: effects.entropy().clone() },
            clock,
        }
    }

    pub fn entropy(&self) -> &Arc<dyn Entropy> {
        match &self.source {
            Source::Live { entropy, .. } => entropy,
            #[cfg(feature = "key-home")]
            Source::Home(rings) => &rings.lineages.home().runtime().entropy,
        }
    }

    pub fn monotonic(&self) -> &Arc<dyn Monotonic> {
        match &self.source {
            Source::Live { monotonic, .. } => monotonic,
            #[cfg(feature = "key-home")]
            Source::Home(rings) => &rings.lineages.home().runtime().monotonic,
        }
    }

    fn require_publication(&self) -> Result<()> {
        let home = match &self.source {
            Source::Live { .. } => None,
            #[cfg(feature = "key-home")]
            Source::Home(_) => Some(()),
        };
        keyrings_step::publication_home(home).map_err(|_| Self::unpublished())
    }

    fn unpublished() -> Error {
        Error::Unsupported("A live-only store has no publication key home".into())
    }
}

#[cfg(feature = "key-home")]
impl UnitKeyrings {
    pub fn new(lineages: Arc<LineageSecrets>) -> Self {
        let clock = lineages.clock().clone();
        Self::with_clock(lineages, clock)
    }

    pub fn runtime(&self) -> Result<keyhome::KeyRuntime> {
        Ok(self.lineages()?.home().runtime().clone())
    }

    pub fn with_clock(lineages: Arc<LineageSecrets>, clock: Arc<dyn KeyLeaseTime>) -> Self {
        Self {
            leases: Leases::new(Arc::clone(&clock), lineages.home().runtime().monotonic.clone()),
            source: Source::Home(Keyrings::new(lineages)),
            clock,
        }
    }

    fn home(&self) -> Result<&Keyrings> {
        let home = match &self.source {
            Source::Live { .. } => None,
            Source::Home(rings) => Some(rings),
        };
        keyrings_step::publication_home(home).map_err(|_| Self::unpublished())
    }

    pub fn lineages(&self) -> Result<&Arc<LineageSecrets>> {
        Ok(&self.home()?.lineages)
    }
}

impl UnitKeyrings {
    /// Brings the recovery region's copy of `ring` up to the serving region's, through the key home, and answers where
    /// the two stand (round 28 G4). Every revision of a keyring keeps every puncture before it, so a puncture read in
    /// `ring` before this answers [`KeyringRegions::Live`] is in both regions; [`KeyringRegions::Retired`] means both
    /// hold its tombstone. It reads no key material.
    pub async fn settle(&self, ring: KeyringId) -> Result<KeyringRegions> {
        match (&self.source, ring) {
            (Source::Live { .. }, ..) => Err(Self::unpublished()),
            #[cfg(feature = "key-home")]
            (Source::Home(rings), ring) => Self::regions(ring, rings.settle(ring.lineage, &keyring_name(ring.keyring)).await),
        }
    }
}

#[cfg(feature = "key-home")]
impl UnitKeyrings {
    /// Current closed swap generation floor for `ring` in the key home: `0` where no floor is set or the ring is
    /// absent or retired, since no floor then refuses a swap generation. A key home that cannot answer keeps its own
    /// refusal ([`key_error`]): busy, unsettled and unavailable stay distinct.
    pub async fn swap_closed_through(&self, ring: KeyringId) -> Result<u64> {
        let name = keyring_name(ring.keyring);
        match self.home()?.closed_through(ring.lineage, &name).await {
            Ok(floor) => Ok(keyrings_step::closed_floor_or_zero(floor)),
            Err(error) if swap_answer::proves_no_floor(home_refusal(&error)) => Ok(0),
            Err(error) => Err(keyring_error(ring, error)),
        }
    }

    /// Fence registered swaps without waiting on the very lease slot a paused sender may hold.
    /// Only a completed follow yields evidence. None leaves the same closure owed on restart.
    pub async fn close_swaps(&self, ring: KeyringId, through: std::num::NonZeroU64) -> Result<Option<ClosedSwaps>> {
        let result = self.home()?.close_swaps(ring.lineage, &keyring_name(ring.keyring), through).await;
        Ok(Self::closure_result(ring, result)?.map(|closure| ClosedSwaps { ring, through, closure }))
    }

    /// After closing the entire cohort, confirm that both regions hold the closure in the current revision of its keyring.
    /// A keyring that was gone when it closed stays gone.
    pub async fn confirm_swaps(&self, closed: &ClosedSwaps) -> Result<bool> {
        let &ClosedSwaps { ring, through, closure } = closed;
        if closure == SwapClosure::Gone { return Ok(true); }
        if rtdb_buggify::buggify!("keys::delay_swap_confirmation") {
            rtdb_effects::yield_now().await;
        }
        let result = self.home()?.confirm_swaps(ring.lineage, &keyring_name(ring.keyring), through).await;
        Ok(Self::closure_result(ring, result)?.is_some())
    }

    fn closure_result<T>(ring: KeyringId, result: keyhome::Result<T>) -> Result<Option<T>> {
        match result {
            Ok(evidence) => Ok(Some(evidence)),
            Err(error) if swap_answer::leaves_closure_owed(home_refusal(&error)) => Ok(None),
            Err(error) => Err(keyring_error(ring, error)),
        }
    }

    fn regions(ring: KeyringId, result: keyhome::Result<Settled>) -> Result<KeyringRegions> {
        match result {
            Ok(Settled::Live) => Ok(KeyringRegions::Live),
            Ok(Settled::Retired) => Ok(KeyringRegions::Retired),
            Err(error) => match ring_step::copies(home_refusal(&error)) {
                // The serving region out of reach, the recovery region refusing the copy, or contention: either may still
                // lag, and only a later settle tells.
                Copies::Behind => Ok(KeyringRegions::Behind),
                // The serving region holds no such keyring, and the key home follows only what the serving region holds.
                Copies::Absent => Ok(KeyringRegions::Absent),
                Copies::Refused => Err(keyring_error(ring, error)),
            },
        }
    }
}

impl UnitKeyrings {
    /// The time on the lease clock.
    pub fn now(&self) -> Duration {
        self.clock.now()
    }

    /// The lease clock, for what else this node leases for at most [`L_KEY`].
    pub fn clock(&self) -> &Arc<dyn KeyLeaseTime> {
        &self.clock
    }

    /// The keyring `seal` names, and the end of its lease on the lease clock: the copy read within [`L_KEY`], else one
    /// read afresh. `object` names the unit in an error; a keyring the key home does not hold refuses
    /// `rtdb/unit-key-missing`, and one it retired, `rtdb/unit-unreadable`.
    pub async fn lease(
        &self,
        object: &ObjectKey,
        seal: UnitSeal,
    ) -> Result<(Arc<Keyring>, Duration)> {
        let (keyring, lease) = self.range_lease(object, seal).await?;
        Ok((keyring, lease.until))
    }

    pub async fn range_lease(&self, object: &ObjectKey, seal: UnitSeal) -> Result<(Arc<Keyring>, RangeLease)> {
        self.require_publication()?;
        if rtdb_buggify::buggify!("keys::delay_lease_lookup") {
            rtdb_effects::yield_now().await;
        }
        if let Some((held, until)) = self.leases.live_cached(&seal.ring()) {
            return Ok(held.open(&self.clock, until));
        }
        let slot = self.leases.slot(seal.ring());
        if let Some((held, until)) = slot.live() {
            return Ok(held.open(&self.clock, until));
        }
        let _guard = slot.lock().await;
        if let Some((held, until)) = slot.live() {
            return Ok(held.open(&self.clock, until));
        }
        if rtdb_buggify::buggify!("keys::delay_fresh_keyring") {
            rtdb_effects::yield_now().await;
        }
        for _ in 0..2 {
            let own = self.now().saturating_add(L_KEY);
            let (keyring, opener) = self.read_to_lease(object, seal).await?;
            let until = ends_by(own, opener);
            let held = HeldRing { keyring: Arc::new(keyring), owner: LeaseOwner::default() };
            if slot.store(held.clone(), until) {
                return Ok(held.open(&self.clock, until));
            }
        }
        Err(expired_keyring_read(object))
    }

    /// Punctures every page of the object `seal` names in its keyring: this node stops opening it at once, and every
    /// other node once its lease ends.
    pub async fn puncture_object(&self, object: &ObjectKey, seal: UnitSeal) -> Result<()> {
        match (&self.source, object, seal) {
            (Source::Live { .. }, ..) => Err(Self::unpublished()),
            #[cfg(feature = "key-home")]
            (Source::Home(rings), object, seal) => {
                let slot = self.leases.slot(seal.ring());
                let _guard = slot.lock().await;
                slot.clear();
                rings.update_in_step(seal.lineage, &keyring_name(seal.keyring), |keyring| keyring.puncture_object(u32::from(seal.object)))
                    .await.map_err(|error| key_error(object, error))?;
                Ok(())
            }
        }
    }
}

#[cfg(feature = "key-home")]
impl UnitKeyrings {
    /// Makes late bytes of `objects` unreadable: uploads under `ring` that collection found missing, deleted or beaten by
    /// an upload under another keyring. Answers those that `ring` opens no more in either region.
    ///
    /// An object that the keyring names is punctured. One without a name has an ordinal that only its publisher knew, so
    /// with [`Unnamed::Withdrawn`] every ordinal without a name goes. The caller then showed that every other upload under
    /// the keyring is settled.
    pub async fn withdraw(&self, ring: KeyringId, objects: &BTreeSet<ObjectKey>, unnamed: Unnamed) -> Result<BTreeSet<ObjectKey>> {
        let slot = self.leases.slot(ring);
        let _guard = slot.lock().await;
        slot.clear();
        let mut gone = BTreeSet::new();
        self.home()?.update_in_step(ring.lineage, &keyring_name(ring.keyring), |keyring| {
            gone.clear();
            let named = Self::named_ordinals(keyring);
            for object in objects {
                let ordinals = named.get(object.as_str());
                let present = ordinals.is_some();
                ordinals.into_iter().flatten().copied().try_for_each(|ordinal| keyring.puncture_object(ordinal))?;
                if ring_step::withdrawn(present, unnamed == Unnamed::Withdrawn) { gone.insert(object.clone()); }
            }
            match keyrings_step::withdraw_unnamed_action(unnamed == Unnamed::Withdrawn) {
                keyrings_step::UnnamedWithdrawAction::PunctureUnnamed => keyring.puncture_unnamed(),
                keyrings_step::UnnamedWithdrawAction::KeepUnnamed => Ok(()),
            }
        }).await.map_err(|error| keyring_error(ring, error))?;
        Ok(gone)
    }

    fn named_ordinals(keyring: &Keyring) -> BTreeMap<String, Vec<u32>> {
        let mut named = BTreeMap::<String, Vec<u32>>::new();
        for (ordinal, name) in keyring.objects() {
            named.entry(name.to_owned()).or_default().push(ordinal);
        }
        named
    }

    /// Applies `edits`, every one of them to an object of `ring`, in one compare-and-swap of that keyring: each
    /// records its pages' successors and/or punctures the leaves its [`LeafPuncture`] names, which it may only where
    /// its successors' scope covers every database that reads the object. A successor or puncture already recorded is
    /// kept, so a retried erase job writes nothing new.
    ///
    /// Each successor is recorded only on a leaf that still holds exactly the successors it was built over, besides
    /// itself; otherwise nothing is written and the swap refuses [`Error::SuccessorMoved`], since the leaf its patch
    /// was read from may no longer be the one its readers end at.
    pub async fn erase(&self, ring: KeyringId, generation: std::num::NonZeroU64, edits: &[KeyringEdit]) -> Result<KeyringCommit> {
        let stray = edits.iter().find(|edit| edit.seal.ring() != ring);
        let first = match keyrings_step::batch_edit_precheck(edits.first(), stray) {
            BatchEditGate::NoEdits => return Ok(KeyringCommit::NoEdits),
            BatchEditGate::ForeignKeyring(other) => return Err(Error::ForeignKeyring { key: other.object.to_string() }),
            BatchEditGate::Proceed(first) => first,
        };
        let slot = self.leases.slot(ring);
        let _guard = slot.lock().await;
        slot.clear();
        let mut moved = None;
        let updated = self.home()?
            .update(ring.lineage, &keyring_name(ring.keyring), Mutation::Swap(generation), |keyring| {
                for edit in edits {
                    let object = u32::from(edit.seal.object);
                    if let Some(successors) = edit.change.successors() {
                        for PageSuccessor { page, successor, over } in successors.iter() {
                            let leaf = Leaf { object, page: *page };
                            // A retry after an unread answer finds this edit already written, perhaps with a later
                            // successor over it. Refusing it as moved would tell the caller that nothing was written.
                            let landed = keyring.successors(leaf).any(|held| held == successor);
                            match edit_step::successor_step(landed, keyring.successors(leaf).eq(over.iter())) {
                                SuccessorStep::Keep => {}
                                SuccessorStep::Write => keyring.add_successor(leaf, successor.clone())?,
                                SuccessorStep::Refuse => {
                                    moved = Some((edit.object.clone(), *page));
                                    return Err(keyhome::Error::Conflict);
                                }
                            }
                        }
                    }
                    if let Some(puncture) = edit.change.puncture() {
                        match puncture {
                            LeafPuncture::Pages(pages) => {
                                for page in pages.iter() {
                                    keyring.puncture_page(Leaf { object, page: *page })?;
                                }
                            }
                            LeafPuncture::Whole => keyring.puncture_object(object)?,
                        }
                    }
                }
                Ok(())
            })
            .await;
        Self::finish_keyring_update(&first.object, updated, moved)
    }

    fn apply_leaf_fold(keyring: &mut Keyring, fold: &LeafFold, moved: &mut Option<(ObjectKey, u32)>) -> keyhome::Result<()> {
        let leaf = Leaf { object: u32::from(fold.seal.object), page: fold.page };
        let landed = keyring.successors(leaf).eq(fold.next.iter());
        match edit_step::successor_step(landed, keyring.successors(leaf).eq(fold.over.iter())) {
            SuccessorStep::Keep => Ok(()),
            SuccessorStep::Write => keyring.replace_successors(leaf, &fold.next),
            SuccessorStep::Refuse => {
                *moved = Some((fold.object.clone(), fold.page));
                Err(keyhome::Error::Conflict)
            }
        }
    }

    fn finish_keyring_update(
        first_object: &ObjectKey,
        updated: keyhome::Result<UpdateOutcome>,
        moved: Option<(ObjectKey, u32)>,
    ) -> Result<KeyringCommit> {
        match Self::finish_write(updated, moved) {
            Write::Conflict((object, page)) => Err(Error::SuccessorMoved { key: object.to_string(), page }),
            Write::Success(UpdateOutcome::SwapClosed { closed_through }) => {
                Err(Error::SwapGenerationClosed { key: first_object.to_string(), closed_through })
            }
            Write::Success(UpdateOutcome::Committed(committed)) => Ok(committed),
            Write::Failed(error) => Err(key_error(first_object, error)),
        }
    }

    /// Applies `folds`, every one of them to an object of `ring`, in one compare-and-swap of that keyring. Each puts its
    /// successors in the place of exactly the ones it was built from. Otherwise nothing is written and the fold refuses
    /// [`Error::SuccessorMoved`]. One that already landed is kept, so a retry writes nothing new.
    pub async fn fold(&self, ring: KeyringId, folds: &[LeafFold]) -> Result<KeyringCommit> {
        let stray = folds.iter().find(|fold| fold.seal.ring() != ring);
        let first = match keyrings_step::batch_edit_precheck(folds.first(), stray) {
            BatchEditGate::NoEdits => return Ok(KeyringCommit::NoEdits),
            BatchEditGate::ForeignKeyring(other) => return Err(Error::ForeignKeyring { key: other.object.to_string() }),
            BatchEditGate::Proceed(first) => first,
        };
        let slot = self.leases.slot(ring);
        let _guard = slot.lock().await;
        slot.clear();
        let mut moved = None;
        let updated = self.home()?.update(ring.lineage, &keyring_name(ring.keyring), Mutation::Maintenance, |keyring| {
            folds.iter().try_for_each(|fold| Self::apply_leaf_fold(keyring, fold, &mut moved))
        }).await;
        Self::finish_keyring_update(&first.object, updated, moved)
    }

    /// The keyring `seal` names, read as `read` says.
    async fn keyring(&self, object: &ObjectKey, seal: UnitSeal, read: KeyringRead) -> Result<Arc<Keyring>> {
        match keyrings_step::keyring_read_mode(matches!(read, KeyringRead::Leased)) {
            keyrings_step::KeyringReadStep::Leased => Ok(self.lease(object, seal).await?.0),
            keyrings_step::KeyringReadStep::Fresh => Ok(Arc::new(self.fresh(object, seal).await?)),
        }
    }

    /// The keyring `seal` names, read from the key home past every lease, for a reader to open pages under. While the
    /// primary is unreachable it is the secondary's copy, which may lag. A caller that destroys, collects, retires or
    /// skips something reads [`Self::primary_keyring`].
    pub async fn fresh(&self, object: &ObjectKey, seal: UnitSeal) -> Result<Keyring> {
        self.home()?.read(seal.lineage, &keyring_name(seal.keyring)).await
            .map_err(|error| key_error(object, error))?
            .ok_or_else(|| Error::UnitKeyMissing { key: object.to_string() })
    }
}

impl UnitKeyrings {
    /// [`Self::fresh`] for a caller that leases the keyring, with the end of the lease of the family key that opened it.
    async fn read_to_lease(&self, object: &ObjectKey, seal: UnitSeal) -> Result<(Keyring, Duration)> {
        match (&self.source, object, seal) {
            (Source::Live { .. }, ..) => Err(Self::unpublished()),
            #[cfg(feature = "key-home")]
            (Source::Home(rings), object, seal) => {
                rings.read_to_lease(seal.lineage, &keyring_name(seal.keyring)).await
                    .map_err(|error| key_error(object, error))?
                    .ok_or_else(|| Error::UnitKeyMissing { key: object.to_string() })
            }
        }
    }
}

#[cfg(feature = "key-home")]
impl UnitKeyrings {
    /// The keyring `seal` names as the key home's primary holds it now, past every lease: what a destructive decision
    /// about `object` reads. It never answers from the secondary, so an erase the secondary has not followed is always
    /// in it. While the primary is unreachable it refuses [`Error::KeyHomeBusy`], which leaves the decision owed.
    pub async fn primary_keyring(&self, object: &ObjectKey, seal: UnitSeal) -> Result<PrimaryKeyring> {
        let keyring = self.home()?.read_primary(seal.lineage, &keyring_name(seal.keyring)).await
            .map_err(|error| key_error(object, error))?
            .ok_or_else(|| Error::UnitKeyMissing { key: object.to_string() })?;
        Ok(PrimaryKeyring { keyring, object: u32::from(seal.object) })
    }
}

impl UnitKeyrings {
    pub async fn fresh_assignment(&self, object: &ObjectKey, seal: UnitSeal) -> Result<AssignedKeyring> {
        for _ in 0..2 {
            let own = self.now().saturating_add(L_KEY);
            let (keyring, opener) = self.read_to_lease(object, seal).await?;
            let until = ends_by(own, opener);
            if runs(self.now(), until) {
                return Ok(AssignedKeyring { seal, keyring: Arc::new(keyring), until, clock: Arc::clone(self.clock()) });
            }
        }
        Err(expired_keyring_read(object))
    }
}

#[cfg(feature = "key-home")]
impl UnitKeyrings {
    /// The successor a database reads in place of page `page` of the object `seal` names: the nearest of `lineage`'s
    /// (the reading database, then its ancestors nearest first).
    pub async fn successor(
        &self, object: &ObjectKey, seal: UnitSeal, page: u32, lineage: &[[u8; 16]], read: KeyringRead,
    ) -> Result<Option<Successor>> {
        let keyring = self.keyring(object, seal, read).await?;
        Ok(keyring.successor_for(Leaf { object: u32::from(seal.object), page }, lineage).cloned())
    }

    /// The successor a database reads in place of each of the `pages` pages of the object `seal` names that has one:
    /// the one recorded for the nearest of `lineage`.
    pub async fn page_successors(
        &self, object: &ObjectKey, seal: UnitSeal, pages: u32, lineage: &[[u8; 16]], read: KeyringRead,
    ) -> Result<std::collections::BTreeMap<u32, Successor>> {
        let keyring = self.keyring(object, seal, read).await?;
        Ok((0..pages.max(1)).filter_map(|page| {
            keyring.successor_for(Leaf { object: u32::from(seal.object), page }, lineage).map(|successor| (page, successor.clone()))
        }).collect())
    }

    /// Names registered by publication, adoption or claim handoff.
    /// Read from the primary, but unfenced: it cannot authorize retirement. Use [`Self::inventory`] for that.
    pub async fn recorded_objects(&self, ring: KeyringId) -> Result<Option<Vec<String>>> {
        Ok(self.held(ring).await?.map(|keyring| keyring.objects().map(|(_, name)| name.to_owned()).collect()))
    }

    /// The object name `ring` records for each ordinal in the primary, or `None` where the primary holds no such
    /// keyring. Collection spares a shared entry and the erase job places its edits by these names, so a secondary that
    /// lacks one never answers.
    pub async fn named_objects(&self, ring: KeyringId) -> Result<Option<BTreeMap<u32, String>>> {
        Ok(self.held(ring).await?.map(|keyring| keyring.objects().map(|(object, name)| (object, name.to_owned())).collect()))
    }
}

impl UnitKeyrings {
    /// Recheck both ownership and liveness on every CAS base, including
    /// idempotent retries. Only a settled primary can confirm a no-op.
    async fn register(&self, ring: KeyringId, registration: Registration<'_>) -> Result<()> {
        match (&self.source, ring, registration) {
            (Source::Live { .. }, ..) => Err(Self::unpublished()),
            #[cfg(feature = "key-home")]
            (Source::Home(rings), ring, registration) => {
                let mut conflict = None;
                let result = rings.update_in_step(ring.lineage, &keyring_name(ring.keyring), |keyring| {
                    let mut bind = |keyring: &mut Keyring, ordinal: u16, name: &str| match keyring.bind(ordinal, name)? {
                        Bind::Keep | Bind::Name => Ok(()),
                        Bind::Gone => Err(keyhome::Error::Punctured),
                        Bind::Taken => {
                            conflict = Some(name.to_owned());
                            Err(keyhome::Error::Conflict)
                        }
                    };
                    registration.apply(keyring, &mut bind)
                }).await;
                Self::finish_register(ring, result, conflict)
            }
        }
    }
}

#[cfg(feature = "key-home")]
impl UnitKeyrings {
    fn finish_write<T, D>(result: keyhome::Result<T>, detail: Option<D>) -> Write<T, D, keyhome::Error> {
        let reply = match result {
            Ok(value) => Write::Success(value),
            Err(keyhome::Error::Conflict) => Write::Conflict(keyhome::Error::Conflict),
            Err(error) => Write::Failed(error),
        };
        keyrings_step::resolve_write(reply, detail)
    }

    fn finish_register(ring: KeyringId, result: keyhome::Result<()>, conflict: Option<String>) -> Result<()> {
        match Self::finish_write(result, conflict) {
            Write::Success(()) => Ok(()),
            Write::Conflict(name) => Err(Error::ConflictingObject(name)),
            Write::Failed(error) => Err(keyring_error(ring, error)),
        }
    }
}

impl UnitKeyrings {
    /// Bind each seal to its name before adoption, rooted claim release or
    /// erase-ledger publication. Each ring settles in one conditional update.
    pub async fn cover(&self, units: &[(ObjectKey, UnitSeal)]) -> Result<()> {
        let mut rings = BTreeMap::<KeyringId, BTreeMap<u16, String>>::new();
        for (object, seal) in units {
            let entry = rings.entry(seal.ring()).or_default().entry(seal.object);
            Self::cover_name(entry, object)?;
        }
        for (ring, names) in rings {
            self.register(ring, Registration::Coverage(&names)).await?;
        }
        Ok(())
    }

    fn cover_name(entry: std::collections::btree_map::Entry<'_, u16, String>, object: &ObjectKey) -> Result<()> {
        use std::collections::btree_map::Entry;
        let same = match &entry {
            Entry::Vacant(_) => None,
            Entry::Occupied(slot) => Some(slot.get() == object.as_str()),
        };
        if !keyrings_step::same_coverage(same) { return Err(Error::ConflictingObject(object.to_string())); }
        entry.or_insert_with(|| object.to_string());
        Ok(())
    }

    /// The ordinal `object` is sealed under on the shared keyring `ring`: the one it already names `object` at, else the
    /// next after every ordinal it names, named `object` in the same compare-and-set (lane 14, census K2). The keyring is
    /// the one owner of a shared keyring's ordinals, so two publications, a crashed one included, never seal two units
    /// under one ordinal, which would share their page keys and let puncturing one destroy the other.
    /// Refuses [`Error::KeyPunctured`] once the keyring is retired.
    pub async fn reserve_ordinal(&self, object: &ObjectKey, ring: KeyringId) -> Result<u16> {
        match (&self.source, object, ring) {
            (Source::Live { .. }, ..) => Err(Self::unpublished()),
            #[cfg(feature = "key-home")]
            (Source::Home(rings), object, ring) => {
                let name = object.as_str();
                let mut reserved = None;
                rings
                    .update_in_step(ring.lineage, &keyring_name(ring.keyring), |keyring| {
                        let ordinal = keyring.ordinal_for(name)
                            .ok_or_else(|| keyhome::Error::Invalid("a keyring ordinal".into()))?;
                        reserved = Some(Self::bound_ordinal(ordinal, keyring.bind(ordinal, name)?)?);
                        Ok(())
                    })
                    .await
                    .map_err(|error| key_error(object, error))?;
                reserved.ok_or_else(|| Error::Task(format!("Shared keyring {} reserved no ordinal for {name}", hex_bytes(&ring.keyring))))
            }
        }
    }
}

#[cfg(feature = "key-home")]
impl UnitKeyrings {
    fn bound_ordinal(ordinal: u16, binding: Bind) -> keyhome::Result<u16> {
        match ring_step::reservation(ordinal, binding) {
            Ok(n) => Ok(n),
            Err(ring_step::Rejected::Gone) => Err(keyhome::Error::Punctured),
            Err(ring_step::Rejected::Taken) => Err(keyhome::Error::Conflict),
        }
    }

    /// `ring` as the primary holds it: `None` before it is published, and once it is retired.
    async fn held(&self, ring: KeyringId) -> Result<Option<Keyring>> {
        match self.home()?.read_primary(ring.lineage, &keyring_name(ring.keyring)).await {
            Ok(keyring) => Ok(keyring),
            Err(keyhome::Error::Punctured) => Ok(None),
            Err(error) => Err(keyring_error(ring, error)),
        }
    }

    /// Creates (or settles if already live) the keyring `ring` in both key-home regions.
    /// Refuses [`Error::KeyPunctured`] if the keyring or its lineage has already been retired.
    /// Production creates a keyring only when it publishes one, under a name nobody used before.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn ensure_keyring(&self, ring: KeyringId) -> Result<()> {
        let map_err = |error| keyring_error(ring, error);
        self.lineages()?.create(ring.lineage).await.map_err(map_err)?;
        let keyring = Keyring::new(self.entropy().as_ref()).map_err(map_err)?;
        self.home()?
            .create(ring.lineage, &keyring_name(ring.keyring), keyring)
            .await
            .map_err(map_err)?;
        Ok(())
    }

    /// Destroys `ring` whatever it opens, for a test. In production only [`CondemnedRing`] does.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn retire(&self, ring: KeyringId) -> Result<()> {
        let slot = self.leases.slot(ring);
        let _guard = slot.lock().await;
        slot.clear();
        self.home()?.retire(ring.lineage, &keyring_name(ring.keyring)).await
            .map_err(|error| keyring_error(ring, error))?;
        Ok(())
    }
}

/// The evidence that both regions hold the closure of the swaps of one keyring through one generation. Only
/// [`UnitKeyrings::close_swaps`] makes it, so a confirmation asks for exactly what was closed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg(feature = "key-home")]
pub struct ClosedSwaps {
    ring: KeyringId,
    through: std::num::NonZeroU64,
    closure: SwapClosure,
}

/// A serving-region erase and the result of its attempt to follow in the recovery region.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyringCommit {
    NoEdits,
    InStep,
    Behind,
}

/// Where the key home's two regional copies of a keyring stand, as [`UnitKeyrings::settle`] found them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyringRegions {
    /// The recovery region holds the serving region's revision of the keyring or a later one: every puncture read in
    /// it before is in both regions.
    Live,
    /// Both regions hold the keyring's tombstone: its seeds are gone from both.
    Retired,
    /// The recovery region may still hold less than the serving region (a follow, puncture or retirement not yet
    /// acknowledged there), or the serving region was out of reach: settle again.
    Behind,
    /// The serving region holds no such keyring.
    Absent,
}

/// One object's leaves in its keyring, as the key home's primary held them when [`UnitKeyrings::primary_keyring`] read
/// it. Nothing else makes one, so a decision that takes it cannot be handed the secondary's copy.
///
/// The successors are what the distinction is for: the secondary misses the ones it has not followed, and a walk that
/// misses a successor takes the patch it names for unreachable.
#[derive(Clone, Debug)]
#[cfg(feature = "key-home")]
pub struct PrimaryKeyring {
    keyring: Keyring,
    object: u32,
}

#[cfg(feature = "key-home")]
impl PrimaryKeyring {
    fn leaf(&self, page: u32) -> Leaf {
        Leaf { object: self.object, page }
    }

    /// Every successor recorded for page `page`, in any scope.
    pub fn successors(&self, page: u32) -> impl Iterator<Item = &Successor> {
        self.keyring.successors(self.leaf(page))
    }

    /// Every successor recorded on any of the object's `pages` pages, in any scope, with the page it is on.
    pub fn object_successors(&self, pages: u32) -> Vec<(u32, Successor)> {
        (0..pages.max(1)).flat_map(|page| self.successors(page).cloned().map(move |successor| (page, successor))).collect()
    }

    /// The successor a database reads in place of page `page`: the one recorded for the nearest of `lineage`.
    pub fn successor_for(&self, page: u32, lineage: &[[u8; 16]]) -> Option<&Successor> {
        self.keyring.successor_for(self.leaf(page), lineage)
    }

    /// [`Self::successor_for`] for each of the object's `pages` pages that has one.
    pub fn page_successors(&self, pages: u32, lineage: &[[u8; 16]]) -> BTreeMap<u32, Successor> {
        (0..pages.max(1)).filter_map(|page| {
            self.successor_for(page, lineage).map(|successor| (page, successor.clone()))
        }).collect()
    }

    /// The object's pages, of `pages`, that are punctured with no successor on the page itself to read in its place:
    /// rows no reader can reach again.
    pub fn lost_pages(&self, pages: u32) -> BTreeSet<u32> {
        (0..pages.max(1)).filter(|page| {
            self.keyring.is_punctured(self.leaf(*page)) && self.successors(*page).next().is_none()
        }).collect()
    }
}

/// Whether a reader's successor read is served from this node's lease of the keyring, at most [`L_KEY`] old, or read
/// from the key home past it. Either may come from the secondary while the primary is unreachable, so neither decides
/// anything destructive: that reads a [`PrimaryKeyring`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg(feature = "key-home")]
pub enum KeyringRead {
    Leased,
    Fresh,
}

/// A successor an erase records on page `page`, built from that leaf while `over` were the successors it held.
#[derive(Clone, Debug)]
pub struct PageSuccessor {
    pub page: u32,
    pub successor: Successor,
    pub over: BTreeSet<Successor>,
}

/// The successors of page `page` of `object` after a fold: `next` in the place of `over`, the ones it held.
#[derive(Clone, Debug)]
pub struct LeafFold {
    pub object: ObjectKey,
    pub seal: UnitSeal,
    pub page: u32,
    pub over: BTreeSet<Successor>,
    pub next: BTreeSet<Successor>,
}

/// Non-empty set of page indices to puncture.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NonEmptyPages(BTreeSet<u32>);

impl NonEmptyPages {
    pub fn one(page: u32) -> Self {
        Self(BTreeSet::from([page]))
    }

    pub fn new(pages: BTreeSet<u32>) -> Option<Self> {
        keyrings_step::nonempty_pages(pages).map(Self)
    }

    pub fn iter(&self) -> std::collections::btree_set::Iter<'_, u32> {
        self.0.iter()
    }

    pub fn union_with(&mut self, other: Self) {
        self.0.extend(other.0);
    }
}

/// Non-empty list of page successors for one object edit.
#[derive(Clone, Debug)]
pub struct NonEmptySuccessors {
    first: PageSuccessor,
    rest: Vec<PageSuccessor>,
}

impl NonEmptySuccessors {
    pub fn one(successor: PageSuccessor) -> Self {
        Self { first: successor, rest: Vec::new() }
    }

    pub fn from_vec(successors: Vec<PageSuccessor>) -> Option<Self> {
        keyrings_step::split_successors(successors).map(|(first, rest)| Self { first, rest })
    }

    pub fn iter(&self) -> impl Iterator<Item = &PageSuccessor> {
        std::iter::once(&self.first).chain(self.rest.iter())
    }

    pub fn extend_from(&mut self, other: Self) {
        self.rest.push(other.first);
        self.rest.extend(other.rest);
    }
}

/// Which leaves of an object an erase punctures: never empty and never a no-op `Keep`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LeafPuncture {
    /// The pages named: the data pages an erase patched.
    Pages(NonEmptyPages),
    /// Every page: a patched file's metadata and derived files, and a sketch page.
    Whole,
}

impl LeafPuncture {
    pub fn pages(pages: BTreeSet<u32>) -> Option<Self> {
        NonEmptyPages::new(pages).map(Self::Pages)
    }

    pub fn page(page: u32) -> Self {
        Self::Pages(NonEmptyPages::one(page))
    }

    pub fn merge(self, other: Self) -> Self {
        match keyrings_step::page_union(self.into_pages(), other.into_pages()) {
            Some((mut left, right)) => {
                left.union_with(right);
                Self::Pages(left)
            }
            None => Self::Whole,
        }
    }

    fn into_pages(self) -> Option<NonEmptyPages> {
        match self {
            Self::Pages(pages) => Some(pages),
            Self::Whole => None,
        }
    }
}

/// The non-empty change an erase applies to one object in its keyring.
#[derive(Clone, Debug)]
pub enum ObjectChange {
    Successors {
        successors: NonEmptySuccessors,
        puncture: Option<LeafPuncture>,
    },
    Puncture(LeafPuncture),
}

impl ObjectChange {
    fn merge_punctures(left: Option<LeafPuncture>, right: Option<LeafPuncture>) -> Option<LeafPuncture> {
        match (left, right) {
            (Some(left), Some(right)) => Some(left.merge(right)),
            (None, other) | (other, None) => other,
        }
    }

    pub fn successors(&self) -> Option<&NonEmptySuccessors> {
        match self {
            Self::Successors { successors, .. } => Some(successors),
            Self::Puncture(_) => None,
        }
    }

    pub fn puncture(&self) -> Option<&LeafPuncture> {
        match self {
            Self::Successors { puncture, .. } => puncture.as_ref(),
            Self::Puncture(puncture) => Some(puncture),
        }
    }

    pub fn merge(self, other: Self) -> Self {
        match (self, other) {
            (Self::Successors { mut successors, puncture: left }, Self::Successors { successors: more, puncture: right }) => {
                successors.extend_from(more);
                Self::Successors { successors, puncture: Self::merge_punctures(left, right) }
            }
            (Self::Successors { successors, puncture: left }, Self::Puncture(right)) => {
                Self::Successors { successors, puncture: Self::merge_punctures(left, Some(right)) }
            }
            (Self::Puncture(left), Self::Successors { successors, puncture: right }) => {
                Self::Successors { successors, puncture: Self::merge_punctures(Some(left), right) }
            }
            (Self::Puncture(left), Self::Puncture(right)) => Self::Puncture(left.merge(right)),
        }
    }
}

/// One object's part in an erase: the successors recorded on its pages and/or the leaves punctured.
#[derive(Clone, Debug)]
pub struct ObjectErasure {
    pub object: ObjectKey,
    pub seal: UnitSeal,
    pub change: ObjectChange,
}

pub type KeyringEdit = ObjectErasure;

impl ObjectErasure {
    pub fn successors(object: ObjectKey, seal: UnitSeal, successors: NonEmptySuccessors, puncture: Option<LeafPuncture>) -> Self {
        Self { object, seal, change: ObjectChange::Successors { successors, puncture } }
    }

    pub fn puncture(object: ObjectKey, seal: UnitSeal, puncture: LeafPuncture) -> Self {
        Self { object, seal, change: ObjectChange::Puncture(puncture) }
    }

    pub fn punctures(&self) -> bool {
        self.change.puncture().is_some()
    }
}

/// What [`UnitKeyrings::withdraw`] does with the ordinals that no object has.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unnamed {
    /// Another upload may hold one.
    Kept,
    /// No upload that still counts holds one.
    Withdrawn,
}

enum Registration<'a> {
    Coverage(&'a BTreeMap<u16, String>),
    /// `beaten` are the ordinals of uploads that another keyring's upload of the same name preceded. An unanswered send can
    /// still store one after that name is free again, so none opens from here on.
    Publication { names: &'a BTreeMap<u16, String>, beaten: &'a BTreeSet<u16> },
    Adoption { ordinal: u16, object: &'a ObjectKey },
}

#[cfg(feature = "key-home")]
impl Registration<'_> {
    fn apply(&self, keyring: &mut Keyring, mut bind: impl FnMut(&mut Keyring, u16, &str) -> keyhome::Result<()>) -> keyhome::Result<()> {
        match *self {
            Self::Coverage(names) => names.iter().try_for_each(|(&ordinal, name)| bind(keyring, ordinal, name)),
            Self::Publication { names, beaten } => {
                names.iter().try_for_each(|(&ordinal, name)| bind(keyring, ordinal, name))?;
                beaten.iter().try_for_each(|&ordinal| keyring.puncture_object(u32::from(ordinal)))
            }
            Self::Adoption { ordinal, object } => {
                keyring.require_intact(ordinal)?;
                bind(keyring, ordinal, object.as_str())
            }
        }
    }
}

impl Ordinal {
    fn number(self) -> u16 {
        match self {
            Self::Owned(n) | Self::Withdrawn(n) => n,
        }
    }
}

#[derive(Default)]
struct Objects {
    created: bool,
    ordinals: BTreeMap<String, Ordinal>,
    /// The next ordinal of a private keyring. No object takes one that another had.
    next: u32,
}

impl Objects {
    fn publication_parts(&self) -> (BTreeMap<u16, String>, BTreeSet<u16>) {
        let mut names = BTreeMap::new();
        let mut beaten = BTreeSet::new();
        for (name, &ordinal) in &self.ordinals {
            match ordinal_step::publication(ordinal) {
                Ok(n) => { names.insert(n, name.clone()); }
                Err(n) => { beaten.insert(n); }
            }
        }
        (names, beaten)
    }

    fn allocate_ordinal(&mut self, name: &str, allocation: Allocation, ring: KeyringId) -> Result<Option<u16>> {
        use ordinal_step::AllocationStep;
        let known = self.ordinals.get(name).copied().map(Ordinal::number);
        let step = ordinal_step::allocate(known, allocation == Allocation::Shared, self.next)
            .ok_or_else(|| Error::Unsent(format!("Publication keyring {} covers no more objects", hex_bytes(&ring.keyring))))?;
        match step {
            AllocationStep::Known(n) => Ok(Some(n)),
            AllocationStep::Reserve => Ok(None),
            AllocationStep::New(n, after) => {
                self.next = after;
                self.ordinals.insert(name.to_owned(), Ordinal::Owned(n));
                Ok(Some(n))
            }
        }
    }
}

/// Who allocates a publication keyring's ordinals.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Allocation {
    /// A keyring only this publication seals under (a fresh random id): its ordinals are allocated in upload order in
    /// memory, since no other writer can allocate one.
    Private,
    /// A keyring several publications seal under (a deterministic compartment keyring): the keyring in the key home is
    /// the one owner of its ordinals, and each is reserved there by compare-and-set before a unit is sealed under it
    /// ([`UnitKeyrings::reserve_ordinal`], lane 14 census K2).
    Shared,
}

/// Passive: one publication's keyring, as its writer fills it.
///
/// The keyring is created, create-only, at the first upload; ordinals are assigned in upload order and travel in each
/// unit's header; the ordinal -> name map is written into the keyring by one update when the publication is published
/// ([`Self::publish`]). An unpublished unit is tracked by its upload tag until another writer adopts and names it.
/// A shared (compartment) keyring is the exception: its ordinals are reserved, and so named, in the key home before
/// each unit is sealed ([`Allocation::Shared`]), since several publications allocate them.
pub struct PublicationKeys {
    keyrings: Arc<UnitKeyrings>,
    lineage: LineageId,
    id: parking_lot::Mutex<Option<[u8; 16]>>,
    allocation: Allocation,
    objects: tokio::sync::Mutex<Objects>,
}

impl PublicationKeys {
    /// The keyring of a new publication of the fork family `lineage`; nothing is written until its first object is.
    pub fn new(keyrings: Arc<UnitKeyrings>, lineage: LineageId) -> Self {
        Self {
            id: parking_lot::Mutex::new(None),
            keyrings,
            lineage,
            allocation: Allocation::Private,
            objects: tokio::sync::Mutex::default(),
        }
    }

    /// The keyring of one cold object of the fork family `lineage` whose rows all name one erasure unit.
    /// `compartment_unit` is its `cold_object_scope`, over that unit and the object's name, so no other object is sealed
    /// under this keyring.
    pub fn for_compartment(
        keyrings: Arc<UnitKeyrings>,
        lineage: LineageId,
        compartment_unit: rtdb_storage_encoding::key_id::KeyId,
    ) -> Self {
        let ring = crate::compartment::compartment_keyring_id(lineage, compartment_unit);
        Self {
            keyrings,
            lineage: ring.lineage,
            id: parking_lot::Mutex::new(Some(ring.keyring)),
            allocation: Allocation::Shared,
            objects: tokio::sync::Mutex::default(),
        }
    }

    /// The store opening a winner and the publication registering it must
    /// operate through the same key home, even with separate lease caches.
    pub fn belongs_to(&self, owner: &UnitKeyrings) -> bool {
        let same = match (&self.keyrings.source, &owner.source) {
            #[cfg(feature = "key-home")]
            (Source::Home(left), Source::Home(right)) => Some(std::ptr::eq(left.lineages.home(), right.lineages.home())),
            (Source::Live { .. }, _) => None,
            #[cfg(feature = "key-home")]
            (Source::Home(_), Source::Live { .. }) => None,
        };
        keyrings_step::same_publication_home(same)
    }

    pub fn lineage(&self) -> LineageId {
        self.lineage
    }

    /// Allocate once before the first tag or assignment. A failed draw leaves no identity,
    /// ordinal or key-home write, so the caller may retry the same empty publication.
    pub fn ring(&self) -> Result<KeyringId> {
        self.keyrings.require_publication()?;
        let mut id = self.id.lock();
        let keyring = match *id {
            Some(id) => id,
            None => {
                let fresh = rtdb_effects::entropy::uuid_from(self.keyrings.entropy().as_ref())
                    .map_err(|error| Error::Unsent(error.to_string()))?;
                *id = Some(fresh);
                fresh
            }
        };
        Ok(KeyringId { lineage: self.lineage, keyring })
    }

    /// The seal `object` is written under and the keyring holding its page keys, with the end of its lease. An object
    /// this publication already sealed keeps its ordinal; a new one takes the next, and the first creates the keyring.
    ///
    /// Every object after the first leases the keyring as a read does, so a keyring retired or a lineage destroyed
    /// while the publication runs refuses the next object it would seal, within [`L_KEY`].
    pub async fn assign(&self, object: &ObjectKey) -> Result<AssignedKeyring> {
        let ring = self.ring()?;
        let seal_for = |object| UnitSeal { lineage: ring.lineage, keyring: ring.keyring, object };
        let ordinal = {
            let mut objects = self.objects.lock().await;
            let allocated = objects.allocate_ordinal(object.as_str(), self.allocation, ring)?;
            if objects.created {
                self.assigned_ordinal(&mut objects, object, ring, allocated).await?
            } else {
                return self.create_initial_keyring(&mut objects, object, ring, allocated).await;
            }
        };
        let seal = seal_for(ordinal);
        let (keyring, until) = self.keyrings.lease(object, seal).await?;
        Ok(AssignedKeyring { seal, keyring, until, clock: Arc::clone(self.keyrings.clock()) })
    }

    async fn create_ring(&self, object: &ObjectKey, ring: KeyringId) -> Result<Keyring> {
        match (&self.keyrings.source, object, ring) {
            (Source::Live { .. }, ..) => Err(UnitKeyrings::unpublished()),
            #[cfg(feature = "key-home")]
            (Source::Home(rings), object, ring) => {
                let failed = |error| key_error(object, error);
                rings.lineages.create(self.lineage).await.map_err(failed)?;
                let keyring = Keyring::new(self.keyrings.entropy().as_ref()).map_err(failed)?;
                rings.create(self.lineage, &keyring_name(ring.keyring), keyring).await.map_err(failed)
            }
        }
    }

    async fn create_initial_keyring(
        &self,
        objects: &mut Objects,
        object: &ObjectKey,
        ring: KeyringId,
        allocated: Option<u16>,
    ) -> Result<AssignedKeyring> {
        let seal_for = |object| UnitSeal { lineage: ring.lineage, keyring: ring.keyring, object };
        let until = self.keyrings.now().saturating_add(L_KEY);
        let held = self.create_ring(object, ring).await?;
        objects.created = true;
        let ordinal = self.assigned_ordinal(objects, object, ring, allocated).await?;
        let now = self.keyrings.now();
        let (keyring, until) = if keyrings_step::initial_lease_needs_refresh(
            now.as_secs(), now.subsec_nanos(), until.as_secs(), until.subsec_nanos(),
        ) {
            let assigned = self.keyrings.fresh_assignment(object, seal_for(ordinal)).await?;
            (assigned.keyring, assigned.until)
        } else {
            (Arc::new(held), until)
        };
        Ok(AssignedKeyring { seal: seal_for(ordinal), keyring, until, clock: Arc::clone(self.keyrings.clock()) })
    }

    async fn assigned_ordinal(
        &self, objects: &mut Objects, object: &ObjectKey, ring: KeyringId, allocated: Option<u16>,
    ) -> Result<u16> {
        match allocated {
            Some(n) => Ok(n),
            None => self.reserve(objects, object, ring).await,
        }
    }

    /// Reserves `object`'s ordinal on this shared keyring in the key home and remembers it for this publication.
    async fn reserve(&self, objects: &mut Objects, object: &ObjectKey, ring: KeyringId) -> Result<u16> {
        let ordinal = self.keyrings.reserve_ordinal(object, ring).await?;
        objects.ordinals.insert(object.as_str().to_owned(), Ordinal::Owned(ordinal));
        Ok(ordinal)
    }

    /// `assigned` as it may seal `object` now: itself while its lease holds, else the keyring read afresh from the key
    /// home and leased from before that read, which refuses a keyring retired or a lineage destroyed since.
    pub async fn renewed(&self, object: &ObjectKey, assigned: AssignedKeyring) -> Result<AssignedKeyring> {
        if assigned.leased().is_some() {
            return Ok(assigned);
        }
        self.keyrings.fresh_assignment(object, assigned.seal).await
    }

    /// Return the immutable winner's seal only after its original ring has
    /// accepted ownership. Keep the losing ordinal reserved across retries.
    pub async fn adopt(&self, object: &ObjectKey, original: UnitSeal) -> Result<UnitSeal> {
        let ring = self.ring()?;
        let mut objects = self.objects.lock().await;
        let given = objects.ordinals.get_mut(object.as_str());
        let own_ordinal = ordinal_step::owns(given.as_deref().copied(), original.object);
        let stored = ordinal_step::stored(
            original.lineage == ring.lineage, self.allocation == Allocation::Shared, original.ring() == ring, own_ordinal,
        );
        let ordinal = Self::adoption_slot(stored, given, object)?;
        // Cancellation during registration must not publish the losing name.
        if let Stored::Beaten = stored {
            *ordinal = Ordinal::Withdrawn(ordinal.number());
        }
        self.keyrings.register(original.ring(), Registration::Adoption { ordinal: original.object, object }).await?;
        Ok(original)
    }

    fn adoption_slot<'a>(stored: Stored, given: Option<&'a mut Ordinal>, object: &ObjectKey) -> Result<&'a mut Ordinal> {
        use ordinal_step::AdoptionError;
        ordinal_step::adoption(stored, given).map_err(|why| match why {
            AdoptionError::Foreign => Error::ForeignKeyring { key: object.to_string() },
            AdoptionError::Untagged => Error::UntaggedUpload { key: object.to_string() },
            AdoptionError::Conflict => Error::ConflictingObject(object.to_string()),
        })
    }

    /// Publish this ring's own units and puncture the ordinals of the beaten ones. Adopted winners are already covered.
    /// Whatever this publication writes under a beaten name afterwards takes a new ordinal.
    pub async fn publish(&self) -> Result<()> {
        let mut objects = self.objects.lock().await;
        if !keyrings_step::publication_publish_active(objects.created, true) {
            return Ok(());
        }
        let (names, beaten) = objects.publication_parts();
        self.keyrings.register(self.ring()?, Registration::Publication { names: &names, beaten: &beaten }).await?;
        objects.ordinals.retain(|_, ordinal| ordinal_step::publication(*ordinal).is_ok());
        Ok(())
    }
}

/// The keyring a seal encrypts under, asked for again before each chunk is encrypted.
pub trait SealingKeyring {
    /// The keyring, or `None` once it may no longer seal.
    fn current(&self) -> Option<&Keyring>;
}

#[cfg(test)]
impl SealingKeyring for Keyring {
    fn current(&self) -> Option<&Keyring> { Some(self) }
}

/// The keyring a publication assigned one object, which seals it only while the lease it was read under holds.
pub struct AssignedKeyring {
    pub seal: UnitSeal,
    keyring: Arc<Keyring>,
    until: Duration,
    clock: Arc<dyn KeyLeaseTime>,
}

impl AssignedKeyring {
    /// The keyring, unless its lease has ended on the lease clock.
    pub fn leased(&self) -> Option<Arc<Keyring>> {
        self.has_live_lease().then(|| Arc::clone(&self.keyring))
    }

    /// Whether this assignment's keyring lease still permits sealing.
    pub fn has_live_lease(&self) -> bool {
        runs(self.clock.now(), self.until)
    }
}

impl SealingKeyring for AssignedKeyring {
    fn current(&self) -> Option<&Keyring> {
        self.has_live_lease().then_some(&*self.keyring)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use bytes::Bytes;
    use futures::future::BoxFuture;
    use {bijection_effects::Key32, bijection_object_store::{Bucket, RegisterError, Condition, BucketEntries, Objects, BucketListPage, Tag, Versioning}, keyhome::{MemoryKeyBucket, MemoryKms}};
    use crate::memory::{ManualLeaseClock, memory_keyrings};
    use rtdb_blob::Observed;
    use rtdb_reclaim::{NameEvidence, RingClaims, RingKept};

    use tokio::sync::Notify;

    use super::*;

    #[tokio::test]
    async fn live_heads_refuse_published_units_even_with_a_key_home_built_in() {
        let keys = Arc::new(UnitKeyrings::live(&rtdb_effects::system::effects()));
        let lineage = LineageId([8; 16]);
        let publication = PublicationKeys::new(keys.clone(), lineage);
        let object = ObjectKey::new("live/object").unwrap();
        let seal = UnitSeal { lineage, keyring: [1; 16], object: 0 };
        assert!(!publication.belongs_to(&keys));
        assert!(matches!(publication.ring(), Err(Error::Unsupported(_))));
        assert!(matches!(publication.assign(&object).await, Err(Error::Unsupported(_))));
        assert!(matches!(keys.range_lease(&object, seal).await, Err(Error::Unsupported(_))));
        assert!(matches!(keys.lineages(), Err(Error::Unsupported(_))));
    }

    #[test]
    fn publication_ownership_follows_the_home_across_lease_caches() {
        let keys = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
        let shared = UnitKeyrings::with_clock(Arc::clone(keys.lineages().unwrap()), Arc::clone(keys.clock()));
        let other = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
        let live = Arc::new(UnitKeyrings::live(&rtdb_effects::system::effects()));
        let lineage = LineageId([7; 16]);
        let publication = PublicationKeys::new(keys.clone(), lineage);
        assert!(publication.belongs_to(&shared));
        assert!(!publication.belongs_to(&other));
        assert!(!publication.belongs_to(&live));
        assert!(!PublicationKeys::new(live, lineage).belongs_to(&keys));
    }

    #[test]
    fn lost_lineage_is_distinct_from_a_key_home_conflict() {
        let founder = uuid::Uuid::from_u128(17);
        assert_eq!(super::lineage_error(founder, keyhome::Error::Punctured).code.name, crate::errors::LINEAGE_DESTROYED.name);
        let missing = super::lineage_error(founder, keyhome::Error::NotFound("family".into()));
        assert_eq!(missing.code, rtdb_unit_contract::error::UNIT_KEY_MISSING);
        assert_eq!(super::lineage_error(founder, keyhome::Error::Conflict).code, rtdb_unit_contract::error::KEY_HOME_CONFLICT);
    }

    #[test]
    fn a_lost_lineage_write_reply_leaves_the_birth_outcome_unknown() {
        let lost = lineage_error(Uuid::from_u128(17), keyhome::Error::Unsettled("lost".into()));
        assert!(lost.has_detail(rtdb_value::error::public::OUTCOME_UNKNOWN));
        assert!(Error::Anomaly(lost).is_unknown_write());
    }

    #[test]
    fn key_home_anomalies_keep_the_storage_outcome() {
        use rtdb_unit_contract::error as storage;
        use rtdb_value::error::{Retry, public};

        for (error, code) in [
            (keyhome::Error::Busy("slow".into()), storage::KEY_HOME_BUSY),
            (keyhome::Error::Conflict, storage::KEY_HOME_CONFLICT),
            (keyhome::Error::Unavailable("down".into()), storage::REMOTE),
            (keyhome::Error::Corrupt("bytes".into()), storage::KEY_HOME_DAMAGED),
            (keyhome::Error::Diverged("buckets".into()), storage::KEY_HOME_DAMAGED),
            (keyhome::Error::Punctured, storage::UNIT_UNREADABLE),
            (keyhome::Error::NotFound("ring".into()), storage::UNIT_KEY_MISSING),
        ] {
            let anomaly = custody_error("ring", error);
            assert_eq!(anomaly.code, code);
            assert!(!anomaly.has_detail(public::OUTCOME_UNKNOWN));
        }
        let lost = custody_error("ring", keyhome::Error::Unsettled("lost".into()));
        assert!(lost.has_detail(public::OUTCOME_UNKNOWN));
        let denied = custody_error("ring", keyhome::Error::Denied {
            operation: bijection_object_store::ObjectOperation::Put, object: "keys/ring".into(),
        });
        assert_eq!(denied.code, storage::PERMISSION_DENIED);
        assert_eq!(denied.retry(), Retry::Never);
    }

    #[test]
    fn key_home_refusals_keep_their_decision_through_key_error() {
        let object = ObjectKey::new("~objects/refused/0").unwrap();
        assert!(matches!(key_error(&object, keyhome::Error::Busy("throttled".into())), Error::KeyHomeBusy { .. }));
        assert!(matches!(key_error(&object, keyhome::Error::Unsettled("lost reply".into())), Error::KeyHomeUnsettled { .. }));
        assert!(matches!(key_error(&object, keyhome::Error::Conflict), Error::KeyHomeConflict { .. }));
        assert!(matches!(key_error(&object, keyhome::Error::Unavailable("down".into())), Error::Remote { .. }));
        assert!(!key_error(&object, keyhome::Error::Busy("throttled".into())).is_unknown_write());
        assert!(!key_error(&object, keyhome::Error::Conflict).is_unknown_write());
        assert!(key_error(&object, keyhome::Error::Unsettled("lost reply".into())).is_unknown_write());
    }

    #[test]
    fn ring_operations_preserve_the_same_refusals_as_object_operations() {
        let ring = KeyringId { lineage: LineageId([1; 16]), keyring: [2; 16] };
        let map = |error| keyring_error(ring, error);
        assert!(matches!(map(keyhome::Error::Punctured), Error::KeyPunctured { .. }));
        for damaged in [keyhome::Error::Corrupt("bytes".into()), keyhome::Error::Diverged("buckets".into())] {
            assert!(matches!(map(damaged), Error::KeyHomeDamaged { .. }), "a damaged key home is no damaged unit");
        }
        assert!(matches!(map(keyhome::Error::NotFound("ring".into())), Error::UnitKeyMissing { .. }));
        assert!(matches!(map(keyhome::Error::Conflict), Error::KeyHomeConflict { .. }));
        assert!(matches!(map(keyhome::Error::Invalid("bad request".into())), Error::KeyHomeInvalid { .. }));
        let denied = map(keyhome::Error::Denied { operation: bijection_object_store::ObjectOperation::Put, object: "ring".into() });
        assert!(!denied.is_unknown_write());
        assert!(matches!(denied, Error::PermissionDenied { key, .. } if key == "ring"));
        assert!(matches!(UnitKeyrings::closure_result::<()>(ring, Err(keyhome::Error::Unsettled("lost".into()))),
            Err(Error::KeyHomeUnsettled { .. })));
        assert!(matches!(UnitKeyrings::closure_result::<()>(ring, Err(keyhome::Error::Busy("slot".into()))), Ok(None)));
    }

    #[test]
    fn only_an_answer_of_the_key_home_says_that_no_swap_floor_stands() {
        let proves = |error| swap_answer::proves_no_floor(home_refusal(&error));
        assert!(proves(keyhome::Error::NotFound("ring".into())) && proves(keyhome::Error::Punctured));
        for unread in [
            keyhome::Error::Busy("slot".into()), keyhome::Error::Unsettled("lost".into()), keyhome::Error::Unavailable("down".into()),
            keyhome::Error::Corrupt("bytes".into()),
        ] {
            assert!(!proves(unread));
        }
    }

    /// The permission for a keyring whose objects their owner gave up.
    fn given_up(inventory: RingInventory<'_>, claims: RingClaims) -> CondemnedRing<'_> {
        let shown = inventory.names().unwrap_or_default().iter().map(|name| (name.clone(), NameEvidence::GivenUp)).collect();
        inventory.condemn(claims, &shown).unwrap_or_else(|kept| panic!("the keyring stays: {kept:?}"))
    }

    #[tokio::test]
    async fn a_keyring_stays_while_a_name_has_no_evidence_or_a_claim_stands() {
        let keys = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
        let publication = PublicationKeys::new(keys.clone(), LineageId([7; 16]));
        let object = ObjectKey::new("catalog/01/0000000000000008").unwrap();
        let ring = publication.assign(&object).await.unwrap().seal.ring();
        publication.publish().await.unwrap();
        let answered = Observed::now();
        let refused = async |others, shown: &BTreeMap<String, NameEvidence>| {
            let inventory = keys.inventory(ring).await.unwrap().unwrap();
            let kept = inventory.condemn(RingClaims::read(others, answered), shown).err().unwrap();
            assert!(matches!(kept.refusal(), Error::KeyHomeBusy { .. }));
            (kept.kept, kept.name)
        };
        let unasked = BTreeMap::new();
        let stored = BTreeMap::from([(object.to_string(), NameEvidence::Stored)]);
        assert_eq!(refused(false, &unasked).await, (RingKept::Unread(0), Some(object.to_string())));
        assert_eq!(refused(false, &stored).await, (RingKept::Stored(0), Some(object.to_string())));
        let needed = BTreeMap::from([(object.to_string(), NameEvidence::Needed)]);
        assert_eq!(refused(false, &needed).await, (RingKept::Needed(0), Some(object.to_string())));
        assert_eq!(refused(true, &unasked).await, (RingKept::Claimed, None));
        assert!(keys.inventory(ring).await.unwrap().unwrap().opens(object.as_str()));
        keys.withdraw(ring, &BTreeSet::from([object.clone()]), Unnamed::Kept).await.unwrap();
        let punctured = keys.inventory(ring).await.unwrap().unwrap();
        assert_eq!(punctured.names().unwrap(), [object.to_string()]);
        assert!(!punctured.opens(object.as_str()), "a punctured object keeps its name");
        assert_eq!(keys.settle(ring).await.unwrap(), KeyringRegions::Live);
    }

    #[tokio::test]
    async fn adoption_and_collection_compete_on_the_same_revision_across_nodes() {
        let keys = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
        let other = UnitKeyrings::with_clock(Arc::clone(keys.lineages().unwrap()), Arc::clone(keys.clock()));
        let lineage = LineageId([7; 16]);
        let original = PublicationKeys::new(keys.clone(), lineage);
        let adopter = PublicationKeys::new(keys.clone(), lineage);
        let object = ObjectKey::new("catalog/01/0000000000000008").unwrap();
        let claims = RingClaims::read(false, Observed::now());
        let absent = other.inventory(original.ring().unwrap()).await.unwrap().unwrap();
        assert!(absent.names().is_none());
        let seal = original.assign(&object).await.unwrap().seal;
        assert!(matches!(given_up(absent, claims).retire().await, Err(Error::KeyHomeConflict { .. })));
        let empty = other.inventory(seal.ring()).await.unwrap().unwrap();
        assert!(empty.names().unwrap().is_empty());
        adopter.assign(&object).await.unwrap();
        assert_eq!(adopter.adopt(&object, seal).await.unwrap(), seal);
        assert!(matches!(given_up(empty, claims).retire().await, Err(Error::KeyHomeConflict { .. })));
        assert_eq!(other.recorded_objects(seal.ring()).await.unwrap(), Some(vec![object.to_string()]));
        adopter.assign(&object).await.unwrap();
        adopter.publish().await.unwrap();
        assert_eq!(other.recorded_objects(adopter.ring().unwrap()).await.unwrap(), Some(vec![]));
        let loser = PublicationKeys::new(keys.clone(), lineage);
        let lost = loser.assign(&object).await.unwrap().seal;
        let lost_ring = other.inventory(lost.ring()).await.unwrap().unwrap();
        given_up(lost_ring, claims).retire().await.unwrap();
        assert!(matches!(adopter.adopt(&object, lost).await, Err(Error::UntaggedUpload { .. })), "the publish dropped the beaten name");
        adopter.assign(&object).await.unwrap();
        assert!(matches!(adopter.adopt(&object, lost).await, Err(Error::KeyPunctured { .. })));
        assert!(matches!(loser.publish().await, Err(Error::KeyPunctured { .. })));
    }

    #[tokio::test]
    async fn a_published_keyring_opens_no_beaten_upload_and_a_later_one_takes_a_new_ordinal() {
        let keys = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
        let lineage = LineageId([7; 16]);
        let winner = PublicationKeys::new(keys.clone(), lineage);
        let loser = PublicationKeys::new(keys.clone(), lineage);
        let object = ObjectKey::new("catalog/01/0000000000000008").unwrap();
        let own = ObjectKey::new("catalog/01/0000000000000009").unwrap();
        let seal = winner.assign(&object).await.unwrap().seal;
        let beaten = loser.assign(&object).await.unwrap().seal;
        let kept = loser.assign(&own).await.unwrap().seal;
        loser.adopt(&object, seal).await.unwrap();
        loser.publish().await.unwrap();
        let ring = keys.fresh(&object, beaten).await.unwrap();
        assert!(ring.is_punctured(Leaf { object: u32::from(beaten.object), page: 0 }));
        assert!(!ring.is_punctured(Leaf { object: u32::from(kept.object), page: 0 }));
        assert!(!keys.fresh(&object, seal).await.unwrap().is_punctured(Leaf { object: u32::from(seal.object), page: 0 }));
        let again = loser.assign(&object).await.unwrap().seal;
        assert!(again.object > kept.object);
        loser.publish().await.unwrap();
    }

    #[tokio::test]
    async fn a_withdrawn_keyring_opens_only_its_other_named_objects_and_names_no_late_one() {
        let keys = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
        let publication = PublicationKeys::new(keys.clone(), LineageId([7; 16]));
        let name = |at: u8| ObjectKey::new(format!("~objects/a/{at}")).unwrap();
        let kept = publication.assign(&name(0)).await.unwrap().seal;
        let named = publication.assign(&name(1)).await.unwrap().seal;
        publication.publish().await.unwrap();
        let unnamed = publication.assign(&name(2)).await.unwrap().seal;
        let late = BTreeSet::from([name(1), name(2)]);
        let opens = async |seal: UnitSeal| !keys.fresh(&name(0), seal).await.unwrap()
            .is_punctured(Leaf { object: u32::from(seal.object), page: 0 });

        assert_eq!(keys.withdraw(kept.ring(), &late, Unnamed::Kept).await.unwrap(), BTreeSet::from([name(1)]));
        assert_eq!((opens(kept).await, opens(named).await, opens(unnamed).await), (true, false, true));
        assert_eq!(keys.withdraw(kept.ring(), &late, Unnamed::Withdrawn).await.unwrap(), late);
        assert_eq!((opens(kept).await, opens(named).await, opens(unnamed).await), (true, false, false));
        assert!(matches!(publication.publish().await, Err(Error::KeyPunctured { .. })), "its slow publisher names nothing");
        assert_eq!(keys.withdraw(kept.ring(), &late, Unnamed::Withdrawn).await.unwrap(), late);
    }

    #[tokio::test]
    async fn stale_leases_cannot_adopt_an_object_with_a_punctured_page() {
        let keys = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
        let other = UnitKeyrings::with_clock(Arc::clone(keys.lineages().unwrap()), Arc::clone(keys.clock()));
        let lineage = LineageId([7; 16]);
        let original = PublicationKeys::new(keys.clone(), lineage);
        let adopter = PublicationKeys::new(keys.clone(), lineage);
        let object = ObjectKey::new("catalog/01/0000000000000008").unwrap();
        let assigned = original.assign(&object).await.unwrap();
        let seal = assigned.seal;
        adopter.assign(&object).await.unwrap();
        let edit = ObjectErasure::puncture(object.clone(), seal, LeafPuncture::page(2));
        other.erase(seal.ring(), std::num::NonZeroU64::MIN, &[edit]).await.unwrap();
        assert!(assigned.has_live_lease());
        assert!(matches!(adopter.adopt(&object, seal).await, Err(Error::KeyPunctured { .. })));
        adopter.publish().await.unwrap();
        assert_eq!(keys.recorded_objects(adopter.ring().unwrap()).await.unwrap(), Some(vec![]));
        assert_eq!(keys.recorded_objects(seal.ring()).await.unwrap(), Some(vec![]));
    }

    #[tokio::test]
    async fn interrupted_retirement_fences_adoption_and_restarts_without_a_seed() {
        let (keys, _, recovery, _) = two_regions().await;
        let lineage = LineageId([9; 16]);
        let original = PublicationKeys::new(keys.clone(), lineage);
        let object = ObjectKey::new("catalog/01/0000000000000008").unwrap();
        let seal = original.assign(&object).await.unwrap().seal;
        let claims = RingClaims::read(false, Observed::now());
        let empty = keys.inventory(seal.ring()).await.unwrap().unwrap();
        recovery.refusing.store(true, Ordering::SeqCst);
        assert!(matches!(given_up(empty, claims).retire().await, Err(Error::KeyHomeUnsettled { .. })));
        assert!(matches!(original.adopt(&object, seal).await, Err(Error::KeyPunctured { .. })));
        recovery.refusing.store(false, Ordering::SeqCst);
        assert!(keys.inventory(seal.ring()).await.unwrap().is_none());
        assert_eq!(keys.settle(seal.ring()).await.unwrap(), KeyringRegions::Retired);
    }

    struct PausedBucket {
        inner: MemoryKeyBucket,
        remaining: AtomicUsize,
        pause_write: AtomicBool,
        opened: Notify,
        resume: Notify,
    }

    impl Objects for PausedBucket {
        fn get<'a>(
            &'a self,
            path: &'a str,
        ) -> BoxFuture<'a, std::result::Result<Option<(Bytes, Tag)>, RegisterError>> {
            Box::pin(async move {
                let stored = self.inner.get(path).await?;
                if path.contains("/keyrings/")
                    && self
                        .remaining
                        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |count| {
                            count.checked_sub(1)
                        })
                        .is_ok()
                {
                    self.opened.notify_one();
                    self.resume.notified().await;
                }
                Ok(stored)
            })
        }

        fn put_if<'a>(
            &'a self,
            path: &'a str,
            bytes: Bytes,
            condition: Condition,
        ) -> BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
            Box::pin(async move {
                if path.contains("/keyrings/") && self.pause_write.swap(false, Ordering::SeqCst) {
                    self.opened.notify_one();
                    self.resume.notified().await;
                }
                self.inner.put_if(path, bytes, condition).await
            })
        }
    }

    impl Bucket for PausedBucket {
        fn name(&self) -> &str {
            self.inner.name()
        }

        fn versioning(&self) -> BoxFuture<'_, std::result::Result<Versioning, RegisterError>> {
            self.inner.versioning()
        }

        fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, std::result::Result<BucketEntries, RegisterError>> {
            self.inner.list(prefix)
        }

        fn list_page<'a>(
            &'a self, prefix: &'a str, after: Option<&'a str>, limit: usize,
        ) -> BoxFuture<'a, std::result::Result<BucketListPage, RegisterError>> {
            self.inner.list_page(prefix, after, limit)
        }
    }

    async fn pausing_keyring_reads(
        count: usize,
    ) -> (
        Arc<UnitKeyrings>,
        Arc<ManualLeaseClock>,
        Arc<PausedBucket>,
        ObjectKey,
        UnitSeal,
    ) {
        let clock = Arc::new(ManualLeaseClock::default());
        let bucket = Arc::new(PausedBucket {
            inner: MemoryKeyBucket::new("primary"),
            remaining: AtomicUsize::new(0),
            pause_write: AtomicBool::new(false),
            opened: Notify::new(),
            resume: Notify::new(),
        });
        let home = Arc::new(PublicationKeyHome::open("test", bucket.clone(), Arc::new(MemoryKeyBucket::new("secondary")), keyhome::KeyRuntime::host()).await.unwrap());
        let kms = Arc::new(MemoryKms::new(Key32::new([7; 32]), rtdb_effects::system::entropy()));
        let lineages = Arc::new(LineageSecrets::with_clock(home, kms, clock.clone()));
        let keyrings = Arc::new(UnitKeyrings::with_clock(lineages, clock.clone()));
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([2; 16]));
        let object = ObjectKey::new("~objects/leased/0").unwrap();
        let seal = publication.assign(&object).await.unwrap().seal;
        publication.publish().await.unwrap();
        bucket.remaining.store(count, Ordering::Relaxed);
        (keyrings, clock, bucket, object, seal)
    }

    #[tokio::test]
    async fn closing_while_the_final_compare_is_pending_returns_the_floor_before_exhaustion() {
        use std::num::NonZeroU64;
        let last = u64::from(keyring::RETRIES);
        for generation in [last, last + 1] {
            let (keys, _, bucket, object, seal) = pausing_keyring_reads(0).await;
            let edit = ObjectErasure::puncture(object, seal, LeafPuncture::page(0));
            bucket.pause_write.store(true, Ordering::SeqCst);
            let sender = Arc::clone(&keys);
            let pending = tokio::spawn(async move {
                sender.erase(seal.ring(), NonZeroU64::new(generation).unwrap(), &[edit]).await
            });
            for floor in 1..=last {
                bucket.opened.notified().await;
                keys.close_swaps(seal.ring(), NonZeroU64::new(floor).unwrap()).await.unwrap().unwrap();
                bucket.pause_write.store(floor < last, Ordering::SeqCst);
                bucket.resume.notify_one();
            }
            let error = pending.await.unwrap().unwrap_err();
            if generation == last {
                assert!(matches!(error, Error::SwapGenerationClosed { closed_through, .. } if closed_through == last));
            } else {
                assert!(matches!(error, Error::KeyHomeConflict { .. }));
            }
        }
    }

    #[tokio::test]
    async fn closing_while_the_sender_holds_the_slot_defeats_both_old_and_refreshed_bases() {
        use std::num::NonZeroU64;
        let (keys, clock, bucket, object, seal) = pausing_keyring_reads(1).await;
        let generation = NonZeroU64::new(15).unwrap();
        let edits = [ObjectErasure::puncture(object.clone(), seal, LeafPuncture::page(0))];
        let pending = tokio::spawn({
            let sender = Arc::clone(&keys);
            let edits = edits.clone();
            async move { sender.erase(seal.ring(), generation, &edits).await }
        });
        bucket.opened.notified().await;
        clock.advance(Duration::from_secs(16 * 60));
        let restarted = UnitKeyrings::with_clock(Arc::clone(keys.lineages().unwrap()), clock);
        let closure = restarted.close_swaps(seal.ring(), generation).await.unwrap().unwrap();
        assert_eq!(closure.closure, SwapClosure::Floor(15));
        bucket.resume.notify_one();
        assert!(matches!(pending.await.unwrap(), Err(Error::SwapGenerationClosed { closed_through: 15, .. })));
        assert!(matches!(keys.erase(seal.ring(), generation, &edits).await, Err(Error::SwapGenerationClosed { closed_through: 15, .. })));
        let leaf = Leaf { object: u32::from(seal.object), page: 0 };
        assert!(!keys.fresh(&object, seal).await.unwrap().is_punctured(leaf));
        let later = NonZeroU64::new(16).unwrap();
        assert_eq!(keys.erase(seal.ring(), later, &edits).await.unwrap(), KeyringCommit::InStep);
        assert!(keys.fresh(&object, seal).await.unwrap().is_punctured(leaf));
    }

    #[tokio::test]
    async fn a_provider_reply_at_the_lease_cutoff_observes_keyring_retirement() {
        let (keyrings, clock, bucket, object, seal) = pausing_keyring_reads(1).await;
        let opening = tokio::spawn({
            let keyrings = Arc::clone(&keyrings);
            async move { keyrings.lease(&object, seal).await }
        });
        bucket.opened.notified().await;
        keyrings
            .home().unwrap()
            .retire(seal.lineage, &keyring_name(seal.keyring))
            .await
            .unwrap();
        clock.advance(L_KEY);
        bucket.resume.notify_one();

        assert!(matches!(
            opening.await.unwrap(),
            Err(Error::KeyPunctured { .. })
        ));
        let slot = keyrings.leases.slot(seal.ring());
        let _guard = slot.lock().await;
        assert!(slot.live().is_none());
    }

    #[tokio::test]
    async fn retirement_clears_the_lease_and_blocks_a_new_reader_until_the_tombstone_lands() {
        let (keys, _, bucket, object, seal) = pausing_keyring_reads(0).await;
        keys.lease(&object, seal).await.unwrap();
        assert!(keys.leases.live_cached(&seal.ring()).is_some());

        bucket.pause_write.store(true, Ordering::SeqCst);
        let mut retiring = std::pin::pin!(keys.retire(seal.ring()));
        tokio::select! {
            _ = bucket.opened.notified() => {}
            _ = &mut retiring => panic!("retirement finished before the tombstone write"),
        }
        assert!(keys.leases.live_cached(&seal.ring()).is_none());
        let mut reader = std::pin::pin!(keys.lease(&object, seal));
        assert!(futures::poll!(&mut reader).is_pending());

        bucket.resume.notify_one();
        retiring.await.unwrap();
        assert!(matches!(reader.await, Err(Error::KeyPunctured { .. })));
        assert!(keys.leases.live_cached(&seal.ring()).is_none());
    }

    #[tokio::test]
    async fn a_fresh_assignment_discards_a_reply_at_the_lease_cutoff() {
        let (keyrings, clock, bucket, object, seal) = pausing_keyring_reads(1).await;
        let opening = tokio::spawn({
            let keyrings = Arc::clone(&keyrings);
            async move { keyrings.fresh_assignment(&object, seal).await }
        });
        bucket.opened.notified().await;
        keyrings.retire(seal.ring()).await.unwrap();
        clock.advance(L_KEY);
        bucket.resume.notify_one();

        assert!(matches!(opening.await.unwrap(), Err(Error::KeyPunctured { .. })));
    }

    #[tokio::test]
    async fn two_expired_keyring_reads_report_the_lease_cutoff() {
        let (keyrings, clock, bucket, object, seal) = pausing_keyring_reads(2).await;
        let mut opening = tokio::spawn({
            let keyrings = Arc::clone(&keyrings);
            async move { keyrings.lease(&object, seal).await }
        });
        for _ in 0..2 {
            tokio::select! {
                _ = bucket.opened.notified() => {}
                _ = &mut opening => panic!("The caller resolved before reading the keyring twice"),
            }
            clock.advance(L_KEY);
            bucket.resume.notify_one();
        }

        assert!(matches!(opening.await.unwrap(), Err(Error::KeyLeaseExpired { .. })));
        let slot = keyrings.leases.slot(seal.ring());
        let _guard = slot.lock().await;
        assert!(slot.live().is_none());
    }

    #[tokio::test]
    async fn a_retired_keyring_records_no_objects() {
        let keyrings = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([1; 16]));
        let seal = publication.assign(&ObjectKey::new("~objects/a/0").unwrap()).await.unwrap().seal;
        publication.publish().await.unwrap();
        assert_eq!(keyrings.recorded_objects(seal.ring()).await.unwrap(), Some(vec!["~objects/a/0".to_owned()]));

        keyrings.retire(seal.ring()).await.unwrap();
        assert_eq!(keyrings.recorded_objects(seal.ring()).await.unwrap(), None);
        assert_eq!(keyrings.named_objects(seal.ring()).await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_publication_names_its_objects_in_upload_order_only_once_published() {
        let keyrings = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([1; 16]));
        let (first, second) = (ObjectKey::new("~objects/a/0").unwrap(), ObjectKey::new("~objects/a/1").unwrap());
        let seal = publication.assign(&first).await.unwrap().seal;
        assert_eq!(seal, UnitSeal { lineage: LineageId([1; 16]), keyring: publication.ring().unwrap().keyring, object: 0 });
        assert_eq!(publication.assign(&second).await.unwrap().seal.object, 1);
        assert_eq!(publication.assign(&first).await.unwrap().seal.object, 0, "a retried upload keeps its ordinal");
        let (lineage, ring) = (seal.lineage, keyring_name(seal.keyring));
        let stored = keyrings.home().unwrap().read(lineage, &ring).await.unwrap().unwrap();
        assert_eq!(stored.objects().count(), 0, "no name is written before the publication is");

        publication.publish().await.unwrap();
        let stored = keyrings.home().unwrap().read(lineage, &ring).await.unwrap().unwrap();
        assert_eq!(stored.objects().collect::<Vec<_>>(), [(0, "~objects/a/0"), (1, "~objects/a/1")]);
    }

    #[tokio::test]
    async fn a_publication_refuses_its_next_object_once_its_keyring_is_retired() {
        let keyrings = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([4; 16]));
        let seal = publication.assign(&ObjectKey::new("~objects/a/0").unwrap()).await.unwrap().seal;
        publication.assign(&ObjectKey::new("~objects/a/1").unwrap()).await.unwrap();
        keyrings.retire(seal.ring()).await.unwrap();

        assert!(matches!(publication.assign(&ObjectKey::new("~objects/a/2").unwrap()).await, Err(Error::KeyPunctured { .. })));
        assert!(matches!(publication.assign(&ObjectKey::new("~objects/a/0").unwrap()).await, Err(Error::KeyPunctured { .. })),
            "a retried upload is refused too");
    }

    #[tokio::test]
    async fn a_publication_refuses_its_next_object_once_its_lineage_is_destroyed() {
        let keyrings = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
        let lineage = LineageId([5; 16]);
        let publication = PublicationKeys::new(Arc::clone(&keyrings), lineage);
        publication.assign(&ObjectKey::new("~objects/a/0").unwrap()).await.unwrap();
        keyrings.lineages().unwrap().delete(lineage).await.unwrap();

        assert!(matches!(publication.assign(&ObjectKey::new("~objects/a/1").unwrap()).await, Err(Error::KeyPunctured { .. })));
    }

    #[tokio::test]
    async fn a_publication_that_sealed_nothing_publishes_no_keyring() {
        let keyrings = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([3; 16]));
        publication.publish().await.unwrap();
        assert_eq!(keyrings.home().unwrap().read(LineageId([3; 16]), &keyring_name(publication.ring().unwrap().keyring)).await.unwrap(), None);
    }

    #[tokio::test]
    async fn puncturing_an_object_replaces_its_still_live_local_keyring() {
        let clock = Arc::new(ManualLeaseClock::default());
        let keyrings = memory_keyrings(clock).unwrap();
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([2; 16]));
        let object = ObjectKey::new("~objects/puncture/0").unwrap();
        let seal = publication.assign(&object).await.unwrap().seal;
        publication.publish().await.unwrap();
        let leaf = Leaf { object: u32::from(seal.object), page: 0 };

        assert!(!keyrings.lease(&object, seal).await.unwrap().0.is_punctured(leaf));
        keyrings.puncture_object(&object, seal).await.unwrap();
        assert!(keyrings.lease(&object, seal).await.unwrap().0.is_punctured(leaf));
        assert!(keyrings.fresh(&object, seal).await.unwrap().is_punctured(leaf));
    }

    #[tokio::test]
    async fn an_erase_records_its_successor_and_puncture_in_one_update_that_a_retry_repeats_harmlessly() {
        let keyrings = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([5; 16]));
        let object = ObjectKey::new("~objects/c/0").unwrap();
        let seal = publication.assign(&object).await.unwrap().seal;
        publication.publish().await.unwrap();
        let (issuer, child, stranger) = ([1; 16], [2; 16], [3; 16]);
        let successor = Successor { patch: "data/test/patches/p".into(), page: 0, scope: issuer, segment: 1 };
        let edit = ObjectErasure::successors(object.clone(), seal, NonEmptySuccessors::one(built(0, &successor)), Some(LeafPuncture::Whole));
        keyrings.erase(publication.ring().unwrap(), std::num::NonZeroU64::MIN, std::slice::from_ref(&edit)).await.unwrap();
        keyrings.erase(publication.ring().unwrap(), std::num::NonZeroU64::MIN, &[edit]).await.unwrap();

        assert_eq!(keyrings.successor(&object, seal, 0, &[child, issuer], KeyringRead::Leased).await.unwrap(), Some(successor),
            "a descendant follows its ancestor's successor");
        assert_eq!(keyrings.successor(&object, seal, 0, &[stranger], KeyringRead::Leased).await.unwrap(), None, "a database outside the scope does not");
        let (keyring, _) = keyrings.lease(&object, seal).await.unwrap();
        assert!(keyring.is_punctured(Leaf { object: 0, page: 0 }), "the old page no longer opens");
    }

    #[tokio::test]
    async fn a_successor_replaces_only_its_own_page_and_a_sparse_puncture_leaves_the_objects_other_pages() {
        let keyrings = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([7; 16]));
        let object = ObjectKey::new("~objects/d/0").unwrap();
        let seal = publication.assign(&object).await.unwrap().seal;
        publication.publish().await.unwrap();
        let (issuer, child, parent) = ([1; 16], [2; 16], [4; 16]);
        let nearer = Successor { patch: "data/test/patches/near".into(), page: 0, scope: issuer, segment: 1 };
        let farther = Successor { patch: "data/test/patches/far".into(), page: 0, scope: parent, segment: 1 };
        let edit = ObjectErasure::successors(
            object.clone(),
            seal,
            NonEmptySuccessors::from_vec(vec![built(3, &nearer), built(1, &farther)]).unwrap(),
            Some(LeafPuncture::page(3)),
        );
        keyrings.erase(publication.ring().unwrap(), std::num::NonZeroU64::MIN, &[edit]).await.unwrap();

        assert_eq!(keyrings.page_successors(&object, seal, 5, &[child, issuer, parent], KeyringRead::Leased).await.unwrap(),
            BTreeMap::from([(1, farther.clone()), (3, nearer.clone())]), "each page reads the successor on its own leaf");
        assert_eq!(keyrings.page_successors(&object, seal, 3, &[issuer], KeyringRead::Leased).await.unwrap(), BTreeMap::new(), "a page past the object's is not read");
        assert_eq!(keyrings.page_successors(&object, seal, 5, &[child], KeyringRead::Leased).await.unwrap(), BTreeMap::new(), "a scope outside the lineage is not read");
        assert_eq!(keyrings.primary_keyring(&object, seal).await.unwrap().lost_pages(5), BTreeSet::new(), "the punctured page has its successor");
        assert_eq!(keyrings.primary_keyring(&object, seal).await.unwrap().object_successors(5), vec![(1, farther), (3, nearer)]);
        let (keyring, _) = keyrings.lease(&object, seal).await.unwrap();
        assert!(keyring.is_punctured(Leaf { object: 0, page: 3 }), "the reached page no longer opens");
        assert!(!keyring.is_punctured(Leaf { object: 0, page: 2 }), "the object's other pages still open");
    }

    #[tokio::test]
    async fn a_primary_keyring_names_a_successor_another_node_recorded_within_the_lease() {
        let clock = Arc::new(ManualLeaseClock::default());
        let reader = memory_keyrings(clock.clone()).unwrap();
        let writer = Arc::new(UnitKeyrings::with_clock(Arc::clone(reader.lineages().unwrap()), clock));
        let publication = PublicationKeys::new(Arc::clone(&reader), LineageId([6; 16]));
        let object = ObjectKey::new("~objects/a/0").unwrap();
        let seal = publication.assign(&object).await.unwrap().seal;
        publication.publish().await.unwrap();
        let issuer = [9; 16];
        assert_eq!(reader.successor(&object, seal, 0, &[issuer], KeyringRead::Leased).await.unwrap(), None, "the reader leases the keyring");

        let successor = Successor { patch: "data/test/patches/q".into(), page: 0, scope: issuer, segment: 1 };
        let edit = ObjectErasure::successors(object.clone(), seal, NonEmptySuccessors::one(built(0, &successor)), None);
        writer.erase(publication.ring().unwrap(), std::num::NonZeroU64::MIN, &[edit]).await.unwrap();

        assert_eq!(reader.successor(&object, seal, 0, &[issuer], KeyringRead::Leased).await.unwrap(), None, "the lease still serves its copy");
        assert_eq!(recorded(&reader, &object, seal, 0).await, vec![successor.clone()],
            "the primary holds the successor the lease hides");
        assert_eq!(reader.successor(&object, seal, 0, &[issuer], KeyringRead::Fresh).await.unwrap(), Some(successor),
            "and so does a reader that reads past its lease");
    }

    /// The successors the primary records on page `page` of `object`.
    async fn recorded(keyrings: &UnitKeyrings, object: &ObjectKey, seal: UnitSeal, page: u32) -> Vec<Successor> {
        keyrings.primary_keyring(object, seal).await.unwrap().successors(page).cloned().collect()
    }

    /// `successor` on page `page`, built over a leaf that held no successor.
    fn built(page: u32, successor: &Successor) -> PageSuccessor {
        PageSuccessor { page, successor: successor.clone(), over: BTreeSet::new() }
    }

    /// A key-home bucket that can refuse every write, and can answer every read `Busy` once its next write lands.
    struct FaultingBucket {
        inner: MemoryKeyBucket,
        refuse_writes: AtomicBool,
        busy_after_write: AtomicBool,
        busy: AtomicBool,
    }

    impl FaultingBucket {
        fn new(name: &'static str) -> Arc<Self> {
            Arc::new(Self {
                inner: MemoryKeyBucket::new(name), refuse_writes: AtomicBool::new(false),
                busy_after_write: AtomicBool::new(false), busy: AtomicBool::new(false),
            })
        }
    }

    impl Objects for FaultingBucket {
        fn get<'a>(&'a self, path: &'a str) -> BoxFuture<'a, std::result::Result<Option<(Bytes, Tag)>, RegisterError>> {
            if self.busy.load(Ordering::SeqCst) { return Box::pin(async { Err(RegisterError::Busy) }); }
            self.inner.get(path)
        }

        fn put_if<'a>(&'a self, path: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
            Box::pin(async move {
                if self.refuse_writes.load(Ordering::SeqCst) { return Err(RegisterError::Busy); }
                let written = self.inner.put_if(path, bytes, condition).await?;
                if self.busy_after_write.load(Ordering::SeqCst) { self.busy.store(true, Ordering::SeqCst); }
                Ok(written)
            })
        }
    }

    impl Bucket for FaultingBucket {
        fn name(&self) -> &str { Bucket::name(&self.inner) }

        fn versioning(&self) -> BoxFuture<'_, std::result::Result<Versioning, RegisterError>> { self.inner.versioning() }

        fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, std::result::Result<BucketEntries, RegisterError>> { self.inner.list(prefix) }

        fn list_page<'a>(
            &'a self, prefix: &'a str, after: Option<&'a str>, limit: usize,
        ) -> BoxFuture<'a, std::result::Result<BucketListPage, RegisterError>> {
            self.inner.list_page(prefix, after, limit)
        }
    }

    /// A refusal as moved tells an erase job that it may destroy the patches it was about to name, so a swap that
    /// landed must never answer it, whatever a lagging recovery copy shows.
    #[tokio::test]
    async fn a_landed_swap_read_back_from_a_lagging_recovery_copy_is_not_refused_as_moved() {
        let (primary, recovery) = (FaultingBucket::new("primary"), FaultingBucket::new("recovery"));
        let home = PublicationKeyHome::open("domain", primary.clone(), recovery.clone(), keyhome::KeyRuntime::host()).await.unwrap();
        let kms = Arc::new(MemoryKms::new(Key32::new([7; 32]), rtdb_effects::system::entropy()));
        let keyrings = Arc::new(UnitKeyrings::new(Arc::new(LineageSecrets::new(Arc::new(home), kms))));
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([8; 16]));
        let object = ObjectKey::new("~objects/e/0").unwrap();
        let seal = publication.assign(&object).await.unwrap().seal;
        publication.publish().await.unwrap();
        let first = Successor { patch: "data/test/patches/first.pages".into(), page: 0, scope: [1; 16], segment: 1 };
        let second = Successor { patch: "data/test/patches/second.pages".into(), page: 0, scope: [2; 16], segment: 1 };

        recovery.refuse_writes.store(true, Ordering::SeqCst);
        let edit = ObjectErasure::successors(object.clone(), seal, NonEmptySuccessors::one(built(2, &first)), None);
        assert_eq!(keyrings.erase(publication.ring().unwrap(), std::num::NonZeroU64::MIN, &[edit]).await.unwrap(), KeyringCommit::Behind);

        primary.busy_after_write.store(true, Ordering::SeqCst);
        let over = PageSuccessor { page: 2, successor: second.clone(), over: BTreeSet::from([first.clone()]) };
        let edit = ObjectErasure::successors(object.clone(), seal, NonEmptySuccessors::one(over), None);
        let refused = keyrings.erase(publication.ring().unwrap(), std::num::NonZeroU64::MIN, &[edit]).await.unwrap_err();
        assert!(!matches!(refused, Error::SuccessorMoved { .. }), "{refused:?}");

        primary.busy_after_write.store(false, Ordering::SeqCst);
        primary.busy.store(false, Ordering::SeqCst);
        assert_eq!(recorded(&keyrings, &object, seal, 2).await, vec![first, second], "the swap landed");
    }

    /// The secondary refused an erase's follow and then the primary went out of reach. A reader may be served the
    /// secondary's copy, which lacks the successor. A destructive decision is refused until the primary answers.
    #[tokio::test]
    async fn a_lagging_secondary_serves_a_reader_and_decides_nothing_while_the_primary_is_out() {
        let (primary, recovery) = (FaultingBucket::new("primary"), FaultingBucket::new("recovery"));
        let home = PublicationKeyHome::open("domain", primary.clone(), recovery.clone(), keyhome::KeyRuntime::host()).await.unwrap();
        let kms = Arc::new(MemoryKms::new(Key32::new([7; 32]), rtdb_effects::system::entropy()));
        let keyrings = Arc::new(UnitKeyrings::new(Arc::new(LineageSecrets::new(Arc::new(home), kms))));
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([8; 16]));
        let object = ObjectKey::new("~objects/e/0").unwrap();
        let seal = publication.assign(&object).await.unwrap().seal;
        publication.publish().await.unwrap();
        let ring = publication.ring().unwrap();
        let successor = Successor { patch: "data/test/patches/p.pages".into(), page: 0, scope: [1; 16], segment: 1 };

        recovery.refuse_writes.store(true, Ordering::SeqCst);
        let edit = ObjectErasure::successors(object.clone(), seal, NonEmptySuccessors::one(built(2, &successor)), None);
        assert_eq!(keyrings.erase(ring, std::num::NonZeroU64::MIN, &[edit]).await.unwrap(), KeyringCommit::Behind);
        assert_eq!(recorded(&keyrings, &object, seal, 2).await, vec![successor.clone()], "the primary decides while the secondary lags");

        primary.busy.store(true, Ordering::SeqCst);
        let served = keyrings.fresh(&object, seal).await.unwrap();
        assert!(served.successors(Leaf { object: 0, page: 2 }).next().is_none(), "the reader is served the copy that missed the erase");
        assert!(matches!(keyrings.primary_keyring(&object, seal).await, Err(Error::KeyHomeBusy { .. })));
        assert!(matches!(keyrings.named_objects(ring).await, Err(Error::KeyHomeBusy { .. })));
        assert!(matches!(keyrings.recorded_objects(ring).await, Err(Error::KeyHomeBusy { .. })));

        primary.busy.store(false, Ordering::SeqCst);
        assert_eq!(recorded(&keyrings, &object, seal, 2).await, vec![successor], "the decision resumes on what the primary holds");
    }

    /// A keyring created while the secondary was out is absent there and live in the primary. During an outage of the
    /// primary its absence is unknown, never a missing key.
    #[tokio::test]
    async fn an_absence_in_the_secondary_is_not_a_missing_keyring_while_the_primary_is_out() {
        let (primary, recovery) = (FaultingBucket::new("primary"), FaultingBucket::new("recovery"));
        let home = PublicationKeyHome::open("test", primary.clone(), recovery.clone(), keyhome::KeyRuntime::host()).await.unwrap();
        let kms = Arc::new(MemoryKms::new(Key32::new([7; 32]), rtdb_effects::system::entropy()));
        let keyrings = Arc::new(UnitKeyrings::new(Arc::new(LineageSecrets::new(Arc::new(home), kms))));
        let ring = KeyringId { lineage: LineageId([8; 16]), keyring: [7; 16] };
        keyrings.lineages().unwrap().create(ring.lineage).await.unwrap();
        recovery.refuse_writes.store(true, Ordering::SeqCst);
        keyrings.ensure_keyring(ring).await.unwrap();
        assert!(held(&primary.inner, ring).await.is_some() && held(&recovery.inner, ring).await.is_none(), "only the primary took the keyring");
        let object = ObjectKey::new("~objects/e/0").unwrap();
        let seal = UnitSeal { lineage: ring.lineage, keyring: ring.keyring, object: 0 };

        primary.busy.store(true, Ordering::SeqCst);
        assert!(matches!(keyrings.fresh(&object, seal).await, Err(Error::KeyHomeBusy { .. })));
        assert!(matches!(keyrings.puncture_object(&object, seal).await, Err(Error::KeyHomeBusy { .. })));

        primary.busy.store(false, Ordering::SeqCst);
        assert!(keyrings.fresh(&object, seal).await.is_ok());
    }

    #[tokio::test]
    async fn a_fold_replaces_exactly_the_successors_it_was_built_from() {
        let keyrings = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([8; 16]));
        let object = ObjectKey::new("~objects/e/0").unwrap();
        let seal = publication.assign(&object).await.unwrap().seal;
        publication.publish().await.unwrap();
        let ring = publication.ring().unwrap();
        let named = |patch: &str, scope| Successor { patch: format!("data/test/patches/{patch}"), page: 0, scope, segment: 1 };
        let (first, last, raced) = (named("first", [1; 16]), named("last", [1; 16]), named("raced", [2; 16]));
        let edit = ObjectErasure::successors(object.clone(), seal, NonEmptySuccessors::one(built(0, &first)), Some(LeafPuncture::Whole));
        keyrings.erase(ring, std::num::NonZeroU64::MIN, &[edit]).await.unwrap();

        let fold = LeafFold {
            object: object.clone(), seal, page: 0, over: BTreeSet::from([first.clone()]), next: BTreeSet::from([last.clone()]),
        };
        assert_eq!(keyrings.fold(ring, &[fold.clone()]).await.unwrap(), KeyringCommit::InStep);
        assert_eq!(recorded(&keyrings, &object, seal, 0).await, vec![last.clone()]);
        assert_eq!(keyrings.fold(ring, &[fold.clone()]).await.unwrap(), KeyringCommit::InStep, "a retry of a landed fold is kept");
        let (keyring, _) = keyrings.lease(&object, seal).await.unwrap();
        assert!(keyring.is_punctured(Leaf { object: 0, page: 0 }), "a fold opens no punctured page again");

        let over = PageSuccessor { page: 0, successor: raced.clone(), over: BTreeSet::from([last.clone()]) };
        let edit = ObjectErasure::successors(object.clone(), seal, NonEmptySuccessors::one(over), None);
        keyrings.erase(ring, std::num::NonZeroU64::MIN.saturating_add(1), &[edit]).await.unwrap();
        assert!(matches!(keyrings.fold(ring, &[fold]).await, Err(Error::SuccessorMoved { page: 0, .. })));
        assert_eq!(recorded(&keyrings, &object, seal, 0).await, vec![last, raced], "the refused fold wrote nothing");
    }

    #[tokio::test]
    async fn an_erase_built_over_a_leaf_that_gained_a_successor_since_is_refused_and_writes_nothing() {
        let keyrings = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([8; 16]));
        let object = ObjectKey::new("~objects/e/0").unwrap();
        let seal = publication.assign(&object).await.unwrap().seal;
        publication.publish().await.unwrap();
        let (ancestor, descendant) = ([1; 16], [2; 16]);
        let first = Successor { patch: "data/test/patches/ancestor".into(), page: 0, scope: ancestor, segment: 1 };
        let raced = Successor { patch: "data/test/patches/descendant".into(), page: 0, scope: descendant, segment: 1 };
        let ancestors = ObjectErasure::successors(object.clone(), seal, NonEmptySuccessors::one(built(2, &first)), Some(LeafPuncture::page(2)));
        let descendants = ObjectErasure::successors(object.clone(), seal, NonEmptySuccessors::one(built(2, &raced)), None);
        keyrings.erase(publication.ring().unwrap(), std::num::NonZeroU64::MIN, &[ancestors.clone()]).await.unwrap();

        assert!(matches!(keyrings.erase(publication.ring().unwrap(), std::num::NonZeroU64::MIN, &[descendants]).await, Err(Error::SuccessorMoved { page: 2, .. })),
            "the descendant's patch was read from the page the ancestor's successor now replaces");
        assert_eq!(recorded(&keyrings, &object, seal, 2).await, vec![first.clone()], "the refused swap wrote nothing");
        keyrings.erase(publication.ring().unwrap(), std::num::NonZeroU64::MIN, &[ancestors]).await.unwrap();

        let rebuilt = ObjectErasure::successors(
            object.clone(),
            seal,
            NonEmptySuccessors::one(PageSuccessor { page: 2, successor: raced.clone(), over: BTreeSet::from([first.clone()]) }),
            None,
        );
        keyrings.erase(publication.ring().unwrap(), std::num::NonZeroU64::MIN, &[rebuilt]).await.unwrap();
        assert_eq!(recorded(&keyrings, &object, seal, 2).await, vec![first, raced], "one built over the leaf as it stands lands");
    }

    #[tokio::test]
    async fn an_assignment_seals_under_its_own_lease_until_it_ends_and_then_only_under_a_fresh_read() {
        let clock = Arc::new(ManualLeaseClock::default());
        let keyrings = memory_keyrings(clock.clone()).unwrap();
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([6; 16]));
        publication.assign(&ObjectKey::new("~objects/d/0").unwrap()).await.unwrap();
        let object = ObjectKey::new("~objects/d/1").unwrap();
        let assigned = publication.assign(&object).await.unwrap();
        let leased = assigned.leased().expect("an assignment seals within its lease");
        let assigned = publication.renewed(&object, assigned).await.unwrap();
        assert!(Arc::ptr_eq(&assigned.leased().unwrap(), &leased), "a seal before the lease ends keeps the keyring it was assigned");

        clock.advance(L_KEY);
        assert!(assigned.leased().is_none(), "no seal uses the keyring once its lease has ended");
        keyrings.home().unwrap().update(assigned.seal.lineage, &keyring_name(assigned.seal.keyring), Mutation::Maintenance, |keyring| keyring.puncture_object(0))
            .await.unwrap();
        let renewed = publication.renewed(&object, assigned).await.unwrap();
        assert!(renewed.leased().unwrap().is_punctured(Leaf { object: 0, page: 0 }), "the ended lease is read again from the key home");
    }

    #[tokio::test]
    async fn an_assignment_whose_lease_ended_after_its_keyring_was_retired_refuses_to_seal() {
        let clock = Arc::new(ManualLeaseClock::default());
        let keyrings = memory_keyrings(clock.clone()).unwrap();
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([7; 16]));
        publication.assign(&ObjectKey::new("~objects/e/0").unwrap()).await.unwrap();
        let object = ObjectKey::new("~objects/e/1").unwrap();
        let assigned = publication.assign(&object).await.unwrap();
        keyrings.retire(assigned.seal.ring()).await.unwrap();

        clock.advance(L_KEY);
        assert!(matches!(publication.renewed(&object, assigned).await, Err(Error::KeyPunctured { .. })));
    }

    #[tokio::test]
    async fn a_keyring_is_used_no_longer_than_the_family_key_that_opened_it() {
        let (keyrings, _, _, clock) = two_regions().await;
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([2; 16]));
        let object = ObjectKey::new("~objects/b/0").unwrap();
        let seal = publication.assign(&object).await.unwrap().seal;
        let node = || UnitKeyrings::with_clock(Arc::clone(keyrings.lineages().unwrap()), clock.clone());
        clock.advance(L_KEY / 4);
        assert_eq!(node().lease(&object, seal).await.unwrap().1, L_KEY, "the family key was read at the start");
        assert!(node().fresh_assignment(&object, seal).await.unwrap().has_live_lease());
        clock.advance(L_KEY / 4);
        assert_eq!(node().lease(&object, seal).await.unwrap().1, L_KEY + L_KEY / 2, "a family key with half a term left is read again");
    }

    #[tokio::test]
    async fn a_keyring_is_read_again_once_its_lease_ends() {
        let clock = Arc::new(ManualLeaseClock::default());
        let keyrings = memory_keyrings(clock.clone()).unwrap();
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([2; 16]));
        let object = ObjectKey::new("~objects/b/0").unwrap();
        let seal = publication.assign(&object).await.unwrap().seal;
        let (_, until) = keyrings.lease(&object, seal).await.unwrap();
        assert_eq!(until, L_KEY);
        keyrings.home().unwrap().update(seal.lineage, &keyring_name(seal.keyring), Mutation::Maintenance, |keyring| keyring.puncture_object(0))
            .await.unwrap();
        assert!(!keyrings.lease(&object, seal).await.unwrap().0.is_punctured(Leaf { object: 0, page: 0 }),
            "the leased copy serves until its lease ends");
        clock.advance(L_KEY);
        assert!(keyrings.lease(&object, seal).await.unwrap().0.is_punctured(Leaf { object: 0, page: 0 }));
    }

    #[test]
    fn leaf_puncture_and_object_change_reject_empty_and_merge_monotonically() {
        assert!(LeafPuncture::pages(BTreeSet::new()).is_none());
        assert!(NonEmptySuccessors::from_vec(Vec::new()).is_none());
        let p1 = LeafPuncture::page(1);
        let p2 = LeafPuncture::page(2);
        let merged = p1.merge(p2);
        assert_eq!(merged, LeafPuncture::pages(BTreeSet::from([1, 2])).unwrap());
        assert_eq!(merged.merge(LeafPuncture::Whole), LeafPuncture::Whole);
        let succ = Successor { patch: "data/test/patches/p".into(), page: 0, scope: [1; 16], segment: 7 };
        let with_puncture = ObjectChange::Successors {
            successors: NonEmptySuccessors::one(built(0, &succ)),
            puncture: Some(LeafPuncture::page(0)),
        };
        let without_puncture = ObjectChange::Successors {
            successors: NonEmptySuccessors::one(built(1, &succ)),
            puncture: None,
        };
        assert_eq!(with_puncture.merge(without_puncture).puncture(), Some(&LeafPuncture::page(0)));
    }

    /// A recovery-region bucket that refuses every keyring write while `refusing` is set, as a recovery region out of
    /// reach for the key home's follow.
    struct RecoveryRefusing {
        inner: MemoryKeyBucket,
        refusing: std::sync::atomic::AtomicBool,
    }

    impl Objects for RecoveryRefusing {
        fn get<'a>(&'a self, path: &'a str) -> BoxFuture<'a, std::result::Result<Option<(Bytes, Tag)>, RegisterError>> {
            self.inner.get(path)
        }

        fn put_if<'a>(&'a self, path: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
            if path.contains("/keyrings/") && self.refusing.load(Ordering::SeqCst) {
                return Box::pin(async { Err(RegisterError::Busy) });
            }
            self.inner.put_if(path, bytes, condition)
        }
    }

    impl Bucket for RecoveryRefusing {
        fn name(&self) -> &str {
            self.inner.name()
        }

        fn versioning(&self) -> BoxFuture<'_, std::result::Result<Versioning, RegisterError>> {
            self.inner.versioning()
        }

        fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, std::result::Result<BucketEntries, RegisterError>> {
            self.inner.list(prefix)
        }

        fn list_page<'a>(
            &'a self, prefix: &'a str, after: Option<&'a str>, limit: usize,
        ) -> BoxFuture<'a, std::result::Result<BucketListPage, RegisterError>> {
            self.inner.list_page(prefix, after, limit)
        }
    }

    /// Keyrings over a serving-region bucket and a recovery-region bucket the test can take out of reach.
    async fn two_regions() -> (Arc<UnitKeyrings>, Arc<MemoryKeyBucket>, Arc<RecoveryRefusing>, Arc<ManualLeaseClock>) {
        let clock = Arc::new(ManualLeaseClock::default());
        let serving = Arc::new(MemoryKeyBucket::new("primary"));
        let recovery = Arc::new(RecoveryRefusing { inner: MemoryKeyBucket::new("secondary"), refusing: Default::default() });
        let home = Arc::new(PublicationKeyHome::open("test", serving.clone(), recovery.clone(), keyhome::KeyRuntime::host()).await.unwrap());
        let kms = Arc::new(MemoryKms::new(Key32::new([7; 32]), rtdb_effects::system::entropy()));
        let lineages = Arc::new(LineageSecrets::with_clock(home, kms, clock.clone()));
        (Arc::new(UnitKeyrings::with_clock(lineages, clock.clone())), serving, recovery, clock)
    }

    fn keyring_path(ring: KeyringId) -> String {
        format!("keys/test/keyrings/{}/{}", hex_bytes(&ring.lineage.0), hex_bytes(&ring.keyring))
    }

    async fn held(bucket: &MemoryKeyBucket, ring: KeyringId) -> Option<Bytes> {
        bucket.get(&keyring_path(ring)).await.unwrap().map(|(bytes, _)| bytes)
    }

    #[tokio::test]
    async fn an_erase_commits_on_the_serving_region_while_its_follow_is_refused() {
        let (keyrings, serving, recovery, _) = two_regions().await;
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([8; 16]));
        let object = ObjectKey::new("~objects/erase/0").unwrap();
        let seal = publication.assign(&object).await.unwrap().seal;
        publication.publish().await.unwrap();
        let before = held(&recovery.inner, seal.ring()).await;
        recovery.refusing.store(true, Ordering::SeqCst);

        let edits = [ObjectErasure::puncture(object.clone(), seal, LeafPuncture::page(0))];
        assert_eq!(keyrings.erase(seal.ring(), std::num::NonZeroU64::MIN, &edits).await.unwrap(), KeyringCommit::Behind);
        let committed = held(&serving, seal.ring()).await;
        assert_ne!(committed, before);
        assert_eq!(held(&recovery.inner, seal.ring()).await, before);
        assert!(keyrings.fresh(&object, seal).await.unwrap().is_punctured(Leaf { object: 0, page: 0 }));

        assert_eq!(keyrings.erase(seal.ring(), std::num::NonZeroU64::MIN, &edits).await.unwrap(), KeyringCommit::Behind);
        assert_eq!(held(&serving, seal.ring()).await, committed);
    }

    #[tokio::test]
    async fn a_primary_fence_with_lost_follow_blocks_retries_but_owes_recovery() {
        let (keys, serving, recovery, clock) = two_regions().await;
        let publication = PublicationKeys::new(Arc::clone(&keys), LineageId([8; 16]));
        let object = ObjectKey::new("~objects/erase/1").unwrap();
        let seal = publication.assign(&object).await.unwrap().seal;
        publication.publish().await.unwrap();
        let generation = std::num::NonZeroU64::new(15).unwrap();
        let older = UnitKeyrings::with_clock(Arc::clone(keys.lineages().unwrap()), clock.clone());
        let later = UnitKeyrings::with_clock(Arc::clone(keys.lineages().unwrap()), clock.clone());
        let (_, first_lease) = older.range_lease(&object, seal).await.unwrap();
        clock.advance(L_KEY / 2);
        let (_, late_lease) = later.range_lease(&object, seal).await.unwrap();
        recovery.refusing.store(true, Ordering::SeqCst);
        let landed = ObjectErasure::puncture(object.clone(), seal, LeafPuncture::page(0));
        assert_eq!(keys.erase(seal.ring(), generation, &[landed]).await.unwrap(), KeyringCommit::Behind);
        assert!(matches!(keys.close_swaps(seal.ring(), generation).await, Err(Error::KeyHomeUnsettled { .. })));
        let closed = held(&serving, seal.ring()).await;
        assert_ne!(closed, held(&recovery.inner, seal.ring()).await);
        let late = ObjectErasure::puncture(object.clone(), seal, LeafPuncture::page(1));
        assert!(matches!(keys.erase(seal.ring(), generation, &[late]).await, Err(Error::SwapGenerationClosed { closed_through: 15, .. })));
        recovery.refusing.store(false, Ordering::SeqCst);
        let restarted = UnitKeyrings::with_clock(Arc::clone(keys.lineages().unwrap()), Arc::clone(keys.clock()));
        let closure = restarted.close_swaps(seal.ring(), generation).await.unwrap().unwrap();
        assert_eq!(closure.closure, SwapClosure::Floor(15));
        assert!(restarted.confirm_swaps(&closure).await.unwrap());
        assert_eq!(closed, held(&recovery.inner, seal.ring()).await);
        let current = keys.fresh(&object, seal).await.unwrap();
        assert!(current.is_punctured(Leaf { object: 0, page: 0 }));
        assert!(!current.is_punctured(Leaf { object: 0, page: 1 }));
        clock.advance(L_KEY / 2);
        assert!(!first_lease.live());
        assert!(late_lease.live());
        let (cached, reused) = later.range_lease(&object, seal).await.unwrap();
        assert_eq!(late_lease.until(), reused.until());
        assert!(!cached.is_punctured(Leaf { object: 0, page: 0 }));
        drop(cached);
        clock.advance(L_KEY / 2);
        assert!(!reused.live());
        assert!(later.range_lease(&object, seal).await.unwrap().0.is_punctured(Leaf { object: 0, page: 0 }));
    }

    #[tokio::test]
    async fn a_later_maintenance_edit_keeps_the_swap_floor_and_confirmation_follows_it() {
        let (keys, serving, recovery, _) = two_regions().await;
        let publication = PublicationKeys::new(Arc::clone(&keys), LineageId([8; 16]));
        let object = ObjectKey::new("~objects/settle/1").unwrap();
        let seal = publication.assign(&object).await.unwrap().seal;
        publication.publish().await.unwrap();
        let ring = seal.ring();
        let generation = std::num::NonZeroU64::new(15).unwrap();
        let closed = keys.close_swaps(ring, generation).await.unwrap().unwrap();
        recovery.refusing.store(true, Ordering::SeqCst);
        assert!(keys.puncture_object(&object, seal).await.is_err());
        assert_ne!(held(&serving, ring).await, held(&recovery.inner, ring).await);
        assert_eq!(keys.swap_closed_through(ring).await.unwrap(), 15);
        assert!(matches!(keys.confirm_swaps(&closed).await, Err(Error::KeyHomeUnsettled { .. })));
        recovery.refusing.store(false, Ordering::SeqCst);
        assert!(keys.confirm_swaps(&closed).await.unwrap());
        assert_eq!(held(&serving, ring).await, held(&recovery.inner, ring).await);
        keys.retire(ring).await.unwrap();
        let retired = keys.close_swaps(ring, generation).await.unwrap().unwrap();
        assert_eq!(retired.closure, SwapClosure::Gone);
        assert!(keys.confirm_swaps(&retired).await.unwrap());
    }

    #[tokio::test]
    async fn a_keyring_retired_before_it_stood_takes_no_late_create_even_without_its_family_key() {
        let keys = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
        let claims = RingClaims::read(false, Observed::now());
        for family_gone in [false, true] {
            let ring = KeyringId { lineage: LineageId([7; 16]), keyring: [u8::from(family_gone); 16] };
            keys.lineages().unwrap().create(ring.lineage).await.unwrap();
            let late = Keyring::new(keys.entropy().as_ref()).unwrap();
            if family_gone { keys.lineages().unwrap().delete(ring.lineage).await.unwrap(); }
            let absent = keys.inventory(ring).await.unwrap().unwrap();
            assert!(absent.names().is_none());
            given_up(absent, claims).retire().await.unwrap();
            assert_eq!(keys.settle(ring).await.unwrap(), KeyringRegions::Retired);
            assert!(matches!(keys.home().unwrap().create(ring.lineage, &keyring_name(ring.keyring), late).await, Err(keyhome::Error::Punctured)));
        }
    }

    #[tokio::test]
    async fn swaps_of_a_destroyed_family_are_closed() {
        let keys = memory_keyrings(Arc::new(ManualLeaseClock::default())).unwrap();
        let ring = KeyringId { lineage: LineageId([7; 16]), keyring: [1; 16] };
        keys.ensure_keyring(ring).await.unwrap();
        keys.lineages().unwrap().delete(ring.lineage).await.unwrap();
        let closed = keys.close_swaps(ring, std::num::NonZeroU64::new(15).unwrap()).await.unwrap().unwrap();
        assert_eq!(closed.closure, SwapClosure::Gone);
        assert_eq!(keys.swap_closed_through(ring).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn a_puncture_the_recovery_region_missed_settles_behind_until_it_holds_it_then_live() {
        let (keyrings, serving, recovery, _) = two_regions().await;
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([8; 16]));
        let object = ObjectKey::new("~objects/settle/0").unwrap();
        let seal = publication.assign(&object).await.unwrap().seal;
        publication.publish().await.unwrap();
        assert_eq!(keyrings.settle(seal.ring()).await.unwrap(), KeyringRegions::Live);

        recovery.refusing.store(true, Ordering::SeqCst);
        assert!(keyrings.puncture_object(&object, seal).await.is_err(), "the recovery region does not acknowledge the puncture");
        assert!(keyrings.fresh(&object, seal).await.unwrap().is_punctured(Leaf { object: 0, page: 0 }), "the serving region took it");
        assert_ne!(held(&serving, seal.ring()).await, held(&recovery.inner, seal.ring()).await);
        assert_eq!(keyrings.settle(seal.ring()).await.unwrap(), KeyringRegions::Behind);

        recovery.refusing.store(false, Ordering::SeqCst);
        assert_eq!(keyrings.settle(seal.ring()).await.unwrap(), KeyringRegions::Live);
        assert_eq!(held(&serving, seal.ring()).await, held(&recovery.inner, seal.ring()).await, "the recovery region holds the puncture");
    }

    #[tokio::test]
    async fn a_retirement_settles_retired_only_once_both_regions_hold_the_tombstone_and_no_keyring_settles_absent() {
        let (keyrings, serving, recovery, _) = two_regions().await;
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([9; 16]));
        let object = ObjectKey::new("~objects/retire/0").unwrap();
        let seal = publication.assign(&object).await.unwrap().seal;
        publication.publish().await.unwrap();

        recovery.refusing.store(true, Ordering::SeqCst);
        assert!(keyrings.retire(seal.ring()).await.is_err(), "the recovery region does not acknowledge the tombstone");
        assert_eq!(keyrings.recorded_objects(seal.ring()).await.unwrap(), None, "the serving region holds the keyring retired");
        assert_eq!(keyrings.settle(seal.ring()).await.unwrap(), KeyringRegions::Behind, "the destruction is still in flight");

        recovery.refusing.store(false, Ordering::SeqCst);
        assert_eq!(keyrings.settle(seal.ring()).await.unwrap(), KeyringRegions::Retired);
        assert_eq!(held(&serving, seal.ring()).await, held(&recovery.inner, seal.ring()).await, "both regions hold the tombstone");

        let never = KeyringId { lineage: LineageId([9; 16]), keyring: [0xAB; 16] };
        assert_eq!(keyrings.settle(never).await.unwrap(), KeyringRegions::Absent);
    }

    #[tokio::test]
    async fn a_publication_seals_while_the_recovery_region_is_out_and_settling_brings_it_the_stored_keyring() {
        let (keyrings, serving, recovery, _) = two_regions().await;
        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([10; 16]));
        let object = ObjectKey::new("~objects/created/0").unwrap();

        recovery.refusing.store(true, Ordering::SeqCst);
        let assigned = publication.assign(&object).await.unwrap();
        let ring = publication.ring().unwrap();
        let stored = held(&serving, ring).await;
        assert!(stored.is_some(), "the serving region stored the keyring");
        assert_eq!(held(&recovery.inner, ring).await, None);
        assert_eq!(keyrings.settle(ring).await.unwrap(), KeyringRegions::Behind);

        recovery.refusing.store(false, Ordering::SeqCst);
        assert_eq!(keyrings.settle(ring).await.unwrap(), KeyringRegions::Live);
        assert_eq!(held(&serving, ring).await, stored, "settling changes nothing in the serving region");
        assert_eq!(held(&recovery.inner, ring).await, stored);
        let opened = keyrings.fresh(&object, assigned.seal).await.unwrap();
        assert_eq!(assigned.leased().as_deref(), Some(&opened), "the publication seals under the keyring stored");
    }

    /// A serving-region bucket that goes `Busy` immediately after accepting its first armed keyring replace, forcing
    /// the post-`Unsettled` read-back onto the lagging recovery bucket and the next retry attempt into `Busy`.
    struct PrimaryBusyAfterWrite {
        inner: MemoryKeyBucket,
        arm: std::sync::atomic::AtomicBool,
        busy: std::sync::atomic::AtomicBool,
    }

    impl Objects for PrimaryBusyAfterWrite {
        fn get<'a>(&'a self, path: &'a str) -> BoxFuture<'a, std::result::Result<Option<(Bytes, Tag)>, RegisterError>> {
            if path.contains("/keyrings/") && self.busy.load(Ordering::SeqCst) {
                return Box::pin(async { Err(RegisterError::Busy) });
            }
            self.inner.get(path)
        }

        fn put_if<'a>(&'a self, path: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
            if path.contains("/keyrings/") && self.busy.load(Ordering::SeqCst) {
                return Box::pin(async { Err(RegisterError::Busy) });
            }
            let arm = path.contains("/keyrings/") && self.arm.swap(false, Ordering::SeqCst);
            let put = self.inner.put_if(path, bytes, condition);
            Box::pin(async move {
                let tag = put.await?;
                if arm {
                    self.busy.store(true, Ordering::SeqCst);
                }
                Ok(tag)
            })
        }
    }

    impl Bucket for PrimaryBusyAfterWrite {
        fn name(&self) -> &str { self.inner.name() }
        fn versioning(&self) -> BoxFuture<'_, std::result::Result<Versioning, RegisterError>> { self.inner.versioning() }
        fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, std::result::Result<BucketEntries, RegisterError>> { self.inner.list(prefix) }

        fn list_page<'a>(
            &'a self, prefix: &'a str, after: Option<&'a str>, limit: usize,
        ) -> BoxFuture<'a, std::result::Result<BucketListPage, RegisterError>> {
            self.inner.list_page(prefix, after, limit)
        }
    }

    #[tokio::test]
    async fn a_keyring_update_preserves_unsettled_across_later_errors_and_exhaustion() {
        let clock = Arc::new(ManualLeaseClock::default());
        let serving = Arc::new(PrimaryBusyAfterWrite {
            inner: MemoryKeyBucket::new("primary"),
            arm: Default::default(),
            busy: Default::default(),
        });
        let recovery = Arc::new(RecoveryRefusing {
            inner: MemoryKeyBucket::new("secondary"),
            refusing: Default::default(),
        });
        let home = Arc::new(PublicationKeyHome::open("test", serving.clone(), recovery.clone(), keyhome::KeyRuntime::host()).await.unwrap());
        let kms = Arc::new(MemoryKms::new(Key32::new([7; 32]), rtdb_effects::system::entropy()));
        let lineages = Arc::new(LineageSecrets::with_clock(home, kms, clock.clone()));
        let keyrings = Arc::new(UnitKeyrings::with_clock(lineages, clock));

        let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([11; 16]));
        let object = ObjectKey::new("~objects/doubt/0").unwrap();
        let seal = publication.assign(&object).await.unwrap().seal;
        publication.publish().await.unwrap();
        let before = held(&serving.inner, seal.ring()).await;

        serving.arm.store(true, Ordering::SeqCst);
        recovery.refusing.store(true, Ordering::SeqCst);
        let result = keyrings
            .home().unwrap()
            .update(seal.lineage, &keyring_name(seal.keyring), Mutation::Maintenance, |keyring| keyring.puncture_object(0))
            .await;
        assert!(
            matches!(result, Err(keyhome::Error::Unsettled(_))),
            "a later Busy after an earlier Unsettled must never downgrade doubt: {result:?}"
        );
        assert_ne!(
            held(&serving.inner, seal.ring()).await,
            before,
            "the primary actually stored the update on attempt 0"
        );
    }
}
