//! Keyrings: one per publication, sealed under its lineage key in the key home.
//!
//! A keyring holds the publication's GGM cover, the successors that replace pages an erase rewrote, and the subtrees
//! it punctured. Every change but one is a set addition, so writers merge by re-reading: [`Keyrings::update`] applies
//! its change to the state it has just read, never to a copy held across a conflict, and a seed a concurrent puncture
//! removed cannot come back. A fold replaces the successors of a leaf, and only the exact set it was built from.

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
    ops::ControlFlow,
    sync::Arc,
    time::Duration,
};

use keyhome::{Change, Error, Held, Result};
use rtdb_blob::mutation::{MutationSends, Sent};
use bijection_effects::Entropy;
use rtdb_blob::{Dated, ReadSince};
use rtdb_reclaim::{NameEvidence, RingClaims, RingEnded, RingKept};
use rtdb_storage_encoding::ordered_hex::hex_bytes;

use crate::{key_state::KeyState, names::directory::KEYRINGS};

use super::{
    Keyring, KeyringCommit, LineageId, LineageSecrets, Successor,
    edit_step::{self, NameStep},
    ggm::{Cover, Leaf, Subtree},
    held_state,
    ring_step::{self, Bind, Compared, Created, Landed},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod commit_step;
mod format;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod keyring_step;
mod rotation;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod successor_fields;

use commit_step::{BaseStep, Unanswered};

pub(super) const RETRIES: u32 = 8;

enum Inventory<'a> {
    Absent,
    /// `open` holds the names whose object the keyring does not record as punctured whole.
    Live { base: keyhome::StoredKey<'a>, names: Vec<String>, open: BTreeSet<String> },
}

/// The names of one keyring at one primary revision, and the place at which their reading began.
pub struct RingInventory<'a> {
    owner: &'a super::UnitKeyrings,
    ring: super::KeyringId,
    since: ReadSince,
    inventory: Inventory<'a>,
}

/// The permission to destroy one keyring at the revision that its inventory read. Only [`RingInventory::condemn`] makes it,
/// and nothing else destroys a keyring that still opens.
#[must_use]
pub struct CondemnedRing<'a> { condemned: RingInventory<'a>, _ended: RingEnded }

/// A keyring that stays, and what it waits for.
#[derive(Debug)]
pub struct KeptRing {
    ring: super::KeyringId,
    pub kept: RingKept,
    /// The object that `kept` speaks of.
    pub name: Option<String>,
}

impl KeptRing {
    /// The refusal for a caller that tries again: nothing was written.
    pub fn refusal(&self) -> rtdb_unit_contract::error::Error {
        let name = match self.name.as_deref() { Some(name) => name, None => "" };
        rtdb_unit_contract::error::Error::KeyHomeBusy {
            key: super::keyring_name(self.ring.keyring).as_str().to_owned(),
            message: self.message(name),
        }
    }

    fn message(&self, name: &str) -> String {
        match self.kept {
            RingKept::Claimed | RingKept::NamesReadEarly => self.claim_message().into(),
            RingKept::Stored(_) => format!("The keyring waits for the deletion of {name}"),
            RingKept::Needed(_) => format!("The keyring waits for the lost object {name}, which is still needed"),
            RingKept::Open(_) => format!("The keyring waits for the name {name}, which still takes an upload"),
            RingKept::Unread(_) => format!("The keyring waits for an answer about {name}"),
        }
    }

    fn claim_message(&self) -> &'static str {
        if self.kept == RingKept::Claimed {
            "The keyring waits for the claim of another upload"
        } else {
            "The keyring waits for a list of its names that is read after the claims"
        }
    }
}

impl<'a> RingInventory<'a> {
    pub fn names(&self) -> Option<&[String]> {
        match &self.inventory {
            Inventory::Absent => None,
            Inventory::Live { names, .. } => Some(names),
        }
    }

    /// Whether the keyring can still open a part of the object `name`.
    pub fn opens(&self, name: &str) -> bool {
        match &self.inventory {
            Inventory::Absent => false,
            Inventory::Live { open, .. } => open.contains(name),
        }
    }

    /// Asks for every reason to keep the keyring. A name that `shown` does not have counts as unread, so it keeps the keyring.
    ///
    /// The revision that [`CondemnedRing::retire`] writes over fences only uploads that give the keyring a new name. `shown`
    /// must say of every name that it is closed, given up or punctured.
    pub fn condemn(self, claims: RingClaims, shown: &BTreeMap<String, NameEvidence>) -> std::result::Result<CondemnedRing<'a>, KeptRing> {
        let names = match self.names() { Some(names) => names, None => &[] };
        let found: Vec<_> = names.iter().map(|name| commit_step::evidence(shown.get(name).copied(), NameEvidence::Unread)).collect();
        match RingEnded::decide(claims, self.since, &found) {
            Ok(ended) => Ok(CondemnedRing { condemned: self, _ended: ended }),
            Err(kept) => {
                let name = match kept {
                    RingKept::Stored(at) | RingKept::Needed(at) | RingKept::Open(at) | RingKept::Unread(at) => names.get(at).cloned(),
                    RingKept::Claimed | RingKept::NamesReadEarly => None,
                };
                Err(KeptRing { ring: self.ring, kept, name })
            }
        }
    }
}

impl CondemnedRing<'_> {
    /// Destroys the keyring: the tombstone lands over exactly the copy that the inventory read. A registration of a new name
    /// since then changed the copy, also from another node, and is refused as a conflict. One of a name that stood there
    /// changed nothing, so [`RingInventory::condemn`] asked for it. A retry after an error reads a new inventory.
    pub async fn retire(self) -> rtdb_unit_contract::error::Result<()> {
        let RingInventory { owner, ring, inventory, .. } = self.condemned;
        let slot = owner.leases.slot(ring);
        let _guard = slot.lock().await;
        slot.clear();
        let name = super::keyring_name(ring.keyring);
        let home = owner.lineages()?.home();
        let failed = |error| super::keyring_error(ring, error);
        let path = path(ring.lineage, &name);
        let base = match inventory {
            Inventory::Live { base, .. } => Some(base),
            Inventory::Absent => owner.home()?.empty_base(ring.lineage, &name).await.map_err(failed)?,
        };
        let Some(base) = base else { return Ok(()) };
        match home.commit(&path, Change::RetireIf { base: &base }).await.map_err(failed)?.held {
            Held::Retired => Ok(()),
            Held::Live(_) | Held::Absent => Err(failed(Error::Conflict)),
        }
    }
}

impl super::UnitKeyrings {
    /// None means the tombstone has settled in both regions. Never decide
    /// retirement from a lease or a fallback read of the recovery region.
    pub async fn inventory(&self, ring: super::KeyringId) -> rtdb_unit_contract::error::Result<Option<RingInventory<'_>>> {
        let name = super::keyring_name(ring.keyring);
        let failed = |error| super::keyring_error(ring, error);
        let path = path(ring.lineage, &name);
        let current = Dated::read(self.lineages()?.home().commit(&path, Change::Keep)).await.map_err(failed)?;
        let since = current.since();
        let inventory = match current.into_value().held {
            Held::Retired => return Ok(None),
            Held::Absent => Inventory::Absent,
            Held::Live(base) => {
                let keyring = self.home()?.open(ring.lineage, &name, base.payload()).await.map_err(failed)?;
                let open = keyring.open_names().map_err(failed)?;
                let names = keyring.names.into_values().collect();
                Inventory::Live { base, names, open }
            }
        };
        Ok(Some(RingInventory { owner: self, ring, since, inventory }))
    }
}

/// The sends of one keyring change, and why the last unanswered one had no answer.
#[derive(Default)]
struct Doubt {
    sends: MutationSends,
    reason: String,
}

impl Doubt {
    /// A competing primary write can close the generation even on the last allowed comparison.
    fn check_base(&self, closed_through: u64, mutation: Mutation, attempt: u32) -> Result<Option<UpdateOutcome>> {
        let generation = mutation.generation();
        let closed = commit_step::swap_closed(generation, closed_through);
        match commit_step::base_step(closed, attempt == RETRIES, self.sends.in_doubt()) {
            BaseStep::Send => Ok(None),
            BaseStep::Closed => Ok(Some(UpdateOutcome::SwapClosed { closed_through })),
            BaseStep::Exhausted => Err(Error::Conflict),
            BaseStep::Unsettled => Err(Error::Unsettled(self.reason.clone())),
        }
    }

    /// `error` as the end of the change: it says that nothing was written only while every send had an answer.
    fn keep(&self, error: Error) -> Error {
        if self.sends.in_doubt() { Error::Unsettled(self.reason.clone()) } else { error }
    }
}

#[derive(Clone, Copy)]
pub(super) enum Mutation {
    Maintenance,
    Swap(NonZeroU64),
}

impl Mutation {
    fn generation(self) -> Option<u64> {
        match self {
            Self::Maintenance => None,
            Self::Swap(generation) => Some(generation.get()),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum UpdateOutcome {
    Committed(KeyringCommit),
    /// Definite pre-commit refusal (`!sends.in_doubt()`): the keyring's closed swap floor
    /// already covers the attempted swap generation.
    SwapClosed { closed_through: u64 },
}

/// How the key home holds a closure of swap generations, once both regions hold it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SwapClosure {
    /// The keyring records this floor, at or above the generation asked for.
    Floor(u64),
    /// The keyring or its family key is gone from both regions, so no swap applies.
    Gone,
}

struct UpdateRound<'a, F> {
    lineage: LineageId,
    name: &'a KeyringName,
    mutation: Mutation,
    path: String,
    change: F,
    doubt: Doubt,
    attempt: u32,
}

type Update<'a> = ControlFlow<KeyringCommit, keyhome::StoredKey<'a>>;

fn guarded_change<'a>(stored: &'a keyhome::StoredKey<'a>, sealed: Option<&'a [u8]>) -> (Change<'a>, &'a [u8]) {
    match sealed {
        Some(sealed) => (Change::Replace { base: stored, payload: sealed }, sealed),
        None => (Change::Keep, stored.payload()),
    }
}

fn compare_payload<'a>(held: Held<'a>, expected: &[u8]) -> Compared<keyhome::StoredKey<'a>> {
    match held {
        Held::Live(latest) => Compared::Live(latest.payload() == expected, latest),
        Held::Retired => Compared::Retired,
        Held::Absent => Compared::Absent,
    }
}

fn acknowledged<'a>(held: Held<'a>, expected: &[u8], name: &KeyringName) -> (Sent, Result<Update<'a>>) {
    match ring_step::landed(compare_payload(held, expected)) {
        Landed::InStep => (Sent::Committed, Ok(ControlFlow::Break(KeyringCommit::InStep))),
        Landed::Other(latest) => (Sent::Refused, Ok(ControlFlow::Continue(latest))),
        Landed::Punctured => (Sent::Refused, Err(Error::Punctured)),
        Landed::Missing => (Sent::Refused, Err(Error::NotFound(name.as_str().to_owned()))),
    }
}

/// A keyring's name within its lineage: one path segment.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct KeyringName(String);

impl KeyringName {
    pub fn new(name: impl Into<String>) -> Result<Self> {
        let name = name.into();
        if keyring_step::names_keyring(name.as_bytes()) {
            Ok(Self(name))
        } else {
            Err(Error::Invalid(format!("keyring name {name:?}")))
        }
    }

    /// The 32 hex digits of `id`, which every rule of [`Self::new`] admits.
    pub(super) fn of_id(id: [u8; 16]) -> Self {
        Self(hex_bytes(&id))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Keyring {
    /// A keyring with a fresh root seed.
    pub fn new(entropy: &dyn Entropy) -> Result<Self> {
        Ok(Self {
            closed_through: 0,
            cover: Cover::new(entropy.draw_key().map_err(|_| keyhome::Error::Unavailable("key entropy unavailable".into()))?),
            punctures: BTreeSet::new(),
            successors: BTreeMap::new(),
            names: BTreeMap::new(),
        })
    }

    /// This keyring with its swap floor raised to `through`, or `None` where the floor already covers it.
    fn closing(&self, through: u64) -> Option<Self> {
        if commit_step::swap_closed(Some(through), self.closed_through) { return None; }
        Some(Self { closed_through: through, ..self.clone() })
    }

    pub fn is_punctured(&self, leaf: Leaf) -> bool {
        rotation::is_punctured(self, leaf)
    }

    pub fn successors(&self, leaf: Leaf) -> impl Iterator<Item = &Successor> {
        rotation::successors(self, leaf)
    }

    /// The successor of `leaf` a reader follows: the one recorded for the nearest of `lineage`, the reading database
    /// first and then its ancestors nearest first. A database outside every successor's scope reads the page itself.
    pub fn successor_for(&self, leaf: Leaf, lineage: &[[u8; 16]]) -> Option<&Successor> {
        rotation::successor_for(self, leaf, lineage)
    }

    pub fn add_successor(&mut self, leaf: Leaf, successor: Successor) -> Result<()> {
        rotation::add_successor(self, leaf, successor)
    }

    /// Puts `next` in the place of every successor of `leaf`. The caller compared the ones it replaces.
    pub(super) fn replace_successors(&mut self, leaf: Leaf, next: &BTreeSet<Successor>) -> Result<()> {
        rotation::replace_successors(self, leaf, next)
    }

    fn open_names(&self) -> Result<BTreeSet<String>> {
        let mut open = BTreeSet::new();
        for (object, name) in self.objects() {
            if !self.gone_whole(object)? { open.insert(name.to_owned()); }
        }
        Ok(open)
    }

    /// Records `name` as object `object`'s; refuses [`Error::Invalid`] where the ordinal already names another object.
    pub fn name_object(&mut self, object: u32, name: &str) -> Result<()> {
        Leaf { object, page: 0 }.index()?;
        if !keyring_step::names_object(name.len()) {
            return Err(Error::Invalid("an object name".into()));
        }
        let held = self.names.get(&object);
        match edit_step::name_step(held.map(|held| held == name)) {
            NameStep::Keep => Ok(()),
            NameStep::Name => {
                self.names.insert(object, name.to_owned());
                Ok(())
            }
            NameStep::Refuse => Err(occupied_name(object, held)),
        }
    }

    /// A cached read can still decrypt chunks that a concurrent erase punctured.
    pub(super) fn require_intact(&self, ordinal: u16) -> Result<()> {
        let object = Subtree::object(u32::from(ordinal))?;
        if self.punctures.iter().any(|&gone| keyring_step::punctures(object.contains(gone), gone.contains(object))) {
            return Err(Error::Punctured);
        }
        Ok(())
    }

    /// Whether `object` is punctured as a whole.
    fn gone_whole(&self, object: u32) -> Result<bool> {
        let object = Subtree::object(object)?;
        Ok(self.punctures.iter().any(|gone| gone.contains(object)))
    }

    /// Gives `ordinal` the name, unless another object has it. One that is punctured as a whole takes no name, so no
    /// publication names a unit that opens nowhere. The answer says which, and only [`Bind::Name`] changed anything.
    pub(super) fn bind(&mut self, ordinal: u16, name: &str) -> Result<Bind> {
        let gone = self.gone_whole(u32::from(ordinal))?;
        let step = ring_step::bind(self.object_name(u32::from(ordinal)).map(|held| held == name), gone);
        if matches!(step, Bind::Keep | Bind::Name) { self.name_object(u32::from(ordinal), name)?; }
        Ok(step)
    }

    /// Punctures every ordinal without a name. A unit sealed under one opens no more, wherever its bytes arrive, and the
    /// ordinal takes no name.
    pub(super) fn puncture_unnamed(&mut self) -> Result<()> {
        let named: Vec<u32> = self.names.keys().copied().collect();
        Subtree::without(&named)?.into_iter().try_for_each(|gone| rotation::puncture(self, gone))
    }

    pub fn object_name(&self, object: u32) -> Option<&str> {
        self.names.get(&object).map(String::as_str)
    }

    /// The ordinal at which the keyring names `name`, and otherwise the one after every ordinal that it names.
    pub(super) fn ordinal_for(&self, name: &str) -> Option<u16> {
        edit_step::ordinal_among(&self.names, |held| held == name)
    }

    /// The ordinal and name of every object the keyring names, in ordinal order.
    pub fn objects(&self) -> impl Iterator<Item = (u32, &str)> {
        self.names
            .iter()
            .map(|(object, name)| (*object, name.as_str()))
    }

    pub fn puncture_page(&mut self, leaf: Leaf) -> Result<()> {
        rotation::puncture(self, Subtree::page(leaf)?)
    }

    /// Punctures every page of `object`, as when the whole object is deleted.
    pub fn puncture_object(&mut self, object: u32) -> Result<()> {
        rotation::puncture(self, Subtree::object(object)?)
    }
}

/// The keyrings of the key home, opened under their lineage keys.
pub struct Keyrings {
    pub(super) lineages: Arc<LineageSecrets>,
}

fn occupied_name(object: u32, held: Option<&String>) -> Error {
    Error::Invalid(format!("object {object} is already {}", held.map_or("", String::as_str)))
}

fn path(lineage: LineageId, name: &KeyringName) -> String {
    format!("{KEYRINGS}/{}/{}", hex_bytes(&lineage.0), name.as_str())
}

impl Keyrings {
    pub fn new(lineages: Arc<LineageSecrets>) -> Self {
        Self { lineages }
    }

    async fn seal(
        &self,
        lineage: LineageId,
        name: &KeyringName,
        keyring: &Keyring,
    ) -> Result<Vec<u8>> {
        let key = self.lineages.key(lineage).await?;
        let path = path(lineage, name);
        format::seal(&key, &path, keyring, self.lineages.home().runtime().entropy.as_ref())
    }

    async fn empty_base(&self, lineage: LineageId, name: &KeyringName) -> Result<Option<keyhome::StoredKey<'_>>> {
        let Some(empty) = self.sealed_without_seeds(lineage, name).await? else {
            self.retire(lineage, name).await?;
            return Ok(None);
        };
        let settled = self.lineages.home().commit(&path(lineage, name), Change::Create(&empty)).await?;
        let held = match settled.held {
            Held::Live(base) => Compared::Live(settled.won, base),
            Held::Retired => Compared::Retired,
            Held::Absent => Compared::Absent,
        };
        ring_step::retirement_base(held).map_err(|()| Error::Conflict)
    }

    /// The sealed bytes of a keyring that opens nothing and takes no name, to stand where none was until its tombstone
    /// replaces it. `None` where the family key is gone from both regions, so that no keyring of the family can be sealed.
    async fn sealed_without_seeds(&self, lineage: LineageId, name: &KeyringName) -> Result<Option<Vec<u8>>> {
        let mut empty = Keyring::new(self.lineages.home().runtime().entropy.as_ref())?;
        empty.puncture_unnamed()?;
        match self.seal(lineage, name, &empty).await {
            Ok(sealed) => Ok(Some(sealed)),
            Err(Error::NotFound(_)) => self.create_and_seal(lineage, name, &empty).await,
            Err(error) => self.resolve_family_failure(lineage, error).await,
        }
    }

    async fn create_and_seal(&self, lineage: LineageId, name: &KeyringName, empty: &Keyring) -> Result<Option<Vec<u8>>> {
        match self.lineages.create(lineage).await {
            Ok(()) => self.seal(lineage, name, empty).await.map(Some),
            Err(error) => self.resolve_family_failure(lineage, error).await,
        }
    }

    async fn resolve_family_failure<T>(&self, lineage: LineageId, error: Error) -> Result<Option<T>> {
        commit_step::family_failure(self.family_gone(lineage, &error).await?, error)
    }

    /// Whether `error` says that the family key is destroyed, and both regions hold its tombstone.
    async fn family_gone(&self, lineage: LineageId, error: &Error) -> Result<bool> {
        Ok(matches!(error, Error::Punctured) && self.lineages.retired(lineage).await?)
    }

    async fn open(
        &self,
        lineage: LineageId,
        name: &KeyringName,
        payload: &[u8],
    ) -> Result<Keyring> {
        let sealed = format::sealed_payload(payload)?;
        let key = self.lineages.key(lineage).await?;
        format::open(&key, &path(lineage, name), sealed)
    }

    /// [`Self::read`] for a reader that leases the keyring, with the end of the lease of the family key that opened it.
    pub(super) async fn read_to_lease(&self, lineage: LineageId, name: &KeyringName) -> Result<Option<(Keyring, Duration)>> {
        let Some(stored) = self.lineages.home().read(&path(lineage, name)).await? else { return Ok(None) };
        let sealed = format::sealed_payload(stored.payload())?;
        let (key, until) = self.lineages.opening_key(lineage).await?;
        Ok(Some((format::open(&key, &path(lineage, name), sealed)?, until)))
    }

    /// Creates the keyring or returns the concurrently stored keyring after settling it in both buckets.
    pub async fn create(
        &self,
        lineage: LineageId,
        name: &KeyringName,
        keyring: Keyring,
    ) -> Result<Keyring> {
        let sealed = self.seal(lineage, name, &keyring).await?;
        let settled = self.lineages.home().commit(&path(lineage, name), Change::Create(&sealed)).await?;
        match (ring_step::created(held_state(&settled.held), settled.won), settled.held) {
            (Created::Offered, _) => Ok(keyring),
            (Created::Stored, Held::Live(stored)) => self.open(lineage, name, stored.payload()).await,
            (Created::Punctured, _) => Err(Error::Punctured),
            (Created::Stored | Created::Missing, _) => Err(Error::NotFound(name.as_str().to_owned())),
        }
    }

    /// `name`'s keyring for a reader to open pages under. While the primary is unreachable the answer comes from the
    /// secondary, which may still lack a successor, a name or a puncture the primary holds: decide nothing destructive
    /// from it, and read [`Self::read_primary`] for that. `None` is the primary's own answer: where only the secondary
    /// answers and it lacks a whole copy, the read refuses [`Error::Busy`].
    pub async fn read(&self, lineage: LineageId, name: &KeyringName) -> Result<Option<Keyring>> {
        match self.lineages.home().read(&path(lineage, name)).await? {
            None => Ok(None),
            Some(stored) => Ok(Some(self.open(lineage, name, stored.payload()).await?)),
        }
    }

    /// `name`'s keyring as the primary holds it. Refuses [`Error::Busy`] while the primary is unreachable, whatever
    /// the secondary holds.
    pub(super) async fn read_primary(&self, lineage: LineageId, name: &KeyringName) -> Result<Option<Keyring>> {
        match self.lineages.primary().read(&path(lineage, name)).await? {
            None => Ok(None),
            Some(stored) => Ok(Some(self.open(lineage, name, stored.payload()).await?)),
        }
    }

    /// Applies `change` to the serving keyring and attempts to follow it in the recovery bucket.
    /// A lost compare-and-swap supplies the next base and a retry reapplies the change to it.
    /// Once a commit answered [`Error::Unsettled`], the change may stand at the primary while a read answers from a
    /// lagging secondary. Any subsequent refusal, error, absence or retry exhaustion preserves [`Error::Unsettled`]
    /// via [`Doubt`] rather than downgrading doubt to a definite failure.
    pub(super) async fn update(
        &self,
        lineage: LineageId,
        name: &KeyringName,
        mutation: Mutation,
        change: impl FnMut(&mut Keyring) -> Result<()>,
    ) -> Result<UpdateOutcome> {
        let path = path(lineage, name);
        let mut stored = self.lineages.home().read(&path).await?.ok_or_else(|| Error::NotFound(name.as_str().to_owned()))?;
        let mut round = UpdateRound { lineage, name, mutation, path, change, doubt: Doubt::default(), attempt: 0 };
        loop {
            match self.update_once(&mut round, &stored).await? {
                ControlFlow::Break(done) => return Ok(done),
                ControlFlow::Continue(latest) => stored = latest,
            }
        }
    }

    async fn update_once<'a, F: FnMut(&mut Keyring) -> Result<()>>(
        &'a self, round: &mut UpdateRound<'_, F>, stored: &keyhome::StoredKey<'a>,
    ) -> Result<ControlFlow<UpdateOutcome, keyhome::StoredKey<'a>>> {
        let (lineage, name, mutation, attempt) = (round.lineage, round.name, round.mutation, round.attempt);
        let doubt = &mut round.doubt;
        let current = self.open(lineage, name, stored.payload()).await.map_err(|error| doubt.keep(error))?;
        if let Some(done) = doubt.check_base(current.closed_through, mutation, attempt)? {
            Ok(ControlFlow::Break(done))
        } else {
            let sealed = self.edited_payload(lineage, name, &current, &mut round.change).await.map_err(|error| doubt.keep(error))?;
            let latest = match self.send_update(&round.path, name, mutation, stored, sealed.as_deref(), doubt).await? {
                ControlFlow::Break(commit) => return Ok(ControlFlow::Break(UpdateOutcome::Committed(commit))),
                ControlFlow::Continue(latest) => latest,
            };
            if commit_step::wait_before_retry(attempt, RETRIES) {
                self.back_off(attempt).await.map_err(|error| doubt.keep(error))?;
            }
            round.attempt += 1;
            Ok(ControlFlow::Continue(latest))
        }
    }

    async fn back_off(&self, attempt: u32) -> Result<()> {
        let runtime = self.lineages.home().runtime();
        runtime.monotonic.sleep(jitter(attempt, runtime.entropy.as_ref())?).await;
        Ok(())
    }

    async fn edited_payload(
        &self, lineage: LineageId, name: &KeyringName, current: &Keyring, change: &mut impl FnMut(&mut Keyring) -> Result<()>,
    ) -> Result<Option<Vec<u8>>> {
        let mut next = current.clone();
        change(&mut next)?;
        if next == *current { return Ok(None); }
        Ok(Some(self.seal(lineage, name, &next).await?))
    }

    async fn send_update<'a>(
        &'a self, path: &str, name: &KeyringName, mutation: Mutation, stored: &keyhome::StoredKey<'a>,
        sealed: Option<&[u8]>, doubt: &mut Doubt,
    ) -> Result<Update<'a>> {
        let (replacement, expected) = guarded_change(stored, sealed);
        let pending = doubt.sends.begin();
        match self.lineages.home().commit(path, replacement).await {
            Ok(settled) => {
                let (sent, result) = acknowledged(settled.held, expected, name);
                pending.finish(sent);
                result.map_err(|error| doubt.keep(error))
            }
            Err(Error::Unsettled(message) | Error::Unavailable(message)) => {
                pending.finish(Sent::Unknown);
                doubt.reason = message;
                let action = commit_step::unanswered(sealed.is_some(), mutation.generation().is_some());
                self.resolve_update(path, name, expected, action, doubt).await
            }
            Err(error) => {
                pending.finish(Sent::Refused);
                Err(doubt.keep(error))
            }
        }
    }

    /// A lagging secondary can repeat an unchanged base.
    /// Only the exact bytes of an eligible readback settle the primary, leaving the recovery region behind.
    async fn resolve_update<'a>(
        &'a self, path: &str, name: &KeyringName, expected: &[u8], action: Unanswered, doubt: &Doubt,
    ) -> Result<Update<'a>> {
        match action {
            Unanswered::Unsettled => return Err(Error::Unsettled(doubt.reason.clone())),
            Unanswered::ReadBack => {}
        }
        let latest = self.lineages.home().read(path).await.map_err(|error| doubt.keep(error))?
            .ok_or_else(|| doubt.keep(Error::NotFound(name.as_str().to_owned())))?;
        if latest.payload() == expected {
            Ok(ControlFlow::Break(KeyringCommit::Behind))
        } else {
            Ok(ControlFlow::Continue(latest))
        }
    }

    pub async fn update_in_step(
        &self, lineage: LineageId, name: &KeyringName, change: impl FnMut(&mut Keyring) -> Result<()>,
    ) -> Result<()> {
        if self.update(lineage, name, Mutation::Maintenance, change).await? == UpdateOutcome::Committed(KeyringCommit::Behind) {
            match self.settle(lineage, name).await {
                Ok(Settled::Live) => {}
                Ok(Settled::Retired) => return Err(Error::Punctured),
                Err(error) => return Err(Error::Unsettled(error.to_string())),
            }
        }
        Ok(())
    }

    pub(super) async fn closed_through(&self, lineage: LineageId, name: &KeyringName) -> Result<Option<u64>> {
        Ok(self.read(lineage, name).await?.map(|keyring| keyring.closed_through))
    }

    /// Raises the floor of the keyring to `through` where it is lower, and answers once both regions hold a floor that covers
    /// it. A swap at or below the floor that read an earlier copy matches nothing from then on, however late it arrives.
    /// An error leaves the closure owed, and repeating it finishes one that landed. A keyring that other writers keep
    /// changing refuses [`Error::Busy`].
    pub(super) async fn close_swaps(&self, lineage: LineageId, name: &KeyringName, through: NonZeroU64) -> Result<SwapClosure> {
        let stored = match self.lineages.home().read(&path(lineage, name)).await {
            Ok(Some(stored)) => Some(stored),
            Ok(None) => return Err(Error::NotFound(name.as_str().to_owned())),
            // The tombstone may stand in one region only, so the commit that follows brings it to both.
            Err(Error::Punctured) => None,
            Err(error) => return Err(error),
        };
        self.close_from(lineage, name, stored, through).await
    }

    /// Offers `stored` with its floor raised to `through`, or the copy as it stands where the floor covers that already or no
    /// copy is left, and answers what both regions then hold. `None` where the keyring is gone.
    async fn offer_floor<'a>(
        &'a self, lineage: LineageId, name: &KeyringName, stored: Option<&keyhome::StoredKey<'a>>, through: NonZeroU64,
    ) -> Result<Option<keyhome::StoredKey<'a>>> {
        let path = path(lineage, name);
        let raised = match stored {
            None => None,
            Some(stored) => {
                let Some(keyring) = self.open_for_closure(lineage, name, stored.payload()).await? else { return Ok(None) };
                self.sealed_floor(lineage, name, keyring.closing(through.get())).await?
            }
        };
        let change = match (stored, &raised) {
            (Some(base), Some(payload)) => Change::Replace { base, payload },
            (None, _) | (Some(_), None) => Change::Keep,
        };
        Self::closure_base(self.lineages.home().commit(&path, change).await?.held, name)
    }

    fn closure_base<'a>(held: Held<'a>, name: &KeyringName) -> Result<Option<keyhome::StoredKey<'a>>> {
        match held {
            Held::Retired => Ok(None),
            Held::Absent => Err(Error::NotFound(name.as_str().to_owned())),
            Held::Live(latest) => Ok(Some(latest)),
        }
    }

    async fn open_for_closure(&self, lineage: LineageId, name: &KeyringName, payload: &[u8]) -> Result<Option<Keyring>> {
        match self.open(lineage, name, payload).await {
            Ok(keyring) => Ok(Some(keyring)),
            Err(error) => self.resolve_family_failure(lineage, error).await,
        }
    }

    async fn sealed_floor(&self, lineage: LineageId, name: &KeyringName, raised: Option<Keyring>) -> Result<Option<Vec<u8>>> {
        match raised {
            Some(raised) => Ok(Some(self.seal(lineage, name, &raised).await?)),
            None => Ok(None),
        }
    }

    /// The attempts of [`Self::close_swaps`], each on the copy that the one before it lost to.
    async fn close_from<'a>(
        &'a self, lineage: LineageId, name: &KeyringName, mut stored: Option<keyhome::StoredKey<'a>>, through: NonZeroU64,
    ) -> Result<SwapClosure> {
        let mut attempt = 0;
        loop {
            match self.close_once(lineage, name, stored.as_ref(), through, attempt).await? {
                ControlFlow::Break(done) => return Ok(done),
                ControlFlow::Continue(latest) => stored = Some(latest),
            }
            attempt += 1;
        }
    }

    async fn close_once<'a>(
        &'a self, lineage: LineageId, name: &KeyringName, stored: Option<&keyhome::StoredKey<'a>>, through: NonZeroU64, attempt: u32,
    ) -> Result<ControlFlow<SwapClosure, keyhome::StoredKey<'a>>> {
        use commit_step::FloorStep;
        let Some(latest) = self.offer_floor(lineage, name, stored, through).await? else {
            return Ok(ControlFlow::Break(SwapClosure::Gone));
        };
        let floor = self.open(lineage, name, latest.payload()).await?.closed_through;
        match commit_step::floor_step(through.get(), floor, attempt, RETRIES) {
            FloorStep::Closed => Ok(ControlFlow::Break(SwapClosure::Floor(floor))),
            FloorStep::Retry => {
                self.back_off(attempt).await?;
                Ok(ControlFlow::Continue(latest))
            }
            FloorStep::Busy => Err(Error::Busy("other writers keep changing the keyring whose swaps are to be closed".into())),
        }
    }

    /// Brings the recovery region up to the serving region's copy, and answers the closure that both then hold. A copy whose
    /// floor does not cover `through` lost the closure that [`Self::close_swaps`] answered, and is refused as corrupt.
    pub(super) async fn confirm_swaps(&self, lineage: LineageId, name: &KeyringName, through: NonZeroU64) -> Result<SwapClosure> {
        let held = self.lineages.home().commit(&path(lineage, name), Change::Keep).await?.held;
        let Some(stored) = Self::closure_base(held, name)? else { return Ok(SwapClosure::Gone) };
        let Some(keyring) = self.open_for_closure(lineage, name, stored.payload()).await? else { return Ok(SwapClosure::Gone) };
        let floor = keyring.closed_through;
        if commit_step::swap_closed(Some(through.get()), floor) { return Ok(SwapClosure::Floor(floor)); }
        Err(Error::Corrupt(format!("a keyring closed through {through} holds the lower swap floor {floor}")))
    }

    /// Retires `name`'s keyring in both buckets, once every object it covers is gone: its seeds are overwritten, and
    /// the name is never created again. Retiring a retired keyring succeeds once the secondary holds the tombstone too.
    pub async fn retire(&self, lineage: LineageId, name: &KeyringName) -> Result<()> {
        self.lineages.home().commit(&path(lineage, name), Change::Retire).await.map(drop)
    }

    /// Brings the secondary bucket's copy of `name`'s keyring up to the primary's, and answers once it holds the
    /// primary's revision or a later one. Every revision of a keyring holds every puncture of the revisions before it,
    /// so a puncture read in the keyring before this call is then in both buckets: an erase is complete in the key home
    /// once its punctures are read in the keyring and this succeeds afterwards. It reads no key material.
    ///
    /// It needs the primary: while the primary is unreachable, or the secondary refuses the copy, it refuses
    /// [`Error::Unavailable`], [`Error::Unsettled`], or [`Error::Busy`] under contention, and the keyring may still be behind in the
    /// secondary. A keyring the key home does not hold refuses [`Error::NotFound`].
    pub async fn settle(&self, lineage: LineageId, name: &KeyringName) -> Result<Settled> {
        match held_state(&self.lineages.home().commit(&path(lineage, name), Change::Keep).await?.held) {
            KeyState::Live => Ok(Settled::Live),
            KeyState::Destroyed => Ok(Settled::Retired),
            KeyState::Absent => Err(Error::NotFound(name.as_str().to_owned())),
        }
    }
}

/// What [`Keyrings::settle`] found both buckets of the key home holding for a keyring.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Settled {
    /// The secondary holds the primary's revision of the keyring, or a later one: every puncture the primary held is
    /// in both.
    Live,
    /// Both buckets hold the keyring's tombstone: its seeds are gone from both.
    Retired,
}

/// A random wait below `2^attempt` milliseconds, capped at 128.
fn jitter(attempt: u32, entropy: &dyn Entropy) -> Result<Duration> {
    let mut byte = [0; 2];
    entropy.fill_bytes(&mut byte).map_err(|_| Error::Unavailable("keyring retry entropy unavailable".into()))?;
    let [high, low] = byte;
    let draw = keyring_step::drawn(high, low);
    Ok(Duration::from_millis(keyring_step::wait_millis(draw, keyring_step::wait_bound(attempt))))
}
