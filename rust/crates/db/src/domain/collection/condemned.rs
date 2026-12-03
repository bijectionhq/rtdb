//! The copies an erase reaches beyond its own database: the files of a fork ancestor that the eraser's masked rewrite
//! superseded, and the ancestor's key generations once nothing live needs them.
//!
//! - The eraser's holder condemns the superseded ancestor files once the rewrite is appended, under the erase's δ_e.
//! - From the destroy time of that δ_e, a condemned file goes unless a database outside the erasers' families reaches
//!   it: a registered, pinned or tombstoned root of one, or a lease on one. Such a file is left to collection's grace,
//!   and each new set of holders is reported once.
//! - Before each deletion the pass walks every root registered or leased since it last looked, as `collect` does, so
//!   that concurrent passes delete nothing a fresh root reaches and a second deletion finds the file already gone.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_index::fold_meta::destroy_by;
use serde::{Deserialize, Serialize};

use super::*;

const CONDEMNED: &str = "collection/condemned";

/// One condemned file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Condemned {
    /// The earliest δ_e of the erases that condemned it.
    erase_by: i64,
    erasers: BTreeSet<Uuid>,
    /// The generation its bytes are sealed under.
    sealed: Option<([u8; 32], u64)>,
    deleted: bool,
    /// The databases outside the erasers' families that still reached it at or after its destroy time.
    held_by: BTreeSet<Uuid>,
    /// Its generation's destroy was refused after the copy was deleted, so the generation is still owed.
    #[serde(default)]
    destroy_refused: bool,
}

impl Condemned {
    fn due(&self, now: i64) -> bool {
        !self.deleted && now >= destroy_by(Timestamp(self.erase_by)).0
    }

    fn generation(&self) -> Option<KeyName> {
        self.sealed.map(|(domain, generation)| KeyName { domain: Incarnation(domain), generation })
    }
}

type Copies = BTreeMap<String, Condemned>;

fn ledger() -> Versioned { Versioned::new(CONDEMNED) }

fn decode(bytes: Option<&Bytes>) -> Result<Copies> {
    match bytes {
        None => Ok(Copies::new()),
        Some(bytes) => ciborium::from_reader(bytes.as_ref())
            .map_err(|error| Anomaly::fault("rtdb/condemned-copies", format!("The condemned copies are malformed: {error}"))),
    }
}

fn encode(copies: &Copies) -> Result<Bytes> {
    let mut bytes = Vec::new();
    ciborium::into_writer(copies, &mut bytes)
        .map_err(|error| Anomaly::fault("rtdb/condemned-copies", format!("The condemned copies do not encode: {error}")))?;
    Ok(Bytes::from(bytes))
}

/// Applies `change` to the condemned copies by compare-and-swap, writing only what it changed.
async fn update<T>(store: &dyn ObjectStore, mut change: impl FnMut(&mut Copies) -> T) -> Result<T> {
    let ledger = ledger();
    loop {
        let observed = ledger.read(store).await?;
        let mut copies = decode(observed.bytes.as_ref())?;
        let before = copies.clone();
        let value = change(&mut copies);
        if copies == before || ledger.swap(store, &observed, encode(&copies)?).await? {
            return Ok(value);
        }
    }
}

/// Condemns `files`, an ended or live ancestor's files the erase with δ_e `erase_by` in `eraser` superseded, each with
/// the generation it is sealed under.
pub(crate) async fn condemn_copies(
    store: &dyn ObjectStore, eraser: Uuid, erase_by: Timestamp, files: &[(ObjectKey, Option<KeyName>)],
) -> Result<()> {
    if files.is_empty() { return Ok(()); }
    update(store, |copies| {
        for (key, sealed) in files {
            let entry = copies.entry(key.as_str().to_owned()).or_insert_with(|| Condemned {
                erase_by: erase_by.0, erasers: BTreeSet::new(), sealed: sealed.map(|key| (key.domain.0, key.generation)),
                deleted: false, held_by: BTreeSet::new(), destroy_refused: false,
            });
            entry.erase_by = entry.erase_by.min(erase_by.0);
            entry.erasers.insert(eraser);
        }
    }).await
}

/// The earliest destroy time of a copy `eraser` condemned that is neither deleted nor already left to collection, or
/// whose generation's destroy was refused.
pub(crate) async fn copies_owed(store: &dyn ObjectStore, eraser: Uuid) -> Result<Option<Timestamp>> {
    let copies = decode(ledger().read(store).await?.bytes.as_ref())?;
    Ok(copies.values()
        .filter(|copy| copy.erasers.contains(&eraser) && (!copy.deleted && copy.held_by.is_empty() || copy.destroy_refused))
        .map(|copy| destroy_by(Timestamp(copy.erase_by)))
        .min())
}

/// Every root a database owns: its registered, pinned-for-it and walked tombstoned roots, and the roots its readers
/// lease. A pin is its child's, not the registry's.
struct Owned {
    roots: Vec<(Uuid, ObjectRef)>,
    /// Each incarnation's fork ancestors: those its newest registered root records, the registry that pins it, and the
    /// successors of any of them declared lost.
    ancestors: BTreeMap<Uuid, BTreeSet<Uuid>>,
}

/// What each live database reaches, grown by `catch_up` as roots appear.
struct Holders<'a> {
    storage: &'a DomainStorage,
    ended: BTreeSet<Uuid>,
    ancestors: BTreeMap<Uuid, BTreeSet<Uuid>>,
    walked: BTreeSet<(Uuid, (Vec<u8>, u64, [u8; 32]))>,
    reach: BTreeMap<Uuid, BTreeSet<ObjectKey>>,
}

impl Holders<'_> {
    /// Walks every root registered or leased since this pass last looked.
    async fn catch_up(&mut self) -> Result<()> {
        let owned = self.storage.owned_roots().await?;
        for (inc, ancestors) in owned.ancestors {
            self.ancestors.entry(inc).or_default().extend(ancestors);
        }
        for (owner, root) in owned.roots {
            if self.ended.contains(&owner) || !self.walked.insert((owner, identity(&root))) { continue; }
            self.storage.reach(&[root], self.reach.entry(owner).or_default()).await?;
        }
        Ok(())
    }

    /// Whether `inc` is one of `erasers` or descends from one.
    fn in_family(&self, inc: Uuid, erasers: &BTreeSet<Uuid>) -> bool {
        erasers.contains(&inc) || self.ancestors.get(&inc).is_some_and(|ancestors| !ancestors.is_disjoint(erasers))
    }

    /// The live databases outside the erasers' families that reach `key`.
    fn holding(&self, key: &ObjectKey, erasers: &BTreeSet<Uuid>) -> BTreeSet<Uuid> {
        self.reach.iter()
            .filter(|(owner, reached)| !self.in_family(**owner, erasers) && reached.contains(key))
            .map(|(owner, _)| *owner).collect()
    }
}

impl DomainStorage {
    async fn owned_roots(&self) -> Result<Owned> {
        let store = self.store.as_ref();
        let (retention, now) = (self.retention(), (self.options.clock)().0);
        let cache = crate::multi::page_cache(self.options.cache_bytes, &self.options.memory);
        let mut roots = Vec::new();
        let mut ancestors: BTreeMap<Uuid, BTreeSet<Uuid>> = BTreeMap::new();
        let registries = registries(store).await?;
        for (inc, registry) in &registries {
            let tombstones = registry.tombstones.iter().filter(|tombstone| retention.walks(tombstone, now)).map(|tombstone| &tombstone.root);
            for (through, digest, _) in registry.live.iter().chain(tombstones) {
                roots.push((*inc, root_ref(*inc, *through, *digest)));
            }
            for pin in &registry.pins {
                roots.push((pin.child, root_ref(*inc, pin.root.0, pin.root.1)));
                ancestors.entry(pin.child).or_default().insert(*inc);
            }
            if let Some((at, digest, _)) = registry.live.iter().max_by_key(|(at, _, _)| *at) {
                let catalog = BoundedCatalog::install(root_ref(*inc, *at, *digest), &self.store, Arc::clone(&cache)).await?;
                if let Some(meta) = catalog.fold_meta()? {
                    ancestors.entry(*inc).or_default()
                        .extend(meta.ancestors().iter().map(|ancestor| Uuid::from_bytes(ancestor.incarnation)));
                }
            }
        }
        // A pinned child's ancestors are its parent's too.
        loop {
            let mut grown = false;
            for (inc, registry) in &registries {
                let inherited = ancestors.get(inc).cloned().unwrap_or_default();
                for pin in &registry.pins {
                    let child = ancestors.entry(pin.child).or_default();
                    let before = child.len();
                    child.extend(inherited.iter().copied());
                    grown |= child.len() > before;
                }
            }
            if !grown { break; }
        }
        // A lost ancestor's successor is a fork of it, so the lost ancestor's descendants are the successor's too.
        let links = crate::domain::lost_successors(store).await?;
        if !links.is_empty() {
            for (inc, inherited) in ancestors.iter_mut() {
                let successors: Vec<Uuid> = inherited.iter()
                    .flat_map(|ancestor| crate::domain::successor_chain(&links, *ancestor))
                    .filter(|successor| successor != inc).collect();
                inherited.extend(successors);
            }
        }
        let expired = self.lease_expiry();
        for inc in self.leased().await? {
            for root in self.ledger(inc).await?.leased_roots(expired).await? {
                roots.push((root.inc, root_ref(root.inc, root.through, root.digest)));
            }
        }
        Ok(Owned { roots, ancestors })
    }

    async fn holders(&self) -> Result<Holders<'_>> {
        let mut holders = Holders {
            storage: self, ended: self.disposed_incarnations().await?.into_iter().collect(),
            ancestors: BTreeMap::new(), walked: BTreeSet::new(), reach: BTreeMap::new(),
        };
        holders.catch_up().await?;
        Ok(holders)
    }

    /// Deletes each condemned copy past its destroy time that no live database outside its erasers' families reaches,
    /// `eraser`'s alone where given; a copy one does reach is left to collection's grace, and its holders are reported
    /// whenever they change. Returns how many it deleted.
    pub(crate) async fn erase_condemned(&self, eraser: Option<Uuid>) -> Result<usize> {
        let store = self.store.as_ref();
        let now = (self.options.clock)().0;
        let copies = decode(ledger().read(store).await?.bytes.as_ref())?;
        let due: Vec<(String, Condemned)> = copies.into_iter()
            .filter(|(_, copy)| copy.due(now) && eraser.is_none_or(|eraser| copy.erasers.contains(&eraser)))
            .collect();
        if due.is_empty() {
            self.forget_settled_copies().await?;
            return Ok(0);
        }
        let mut holders = self.holders().await?;
        let mut deleted = 0;
        for (name, copy) in due {
            let key = ObjectKey::new(name.clone())?;
            holders.catch_up().await?;
            let holding = holders.holding(&key, &copy.erasers);
            if holding.is_empty() {
                delete_missing_ok(store, &key).await?;
                // A concurrent pass may have deleted it too; only the one that records the deletion counts it.
                let recorded = update(store, |copies| match copies.get_mut(&name) {
                    Some(entry) if !entry.deleted => {
                        entry.deleted = true;
                        entry.held_by.clear();
                        true
                    }
                    _ => false,
                }).await?;
                deleted += usize::from(recorded);
                continue;
            }
            if holding != copy.held_by {
                for holder in holding.difference(&copy.held_by) {
                    let retention = self.retention_of(*holder, copy.generation()).await?;
                    self.report_copy_retained(&copy, &name, *holder, retention);
                }
            }
            update(store, |copies| if let Some(entry) = copies.get_mut(&name).filter(|entry| !entry.deleted) {
                entry.held_by = holding.clone();
            }).await?;
        }
        self.forget_settled_copies().await?;
        Ok(deleted)
    }

    /// Whether `holder` keeps a copy sealed under `generation` as the erase scope expects: live, and with a registered,
    /// pinned or walked tombstoned root that names the generation.
    async fn retention_of(&self, holder: Uuid, generation: Option<KeyName>) -> Result<crate::CopyRetention> {
        let store = self.store.as_ref();
        if crate::domain::disposed(store, holder).await? { return Ok(crate::CopyRetention::Miss); }
        let (retention, now) = (self.retention(), (self.options.clock)().0);
        let names = |(_, _, keys): &RegisteredRoot| generation.is_none_or(|generation| keys.contains(&generation));
        let mut named = false;
        for (inc, registry) in registries(store).await? {
            named |= if inc == holder {
                registry.walked(retention, now).any(names)
            } else {
                registry.pins.iter().filter(|pin| pin.child == holder).any(|pin| names(&pin.root))
            };
        }
        Ok(if named { crate::CopyRetention::Expected } else { crate::CopyRetention::Miss })
    }

    fn report_copy_retained(&self, copy: &Condemned, object: &str, holder: Uuid, retention: crate::CopyRetention) {
        for eraser in &copy.erasers {
            match retention {
                crate::CopyRetention::Expected => tracing::info!(
                    eraser = %eraser, object, holder = %holder,
                    "A live database outside the eraser's family keeps its own copy of erased rows; a family-wide erase would reach it",
                ),
                crate::CopyRetention::Miss => tracing::error!(
                    metric = "rtdb_erasure_copy_retained", eraser = %eraser, object, holder = %holder,
                    "A copy the erase superseded is held by a database the erase scope does not explain: disposed, or reaching it through no root its registry records",
                ),
            }
            if let Some(observer) = &self.options.erasure_observer {
                observer.copy_retained(*eraser, object, holder, retention);
            }
        }
    }

    /// Records that destroying `generation` for `eraser` was refused, so that the eraser still owes it.
    pub(crate) async fn mark_destroy_refused(&self, eraser: Uuid, generation: KeyName) -> Result<()> {
        update(self.store.as_ref(), |copies| {
            for copy in copies.values_mut() {
                if copy.erasers.contains(&eraser) && copy.generation() == Some(generation) { copy.destroy_refused = true; }
            }
        }).await
    }

    /// Drops the deleted copies whose generation is gone or never sealed them.
    pub(crate) async fn forget_settled_copies(&self) -> Result<()> {
        let copies = decode(ledger().read(self.store.as_ref()).await?.bytes.as_ref())?;
        let mut settled = BTreeSet::new();
        for (name, copy) in &copies {
            if copy.deleted && match copy.generation() {
                Some(generation) => self.keys.destroyed(generation).await?,
                None => true,
            } {
                settled.insert(name.clone());
            }
        }
        if settled.is_empty() { return Ok(()); }
        update(self.store.as_ref(), |copies| copies.retain(|name, _| !settled.contains(name))).await
    }

    /// The ancestor generations `eraser`'s deleted copies were sealed under that are past their destroy time and that no
    /// database still needs: no newest registered root in the eraser's family names one, and no root or lease of a live
    /// database outside it does. `own` is the eraser's incarnation, whose generations its own rotations destroy.
    pub(crate) async fn ancestor_generations_due(&self, eraser: Uuid, own: Incarnation) -> Result<Vec<(KeyName, Timestamp)>> {
        let store = self.store.as_ref();
        let now = (self.options.clock)().0;
        let copies = decode(ledger().read(store).await?.bytes.as_ref())?;
        let mut candidates: BTreeMap<KeyName, i64> = BTreeMap::new();
        for copy in copies.values().filter(|copy| copy.deleted && copy.erasers.contains(&eraser)) {
            let Some(generation) = copy.generation().filter(|generation| generation.domain != own) else { continue };
            let by = candidates.entry(generation).or_insert(copy.erase_by);
            *by = (*by).min(copy.erase_by);
        }
        candidates.retain(|_, erase_by| now >= destroy_by(Timestamp(*erase_by)).0);
        // Only an ended ancestor's generation is ungoverned: a live one's rotations destroy its own.
        let ended_domains: BTreeSet<Incarnation> = self.disposed_incarnations().await?.into_iter().map(crate::head::incarnation).collect();
        candidates.retain(|generation, _| ended_domains.contains(&generation.domain));
        // A copy not yet deleted under the same generation still needs it.
        candidates.retain(|generation, _| !copies.values().any(|copy| !copy.deleted && copy.generation() == Some(*generation)));
        if candidates.is_empty() { return Ok(Vec::new()); }

        let (retention, ended) = (self.retention(), self.disposed_incarnations().await?.into_iter().collect::<BTreeSet<_>>());
        let owned = self.owned_roots().await?;
        let erasers = BTreeSet::from([eraser]);
        let in_family = |inc: &Uuid| *inc == eraser || owned.ancestors.get(inc).is_some_and(|ancestors| !ancestors.is_disjoint(&erasers));
        let mut named = BTreeSet::new();
        for (inc, registry) in registries(store).await? {
            if in_family(&inc) {
                if let Some((_, _, keys)) = registry.live.iter().max_by_key(|(at, _, _)| *at) { named.extend(keys.iter().copied()); }
                continue;
            }
            if !ended.contains(&inc) {
                named.extend(registry.walked(retention, now).flat_map(|(_, _, keys)| keys.iter().copied()));
            }
            for pin in registry.pins.iter().filter(|pin| !ended.contains(&pin.child) && !in_family(&pin.child)) {
                named.extend(pin.root.2.iter().copied());
            }
        }
        let leased: Vec<Uuid> = self.leased().await?.into_iter().filter(|inc| !ended.contains(inc) && !in_family(inc)).collect();
        let mut due = Vec::new();
        for (generation, erase_by) in candidates {
            if named.contains(&generation) || self.keys.destroyed(generation).await? { continue; }
            let mut leased_by = false;
            for inc in &leased {
                leased_by |= self.ledger(*inc).await?.named(generation, Timestamp(now)).await?;
            }
            if !leased_by { due.push((generation, Timestamp(erase_by))); }
        }
        Ok(due)
    }
}
