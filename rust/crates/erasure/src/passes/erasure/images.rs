//! Whether the stored state an erase covers is destroyed: every catalog image from before it, with its census, and every
//! upload no root names that could hold it.
//!
//! No pass rewrites a census page. A root commits to its census by digest and an install reads all of it, so a patched
//! page would make every older root unreadable. An erase removes its rows from the live census instead, and the older
//! pages leave with the roots that name them. This review is the evidence that they left. It reads what collection reads:
//! the database's pages, its upload claims, its roots and its retirement records, in that order, which is the order an
//! object moves through them, so an object that moves during the review is seen in at least one.

use rtdb_keys::lineage::ErasedPlaces;
use rtdb_log::{DatabaseLog, Witnessed, deadline::EndedCopies};
use sha2::{Digest, Sha256};
use rtdb_fold_persisted::{catalog::{BoundedCatalog, PageCache, database_id, page_directory, root_ref}, history::DbHead};
use rtdb_fold_core::erasure::ErasedSubjects;
use rtdb_reclaim_ledger::collection::Claim;
use rtdb_unit_store::{publication::claims::Claimant, unit_name::KeyFamily};
use rtdb_value::coord::Lsn;

use super::super::collection::{covered_image, current_roots_unbounded, db_root, reach_catalogs_in};
use super::{frames::Standing, holders::RootHolder, retained::{Retained, Root}, *};
use crate::progress::{EraseProgress, EraseProgressRecords};

/// What holds a member's state from before an erase.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ImagesHeld {
    /// No audit of the erase has passed yet, so nothing proves what its patches left out.
    Unaudited,
    /// The member names no root, so nothing bounds what it stored before the erase.
    Unpublished,
    /// A retained root does not reflect the erase: the member has not resolved it, or a restore point, a pin or a fork
    /// edge keeps an older root.
    Root,
    /// A root past the erase superseded objects that collection has not finished deleting.
    Retired,
    /// An upload no root names could hold the erased rows and its claim still protects it: its writer epoch or erase job
    /// has not ended, no root covers its log position yet, or a fork attempt is still writing.
    Upload,
    /// A stored catalog page that no root, claim or retirement record names.
    Unregistered,
    /// The member's disposal finished and a lease on one of its keys is not yet past by keeper time.
    KeyLease,
    /// A timer payload, a fired entry or a superseded index page can still hold the row key of an ended deadline.
    Deadlines,
    /// A reaction wake from the erase or before it names the place of a row the erase ended, and is not consumed. Its
    /// handler consumes it, or an operator withdraws `enrollment`.
    Wake { enrollment: Uuid },
    /// A census declaration a kept root carries names the key of an erased row. Only an operator changes a declaration.
    CensusKey,
    /// A kept root holds a dedicated turn issued before the erase, whose footprint can name an erased key. With `current` it
    /// is the newest root, which the member replaces by publishing one past the turn's lapse.
    Turns { current: bool },
}

pub type ImageStanding = Standing<ImagesHeld>;

/// The version from which `image` holds nothing the erase at `position` of `issuer` covers, where it is at or past it.
fn reflected(image: &DbHead, issuer: Uuid, position: u64) -> Option<u64> {
    let ordered = image.erase_on_history(*issuer.as_bytes(), position).map(|at| at.0);
    super::frame_bound::reflected(image.head().basis.version().0, ordered)
}

/// [`reflected`], refused while the image still carries an inline row of a unit in `closed`: a reflected position alone
/// cannot attest to a completed inline rewrite.
pub(super) fn resolved(
    image: &DbHead, issuer: Uuid, position: u64, closed: &BTreeSet<rtdb_value::unit_digest::UnitDigest>,
) -> Result<Option<u64>> {
    let clean_from = reflected(image, issuer, position);
    let series = image.instant_series();
    if clean_from.is_some() && !closed.is_empty() && series.rewrite_excluding(closed)? != *series { return Ok(None); }
    Ok(clean_from)
}

/// Whether an object's `claims` prove that it holds nothing the erase covers.
/// A writer's claim names the version its content was taken from. A log record's position proves nothing: a fenced writer
/// can have stored an object for a position another record took, and the next root past that position settles it. The job
/// of `issuer` writes a strictly later erase's patches after it swapped in those of the earlier ones, so only an earlier
/// erase's upload—or an unaudited stopped upload of this erase itself (`at == position`)—holds the review; and if an audit
/// of this erase ever failed (`audit_failed`), a later erase's stopped upload holds it too.
pub(crate) fn clean(claims: &[Claim], reflected_at: u64, issuer: Uuid, position: u64, audit_failed: bool) -> bool {
    claims.iter().any(|claim| match claim.claimant {
        // A birth claim cannot attest to a projection on the child history.
        Claimant::WriterEpoch { epoch, projected, .. } => epoch != 0 && projected >= reflected_at,
        Claimant::LogTail { projected, .. } => projected > 0 && projected >= reflected_at,
        Claimant::EraseJob { issuer: job, position: at, .. } => !audit_failed && job == issuer && at > position,
        Claimant::Rewrite(_) => false,
    })
}

/// Whether an object at `key` can hold a row: the other families hold names, positions and erase subjects only.
fn holds_rows(key: &ObjectKey) -> Result<bool> {
    Ok(matches!(KeyFamily::of(key)?, KeyFamily::Object | KeyFamily::CatalogPage | KeyFamily::ErasurePatch))
}

/// One review commits to each retained image and each independently named upload, including inherited claims.
/// Root digests bind inline samples even when compaction preserves the logical version.
fn image_inventory(
    member: Uuid, roots: &BTreeSet<(Uuid, u64, [u8; 32])>, names: BTreeSet<(u8, [u8; 32])>,
) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"rtdb.erase.image-inventory.v1");
    hash.update(member.as_bytes());
    hash.update((roots.len() as u64).to_be_bytes());
    for (owner, through, digest) in roots {
        hash.update(owner.as_bytes());
        hash.update(through.to_be_bytes());
        hash.update(digest);
    }
    for (kind, name) in names {
        hash.update([kind]);
        hash.update(name);
    }
    hash.finalize().into()
}

/// The counters of `declarations` whose key is that of a row the erase names whole, by counter name.
///
/// A row's iid holds the same twelve bytes of its key's digest at every place, so no placement has to be known. An erase
/// of single versions leaves the row, and its key with it.
fn erased_counters<'a>(
    declarations: impl IntoIterator<Item = &'a rtdb_format::census::CensusRegister>,
    keys: &rtdb_keys::lineage::LineageKeys, subjects: &ErasedSubjects,
) -> BTreeSet<&'a str> {
    declarations.into_iter().flat_map(|declaration| declaration.counters()).filter(|counter| {
        subjects.of(&counter.table).is_some_and(|erased| {
            let home = keys.table(&counter.table).of(&rtdb_value::id::EntityId::Binary(counter.key.clone()));
            erased.keys().any(|iid| *iid == home || iid.0[4..] == home.0[..12])
        })
    }).map(|counter| counter.name.as_str()).collect()
}

impl Collector {
    /// The places of the rows the erase at `position` of `issuer`, whose ledger entry is `entry`, ended in `member`'s history.
    ///
    /// The entry names every row of the issuer's own history that the erase ended. An erase by unit also ends the rows
    /// that carry its units in another member's history, and that member's resolution names those. A member that shares
    /// the erase with its issuer owes none.
    async fn erased_places(&self, member: Uuid, issuer: Uuid, position: u64, entry: &erase_ledger::Entry) -> Result<ErasedPlaces> {
        let (store, domain) = (self.storage.store().as_ref(), self.storage.domain_name());
        let keys = self.storage.lineage_keys(member).await?;
        let mut places = erase_ledger::places(store, domain, issuer, position).await?;
        if member != issuer && !entry.units.is_empty() && entry.resolves.is_empty() {
            match erase_ledger::resolution(store, domain, member, issuer, position).await? {
                Some(at) => places.extend(erase_ledger::places(store, domain, member, at).await?),
                None if self.shares_erase(member, issuer, position).await? => {}
                None => return Ok(ErasedPlaces::unrecorded(keys)),
            }
        }
        Ok(ErasedPlaces::of(keys, places))
    }

    /// Whether the erase at `position` of `issuer` lies in the history `member` was born from, by its newest root.
    async fn shares_erase(&self, member: Uuid, issuer: Uuid, position: u64) -> Result<bool> {
        let cut = current_roots_unbounded(self.storage.store().as_ref(), member, false).await?.cut;
        let Some(&(at, digest)) = cut.published.last() else { return Ok(false) };
        let image = self.root_image(member, at, digest, &crate::storage::page_cache(self.storage.options())).await?;
        Ok(image.is_some_and(|image| image.contains_origin(rtdb_value::coord::Basis::new(*issuer.as_bytes(), position))))
    }

    /// Whether a census declaration of a root `member` keeps names the key of a row the erase names whole. Each such
    /// counter raises an incident that names it and not its key.
    ///
    /// A declaration is the operator's configuration, so no pass edits it. It leaves once the operator replaced it, and a
    /// later edit past the history window dropped the replaced one from the declaration history.
    async fn census_names_erased(&self, member: Uuid, issuer: Uuid, position: u64) -> Result<bool> {
        let store = self.storage.store();
        let (_, subjects) = erase_ledger::subjects(store, self.storage.domain_name(), issuer, position).await?;
        let keys = self.storage.lineage_keys(member).await?;
        let cache = crate::storage::page_cache(self.storage.options());
        let mut named = BTreeSet::new();
        for (owner, at, digest) in current_roots_unbounded(store.as_ref(), member, false).await?.cut.live {
            let Some(image) = self.root_image(owner, at, digest, &cache).await? else { return Ok(true) };
            named.extend(erased_counters(image.census_declarations(), &keys, &subjects).into_iter().map(str::to_owned));
        }
        for counter in &named {
            let incident = ErasureIncident::CensusKeyErased { issuer, position, database: member, counter: counter.clone() };
            incident.raise(self.storage.incidents());
        }
        Ok(!named.is_empty())
    }

    /// Whether a root `member` keeps holds a dedicated turn from before `reflected_at`, and whether the newest one does.
    /// A footprint is compared by age and not by key: a range in it can cover an erased key that it does not spell.
    async fn turns_before(&self, member: Uuid, reflected_at: u64) -> Result<Option<ImagesHeld>> {
        let cut = current_roots_unbounded(self.storage.store().as_ref(), member, false).await?.cut;
        let cache = crate::storage::page_cache(self.storage.options());
        let newest = cut.published.last().copied();
        let mut held = None;
        for &(owner, at, digest) in &cut.live {
            let current = newest.is_none_or(|newest| owner == member && newest == (at, digest));
            let holds = self.root_image(owner, at, digest, &cache).await?
                .is_none_or(|image| image.reservation_register().holds_turn_from(reflected_at));
            if holds && current { return Ok(Some(ImagesHeld::Turns { current })); }
            if holds { held = Some(ImagesHeld::Turns { current }); }
        }
        Ok(held)
    }

    /// Records that `log`'s database stores no catalog image, census page or unrooted upload the erase at `position` of
    /// `issuer` covers once its collection records prove it, and otherwise says what holds one. Wakes no database.
    pub async fn review_images(&self, log: &DatabaseLog, issuer: Uuid, position: u64) -> Result<ImageStanding> {
        self.review_member_images(log.database(), Some(log), issuer, position).await
    }

    pub(super) async fn review_member_images(
        &self, member: Uuid, log: Option<&DatabaseLog>, issuer: Uuid, position: u64,
    ) -> Result<ImageStanding> {
        let Some((entry, evidence)) = self.reviewed(issuer, position).await? else { return Ok(Standing::Settled) };
        if evidence.images_retired(member) {
            return Ok(Standing::Settled);
        }
        let now = self.time.witness_scope().await?;
        if evidence.audited_masks.is_empty() {
            return Ok(Standing::owed(ImagesHeld::Unaudited, entry.erase_by, now));
        }
        if !evidence.reader_leases_expired(now.lower().0) {
            return Ok(Standing::owed(ImagesHeld::KeyLease, entry.erase_by, now));
        }
        match self.images_through(member, issuer, position, now, &entry.units).await? {
            Ok((through, reflected_at, inventory)) => {
                // Every kept root reflects the erase, so the committed deadlines name no erased row, and what they left
                // behind can go. The record below covers both, so it waits for both.
                let disposed = CollectionRecords::new(self.storage.store().as_ref()).disposal_settled(member).await?.is_some();
                let kept = (!disposed && through > 0).then_some(rtdb_log::deadline::KeptHistory {
                    oldest: rtdb_value::coord::Version(through), erased: rtdb_value::coord::Version(reflected_at),
                });
                let kept = match kept {
                    Some(kept) => Some((kept, self.erased_places(member, issuer, position, &entry).await?)),
                    None => None,
                };
                match self.storage.clear_ended_deadlines(member, log, kept.as_ref().map(|(kept, places)| (*kept, places))).await? {
                    EndedCopies::Cleared => {}
                    EndedCopies::Stored => return Ok(Standing::owed(ImagesHeld::Deadlines, entry.erase_by, now)),
                    EndedCopies::Wake { enrollment } => {
                        return Ok(Standing::owed(ImagesHeld::Wake { enrollment }, entry.erase_by, now));
                    }
                }
                if kept.is_some() && self.census_names_erased(member, issuer, position).await? {
                    return Ok(Standing::owed(ImagesHeld::CensusKey, entry.erase_by, now));
                }
                if kept.is_some() && let Some(held) = self.turns_before(member, reflected_at).await? {
                    return Ok(Standing::owed(held, entry.erase_by, now));
                }
                self.record(issuer, position, &EraseProgress::ImagesRetired {
                    db: *member.as_bytes(), through, inventory, keyrings: evidence.keyrings_digest(), lower: now.lower().0, at_micros: now.upper().0,
                }).await?;
                let current = EraseProgressRecords::new(self.storage.store().as_ref(), self.storage.domain_name())
                    .evidence(issuer, position).await?;
                if !current.images_retired(member) {
                    return Ok(Standing::owed(ImagesHeld::KeyLease, entry.erase_by, now));
                }
                Ok(Standing::Settled)
            }
            Err(held) => Ok(Standing::owed(held, entry.erase_by, now)),
        }
    }

    /// The database state of `owner`'s root published through `at`.
    pub(super) async fn root_image(
        &self, owner: Uuid, at: u64, digest: [u8; 32], cache: &Arc<PageCache>,
    ) -> Result<Option<DbHead>> {
        let names = self.storage.object_names(owner).await?;
        let catalog = BoundedCatalog::install(
            root_ref(owner, Lsn(at), digest), self.storage.store().clone(), names, Arc::clone(cache), self.storage.head_codec(),
        ).await?;
        self.storage.open_head(&catalog)
    }

    /// The oldest root `member` keeps, zero where it keeps none, and the version from which its roots reflect the erase,
    /// once everything it stores reflects it.
    pub(in crate::passes) async fn images_through(
        &self, member: Uuid, issuer: Uuid, position: u64, now: Witnessed, units: &[[u8; 32]],
    ) -> Result<std::result::Result<(u64, u64, [u8; 32]), ImagesHeld>> {
        let store = self.storage.store();
        let records = CollectionRecords::new(store.as_ref());
        if self.storage.fork_staging(rtdb_store::register::Db(member))?.has_writers().await? {
            return Ok(Err(ImagesHeld::Upload));
        }
        if let Some(disposal) = records.disposal_settled(member).await? {
            // The terminal receipt seals the maximum lease. A remaining
            // birth claim is independently observable even after that seal.
            if records.any_writer_claim_before(member, 1).await? {
                return Ok(Err(ImagesHeld::Upload));
            }
            return Ok(if disposal.lease_deadline.judge(now) == DeadlineVerdict::Past { Ok((disposal.end, disposal.end, image_inventory(member, &BTreeSet::new(), BTreeSet::new()))) } else { Err(ImagesHeld::KeyLease) });
        }
        let pages = store.list(Some(&page_directory(database_id(member))?)).await?;
        let claims = records.claims(member).await?;
        let ancestors = self.ancestors(member).await?;
        let mut inherited = Vec::new();
        for &ancestor in &ancestors {
            inherited.push(records.claims(ancestor).await?);
        }
        let disposed = self.storage.disposed(member).await?;
        let retained = current_roots_unbounded(store.as_ref(), member, disposed).await?;
        let cut = retained.cut;
        let roots = &cut.live;
        let ended = records.final_retirement(member).await?;
        if cut.published.is_empty() && retained.birth.is_none() && ended.is_none() && !disposed {
            return Ok(Err(ImagesHeld::Unpublished));
        }
        if disposed && !store.list(Some(&ObjectKey::new(format!("db/{member}/roots"))?)).await?.is_empty() {
            return Ok(Err(ImagesHeld::Root));
        }
        // A root born owing family erases hides their units and records no resolution, so its version proves none of them.
        if ended.is_none() && !disposed && covered_image(store.as_ref(), member, &cut).await?.is_some_and(|root| !root.owed().is_empty()) {
            return Ok(Err(ImagesHeld::Root));
        }

        // A database whose end released its roots keeps nothing, so every object it still stores is held.
        let mut kept = Vec::with_capacity(roots.len());
        let cache = crate::storage::page_cache(self.storage.options());
        let closed: BTreeSet<_> = units.iter().copied().map(rtdb_value::unit_digest::UnitDigest).collect();
        for &(owner, at, digest) in roots {
            let Some(image) = self.root_image(owner, at, digest, &cache).await? else { return Ok(Err(ImagesHeld::Root)) };
            let clean_from = resolved(&image, issuer, position, &closed)?;
            kept.push(Root { own: owner == member, through: at, clean_from });
            if clean_from.is_none() { break; }
        }
        let Some(kept) = Retained::of(&kept) else { return Ok(Err(ImagesHeld::Root)) };
        let reflected_at = kept.reflected_at();

        // A record at or below the oldest kept root can retire objects of a root from before the erase. Every later one
        // retires objects of a root that reflects it.
        let mut superseded = BTreeSet::new();
        for (_, record) in records.retirements(member).await? {
            if !kept.follows(record.at) { return Ok(Err(ImagesHeld::Retired)); }
            superseded.extend(record.retired_keys());
        }
        for key in ended.iter().flat_map(|record| record.retired_keys()) {
            if holds_rows(&key)? && self.stores(&key).await? { return Ok(Err(ImagesHeld::Retired)); }
        }

        let mut names = BTreeSet::new();
        let mut record = |kind: u8, key: &ObjectKey| {
            names.insert((kind, <[u8; 32]>::from(Sha256::digest(key.as_str().as_bytes()))));
        };
        for claim in claims.values().chain(inherited.iter().flat_map(|map| map.values())).flatten() {
            record(0, &claim.key);
        }
        for key in &superseded { record(1, key); }
        let mut unproven = BTreeMap::new();
        // Read after the claims: a later erase's upload is claimed only once the failure before it is recorded.
        let audit_failed = EraseProgressRecords::new(store.as_ref(), self.storage.domain_name()).evidence(issuer, position).await?.audit_failed;
        for (key, claims) in &claims {
            if holds_rows(key)? && !clean(claims, reflected_at, issuer, position, audit_failed) {
                unproven.insert(key.clone(), ImagesHeld::Upload);
            }
        }
        // An ancestor's job patches this member's files too, keeping the rows its own erase does not cover, and claims every
        // patch under the ancestor. Its other uploads hold the ancestor's state, which this erase does not reach.
        for (key, claims) in inherited.iter().flatten() {
            let job = claims.iter().any(|claim| matches!(claim.claimant, Claimant::EraseJob { .. }));
            if job && holds_rows(key)? && !clean(claims, reflected_at, issuer, position, audit_failed) {
                unproven.insert(key.clone(), ImagesHeld::Upload);
            }
        }
        for page in pages {
            record(2, &page.key);
            if !claims.contains_key(&page.key) && !superseded.contains(&page.key) {
                unproven.insert(page.key, ImagesHeld::Unregistered);
            }
        }
        if !unproven.is_empty() {
            let mut reach = BTreeSet::new();
            let roots: Vec<_> = roots.iter().map(|&(owner, at, digest)| db_root(owner, at, digest)).collect();
            reach_catalogs_in(&self.storage, &roots, &mut reach, false).await?;
            for (key, held) in unproven {
                // A claim outlives an upload that never arrived, and the upload can still arrive.
                if !reach.contains(&key) {
                    if held == ImagesHeld::Upload {
                        return Ok(Err(held));
                    }
                    if self.stores(&key).await? {
                        if self.retired_sealed_object(&key).await? {
                            // A late-completed ciphertext catalog page whose upload keyring is already tombstoned in
                            // both regions cannot open once its recorded RetiredKeyLease expires below.
                            continue;
                        }
                        return Ok(Err(held));
                    }
                }
            }
        }
        // Every upload, image, or payload keyring punctured or retired before its claim/record left records its
        // witnessed `L_KEY` deadline before deletion; hold until every relevant key lease is past.
        if records.retired_key_leases(member).await?.holds_erase(reflected_at, kept.bound(), now) {
            return Ok(Err(ImagesHeld::KeyLease));
        }
        for ancestor in ancestors {
            if records.retired_key_leases(ancestor).await?.holds_unbounded(now) {
                return Ok(Err(ImagesHeld::KeyLease));
            }
        }
        Ok(Ok((kept.oldest().unwrap_or_default(), reflected_at, image_inventory(member, roots, names))))
    }

    /// Every database `member` descends from, whose erase jobs reach its files: those its newest root names and those the
    /// lineage manifests record, since a released database has no root and a root can omit a lost predecessor.
    async fn ancestors(&self, member: Uuid) -> Result<BTreeSet<Uuid>> {
        let mut pending = vec![member];
        pending.extend(ErasePlan::over(&self.storage).member(member).await?.into_iter().flat_map(|member| member.chain));
        let mut seen = BTreeSet::new();
        while let Some(database) = pending.pop() {
            if seen.insert(database) {
                if seen.len() > rtdb_lineage::lineage::MAX_CLOSURE_MEMBERS {
                    return Err(rtdb_lineage::lineage::reach_limit());
                }
                pending.extend(rtdb_lineage::lineage::lineage(self.storage.store().as_ref(), database).await?.parent());
            }
        }
        seen.remove(&member);
        Ok(seen)
    }

    /// Whether `key` is a sealed unit whose publication keyring is confirmed retired in both regions (or already gone).
    /// Fails closed (`Ok(false)`) for unsealed, corrupt, absent-keyring, live-keyring, or behind-recovery objects.
    async fn retired_sealed_object(&self, key: &ObjectKey) -> Result<bool> {
        if !rtdb_unit_store::unit_name::is_unit(key) {
            return Ok(false);
        }
        let seal = match self.storage.units().seal_of(key).await {
            Ok(seal) => seal,
            Err(rtdb_blob::error::Error::MissingObject(_)) => return Ok(true),
            Err(rtdb_blob::error::Error::InvalidRange { .. } | rtdb_blob::error::Error::CorruptUnit { .. }) => return Ok(false),
            Err(error) => return Err(error.into()),
        };
        Ok(self.storage.units().keys().settle(seal.ring()).await? == rtdb_unit_store::keyrings::KeyringRegions::Retired)
    }

    /// Whether the store holds `key`. A deletion takes the recovery region's copy before the serving one.
    async fn stores(&self, key: &ObjectKey) -> Result<bool> {
        match self.storage.store().head_fresh(key).await {
            Ok(_) | Err(rtdb_blob::error::Error::InvalidRange { .. } | rtdb_blob::error::Error::CorruptUnit { .. }) => Ok(true),
            Err(rtdb_blob::error::Error::MissingObject(_)) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    /// Raises the incident of state still held within the deadline margin, and answers the error the review fails with.
    /// Where a root is what holds it, the incident names who keeps that root ([`RootHolder`]).
    pub async fn raise_images_held(
        &self, issuer: Uuid, position: u64, database: Uuid, erase_by: Timestamp, held: ImagesHeld, code: Option<String>,
    ) -> Anomaly {
        let holders = match held {
            ImagesHeld::Root | ImagesHeld::Turns { current: false } => match self.root_holders(database, issuer, position).await {
                Ok(holders) => holders,
                // The alert goes out either way.
                Err(error) => BTreeSet::from([RootHolder::Unread { code: error.code.name.to_owned() }]),
            },
            _ => BTreeSet::new(),
        };
        let incident = ErasureIncident::ImagesHeldLate { issuer, position, database, erase_by, held, holders, code };
        incident.raise(self.storage.incidents());
        ErasureIncident::failure(&[incident])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DATABASE: Uuid = Uuid::from_u128(1);

    #[test]
    fn equal_cut_and_count_do_not_identify_a_restored_image() {
        let inventory = |digest| image_inventory(DATABASE, &[(DATABASE, 7, digest)].into(), BTreeSet::new());
        assert_ne!(inventory([1; 32]), inventory([2; 32]));
    }

    #[test]
    fn a_counter_on_an_erased_row_is_found_at_every_place_and_an_erased_version_names_none() {
        use rtdb_format::census::{COUNTER_FIELD, CensusCounter, CensusRegister};
        use rtdb_value::{id::{EntityId, TableRef}, timestamp::Timestamp};

        let table = TableRef::new("app", "totals");
        let counter = |name: &str, key: &[u8]| CensusCounter {
            name: name.into(), table: table.clone(), key: key.to_vec(), field: COUNTER_FIELD.into(),
        };
        let replaced = CensusRegister::with_counters(2, Vec::new(), vec![counter("ada", b"ada@x.org"), counter("bob", b"bob@x.org")]).unwrap();
        let current = CensusRegister::with_counters(3, Vec::new(), vec![counter("bob", b"bob@x.org")]).unwrap();
        let keys = rtdb_keys::lineage::LineageKeys::derive(&[7; 32]).unwrap();
        let ada = EntityId::Binary(b"ada@x.org".to_vec());
        let erase = |iid| ErasedSubjects {
            t_e: Timestamp(9), version: 9, tables: [(table.clone(), [(iid, 0)].into())].into(), versions: BTreeMap::new(),
        };
        for iid in [keys.table(&table).of(&ada), keys.table(&table).placed([1, 2, 3, 4], &ada)] {
            assert_eq!(erased_counters([&replaced, &current], &keys, &erase(iid)), BTreeSet::from(["ada"]));
            assert!(erased_counters([&current], &keys, &erase(iid)).is_empty(), "the replaced declaration left the history");
        }
        let mark = rtdb_fold_core::erasure::EraseMark { time: Timestamp(9), version: 9, ordinal: 0 };
        let version = ErasedSubjects {
            t_e: Timestamp(9), version: 9, tables: BTreeMap::new(),
            versions: [(table.clone(), [(keys.table(&table).of(&ada), [mark].into())].into())].into(),
        };
        assert!(erased_counters([&replaced], &keys, &version).is_empty());
    }

    fn claims(claimants: &[Claimant]) -> Vec<Claim> {
        let object = ObjectKey::new("catalog/ab/page").unwrap();
        claimants.iter().map(|&claimant| Claim { db: DATABASE, claimant, object: object.clone(), ring: None, key: object.clone() }).collect()
    }

    /// X08-2: the projection version tells a live writer's upload from before the erase from one after it.
    #[test]
    fn only_an_upload_projected_at_or_past_the_reflection_is_proven() {
        let judge = |claimants: &[Claimant]| clean(&claims(claimants), 20, DATABASE, 20, false);
        let writer = |projected| Claimant::WriterEpoch { epoch: 3, projected, expires: 0 };
        assert!(!judge(&[writer(19)]));
        assert!(!judge(&[Claimant::WriterEpoch { epoch: 0, projected: 21, expires: 0 }]));
        assert!(judge(&[writer(20)]));
        assert!(!judge(&[writer(0)]), "an upload that names no version proves nothing");
        assert!(judge(&[writer(19), writer(21)]), "one content has one name, so either projection proves it");
        assert!(!judge(&[Claimant::LogTail { position: 25, projected: 0 }]), "a fenced writer's record position says nothing of its content");
        assert!(!judge(&[writer(19), Claimant::LogTail { position: 25, projected: 0 }]));
        assert!(!judge(&[Claimant::LogTail { position: 25, projected: 19 }]), "a census snapshot projected before reflection still holds");
        assert!(judge(&[Claimant::LogTail { position: 25, projected: 20 }]), "a census snapshot projected at or past reflection proves its content");
        assert!(!judge(&[Claimant::Rewrite(Uuid::from_u128(9))]));
    }

    /// Two open erases of one issuer never wait for each other's uploads both ways, while an erase's own
    /// unaudited stopped upload holds until reconciled or reclaimed after its attempt lease lapses.
    #[test]
    fn an_erase_waits_for_the_uploads_of_earlier_erases_only() {
        let job = |issuer, position| claims(&[Claimant::EraseJob { issuer, position, expires: 0 }]);
        assert!(!clean(&job(DATABASE, 9), 20, DATABASE, 20, false));
        assert!(!clean(&job(DATABASE, 20), 20, DATABASE, 20, false), "an erase's own stopped upload is unaudited");
        assert!(clean(&job(DATABASE, 31), 20, DATABASE, 20, false));
        assert!(!clean(&job(Uuid::from_u128(2), 31), 20, DATABASE, 20, false), "another issuer's position orders nothing here");
    }

    /// F13-3: the audit of 20 fails, the same pass uploads a patch for 31 and stops before its swap. Neither that upload nor
    /// one of 20 itself proves 20's rows gone, even after a later audit of 20 passes.
    #[test]
    fn no_job_upload_is_proven_once_an_audit_of_the_erase_failed() {
        for position in [20, 31] {
            let job = claims(&[Claimant::EraseJob { issuer: DATABASE, position, expires: 0 }]);
            assert!(!clean(&job, 20, DATABASE, 20, true));
        }
        assert!(clean(&claims(&[Claimant::WriterEpoch { epoch: 3, projected: 20, expires: 0 }]), 20, DATABASE, 20, true));
    }
}
