//! Whether the stored state an erase covers is destroyed: every catalog image from before it, with its census, and every
//! upload no root names that could hold it.
//!
//! No pass rewrites a census page. A root commits to its census by digest and an install reads all of it, so a patched
//! page would make every older root unreadable. An erase removes its rows from the live census instead, and the older
//! pages leave with the roots that name them. This review is the evidence that they left. It reads what collection reads:
//! the database's pages, its upload claims, its roots and its retirement records, in that order, which is the order an
//! object moves through them, so an object that moves during the review is seen in at least one.

use rtdb_erase_ledger::settled::{self, NoOlderUploads, ReadRoots};
use rtdb_keys::lineage::{ErasedPlaces, ErasedRows};
use rtdb_log::{DatabaseLog, Witnessed, deadline::{CopyBasis, EndedCopies}};
use sha2::{Digest, Sha256};
use rtdb_fold_persisted::{catalog::{BoundedCatalog, PageCache, database_id, page_directory, root_ref}, durable_roots::{self, staged_selection::StagedSelection}, history::DbHead};
use rtdb_reclaim::CatalogRoot;
use rtdb_reclaim_ledger::collection::{Claim, DisposalSettled, FinalRetirement};
use rtdb_unit_store::{publication::claims::Claimant, unit_name::KeyFamily};
use rtdb_value::coord::{Cut as Basis, Lsn, Version};

use super::super::collection::{Covered, MemberRoots, covered_root, current_roots_unbounded, db_root, pending_roots, reach_catalogs_in};
use super::{frames::{Drive, Standing}, holders::RootHolder, retained::{Retained, Root}, upload_claim::{self, Holder}, *};
use crate::progress::{EraseEvidence, EraseProgress, EraseProgressRecords};
#[path = "images_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod images_step;
#[path = "images_w34_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod images_w34_step;
use images_step as step;

pub(super) fn owes_no_resolution(entry: &erase_ledger::Entry) -> bool {
    step::owes_no_resolution(entry.units.len(), !entry.resolves.is_empty())
}

/// What holds a member's state from before an erase.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ImagesHeld {
    /// No audit of the erase has passed yet, or one failed and no later one has answered it, so nothing proves what its
    /// patches left out.
    Unaudited,
    /// The member names no root, so nothing bounds what it stored before the erase.
    Unpublished,
    /// A retained root does not reflect the erase: the member has not resolved it, or the root register or a fork edge
    /// keeps an older root ([`RootHolder`]).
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
    /// A timer payload, a fired entry or a superseded index page can still hold the row key of an ended deadline, or an
    /// index of expiries names a row at an end that the erase left no version of.
    Deadlines,
    /// A reaction wake from the erase or before it names the place of a row the erase ended, and is not consumed. Its
    /// handler consumes it, or an operator withdraws `enrollment`.
    Wake { enrollment: Uuid },
    /// Census declarations that kept roots carry name the key or the place of an erased row, and no live row has it. Only an
    /// operator changes a declaration: `entries` are the counters and groups to drop.
    CensusKey { entries: BTreeSet<census_names::CensusEntry> },
    /// A kept root holds a dedicated turn issued before the erase, whose footprint can name an erased key. With `current` it
    /// is the newest root, which the member replaces by publishing one past the turn's lapse.
    Turns { current: bool },
    /// An earlier erase of the member's lineage, at `position` of `database`, took a learned model that can hold what this erase
    /// covers, and the member still stores the model. That erase has reviews of its own, which drive its work.
    Model { database: Uuid, position: u64 },
}

pub type ImageStanding = Standing<ImagesHeld>;

/// Where a member and the databases it descends from resolved one erase, each at a position of its own ledger. Only
/// [`Collector::resolutions`] forms it.
pub(super) struct Resolutions {
    issuer: Uuid,
    position: u64,
    /// `None` where no history owes a resolution: the erase names no unit, or it resolves another erase itself.
    entries: Option<BTreeMap<Uuid, u64>>,
    issued: IssuedRows,
}

/// Which entry names the last of the issuer's own rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IssuedRows {
    /// The entry of the erase names them all.
    Whole,
    /// The erase closed its units first, and the entry at this position of the issuer's ledger finished naming its rows.
    Through(u64),
    /// The issuer has rows to name.
    Owed,
    /// The issuer ended before it named them. Each history that still holds them names them itself.
    Ended,
}

impl Resolutions {
    /// The version `image`'s history orders the erase at ([`super::frame_bound::ordered`]).
    ///
    /// A resolution counts where its position lies in the image's history: one of the image's own database, or one an
    /// ancestor made at or before the fork. After either, the image's line takes no row under the units again, because
    /// the erase was acknowledged before the fork was born.
    pub(super) fn order(&self, image: &DbHead) -> Option<u64> {
        let shared = image.contains_origin(Basis::new(*self.issuer.as_bytes(), self.position));
        let mask = image.erase_on_history(*self.issuer.as_bytes(), self.position).map(|at| at.0);
        let resolution = self.entries.iter().flatten()
            .filter(|&(database, &at)| image.contains_origin(Basis::new(*database.as_bytes(), at)))
            .map(|(_, &at)| at).min();
        let ordered = super::frame_bound::ordered(shared, self.position, mask, self.entries.is_some(), resolution)?;
        // A history that shares the erase shares its closed units, which only hide the rows until entries name them.
        let named = match self.issued {
            IssuedRows::Whole => return Some(ordered),
            IssuedRows::Through(last) => image.erase_on_history(*self.issuer.as_bytes(), last)?.0,
            IssuedRows::Owed => return None,
            IssuedRows::Ended => resolution?,
        };
        Some(ordered.max(named))
    }

    /// Whether `image` is at or past the version that its history orders the erase at.
    pub(super) fn shown(&self, image: &DbHead) -> bool {
        super::frame_bound::reflected(image.head().basis.version().0, self.order(image)).is_some()
    }
}

/// The version from which `image` holds nothing the erase of `resolutions` covers, where it is at or past it. Refused while
/// the image still carries an inline row of a unit in `closed`: a reflected position alone cannot attest to a completed
/// inline rewrite.
pub(super) fn resolved(
    image: &DbHead, resolutions: &Resolutions, closed: &BTreeSet<rtdb_value::unit_digest::UnitDigest>,
) -> Result<Option<u64>> {
    let clean_from = super::frame_bound::reflected(image.head().basis.version().0, resolutions.order(image));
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
    let holders: Vec<_> = claims.iter().map(|claim| holder(claim.claimant, issuer)).collect();
    upload_claim::one_proves(&holders, reflected_at, position, audit_failed)
}

/// The claimant as it stands to an erase of `issuer`.
pub(in crate::passes) fn holder(claimant: Claimant, issuer: Uuid) -> Holder {
    match claimant {
        Claimant::WriterEpoch { epoch, projected, .. } =>
            Holder::Writer { genesis: epoch == rtdb_value::coord::WriterEpoch::GENESIS, projected: projected.0 },
        Claimant::LogTail { projected, .. } => Holder::Log { projected: projected.0 },
        Claimant::EraseJob { issuer: job, position, .. } => Holder::Job { same: job == issuer, position },
        Claimant::Rewrite(_) => Holder::Rewrite,
    }
}

/// What a member keeps once everything it stores reflects an erase.
pub(in crate::passes) struct KeptImages {
    /// The log position of the oldest root it published itself and still keeps, zero where it keeps none, or its end.
    through: u64,
    /// The version of that root. `None` where nobody answers from a root of its own.
    oldest: Option<Version>,
    /// The version from which its roots reflect the erase.
    reflected_at: u64,
    inventory: [u8; 32],
    /// The roots of its own that it keeps, each clean of the erase. `None` where its disposal settled.
    pub(in crate::passes) read: Option<ReadRoots>,
}

/// One review of the images of `member` for the erase at `position` of `issuer`, at the instant `now`.
#[derive(Clone, Copy)]
struct Asked {
    member: Uuid,
    issuer: Uuid,
    position: u64,
    now: Witnessed,
}

/// What a review read of the erase, and what it needs to say that the member still owes it.
#[derive(Clone, Copy)]
struct ImageReview<'a> {
    asked: Asked,
    log: Option<&'a DatabaseLog>,
    entry: &'a erase_ledger::Entry,
    evidence: &'a EraseEvidence,
    due: MemberDue,
}

/// The history that a member still answers from, the places that the erase reached in it and the entries that name them.
type AnsweredHistory = (rtdb_log::deadline::KeptHistory, ErasedPlaces, Option<Vec<(Uuid, u64)>>);

type ClaimsByObject = BTreeMap<ObjectKey, Vec<Claim>>;

/// What a member stores. The pages were read first, then the claims, then the roots, which is the order an object moves in.
struct StoredImages {
    /// Whether a fork attempt was still writing.
    writing: bool,
    pages: Vec<ObjectKey>,
    claims: ClaimsByObject,
    ancestors: BTreeSet<Uuid>,
    /// The claims of each ancestor.
    inherited: Vec<ClaimsByObject>,
    disposed: bool,
    /// Read before the roots.
    judged_before: EraseEvidence,
    retained: MemberRoots,
}

/// The roots that a member keeps, each of which reflects the erase.
struct KeptRoots {
    bounds: Retained,
    /// The version of each root of its own, by position.
    own_versions: BTreeMap<u64, Version>,
    /// Any of them tells the order of the erases before it. One of the member's own history, which the flag says, also knows the
    /// erases of its own ledger.
    model_head: Option<(bool, DbHead)>,
}

/// Those of `roots` that `member` published itself.
fn own_roots(member: Uuid, roots: &BTreeSet<(Uuid, u64, [u8; 32])>) -> Vec<settled::Root> {
    roots.iter().filter(|(owner, _, _)| *owner == member).map(|&(_, at, digest)| settled::Root { at, digest }).collect()
}

/// The version of the oldest root in `kept`, by the versions of the member's own roots at their log positions. The two
/// differ in a database that was imported from another region.
fn oldest_version(kept: &Retained, own: &BTreeMap<u64, Version>) -> Option<Version> {
    kept.oldest().and_then(|at| own.get(&at).copied())
}

/// Whether an object at `key` can hold a row: the other families hold names, positions and erase subjects only.
fn holds_rows(key: &ObjectKey) -> Result<bool> {
    Ok(matches!(KeyFamily::of(key)?, KeyFamily::Object | KeyFamily::CatalogPage | KeyFamily::ErasurePatch))
}

/// Whether an erase job claims the object.
fn by_erase_job(claims: &[Claim]) -> bool {
    claims.iter().any(|claim| matches!(claim.claimant, Claimant::EraseJob { .. }))
}

/// The objects that no record proves clean of the erase, each with what it holds where no kept root names it.
fn unproven_objects(
    asked: Asked, reflected_at: u64, audit_failed: bool, stored: &StoredImages, superseded: &BTreeSet<ObjectKey>,
) -> Result<BTreeMap<ObjectKey, ImagesHeld>> {
    let Asked { issuer, position, .. } = asked;
    let mut unproven = BTreeMap::new();
    // An ancestor's job patches this member's files too, keeping the rows its own erase does not cover, and claims every
    // patch under the ancestor. Its other uploads hold the ancestor's state, which this erase does not reach.
    let by_jobs = stored.inherited.iter().flatten().filter(|(_, claims)| by_erase_job(claims));
    for (key, claims) in stored.claims.iter().chain(by_jobs) {
        let proven = clean(claims, reflected_at, issuer, position, audit_failed);
        if images_w34_step::holds_upload(holds_rows(key)?, proven) { unproven.insert(key.clone(), ImagesHeld::Upload); }
    }
    for page in &stored.pages {
        if step::unregistered(stored.claims.contains_key(page), superseded.contains(page)) {
            unproven.insert(page.clone(), ImagesHeld::Unregistered);
        }
    }
    Ok(unproven)
}

/// The names that a review commits to: of each claimed object, of each superseded one and of each stored page.
fn stored_names(stored: &StoredImages, superseded: &BTreeSet<ObjectKey>) -> BTreeSet<(u8, [u8; 32])> {
    let name = |kind: u8, key: &ObjectKey| (kind, <[u8; 32]>::from(Sha256::digest(key.as_str().as_bytes())));
    let claims = stored.claims.values().chain(stored.inherited.iter().flat_map(|map| map.values())).flatten();
    claims.map(|claim| name(0, claim.key()))
        .chain(superseded.iter().map(|key| name(1, key)))
        .chain(stored.pages.iter().map(|key| name(2, key)))
        .collect()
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

impl Collector {
    /// Where `member` and its ancestors resolved the erase at `position` of `issuer`. A resolution stays in its ledger while
    /// the erase it names is open, since an entry retires only after every erase it resolves.
    pub(super) async fn resolutions(&self, member: Uuid, issuer: Uuid, position: u64) -> Result<Resolutions> {
        let (store, domain) = (self.storage.store().as_ref(), self.storage.domain_name());
        let entry = erase_ledger::entry(store, domain, issuer, position).await?;
        if owes_no_resolution(&entry) { return Ok(Resolutions { issuer, position, entries: None, issued: IssuedRows::Whole }); }
        let mut entries = BTreeMap::new();
        for database in self.ancestors(member).await?.into_iter().chain([member]).filter(|database| *database != issuer) {
            if let Some(at) = erase_ledger::resolution(store, domain, database, issuer, position).await?.last { entries.insert(database, at); }
        }
        let issued = if entry.rows_owed { self.issued_rows(issuer, position).await? } else { IssuedRows::Whole };
        Ok(Resolutions { issuer, position, entries: Some(entries), issued })
    }

    /// How far `issuer` named the rows of its own erase at `position`, which it closed before it named them.
    async fn issued_rows(&self, issuer: Uuid, position: u64) -> Result<IssuedRows> {
        let (store, domain) = (self.storage.store().as_ref(), self.storage.domain_name());
        Ok(match erase_ledger::resolution(store, domain, issuer, issuer, position).await?.last {
            Some(at) => IssuedRows::Through(at),
            None if self.ended(issuer).await? => IssuedRows::Ended,
            None => IssuedRows::Owed,
        })
    }

    /// Whether `database` ended for good, so that it writes no entry any more.
    pub(super) async fn ended(&self, database: Uuid) -> Result<bool> {
        Ok(self.storage.disposed(database).await?
            || CollectionRecords::new(self.storage.store().as_ref()).final_retirement(database).await?.is_some())
    }

    /// The later entries by which `issuer` named the rows of its erase at `position`, and whether it ended before the last
    /// of them. `None` while it still owes rows.
    async fn issuer_entries(&self, issuer: Uuid, position: u64) -> Result<Option<(Vec<(Uuid, u64)>, bool)>> {
        let (store, domain) = (self.storage.store().as_ref(), self.storage.domain_name());
        let resolution = erase_ledger::resolution(store, domain, issuer, issuer, position).await?;
        // What an issuer named before it ended is named all the same.
        if resolution.last.is_none() && !self.ended(issuer).await? { return Ok(None); }
        let unnamed = resolution.last.is_none();
        Ok(Some((resolution.parts.into_iter().chain(resolution.last).map(|at| (issuer, at)).collect(), unnamed)))
    }

    /// The ledger entries that together name every row the erase at `position` of `issuer`, whose own entry is `entry`,
    /// ended in `member`'s history. `None` while `member` has not resolved the erase, or while the issuer still owes rows.
    /// A resolution that took several entries counts with each of them.
    ///
    /// The issuer's entry names rows of the issuer's history. An erase by unit also ends the rows that carry its units in
    /// another member's history. A resolution names only the rows that no other entry of its member's chain hides, so the
    /// rows a member inherited from a fork between it and the issuer are named by that fork's resolution alone. A member
    /// that shares the erase with its issuer owes no resolution. A row that another erase had ended before is named by the
    /// entry of that erase and by none of these (`RTDB.Erase.NamingEntries`).
    pub(in crate::passes) async fn naming_entries(
        &self, member: Uuid, issuer: Uuid, position: u64, entry: &erase_ledger::Entry,
    ) -> Result<Option<Vec<(Uuid, u64)>>> {
        let mut entries = vec![(issuer, position)];
        if owes_no_resolution(entry) { return Ok(Some(entries)); }
        let (store, domain) = (self.storage.store().as_ref(), self.storage.domain_name());
        let mut unnamed = false;
        if entry.rows_owed {
            let Some((named, owed)) = self.issuer_entries(issuer, position).await? else { return Ok(None) };
            entries.extend(named);
            unnamed = owed;
        }
        if member == issuer { return Ok(Some(entries)); }
        let resolution = erase_ledger::resolution(store, domain, member, issuer, position).await?;
        if resolution.last.is_none() && (unnamed || !self.shares_erase(member, issuer, position).await?) { return Ok(None); }
        entries.extend(resolution.parts.into_iter().chain(resolution.last).map(|at| (member, at)));
        entries.extend(self.inherited_entries(member, issuer, position).await?);
        Ok(Some(entries))
    }

    /// The entries by which the databases between `member` and `issuer` resolved the erase at `position` of `issuer`.
    async fn inherited_entries(&self, member: Uuid, issuer: Uuid, position: u64) -> Result<Vec<(Uuid, u64)>> {
        let (store, domain) = (self.storage.store().as_ref(), self.storage.domain_name());
        let mut entries = Vec::new();
        for ancestor in self.ancestors(member).await?.into_iter().filter(|ancestor| *ancestor != issuer) {
            let resolution = erase_ledger::resolution(store, domain, ancestor, issuer, position).await?;
            // One without its last entry says nothing: the member resolved the erase in its own history then.
            if let Some(named) = resolution.entries() { entries.extend(named.map(|at| (ancestor, at))); }
        }
        Ok(entries)
    }

    /// The rows `entries` name ([`Self::naming_entries`]) and their places, under the keys of `member`'s lineage.
    async fn erased_places(&self, member: Uuid, entries: Option<&[(Uuid, u64)]>) -> Result<ErasedPlaces> {
        let keys = self.storage.lineage_keys(member).await?;
        let Some(entries) = entries else { return Ok(ErasedPlaces::unrecorded(keys)) };
        let (store, domain) = (self.storage.store().as_ref(), self.storage.domain_name());
        let (mut places, mut rows) = (BTreeSet::new(), BTreeSet::new());
        for &(database, at) in entries {
            places.extend(erase_ledger::places(store, domain, database, at).await?);
            let (_, subjects) = erase_ledger::subjects(store, domain, database, at).await?;
            for table in subjects.table_refs() {
                rows.extend(subjects.reach(&table).into_iter().flat_map(BTreeMap::into_keys).map(|iid| (table.clone(), iid)));
            }
        }
        Ok(ErasedPlaces::of(keys.clone(), places).with_rows(ErasedRows::of(keys, rows)))
    }

    /// Whether the erase at `position` of `issuer` lies in the history `member` was born from, by its newest root.
    async fn shares_erase(&self, member: Uuid, issuer: Uuid, position: u64) -> Result<bool> {
        let cut = current_roots_unbounded(self.storage.store().as_ref(), member, false).await?.cut;
        let Some(&(at, digest)) = cut.published.last() else { return Ok(false) };
        let image = self.root_image(member, at, digest, &crate::storage::page_cache(self.storage.options())).await?;
        Ok(image.is_some_and(|image| image.contains_origin(Basis::new(*issuer.as_bytes(), position))))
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
        let due = MemberDue::of(&entry, member);
        let now = self.time.witness_scope().await?;
        if !evidence.audits.passed() {
            return Ok(Standing::owed(ImagesHeld::Unaudited, due, now));
        }
        if !evidence.reader_leases_expired(now.lower().0) {
            return Ok(Standing::owed(ImagesHeld::KeyLease, due, now));
        }
        let review = ImageReview { asked: Asked { member, issuer, position, now }, log, entry: &entry, evidence: &evidence, due };
        match self.images_through(member, issuer, position, now, &entry.units).await? {
            Ok(images) => self.settle_images(review, &images).await,
            Err(held) => Ok(Standing::owed(held, due, now)),
        }
    }

    /// Every kept root reflects the erase, so what the committed deadlines left behind can go. The erase took its rows out of
    /// the expiry indexes, and this review asks both all the same. The record of the review waits for all of it.
    async fn settle_images(&self, review: ImageReview<'_>, images: &KeptImages) -> Result<ImageStanding> {
        let ImageReview { asked: Asked { member, issuer, position, .. }, entry, .. } = review;
        let disposed = CollectionRecords::new(self.storage.store().as_ref()).disposal_settled(member).await?;
        let kept = match images_w34_step::history_left(images.oldest, disposed.is_some()) {
            Some(oldest) => {
                let entries = self.naming_entries(member, issuer, position, entry).await?;
                let places = self.erased_places(member, entries.as_deref()).await?;
                Some((rtdb_log::deadline::KeptHistory { oldest, erased: Version(images.reflected_at) }, places, entries))
            }
            None => None,
        };
        let copies = self.clear_deadline_copies(review, kept.as_ref(), disposed).await?;
        self.judge_copies(review, images, kept, copies).await
    }

    /// Clears the copies that the ended deadlines of the member made, as far as its records let them go.
    async fn clear_deadline_copies(
        &self, review: ImageReview<'_>, kept: Option<&AnsweredHistory>, disposed: Option<DisposalSettled>,
    ) -> Result<EndedCopies> {
        let ImageReview { asked: Asked { member, now, .. }, log, .. } = review;
        let records = CollectionRecords::new(self.storage.store().as_ref());
        // A database that keeps no root and has no record of its end is still being disposed of, which clears its copies.
        let basis = match (kept, disposed) {
            (Some((kept, places, _)), _) => Some(CopyBasis::Kept(*kept, places)),
            (None, Some(receipt)) => receipt.unread(member, now).map(CopyBasis::Unread),
            (None, None) => records.final_retirement(member).await?.and_then(|record| record.unread_loss(now)).map(CopyBasis::Unread),
        };
        Ok(match basis {
            Some(CopyBasis::Unread(unread)) => self.clear_unread_deadlines(log, unread).await?,
            Some(basis) => self.storage.clear_ended_deadlines(self.time.cell().as_str(), member, log, basis).await?,
            None if self.storage.keeps_deadline_copies() => EndedCopies::Stored,
            None => EndedCopies::Cleared,
        })
    }

    /// Goes on only once no copy is left and no expiry index names a row that the erase ended.
    async fn judge_copies(
        &self, review: ImageReview<'_>, images: &KeptImages, kept: Option<AnsweredHistory>, copies: EndedCopies,
    ) -> Result<ImageStanding> {
        let ImageReview { asked: Asked { member, now, .. }, due, .. } = review;
        let live = match copies {
            EndedCopies::Cleared => BTreeSet::new(),
            EndedCopies::Named { ends } => ends,
            EndedCopies::Stored => return Ok(Standing::owed(ImagesHeld::Deadlines, due, now)),
            EndedCopies::Wake { enrollment } => {
                return Ok(Standing::owed(ImagesHeld::Wake { enrollment }, due, now));
            }
        };
        let names_ended_row = match &kept {
            Some((_, places, _)) => self.names_ended_row(member, places, &live).await?,
            None => !live.is_empty(),
        };
        if names_ended_row { return Ok(Standing::owed(ImagesHeld::Deadlines, due, now)); }
        self.judge_kept(review, images, kept).await
    }

    /// Goes on only once no kept root names an erased row in its census or holds a turn from before the erase.
    async fn judge_kept(&self, review: ImageReview<'_>, images: &KeptImages, kept: Option<AnsweredHistory>) -> Result<ImageStanding> {
        let ImageReview { asked: Asked { member, issuer, position, now }, due, .. } = review;
        let reflected_at = images.reflected_at;
        if let Some((_, places, entries)) = &kept
            && let Some(held) = self.census_names_erased(member, issuer, position, reflected_at, entries.as_deref(), places).await?
        {
            return Ok(Standing::owed(held, due, now));
        }
        if kept.is_some() && let Some(held) = self.turns_before(member, reflected_at).await? {
            return Ok(Standing::owed(held, due, now));
        }
        self.record_images_retired(review, images).await
    }

    /// Records the review. A keyring that was retired while it ran is in no digest that it read, so the evidence is read again.
    async fn record_images_retired(&self, review: ImageReview<'_>, images: &KeptImages) -> Result<ImageStanding> {
        let ImageReview { asked: Asked { member, issuer, position, now }, evidence, due, .. } = review;
        let KeptImages { through, inventory, .. } = *images;
        self.record(issuer, position, &EraseProgress::ImagesRetired {
            db: *member.as_bytes(), through, inventory, keyrings: evidence.keyrings_digest(), lower: now.lower().0, at_micros: now.upper().0,
        }).await?;
        let current = EraseProgressRecords::new(self.storage.store().as_ref(), self.storage.domain_name())
            .evidence(issuer, position).await?;
        if !current.images_retired(member) {
            return Ok(Standing::owed(ImagesHeld::KeyLease, due, now));
        }
        Ok(Standing::Settled)
    }

    /// Whether the newest root of `member` does not show the erase at `position` of `issuer` yet, so that its writer has to
    /// resolve the erase or to publish past it. One wake changes that for every erase the member owes by then, and the root
    /// it leaves says so to each later review on every node. What else holds an erase leaves without the writer.
    pub async fn awaits_writer(&self, issuer: Uuid, position: u64, member: Uuid) -> Result<bool> {
        let Some((entry, _)) = self.reviewed(issuer, position).await? else { return Ok(false) };
        let store = self.storage.store();
        if self.ended(member).await? { return Ok(false); }
        let cut = match current_roots_unbounded(store.as_ref(), member, false).await {
            // Collection replaces a damaged root, and wakes the member for it.
            Err(error) if error.code == crate::errors::ROOT_DAMAGED => return Ok(false),
            retained => retained?.cut,
        };
        self.cut_awaits_writer(&cut, &entry, member, issuer, position).await
    }

    /// As [`Self::awaits_writer`], for a member that did not end and whose roots are `cut`.
    async fn cut_awaits_writer(
        &self, cut: &rtdb_reclaim::RootSet, entry: &erase_ledger::Entry, member: Uuid, issuer: Uuid, position: u64,
    ) -> Result<bool> {
        let store = self.storage.store();
        // A fork that never woke keeps the selection it was born with, which only its first writer turns into a record.
        if cut.published.is_empty()
            && let Some(selection) = StagedSelection::of(store.as_ref(), self.storage.units().keys(), member).await?
            && selection.opens().await?
        {
            return Ok(true);
        }
        let Covered::Image(root) = covered_root(store.as_ref(), member, cut).await? else { return Ok(false) };
        if step::awaits_root(root.map(|root| root.owed().len())) { return Ok(true); }
        // A database that published no root of its own stands on the root of its birth.
        let newest = cut.published.last().map(|&(at, digest)| (member, at, digest)).or_else(|| cut.live.last().copied());
        let Some((owner, at, digest)) = newest else { return Ok(true) };
        let cache = crate::storage::page_cache(self.storage.options());
        let Some(image) = self.root_image(owner, at, digest, &cache).await? else { return Ok(true) };
        self.image_awaits_writer(&image, entry, member, issuer, position).await
    }

    /// Whether `image`, of the newest root of `member`, does not show the erase or holds a turn from before it.
    async fn image_awaits_writer(
        &self, image: &DbHead, entry: &erase_ledger::Entry, member: Uuid, issuer: Uuid, position: u64,
    ) -> Result<bool> {
        let closed: BTreeSet<_> = entry.units.iter().copied().map(rtdb_value::unit_digest::UnitDigest).collect();
        let resolutions = self.resolutions(member, issuer, position).await?;
        let turn = resolved(image, &resolutions, &closed)?
            .map(|from| image.reservation_register().holds_turn_from(from));
        Ok(retained::needs_writer(turn))
    }

    /// Whether a wake of `member` is due for an erase of its own or of a database it descends from. It is the rule of the
    /// follow-up `DestroyFrames` ([`Drive`]), judged from the records alone, for a pool that holds the member and not the issuer.
    /// A day before the incident whatever holds the erase is tried again, but only in a member that the erase's pass covered:
    /// one born after the erase settled owes it nothing.
    pub async fn writer_due(&self, member: Uuid) -> Result<bool> {
        let now = self.time.witness_scope().await?;
        let mut issuers = self.ancestors(member).await?;
        issuers.insert(member);
        for issuer in issuers {
            for position in self.storage.purge_positions(issuer).await?.0 {
                if self.writer_due_at(issuer, position, member, now).await? { return Ok(true); }
            }
        }
        Ok(false)
    }

    /// As [`Self::writer_due`], for the erase at `position` of `issuer` alone.
    async fn writer_due_at(&self, issuer: Uuid, position: u64, member: Uuid, now: Witnessed) -> Result<bool> {
        let Some((entry, evidence)) = self.reviewed(issuer, position).await? else { return Ok(false) };
        let destroyed = step::state_destroyed(evidence.frames_destroyed(member), evidence.images_retired(member));
        if destroyed && !self.owes_puncture_record(issuer, position, member).await? { return Ok(false); }
        let Standing::Owed { drive, .. } = Standing::owed((), MemberDue::of(&entry, member), now) else { return Ok(false) };
        let (waits, pressing) = match drive {
            Drive::Waits => (true, false),
            Drive::Unresolved => (false, false),
            Drive::Pressing => (false, true),
        };
        match step::wake_due(waits, pressing, evidence.covered.contains_key(&member), destroyed) {
            Some(due) => Ok(due),
            None => self.awaits_writer(issuer, position, member).await,
        }
    }

    /// Whether an erase that `member` owes waits only for objects that collection takes, and whether the incident of one of
    /// those erases is due already. `None` where no such erase is within a day of its incident.
    pub(in crate::passes) async fn waits_for_collection(&self, member: Uuid) -> Result<Option<bool>> {
        let now = self.time.witness_scope().await?;
        let mut issuers = self.ancestors(member).await?;
        issuers.insert(member);
        let mut waits = None;
        for issuer in issuers {
            for position in self.storage.purge_positions(issuer).await?.0 {
                if let Some(late) = self.collection_late(issuer, position, member, now).await? {
                    waits = Some(step::late_so_far(waits, late));
                }
            }
        }
        Ok(waits)
    }

    /// As [`Self::waits_for_collection`], for the erase at `position` of `issuer` alone.
    async fn collection_late(&self, issuer: Uuid, position: u64, member: Uuid, now: Witnessed) -> Result<Option<bool>> {
        let Some((entry, evidence)) = self.reviewed(issuer, position).await? else { return Ok(None) };
        if !step::asks_collection(
            evidence.images_retired(member), evidence.covered.contains_key(&member), evidence.audits.passed(),
            evidence.reader_leases_expired(now.lower().0),
        ) {
            return Ok(None);
        }
        let Standing::Owed { drive: Drive::Pressing, late, .. } = Standing::owed((), MemberDue::of(&entry, member), now) else {
            return Ok(None);
        };
        let collected = match self.images_through(member, issuer, position, now, &entry.units).await? {
            Err(ImagesHeld::Retired | ImagesHeld::Upload) => true,
            // The disposal of a member that ended takes its root objects and its pages too.
            Err(ImagesHeld::Root | ImagesHeld::Unregistered) => self.ended(member).await?,
            _ => false,
        };
        Ok(collected.then_some(late))
    }

    /// The database state of `owner`'s root published through `at`.
    pub(super) async fn root_image(
        &self, owner: Uuid, at: u64, digest: [u8; 32], cache: &Arc<PageCache>,
    ) -> Result<Option<DbHead>> {
        self.storage.open_head(&self.root_catalog(owner, at, digest, cache).await?)
    }

    /// The catalog of `owner`'s root published through `at`.
    pub(super) async fn root_catalog(
        &self, owner: Uuid, at: u64, digest: [u8; 32], cache: &Arc<PageCache>,
    ) -> Result<BoundedCatalog> {
        let names = self.storage.object_names(owner).await?;
        BoundedCatalog::install(
            root_ref(owner, Lsn(at), digest), self.storage.store().clone(), names, Arc::clone(cache), self.storage.head_codec(),
        ).await
    }

    /// What a member whose disposal settled still stores: nothing, once each lease on its keys is past.
    async fn disposed_images(
        &self, member: Uuid, disposal: DisposalSettled, now: Witnessed,
    ) -> Result<std::result::Result<KeptImages, ImagesHeld>> {
        // The terminal receipt seals the maximum lease. A remaining
        // birth claim is independently observable even after that seal.
        if CollectionRecords::new(self.storage.store().as_ref()).any_writer_claim_before(member, 1).await? {
            return Ok(Err(ImagesHeld::Upload));
        }
        if disposal.lease_deadline.judge(now) != DeadlineVerdict::Past { return Ok(Err(ImagesHeld::KeyLease)); }
        Ok(Ok(KeptImages {
            through: disposal.end, oldest: None, reflected_at: disposal.end,
            inventory: image_inventory(member, &BTreeSet::new(), BTreeSet::new()), read: None,
        }))
    }

    /// Reads what the member stores, in the order an object moves in. `None` where one of its roots is damaged.
    async fn stored_images(&self, asked: Asked, writing: bool) -> Result<Option<StoredImages>> {
        let Asked { member, issuer, position, .. } = asked;
        let store = self.storage.store();
        let records = CollectionRecords::new(store.as_ref());
        let pages = store.list(Some(&page_directory(database_id(member))?)).await?.into_iter().map(|page| page.key).collect();
        let claims = records.claims(member).await?;
        let ancestors = self.ancestors(member).await?;
        let mut inherited = Vec::new();
        for &ancestor in &ancestors {
            inherited.push(records.claims(ancestor).await?);
        }
        let disposed = self.storage.disposed(member).await?;
        // The claims pass by the roots that are read next, and what a pass judges later says nothing of them: its audit
        // can have found one replaced that a takeover dropped, whose files are in no root any more.
        let progress = EraseProgressRecords::new(store.as_ref(), self.storage.domain_name());
        let judged_before = progress.evidence(issuer, position).await?;
        let retained = match current_roots_unbounded(store.as_ref(), member, disposed).await {
            Err(error) if error.code == crate::errors::ROOT_DAMAGED => return Ok(None),
            retained => retained?,
        };
        Ok(Some(StoredImages { writing, pages, claims, ancestors, inherited, disposed, judged_before, retained }))
    }

    /// What holds the erase before any kept root is opened.
    async fn roots_hold(&self, member: Uuid, stored: &StoredImages, ended: bool) -> Result<Option<ImagesHeld>> {
        let store = self.storage.store();
        let StoredImages { disposed, retained, .. } = stored;
        if step::unpublished(retained.cut.published.len(), retained.birth.is_some(), ended, *disposed) {
            return Ok(Some(ImagesHeld::Unpublished));
        }
        if *disposed && !store.list(Some(&rtdb_unit_store::passthrough::Passthrough::roots(member)?)).await?.is_empty() {
            return Ok(Some(ImagesHeld::Root));
        }
        // A root born owing family erases hides their units and records no resolution, so its version proves none of them.
        // One that does not open cannot say what it owes, so it holds the erase too until another root replaces it.
        if images_w34_step::newest_root_answers(ended, *disposed) {
            let Covered::Image(root) = covered_root(store.as_ref(), member, &retained.cut).await? else { return Ok(Some(ImagesHeld::Root)) };
            if step::root_owes(root.map(|root| root.owed().len())) { return Ok(Some(ImagesHeld::Root)); }
        }
        Ok(None)
    }

    /// Opens each of `roots`. `None` where one does not open or does not reflect the erase.
    async fn kept_roots(&self, asked: Asked, roots: &BTreeSet<CatalogRoot>, units: &[[u8; 32]]) -> Result<Option<KeptRoots>> {
        let Asked { member, issuer, position, .. } = asked;
        let mut kept = Vec::with_capacity(roots.len());
        let mut own_versions = BTreeMap::new();
        let mut model_head: Option<(bool, DbHead)> = None;
        let cache = crate::storage::page_cache(self.storage.options());
        let closed: BTreeSet<_> = units.iter().copied().map(rtdb_value::unit_digest::UnitDigest).collect();
        let resolutions = self.resolutions(member, issuer, position).await?;
        for &(owner, at, digest) in roots {
            let Some(image) = self.root_image(owner, at, digest, &cache).await? else { return Ok(None) };
            let clean_from = resolved(&image, &resolutions, &closed)?;
            kept.push(Root { own: owner == member, through: at, clean_from });
            if owner == member { own_versions.insert(at, image.head().basis.version()); }
            if clean_from.is_none() { break; }
            if step::replaces_model_root(model_head.as_ref().map(|(own, _)| *own)) { model_head = Some((owner == member, image)); }
        }
        Ok(Retained::of(&kept).map(|bounds| KeptRoots { bounds, own_versions, model_head }))
    }

    /// The objects that the retirement records name. `ended` is the record of the member's end.
    async fn superseded(
        &self, member: Uuid, bounds: &Retained, ended: Option<&FinalRetirement>,
    ) -> Result<std::result::Result<BTreeSet<ObjectKey>, ImagesHeld>> {
        // A record at or below the oldest kept root can retire objects of a root from before the erase. Every later one
        // retires objects of a root that reflects it.
        let mut superseded = BTreeSet::new();
        for (_, record) in CollectionRecords::new(self.storage.store().as_ref()).retirements(member).await? {
            if !bounds.follows(record.at) { return Ok(Err(ImagesHeld::Retired)); }
            superseded.extend(record.retired_keys());
        }
        for key in ended.into_iter().flat_map(FinalRetirement::retired_keys) {
            if holds_rows(&key)? && (self.stores(&key).await? || !self.removal_settled(&key).await?) {
                return Ok(Err(ImagesHeld::Retired));
            }
        }
        Ok(Ok(superseded))
    }

    /// What an audit judged of each root whose files can lack the masks of the erase, and whether an audit failed.
    async fn judged_roots(&self, asked: Asked, stored: &StoredImages) -> Result<std::result::Result<(Vec<bool>, bool), ImagesHeld>> {
        let Asked { member, issuer, position, .. } = asked;
        let StoredImages { judged_before, retained, .. } = stored;
        let store = self.storage.store();
        let progress = EraseProgressRecords::new(store.as_ref(), self.storage.domain_name());
        // Read after the claims: a later erase's upload is claimed only once the failure before it is recorded.
        // The claims pass by the roots of the first reading, so its pending roots are asked too: a takeover can have
        // dropped one from the register since, and the next writer can register the same root again.
        if !super::joins::all_judged(&judged_before.judged(member, &retained.pending)) { return Ok(Err(ImagesHeld::Root)); }
        let mut unread = pending_roots(store.as_ref(), member).await?;
        let evidence = progress.evidence(issuer, position).await?;
        // An audit can fail while the review reads.
        if evidence.audits.still_reached() { return Ok(Err(ImagesHeld::Unaudited)); }
        // The kept roots reflect the erase by their history. That says nothing of files written under older masks: a claim
        // of one is passed because the root reaches it. So a pending root and an owed one hold the erase until an audit
        // read their files. The records are read after the register, and a root is owed before it is published.
        unread.extend(evidence.owed_of(member));
        let judged = evidence.judged(member, &unread);
        if !super::joins::all_judged(&judged) { return Ok(Err(ImagesHeld::Root)); }
        Ok(Ok((judged, !evidence.audits.failures().is_empty())))
    }

    /// What an object of `unproven` holds that none of `roots` names and that can still hold what the erase covers.
    async fn open_upload(
        &self, roots: &BTreeSet<CatalogRoot>, unproven: BTreeMap<ObjectKey, ImagesHeld>,
    ) -> Result<Option<ImagesHeld>> {
        let mut open = None;
        if unproven.is_empty() { return Ok(open); }
        let mut reach = BTreeSet::new();
        let roots: Vec<_> = roots.iter().map(|&(owner, at, digest)| db_root(owner, at, digest)).collect();
        reach_catalogs_in(&self.storage, &roots, &mut reach).await?;
        for (key, held) in unproven {
            if reach.contains(&key) { continue; }
            // A claim outlives an upload that never arrived, and the upload can still arrive.
            if held == ImagesHeld::Upload {
                open = Some(held);
                break;
            }
            if !self.stores(&key).await? { continue; }
            // A late-completed ciphertext catalog page whose upload keyring is already tombstoned in
            // both regions cannot open once its recorded RetiredKeyLease expires.
            if self.retired_sealed_object(&key).await? { continue; }
            open = Some(held);
            break;
        }
        Ok(open)
    }

    /// What holds the erase although each stored object is clean of it: a lease on a retired key, or a learned model.
    ///
    /// Every upload, image, or payload keyring punctured or retired before its claim/record left records its
    /// witnessed `L_KEY` deadline before deletion; hold until every relevant key lease is past.
    async fn keys_or_model_hold(&self, asked: Asked, ancestors: &BTreeSet<Uuid>, kept: &KeptRoots) -> Result<Option<ImagesHeld>> {
        let Asked { member, issuer, position, now } = asked;
        let records = CollectionRecords::new(self.storage.store().as_ref());
        if records.retired_key_leases(member).await?.holds_erase(kept.bounds.reflected_at(), kept.bounds.bound(), now) {
            return Ok(Some(ImagesHeld::KeyLease));
        }
        for &ancestor in ancestors {
            if records.retired_key_leases(ancestor).await?.holds_unbounded(now) { return Ok(Some(ImagesHeld::KeyLease)); }
        }
        if let Some((_, image)) = &kept.model_head
            && let Some((database, position)) = Box::pin(self.stored_model(member, issuer, position, image)).await?
        {
            return Ok(Some(ImagesHeld::Model { database, position }));
        }
        Ok(None)
    }

    /// What `member` keeps, once everything it stores reflects the erase.
    pub(in crate::passes) async fn images_through(
        &self, member: Uuid, issuer: Uuid, position: u64, now: Witnessed, units: &[[u8; 32]],
    ) -> Result<std::result::Result<KeptImages, ImagesHeld>> {
        let asked = Asked { member, issuer, position, now };
        let records = CollectionRecords::new(self.storage.store().as_ref());
        let writing = self.storage.fork_staging(rtdb_store::register::Db(member))?.has_writers().await?;
        if writing { return Ok(Err(ImagesHeld::Upload)); }
        if let Some(disposal) = records.disposal_settled(member).await? { return self.disposed_images(member, disposal, now).await; }
        let Some(stored) = self.stored_images(asked, writing).await? else { return Ok(Err(ImagesHeld::Root)) };
        let ended = records.final_retirement(member).await?;
        if let Some(held) = self.roots_hold(member, &stored, ended.is_some()).await? { return Ok(Err(held)); }
        // A database whose end released its roots keeps nothing, so every object it still stores is held.
        let Some(kept) = self.kept_roots(asked, &stored.retained.cut.live, units).await? else { return Ok(Err(ImagesHeld::Root)) };
        match self.superseded(member, &kept.bounds, ended.as_ref()).await? {
            Ok(superseded) => self.kept_images(asked, &stored, &kept, &superseded).await,
            Err(held) => Ok(Err(held)),
        }
    }

    /// [`Self::images_through`] once each kept root reflects the erase: whether anything else that the member stores holds it.
    async fn kept_images(
        &self, asked: Asked, stored: &StoredImages, kept: &KeptRoots, superseded: &BTreeSet<ObjectKey>,
    ) -> Result<std::result::Result<KeptImages, ImagesHeld>> {
        let (member, writing, roots) = (asked.member, stored.writing, &stored.retained.cut.live);
        let (judged, audit_failed) = match self.judged_roots(asked, stored).await? {
            Ok(judged) => judged,
            Err(held) => return Ok(Err(held)),
        };
        let reflected_at = kept.bounds.reflected_at();
        let unproven = unproven_objects(asked, reflected_at, audit_failed, stored, superseded)?;
        let open = self.open_upload(roots, unproven).await?;
        let Some(uploads) = NoOlderUploads::of(writing, &judged, open.is_some()) else {
            return Ok(Err(open.unwrap_or(ImagesHeld::Upload)));
        };
        if let Some(held) = self.keys_or_model_hold(asked, &stored.ancestors, kept).await? { return Ok(Err(held)); }
        Ok(Ok(KeptImages {
            through: images_w34_step::first_kept(kept.bounds.oldest()), oldest: oldest_version(&kept.bounds, &kept.own_versions), reflected_at,
            inventory: image_inventory(member, roots, stored_names(stored, superseded)),
            read: Some(ReadRoots::of(member, own_roots(member, roots), uploads)),
        }))
    }

    /// An erase of `member`'s lineage that took a learned model before the erase at `position` of `issuer` did, by its issuer and
    /// position, while `member` still stores the model. `image` is of a root that reflects the erase.
    ///
    /// A model holds values of the rows that trained it, and the later erase finds none to take. A fork that trained a model on an
    /// inherited row takes it with an erase of its own before it records that it knows the ancestor's erase
    /// (`WriterCore::apply_lineage_masks`), and it writes the entry first. So once a root is past that record the ledgers name
    /// every such model, and a fork that names none holds none.
    async fn stored_model(&self, member: Uuid, issuer: Uuid, position: u64, image: &DbHead) -> Result<Option<(Uuid, u64)>> {
        let turn = |database: Uuid, position: u64| {
            let id = *database.as_bytes();
            let ancestor = image.ancestors().iter().position(|ancestor| ancestor.database_id == id).map(|index| index as u64);
            let distance = step::lineage_distance(image.head().basis.database_id() == id, ancestor);
            image.erase_on_history(id, position).map(|mask| super::frame_bound::EraseTurn { mask: mask.0, distance, position })
        };
        let Some(this) = turn(issuer, position) else { return Ok(None) };
        let mut databases = self.ancestors(member).await?;
        databases.insert(member);
        for database in databases {
            for at in self.storage.purge_positions(database).await?.0 {
                if !turn(database, at).is_some_and(|other| super::frame_bound::takes_before(other, this)) { continue; }
                if self.owes_model(database, at, member).await? { return Ok(Some((database, at))); }
            }
        }
        Ok(None)
    }

    /// Whether the erase at `at` of `database` took a learned model and `member` still owes that erase its own state.
    async fn owes_model(&self, database: Uuid, at: u64, member: Uuid) -> Result<bool> {
        let Some((entry, evidence)) = self.reviewed(database, at).await? else { return Ok(false) };
        let models = rtdb_index::generation::router_models_table();
        if !entry.tables.iter().any(|(table, _)| *table == models) { return Ok(false); }
        if step::state_destroyed(evidence.frames_destroyed(member), evidence.images_retired(member)) { return Ok(false); }
        // A member born after that erase settled owes it nothing.
        let records = crate::settlement::ErasureRecords::new(
            self.storage.store().as_ref(), self.storage.domain_name(), database, self.storage.masking_marks(),
        );
        Ok(!records.purge_landed(at).await?)
    }

    /// Every database `member` descends from, whose erase jobs reach its files: those its newest root names and those the
    /// lineage manifests record, since a released database has no root and a root can omit a lost predecessor.
    pub(super) async fn ancestors(&self, member: Uuid) -> Result<BTreeSet<Uuid>> {
        // Each with whether a register here led to it. A root can also name a database of a lost region, which has no record here.
        let mut pending = vec![(member, false)];
        let chain = ErasePlan::over(&self.storage).member(member).await?.into_iter().flat_map(|member| member.chain);
        pending.extend(chain.map(|database| (database, false)));
        let mut seen = BTreeSet::new();
        while let Some((database, led_to)) = pending.pop() {
            if seen.insert((database, led_to)) {
                if step::closure_exceeds(seen.len(), rtdb_lineage::lineage::MAX_CLOSURE_MEMBERS) {
                    return Err(rtdb_lineage::lineage::reach_limit());
                }
                // A lost register is refused: an ancestor that nobody names would keep its erase unanswered here.
                let parent = rtdb_lineage::lineage::recorded_parent(self.storage.store().as_ref(), database, led_to).await?;
                pending.extend(parent.map(|parent| (parent, true)));
            }
        }
        Ok(seen.into_iter().map(|(database, _)| database).filter(|database| *database != member).collect())
    }

    /// Whether the collection removed `key`. An ended database loses the key of an object before the object, so then no copy of
    /// it opens. An object that only the store lost still has its key, and a copy in an old version of the bucket would open.
    async fn removal_settled(&self, key: &ObjectKey) -> Result<bool> {
        match self.storage.store().retirement_state(key).await {
            Ok(state) => Ok(state == rtdb_unit_store::retirement::RetirementState::Settled),
            // Nobody ever closed the name.
            Err(rtdb_blob::error::Error::MissingObject(_)) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    /// Whether `key` is a sealed unit whose publication keyring is confirmed retired in both regions, or that was removed.
    /// Fails closed (`Ok(false)`) for unsealed, corrupt, absent-keyring, live-keyring, or behind-recovery objects.
    async fn retired_sealed_object(&self, key: &ObjectKey) -> Result<bool> {
        if !rtdb_unit_store::unit_name::is_unit(key) {
            return Ok(false);
        }
        let seal = match self.storage.units().seal_of(key).await {
            Ok(seal) => seal,
            Err(rtdb_blob::error::Error::MissingObject(_)) => return self.removal_settled(key).await,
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

    /// The stored root objects of `database` that do not open, for an alert: an erase waits for a root that replaces each one.
    pub(super) async fn damaged_roots(&self, database: Uuid) -> BTreeSet<ObjectKey> {
        match durable_roots::root_images(self.storage.store().as_ref(), database).await {
            Ok(images) => images.into_iter()
                .filter_map(|(key, image)| image.is_err_and(|error| error.code != rtdb_blob::error::MISSING_OBJECT).then_some(key))
                .collect(),
            // The alert goes out either way.
            Err(error) => {
                tracing::warn!(%database, code = %error.code.name, "The root objects of a database an erase waits for could not be read");
                BTreeSet::new()
            }
        }
    }

    /// Raises the incident of state still held within the deadline margin, and answers the error the review fails with.
    /// Where a root is what holds it, the incident names who keeps that root ([`RootHolder`]).
    pub async fn raise_images_held(
        &self, issuer: Uuid, position: u64, database: Uuid, erase_by: Timestamp, held: ImagesHeld, code: Option<String>,
    ) -> Anomaly {
        let holders = match &held {
            ImagesHeld::Root | ImagesHeld::Turns { current: false } => match self.root_holders(database, issuer, position).await {
                Ok(holders) => holders,
                // The alert goes out either way.
                Err(error) => BTreeSet::from([RootHolder::Unread { code: error.code.name.to_owned() }]),
            },
            _ => BTreeSet::new(),
        };
        let damaged = self.damaged_roots(database).await;
        let incident = ErasureIncident::ImagesHeldLate { issuer, position, database, erase_by, held, holders, damaged, code };
        incident.raise(self.storage.incidents());
        ErasureIncident::failure(&[incident])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::coord::WriterEpoch;

    const DATABASE: Uuid = Uuid::from_u128(1);

    #[test]
    fn equal_cut_and_count_do_not_identify_a_restored_image() {
        let inventory = |digest| image_inventory(DATABASE, &[(DATABASE, 7, digest)].into(), BTreeSet::new());
        assert_ne!(inventory([1; 32]), inventory([2; 32]));
    }

    /// An imported database whose versions stand 100 above its log positions. The copies of its ended rows are searched by
    /// version, so the log position of its oldest root would pass over each of them.
    #[test]
    fn the_oldest_root_of_an_imported_member_is_named_by_its_version() {
        let own = BTreeMap::from([(5, Version(105)), (9, Version(109))]);
        let root = |own, through| Root { own, through, clean_from: Some(104) };
        assert_eq!(oldest_version(&Retained::of(&[root(true, 9), root(true, 5)]).unwrap(), &own), Some(Version(105)));
        assert_eq!(oldest_version(&Retained::of(&[root(false, 3)]).unwrap(), &BTreeMap::new()), None, "an inherited root is not its own");
    }

    fn claims(claimants: &[Claimant]) -> Vec<Claim> {
        let object = ObjectKey::new("catalog/ab/page").unwrap();
        claimants.iter().map(|&claimant| Claim::assumed(DATABASE, claimant, None, object.clone()).unwrap()).collect()
    }

    /// X08-2: the projection version tells a live writer's upload from before the erase from one after it.
    #[test]
    fn only_an_upload_projected_at_or_past_the_reflection_is_proven() {
        let judge = |claimants: &[Claimant]| clean(&claims(claimants), 20, DATABASE, 20, false);
        let writer = |projected| Claimant::WriterEpoch { epoch: WriterEpoch(3), projected: Version(projected), expires: 0 };
        assert!(!judge(&[writer(19)]));
        assert!(!judge(&[Claimant::WriterEpoch { epoch: WriterEpoch(0), projected: Version(21), expires: 0 }]));
        assert!(judge(&[writer(20)]));
        assert!(!judge(&[writer(0)]), "an upload that names no version proves nothing");
        assert!(judge(&[writer(19), writer(21)]), "one content has one name, so either projection proves it");
        assert!(!judge(&[Claimant::LogTail { position: 25, projected: Version(0) }]), "a fenced writer's record position says nothing of its content");
        assert!(!judge(&[writer(19), Claimant::LogTail { position: 25, projected: Version(0) }]));
        assert!(!judge(&[Claimant::LogTail { position: 25, projected: Version(19) }]), "a census snapshot projected before reflection still holds");
        assert!(judge(&[Claimant::LogTail { position: 25, projected: Version(20) }]), "a census snapshot projected at or past reflection proves its content");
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
        assert!(clean(&claims(&[Claimant::WriterEpoch { epoch: WriterEpoch(3), projected: Version(20), expires: 0 }]), 20, DATABASE, 20, true));
    }
}
