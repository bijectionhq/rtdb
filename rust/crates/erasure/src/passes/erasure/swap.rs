#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod swap_w50_step;

use rtdb_reclaim_ledger::deadline::RetirementClock;
use rtdb_value::error::public;
use rtdb_store::ObjectRead;
use std::{collections::{BTreeMap, BTreeSet}, convert::Infallible, ops::ControlFlow, num::NonZeroU64, sync::Arc};

use rtdb_catalog::proto::publication;
use rtdb_fold_persisted::catalog::{BoundedCatalog, CatalogFile, TableTries};
use rtdb_storage_encoding::{id::StatsSeed, object::ObjectName};
use rtdb_storage_encoding::value::Value;
use super::plan::{SourceCut, Visited};
use super::retractions::{Beside, IndexedVersions};
use rtdb_catalog::{CatalogTrie, NoSuccessors};
use crate::footprint::{PageKind, Reach, Site, footprint};
use rtdb_unit_contract::{key::ObjectKey, error::SUCCESSOR_MOVED};
use rtdb_unit_contract::writer_kind::WriterKind;
use rtdb_unit_store::{ending, publication::{LandedSwaps, UploadTag, claims::ClaimName}, unit_store::UnitStore};
use rtdb_unit_contract::page_view::{PageView, PatchPage};
use rtdb_keys::keyrings::{KeptRing, KeyringCommit, KeyringRegions, LeafPuncture, NonEmptySuccessors, ObjectChange, ObjectErasure, PageSuccessor, PublicationKeys, Successor};
use {
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp},
    rtdb_storage_encoding::id::TableRef,
    rtdb_domain::lapse::WitnessedUpper,
    rtdb_keys::names::KeyringId,
    rtdb_keys::names::UnitSeal,
};
use rtdb_effects::plan::{drive, lent};
use bijection_effects::Tick;
use rtdb_reclaim_ledger::deadline::{Deadline, Observation};
use rtdb_reclaim::{DeadlineVerdict, IncidentKind, NameEvidence, PuncturePlan, PunctureScope, RingClaims, RingKept, Witness, classify_deadline_incident, judge_deadline};
use rtdb_reclaim_ledger::collection::{CollectionRecords, LeaseScope};
use uuid::Uuid;

use super::{
    EraseOutcome, data_object, follows, sealed_object,
    audit::{ContentAudit, Read},
    fold::{Followers, fold_file},
    patch::{FileView, Patcher, PublishedDependencies, ReachedPages, WrittenPatch},
    plan::{ErasePlan, Erased, Member, PassCoverage, SegmentPages, SourceCuts, in_subtree},
    posting_wait::PostingWait,
};
use crate::{ErasureStorage, passes::collection::{DiscardClaims, DiscardedRings}};
use crate::progress::{EraseProgress, EraseProgressRecords};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod upload_discard_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod send_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod floor;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod hold;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod swap_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod swap_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod swap_w31_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod swap_w41_step;

pub(super) use floor::MOVED_REBUILDS;
use upload_discard_run::{Fate, fate};
use floor::SwapFloor;
use hold::{Hold, Pieces};
use swap_w29_step::Link;

#[derive(Default)]
struct CarriedFiles {
    artefacts: Vec<publication::DerivedFile>,
    index_backfills: Vec<publication::IndexBackfill>,
}

/// Derived from the final merged edits before the first send. A lost reply
/// cannot change which uploads this target could have made reachable.
struct RingSwap {
    edits: Vec<ObjectErasure>,
    dependencies: BTreeSet<ObjectKey>,
    retained_whole: BTreeSet<ObjectKey>,
    retained_pages: BTreeSet<(ObjectKey, u32)>,
}

impl RingSwap {
    fn new(edits: Vec<ObjectErasure>, written: &mut BTreeMap<ObjectKey, PublishedDependencies>) -> Result<Self> {
        let mut dependencies = BTreeSet::new();
        let mut retained_whole = BTreeSet::new();
        let mut retained_pages = BTreeSet::new();
        for edit in &edits {
            let Some(successors) = edit.change.successors() else { continue };
            for page in successors.iter() {
                let key = ObjectKey::new(&page.successor.patch)?;
                Self::retain_patch(&key, page.successor.page, written, &mut dependencies, &mut retained_whole, &mut retained_pages)?;
                dependencies.insert(key);
            }
        }
        Ok(Self { edits, dependencies, retained_whole, retained_pages })
    }

    fn retain_patch(
        key: &ObjectKey, page: u32, written: &mut BTreeMap<ObjectKey, PublishedDependencies>, dependencies: &mut BTreeSet<ObjectKey>,
        retained_whole: &mut BTreeSet<ObjectKey>, retained_pages: &mut BTreeSet<(ObjectKey, u32)>,
    ) -> Result<()> {
        use super::patch::PatchKind;
        if PatchKind::of(key.as_str())? == PatchKind::Metadata {
            let deps = written.remove(key).ok_or_else(|| super::corrupt("Missing written metadata patch"))?;
            dependencies.extend(deps.all_objects().cloned());
            retained_whole.extend(deps.whole);
            retained_pages.extend(deps.overlay_pages);
            retained_whole.insert(key.clone());
        } else {
            retained_pages.insert((key.clone(), page));
        }
        Ok(())
    }

    /// Publish metadata before removing sections on other rings, even when two rings
    /// each carry metadata and a section replaced by the other.
    fn ordered(
        by_ring: BTreeMap<KeyringId, Vec<ObjectErasure>>, after_metadata: &BTreeSet<ObjectKey>,
        mut written: BTreeMap<ObjectKey, PublishedDependencies>,
    ) -> Result<Vec<(KeyringId, Self)>> {
        let mut publish = Vec::new();
        let mut retire = Vec::new();
        for (ring, edits) in by_ring {
            let (now, later) = Self::partition_edits(edits, after_metadata)?;
            Self::queue(ring, now, &mut written, &mut publish)?;
            Self::queue(ring, later, &mut written, &mut retire)?;
        }
        if !written.is_empty() {
            return Err(super::corrupt("Unselected metadata patch in one swap"));
        }
        publish.extend(retire);
        Self::check_retained(&publish)?;
        Ok(publish)
    }

    fn queue(
        ring: KeyringId, edits: Vec<ObjectErasure>, written: &mut BTreeMap<ObjectKey, PublishedDependencies>, queue: &mut Vec<(KeyringId, Self)>,
    ) -> Result<()> {
        if !edits.is_empty() { queue.push((ring, Self::new(edits, written)?)); }
        Ok(())
    }

    fn partition_edits(
        edits: Vec<ObjectErasure>, after_metadata: &BTreeSet<ObjectKey>,
    ) -> Result<(Vec<ObjectErasure>, Vec<ObjectErasure>)> {
        let mut now = Vec::new();
        let mut later = Vec::new();
        for mut edit in edits {
            if after_metadata.contains(&edit.object) {
                // Merging a second role into a deferred object must not pull
                // its puncture forward or postpone the link needed by a peer.
                match &mut edit.change {
                    ObjectChange::Puncture(_) => {
                        later.push(edit);
                        continue;
                    }
                    ObjectChange::Successors { puncture, .. } => {
                        let removal = puncture.take().ok_or_else(|| super::corrupt("Missing deferred puncture"))?;
                        later.push(ObjectErasure::puncture(edit.object.clone(), edit.seal, removal));
                    }
                }
            }
            now.push(edit);
        }
        Ok((now, later))
    }

    fn check_retained(publish: &[(KeyringId, Self)]) -> Result<()> {
        let retained_whole: BTreeSet<_> = publish.iter().flat_map(|(_, swap)| &swap.retained_whole).collect();
        let retained_pages: BTreeSet<_> = publish.iter().flat_map(|(_, swap)| &swap.retained_pages).collect();
        if let Some(edit) = publish.iter().flat_map(|(_, swap)| &swap.edits).find(|edit| {
            Self::retained_conflict(edit, &retained_whole, &retained_pages)
        }) {
            return Err(super::corrupt(format!(
                "A replacement still names an object selected for puncture: object={} puncture={:?}",
                edit.object,
                edit.change.puncture(),
            )));
        }
        Ok(())
    }

    fn retained_conflict(edit: &ObjectErasure, whole: &BTreeSet<&ObjectKey>, retained: &BTreeSet<&(ObjectKey, u32)>) -> bool {
        let overlaps = match edit.change.puncture() {
            None => return false,
            Some(LeafPuncture::Whole) => retained.iter().any(|(object, _)| *object == edit.object),
            Some(LeafPuncture::Pages(pages)) => pages.iter().any(|&page| retained.contains(&(edit.object.clone(), page))),
        };
        swap_w50_step::conflicts(whole.contains(&edit.object), overlaps)
    }
}


/// Maximum send window. A closed generation may require longer claim retention (F13-6).
const ERASE_ATTEMPT_LEASE: std::time::Duration = std::time::Duration::from_secs(15 * 60);

/// The send window of an attempt that follows one whose lease was too short. Every pass meets the same slow file, so with the
/// short lease alone the erase would repeat without end. The price is that a disposal waits up to this long for the claims and
/// the swaps of an attempt that died. That ends by itself, and an operator sees both by name.
const LONG_ATTEMPT_LEASE: std::time::Duration = std::time::Duration::from_secs(4 * 60 * 60);

/// Admission margin only. An admitted write may still land until its generation is closed.
const SWAP_LEASE_MARGIN: std::time::Duration = std::time::Duration::from_secs(5 * 60);

/// How long a rewrite works under one end of its lease before it asks for a later one.
const RENEW_EVERY: std::time::Duration = std::time::Duration::from_secs(5 * 60);

/// One publication's patches and replacement metadata, written and its keyring published: the only source of a
/// [`Successor`] naming one, so a keyring swap that punctures what a patch replaces cannot be built before it is durable.
struct PublishedPatches {
    scope: [u8; 16],
    erase_position: u64,
}

impl PublishedPatches {
    async fn publish(keys: &PublicationKeys, scope: Uuid, erase_position: u64) -> Result<Self> {
        keys.publish().await?;
        Ok(Self { scope: *scope.as_bytes(), erase_position })
    }

    fn successor(&self, patch: &ObjectKey, page: u32) -> Successor {
        Successor { patch: patch.as_str().to_owned(), page, scope: self.scope, segment: self.erase_position }
    }
}

/// Where a pass records the keyrings an erase is about to puncture, before it swaps any of them.
pub(super) struct PunctureIntent<'a> {
    /// The erase job's marking store and its keyring, published here so the records stand even if the swap fails.
    pub(super) pass: [u8; 16],
    pub(super) marking: &'a UnitStore,
    pub(super) marks: &'a PublicationKeys,
    pub(super) domain: &'a str,
    pub(super) issuer: Uuid,
    pub(super) position: u64,
}

impl PunctureIntent<'_> {
    /// Stores the intent of one attempt over `rings`, and refuses where the erase ended ([`Self::erase_ended`]).
    /// [`send_run`] decides the order. After this the attempt may send, until `send_until`.
    async fn announce(&self, store: &UnitStore, send_until: NonZeroU64, rings: BTreeSet<KeyringId>) -> Result<()> {
        if rings.is_empty() { return Ok(()); }
        let rings = &rings;
        let port = |act| self.announce_act(store, send_until, rings, act);
        let Ok(end) = drive(send_run::begin(), port).await;
        end.map_err(|unfinished| self.announcement_error(unfinished))
    }

    async fn announce_act(
        &self, store: &UnitStore, send_until: NonZeroU64, rings: &BTreeSet<KeyringId>, act: send_run::Act,
    ) -> std::result::Result<send_run::Told<Anomaly>, Infallible> {
        use send_run::{Act, Told};
        let told = match act {
            Act::Announce => self.record(send_until, rings.clone()).await.map(|()| Told::Announced),
            Act::Ask => self.erase_ended(store).await.map(Told::Ended),
        };
        Ok::<_, Infallible>(told.unwrap_or_else(Told::Failed))
    }

    fn announcement_error(&self, unfinished: send_run::Unfinished<Anomaly>) -> Anomaly {
        use send_run::Unfinished;
        match unfinished {
            Unfinished::Failed(error) => error,
            Unfinished::Ended => Anomaly::from_code(crate::errors::ERASE_ISSUER_UNROOTED,
                format!("The erase of {} at {} is retired or its disposal ended it, so nothing is swapped for it any more", self.issuer, self.position)),
            Unfinished::Unsettled => super::corrupt("An answer of the swap's announcement belongs to another act"),
        }
    }

    /// Whether the disposal of the issuer ended its erases, or the ledger retired this one. A retired erase left nothing in a file
    /// that a relative reads, so an attempt that started before has nothing to swap. Neither is ever taken back.
    async fn erase_ended(&self, store: &UnitStore) -> Result<bool> {
        Ok(ending::is_closed(store, self.issuer, WriterKind::EraseJob.ended_by()).await?
            || rtdb_erase_ledger::retirement::is_retired(store, self.domain, self.issuer, self.position).await?)
    }

    /// The persisted send_until is the generation for closure and claim retention.
    /// Only Attempt::held admits a send, and no restart inherits that right.
    /// No retry may select a base until the entire target set is discoverable.
    /// A cancelled registration can add debt, but cannot leave an authorized partial set.
    async fn record(&self, send_until: NonZeroU64, rings: BTreeSet<KeyringId>) -> Result<()> {
        if rtdb_buggify::buggify!("erasure.swap.yield_before_intent", 150_000) {
            rtdb_effects::yield_now().await;
        }
        let intent = EraseProgress::SwapIntent {
            pass: self.pass, attempt: rtdb_effects::entropy::uuid_from(self.marking.keys().entropy().as_ref()).map_err(|_| rtdb_value::errors::entropy_failed())?, send_until, rings,
        };
        EraseProgressRecords::new(self.marking, self.domain).write(self.issuer, self.position, &intent).await?;
        self.marks.publish().await?;
        Ok(())
    }
}

/// One attempt's uploads, and whether the keyring-swap phase has handled per-ring settlement.
struct Attempt {
    uploads: UploadTag,
    /// A peer's higher closure floor can extend claim retention, never the time allowed to send.
    held: Hold<Deadline>,
    /// How long the attempt may take for one piece: every end that it asks for lies so far ahead.
    lease: std::time::Duration,
    /// When the rewrite asks for a later end. It only paces the renewals: keeper time judges every end.
    renew_at: Tick,
    /// The file or edit that the rewrite came to last, which it names if it took too long.
    at: Option<String>,
    /// Set once `erase` enters the keyring-swap loop, which settles landed, ambiguous, and unsent rings individually.
    swapped: bool,
}

enum SwapAttempt {
    Done(EraseOutcome),
    MarginSpent,
    /// Definite pre-commit refusal (`!sends.in_doubt()`) because a target ring's closed swap floor
    /// already covers this attempt's generation. Carry the maximum closed floor observed across target rings
    /// so the next attempt picks a generation strictly above it.
    Closed(ClosedSwap),
}

/// The attempts that a rebuild has spent, by why each had to be made again.
#[derive(Clone, Copy, Default)]
struct Retries {
    rebuilds: usize,
    closed_retries: usize,
    outlasted: bool,
}

impl Retries {
    fn extend_margin(&mut self, erased: &Erased<'_>, at: Option<&str>) -> Result<()> {
        if !swap_step::margin_spent_retries(self.outlasted) { return Err(outlasts_lease(erased.issuer, erased.position, at)); }
        self.outlasted = true;
        Ok(())
    }

    fn retry_closed(&mut self, floor: &mut SwapFloor, closed: ClosedSwap) -> Result<()> {
        floor.advance(closed, self.closed_retries)?;
        self.closed_retries = swap_step::charge_retry(self.closed_retries);
        Ok(())
    }

    fn retry_moved(&mut self, error: Anomaly) -> Result<()> {
        if !can_rebuild(&error, self.rebuilds) { return Err(error); }
        self.rebuilds = swap_step::charge_retry(self.rebuilds);
        Ok(())
    }
}

/// Keep the object and its observed floor together, including on exhaustion.
struct ClosedSwap {
    key: String,
    closed_through: u64,
}

impl ClosedSwap {
    fn observe(&mut self, closed_through: u64, key: impl FnOnce() -> String) {
        if swap_step::closed_swap_higher(closed_through, self.closed_through) {
            *self = Self { key: key(), closed_through };
        }
    }

    /// Probe the whole cohort before its first send and again on a raced closure.
    /// A failed probe supplies no floor. Each CAS still checks its own ring.
    async fn highest(
        units: &UnitStore, targets: &[(KeyringId, RingSwap)], generation: NonZeroU64,
    ) -> Option<Self> {
        let mut highest: Option<Self> = None;
        for (ring, swap) in targets {
            let Some(edit) = swap.edits.first() else { continue };
            let Ok(floor) = units.keys().swap_closed_through(*ring).await else { continue };
            if !swap_step::closed_floor_covers_generation(floor, generation.get()) { continue; }
            Self::include_floor(&mut highest, floor, &edit.object);
        }
        highest
    }

    fn include_floor(highest: &mut Option<Self>, floor: u64, object: &ObjectKey) {
        match highest {
            Some(closed) => closed.observe(floor, || object.to_string()),
            None => *highest = Some(Self { key: object.to_string(), closed_through: floor }),
        }
    }

    fn refusal(self) -> Anomaly {
        rtdb_unit_contract::error::Error::SwapGenerationClosed { key: self.key, closed_through: self.closed_through }.into()
    }
}

/// The longest true time for which a process can still hold a key that was retired: its lease and the last sleep of the timer
/// that clears it, on the slowest boot clock that a host may have.
fn key_lease_wait() -> std::time::Duration {
    use rtdb_domain::lapse::{HOST_SLOWEST_RATE_PPM, rate_inflated};
    use rtdb_keys::keyrings::{KEY_WATCH, L_KEY};
    rate_inflated(L_KEY.saturating_add(KEY_WATCH), HOST_SLOWEST_RATE_PPM)
}

impl SwapFloor {
    fn advance(&mut self, closed: ClosedSwap, retries: usize) -> Result<()> {
        if self.raise(closed.closed_through, retries) { Ok(()) } else { Err(closed.refusal()) }
    }
}

fn can_rebuild(moved: &Anomaly, rebuilds: usize) -> bool {
    swap_step::retry_moved(moved.has_detail(public::SUCCESSOR_MOVED), moved.prior_use_unknown(), rebuilds, MOVED_REBUILDS)
}

/// All discardable names have been closed against new uploads. Retirement
/// also requires that every name on this exact revision belongs to the discard, and that no other claim names the ring.
async fn retire_discarded(
    units: &UnitStore, ring: KeyringId, claims: &DiscardClaims<'_>, others: RingClaims,
) -> Result<()> {
    let Some(inventory) = units.keys().inventory(ring).await? else { return Ok(()) };
    let given_up = claims.objects_on(ring).map(|object| (object.to_string(), NameEvidence::GivenUp)).collect();
    match inventory.condemn(others, &given_up) {
        Ok(condemned) => Ok(condemned.retire().await?),
        Err(KeptRing { kept: RingKept::Unread(_), name: Some(name), .. }) => Err(rtdb_unit_contract::error::Error::ConflictingObject(name).into()),
        Err(kept) => Err(kept.refusal().into()),
    }
}

/// Shared by every retained root of one attempt.
struct PatchWalk<'a> {
    plan: ErasePlan<'a>,
    sources: SourceCuts,
    visited: Visited,
    routers: BTreeSet<[u8; 32]>,
    scope: PunctureScope,
    pages: SegmentPages<'a>,
    carried: BTreeMap<(ObjectKey, ObjectKey), CarriedFiles>,
}

#[derive(Default)]
struct SwapEdits {
    prior_publishers: BTreeSet<KeyringId>,
    after_metadata: BTreeSet<ObjectKey>,
    by_ring: BTreeMap<KeyringId, Vec<ObjectErasure>>,
    replacements: BTreeMap<ObjectKey, PublishedDependencies>,
    edits: BTreeMap<ObjectKey, ObjectErasure>,
    leaves: BTreeMap<(ObjectKey, u32), (SourceCut, Vec<Value>, [u8; 32], PatchPage)>,
    seen_metadata: BTreeMap<ObjectKey, SourceCut>,
    outcome: EraseOutcome,
}

struct PatchBatch<'a> {
    lease: &'a mut Attempt,
    work: SwapEdits,
}

struct MemberPatches<'a> {
    member: &'a Member,
    sealing: Arc<UnitStore>,
    seed: StatsSeed,
    follows: Vec<[u8; 16]>,
    written: Vec<WrittenPatch>,
}

type Originals<'a> = BTreeMap<ObjectName, &'a Arc<publication::File>>;

pub(super) struct EraseSwap<'a> {
    storage: &'a ErasureStorage,
    time: &'a std::sync::Arc<dyn rtdb_log::RtdbLog>,
    /// The lowest swap generation this job may still use: one above the highest closed floor any target keyring
    /// refused under ([`rtdb_unit_contract::error::Error::SwapGenerationClosed`]). A floor only rises, so it holds for every later
    /// erase of the job: a consecutive erase starts above it instead of spending a refused attempt to learn it again.
    above_closed: SwapFloor,
}

impl<'a> EraseSwap<'a> {
    pub(super) fn over(storage: &'a ErasureStorage, time: &'a std::sync::Arc<dyn rtdb_log::RtdbLog>) -> Self {
        Self { storage, time, above_closed: SwapFloor::default() }
    }

    async fn open_attempt(&self, erased: &Erased<'_>, outlasted: bool) -> Result<Attempt> {
        let now = self.time.observe().await?;
        let lease_secs = swap_step::lease_duration_select(outlasted, ERASE_ATTEMPT_LEASE.as_secs(), LONG_ATTEMPT_LEASE.as_secs());
        let lease = std::time::Duration::from_secs(lease_secs);
        let lease_duration = if rtdb_buggify::buggify!("erasure.swap.tight_lease_margin", 150_000) {
            let tight_secs = SWAP_LEASE_MARGIN.as_secs() + 30;
            std::time::Duration::from_secs(swap_step::tight_lease_clamp(tight_secs, lease_secs))
        } else {
            lease
        };
        let renew_at = self.storage.options().monotonic.now().saturating_add(RENEW_EVERY);
        let (send_deadline, lease_until) = self.lease_from(now, lease_duration)?;
        let uploads = UploadTag::erase_job_leased(Arc::clone(self.storage.store()), erased.issuer, erased.position, lease_until);
        Ok(Attempt { uploads, held: Hold::taken(send_deadline), lease, renew_at, at: None, swapped: false })
    }

    async fn maybe_discard_attempt(&self, erased: &Erased<'_>, done: &Result<SwapAttempt>, attempt: &Attempt) {
        let is_done = matches!(done, Ok(SwapAttempt::Done(_)));
        if swap_step::failed_attempt_discards(is_done, attempt.swapped)
            && let Err(error) = self.discard(erased.issuer, &attempt.uploads).await
        {
            // The claims that remain keep the uploads for collection, and hold the receipts they could falsify.
            tracing::warn!(issuer = %erased.issuer, position = erased.position, code = error.code.name,
                "Could not discard the uploads of a failed erase attempt");
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn rebuild(
        &mut self, erased: &Erased<'_>, wait: &PostingWait<'_>, family: &BTreeSet<Uuid>, writer_epoch: u64, members: &[Member], covered: &PassCoverage,
        erase_by: Timestamp, content: &mut ContentAudit<'_>, intent: &PunctureIntent<'_>,
    ) -> Result<EraseOutcome> {
        let mut retries = Retries::default();
        Ok(loop {
            match self.run_attempt(erased, wait, family, writer_epoch, members, covered, erase_by, content, intent, retries).await? {
                ControlFlow::Break(outcome) => break outcome,
                ControlFlow::Continue(spent) => retries = spent,
            }
            content.after_swap(self.storage);
        })
    }

    async fn run_attempt(
        &mut self, erased: &Erased<'_>, wait: &PostingWait<'_>, family: &BTreeSet<Uuid>, writer_epoch: u64, members: &[Member], covered: &PassCoverage,
        erase_by: Timestamp, content: &mut ContentAudit<'_>, intent: &PunctureIntent<'_>, retries: Retries,
    ) -> Result<ControlFlow<EraseOutcome, Retries>> {
        let mut attempt = self.open_attempt(erased, retries.outlasted).await?;
        let done = self.erase(erased, wait, family, writer_epoch, members, covered, erase_by, content, intent, &mut attempt).await;
        self.maybe_discard_attempt(erased, &done, &attempt).await;
        self.after_attempt(erased, attempt.at.as_deref(), done, retries)
    }

    /// The outcome of the attempt that came to the piece `at`, or the retries spent where another attempt follows it.
    fn after_attempt(
        &mut self, erased: &Erased<'_>, at: Option<&str>, done: Result<SwapAttempt>, retries: Retries,
    ) -> Result<ControlFlow<EraseOutcome, Retries>> {
        let mut spent = retries;
        match done {
            Ok(SwapAttempt::Done(outcome)) => return Ok(ControlFlow::Break(outcome)),
            Ok(SwapAttempt::MarginSpent) => spent.extend_margin(erased, at)?,
            Ok(SwapAttempt::Closed(closed)) => spent.retry_closed(&mut self.above_closed, closed)?,
            Err(error) => spent.retry_moved(error)?,
        }
        Ok(ControlFlow::Continue(spent))
    }

    /// The time to send in, and the end of the claims for it, `duration` after `now`.
    fn lease_from(&self, now: Observation, duration: std::time::Duration) -> Result<(Deadline, u64)> {
        let send_deadline = Deadline::after(now, duration)?;
        let natural_lease = swap_step::natural_lease_positive(send_deadline.as_micros())
            .ok_or_else(|| Anomaly::from_code(rtdb_log::errors::LOG_UNAVAILABLE, "Invalid erase lease deadline"))?;
        Ok((send_deadline, self.above_closed.lease(natural_lease)))
    }

    /// Called for each file and edit that [`Pieces`] hands out, `piece`. Every [`RENEW_EVERY`] it moves the end of the attempt
    /// ([`Hold`]). `false`: the former end passed first, so the attempt is spent. Never called after the intent is announced,
    /// because that names the end that the attempt had then. An upload that is still open gets a claim to the new end like any
    /// other, because it is entered in its lease before its first claim is written.
    ///
    /// An error ends the attempt. Some claims may then have the new end and others not, and no single end judges them.
    async fn moves_on(&self, attempt: &mut Attempt, piece: &(dyn std::fmt::Debug + Sync)) -> Result<bool> {
        let asked = self.storage.options().monotonic.now();
        if asked < attempt.renew_at {
            attempt.at = Some(format!("{piece:?}"));
            return Ok(true);
        }
        let (send_deadline, lease_until) = self.lease_from(self.time.observe().await?, attempt.lease)?;
        // Under a floor far ahead the claims already end late enough, and only the time to send moves.
        if attempt.uploads.lease_expires() < lease_until { attempt.uploads.renew(lease_until).await?; }
        let claimed = self.time.observe().await?;
        let former_ahead = rtdb_domain::lapse::before(attempt.held.until().as_timestamp(), WitnessedUpper::from_widened(claimed.upper()));
        attempt.renew_at = asked.saturating_add(RENEW_EVERY);
        // Where the end passed, `at` still names the piece before this one, which took the time.
        if !attempt.held.move_to(send_deadline, former_ahead) { return Ok(false); }
        attempt.at = Some(format!("{piece:?}"));
        Ok(true)
    }

    async fn record_unbounded_key_lease(&self, issuer: Uuid) -> Result<()> {
        CollectionRecords::new(self.storage.store().as_ref())
            .witness_retirement(issuer, &[LeaseScope::Unbounded], self.time).await
    }

    async fn require_publisher(&self, ring: KeyringId) -> Result<()> {
        let settled = self.require_ring_settled(ring, true).await?;
        if !swap_step::publisher_ring_admitted(settled == KeyringRegions::Retired) {
            return Err(super::corrupt("A retired keyring cannot confirm a metadata publisher"));
        }
        Ok(())
    }

    async fn require_ring_settled(&self, ring: KeyringId, allow_live: bool) -> Result<KeyringRegions> {
        let tag = Self::region_tag(self.storage.units().keys().settle(ring).await?);
        let key = || format!("keyring {}", rtdb_reclaim_ledger::collection::hex(&ring.keyring));
        match swap_step::ring_settled_outcome(tag, allow_live) {
            swap_step::RingSettledVerdict::OkRetired => Ok(KeyringRegions::Retired),
            swap_step::RingSettledVerdict::OkLive => Ok(KeyringRegions::Live),
            swap_step::RingSettledVerdict::KeyMissing => Err(rtdb_unit_contract::error::Error::UnitKeyMissing { key: key() }.into()),
            swap_step::RingSettledVerdict::HomeBusy => Err(Self::unsettled_region(key())),
            // Decided: the keyring is live, so its retirement lost to a concurrent write and the discard is retried.
            swap_step::RingSettledVerdict::HomeConflict => Err(rtdb_unit_contract::error::Error::KeyHomeConflict { key: key() }.into()),
        }
    }

    fn unsettled_region(key: String) -> Anomaly {
        rtdb_unit_contract::error::Error::KeyHomeBusy {
            key,
            message: "The recovery region has not settled the erase keyring revision".into(),
        }.into()
    }

    fn region_tag(regions: KeyringRegions) -> swap_step::KeyringRegionTag {
        match regions {
            KeyringRegions::Retired => swap_step::KeyringRegionTag::Retired,
            KeyringRegions::Live => swap_step::KeyringRegionTag::Live,
            KeyringRegions::Absent => swap_step::KeyringRegionTag::Absent,
            KeyringRegions::Behind => swap_step::KeyringRegionTag::Behind,
        }
    }

    /// Destroys the uploads of an attempt no keyring names. A later attempt writes its own, so these would only hold the
    /// receipt of every erase whose rows they can contain. The attempt's keyrings cover nothing else, so their `L_KEY`
    /// lease deadline is recorded before retirement (`F13-Q13`), retired and settled across both regions, and refreshed
    /// monotonically before objects and claims leave: whatever copy remains no longer opens.
    async fn discard(&self, issuer: Uuid, uploads: &UploadTag) -> Result<()> {
        self.discard_claims(issuer, uploads, uploads.claimed()?, &BTreeSet::new()).await
    }

    fn bucket_claim(
        claim: &ClaimName, live: &BTreeSet<KeyringId>, rings: &mut Vec<KeyringId>,
        shared: &mut Vec<(KeyringId, ObjectKey)>, unsealed: &mut Vec<ObjectKey>,
    ) {
        let ring_is_live = claim.ring.is_some_and(|ring| live.contains(&ring));
        match (swap_step::discard_claim_bucket(claim.ring.is_some(), ring_is_live), claim.ring) {
            (swap_step::DiscardClaimBucket::RetireRing, Some(ring)) => {
                if rings.last() != Some(&ring) { rings.push(ring); }
            }
            (swap_step::DiscardClaimBucket::PunctureShared, Some(ring)) => shared.push((ring, claim.object.clone())),
            (swap_step::DiscardClaimBucket::UnsealedObject, _) | (_, None) => unsealed.push(claim.object.clone()),
        }
    }

    fn partition_discard_claims(
        claims: &DiscardClaims<'_>, live: &BTreeSet<KeyringId>,
    ) -> (Vec<KeyringId>, Vec<(KeyringId, ObjectKey)>, Vec<ObjectKey>) {
        let (mut rings, mut shared, mut unsealed) = (Vec::new(), Vec::new(), Vec::new());
        for claim in claims.uploads() {
            Self::bucket_claim(claim, live, &mut rings, &mut shared, &mut unsealed);
        }
        // The plan pops each ring and then each shared upload in ascending order.
        rings.reverse();
        shared.reverse();
        (rings, shared, unsealed)
    }

    /// Destroys the uploads of `claims` and releases those claims. [`upload_discard_run`] decides each step. A keyring of `live` also
    /// seals uploads that stay, so it is not retired, and the uploads that it seals are punctured one by one.
    async fn discard_claims(
        &self, issuer: Uuid, uploads: &UploadTag, claims: Vec<ClaimName>, live: &BTreeSet<KeyringId>,
    ) -> Result<()> {
        if claims.is_empty() { return Ok(()); }
        let claims = &DiscardClaims::of(&claims);
        let (rings, shared, unsealed) = Self::partition_discard_claims(claims, live);
        let port = |(act, mut reserved): (_, Option<DiscardedRings>)| async move {
            let told = self.discard_act(issuer, uploads, claims, &mut reserved, act).await.unwrap_or_else(upload_discard_run::Told::Failed);
            Ok::<_, Infallible>((told, reserved))
        };
        let Ok((end, _)) = drive(lent(upload_discard_run::begin(rings, shared, unsealed), None), port).await;
        end.map_err(Self::discard_error)
    }

    fn discard_error(unfinished: upload_discard_run::Unfinished<Anomaly>) -> Anomaly {
        match unfinished {
            upload_discard_run::Unfinished::Failed(error) => error,
            upload_discard_run::Unfinished::Mismatch => super::corrupt("An answer of the discard belongs to another act"),
        }
    }

    async fn puncture_claim(&self, ring: KeyringId, object: &ObjectKey, seal: UnitSeal) -> Result<()> {
        if seal.ring() != ring { return Err(super::corrupt("Discard claim names a different physical ring")); }
        self.storage.units().keys().puncture_object(object, seal).await?;
        Ok(())
    }

    async fn discard_act_puncture(
        &self, ring: KeyringId, object: ObjectKey,
    ) -> Result<upload_discard_run::Told<ObjectKey, Anomaly>> {
        use upload_discard_run::Told;
        match self.storage.units().seal_of(&object).await {
            Ok(seal) => {
                self.puncture_claim(ring, &object, seal).await?;
                self.require_ring_settled(ring, true).await?;
                Ok(Told::Punctured(object))
            }
            Err(rtdb_unit_contract::error::Error::KeyPunctured { .. }) => {
                self.require_ring_settled(ring, true).await?;
                Ok(Told::Punctured(object))
            }
            // A missing object sharing a still-live upload keyring keeps its claim until
            // either it lands and is punctured or the keyring retires (X08-3).
            Err(rtdb_unit_contract::error::Error::MissingObject(_)) => Ok(Told::Missing),
            Err(error) => Err(error.into()),
        }
    }

    async fn retire_claims(
        &self, ring: KeyringId, reserved: Option<&DiscardedRings>, claims: &DiscardClaims<'_>,
    ) -> Result<upload_discard_run::Told<ObjectKey, Anomaly>> {
        let others = reserved.ok_or_else(|| super::corrupt("A discard retires a keyring without a reservation"))?
            .claims_on(ring).ok_or_else(|| super::corrupt("The discard did not reserve this keyring"))?;
        retire_discarded(self.storage.units(), ring, claims, others).await?;
        self.require_ring_settled(ring, false).await?;
        Ok(upload_discard_run::Told::Retired(claims.objects_on(ring).cloned().collect()))
    }

    async fn reserve_claims(
        &self, issuer: Uuid, claims: &DiscardClaims<'_>, reserved: &mut Option<DiscardedRings>,
    ) -> Result<upload_discard_run::Told<ObjectKey, Anomaly>> {
        *reserved = Some(crate::Reclamation::over(self.storage, self.time.clone()).reserve_swap_discard(issuer, claims).await?);
        Ok(upload_discard_run::Told::Reserved)
    }

    /// Carries out one act of [`upload_discard_run`] on `claims`. `reserved` holds what the reservation said of their keyrings. An error
    /// says nothing of whether a write landed.
    async fn discard_act(
        &self, issuer: Uuid, uploads: &UploadTag, claims: &DiscardClaims<'_>, reserved: &mut Option<DiscardedRings>,
        act: upload_discard_run::Act<KeyringId, (KeyringId, ObjectKey), ObjectKey>,
    ) -> Result<upload_discard_run::Told<ObjectKey, Anomaly>> {
        use upload_discard_run::{Act, Told};
        match act {
            Act::Reserve => self.reserve_claims(issuer, claims, reserved).await,
            Act::Lease | Act::LeaseAgain => self.record_unbounded_key_lease(issuer).await.map(|()| Told::Leased),
            Act::Retire(ring) => self.retire_claims(ring, reserved.as_ref(), claims).await,
            Act::Puncture((ring, object)) => self.discard_act_puncture(ring, object).await,
            Act::Remove(objects) => self.retire_uploads(uploads, objects).await.map(|()| Told::Removed),
        }
    }

    /// Deletes `objects` and then releases this attempt's claims on them, and on no other object: a claim that the attempt
    /// took after the caller chose `objects` stays.
    async fn retire_uploads(&self, uploads: &UploadTag, mut objects: Vec<ObjectKey>) -> Result<()> {
        objects.sort_unstable();
        objects.dedup();
        let mut gone = Vec::with_capacity(objects.len());
        for object in objects {
            gone.push(self.storage.object_retirement().retire(self.storage.store().as_ref(), &object).await?);
        }
        uploads.release_retired(&gone).await
    }

    /// Settles upload claims per target ring when a multi-ring swap stops partway:
    /// - rings confirmed landed release their claims immediately (preserving live patches);
    /// - rings still ambiguous retain their bounded-lease claims for later reconciliation;
    /// - uploads belonging solely to moved or unsent rings are punctured/retired, lease-recorded, deleted, and released.
    async fn settle_partial_swap(
        &self,
        issuer: Uuid,
        position: u64,
        uploads: &UploadTag,
        landed: &LandedSwaps,
        ambiguous_objects: &BTreeSet<ObjectKey>,
    ) {
        if let Err(error) = self.try_settle_partial_swap(issuer, uploads, landed, ambiguous_objects).await {
            tracing::warn!(%issuer, position, code = error.code.name,
                "Could not finish partial erase swap cleanup; bounded-lease claims remain for collection");
        }
    }

    async fn try_settle_partial_swap(
        &self,
        issuer: Uuid,
        uploads: &UploadTag,
        landed: &LandedSwaps,
        ambiguous_objects: &BTreeSet<ObjectKey>,
    ) -> Result<()> {
        let landed_objects = landed.objects();
        let (discardable, kept): (Vec<_>, Vec<_>) = uploads.claimed()?.into_iter().partition(|claim| {
            fate(landed_objects.contains(&claim.object), ambiguous_objects.contains(&claim.object)) == Fate::Discarded
        });
        if !landed_objects.is_empty() {
            // A shared dependency keeps its claim until the ambiguous target is reconciled.
            uploads.release_landed(landed, ambiguous_objects).await?;
        }
        let live = kept.iter().filter_map(|claim| claim.ring).collect();
        self.discard_claims(issuer, uploads, discardable, &live).await
    }

    /// One erase of `issuer`'s, admitted at `subjects.t_e`, across the issuer and every descendant of it in `members`
    /// that `covered` finds due. The pending roots of a due member are rewritten with the others it retains.
    ///
    /// Each data view's exact lookup is reused across members, and each physical page leaf is re-encoded once.
    /// The metadata and sections of each view still need their own reach test even if another root shares its data.
    #[allow(clippy::too_many_arguments)]
    async fn erase(
        &mut self, erased: &Erased<'_>, wait: &PostingWait<'_>, family: &BTreeSet<Uuid>, _writer_epoch: u64, members: &[Member], covered: &PassCoverage,
        _erase_by: Timestamp, content: &mut ContentAudit<'_>, intent: &PunctureIntent<'_>, attempt: &mut Attempt,
    ) -> Result<SwapAttempt> {
        let (subtree, due, outcome) = Self::due_members(family, members, covered);
        if due.is_empty() { return Ok(SwapAttempt::Done(outcome)); }
        let mut work = SwapEdits { outcome, ..SwapEdits::default() };
        let Some(walk) = self.prepare_walk(erased, family, members, &subtree, &due, attempt, &mut work).await? else {
            return Ok(SwapAttempt::MarginSpent);
        };
        let mut batch = PatchBatch { lease: attempt, work };
        if !self.patch_due(erased, &mut batch, due, &walk, content).await? { return Ok(SwapAttempt::MarginSpent); }
        self.send_edits(erased, wait, intent, batch.lease, batch.work).await
    }

    async fn patch_due(
        &self, erased: &Erased<'_>, batch: &mut PatchBatch<'_>, due: Vec<&Member>, walk: &PatchWalk<'_>, content: &mut ContentAudit<'_>,
    ) -> Result<bool> {
        for member in due {
            if !self.patch_member(erased, member, walk, batch, content).await? { return Ok(false); }
        }
        Ok(true)
    }

    fn due_members<'m>(
        family: &BTreeSet<Uuid>, members: &'m [Member], covered: &PassCoverage,
    ) -> (BTreeSet<Uuid>, Vec<&'m Member>, EraseOutcome) {
        let subtree: BTreeSet<Uuid> = members.iter().filter(|member| in_subtree(family, member)).map(|member| member.database).collect();
        let due: Vec<&Member> = members.iter()
            .filter(|member| subtree.contains(&member.database))
            .filter(|member| covered.due(member))
            .collect();
        let outcome = EraseOutcome { reached: due.iter().map(|member| member.database).collect(), ..EraseOutcome::default() };
        (subtree, due, outcome)
    }

    async fn prepare_walk<'w>(
        &self, erased: &Erased<'w>, family: &BTreeSet<Uuid>, members: &[Member], subtree: &BTreeSet<Uuid>, due: &[&Member],
        attempt: &mut Attempt, work: &mut SwapEdits,
    ) -> Result<Option<PatchWalk<'w>>> where 'a: 'w {
        let plan = ErasePlan::over(self.storage);
        let (issuer, subjects) = (erased.issuer, erased.subjects);
        let reading: Vec<&Member> = members.iter().filter(|member| subtree.contains(&member.database)).collect();
        let sources = SourceCuts::read(self.storage.store().as_ref(), issuer, members).await?
            .ordering(self.storage, issuer, erased.position, members, family)?;
        let visited = erased.tables(&plan, &reading).await?;
        let tables = &visited.tables;
        if !self.fold_chains(issuer, due, members, tables, attempt).await? { return Ok(None); }
        let routers = super::plan::retired_router_sections(subjects);
        let scope = plan.outside_reach(issuer, members, subtree, tables).await?;
        let pages = SegmentPages::new(self.storage, erased.subjects, erased.closed_units);
        self.erase_sketch_pages(erased, &reading, &scope, &mut work.by_ring, &mut work.outcome).await?;
        let carried = self.carried(&reading, tables).await?;
        let walk = PatchWalk { plan, sources, visited, routers, scope, pages, carried };
        Ok(Some(walk))
    }

    async fn patch_member(
        &self, erased: &Erased<'_>, member: &Member, walk: &PatchWalk<'_>, batch: &mut PatchBatch<'_>,
        content: &mut ContentAudit<'_>,
    ) -> Result<bool> {
        let (keys, mut patches) = self.begin_patches(member, batch.lease).await?;
        for catalog in &walk.plan.retained_catalogs(member).await? {
            for table in &walk.visited.tables {
                if !self.patch_table(erased, catalog, table, walk, batch, &mut patches, content).await? {
                    return Ok(false);
                }
            }
        }
        self.publish_member(erased, &keys, &walk.scope, patches.written, batch).await
    }

    async fn begin_patches<'m>(&self, member: &'m Member, attempt: &Attempt) -> Result<(Arc<PublicationKeys>, MemberPatches<'m>)> {
        let lineage = self.storage.open_head(&member.catalog)?.map(|meta| meta.lineage_id())
            .ok_or_else(|| Anomaly::from_code(crate::errors::ERASE_JOB, "A root records no fold metadata"))?;
        let keys = Arc::new(PublicationKeys::new(Arc::clone(self.storage.units().keys()), lineage));
        let sealing = self.storage.units().sealing(Arc::clone(&keys), attempt.uploads.clone());
        let seed = self.storage.lineage_keys(member.database).await?.stats_seed();
        let follows = follows(member.database, &member.chain);
        let patches = MemberPatches { member, sealing, seed, follows, written: Vec::new() };
        Ok((keys, patches))
    }

    async fn patch_table(
        &self, erased: &Erased<'_>, catalog: &BoundedCatalog, table: &TableRef, walk: &PatchWalk<'_>,
        batch: &mut PatchBatch<'_>, patches: &mut MemberPatches<'_>, content: &mut ContentAudit<'_>,
    ) -> Result<bool> {
        let (pages, sources, unnamed) = (&walk.pages, &walk.sources, &walk.visited.unnamed);
        let Some(slug) = catalog.table_catalog().entry(table).map(|entry| entry.slug.clone()) else { return Ok(true) };
        let tries = catalog.erasure_tries(table).await?;
        let mut retracted = pages.view_versions(table, &slug, &tries, sources, unnamed).await?;
        let originals = catalog.with_successors(Arc::new(NoSuccessors)).erasure_tries(table).await?;
        let stored: BTreeMap<_, _> = originals.files().iter().map(|file| (file.meta.object.name, &file.descriptor)).collect();
        if !self.patch_originals(erased.issuer, &originals, &walk.scope, batch).await? { return Ok(false); }
        let retracted = retracted.indexed(&self.storage.options().memory)?;
        self.patch_pieces(erased, catalog, table, &slug, &tries, &stored, &retracted, walk, batch, patches, content).await
    }

    async fn patch_pieces(
        &self, erased: &Erased<'_>, catalog: &BoundedCatalog, table: &TableRef, slug: &rtdb_format_keys::table_keys::TableSlug,
        tries: &TableTries, stored: &Originals<'_>, retracted: &IndexedVersions<'_>, walk: &PatchWalk<'_>, batch: &mut PatchBatch<'_>,
        patches: &mut MemberPatches<'_>, content: &mut ContentAudit<'_>,
    ) -> Result<bool> {
        let mut pieces = Pieces::of(tries.files().iter().collect());
        while let Some(file) = pieces.next(&mut batch.lease.held) {
            if !self.moves_on(batch.lease, &file.meta.object.name).await? { return Ok(false); }
            self.patch_retained(erased, catalog, table, slug, file, stored, retracted, walk, &mut batch.work, patches, content).await?;
        }
        Ok(true)
    }

    async fn patch_originals(
        &self, issuer: Uuid, originals: &TableTries, scope: &PunctureScope, batch: &mut PatchBatch<'_>,
    ) -> Result<bool> {
        let mut pieces = Pieces::of(originals.files().iter().collect());
        while let Some(original) = pieces.next(&mut batch.lease.held) {
            if !self.moves_on(batch.lease, &original.meta.object.name).await? { return Ok(false); }
            self.retire_replaced(issuer, original, scope, &mut batch.work).await?;
        }
        Ok(true)
    }

    async fn retire_replaced(&self, issuer: Uuid, original: &CatalogFile, scope: &PunctureScope, work: &mut SwapEdits) -> Result<()> {
        let prior = super::audit::ErasureAudit::over(self.storage).replaced_by(issuer, &original.descriptor).await?;
        for object in prior.objects {
            if self.retire_original(scope, object, &mut work.edits).await? {
                work.prior_publishers.extend(&prior.publishers);
            }
        }
        Ok(())
    }

    async fn retire_original(&self, scope: &PunctureScope, object: ObjectKey, edits: &mut BTreeMap<ObjectKey, ObjectErasure>) -> Result<bool> {
        if let Some(result) = swap_step::original_known(scope.may_puncture(&object), edits.contains_key(&object)) {
            return Ok(result);
        }
        if !self.still_readable(&object).await? { return Ok(false); }
        let seal = self.storage.units().seal_of(&object).await?;
        add_edit(edits, object, seal, ObjectChange::Puncture(LeafPuncture::Whole))?;
        Ok(true)
    }

    async fn still_readable(&self, object: &ObjectKey) -> Result<bool> {
        match self.storage.store().read_object(object, ObjectRead::Range(0..1)).await {
            Ok(_) => Ok(true),
            Err(rtdb_unit_contract::error::Error::KeyPunctured { .. }) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    async fn retire_hidden(
        &self, erased: &Erased<'_>, file: &CatalogFile, table: &TableRef, stored: &Originals<'_>, scope: &PunctureScope,
        edits: &mut BTreeMap<ObjectKey, ObjectErasure>,
    ) -> Result<()> {
        let descriptor = &file.descriptor;
        if let Some(original) = stored.get(&file.meta.object.name) {
            for (object, seal) in erased.hidden_artefacts(table, original, descriptor)? {
                if scope.may_puncture(&object) && self.still_readable(&object).await? {
                    add_edit(edits, object, seal, ObjectChange::Puncture(LeafPuncture::Whole))?;
                }
            }
        }
        Ok(())
    }

    async fn patch_retained(
        &self, erased: &Erased<'_>, catalog: &BoundedCatalog, table: &TableRef, slug: &rtdb_format_keys::table_keys::TableSlug,
        file: &CatalogFile, stored: &Originals<'_>, retracted: &IndexedVersions<'_>, walk: &PatchWalk<'_>, work: &mut SwapEdits,
        patches: &mut MemberPatches<'_>, content: &mut ContentAudit<'_>,
    ) -> Result<()> {
        self.retire_hidden(erased, file, table, stored, &walk.scope, &mut work.edits).await?;
        let descriptor = &file.descriptor;
        let Some((original, seal, sealed_pages)) = data_object(descriptor, self.storage.incidents())? else { return Ok(()) };
        let source = walk.sources.bind(file.source_catalog)?;
        let retracted = retracted.beside(walk.visited.unseen.of(table, file.meta.object.name));
        let trie = CatalogTrie::published(descriptor)?;
        let (view, metadata) = (trie.data_key(), trie.metadata_key());
        if Self::already_seen(&work.seen_metadata, &metadata, source)? { return Ok(()); }
        self.patch_view(erased, catalog, table, slug, file, stored, &retracted, walk, work, patches, content,
            original, seal, sealed_pages, source, trie, view, metadata).await
    }

    fn already_seen(seen_metadata: &BTreeMap<ObjectKey, SourceCut>, metadata: &ObjectKey, source: SourceCut) -> Result<bool> {
        if let Some(previous) = seen_metadata.get(metadata) {
            if *previous != source { return Err(super::corrupt("A shared file has conflicting source cuts")); }
            return Ok(true);
        }
        Ok(false)
    }

    async fn patch_view(
        &self, erased: &Erased<'_>, catalog: &BoundedCatalog, table: &TableRef, slug: &rtdb_format_keys::table_keys::TableSlug,
        file: &CatalogFile, stored: &Originals<'_>, retracted: &Beside<'_>, walk: &PatchWalk<'_>, work: &mut SwapEdits,
        patches: &mut MemberPatches<'_>, content: &mut ContentAudit<'_>, original: ObjectKey, seal: UnitSeal, sealed_pages: u32,
        source: SourceCut, trie: CatalogTrie, view: ObjectKey, metadata: ObjectKey,
    ) -> Result<()> {
        let (pages, routers, descriptor) = (&walk.pages, &walk.routers, &file.descriptor);
        let index = pages.at(catalog, source);
        let subjects = source.subjects(erased.subjects);
        let routed = super::plan::routes_retired(descriptor, routers);
        let descriptor = Self::carried_descriptor(descriptor, &walk.carried, &view, &metadata);
        let descriptor = &descriptor;
        let with_held = Self::extend_subjects(walk, table, slug, descriptor, &trie, source, file, &subjects).await?;
        let file_subjects = match &with_held { Some(held) => held, None => &*subjects };
        let reached = footprint(&Site::File { table, file: descriptor }, file_subjects, &index).await?;
        let data = reached.iter().find(|object| object.kind == PageKind::Data);
        let overlay = Self::overlay_pages(&view)?;
        self.repair_overlay(erased.issuer, file, stored, patches, &walk.scope, work, &original, seal, sealed_pages, &metadata, &overlay).await?;
        if self.clean_view(erased, descriptor, &reached, data.is_none(), routed, retracted, table, source, file_subjects, content).await? {
            return Ok(());
        }
        work.seen_metadata.insert(metadata.clone(), source);
        self.write_patch(erased, table, descriptor, &trie, &view, &metadata, original, seal, sealed_pages, &overlay,
            data.map(|object| &object.reach), source, file_subjects, retracted, routers, work, patches).await
    }

    async fn extend_subjects(
        walk: &PatchWalk<'_>, table: &TableRef, slug: &rtdb_format_keys::table_keys::TableSlug, descriptor: &publication::File,
        trie: &CatalogTrie, source: SourceCut, file: &CatalogFile, subjects: &rtdb_fold_core::erasure::ErasedSubjects,
    ) -> Result<Option<rtdb_fold_core::erasure::ErasedSubjects>> {
        let unnamed = walk.visited.unnamed.get(&file.meta.object.name).copied();
        let held = walk.pages.held_versions(table, slug, descriptor, trie, source, unnamed).await?;
        Ok(held.as_ref().map(|held| super::plan::held_subjects(subjects, table, &held.versions)))
    }

    fn overlay_pages(view: &ObjectKey) -> Result<BTreeMap<u32, PatchPage>> {
        Ok(PageView::parse(view)?.map(|view| view.pages().clone()).unwrap_or_default())
    }

    fn carried_descriptor(
        descriptor: &Arc<publication::File>, carried: &BTreeMap<(ObjectKey, ObjectKey), CarriedFiles>, view: &ObjectKey, metadata: &ObjectKey,
    ) -> publication::File {
        let mut descriptor = descriptor.as_ref().clone();
        if let Some(carried) = carried.get(&(view.clone(), metadata.clone())) {
            descriptor.artefacts.clone_from(&carried.artefacts);
            descriptor.index_backfills.clone_from(&carried.index_backfills);
        }
        descriptor
    }

    async fn repair_overlay(
        &self, issuer: Uuid, file: &CatalogFile, stored: &Originals<'_>, patches: &MemberPatches<'_>, scope: &PunctureScope,
        work: &mut SwapEdits, original: &ObjectKey, seal: UnitSeal, sealed_pages: u32, metadata: &ObjectKey,
        overlay: &BTreeMap<u32, PatchPage>,
    ) -> Result<()> {
        let (member, follows) = (patches.member, &patches.follows);
        if swap_step::repair_allowed(overlay.len(), scope.may_puncture(original)) {
            let reader = super::PrimarySuccessors::resolved(
                Arc::clone(self.storage.store()), self.storage.units().clone(), member.database, &member.chain,
            );
            let existing = reader.overlay(original, seal, sealed_pages).await?;
            for (&page, target) in overlay {
                if existing.get(&page) == Some(target) { continue; }
                self.repair_page(
                    issuer, file, stored, &reader, scope, work, original, seal, metadata, page, existing.get(&page), target, follows,
                ).await?;
            }
        }
        Ok(())
    }

    async fn repair_page(
        &self, issuer: Uuid, file: &CatalogFile, stored: &Originals<'_>, reader: &super::PrimarySuccessors, scope: &PunctureScope,
        work: &mut SwapEdits, original: &ObjectKey, seal: UnitSeal, metadata: &ObjectKey, page: u32,
        existing: Option<&PatchPage>, target: &PatchPage, follows: &[[u8; 16]],
    ) -> Result<()> {
        let SwapEdits { prior_publishers, edits, .. } = work;
        let stored = stored.get(&file.meta.object.name)
            .ok_or_else(|| super::corrupt("Overlay repair has no original descriptor"))?;
        let (publisher, successor) = repair_link(
            reader, stored, metadata, page, existing, target, issuer, self.storage.domain_name(),
        ).await?;
        prior_publishers.insert(publisher);
        let (leaf, index, leaf_seal) = match existing {
            None => (original.clone(), page, seal),
            Some(at) => (at.patch.clone(), at.page, self.storage.units().seal_of(&at.patch).await?),
        };
        let over = successors_over(self.storage.units(), &leaf, leaf_seal, index, follows).await?;
        let removal = puncture(scope, &leaf, BTreeSet::from([index]), false);
        add_edit(edits, leaf, leaf_seal, ObjectChange::Successors {
            successors: NonEmptySuccessors::one(PageSuccessor { page: index, successor, over }),
            puncture: removal,
        })?;
        Ok(())
    }

    async fn clean_view(
        &self, erased: &Erased<'_>, descriptor: &publication::File, reached: &[crate::footprint::ObjectReach], no_data: bool,
        routed: bool, retracted: &Beside<'_>, table: &TableRef, source: SourceCut, file_subjects: &rtdb_fold_core::erasure::ErasedSubjects,
        content: &mut ContentAudit<'_>,
    ) -> Result<bool> {
        Ok(swap_w50_step::check_sections(no_data, routed) && erased.held(descriptor, reached)?.is_empty()
            && !retracted.named_beside(self.storage.store().as_ref(), descriptor, source).await?
            && content.index_sections(self.storage.store().as_ref(), table, descriptor, source, file_subjects).await? == Read::Clean)
    }

    async fn write_patch(
        &self, erased: &Erased<'_>, table: &TableRef, descriptor: &publication::File, trie: &CatalogTrie, view: &ObjectKey,
        metadata: &ObjectKey, original: ObjectKey, seal: UnitSeal, sealed_pages: u32, overlay: &BTreeMap<u32, PatchPage>,
        data: Option<&Reach>, source: SourceCut, file_subjects: &rtdb_fold_core::erasure::ErasedSubjects, retracted: &Beside<'_>,
        routers: &BTreeSet<[u8; 32]>, work: &mut SwapEdits, patches: &mut MemberPatches<'_>,
    ) -> Result<()> {
        let patcher = Patcher::over(self.storage);
        let issuer = erased.issuer;
        let SwapEdits { leaves, outcome, .. } = work;
        let MemberPatches { written, seed, sealing, follows, .. } = patches;
        let header = self.storage.units().header_of(&original).await?;
        let reached_pages = Self::reached_pages(data, header.page_count());
        let lost: BTreeSet<u32> = self.storage.units().keys().primary_keyring(&original, seal).await?
            .lost_pages(sealed_pages).into_iter()
            .filter(|page| swap_step::patch_original_page(reached_pages.contains(page), overlay.contains_key(page))).collect();
        if !lost.is_empty() {
            outcome.lost.insert(original, lost);
            return Ok(());
        }
        let site = FileView {
            descriptor, trie, view, metadata, original: &original, seal, header: &header,
            overlay, reached: reached_pages, table, seed: *seed, follows,
        };
        written.push(patcher.patch_file(
            &site, file_subjects, erased.closed_units, source, retracted, routers, sealing.as_ref(), (issuer, erased.position), leaves,
        ).await?);
        Ok(())
    }

    fn reached_pages(data: Option<&Reach>, count: u32) -> ReachedPages<'_> {
        match data {
            Some(Reach::Pages(pages)) => ReachedPages::Selected(pages.as_ref()),
            Some(Reach::Whole) => ReachedPages::Whole(0..count),
            Some(Reach::Untouched) | None => ReachedPages::Untouched,
        }
    }

    async fn publish_member(
        &self, erased: &Erased<'_>, keys: &PublicationKeys, scope: &PunctureScope, written: Vec<WrittenPatch>,
        batch: &mut PatchBatch<'_>,
    ) -> Result<bool> {
        let issuer = erased.issuer;
        if written.is_empty() {
            keys.publish().await?;
            return Ok(true);
        }
        let published = PublishedPatches::publish(keys, issuer, erased.position).await?;
        self.merge_published(written, &published, scope, batch).await
    }

    async fn merge_published(
        &self, written: Vec<WrittenPatch>, published: &PublishedPatches, scope: &PunctureScope, batch: &mut PatchBatch<'_>,
    ) -> Result<bool> {
        let mut pieces = Pieces::of(written.into());
        while let Some(patch) = pieces.next(&mut batch.lease.held) {
            if !self.moves_on(batch.lease, patch.record.key()).await? { return Ok(false); }
            self.merge_patch(patch, published, scope, &mut batch.work).await?;
        }
        Ok(true)
    }

    fn merge_derived(
        derived: Vec<(ObjectKey, UnitSeal)>, scope: &PunctureScope, metadata_seal: UnitSeal,
        edits: &mut BTreeMap<ObjectKey, ObjectErasure>, after_metadata: &mut BTreeSet<ObjectKey>,
    ) -> Result<()> {
        for (object, seal) in derived {
            if let Some(puncture) = puncture(scope, &object, BTreeSet::new(), true) {
                if seal.ring() != metadata_seal.ring() { after_metadata.insert(object.clone()); }
                add_edit(edits, object, seal, ObjectChange::Puncture(puncture))?;
            }
        }
        Ok(())
    }

    async fn merge_patch(
        &self, patch: WrittenPatch, published: &PublishedPatches, scope: &PunctureScope, work: &mut SwapEdits,
    ) -> Result<()> {
        let SwapEdits { edits, replacements, after_metadata, outcome, .. } = work;
        for leaf in patch.pages {
            let puncture = puncture(scope, &leaf.object, BTreeSet::from([leaf.page]), false);
            let successor = PageSuccessor { page: leaf.page, successor: published.successor(&leaf.patch, leaf.patch_page), over: leaf.over };
            add_edit(edits, leaf.object, leaf.seal, ObjectChange::Successors { successors: NonEmptySuccessors::one(successor), puncture })?;
        }
        let (metadata, metadata_seal, over) = patch.metadata;
        let (record, dependencies) = patch.record.published_dependencies(self.storage.store()).await?;
        if replacements.insert(record.clone(), dependencies).is_some() {
            return Err(super::corrupt("Duplicate metadata patch in one swap"));
        }
        let puncture = puncture(scope, &metadata, BTreeSet::new(), true);
        let successor = PageSuccessor { page: 0, successor: published.successor(&record, 0), over };
        add_edit(edits, metadata, metadata_seal, ObjectChange::Successors { successors: NonEmptySuccessors::one(successor), puncture })?;
        Self::merge_derived(patch.derived, scope, metadata_seal, edits, after_metadata)?;
        outcome.patched += 1;
        outcome.index_sections += patch.sections;
        Ok(())
    }

    async fn send_edits(
        &mut self, erased: &Erased<'_>, wait: &PostingWait<'_>, intent: &PunctureIntent<'_>, attempt: &mut Attempt, work: SwapEdits,
    ) -> Result<SwapAttempt> {
        let SwapEdits { prior_publishers, after_metadata, mut by_ring, replacements, edits, mut outcome, .. } = work;
        for ring in prior_publishers {
            self.require_publisher(ring).await?;
        }
        for edit in edits.into_values() {
            outcome.punctured += usize::from(edit.punctures());
            by_ring.entry(edit.seal.ring()).or_default().push(edit);
        }
        if !self.check_placements(&by_ring, attempt).await? { return Ok(SwapAttempt::MarginSpent); }
        let ring_edits = RingSwap::ordered(by_ring, &after_metadata, replacements)?;
        self.admit_edits(erased, wait, intent, attempt, ring_edits, after_metadata, outcome).await
    }

    async fn check_placements(
        &self, by_ring: &BTreeMap<KeyringId, Vec<ObjectErasure>>, lease: &mut Attempt,
    ) -> Result<bool> {
        for (&ring, edits) in by_ring {
            let names = self.placement_names(ring).await?;
            if !self.check_ring_placements(&names, edits, lease).await? { return Ok(false); }
        }
        Ok(true)
    }

    async fn placement_names(&self, ring: KeyringId) -> Result<BTreeMap<u32, String>> {
        self.storage.units().keys().named_objects(ring).await?
            .ok_or_else(|| super::corrupt("Erase placement has no published keyring"))
    }

    async fn check_ring_placements(
        &self, names: &BTreeMap<u32, String>, edits: &[ObjectErasure], lease: &mut Attempt,
    ) -> Result<bool> {
        let mut pieces = Pieces::of(edits.iter().collect());
        while let Some(edit) = pieces.next(&mut lease.held) {
            if !self.moves_on(lease, &edit.object).await? { return Ok(false); }
            self.check_edit(names.get(&u32::from(edit.seal.object)).map(String::as_str), edit).await?;
        }
        Ok(true)
    }

    async fn check_edit(&self, named: Option<&str>, edit: &ObjectErasure) -> Result<()> {
        if named != Some(edit.object.as_str()) || self.storage.units().seal_of(&edit.object).await? != edit.seal {
            return Err(super::corrupt("Erase placement disagrees with the keyring or physical header"));
        }
        Ok(())
    }

    async fn admit_edits(
        &mut self, erased: &Erased<'_>, wait: &PostingWait<'_>, intent: &PunctureIntent<'_>, attempt: &mut Attempt,
        ring_edits: Vec<(KeyringId, RingSwap)>, after_metadata: BTreeSet<ObjectKey>, outcome: EraseOutcome,
    ) -> Result<SwapAttempt> {
        let issuer = erased.issuer;
        // The end stays from here on: the intent names it, and a disposal closes the swaps of a dead attempt through it.
        let generation = NonZeroU64::new(attempt.uploads.lease_expires())
            .ok_or_else(|| Anomaly::from_code(crate::errors::ERASE_JOB, "An erase swap requires a leased attempt"))?;
        intent.announce(self.storage.store(), generation, ring_edits.iter().map(|(ring, _)| *ring).collect()).await?;
        if swap_w31_step::checks_archive(ring_edits.len()) {
            self.check_archive(issuer, erased).await?;
        }
        if let Some(closed) = self.closed_cohort(&ring_edits, generation).await {
            return Ok(SwapAttempt::Closed(closed));
        }
        // Every member that the plan saw has resolved the erase, so this swap takes the postings. One may have joined since.
        if super::taken_step::recheck_postings(erased.leaves_postings, ring_edits.len()) { wait.require_nobody().await?; }
        attempt.swapped = true;
        self.commit_edits(erased, &attempt.held, &attempt.uploads, ring_edits, generation, after_metadata, outcome).await
    }

    async fn closed_cohort(&self, edits: &[(KeyringId, RingSwap)], generation: NonZeroU64) -> Option<ClosedSwap> {
        if swap_w41_step::probes_cohort(edits.len()) {
            ClosedSwap::highest(self.storage.units(), edits, generation).await
        } else {
            None
        }
    }

    async fn check_archive(&self, issuer: Uuid, erased: &Erased<'_>) -> Result<()> {
        // A row that an audit still reaches after publication is rewritten all the same. The answer stays.
        if let Some(archive) = self.storage.purge_archive()
            && archive.read(issuer, erased.position).await?.is_some()
            && !EraseProgressRecords::new(self.storage.store().as_ref(), self.storage.domain_name())
                .evidence(issuer, erased.position).await?.audits.still_reached()
        {
            return Err(rtdb_erase_ledger::retirement::erase_retired());
        }
        Ok(())
    }

    async fn commit_edits(
        &mut self, erased: &Erased<'_>, held: &Hold<Deadline>, uploads: &UploadTag,
        ring_edits: Vec<(KeyringId, RingSwap)>, generation: NonZeroU64,
        after_metadata: BTreeSet<ObjectKey>, outcome: EraseOutcome,
    ) -> Result<SwapAttempt> {
        let issuer = erased.issuer;
        let mut landed = LandedSwaps::default();
        let mut ambiguous = BTreeSet::new();
        for (ring, swap) in &ring_edits {
            let sent = self.send_one(held.until(), *ring, swap, &ring_edits, generation, &after_metadata, &mut landed, &mut ambiguous).await;
            if let Some(stopped) = sent.transpose() {
                self.settle_partial_swap(issuer, erased.position, uploads, &landed, &ambiguous).await;
                return stopped;
            }
        }
        self.finish_commits(issuer, uploads, &landed, &ambiguous, outcome).await
    }

    async fn send_one(
        &mut self, deadline: Deadline, ring: KeyringId, swap: &RingSwap, ring_edits: &[(KeyringId, RingSwap)],
        generation: NonZeroU64, after_metadata: &BTreeSet<ObjectKey>, landed: &mut LandedSwaps, ambiguous: &mut BTreeSet<ObjectKey>,
    ) -> Result<Option<SwapAttempt>> {
        let now = self.time.observe().await?;
        if !matches!(admit_swap(deadline, WitnessedUpper::from_widened(now.upper()))?, SwapAdmission::Send) {
            return Ok(Some(SwapAttempt::MarginSpent));
        }
        let closed = self.commit_ring(ring, swap, ring_edits, generation, after_metadata, landed, ambiguous).await?;
        Ok(closed.map(SwapAttempt::Closed))
    }

    async fn finish_commits(
        &self, issuer: Uuid, uploads: &UploadTag, landed: &LandedSwaps, ambiguous: &BTreeSet<ObjectKey>, outcome: EraseOutcome,
    ) -> Result<SwapAttempt> {
        if ambiguous.is_empty() {
            uploads.release_landed(landed, ambiguous).await?;
        } else {
            self.try_settle_partial_swap(issuer, uploads, landed, ambiguous).await?;
        }
        Ok(SwapAttempt::Done(outcome))
    }

    async fn commit_ring(
        &mut self, ring: KeyringId, swap: &RingSwap, ring_edits: &[(KeyringId, RingSwap)], generation: NonZeroU64,
        after_metadata: &BTreeSet<ObjectKey>, landed: &mut LandedSwaps, ambiguous: &mut BTreeSet<ObjectKey>,
    ) -> Result<Option<ClosedSwap>> {
        match landed.commit(self.storage.units(), ring, generation, &swap.edits, &swap.dependencies).await {
            Ok(KeyringCommit::InStep | KeyringCommit::NoEdits) => self.above_closed.observe_landed(generation.get()),
            Ok(KeyringCommit::Behind) => {
                self.retain_behind(ring, swap, after_metadata, ambiguous).await?;
            }
            Err(rtdb_unit_contract::error::Error::SwapGenerationClosed { key, closed_through }) => {
                let closed = ClosedSwap { key, closed_through };
                return Ok(Some(self.include_closed_peers(closed, ring_edits, generation).await));
            }
            Err(error) => {
                Self::keep_ambiguous(&error, swap, ambiguous);
                return Err(error.into());
            }
        }
        Ok(None)
    }

    async fn retain_behind(
        &self, ring: KeyringId, swap: &RingSwap, after_metadata: &BTreeSet<ObjectKey>, ambiguous: &mut BTreeSet<ObjectKey>,
    ) -> Result<()> {
        ambiguous.extend(swap.dependencies.iter().cloned());
        if swap_step::requires_publisher(after_metadata.len(), swap.dependencies.len()) {
            self.require_publisher(ring).await?;
        }
        Ok(())
    }

    async fn include_closed_peers(
        &self, mut closed: ClosedSwap, edits: &[(KeyringId, RingSwap)], generation: NonZeroU64,
    ) -> ClosedSwap {
        if let Some(peer) = ClosedSwap::highest(self.storage.units(), edits, generation).await {
            closed.observe(peer.closed_through, || peer.key);
        }
        closed
    }

    fn keep_ambiguous(error: &rtdb_unit_contract::error::Error, swap: &RingSwap, ambiguous: &mut BTreeSet<ObjectKey>) {
        if swap_step::retain_dependencies(
            error.is_unknown_write(),
            matches!(error, rtdb_unit_contract::error::Error::CorruptUnit { .. } | rtdb_unit_contract::error::Error::KeyHomeDamaged { .. }),
        ) {
            // Separate successor reads and a live ring cannot witness this CAS.
            // Keep its entire dependency set until generation closure and follow.
            ambiguous.extend(swap.dependencies.iter().cloned());
        }
    }

    async fn collect_fold_files(
        &self, due: &[&Member], tables: &[TableRef],
    ) -> Result<BTreeMap<ObjectKey, (Arc<publication::File>, BTreeSet<Vec<[u8; 16]>>)>> {
        let plan = ErasePlan::over(self.storage);
        let mut files = BTreeMap::new();
        for member in due {
            let follows = follows(member.database, &member.chain);
            for catalog in &plan.retained_catalogs(member).await? {
                Self::catalog_fold_files(catalog, tables, &follows, &mut files).await?;
            }
        }
        Ok(files)
    }

    async fn catalog_fold_files(
        catalog: &BoundedCatalog, tables: &[TableRef], follows: &[[u8; 16]],
        files: &mut BTreeMap<ObjectKey, (Arc<publication::File>, BTreeSet<Vec<[u8; 16]>>)>,
    ) -> Result<()> {
        let originals = catalog.with_successors(Arc::new(NoSuccessors));
        for table in tables.iter().filter(|table| catalog.table_catalog().entry(table).is_some()) {
            for file in originals.erasure_tries(table).await?.files() {
                Self::index_fold_reader(&file.descriptor, follows, files)?;
            }
        }
        Ok(())
    }

    fn index_fold_reader(
        descriptor: &Arc<publication::File>, follows: &[[u8; 16]],
        files: &mut BTreeMap<ObjectKey, (Arc<publication::File>, BTreeSet<Vec<[u8; 16]>>)>,
    ) -> Result<()> {
        let Some((metadata, _, _)) = sealed_object(descriptor.metadata.as_ref())? else { return Ok(()) };
        let (_, readers) = files.entry(metadata).or_insert_with(|| (Arc::clone(descriptor), BTreeSet::new()));
        readers.insert(follows.to_vec());
        Ok(())
    }

    /// Folds each long successor chain of a file that a root of `due` names, so that this erase's own links fit. `false`: the
    /// attempt is spent.
    async fn fold_chains(&self, issuer: Uuid, due: &[&Member], members: &[Member], tables: &[TableRef], attempt: &mut Attempt) -> Result<bool> {
        let files = self.collect_fold_files(due, tables).await?;
        self.fold_collected(issuer, members, attempt, files).await
    }

    async fn fold_collected(
        &self, issuer: Uuid, members: &[Member], lease: &mut Attempt,
        files: BTreeMap<ObjectKey, (Arc<publication::File>, BTreeSet<Vec<[u8; 16]>>)>,
    ) -> Result<bool> {
        let mut followers = Followers::of(members);
        let mut pieces = Pieces::of(files.into_iter().collect());
        while let Some((metadata, (file, readers))) = pieces.next(&mut lease.held) {
            if !self.moves_on(lease, &metadata).await? { return Ok(false); }
            let readers: Vec<_> = readers.into_iter().collect();
            fold_file(self.storage, issuer, &file, &readers, &mut followers).await?;
        }
        Ok(true)
    }

    fn merge_carried_descriptor(
        carried: &mut BTreeMap<(ObjectKey, ObjectKey), CarriedFiles>,
        descriptor: &publication::File,
    ) -> Result<()> {
        if sealed_object(descriptor.data.as_ref())?.is_none() { return Ok(()); }
        let trie = CatalogTrie::published(descriptor)?;
        let view = carried.entry((trie.data_key(), trie.metadata_key())).or_default();
        Self::extend_unique(&mut view.artefacts, &descriptor.artefacts);
        Self::extend_unique(&mut view.index_backfills, &descriptor.index_backfills);
        Ok(())
    }

    fn extend_unique<T: Clone + PartialEq>(view: &mut Vec<T>, entries: &[T]) {
        for entry in entries {
            if !view.contains(entry) { view.push(entry.clone()); }
        }
    }

    /// The derived files each file view carries, by its data and metadata keys, across every member of `reading` whose
    /// view it is: one patch of the view is followed by all of them, so it drops what any of them shows, a derived file
    /// a fork child published on a file it inherited included.
    async fn carried(&self, reading: &[&Member], tables: &[TableRef]) -> Result<BTreeMap<(ObjectKey, ObjectKey), CarriedFiles>> {
        let plan = ErasePlan::over(&self.storage);
        let mut carried: BTreeMap<(ObjectKey, ObjectKey), CarriedFiles> = BTreeMap::new();
        for member in reading {
            for catalog in &plan.retained_catalogs(member).await? {
                Self::carry_catalog(catalog, tables, &mut carried).await?;
            }
        }
        Ok(carried)
    }

    async fn carry_catalog(
        catalog: &BoundedCatalog, tables: &[TableRef], carried: &mut BTreeMap<(ObjectKey, ObjectKey), CarriedFiles>,
    ) -> Result<()> {
        for table in tables.iter().filter(|table| catalog.table_catalog().entry(table).is_some()) {
            for entry in catalog.erasure_tries(table).await?.files() {
                Self::merge_carried_descriptor(carried, &entry.descriptor)?;
            }
        }
        Ok(())
    }

    /// Judges the punctures of the erase at `position`: those this pass landed, and every earlier landing no witness
    /// judged. Each is late where a keeper-witnessed lower bound on now, asked after it landed, is past
    /// `erase_by − rate-adjusted key lease`: a reused interval is widened down for the time since, so it bounds now all the same. With no
    /// witness or with an interval spanning the deadline, this pass records the landing as unjudged for retry.
    pub(super) async fn judge_punctures(
        &self, marking: &UnitStore, domain: &str, issuer: Uuid, position: u64, erase_by: Timestamp, outcome: &mut EraseOutcome,
    ) -> Result<()> {
        let unjudged = EraseProgressRecords::new(self.storage.store().as_ref(), domain).unjudged(issuer, position).await?;
        if swap_w29_step::all_judged(outcome.punctured, unjudged.len()) { return Ok(()); }
        let witness = self.puncture_witness().await;
        let progress = EraseProgressRecords::new(marking, domain);
        let wait = u64::try_from(key_lease_wait().as_micros()).unwrap_or(u64::MAX);
        let verdict = judge_deadline(erase_by.before_at_the_earliest(wait), witness);
        self.record_judgement(&progress, issuer, position, (verdict, witness), unjudged, outcome).await
    }

    async fn puncture_witness(&self) -> Option<Witness> {
        self.time.observe().await.ok().map(|now| Witness { lower: now.lower(), upper: now.upper() })
    }

    /// Records what the deadline judgement said: a landing that no witness judged stays for a later pass, and any other answer
    /// settles this pass's landing and every earlier one.
    async fn record_judgement(
        &self, progress: &EraseProgressRecords<'_>, issuer: Uuid, position: u64, (verdict, witness): (DeadlineVerdict, Option<Witness>),
        unjudged: Vec<String>, outcome: &mut EraseOutcome,
    ) -> Result<()> {
        if let Some(kind @ IncidentKind::PunctureUnjudged) = classify_deadline_incident(verdict) {
            if swap_w31_step::records_landing(outcome.punctured) {
                self.write_landing(progress, issuer, position).await?;
                crate::incidents::record(self.storage.incidents(), kind, Some(issuer),
                    format!("Keeper witness could not judge the punctures for erase {position}: {witness:?}"));
                tracing::error!(metric = kind.metric(), %issuer, position,
                    "Keeper witness could not judge the puncture deadline; a later pass will retry");
            }
            return Ok(());
        }
        if let DeadlineVerdict::Late { witnessed, .. } = verdict {
            outcome.late = Some(witnessed);
        }
        Self::settle_landings(progress, issuer, position, unjudged).await
    }

    async fn settle_landings(
        progress: &EraseProgressRecords<'_>, issuer: Uuid, position: u64, unjudged: Vec<String>,
    ) -> Result<()> {
        for landing in unjudged {
            progress.write(issuer, position, &EraseProgress::Judged { landing }).await?;
        }
        Ok(())
    }

    async fn write_landing(&self, progress: &EraseProgressRecords<'_>, issuer: Uuid, position: u64) -> Result<()> {
        let bytes = rand_landing(self.storage.store().keys().entropy().as_ref())?;
        let landing = format!("{:032x}", u128::from_be_bytes(bytes));
        progress.write(issuer, position, &EraseProgress::Landed { landing }).await?;
        Ok(())
    }

    async fn collect_sketch_pages(&self, erased: &Erased<'_>, members: &[&Member]) -> Result<BTreeSet<ObjectKey>> {
        let plan = ErasePlan::over(&self.storage);
        let mut pages = BTreeSet::new();
        for member in members {
            let head = plan.newest_head(member)?;
            for catalog in plan.retained_catalogs(member).await? {
                pages.extend(erased.sketch_pages(&catalog, head.as_ref()).await?);
            }
        }
        Ok(pages)
    }

    /// Punctures each sketch page a current root of the subtree names that may hold an erased value, where no root
    /// outside the subtree names it.
    /// Nothing else a root names changes: the root commits to the page by its digest alone, so a replica installing the
    /// root still reaches its published digest, holding no sketch for the table, and one replaying from it takes each
    /// later page its writer named from the root that names it.
    async fn erase_sketch_pages(
        &self, erased: &Erased<'_>, members: &[&Member], scope: &PunctureScope,
        edits: &mut BTreeMap<KeyringId, Vec<ObjectErasure>>, outcome: &mut EraseOutcome,
    ) -> Result<()> {
        for object in self.collect_sketch_pages(erased, members).await? {
            let chosen = puncture(scope, &object, BTreeSet::new(), true);
            if !swap_step::sketch_object_eligible(chosen.is_some(), rtdb_unit_contract::unit_name::is_unit(&object)) {
                continue;
            }
            let Some(puncture) = chosen else { continue };
            self.add_sketch_edit(object, puncture, edits, outcome).await?;
        }
        Ok(())
    }

    async fn add_sketch_edit(
        &self, object: ObjectKey, puncture: LeafPuncture, edits: &mut BTreeMap<KeyringId, Vec<ObjectErasure>>,
        outcome: &mut EraseOutcome,
    ) -> Result<()> {
        match self.storage.store().read_object(&object, ObjectRead::Whole).await {
            Ok(_) => {}
            Err(rtdb_unit_contract::error::Error::KeyPunctured { .. }) => return Ok(()),
            Err(error) => return Err(error.into()),
        }
        let seal = self.storage.units().seal_of(&object).await?;
        edits.entry(seal.ring()).or_default().push(ObjectErasure::puncture(object, seal, puncture));
        outcome.punctured += 1;
        outcome.sketch_pages += 1;
        Ok(())
    }
}

async fn verify_repair_target(reader: &super::PrimarySuccessors, target: &PatchPage) -> Result<()> {
    let header = reader.units().header_of(&target.patch).await?;
    let has_successor = target.page < header.page_count()
        && reader.successor(&target.patch, header.seal, target.page).await?.is_some();
    if !swap_step::repair_target_terminal(target.page, header.page_count(), has_successor) {
        return Err(super::corrupt("Overlay repair target is not a terminal page"));
    }
    Ok(())
}

/// Recover only the edge actually introduced by a visible metadata publication.
/// Later metadata can carry the same page without acquiring the publisher's scope.
async fn repair_link(
    reader: &super::PrimarySuccessors, stored: &publication::File, selected: &ObjectKey, page: u32,
    existing: Option<&PatchPage>, target: &PatchPage, issuer: Uuid, domain: &str,
) -> Result<(KeyringId, Successor)> {
    let mut metadata = sealed_object(stored.metadata.as_ref())?;
    let mut prior = None;
    let mut edge = None;
    for _ in 0..super::SUCCESSOR_CHAIN {
        let Some((ring, link, patch)) = metadata_link(reader, metadata).await? else { break };
        let next = patch.overlay.map(|overlay| overlay.get(&page).cloned());
        follow_link((&mut prior, &mut edge), patch.file.data.is_some(), next, (ring, link), existing, target);
        metadata = sealed_object(patch.file.metadata.as_ref())?;
        if metadata.as_ref().map(|(key, _, _)| key) == Some(selected) {
            return repaired_edge(reader, edge, target, issuer, domain).await;
        }
    }
    Err(super::corrupt("Overlay repair has no selected metadata publisher"))
}

async fn metadata_link(
    reader: &super::PrimarySuccessors, metadata: Option<(ObjectKey, UnitSeal, u32)>,
) -> Result<Option<(KeyringId, Successor, super::patch::Replacement)>> {
    let Some((key, seal, _)) = metadata else { return Ok(None) };
    let Some(link) = reader.successor(&key, seal, 0).await? else { return Ok(None) };
    let patch = super::read_metadata_patch(reader.store().as_ref(), &link).await?;
    Ok(Some((seal.ring(), link, patch)))
}

/// What `hop` does to the page followed so far, and to the edge that led it from the `existing` page to `target`. `data` says that
/// the patch replaced the data file, and `next` where its overlay leads the page, if it has an overlay.
fn follow_link(
    (prior, edge): (&mut Option<PatchPage>, &mut Option<(KeyringId, Successor)>), data: bool, next: Option<Option<PatchPage>>,
    hop: (KeyringId, Successor), existing: Option<&PatchPage>, target: &PatchPage,
) {
    match swap_w29_step::link(data, next.as_ref().map(|next| *next != *prior)) {
        Link::Reset => (*prior, *edge) = (None, None),
        Link::Keep => {}
        Link::Turn => {
            let next = next.flatten();
            *edge = swap_w29_step::is_edge(next.as_ref() == Some(target), prior.as_ref() == existing).then_some(hop);
            *prior = next;
        }
    }
}

/// The successor that repairs `edge`, once its target is known to be a terminal page.
async fn repaired_edge(
    reader: &super::PrimarySuccessors, edge: Option<(KeyringId, Successor)>, target: &PatchPage, issuer: Uuid, domain: &str,
) -> Result<(KeyringId, Successor)> {
    let (ring, link) = edge.ok_or_else(|| super::corrupt("Overlay disagrees with its page predecessor"))?;
    let successor = repair_successor(&link, target, issuer, domain)?;
    verify_repair_target(reader, target).await?;
    Ok((ring, successor))
}

fn repair_successor(link: &Successor, target: &PatchPage, issuer: Uuid, domain: &str) -> Result<Successor> {
    let patches = super::patch_prefix(domain, issuer)?;
    let owned = |key: &str| patches.name(key).is_some() && super::condemned_by(key) == Some((issuer, link.segment));
    if !swap_w31_step::repair_publisher(
        link.scope == issuer.into_bytes(), link.page, link.segment, owned(link.patch.as_str()), owned(target.patch.as_str()),
    )
        || super::patch::PatchKind::of(target.patch.as_str())? != super::patch::PatchKind::Pages
    {
        return Err(super::corrupt("Overlay repair requires its original erase publisher"));
    }
    Ok(Successor { patch: target.patch.to_string(), page: target.page, scope: link.scope, segment: link.segment })
}

fn puncture(scope: &PunctureScope, object: &ObjectKey, pages: BTreeSet<u32>, whole: bool) -> Option<LeafPuncture> {
    match scope.decide(object, pages, whole)? {
        PuncturePlan::Pages(pages) => LeafPuncture::pages(pages),
        PuncturePlan::Whole => Some(LeafPuncture::Whole),
    }
}

/// The successors page `page` of `object` holds now in the key home's primary: what the swap that records a successor
/// on it requires it still to hold. Refuses [`SUCCESSOR_MOVED`] where one is scoped to `follows`, since the view
/// that chose this leaf would have followed it.
pub(super) async fn successors_over(units: &UnitStore, object: &ObjectKey, seal: UnitSeal, page: u32, follows: &[[u8; 16]]) -> Result<BTreeSet<Successor>> {
    let over: BTreeSet<Successor> = units.keys().primary_keyring(object, seal).await?.successors(page).cloned().collect();
    if over.iter().any(|successor| follows.contains(&successor.scope)) {
        return Err(Anomaly::from_code(SUCCESSOR_MOVED,
            format!("Page {page} of {object} gained a successor its reader follows since the erase read it")));
    }
    Ok(over)
}

/// Adds to `edits` the change of `object`, merging successors and punctures of one object into one edit.
fn add_edit(edits: &mut BTreeMap<ObjectKey, ObjectErasure>, object: ObjectKey, seal: UnitSeal, change: ObjectChange) -> Result<()> {
    match edits.entry(object.clone()) {
        std::collections::btree_map::Entry::Vacant(slot) => {
            slot.insert(ObjectErasure { object, seal, change });
        }
        std::collections::btree_map::Entry::Occupied(mut slot) => {
            let existing = slot.get_mut();
            if existing.seal != seal { return Err(super::corrupt("One erase object has conflicting physical seals")); }
            let current = std::mem::replace(&mut existing.change, ObjectChange::Puncture(LeafPuncture::Whole));
            existing.change = current.merge(change);
        }
    }
    Ok(())
}

/// A name for one landing of an erase's punctures, unique among its landings.
fn rand_landing(entropy: &dyn bijection_effects::Entropy) -> Result<[u8; 16]> {
    let mut landing = [0; 16];
    entropy.fill_bytes(&mut landing).map_err(|_| rtdb_value::errors::entropy_failed())?;
    Ok(landing)
}

#[test]
fn patch_membership_borrows_sparse_routes_and_bounds_whole_files_by_the_header() {
    let pages = Arc::new(BTreeSet::from([0, 8, 11]));
    let reach = Reach::pages(Arc::clone(&pages));
    let selected = EraseSwap::reached_pages(Some(&reach), 12);
    assert!(matches!(&selected, ReachedPages::Selected(held) if std::ptr::eq(*held, pages.as_ref())));
    for page in 0..=12 {
        assert_eq!(selected.contains(&page), pages.contains(&page));
    }
    let whole = Reach::Whole;
    let all = EraseSwap::reached_pages(Some(&whole), u32::MAX);
    assert!(all.contains(&0));
    assert!(all.contains(&(u32::MAX - 1)));
    assert!(!all.contains(&u32::MAX));
    assert!(!EraseSwap::reached_pages(Some(&Reach::Whole), 0).contains(&0));
    assert!(!EraseSwap::reached_pages(Some(&Reach::Untouched), 1).contains(&0));
    assert!(!EraseSwap::reached_pages(None, 1).contains(&0));
}

#[cfg(test)]
#[tokio::test]
async fn partial_swap_protects_the_entire_metadata_replacement_or_refuses_cleanup() {
    use rtdb_storage_encoding::object::PhysicalObjectName;
    let store = rtdb_unit_store::memory::writer();
    let key = ObjectKey::new("data/test/patches/00000000000000000000000000000001/0000000000000001-x.meta").unwrap();
    let successor = Successor { patch: key.to_string(), page: 0, scope: [1; 16], segment: 1 };
    let wrong = || super::patch::WrittenMetadata::from_bytes(key.clone(), b"other descriptor");
    assert!(wrong().published_dependencies(&store).await.is_err());
    let database_id = Uuid::new_v4();
    let name = |sequence| PhysicalObjectName { database_id, sequence };
    let object = |sequence| publication::PhysicalObject {
        name: Some(name(sequence).history_name().into()), length: Some(12), sha256: Some(vec![1; 32]), ..Default::default()
    };
    let file = publication::File {
        data: Some(object(1)), metadata: Some(object(2)),
        sections: vec![publication::IndexSection {
            identity: Some(vec![2; 32]), generation: Some(1), object: Some(object(3)),
        }],
        ..Default::default()
    };
    let mut written = file.physical_keys().collect::<Result<BTreeSet<_>>>().unwrap();
    written.insert(key.clone());
    let mut broken = file.clone();
    broken.metadata.as_mut().unwrap().name = None;
    assert!(broken.physical_keys().collect::<Result<BTreeSet<_>>>().is_err());
    super::patch::put_metadata_patch(&store, key.clone(), file).await.unwrap();
    let bytes = store.read_object(&key, ObjectRead::Whole).await.unwrap();
    assert!(wrong().published_dependencies(&store).await.is_err());
    let written_record = super::patch::WrittenMetadata::from_bytes(key.clone(), &bytes);
    let (record, observed) = written_record.published_dependencies(&store).await.unwrap();
    assert_eq!(record, key);
    let edit = || ObjectErasure {
        object: ObjectKey::new("source").unwrap(),
        seal: UnitSeal { lineage: rtdb_keys::names::LineageId([1; 16]), keyring: [2; 16], object: 1 },
        change: ObjectChange::Successors {
            successors: NonEmptySuccessors::one(PageSuccessor { page: 0, successor: successor.clone(), over: BTreeSet::new() }),
            puncture: None,
        },
    };
    let records = BTreeMap::from([(key.clone(), observed)]);
    let ring = edit().seal.ring();
    let groups = |edits| BTreeMap::from([(ring, edits)]);
    let plan = |edits, records| RingSwap::ordered(groups(edits), &BTreeSet::new(), records);
    assert!(plan(vec![], records.clone()).is_err());
    assert!(plan(vec![edit(), edit()], records.clone()).is_err());
    assert!(plan(vec![edit()], BTreeMap::new()).is_err());
    let dropped = ObjectErasure::puncture(ObjectKey::new(name(3).to_string()).unwrap(), edit().seal, LeafPuncture::Whole);
    assert!(plan(vec![edit(), dropped], records.clone()).is_err());
    let swaps = plan(vec![edit()], records).unwrap();
    let retained = &swaps[0].1.dependencies;
    assert_eq!(retained, &written);
    assert!(retained.contains(&key));
    for sequence in 1..=3 {
        assert!(retained.contains(&ObjectKey::new(name(sequence).to_string()).unwrap()));
    }
    assert!(!retained.contains(&ObjectKey::new(name(4).to_string()).unwrap()));

    // A partial page puncture on a prior `.pages` patch object is valid when the replacement's
    // overlay retains only *other* pages of that patch object, and refused when it punctures
    // either a retained page or the whole object.
    let prior_pages = ObjectKey::new("data/test/patches/00000000000000000000000000000001/0000000000000001-p.pages").unwrap();
    let overlay_deps = PublishedDependencies {
        whole: BTreeSet::new(),
        overlay_pages: BTreeSet::from([(prior_pages.clone(), 1)]),
    };
    let overlay_records = BTreeMap::from([(key.clone(), overlay_deps)]);
    let page_seal = UnitSeal { object: 2, ..edit().seal };
    let disjoint_puncture = ObjectErasure::puncture(
        prior_pages.clone(),
        page_seal,
        LeafPuncture::pages(BTreeSet::from([2, 3])).unwrap(),
    );
    let swaps = plan(vec![edit(), disjoint_puncture], overlay_records.clone()).unwrap();
    assert!(swaps[0].1.dependencies.contains(&prior_pages));
    let overlapping_puncture = ObjectErasure::puncture(
        prior_pages.clone(),
        page_seal,
        LeafPuncture::pages(BTreeSet::from([1, 2])).unwrap(),
    );
    assert!(plan(vec![edit(), overlapping_puncture], overlay_records.clone()).is_err());
    let whole_puncture = ObjectErasure::puncture(prior_pages, page_seal, LeafPuncture::Whole);
    assert!(plan(vec![edit(), whole_puncture], overlay_records).is_err());
}

#[derive(Debug, PartialEq, Eq)]
enum SwapAdmission {
    Send,
    Rebuild,
}

/// The long attempt of a pass was spent as well. The next pass meets the same file, so this stays until the store or the machine
/// reads it faster, or a merge or a split replaces it.
fn outlasts_lease(issuer: Uuid, position: u64, last: Option<&str>) -> Anomaly {
    let last = last.unwrap_or("none");
    tracing::error!(%issuer, position, last, lease = ?LONG_ATTEMPT_LEASE, "An erase rewrite was spent twice, because one file or read took longer than its lease");
    Anomaly::from_code(crate::errors::ERASE_OUTLASTS_LEASE, format!(
        "The rewrite of {issuer}'s erase at {position} outlasted its upload lease twice. The last file or edit that it came to: {last}"))
}

/// Whether a swap may be sent under `deadline`. One that passed is no different from one that is near: the attempt is spent and
/// the next one has the longer lease.
fn admit_swap(deadline: Deadline, upper: WitnessedUpper) -> Result<SwapAdmission> {
    use rtdb_domain::lapse::{arm, before};
    let minimum = arm(upper.as_timestamp(), SWAP_LEASE_MARGIN).ok_or_else(|| {
        Anomaly::from_code(rtdb_log::errors::DEADLINE_OVERFLOW, "The swap margin exceeds the timestamp range")
    })?;
    Ok(match swap_step::swap_admission_from_before(before(deadline.as_timestamp(), WitnessedUpper::from_widened(minimum))) {
        swap_step::SwapAdmissionTag::Send => SwapAdmission::Send,
        swap_step::SwapAdmissionTag::Rebuild => SwapAdmission::Rebuild,
    })
}

#[test]
fn successor_races_can_only_rebuild_without_prior_doubt() {
    let moved = Anomaly::from_code(SUCCESSOR_MOVED, "changed");
    assert!(can_rebuild(&moved, 0));
    assert!(!can_rebuild(&moved.with_prior_use_unknown(), 0));
}

#[cfg(test)]
#[test]
fn renewed_discard_claims_schedule_each_ring_and_physical_upload_once_in_order() {
    use rtdb_unit_store::publication::claims::Claimant;

    let database = Uuid::from_u128(123);
    let ring = |i| KeyringId { lineage: rtdb_keys::names::LineageId([2; 16]), keyring: [i; 16] };
    let key = |n| ObjectKey::new(format!("~objects/ab/{n}")).unwrap();
    let mut names = Vec::new();
    for expires in [30, 20, 10] {
        let claimant = Claimant::EraseJob { issuer: database, position: 11, expires };
        for (r, n) in [(Some(3), 9), (None, 7), (Some(1), 8), (Some(6), 5), (Some(3), 4), (Some(2), 3),
                       (Some(1), 2), (Some(1), 8), (None, 6)] {
            names.push(ClaimName { database, claimant, ring: r.map(ring), object: key(n) });
        }
    }
    let claims = DiscardClaims::of(&names);
    let (rings, shared, unsealed) = EraseSwap::partition_discard_claims(&claims, &BTreeSet::from([ring(3), ring(6)]));
    assert_eq!(rings, [ring(2), ring(1)]);
    assert_eq!(shared, [(ring(6), key(5)), (ring(3), key(9)), (ring(3), key(4))]);
    assert_eq!(unsealed, [key(6), key(7)]);
    for i in 0..=7 {
        let expected: BTreeSet<_> = names.iter().filter(|name| name.ring == Some(ring(i))).map(|name| &name.object).collect();
        let actual: Vec<_> = claims.objects_on(ring(i)).collect();
        assert!(actual.iter().copied().eq(expected));
        assert!(actual.iter().all(|object| names.iter().any(|name| std::ptr::eq(*object, &name.object))));
    }
}

#[cfg(test)]
#[tokio::test]
async fn discard_refuses_a_ring_that_also_covers_another_unit() {
    let store = rtdb_unit_store::memory::writer();
    let keys = PublicationKeys::new(Arc::clone(store.keys()), rtdb_keys::names::LineageId([1; 16]));
    let object = ObjectKey::new("~objects/a/kept").unwrap();
    let seal = keys.assign(&object).await.unwrap().seal;
    keys.publish().await.unwrap();
    let claims = |others| RingClaims::read(others, rtdb_blob::Observed::now());
    let discard = DiscardClaims::of(&[]);
    let refusal = retire_discarded(&store, seal.ring(), &discard, claims(false)).await.unwrap_err();
    assert_eq!(refusal.code, rtdb_unit_contract::error::IMMUTABLE_OBJECT_CONFLICT);
    let claimed = retire_discarded(&store, seal.ring(), &discard, claims(true)).await.unwrap_err();
    assert_eq!(claimed.code, rtdb_unit_contract::error::KEY_HOME_BUSY);
    assert_eq!(store.keys().settle(seal.ring()).await.unwrap(), KeyringRegions::Live);
}

#[test]
fn swap_needs_a_strict_remaining_upload_margin() {
    let margin = i64::try_from(SWAP_LEASE_MARGIN.as_micros()).unwrap();
    let deadline = Deadline::from_micros(margin + 100);
    let at = |micros| WitnessedUpper::from_widened(Timestamp(micros));
    assert_eq!(admit_swap(deadline, at(99)).unwrap(), SwapAdmission::Send);
    for upper in [100, 101, margin + 99, margin + 100, margin + 101, 9 * margin] {
        assert_eq!(admit_swap(deadline, at(upper)).unwrap(), SwapAdmission::Rebuild);
    }
    let overflow = admit_swap(Deadline::from_micros(i64::MAX), at(i64::MAX - 1)).unwrap_err();
    assert_eq!(overflow.code, rtdb_log::errors::DEADLINE_OVERFLOW);
}

#[test]
fn overlay_repair_preserves_the_original_erase_and_refuses_foreign_custody() {
    let issuer = Uuid::from_u128(1);
    let prefix = super::patch_prefix("test", issuer).unwrap();
    let link = Successor { patch: format!("{prefix}/0000000000000007-a.meta"), page: 0, scope: issuer.into_bytes(), segment: 7 };
    let target = PatchPage { patch: ObjectKey::new(format!("{prefix}/0000000000000007-b.pages")).unwrap(), page: 3 };
    let repaired = repair_successor(&link, &target, issuer, "test").unwrap();
    assert_eq!((repaired.scope, repaired.segment, repaired.page), (issuer.into_bytes(), 7, 3));
    assert!(repair_successor(&link, &target, Uuid::from_u128(2), "test").is_err());
    assert!(repair_successor(&link, &target, issuer, "other").is_err());
    assert!(repair_successor(&Successor { segment: 8, ..link }, &target, issuer, "test").is_err());
}

#[test]
fn one_name_cannot_merge_two_physical_slots_or_lineages() {
    let seal = UnitSeal { lineage: rtdb_keys::names::LineageId([1; 16]), keyring: [2; 16], object: 1 };
    let object = ObjectKey::new("source").unwrap();
    let mut edits = BTreeMap::new();
    let mut add = |seal| add_edit(&mut edits, object.clone(), seal, ObjectChange::Puncture(LeafPuncture::Whole));
    add(seal).unwrap();
    add(seal).unwrap();
    assert!(add(UnitSeal { object: 2, ..seal }).is_err());
    assert!(add(UnitSeal { lineage: rtdb_keys::names::LineageId([3; 16]), ..seal }).is_err());
}

#[test]
fn cross_ring_retirements_follow_both_publications_even_for_cyclic_placement() {
    let mut groups = BTreeMap::new();
    let mut later = BTreeSet::new();
    for ring in [1, 2] {
        let seal = UnitSeal { lineage: rtdb_keys::names::LineageId([1; 16]), keyring: [ring; 16], object: 1 };
        let section = ObjectKey::new(format!("~objects/a/section{ring}")).unwrap();
        later.insert(section.clone());
        let metadata = ObjectKey::new(format!("~objects/a/metadata{ring}")).unwrap();
        let successor = Successor { patch: format!("data/test/patches/{ring}.meta"), page: 0, scope: [1; 16], segment: 1 };
        let change = ObjectChange::Successors {
            successors: NonEmptySuccessors::one(PageSuccessor { page: 0, successor, over: BTreeSet::new() }),
            puncture: Some(LeafPuncture::Whole),
        };
        groups.insert(seal.ring(), vec![
            ObjectErasure::puncture(section, UnitSeal { object: 2, ..seal }, LeafPuncture::Whole),
            ObjectErasure { object: metadata, seal, change },
        ]);
    }
    let written = [1, 2].into_iter().map(|ring| {
        (ObjectKey::new(format!("data/test/patches/{ring}.meta")).unwrap(), PublishedDependencies::default())
    }).collect();
    let swaps = RingSwap::ordered(groups, &later, written).unwrap();
    assert_eq!(swaps.len(), 4);
    assert!(swaps[..2].iter().all(|(_, swap)| swap.dependencies.len() == 1));
    assert!(swaps[2..].iter().all(|(_, swap)| swap.dependencies.is_empty()));
    assert_eq!(swaps[2..].iter().map(|(_, swap)| swap.edits[0].object.clone()).collect::<BTreeSet<_>>(), later);
}

#[test]
fn a_merged_successor_publishes_without_its_cross_ring_puncture() {
    let seal = UnitSeal { lineage: rtdb_keys::names::LineageId([1; 16]), keyring: [2; 16], object: 1 };
    let object = ObjectKey::new("source").unwrap();
    let successor = Successor { patch: "data/test/patches/shared.pages".into(), page: 0, scope: [1; 16], segment: 1 };
    let links = NonEmptySuccessors::one(PageSuccessor { page: 0, successor, over: BTreeSet::new() });
    let mut edits = BTreeMap::new();
    add_edit(&mut edits, object.clone(), seal, ObjectChange::Puncture(LeafPuncture::Whole)).unwrap();
    add_edit(&mut edits, object.clone(), seal, ObjectChange::Successors { successors: links, puncture: None }).unwrap();
    let groups = BTreeMap::from([(seal.ring(), edits.into_values().collect())]);
    let swaps = RingSwap::ordered(groups, &BTreeSet::from([object]), BTreeMap::new()).unwrap();
    assert_eq!(swaps.len(), 2);
    assert!(!swaps[0].1.edits[0].punctures());
    assert_eq!(swaps[0].1.dependencies.len(), 1);
    assert!(swaps[1].1.edits[0].punctures());
    assert!(swaps[1].1.dependencies.is_empty());
}

#[cfg(test)]
#[tokio::test]
async fn skewed_rings_rebuild_above_the_highest_floor_and_recheck_a_raced_close() {
    let units = rtdb_unit_store::memory::writer();
    let mut targets = Vec::new();
    let link = Successor { patch: "data/test/patches/shared.pages".into(), page: 0, scope: [1; 16], segment: 1 };
    for (name, floor) in [("first", 9), ("second", 25), ("third", 18)] {
        let keys = PublicationKeys::new(Arc::clone(units.keys()), rtdb_keys::names::LineageId([1; 16]));
        let object = ObjectKey::new(format!("~objects/a/{name}")).unwrap();
        let seal = keys.assign(&object).await.unwrap().seal;
        keys.publish().await.unwrap();
        assert!(units.keys().close_swaps(seal.ring(), NonZeroU64::new(floor).unwrap()).await.unwrap().is_some());
        let edit = if name == "first" {
            let links = NonEmptySuccessors::one(PageSuccessor { page: 0, successor: link.clone(), over: BTreeSet::new() });
            ObjectErasure::successors(object, seal, links, None)
        } else {
            ObjectErasure::puncture(object, seal, LeafPuncture::page(0))
        };
        targets.push((seal.ring(), RingSwap::new(vec![edit], &mut BTreeMap::new()).unwrap()));
    }
    let mut job = SwapFloor::default();
    let closed = ClosedSwap::highest(&units, &targets, NonZeroU64::new(10).unwrap()).await.unwrap();
    assert_eq!(closed.key, "~objects/a/second");
    job.advance(closed, 0).unwrap();
    let generation = NonZeroU64::new(job.lease(11)).unwrap();
    assert_eq!(generation.get(), 26);
    assert!(ClosedSwap::highest(&units, &targets, generation).await.is_none());
    let [held, unheld] = ["held", "unheld"].map(|name| BTreeSet::from([ObjectKey::new(format!("~objects/a/{name}")).unwrap()]));
    let mut landed = LandedSwaps::default();
    let (ring, swap) = &targets[0];
    landed.commit(&units, *ring, generation, &swap.edits, &held).await.unwrap();
    let (ring, swap) = &targets[1];
    units.keys().close_swaps(*ring, generation).await.unwrap().unwrap();
    assert!(matches!(landed.commit(&units, *ring, generation, &swap.edits, &unheld).await,
        Err(rtdb_unit_contract::error::Error::SwapGenerationClosed { closed_through: 26, .. })));
    assert_eq!(landed.objects(), &held, "a refused swap holds nothing");
    let (first, published) = &targets[0];
    let edit = &published.edits[0];
    assert!(!edit.punctures());
    assert_eq!(units.keys().primary_keyring(&edit.object, edit.seal).await.unwrap().successors(0).cloned().collect::<Vec<_>>(), vec![link]);
    units.keys().close_swaps(*first, generation).await.unwrap().unwrap();
    assert!(matches!(units.erase(*first, generation, &published.edits).await,
        Err(rtdb_unit_contract::error::Error::SwapGenerationClosed { closed_through: 26, .. })));
    job.advance(ClosedSwap::highest(&units, &targets, generation).await.unwrap(), 1).unwrap();
    for (ring, swap) in &targets {
        units.erase(*ring, NonZeroU64::new(job.lease(12)).unwrap(), &swap.edits).await.unwrap();
    }
}

#[test]
fn consecutive_erases_keep_the_highest_witness_and_reset_only_the_retry_count() {
    let mut job = SwapFloor::default();
    assert_eq!(job.lease(0), 0);
    assert_eq!(job.lease(12), 12);
    let mut first = ClosedSwap { key: "a".into(), closed_through: 15 };
    first.observe(19, || "b".into());
    first.observe(16, || "c".into());
    job.advance(first, MOVED_REBUILDS - 1).unwrap();
    assert_eq!(job.lease(12), 20);
    assert_eq!(job.lease(14), 20);
    job.advance(ClosedSwap { key: "d".into(), closed_through: 21 }, 0).unwrap();
    assert_eq!(job.lease(15), 22);
    assert_eq!(job.lease(24), 24);
}

#[test]
fn exhausted_swap_returns_the_object_that_witnessed_the_maximum() {
    for (floor, used) in [(25, MOVED_REBUILDS), (i64::MAX as u64, 0), (u64::MAX, 0)] {
        let mut closed = ClosedSwap { key: "a".into(), closed_through: 15 };
        closed.observe(floor, || "b".into());
        let error = SwapFloor::default().advance(closed, used).unwrap_err();
        assert_eq!(error.code.detail, Some(public::GENERATION_BELOW_FLOOR));
        assert_eq!(error.context["key"], "b");
        assert_eq!(error.context["closed_through"], floor);
    }
}

/// Unrun. An attempt that began before the ledger retired its erase sends nothing, and one for the next erase goes on.
#[cfg(test)]
#[tokio::test]
async fn an_attempt_for_a_retired_erase_is_refused_after_its_intent() {
    let store = Arc::new(rtdb_unit_store::memory::units());
    let issuer = Uuid::from_u128(1);
    let lineage = rtdb_keys::names::LineageId(issuer.into_bytes());
    let (marks, marking) = store.as_ref().clone().confined_to(lineage).publication(UploadTag::erase_job(Arc::clone(&store), issuer, 4));
    let intent = |position| PunctureIntent { pass: [1; 16], marking: marking.as_ref(), marks: marks.as_ref(), domain: "test", issuer, position };
    let rings = BTreeSet::from([KeyringId { lineage, keyring: [7; 16] }]);
    let send_until = NonZeroU64::new(9).unwrap();
    intent(4).announce(&store, send_until, rings.clone()).await.unwrap();

    rtdb_erase_ledger::retirement::retire_for_test(&store, "test", issuer, 4).await.unwrap();
    assert!(intent(4).announce(&store, send_until, rings.clone()).await.is_err());
    intent(5).announce(&store, send_until, rings).await.unwrap();
}

#[cfg(test)]
#[tokio::test]
async fn an_attempt_announces_its_swaps_until_the_disposal_ends_the_erases_of_the_issuer() {
    use rtdb_unit_contract::writer_kind::EndMark;

    let store = Arc::new(rtdb_unit_store::memory::units());
    let issuer = Uuid::from_u128(1);
    let lineage = rtdb_keys::names::LineageId(issuer.into_bytes());
    let tag = UploadTag::erase_job(Arc::clone(&store), issuer, 4);
    let (marks, marking) = store.as_ref().clone().confined_to(lineage).publication(tag);
    let intent = PunctureIntent { pass: [1; 16], marking: marking.as_ref(), marks: marks.as_ref(), domain: "test", issuer, position: 4 };
    let ring = KeyringId { lineage, keyring: [7; 16] };
    let send_until = NonZeroU64::new(9).unwrap();
    intent.announce(&store, send_until, BTreeSet::from([ring])).await.unwrap();

    ending::close(&store, issuer, EndMark::Erases).await.unwrap();
    assert!(intent.announce(&store, send_until, BTreeSet::from([ring])).await.is_err());
    // An attempt without a keyring to change announces nothing.
    intent.announce(&store, send_until, BTreeSet::new()).await.unwrap();
}
