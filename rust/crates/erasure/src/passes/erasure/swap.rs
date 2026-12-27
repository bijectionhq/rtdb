use rtdb_store::ObjectRead;
use std::{collections::{BTreeMap, BTreeSet}, convert::Infallible, ops::ControlFlow, num::NonZeroU64, sync::Arc};

use rtdb_catalog::proto::publication;
use rtdb_catalog::{CatalogTrie, NoSuccessors};
use crate::footprint::{PageKind, Reach, Site, footprint};
use rtdb_blob::{key::ObjectKey, error::SUCCESSOR_MOVED};
use rtdb_unit_store::{publication::{LandedSwaps, UploadTag, claims::ClaimName, ending::{self, WriterKind}}, unit_store::UnitStore};
use rtdb_unit_store::page_view::{PageView, PatchPage};
use rtdb_keys::keyrings::{KeptRing, KeyringCommit, KeyringRegions, LeafPuncture, NonEmptySuccessors, ObjectChange, ObjectErasure, PageSuccessor, PublicationKeys, Successor};
use {rtdb_value::{error::{Anomaly, ConflictKind, Kind, Result}, id::TableRef, timestamp::Timestamp}, rtdb_domain::lapse::WitnessedUpper, rtdb_keys::names::KeyringId, rtdb_keys::names::UnitSeal};
use rtdb_effects::plan::{drive, lent};
use logkeeper_effects::Tick;
use rtdb_log::{KeeperTime, Witnessed, WitnessedDeadline};
use rtdb_reclaim::{DeadlineVerdict, IncidentKind, NameEvidence, PuncturePlan, PunctureScope, RingClaims, RingKept, Witness, classify_deadline_incident, judge_deadline};
use rtdb_reclaim_ledger::collection::{CollectionRecords, LeaseScope};
use uuid::Uuid;

use super::{
    EraseOutcome, data_object, follows, sealed_object,
    audit::{ContentAudit, Read},
    fold::{Followers, fold_file},
    patch::{FileView, Patcher, PublishedDependencies, WrittenPatch},
    plan::{ErasePlan, Erased, Member, PassCoverage, SegmentPages, SourceCuts, in_subtree},
    posting_wait::PostingWait,
};
use crate::{ErasureStorage, passes::collection::DiscardedRings};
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
        use super::patch::PatchKind;
        let mut dependencies = BTreeSet::new();
        let mut retained_whole = BTreeSet::new();
        let mut retained_pages = BTreeSet::new();
        for edit in &edits {
            let Some(successors) = edit.change.successors() else { continue };
            for page in successors.iter() {
                let key = ObjectKey::new(&page.successor.patch)?;
                if PatchKind::of(key.as_str())? == PatchKind::Metadata {
                    let deps = written.remove(&key).ok_or_else(|| super::corrupt("Missing written metadata patch"))?;
                    dependencies.extend(deps.all_objects().cloned());
                    retained_whole.extend(deps.whole);
                    retained_pages.extend(deps.overlay_pages);
                    retained_whole.insert(key.clone());
                } else {
                    retained_pages.insert((key.clone(), page.successor.page));
                }
                dependencies.insert(key);
            }
        }
        Ok(Self { edits, dependencies, retained_whole, retained_pages })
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
            if !now.is_empty() { publish.push((ring, Self::new(now, &mut written)?)); }
            if !later.is_empty() { retire.push((ring, Self::new(later, &mut written)?)); }
        }
        if !written.is_empty() {
            return Err(super::corrupt("Unselected metadata patch in one swap"));
        }
        publish.extend(retire);
        let retained_whole: BTreeSet<_> = publish.iter().flat_map(|(_, swap)| &swap.retained_whole).collect();
        let retained_pages: BTreeSet<_> = publish.iter().flat_map(|(_, swap)| &swap.retained_pages).collect();
        if let Some(edit) = publish.iter().flat_map(|(_, swap)| &swap.edits).find(|edit| {
            match edit.change.puncture() {
                None => false,
                Some(LeafPuncture::Whole) => {
                    retained_whole.contains(&edit.object)
                        || retained_pages.iter().any(|(object, _)| *object == edit.object)
                }
                Some(LeafPuncture::Pages(pages)) => {
                    retained_whole.contains(&edit.object)
                        || pages.iter().any(|&page| retained_pages.contains(&(edit.object.clone(), page)))
                }
            }
        }) {
            return Err(super::corrupt(format!(
                "A replacement still names an object selected for puncture: object={} puncture={:?}",
                edit.object,
                edit.change.puncture(),
            )));
        }
        Ok(publish)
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
        use send_run::{Act, Told, Unfinished};

        if rings.is_empty() { return Ok(()); }
        let rings = &rings;
        let port = |act| async move {
            let told = match act {
                Act::Announce => self.record(send_until, rings.clone()).await.map(|()| Told::Announced),
                Act::Ask => self.erase_ended(store).await.map(Told::Ended),
            };
            Ok::<_, Infallible>(told.unwrap_or_else(Told::Failed))
        };
        let Ok(end) = drive(send_run::begin(), port).await;
        end.map_err(|unfinished| match unfinished {
            Unfinished::Failed(error) => error,
            Unfinished::Ended => Anomaly::from_code(crate::errors::ERASE_ISSUER_UNROOTED,
                format!("The erase of {} at {} is retired or its disposal ended it, so nothing is swapped for it any more", self.issuer, self.position)),
            Unfinished::Unsettled => super::corrupt("An answer of the swap's announcement belongs to another act"),
        })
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
            pass: self.pass, attempt: rtdb_effects::entropy::random_uuid_bytes(), send_until, rings,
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
    held: Hold<WitnessedDeadline>,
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
            match &mut highest {
                Some(closed) => closed.observe(floor, || edit.object.to_string()),
                None => highest = Some(Self { key: edit.object.to_string(), closed_through: floor }),
            }
        }
        highest
    }

    fn refusal(self) -> Anomaly {
        rtdb_blob::error::Error::SwapGenerationClosed { key: self.key, closed_through: self.closed_through }.into()
    }
}

impl SwapFloor {
    fn advance(&mut self, closed: ClosedSwap, retries: usize) -> Result<()> {
        if self.raise(closed.closed_through, retries) { Ok(()) } else { Err(closed.refusal()) }
    }
}

fn can_rebuild(moved: &Anomaly, rebuilds: usize) -> bool {
    swap_step::retry_moved(moved.is(&Kind::Conflict(ConflictKind::SuccessorMoved)), moved.prior_use_unknown(), rebuilds, MOVED_REBUILDS)
}

/// All discardable names have been closed against new uploads. Retirement
/// also requires that every name on this exact revision belongs to the discard, and that no other claim names the ring.
async fn retire_discarded(
    units: &UnitStore, ring: KeyringId, claims: &[ClaimName], others: RingClaims,
) -> Result<()> {
    let Some(inventory) = units.keys().inventory(ring).await? else { return Ok(()) };
    let given_up = claims.iter().filter(|claim| claim.ring == Some(ring))
        .map(|claim| (claim.object.to_string(), NameEvidence::GivenUp)).collect();
    match inventory.condemn(others, &given_up) {
        Ok(condemned) => Ok(condemned.retire().await?),
        Err(KeptRing { kept: RingKept::Unread(_), name: Some(name), .. }) => Err(rtdb_blob::error::Error::ConflictingObject(name).into()),
        Err(kept) => Err(kept.refusal().into()),
    }
}

pub(super) struct EraseSwap<'a> {
    storage: &'a ErasureStorage,
    time: &'a KeeperTime,
    /// The lowest swap generation this job may still use: one above the highest closed floor any target keyring
    /// refused under ([`rtdb_blob::error::Error::SwapGenerationClosed`]). A floor only rises, so it holds for every later
    /// erase of the job: a consecutive erase starts above it instead of spending a refused attempt to learn it again.
    above_closed: SwapFloor,
}

impl<'a> EraseSwap<'a> {
    pub(super) fn over(storage: &'a ErasureStorage, time: &'a KeeperTime) -> Self {
        Self { storage, time, above_closed: SwapFloor::default() }
    }

    async fn open_attempt(&self, erased: &Erased<'_>, outlasted: bool) -> Result<Attempt> {
        let now = self.time.witness_scope().await?;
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
            tracing::warn!(issuer = %erased.issuer, position = erased.position, code = %error.code.name,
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
            let mut attempt = self.open_attempt(erased, retries.outlasted).await?;
            let done = self.erase(erased, wait, family, writer_epoch, members, covered, erase_by, content, intent, &mut attempt).await;
            self.maybe_discard_attempt(erased, &done, &attempt).await;
            match self.after_attempt(erased, attempt.at.as_deref(), done, retries)? {
                ControlFlow::Break(outcome) => break outcome,
                ControlFlow::Continue(spent) => retries = spent,
            }
            content.after_swap(self.storage);
        })
    }

    /// The outcome of the attempt that came to the piece `at`, or the retries spent where another attempt follows it.
    fn after_attempt(
        &mut self, erased: &Erased<'_>, at: Option<&str>, done: Result<SwapAttempt>, retries: Retries,
    ) -> Result<ControlFlow<EraseOutcome, Retries>> {
        let Retries { mut rebuilds, mut closed_retries, mut outlasted } = retries;
        match done {
            Ok(SwapAttempt::Done(outcome)) => return Ok(ControlFlow::Break(outcome)),
            Ok(SwapAttempt::MarginSpent) if swap_step::margin_spent_retries(outlasted) => outlasted = true,
            Ok(SwapAttempt::MarginSpent) => return Err(outlasts_lease(erased.issuer, erased.position, at)),
            // A decided refusal with a typed floor, not contention: the same generation is refused again, so the
            // next attempt leases strictly above the floor. Its own retry budget, so a lost successor race and a
            // closed floor never starve each other.
            Ok(SwapAttempt::Closed(closed)) => {
                self.above_closed.advance(closed, closed_retries)?;
                closed_retries += 1;
            }
            Err(moved) if can_rebuild(&moved, rebuilds) => rebuilds += 1,
            Err(error) => return Err(error),
        }
        Ok(ControlFlow::Continue(Retries { rebuilds, closed_retries, outlasted }))
    }

    /// The time to send in, and the end of the claims for it, `duration` after `now`.
    fn lease_from(&self, now: Witnessed, duration: std::time::Duration) -> Result<(WitnessedDeadline, u64)> {
        let send_deadline = WitnessedDeadline::after(now, duration)?;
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
        let (send_deadline, lease_until) = self.lease_from(self.time.witness_scope().await?, attempt.lease)?;
        // Under a floor far ahead the claims already end late enough, and only the time to send moves.
        if attempt.uploads.lease_expires() < lease_until { attempt.uploads.renew(lease_until).await?; }
        let claimed = self.time.witness_scope().await?;
        let former_ahead = rtdb_domain::lapse::before(attempt.held.until().as_timestamp(), claimed.witnessed_upper());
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
        let key = || format!("keyring {}", rtdb_reclaim_ledger::collection::hex(&ring.keyring));
        let tag = match self.storage.units().keys().settle(ring).await? {
            KeyringRegions::Retired => swap_step::KeyringRegionTag::Retired,
            KeyringRegions::Live => swap_step::KeyringRegionTag::Live,
            KeyringRegions::Absent => swap_step::KeyringRegionTag::Absent,
            KeyringRegions::Behind => swap_step::KeyringRegionTag::Behind,
        };
        match swap_step::ring_settled_outcome(tag, allow_live) {
            swap_step::RingSettledVerdict::OkRetired => Ok(KeyringRegions::Retired),
            swap_step::RingSettledVerdict::OkLive => Ok(KeyringRegions::Live),
            swap_step::RingSettledVerdict::KeyMissing => Err(rtdb_blob::error::Error::UnitKeyMissing { key: key() }.into()),
            // Pending: the retirement has not settled in the recovery region yet. Nothing this call wrote is in doubt.
            swap_step::RingSettledVerdict::HomeBusy => Err(rtdb_blob::error::Error::KeyHomeBusy {
                key: key(),
                message: "The recovery region has not settled the erase keyring revision".into(),
            }.into()),
            // Decided: the keyring is live, so its retirement lost to a concurrent write and the discard is retried.
            swap_step::RingSettledVerdict::HomeConflict => Err(rtdb_blob::error::Error::KeyHomeConflict { key: key() }.into()),
        }
    }

    /// Destroys the uploads of an attempt no keyring names. A later attempt writes its own, so these would only hold the
    /// receipt of every erase whose rows they can contain. The attempt's keyrings cover nothing else, so their `L_KEY`
    /// lease deadline is recorded before retirement (`F13-Q13`), retired and settled across both regions, and refreshed
    /// monotonically before objects and claims leave: whatever copy remains no longer opens.
    async fn discard(&self, issuer: Uuid, uploads: &UploadTag) -> Result<()> {
        self.discard_claims(issuer, uploads, uploads.claimed()?, &BTreeSet::new()).await
    }

    fn partition_discard_claims(
        claims: &[ClaimName], live: &BTreeSet<KeyringId>,
    ) -> (Vec<KeyringId>, Vec<(KeyringId, ObjectKey)>, Vec<ObjectKey>) {
        let mut rings = BTreeSet::new();
        let mut shared = BTreeSet::new();
        let mut unsealed = BTreeSet::new();
        for claim in claims {
            let ring_is_live = claim.ring.is_some_and(|ring| live.contains(&ring));
            match (swap_step::discard_claim_bucket(claim.ring.is_some(), ring_is_live), claim.ring) {
                (swap_step::DiscardClaimBucket::RetireRing, Some(ring)) => { rings.insert(ring); }
                (swap_step::DiscardClaimBucket::PunctureShared, Some(ring)) => { shared.insert((ring, claim.object.clone())); }
                _ => { unsealed.insert(claim.object.clone()); }
            }
        }
        (rings.into_iter().rev().collect(), shared.into_iter().rev().collect(), unsealed.into_iter().collect())
    }

    /// Destroys the uploads of `claims` and releases those claims. [`upload_discard_run`] decides each step. A keyring of `live` also
    /// seals uploads that stay, so it is not retired, and the uploads that it seals are punctured one by one.
    async fn discard_claims(
        &self, issuer: Uuid, uploads: &UploadTag, claims: Vec<ClaimName>, live: &BTreeSet<KeyringId>,
    ) -> Result<()> {
        if claims.is_empty() { return Ok(()); }
        let (rings, shared, unsealed) = Self::partition_discard_claims(&claims, live);
        let claims = &claims;
        let port = |(act, mut reserved): (_, Option<DiscardedRings>)| async move {
            let told = self.discard_act(issuer, uploads, claims, &mut reserved, act).await.unwrap_or_else(upload_discard_run::Told::Failed);
            Ok::<_, Infallible>((told, reserved))
        };
        let Ok((end, _)) = drive(lent(upload_discard_run::begin(rings, shared, unsealed), None), port).await;
        end.map_err(|unfinished| match unfinished {
            upload_discard_run::Unfinished::Failed(error) => error,
            upload_discard_run::Unfinished::Mismatch => super::corrupt("An answer of the discard belongs to another act"),
        })
    }

    async fn discard_act_puncture(
        &self, ring: KeyringId, object: ObjectKey,
    ) -> Result<upload_discard_run::Told<ObjectKey, Anomaly>> {
        use upload_discard_run::Told;
        match self.storage.units().seal_of(&object).await {
            Ok(seal) => {
                if seal.ring() != ring { return Err(super::corrupt("Discard claim names a different physical ring")); }
                self.storage.units().keys().puncture_object(&object, seal).await?;
                self.require_ring_settled(ring, true).await?;
                Ok(Told::Punctured(object))
            }
            Err(rtdb_blob::error::Error::KeyPunctured { .. }) => {
                self.require_ring_settled(ring, true).await?;
                Ok(Told::Punctured(object))
            }
            // A missing object sharing a still-live upload keyring keeps its claim until
            // either it lands and is punctured or the keyring retires (X08-3).
            Err(rtdb_blob::error::Error::MissingObject(_)) => Ok(Told::Missing),
            Err(error) => Err(error.into()),
        }
    }

    /// Carries out one act of [`upload_discard_run`] on `claims`. `reserved` holds what the reservation said of their keyrings. An error
    /// says nothing of whether a write landed.
    async fn discard_act(
        &self, issuer: Uuid, uploads: &UploadTag, claims: &[ClaimName], reserved: &mut Option<DiscardedRings>,
        act: upload_discard_run::Act<KeyringId, (KeyringId, ObjectKey), ObjectKey>,
    ) -> Result<upload_discard_run::Told<ObjectKey, Anomaly>> {
        use upload_discard_run::{Act, Told};
        Ok(match act {
            Act::Reserve => {
                *reserved = Some(crate::Reclamation::over(self.storage, self.time.clone()).reserve_swap_discard(issuer, claims).await?);
                Told::Reserved
            }
            // F13-Q13: the lease stands before a key goes, so a crash cannot hide it, and is refreshed after the last one.
            Act::Lease | Act::LeaseAgain => {
                self.record_unbounded_key_lease(issuer).await?;
                Told::Leased
            }
            Act::Retire(ring) => {
                let others = reserved.as_ref().ok_or_else(|| super::corrupt("A discard retires a keyring without a reservation"))?
                    .claims_on(ring);
                retire_discarded(self.storage.units(), ring, claims, others).await?;
                self.require_ring_settled(ring, false).await?;
                Told::Retired(claims.iter().filter(|claim| claim.ring == Some(ring)).map(|claim| claim.object.clone()).collect())
            }
            Act::Puncture((ring, object)) => return self.discard_act_puncture(ring, object).await,
            Act::Remove(objects) => {
                self.retire_uploads(uploads, &objects.into_iter().collect()).await?;
                Told::Removed
            }
        })
    }

    /// Deletes `objects` and then releases this attempt's claims on them, and on no other object: a claim that the attempt
    /// took after the caller chose `objects` stays.
    async fn retire_uploads(&self, uploads: &UploadTag, objects: &BTreeSet<ObjectKey>) -> Result<()> {
        let mut gone = Vec::with_capacity(objects.len());
        for object in objects {
            gone.push(self.storage.object_retirement().retire(self.storage.store().as_ref(), object).await?);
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
            tracing::warn!(%issuer, position, code = %error.code.name,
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
        erase_by: Timestamp, content: &mut ContentAudit<'_>, intent: &PunctureIntent<'_>, attempt: &mut Attempt,
    ) -> Result<SwapAttempt> {
        let plan = ErasePlan::over(&self.storage);
        let patcher = Patcher::over(&self.storage);
        let (issuer, subjects) = (erased.issuer, erased.subjects);
        let subtree: BTreeSet<Uuid> = members.iter().filter(|member| in_subtree(family, member)).map(|member| member.database).collect();
        let due: Vec<&Member> = members.iter()
            .filter(|member| subtree.contains(&member.database))
            .filter(|member| covered.due(member))
            .collect();
        let mut outcome = EraseOutcome { reached: due.iter().map(|member| member.database).collect(), ..EraseOutcome::default() };
        if due.is_empty() { return Ok(SwapAttempt::Done(outcome)); }
        let reading: Vec<&Member> = members.iter().filter(|member| subtree.contains(&member.database)).collect();
        let sources = SourceCuts::read(self.storage.store().as_ref(), issuer, members).await?
            .ordering(&self.storage, issuer, erased.position, members, family)?;
        let super::plan::Visited { tables, unnamed, unseen } = erased.tables(&plan, &reading).await?;
        if !self.fold_chains(issuer, &due, members, &tables, attempt).await? { return Ok(SwapAttempt::MarginSpent); }
        let routers = super::plan::retired_router_sections(subjects);
        let scope = plan.outside_reach(issuer, members, &subtree, &tables).await?;
        let mut prior_publishers = BTreeSet::<KeyringId>::new();
        let mut after_metadata = BTreeSet::new();
        let mut by_ring: BTreeMap<KeyringId, Vec<ObjectErasure>> = BTreeMap::new();
        let mut replacements = BTreeMap::new();
        let mut edits: BTreeMap<ObjectKey, ObjectErasure> = BTreeMap::new();
        let mut leaves = BTreeMap::new();
        let mut seen_metadata = BTreeMap::new();
        let pages = SegmentPages::new(&self.storage, erased.subjects, erased.closed_units);
        self.erase_sketch_pages(erased, &reading, &scope, &mut by_ring, &mut outcome).await?;
        let carried = self.carried(&reading, &tables).await?;
        for member in due {
            let lineage = self.storage.open_head(&member.catalog)?.map(|meta| meta.lineage_id())
                .ok_or_else(|| Anomaly::from_code(crate::errors::ERASE_JOB, "A root records no fold metadata"))?;
            let keys = Arc::new(PublicationKeys::new(Arc::clone(self.storage.units().keys()), lineage));
            let sealing = self.storage.units().sealing(Arc::clone(&keys), attempt.uploads.clone());
            let seed = self.storage.lineage_keys(member.database).await?.stats_seed();
            let follows = follows(member.database, &member.chain);
            let mut written: Vec<WrittenPatch> = Vec::new();
            for catalog in &plan.retained_catalogs(member).await? {
                for table in &tables {
                    let Some(slug) = catalog.table_catalog().entry(table).map(|entry| entry.slug.clone()) else { continue };
                    let tries = catalog.erasure_tries(table).await?;
                    let retracted = pages.view_versions(table, &slug, &tries, &sources, &unnamed).await?;
                    let originals = catalog.with_successors(Arc::new(NoSuccessors)).erasure_tries(table).await?;
                    let stored: BTreeMap<_, _> = originals.files().iter().map(|file| (file.meta.object.name, &file.descriptor)).collect();
                    let mut pieces = Pieces::of(originals.files().iter().collect());
                    while let Some(original) = pieces.next(&mut attempt.held) {
                        if !self.moves_on(attempt, &original.meta.object.name).await? { return Ok(SwapAttempt::MarginSpent); }
                        let prior = super::audit::ErasureAudit::over(self.storage).replaced_by(issuer, &original.descriptor).await?;
                        for object in prior.objects {
                            if !scope.may_puncture(&object) { continue; }
                            if edits.contains_key(&object) {
                                prior_publishers.extend(&prior.publishers);
                                continue;
                            }
                            match self.storage.store().read_object(&object, ObjectRead::Range(0..1)).await {
                                Ok(_) => {
                                    let seal = self.storage.units().seal_of(&object).await?;
                                    prior_publishers.extend(&prior.publishers);
                                    add_edit(&mut edits, object, seal, ObjectChange::Puncture(LeafPuncture::Whole))?;
                                }
                                Err(rtdb_blob::error::Error::KeyPunctured { .. }) => {}
                                Err(error) => return Err(error.into()),
                            }
                        }
                    }
                    let mut pieces = Pieces::of(tries.files().iter().collect());
                    while let Some(file) = pieces.next(&mut attempt.held) {
                        if !self.moves_on(attempt, &file.meta.object.name).await? { return Ok(SwapAttempt::MarginSpent); }
                        let descriptor = &file.descriptor;
                        if let Some(original) = stored.get(&file.meta.object.name) {
                            for (object, seal) in erased.hidden_artefacts(table, original, descriptor)? {
                                if !scope.may_puncture(&object) { continue; }
                                match self.storage.store().read_object(&object, ObjectRead::Range(0..1)).await {
                                    Ok(_) => add_edit(&mut edits, object, seal, ObjectChange::Puncture(LeafPuncture::Whole))?,
                                    Err(rtdb_blob::error::Error::KeyPunctured { .. }) => {}
                                    Err(error) => return Err(error.into()),
                                }
                            }
                        }
                        let Some((original, seal, sealed_pages)) = data_object(descriptor, self.storage.incidents())? else { continue };
                        let source = sources.bind(file.source_catalog)?;
                        let retracted = retracted.beside(unseen.of(table, file.meta.object.name));
                        let index = pages.at(catalog, source);
                        let subjects = source.subjects(subjects);
                        let trie = CatalogTrie::published(descriptor)?;
                        let (view, metadata) = (trie.data_key(), trie.metadata_key());
                        let routed = descriptor.sections.iter().any(|held| super::plan::retired_router_section(held, &routers));
                        if let Some(previous) = seen_metadata.get(&metadata) {
                            if *previous != source { return Err(super::corrupt("A shared file has conflicting source cuts")); }
                            continue;
                        }
                        let mut descriptor = descriptor.as_ref().clone();
                        if let Some(carried) = carried.get(&(view.clone(), metadata.clone())) {
                            descriptor.artefacts.clone_from(&carried.artefacts);
                            descriptor.index_backfills.clone_from(&carried.index_backfills);
                        }
                        let descriptor = &descriptor;
                        let held = pages.held_versions(table, &slug, descriptor, &trie, source, unnamed.get(&file.meta.object.name).copied()).await?;
                        let with_held = held.as_ref().map(|held| super::plan::held_subjects(&subjects, table, &held.versions));
                        let file_subjects = with_held.as_ref().unwrap_or(&subjects);
                        let reached = footprint(&Site::File { table, file: descriptor }, file_subjects, &index).await?;
                        let data = reached.iter().find(|object| object.kind == PageKind::Data);
                        let overlay = PageView::parse(&view)?.map(|view| view.pages().clone()).unwrap_or_default();
                        if !overlay.is_empty() && scope.may_puncture(&original) {
                            let reader = super::PrimarySuccessors::resolved(
                                Arc::clone(self.storage.store()), self.storage.units().clone(), member.database, &member.chain,
                            );
                            let existing = reader.overlay(&original, seal, sealed_pages).await?;
                            for (&page, target) in &overlay {
                                if existing.get(&page) == Some(target) { continue; }
                                let stored = stored.get(&file.meta.object.name)
                                    .ok_or_else(|| super::corrupt("Overlay repair has no original descriptor"))?;
                                let (publisher, successor) = repair_link(
                                    &reader, stored, &metadata, page, existing.get(&page), target, issuer, self.storage.domain_name(),
                                ).await?;
                                prior_publishers.insert(publisher);
                                let (leaf, index, leaf_seal) = match existing.get(&page) {
                                    None => (original.clone(), page, seal),
                                    Some(at) => (at.patch.clone(), at.page, self.storage.units().seal_of(&at.patch).await?),
                                };
                                let over = successors_over(self.storage.units(), &leaf, leaf_seal, index, &follows).await?;
                                let removal = puncture(&scope, &leaf, BTreeSet::from([index]), false);
                                add_edit(&mut edits, leaf, leaf_seal, ObjectChange::Successors {
                                    successors: NonEmptySuccessors::one(PageSuccessor { page: index, successor, over }),
                                    puncture: removal,
                                })?;
                            }
                        }
                        if data.is_none() && !routed && erased.held(descriptor, &reached)?.is_empty()
                            && !retracted.named_beside(self.storage.store().as_ref(), descriptor, source).await?
                            && content.index_sections(self.storage.store().as_ref(), table, descriptor, source, file_subjects).await? == Read::Clean
                        {
                            continue;
                        }
                        seen_metadata.insert(metadata.clone(), source);
                        let header = self.storage.units().header_of(&original).await?;
                        let reached_pages: BTreeSet<u32> = match data.map(|object| &object.reach) {
                            Some(Reach::Pages(pages)) => pages.clone(),
                            Some(Reach::Whole) => (0..header.page_count()).collect(),
                            Some(Reach::Untouched) | None => BTreeSet::new(),
                        };
                        let lost: BTreeSet<u32> = self.storage.units().keys().primary_keyring(&original, seal).await?
                            .lost_pages(sealed_pages).into_iter()
                            .filter(|page| swap_step::patch_original_page(reached_pages.contains(page), overlay.contains_key(page))).collect();
                        if !lost.is_empty() {
                            outcome.lost.insert(original, lost);
                            continue;
                        }
                        let site = FileView {
                            descriptor, trie: &trie, view: &view, metadata: &metadata, original: &original, seal, header: &header,
                            overlay: &overlay, reached: &reached_pages, table, seed, follows: &follows,
                        };
                        written.push(patcher.patch_file(
                            &site, file_subjects, erased.closed_units, source, &retracted, &routers, sealing.as_ref(), (issuer, erased.position), &mut leaves,
                        ).await?);
                    }
                }
            }
            if written.is_empty() {
                keys.publish().await?;
                continue;
            }
            let published = PublishedPatches::publish(&keys, issuer, erased.position).await?;
            let mut pieces = Pieces::of(written.into());
            while let Some(patch) = pieces.next(&mut attempt.held) {
                if !self.moves_on(attempt, patch.record.key()).await? { return Ok(SwapAttempt::MarginSpent); }
                for leaf in patch.pages {
                    let puncture = puncture(&scope, &leaf.object, BTreeSet::from([leaf.page]), false);
                    let successor = PageSuccessor { page: leaf.page, successor: published.successor(&leaf.patch, leaf.patch_page), over: leaf.over };
                    add_edit(&mut edits, leaf.object, leaf.seal, ObjectChange::Successors { successors: NonEmptySuccessors::one(successor), puncture })?;
                }
                let whole = |object: &ObjectKey| puncture(&scope, object, BTreeSet::new(), true);
                let (metadata, metadata_seal, over) = patch.metadata;
                let (record, dependencies) = patch.record.published_dependencies(self.storage.store()).await?;
                if replacements.insert(record.clone(), dependencies).is_some() {
                    return Err(super::corrupt("Duplicate metadata patch in one swap"));
                }
                let puncture = whole(&metadata);
                let successor = PageSuccessor { page: 0, successor: published.successor(&record, 0), over };
                add_edit(&mut edits, metadata, metadata_seal, ObjectChange::Successors { successors: NonEmptySuccessors::one(successor), puncture })?;
                for (object, seal) in patch.derived {
                    if let Some(puncture) = whole(&object) {
                        if seal.ring() != metadata_seal.ring() { after_metadata.insert(object.clone()); }
                        add_edit(&mut edits, object, seal, ObjectChange::Puncture(puncture))?;
                    }
                }
                outcome.patched += 1;
                outcome.index_sections += patch.sections;
            }
        }
        for ring in prior_publishers {
            self.require_publisher(ring).await?;
        }
        for edit in edits.into_values() {
            outcome.punctured += usize::from(edit.punctures());
            by_ring.entry(edit.seal.ring()).or_default().push(edit);
        }
        for (&ring, edits) in &by_ring {
            let names = self.storage.units().keys().named_objects(ring).await?
                .ok_or_else(|| super::corrupt("Erase placement has no published keyring"))?;
            let mut pieces = Pieces::of(edits.iter().collect());
            while let Some(edit) = pieces.next(&mut attempt.held) {
                if !self.moves_on(attempt, &edit.object).await? { return Ok(SwapAttempt::MarginSpent); }
                if names.get(&u32::from(edit.seal.object)).map(String::as_str) != Some(edit.object.as_str())
                    || self.storage.units().seal_of(&edit.object).await? != edit.seal
                {
                    return Err(super::corrupt("Erase placement disagrees with the keyring or physical header"));
                }
            }
        }
        let ring_edits = RingSwap::ordered(by_ring, &after_metadata, replacements)?;
        // The end stays from here on: the intent names it, and a disposal closes the swaps of a dead attempt through it.
        let generation = NonZeroU64::new(attempt.uploads.lease_expires())
            .ok_or_else(|| Anomaly::from_code(crate::errors::ERASE_JOB, "An erase swap requires a leased attempt"))?;
        intent.announce(self.storage.store(), generation, ring_edits.iter().map(|(ring, _)| *ring).collect()).await?;
        if !ring_edits.is_empty() {
            // A row that an audit still reaches after publication is rewritten all the same. The answer stays.
            if let Some(archive) = self.storage.purge_archive()
                && archive.read(issuer, erased.position).await?.is_some()
                && !EraseProgressRecords::new(self.storage.store().as_ref(), self.storage.domain_name())
                    .evidence(issuer, erased.position).await?.audits.still_reached()
            {
                return Err(rtdb_erase_ledger::retirement::erase_retired());
            }
        }
        if swap_w41_step::probes_cohort(ring_edits.len())
            && let Some(closed) = ClosedSwap::highest(self.storage.units(), &ring_edits, generation).await
        {
            return Ok(SwapAttempt::Closed(closed));
        }
        // Every member that the plan saw has resolved the erase, so this swap takes the postings. One may have joined since.
        if super::taken_step::recheck_postings(erased.leaves_postings, ring_edits.len()) { wait.require_nobody().await?; }
        attempt.swapped = true;
        let mut landed = LandedSwaps::default();
        let mut ambiguous = BTreeSet::new();
        for (ring, swap) in &ring_edits {
            let admission = self.time.witness_scope().await.and_then(|now| admit_swap(attempt.held.until(), now.witnessed_upper()));
            if !matches!(admission, Ok(SwapAdmission::Send)) {
                self.settle_partial_swap(issuer, erased.position, &attempt.uploads, &landed, &ambiguous).await;
                return admission.map(|_| SwapAttempt::MarginSpent);
            }
            match landed.commit(self.storage.units(), *ring, generation, &swap.edits, &swap.dependencies).await {
                Ok(KeyringCommit::InStep | KeyringCommit::NoEdits) => {
                    self.above_closed.observe_landed(generation.get());
                }
                Ok(KeyringCommit::Behind) => {
                    // A fallback read can still miss the new successor. Retain its
                    // claim until collection can close and follow before probing reach.
                    ambiguous.extend(swap.dependencies.iter().cloned());
                    if swap_step::requires_publisher(after_metadata.len(), swap.dependencies.len())
                        && let Err(error) = self.require_publisher(*ring).await
                    {
                        self.settle_partial_swap(issuer, erased.position, &attempt.uploads, &landed, &ambiguous).await;
                        return Err(error);
                    }
                }
                Err(rtdb_blob::error::Error::SwapGenerationClosed { key, closed_through }) => {
                    let mut closed = ClosedSwap { key, closed_through };
                    if let Some(peer) = ClosedSwap::highest(self.storage.units(), &ring_edits, generation).await {
                        closed.observe(peer.closed_through, || peer.key);
                    }
                    self.settle_partial_swap(issuer, erased.position, &attempt.uploads, &landed, &ambiguous).await;
                    return Ok(SwapAttempt::Closed(closed));
                }
                Err(error) => {
                    if swap_step::retain_dependencies(
                        error.is_unknown_write(),
                        matches!(error, rtdb_blob::error::Error::CorruptUnit { .. } | rtdb_blob::error::Error::KeyHomeDamaged { .. }),
                    ) {
                        // Separate successor reads and a live ring cannot witness this CAS.
                        // Keep its entire dependency set until generation closure and follow.
                        ambiguous.extend(swap.dependencies.iter().cloned());
                    }
                    self.settle_partial_swap(issuer, erased.position, &attempt.uploads, &landed, &ambiguous).await;
                    return Err(error.into());
                }
            }
        }
        if ambiguous.is_empty() {
            attempt.uploads.release_landed(&landed, &ambiguous).await?;
        } else {
            self.try_settle_partial_swap(issuer, &attempt.uploads, &landed, &ambiguous).await?;
        }
        Ok(SwapAttempt::Done(outcome))
    }

    async fn collect_fold_files(
        &self, due: &[&Member], tables: &[TableRef],
    ) -> Result<BTreeMap<ObjectKey, (Arc<publication::File>, BTreeSet<Vec<[u8; 16]>>)>> {
        let plan = ErasePlan::over(self.storage);
        let mut files = BTreeMap::new();
        for member in due {
            let follows = follows(member.database, &member.chain);
            for catalog in &plan.retained_catalogs(member).await? {
                let originals = catalog.with_successors(Arc::new(NoSuccessors));
                for table in tables {
                    if catalog.table_catalog().entry(table).is_none() { continue; }
                    for file in originals.erasure_tries(table).await?.files() {
                        let Some((metadata, _, _)) = sealed_object(file.descriptor.metadata.as_ref())? else { continue };
                        let (_, readers) = files.entry(metadata).or_insert_with(|| (Arc::clone(&file.descriptor), BTreeSet::new()));
                        readers.insert(follows.clone());
                    }
                }
            }
        }
        Ok(files)
    }

    /// Folds each long successor chain of a file that a root of `due` names, so that this erase's own links fit. `false`: the
    /// attempt is spent.
    async fn fold_chains(&self, issuer: Uuid, due: &[&Member], members: &[Member], tables: &[TableRef], attempt: &mut Attempt) -> Result<bool> {
        let files = self.collect_fold_files(due, tables).await?;
        let mut followers = Followers::of(members);
        let mut pieces = Pieces::of(files.into_iter().collect());
        while let Some((metadata, (file, readers))) = pieces.next(&mut attempt.held) {
            if !self.moves_on(attempt, &metadata).await? { return Ok(false); }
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
        for artefact in &descriptor.artefacts {
            if !view.artefacts.contains(artefact) { view.artefacts.push(artefact.clone()); }
        }
        for backfill in &descriptor.index_backfills {
            if !view.index_backfills.contains(backfill) { view.index_backfills.push(backfill.clone()); }
        }
        Ok(())
    }

    /// The derived files each file view carries, by its data and metadata keys, across every member of `reading` whose
    /// view it is: one patch of the view is followed by all of them, so it drops what any of them shows, a derived file
    /// a fork child published on a file it inherited included.
    async fn carried(&self, reading: &[&Member], tables: &[TableRef]) -> Result<BTreeMap<(ObjectKey, ObjectKey), CarriedFiles>> {
        let plan = ErasePlan::over(&self.storage);
        let mut carried: BTreeMap<(ObjectKey, ObjectKey), CarriedFiles> = BTreeMap::new();
        for member in reading {
            for catalog in &plan.retained_catalogs(member).await? {
                for table in tables {
                    if catalog.table_catalog().entry(table).is_none() { continue; }
                    for entry in catalog.erasure_tries(table).await?.files() {
                        Self::merge_carried_descriptor(&mut carried, &entry.descriptor)?;
                    }
                }
            }
        }
        Ok(carried)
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
        let witnessed = self.time.witness_scope().await;
        let progress = EraseProgressRecords::new(marking, domain);
        let sample = witnessed.ok();
        let witness = sample.map(|now| Witness { lower: now.lower(), upper: now.upper() });
        let verdict = match sample {
            Some(now) => {
                let wait = u64::try_from(now.key_lease_wait().as_micros()).unwrap_or(u64::MAX);
                judge_deadline(erase_by.before_at_the_earliest(wait), witness)
            }
            None => DeadlineVerdict::Unjudged,
        };
        self.record_judgement(&progress, issuer, position, (verdict, witness), unjudged, outcome).await
    }

    /// Records what the deadline judgement said: a landing that no witness judged stays for a later pass, and any other answer
    /// settles this pass's landing and every earlier one.
    async fn record_judgement(
        &self, progress: &EraseProgressRecords<'_>, issuer: Uuid, position: u64, (verdict, witness): (DeadlineVerdict, Option<Witness>),
        unjudged: Vec<String>, outcome: &mut EraseOutcome,
    ) -> Result<()> {
        if let Some(kind @ IncidentKind::PunctureUnjudged) = classify_deadline_incident(verdict) {
            if swap_w31_step::records_landing(outcome.punctured) {
                let landing = format!("{:032x}", u128::from_be_bytes(rand_landing()?));
                progress.write(issuer, position, &EraseProgress::Landed { landing }).await?;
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
        for landing in unjudged {
            progress.write(issuer, position, &EraseProgress::Judged { landing }).await?;
        }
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
            if !swap_step::sketch_object_eligible(chosen.is_some(), rtdb_unit_store::unit_name::is_unit(&object)) {
                continue;
            }
            let Some(puncture) = chosen else { continue };
            match self.storage.store().read_object(&object, ObjectRead::Whole).await {
                Ok(_) => {}
                Err(rtdb_blob::error::Error::KeyPunctured { .. }) => continue,
                Err(error) => return Err(error.into()),
            }
            let seal = self.storage.units().seal_of(&object).await?;
            edits.entry(seal.ring()).or_default().push(ObjectErasure::puncture(object, seal, puncture));
            outcome.punctured += 1;
            outcome.sketch_pages += 1;
        }
        Ok(())
    }
}

async fn verify_repair_target(reader: &super::PrimarySuccessors, target: &PatchPage) -> Result<()> {
    let header = reader.0.units.header_of(&target.patch).await?;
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
        let Some((key, seal, _)) = metadata else { break };
        let Some(link) = reader.successor(&key, seal, 0).await? else { break };
        let patch = super::read_metadata_patch(reader.0.store.as_ref(), &link).await?;
        let next = patch.overlay.map(|overlay| overlay.get(&page).cloned());
        follow_link((&mut prior, &mut edge), patch.file.data.is_some(), next, (seal.ring(), link), existing, target);
        metadata = sealed_object(patch.file.metadata.as_ref())?;
        if metadata.as_ref().is_some_and(|(key, _, _)| key == selected) {
            return repaired_edge(reader, edge, target, issuer, domain).await;
        }
    }
    Err(super::corrupt("Overlay repair has no selected metadata publisher"))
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
    if link.scope != issuer.into_bytes() || !swap_w31_step::links_metadata(link.page, link.segment)
        || ![link.patch.as_str(), target.patch.as_str()].into_iter().all(|key| {
            patches.name(key).is_some() && super::condemned_by(key) == Some((issuer, link.segment))
        })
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
fn rand_landing() -> Result<[u8; 16]> {
    let mut landing = [0; 16];
    rtdb_effects::entropy::fill_random_bytes(&mut landing);
    Ok(landing)
}

#[tokio::test]
async fn partial_swap_protects_the_entire_metadata_replacement_or_refuses_cleanup() {
    use rtdb_value::object::PhysicalObjectName;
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
fn admit_swap(deadline: WitnessedDeadline, upper: WitnessedUpper) -> Result<SwapAdmission> {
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

#[tokio::test]
async fn discard_refuses_a_ring_that_also_covers_another_unit() {
    let store = rtdb_unit_store::memory::writer();
    let keys = PublicationKeys::new(Arc::clone(store.keys()), rtdb_keys::names::LineageId([1; 16]));
    let object = ObjectKey::new("~objects/a/kept").unwrap();
    let seal = keys.assign(&object).await.unwrap().seal;
    keys.publish().await.unwrap();
    let claims = |others| RingClaims::read(others, rtdb_blob::Observed::now());
    let refusal = retire_discarded(&store, seal.ring(), &[], claims(false)).await.unwrap_err();
    assert_eq!(refusal.code, rtdb_blob::error::IMMUTABLE_OBJECT_CONFLICT);
    let claimed = retire_discarded(&store, seal.ring(), &[], claims(true)).await.unwrap_err();
    assert_eq!(claimed.code, rtdb_blob::error::KEY_HOME_BUSY);
    assert_eq!(store.keys().settle(seal.ring()).await.unwrap(), KeyringRegions::Live);
}

#[test]
fn swap_needs_a_strict_remaining_upload_margin() {
    let margin = i64::try_from(SWAP_LEASE_MARGIN.as_micros()).unwrap();
    let deadline = WitnessedDeadline::from_micros(margin + 100);
    let at = |micros| WitnessedUpper::from_widened(Timestamp(micros));
    assert_eq!(admit_swap(deadline, at(99)).unwrap(), SwapAdmission::Send);
    for upper in [100, 101, margin + 99, margin + 100, margin + 101, 9 * margin] {
        assert_eq!(admit_swap(deadline, at(upper)).unwrap(), SwapAdmission::Rebuild);
    }
    let overflow = admit_swap(WitnessedDeadline::from_micros(i64::MAX), at(i64::MAX - 1)).unwrap_err();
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
        Err(rtdb_blob::error::Error::SwapGenerationClosed { closed_through: 26, .. })));
    assert_eq!(landed.objects(), &held, "a refused swap holds nothing");
    let (first, published) = &targets[0];
    let edit = &published.edits[0];
    assert!(!edit.punctures());
    assert_eq!(units.keys().primary_keyring(&edit.object, edit.seal).await.unwrap().successors(0).cloned().collect::<Vec<_>>(), vec![link]);
    units.keys().close_swaps(*first, generation).await.unwrap().unwrap();
    assert!(matches!(units.erase(*first, generation, &published.edits).await,
        Err(rtdb_blob::error::Error::SwapGenerationClosed { closed_through: 26, .. })));
    job.advance(ClosedSwap::highest(&units, &targets, generation).await.unwrap(), 1).unwrap();
    for (ring, swap) in &targets {
        units.erase(*ring, NonZeroU64::new(job.lease(12)).unwrap(), &swap.edits).await.unwrap();
    }
}

#[test]
fn consecutive_erases_keep_the_highest_witness_and_reset_only_the_retry_count() {
    let mut job = SwapFloor::default();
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
        assert_eq!(error.kind, Kind::Conflict(ConflictKind::GenerationBelowFloor));
        assert_eq!(error.context["key"], "b");
        assert_eq!(error.context["closed_through"], floor);
    }
}

/// Unrun. An attempt that began before the ledger retired its erase sends nothing, and one for the next erase goes on.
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

#[tokio::test]
async fn an_attempt_announces_its_swaps_until_the_disposal_ends_the_erases_of_the_issuer() {
    use rtdb_unit_store::publication::ending::EndMark;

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
