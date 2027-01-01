//! Whether the log frames an erase covers are destroyed.
//!
//! An erase is logical once every member's mask admits it, and logged once every member's log carries its `Punctured`.
//! Only confirmed logical retirement covers the corresponding positions.
//! A pending request never establishes that history has been destroyed.

use rtdb_reclaim_ledger::deadline::RetirementClock;
use rtdb_log::{RtdbLog, State, StorageRefusal};
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_fold_persisted::durable_roots::{self, ColdRoot};
use rtdb_reclaim_ledger::deadline::Observation;
use rtdb_reclaim_ledger::collection::{Held, LogRetirement, RetainedFrame};

use super::{extent::{self, Evidence, Kept, LogState}, frame_bound::{BoundingRoot, Unbounded, bound}, *};
use crate::progress::{EraseEvidence, EraseProgress, EraseProgressRecords};
use crate::settlement::lost_regions::LostRegions;
use rtdb_erase_ledger::erase_ledger::PunctureLeft;
use rtdb_recovery_proof::replaced::ReplacedRegion;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod frames_step;
use frames_step::Hold;

/// How often what is still held is reviewed before the erase's deadline margin. A review itself wakes no
/// database.
const REVIEW: std::time::Duration = std::time::Duration::from_secs(60 * 60);

pub use rtdb_erase_ledger::purge::FramesHeld;

/// Where the destruction of one surface of a member stands, `H` naming what holds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing<H> {
    /// The destruction is recorded, or the erase's entry retired on a receipt that required it.
    Settled,
    Owed { held: H, erase_by: Timestamp, review: Timestamp, drive: Drive, late: bool },
}

pub use super::member_due::{Drive, FrameDrive, frame_drive_step};

pub type FrameStanding = Standing<FramesHeld>;

impl<H> Standing<H> {
    pub(super) fn owed(held: H, due: MemberDue, now: Observation) -> Self {
        let MemberDue { erase_by, due } = due;
        // The next review is armed by the one rule; refused past the timestamp range, the review
        // is where the work or the paging starts.
        let regular = rtdb_domain::lapse::arm(now.upper(), REVIEW).map(|next| next.0);
        let review = member_due::review(due, now.upper().0, regular);
        Self::Owed { held, erase_by, review: Timestamp(review.next), drive: review.drive, late: review.late }
    }
}

/// Judges the frames at or below `through` against the retirement of the log. A refusal carries the first frame that can still
/// be read, from that same observation.
pub(crate) fn frames_destroyed(through: u64, now: Observation, row: &LogRetirement) -> std::result::Result<(), RetainedFrame> {
    let first = row.first_retained(now);
    extent::destroyed(Evidence::Dropped { through, standing: first.position }).map(|_| ()).map_err(|_| first)
}

/// One reading of a member's log.
#[derive(Clone, Copy)]
struct SeenLog {
    state: LogState,
    /// The end that the state records. A log with a writer has none.
    through: Option<u64>,
    /// The first position above the installed root of a log with a writer. Only the next root lets those records go.
    open_from: Option<u64>,
}

impl SeenLog {
    /// Reads the log of `member`. The backend answers only for logs of its own scope, so no foreign log is judged.
    async fn read(log: &dyn RtdbLog, member: Uuid) -> Result<Self> {
        let id = DatabaseId::from(member);
        let Some(state) = log.state(id).await.map_err(StorageRefusal::anomaly)? else {
            return Ok(Self { state: LogState::Absent, through: None, open_from: None });
        };
        Self::present(log, id, state).await
    }

    async fn present(log: &dyn RtdbLog, id: DatabaseId, state: State) -> Result<Self> {
        let (state, through) = match state {
            State::Writing(_) => return Self::writing(log, id).await,
            State::Parked { through, .. } => (LogState::Parked, through.0),
            State::Closed { through } => (LogState::Ended { empty: frames_step::ended_empty(through.0) }, through.0),
            State::Lost { through } => (LogState::Lost, through.0),
        };
        Ok(Self { state, through: Some(through), open_from: None })
    }

    async fn writing(log: &dyn RtdbLog, id: DatabaseId) -> Result<Self> {
        let root = log.durable_root(id).await.map_err(StorageRefusal::anomaly)?;
        let open_from = Some(root.map_or(1, |root| rtdb_storage_encoding::counter::next_or_last(root.cursor().through().0)));
        Ok(Self { state: LogState::Serving, through: None, open_from })
    }
}

/// A record that every key of a log through `end` is destroyed, with its leases judged at `now`.
fn whole(end: u64, leases: rtdb_reclaim_ledger::deadline::Deadline, now: Observation) -> extent::Whole {
    extent::Whole { end, leased: leases.judge(now) != Verdict::Past }
}

/// What the evidence shows, or what holds the frames.
fn shown(evidence: Evidence) -> std::result::Result<u64, FramesHeld> {
    extent::destroyed(evidence).map_err(|kept| held_by(frames_step::kept_hold(matches!(kept, Kept::Leased))))
}

/// A finding of the rules, as progress records it.
fn held_by(hold: Hold) -> FramesHeld {
    frames_step::project_hold(hold, FramesHeld::Unpublished, FramesHeld::Unrewritten, FramesHeld::OpenSegment,
        FramesHeld::Undropped, FramesHeld::KeyTombstone, FramesHeld::KeyLease)
}

/// What holds the first frame that the retirement of the log keeps.
fn standing_held(open_from: Option<u64>, first: RetainedFrame) -> FramesHeld {
    match first.held {
        Held::Retiring => FramesHeld::KeyTombstone,
        Held::Kept => held_by(frames_step::kept_segment(open_from, first.position)),
    }
}

pub(crate) use crate::settlement::lost_databases;

impl ErasureStorage {
    /// Writes progress facts about erases of `issuer`, each with its position, under the issuer's publication keyring.
    pub(super) async fn record_progress(&self, issuer: Uuid, facts: &[(u64, EraseProgress)]) -> Result<()> {
        if facts.is_empty() { return Ok(()); }
        let (marks, marking) = self.issuer_marks(issuer).await?;
        let records = EraseProgressRecords::new(marking.as_ref(), self.domain_name());
        for (position, fact) in facts { records.write(issuer, *position, fact).await?; }
        marks.publish().await?;
        Ok(())
    }

    /// Writes the marker again that the writers of the family find the punctures of an erase by.
    async fn mark_punctured(&self, issuer: Uuid, position: u64) -> Result<()> {
        let (marks, marking) = self.issuer_marks(issuer).await?;
        erase_ledger::record_punctured(marking.as_ref(), self.domain_name(), issuer, position).await?;
        marks.publish().await?;
        Ok(())
    }

    /// The store that seals what the erase job of `issuer` writes, with the keyring to publish afterwards.
    pub(in crate::passes) async fn issuer_marks(&self, issuer: Uuid) -> Result<(Arc<PublicationKeys>, Arc<UnitStore>)> {
        let plan = ErasePlan::over(self);
        let lineage = match plan.member(issuer).await? {
            Some(own) => self.open_head(&own.catalog)?.map(|meta| meta.lineage_id()),
            None => None,
        };
        let lineage = match lineage {
            Some(lineage) => lineage,
            None => {
                // A dropped issuer whose own roots have already been swept keeps its lineage secret until Gone.
                let founder = rtdb_unit_store::birth_records::lineage_of(self.store().as_ref(), issuer).await
                    .map_err(|_| Anomaly::from_code(crate::errors::ERASE_PROGRESS,
                        "The issuer has no root or lineage to record a member's destruction under"))?;
                rtdb_keys::names::LineageId(*founder.as_bytes())
            }
        };
        let marks = Arc::new(PublicationKeys::new(Arc::clone(self.units().keys()), lineage));
        let marking = self.units().sealing(Arc::clone(&marks),
            rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(self.store()), issuer, 0));
        Ok((marks, marking))
    }
}

impl Collector {
    /// Whether a region that the issuer's family was imported from still holds what the erase at `position` covers. A
    /// receipt waits for that alone once this storage domain owes nothing, so somebody has to look near the deadline. The
    /// disposal of an ended issuer names the regions itself.
    pub async fn review_lost_regions(&self, issuer: Uuid, position: u64) -> Result<Standing<Vec<ReplacedRegion>>> {
        let Some((entry, _)) = self.reviewed(issuer, position).await? else { return Ok(Standing::Settled) };
        let store = self.storage.store().as_ref();
        if CollectionRecords::new(store).disposal_admitted(issuer).await? { return Ok(Standing::Settled); }
        let outstanding = LostRegions::read(store, issuer).await?.outstanding;
        if outstanding.is_empty() { return Ok(Standing::Settled); }
        Ok(Standing::owed(outstanding, MemberDue::of(&entry, issuer), self.time.observe().await?))
    }

    /// Tells an operator of an erase that waits for `regions` within its deadline margin. That is no failure of the review:
    /// somebody may have to keep what is there, RTDB does not know, and no repeat of the review ends the wait.
    pub fn raise_lost_regions(&self, issuer: Uuid, position: u64, erase_by: Timestamp, regions: Vec<ReplacedRegion>) {
        ErasureIncident::LostRegionHeld { database: issuer, erase: Some((position, erase_by)), regions }.raise(self.storage.incidents());
    }

    /// A missing entry cannot end a timer without retirement or settled issuer disposal.
    pub(super) async fn reviewed(&self, issuer: Uuid, position: u64) -> Result<Option<(erase_ledger::Entry, EraseEvidence)>> {
        let (store, domain) = (self.storage.store().as_ref(), self.storage.domain_name());
        match erase_ledger::written_entry(store, domain, issuer, position).await {
            Ok(Some(entry)) => self.review_evidence(issuer, position, entry).await,
            Ok(None) => self.missing_erase(issuer, position).await,
            Err(error) if error.code == rtdb_erase_ledger::errors::ERASE_RETIRED => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn review_evidence(
        &self, issuer: Uuid, position: u64, entry: erase_ledger::Entry,
    ) -> Result<Option<(erase_ledger::Entry, EraseEvidence)>> {
        let (store, domain) = (self.storage.store().as_ref(), self.storage.domain_name());
        if entry.recovery_bucket.as_deref() != store.recovery_bucket() {
            return Err(Anomaly::from_code(crate::errors::ERASE_RECOVERY_BEHIND, "The erase recovery medium is unavailable"));
        }
        Ok(Some((entry, EraseProgressRecords::new(store, domain).evidence(issuer, position).await?)))
    }

    async fn missing_erase(&self, issuer: Uuid, position: u64) -> Result<Option<(erase_ledger::Entry, EraseEvidence)>> {
        let store = self.storage.store().as_ref();
        if let Some(disposal) = CollectionRecords::new(store).disposal_settled(issuer).await?
            && disposal.lease_deadline.judge(self.time.observe().await?) == Verdict::Past
        {
            return Ok(None);
        }
        Err(Anomaly::from_code(rtdb_log::errors::LOG_UNAVAILABLE,
            format!("No entry or completed retirement for erase {position} of {issuer}")))
    }

    /// Records the destruction of the frames of `member` at or before the erase at `position` of `issuer` once the
    /// retirement of the log proves it, and otherwise says what holds them. A log whose frames are destroyed still owes the record of
    /// the punctures ([`Self::unlogged`]). Wakes no database.
    pub async fn review_frames(&self, log: &dyn RtdbLog, member: Uuid, issuer: Uuid, position: u64) -> Result<FrameStanding> {
        let Some((entry, evidence)) = self.reviewed(issuer, position).await? else { return Ok(FrameStanding::Settled) };
        if evidence.frames_destroyed(member) {
            return self.unlogged(log, member, issuer, position, &entry, &evidence).await;
        }
        self.review_retirement(log, member, issuer, position, &entry, &evidence).await
    }

    async fn review_retirement(
        &self, log: &dyn RtdbLog, member: Uuid, issuer: Uuid, position: u64, entry: &erase_ledger::Entry, evidence: &EraseEvidence,
    ) -> Result<FrameStanding> {
        // The witness is read before the log: a frame above a closed log is appended after this read, so it is later
        // than the witnessed time. Read the other way round, a frame committed between the two could be earlier.
        let now = self.time.observe().await?;
        let seen = SeenLog::read(log, member).await?;
        let covered = evidence.covered_from.get(&member).copied();
        let held = match self.frames_through(member, seen, (issuer, position, entry.t_e), covered, now).await? {
            Ok(through) => {
                self.record(issuer, position, &EraseProgress::FramesDestroyed {
                    db: *member.as_bytes(), through, at_micros: now.upper().0,
                }).await?;
                return self.unlogged(log, member, issuer, position, entry, evidence).await;
            }
            Err(held) => held,
        };
        if frames_step::is_news(evidence.frames_held(member).map(|(_, found)| found == held)) {
            self.record_held(issuer, position, member, held, now).await;
        }
        Ok(Standing::owed(held, MemberDue::of(entry, member), now))
    }

    /// Records what holds the frames of `member`. The finding only explains the pending receipt, so failing to store it must
    /// not stop the review that raises it.
    async fn record_held(&self, issuer: Uuid, position: u64, member: Uuid, held: FramesHeld, now: Observation) {
        let finding = EraseProgress::FramesHeld { db: *member.as_bytes(), held, since_micros: now.upper().0 };
        if let Err(error) = self.record(issuer, position, &finding).await {
            tracing::warn!(%issuer, position, database = %member, ?held, code = error.code.name,
                "Could not record what holds an erase's log frames");
        }
    }

    /// Whether the log of a member whose frames are destroyed still owes the record of the punctures. The receipt waits for it,
    /// and a parked member appends nothing until it is woken. A marker that is lost is written again here, once no send can
    /// land after it, because the writer finds its debt by that marker alone. A log that ended takes no record, so its own
    /// disposal settles this.
    async fn unlogged(
        &self, log: &dyn RtdbLog, member: Uuid, issuer: Uuid, position: u64, entry: &erase_ledger::Entry, evidence: &EraseEvidence,
    ) -> Result<FrameStanding> {
        let left = self.puncture_left(issuer, position, member, evidence).await?;
        if left == PunctureLeft::Nothing { return Ok(Standing::Settled); }
        let state = SeenLog::read(log, member).await?.state;
        let ended = (state != LogState::Absent).then(|| extent::is_over(state));
        if !frames_step::takes_record(ended) { return Ok(Standing::Settled); }
        if frames_step::rewrites_marker(left == PunctureLeft::MarkerAndRecord, evidence.recovery_settled()) {
            self.storage.mark_punctured(issuer, position).await?;
        }
        Ok(Standing::owed(FramesHeld::Unlogged, MemberDue::of(entry, member), self.time.observe().await?))
    }

    async fn puncture_left(&self, issuer: Uuid, position: u64, member: Uuid, evidence: &EraseEvidence) -> Result<PunctureLeft> {
        crate::settlement::puncture_left(self.storage.store().as_ref(), self.storage.domain_name(), issuer, position, member, evidence).await
    }

    /// Whether the log of `member` still owes the record of the punctures of the erase at `position` of `issuer`. A writer
    /// appends it with the root that it publishes when it parks.
    pub async fn owes_puncture_record(&self, issuer: Uuid, position: u64, member: Uuid) -> Result<bool> {
        let Some((_, evidence)) = self.reviewed(issuer, position).await? else { return Ok(false) };
        Ok(self.puncture_left(issuer, position, member, &evidence).await? != PunctureLeft::Nothing)
    }

    /// The position that bounds the member's frames the erase covers, once every one of them is destroyed.
    async fn frames_through(
        &self, member: Uuid, seen: SeenLog, erase: (Uuid, u64, Timestamp), covered: Option<u64>, now: Observation,
    ) -> Result<std::result::Result<u64, FramesHeld>> {
        let through = self.destroyed_extent(member, seen, erase, covered, now).await?;
        // The other keys of the member, those of its keyrings, have leases of their own.
        if through.is_ok() && CollectionRecords::new(self.storage.store().as_ref())
            .retired_key_leases(member).await?.holds_unbounded(now)
        {
            return Ok(Err(FramesHeld::KeyLease));
        }
        Ok(through)
    }

    /// The lowest published root that bounds the frames of `member` the erase covers. One whose object does not open is
    /// passed over: a higher root then bounds more frames, and with none the erase waits.
    async fn bounding_root(&self, member: Uuid, (issuer, position, t_e): (Uuid, u64, Timestamp)) -> Result<Option<BoundingRoot>> {
        let roots = self.reaching_roots(member, t_e).await?;
        if roots.is_empty() { return Ok(None); }
        let cache = crate::storage::page_cache(self.storage.options());
        let resolutions = self.resolutions(member, issuer, position).await?;
        self.first_bound(member, roots, t_e, &cache, &resolutions).await
    }

    async fn first_bound(
        &self, member: Uuid, roots: Vec<(u64, Timestamp, [u8; 32])>, t_e: Timestamp,
        cache: &Arc<rtdb_fold_persisted::catalog::PageCache>, resolutions: &super::images::Resolutions,
    ) -> Result<Option<BoundingRoot>> {
        for (through, time, digest) in roots {
            let Some(image) = self.root_image(member, through, digest, cache).await? else { continue };
            let judged = BoundingRoot::judge(through, time.0, t_e.0, super::images::image_version(&image), resolutions.order(&image));
            if judged.is_some() { return Ok(judged); }
        }
        Ok(None)
    }

    /// The published roots of `member` that reach the time of the erase, the lowest first: how far each goes, its time and its
    /// digest.
    async fn reaching_roots(&self, member: Uuid, t_e: Timestamp) -> Result<Vec<(u64, Timestamp, [u8; 32])>> {
        let store = self.storage.store().as_ref();
        let published = super::super::collection::read_cut(store, member).await?.published;
        let mut roots: Vec<_> = durable_roots::root_objects(store, member).await?.into_iter()
            .filter_map(|(_, root)| Self::published_bound(root.ok()?, t_e, &published)).collect();
        roots.sort_unstable_by_key(|&(through, ..)| through);
        Ok(roots)
    }

    fn published_bound(
        root: ColdRoot, t_e: Timestamp, published: &BTreeSet<(u64, [u8; 32])>,
    ) -> Option<(u64, Timestamp, [u8; 32])> {
        match root {
            ColdRoot::Root(root) => {
                let (through, time, digest) = (root.root_publish.through.0, root.root_publish.t_through, root.root_publish.root);
                frames_step::may_bound(time.0, t_e.0, published.contains(&(through, digest))).then_some((through, time, digest))
            }
            ColdRoot::Empty { .. } | ColdRoot::Fork(_) | ColdRoot::Imported(_) => None,
        }
    }

    async fn destroyed_extent(
        &self, member: Uuid, seen: SeenLog, erase: (Uuid, u64, Timestamp), covered: Option<u64>, now: Observation,
    ) -> Result<std::result::Result<u64, FramesHeld>> {
        let records = CollectionRecords::new(self.storage.store().as_ref());
        let state = seen.state;
        if let Some(disposal) = records.disposal_settled(member).await? {
            return Ok(shown(Evidence::Disposed(whole(disposal.end, disposal.lease_deadline, now))));
        }
        let row = records.log_retirement(member).await?;
        if let Some(retired) = Self::whole_retirement(state, &row, now) { return Ok(shown(retired)); }
        // The lost segment may hold frames past the recorded end, so only the destruction of the whole log counts.
        if state == LogState::Lost { return Ok(Err(self.loss_held(member, &row).await?)); }
        self.retired_extent(member, seen, &row, erase, covered, now).await
    }

    fn whole_retirement(state: LogState, row: &LogRetirement, now: Observation) -> Option<Evidence> {
        if !extent::is_over(state) { return None; }
        let end = row.ended_at()?;
        let until = row.unreadable_from(end)?;
        Some(Evidence::Retired { log: state, whole: whole(end.0, until, now) })
    }

    /// What holds the frames of a lost log that can still be read.
    async fn loss_held(&self, member: Uuid, row: &LogRetirement) -> Result<FramesHeld> {
        let records = CollectionRecords::new(self.storage.store().as_ref());
        if !records.has_final_retirement(member).await? && !records.is_disposed(member).await? {
            return Ok(FramesHeld::LossUnreleased);
        }
        Ok(held_by(frames_step::lost_hold(row.ended_at().is_some())))
    }

    fn unwritten_extent(seen: SeenLog, lower: i64, erased: i64, row: &LogRetirement) -> std::result::Result<u64, FramesHeld> {
        // A writer parks above position 0 only, so a parked log that ends there still has the root of its birth.
        let rooted = seen.through.is_some_and(|through| through > 0);
        shown(Evidence::Unwritten { log: seen.state, lower, erased, given_up: *row != LogRetirement::default(), rooted })
    }

    /// The extent that the retirement of the member's log shows, up to the bound of what the erase covers.
    async fn retired_extent(
        &self, member: Uuid, seen: SeenLog, row: &LogRetirement, erase: (Uuid, u64, Timestamp),
        covered: Option<u64>, now: Observation,
    ) -> Result<std::result::Result<u64, FramesHeld>> {
        let (lower, erased) = (now.lower().0, erase.2.0);
        if let Ok(none) = Self::unwritten_extent(seen, lower, erased, row) {
            return Ok(Ok(none));
        }
        let closed = seen.through.and_then(|through| extent::closed_end(seen.state, through, lower, erased));
        // A control record carries no commit time. One above the bound was appended after the member resolved the erase, and
        // a catalog publication planned before the rewrite can still repeat the row bounds and unit filter of a file the
        // erase reached. The first covered root holds no such file, so nothing after it repeats them.
        let through = match bound(self.bounding_root(member, erase).await?, closed, covered) {
            Ok(through) => through,
            Err(why) => return Ok(Err(held_by(frames_step::unbounded_hold(matches!(why, Unbounded::Unrewritten))))),
        };
        Ok(frames_destroyed(through, now, row).map(|()| through)
            .map_err(|first| standing_held(seen.open_from, first)))
    }

    /// Writes one progress fact about the erase at `position` under the issuer's publication keyring.
    pub(super) async fn record(&self, issuer: Uuid, position: u64, fact: &EraseProgress) -> Result<()> {
        self.storage.record_progress(issuer, &[(position, fact.clone())]).await
    }

    /// Raises the incident of frames still held within the deadline margin, and answers the error the review fails with.
    pub async fn raise_frames_held(
        &self, issuer: Uuid, position: u64, database: Uuid, erase_by: Timestamp, held: FramesHeld, code: Option<String>,
    ) -> Anomaly {
        let damaged = self.damaged_roots(database).await;
        let incident = ErasureIncident::FramesHeldLate { issuer, position, database, erase_by, held, damaged, code };
        incident.raise(self.storage.incidents());
        ErasureIncident::failure(&[incident])
    }
}
