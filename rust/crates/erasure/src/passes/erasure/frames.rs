//! Whether the log frames an erase covers are destroyed.
//!
//! An erase is logical once every member's mask admits it, and logged once every member's log carries its `Punctured`.
//! Neither destroys a frame written before it: that takes a covered drop of each segment holding one, with the segment
//! key tombstoned in both regions and its leases past. A pending journal row proves no drop.
//! A settled disposal, whole-log retirement or declared-loss settlement can cover the whole member log.
//!
//! The birth root of a filtered fork keeps the fork's selection, sealed under the key of the birth record. It names rows, so
//! it counts as a frame of the member: no answer here settles an erase while it opens ([`Collector::selection_held`]).

use logkeeper_contract::{Head, Lsn, Refusal, Versioned};
use rtdb_fold_persisted::durable_roots::{self, ColdRoot, staged_selection::StagedSelection};
use rtdb_log::{DatabaseLog, Witnessed, database_scope::HeldSegment};
use rtdb_reclaim_ledger::collection::{LostLog, SegmentRetirement, segment_collection_frontier};

use super::{drops, extent::{self, Evidence, Kept, LogState}, frame_bound::{BoundingRoot, Unbounded, bound}, *};
use crate::progress::{EraseEvidence, EraseProgress, EraseProgressRecords};
use crate::settlement::lost_regions::LostRegions;
use rtdb_erase_ledger::erase_ledger::PunctureLeft;
use rtdb_lineage::lineage_secrets::ReplacedRegion;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod frames_step;
use frames_step::{Hold, Segment};

/// How often what is still held is reviewed before the erase's deadline margin. A review itself wakes no
/// database.
const REVIEW: std::time::Duration = std::time::Duration::from_secs(60 * 60);

pub use rtdb_typed::purge::FramesHeld;

/// Where the destruction of one surface of a member stands, `H` naming what holds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing<H> {
    /// The destruction is recorded, or the erase's entry retired on a receipt that required it.
    Settled,
    Owed { held: H, erase_by: Timestamp, review: Timestamp, drive: Drive, late: bool },
}

pub use super::member_due::Drive;

pub type FrameStanding = Standing<FramesHeld>;

impl<H> Standing<H> {
    pub(super) fn owed(held: H, due: MemberDue, now: Witnessed) -> Self {
        let MemberDue { erase_by, due } = due;
        // The next review is armed by the one rule; refused past the timestamp range, the review
        // is where the work or the paging starts.
        let regular = rtdb_value::lapse::arm(now.upper(), REVIEW).map(|next| next.0);
        let review = member_due::review(due, now.upper().0, regular);
        Self::Owed { held, erase_by, review: Timestamp(review.next), drive: review.drive, late: review.late }
    }
}

/// Judges the frames at or below `through` against the drop journal.
/// A refusal carries the first undestroyed position from that same observation.
pub(crate) fn frames_destroyed(
    through: u64, now: Witnessed, retirements: &[(Uuid, SegmentRetirement)],
) -> std::result::Result<(), (FramesHeld, Lsn)> {
    let undestroyed = segment_collection_frontier(now, retirements);
    drops::judge(through, undestroyed.0, retirements, |until| until.judge(now) == DeadlineVerdict::Past).map_err(|held| {
        let held = match held {
            drops::Held::Tombstone => FramesHeld::KeyTombstone,
            drops::Held::Lease => FramesHeld::KeyLease,
            drops::Held::Undropped => FramesHeld::Undropped,
        };
        (held, undestroyed)
    })
}

/// What `head` says of its log.
fn log_state(head: Option<&Head>) -> LogState {
    use logkeeper_contract::{EndCause, RootBasis};
    match head {
        None => LogState::Absent,
        Some(Head::Hot { .. }) => LogState::Serving,
        Some(Head::Cold(..)) => LogState::Parked,
        Some(Head::End { cause: EndCause::Lost { .. }, .. }) => LogState::Lost,
        Some(Head::End { cause: EndCause::Split { .. }, .. }) => LogState::Ended { empty: false },
        Some(Head::End { cause: EndCause::Terminal { last, .. }, basis, .. }) => LogState::Ended {
            empty: frames_step::ended_empty(last.is_some(), matches!(basis, RootBasis::Empty | RootBasis::Fork { .. })),
        },
    }
}

/// A record that every key of a log through `end` is destroyed, with its leases judged at `now`.
fn whole(end: u64, leases: rtdb_log::WitnessedDeadline, now: Witnessed) -> extent::Whole {
    extent::Whole { end, leased: leases.judge(now) != DeadlineVerdict::Past }
}

/// What the evidence shows, or what holds the frames.
fn shown(evidence: Evidence) -> std::result::Result<u64, FramesHeld> {
    extent::destroyed(evidence).map_err(|kept| held_by(frames_step::kept_hold(matches!(kept, Kept::Leased))))
}

/// A finding of the rules, as progress records it.
fn held_by(hold: Hold) -> FramesHeld {
    match hold {
        Hold::Unpublished => FramesHeld::Unpublished,
        Hold::Unrewritten => FramesHeld::Unrewritten,
        Hold::OpenSegment => FramesHeld::OpenSegment,
        Hold::Undropped => FramesHeld::Undropped,
        Hold::HistoryUnread => FramesHeld::HistoryUnread,
        Hold::KeyTombstone => FramesHeld::KeyTombstone,
        Hold::KeyLease => FramesHeld::KeyLease,
    }
}

/// The head of `log`, checked to be its own, or none where the log has none.
async fn head_of(log: &DatabaseLog) -> Result<Option<Versioned<Head>>> {
    match log.head().await {
        Ok(head) => {
            log.check_head(&head.value).map_err(rtdb_log::log_error)?;
            Ok(Some(head))
        }
        Err(Refusal::NotFound) => Ok(None),
        Err(error) => Err(rtdb_log::log_error(error)),
    }
}

/// What holds the frame at `undestroyed`, of which the journal says `held`. Where no drop accounts for it, its segment tells more.
async fn standing_held(log: &DatabaseLog, head: Option<&Versioned<Head>>, held: FramesHeld, undestroyed: Lsn) -> Result<FramesHeld> {
    let Some(head) = head.filter(|_| held == FramesHeld::Undropped) else { return Ok(held) };
    let segment = match log.held_segment(&head.value, undestroyed).await.map_err(rtdb_log::log_error)? {
        HeldSegment::Open => Segment::Open,
        HeldSegment::Sealed => Segment::Sealed,
        HeldSegment::Undescribed => Segment::Undescribed,
    };
    Ok(held_by(frames_step::segment_hold(segment)))
}

/// The databases whose declared loss the history of `issuer` or of one of `members` continues. Their logs hold frames
/// the erase covers even once no root of theirs is left for a pass to reach.
pub(crate) async fn lost_databases(store: &UnitStore, issuer: Uuid, members: impl IntoIterator<Item = Uuid>) -> Result<BTreeSet<Uuid>> {
    let seeds = std::iter::once(issuer).chain(members);
    Ok(rtdb_lineage::lineage::recorded_links(store, seeds).await?.into_iter().map(|(lost, _)| lost).collect())
}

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
                let founder = rtdb_lineage::lineage_secrets::lineage_of(self.store().as_ref(), issuer).await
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
        Ok(Standing::owed(outstanding, MemberDue::of(&entry, issuer), self.time.witness_scope().await?))
    }

    /// Tells an operator of an erase that waits for `regions` within its deadline margin. That is no failure of the review: a
    /// legal hold may keep what is there, RTDB does not know the holds, and no repeat of the review ends the wait.
    pub fn raise_lost_regions(&self, issuer: Uuid, position: u64, erase_by: Timestamp, regions: Vec<ReplacedRegion>) {
        ErasureIncident::LostRegionHeld { database: issuer, erase: Some((position, erase_by)), regions }.raise(self.storage.incidents());
    }

    /// A missing entry cannot end a timer without retirement or settled issuer disposal.
    pub(super) async fn reviewed(&self, issuer: Uuid, position: u64) -> Result<Option<(erase_ledger::Entry, EraseEvidence)>> {
        let (store, domain) = (self.storage.store().as_ref(), self.storage.domain_name());
        let entry = match erase_ledger::written_entry(store, domain, issuer, position).await {
            Ok(Some(entry)) => entry,
            Ok(None) => {
                if let Some(disposal) = CollectionRecords::new(store).disposal_settled(issuer).await?
                    && disposal.lease_deadline.judge(self.time.witness_scope().await?) == DeadlineVerdict::Past
                {
                    return Ok(None);
                }
                return Err(Anomaly::from_code(rtdb_log::errors::LOG_UNAVAILABLE,
                    format!("No entry or completed retirement for erase {position} of {issuer}")));
            }
            Err(error) if error.code == rtdb_erase_ledger::errors::ERASE_RETIRED => return Ok(None),
            Err(error) => return Err(error),
        };
        if entry.recovery_bucket.as_deref() != store.recovery_bucket() {
            return Err(Anomaly::from_code(crate::errors::ERASE_RECOVERY_BEHIND, "The erase recovery medium is unavailable"));
        }
        Ok(Some((entry, EraseProgressRecords::new(store, domain).evidence(issuer, position).await?)))
    }

    /// Records the destruction of the frames of `log`'s database at or before the erase at `position` of `issuer` once the
    /// drop journal proves it, and otherwise says what holds them. A log whose frames are destroyed still owes the record of
    /// the punctures ([`Self::unlogged`]). Wakes no database.
    pub async fn review_frames(&self, log: &DatabaseLog, issuer: Uuid, position: u64) -> Result<FrameStanding> {
        let Some((entry, evidence)) = self.reviewed(issuer, position).await? else { return Ok(FrameStanding::Settled) };
        let member = log.database();
        if evidence.frames_destroyed(member) {
            return self.unlogged(log, issuer, position, &entry, &evidence).await;
        }
        // The witness is read before the head: a frame above a closed head is appended after this read, so it is later
        // than the witnessed time. Read the other way round, a frame committed between the two could be earlier.
        let now = self.time.witness_scope().await?;
        let head = head_of(log).await?;
        let covered = evidence.covered_from.get(&member).copied();
        let held = match self.frames_through(log, head.as_ref(), (issuer, position, entry.t_e), covered, now).await? {
            Ok(through) => {
                self.record(issuer, position, &EraseProgress::FramesDestroyed {
                    db: *member.as_bytes(), through, at_micros: now.upper().0,
                }).await?;
                return self.unlogged(log, issuer, position, &entry, &evidence).await;
            }
            Err(held) => held,
        };
        if frames_step::is_news(evidence.frames_held(member).map(|(_, found)| found == held)) {
            self.record_held(issuer, position, member, held, now).await;
        }
        Ok(Standing::owed(held, MemberDue::of(&entry, member), now))
    }

    /// Records what holds the frames of `member`. The finding only explains the pending receipt, so failing to store it must
    /// not stop the review that raises it.
    async fn record_held(&self, issuer: Uuid, position: u64, member: Uuid, held: FramesHeld, now: Witnessed) {
        let finding = EraseProgress::FramesHeld { db: *member.as_bytes(), held, since_micros: now.upper().0 };
        if let Err(error) = self.record(issuer, position, &finding).await {
            tracing::warn!(%issuer, position, database = %member, ?held, code = %error.code.name,
                "Could not record what holds an erase's log frames");
        }
    }

    /// Whether the log of a member whose frames are destroyed still owes the record of the punctures. The receipt waits for it,
    /// and a parked member appends nothing until it is woken. A marker that is lost is written again here, once no send can
    /// land after it, because the writer finds its debt by that marker alone. A log that ended takes no record, so its own
    /// disposal settles this.
    async fn unlogged(
        &self, log: &DatabaseLog, issuer: Uuid, position: u64, entry: &erase_ledger::Entry, evidence: &EraseEvidence,
    ) -> Result<FrameStanding> {
        let member = log.database();
        let left = self.puncture_left(issuer, position, member, evidence).await?;
        if left == PunctureLeft::Nothing { return Ok(Standing::Settled); }
        let ended = match log.head().await {
            Ok(head) => match head.value {
                Head::Hot { .. } | Head::Cold(..) => Some(false),
                Head::End { .. } => Some(true),
            },
            Err(Refusal::NotFound) => None,
            Err(error) => return Err(rtdb_log::log_error(error)),
        };
        if !frames_step::takes_record(ended) { return Ok(Standing::Settled); }
        if frames_step::rewrites_marker(left == PunctureLeft::MarkerAndRecord, evidence.recovery_settled()) {
            self.storage.mark_punctured(issuer, position).await?;
        }
        Ok(Standing::owed(FramesHeld::Unlogged, MemberDue::of(entry, member), self.time.witness_scope().await?))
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
        &self, log: &DatabaseLog, head: Option<&Versioned<Head>>, erase: (Uuid, u64, Timestamp), covered: Option<u64>, now: Witnessed,
    ) -> Result<std::result::Result<u64, FramesHeld>> {
        let through = self.destroyed_extent(log, head, erase, covered, now).await?;
        // Apply the same lease gate to terminal, declared-loss and journal
        // evidence, including a clean listing that omitted a pending identity.
        if through.is_ok() && CollectionRecords::new(self.storage.store().as_ref())
            .retired_key_leases(log.database()).await?.holds_unbounded(now)
        {
            return Ok(Err(FramesHeld::KeyLease));
        }
        if through.is_ok() && let Some(held) = self.selection_held(log.database(), head).await? {
            return Ok(Err(held));
        }
        Ok(through)
    }

    /// Whether the selection that `member` was born with still opens, once no other frame of it does. The first writer needs
    /// it for the birth record, so a member that published no root of its own keeps it until a wake wrote that record
    /// ([`Self::awaits_writer`]), and the drop of its segment destroys the key. Where the log ended, or a later root
    /// replaced the birth root, nobody opens it any more, and the key is destroyed here.
    async fn selection_held(&self, member: Uuid, head: Option<&Versioned<Head>>) -> Result<Option<FramesHeld>> {
        let store = self.storage.store().as_ref();
        let records = CollectionRecords::new(store);
        if records.disposal_settled(member).await?.is_some() { return Ok(None); }
        let Some(selection) = StagedSelection::of(store, self.storage.units().keys(), member).await? else { return Ok(None) };
        if !selection.opens().await? { return Ok(None); }
        let ended = match head {
            Some(head) => matches!(head.value, Head::End { .. }),
            // An absent head shows no end. The listing that destroyed every key of the log does.
            None => records.log_keys_retired(member).await?.is_some(),
        };
        if !ended && super::super::collection::read_cut(store, member).await?.published.is_empty() {
            return Ok(Some(FramesHeld::Unpublished));
        }
        selection.destroy().await?;
        Ok(None)
    }

    /// The lowest published root that bounds the frames of `member` the erase covers. One whose object does not open is
    /// passed over: a higher root then bounds more frames, and with none the erase waits.
    async fn bounding_root(&self, member: Uuid, (issuer, position, t_e): (Uuid, u64, Timestamp)) -> Result<Option<BoundingRoot>> {
        let roots = self.reaching_roots(member, t_e).await?;
        if roots.is_empty() { return Ok(None); }
        let cache = crate::storage::page_cache(self.storage.options());
        let resolutions = self.resolutions(member, issuer, position).await?;
        for (through, time, digest) in roots {
            let Some(image) = self.root_image(member, through, digest, &cache).await? else { continue };
            let judged = BoundingRoot::judge(through, time.0, t_e.0, image.head().basis.version().0, resolutions.order(&image));
            if judged.is_some() { return Ok(judged); }
        }
        Ok(None)
    }

    /// The published roots of `member` that reach the time of the erase, the lowest first: how far each goes, its time and its
    /// digest.
    async fn reaching_roots(&self, member: Uuid, t_e: Timestamp) -> Result<Vec<(u64, Timestamp, [u8; 32])>> {
        let store = self.storage.store().as_ref();
        let published = super::super::collection::read_cut(store, member).await?.published;
        let mut roots: Vec<_> = durable_roots::root_objects(store, member).await?.into_iter().filter_map(|(_, root)| match root.ok()? {
            ColdRoot::Root(root) => {
                let (through, time, digest) = (root.root_publish.through.0, root.root_publish.t_through, root.root_publish.root);
                frames_step::may_bound(time.0, t_e.0, published.contains(&(through, digest))).then_some((through, time, digest))
            }
            _ => None,
        }).collect();
        roots.sort_unstable_by_key(|&(through, ..)| through);
        Ok(roots)
    }

    async fn destroyed_extent(
        &self, log: &DatabaseLog, head: Option<&Versioned<Head>>, erase: (Uuid, u64, Timestamp), covered: Option<u64>, now: Witnessed,
    ) -> Result<std::result::Result<u64, FramesHeld>> {
        let (store, member) = (self.storage.store().as_ref(), log.database());
        let records = CollectionRecords::new(store);
        let state = log_state(head.map(|head| &head.value));
        if let Some(disposal) = records.disposal_settled(member).await? {
            return Ok(shown(Evidence::Disposed(whole(disposal.end, disposal.lease_deadline, now))));
        }
        if extent::is_over(state) && let Some(listed) = records.log_keys_retired(member).await? {
            return Ok(shown(Evidence::Listed { log: state, whole: whole(listed.end, listed.lease_deadline, now) }));
        }
        // The lost segment may hold frames past the recorded end, so only the destruction of the whole log counts.
        if let Some(head) = head && state == LogState::Lost { return self.lost_extent(log, head, now).await; }
        self.journal_extent(log, head, erase, covered, now).await
    }

    /// The extent of a log that ended in a declared loss, as `head` records it.
    async fn lost_extent(&self, log: &DatabaseLog, head: &Versioned<Head>, now: Witnessed) -> Result<std::result::Result<u64, FramesHeld>> {
        let records = CollectionRecords::new(self.storage.store().as_ref());
        Ok(match records.lost_log(log, head).await? {
            LostLog::Settled(until) => shown(Evidence::LossSettled {
                log: log_state(Some(&head.value)), whole: whole(head.value.recorded().0, until, now),
            }),
            LostLog::Held => Err(self.loss_held(log.database()).await?),
            LostLog::Unnamed => Err(FramesHeld::DeclaredLoss),
        })
    }

    /// What holds the frames of a lost log of which a segment has no settled drop.
    async fn loss_held(&self, member: Uuid) -> Result<FramesHeld> {
        let records = CollectionRecords::new(self.storage.store().as_ref());
        if !records.has_final_retirement(member).await? && !records.is_disposed(member).await? {
            return Ok(FramesHeld::LossUnreleased);
        }
        let pending: Vec<_> = records.segment_retirements(member).await?.iter().map(|(_, record)| record.state.pending()).collect();
        Ok(held_by(frames_step::lost_hold(&pending)))
    }

    /// The extent that the drop journal of `log` shows, up to the bound of what the erase covers.
    async fn journal_extent(
        &self, log: &DatabaseLog, head: Option<&Versioned<Head>>, erase: (Uuid, u64, Timestamp), covered: Option<u64>, now: Witnessed,
    ) -> Result<std::result::Result<u64, FramesHeld>> {
        let member = log.database();
        let state = log_state(head.map(|head| &head.value));
        let records = CollectionRecords::new(self.storage.store().as_ref());
        let retirements: Vec<_> = records.segment_retirements(member).await?;
        let (lower, erased) = (now.lower().0, erase.2.0);
        let rooted = head.and_then(|head| head.value.checkpoint()).is_some_and(|checkpoint| checkpoint.db.same_database(&log.db));
        if let Ok(none) = shown(Evidence::Unwritten { log: state, lower, erased, drops: retirements.len(), rooted }) {
            return Ok(Ok(none));
        }
        let closed = head.and_then(|head| extent::closed_end(state, head.value.recorded().0, lower, erased));
        // A control record carries no commit time. One above the bound was appended after the member resolved the erase, and
        // a catalog publication planned before the rewrite can still repeat the row bounds and unit filter of a file the
        // erase reached. The first covered root holds no such file, so nothing after it repeats them.
        let through = match bound(self.bounding_root(member, erase).await?, closed, covered) {
            Ok(through) => through,
            Err(why) => return Ok(Err(held_by(frames_step::unbounded_hold(matches!(why, Unbounded::Unrewritten))))),
        };
        Ok(match frames_destroyed(through, now, &retirements) {
            Ok(()) => Ok(through),
            Err((held, undestroyed)) => Err(standing_held(log, head, held, undestroyed).await?),
        })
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
