//! Whether the log frames an erase covers are destroyed.
//!
//! An erase is logical once every member's mask admits it, and logged once every member's log carries its `Punctured`.
//! Neither destroys a frame written before it: that takes a covered drop of each segment holding one, with the segment
//! key tombstoned in both regions and its leases past. The segment drop journal
//! ([`rtdb_reclaim_ledger::collection::SegmentRetirement`]) is the only evidence read here, and a `Pending` row is none.

use logkeeper_contract::{Head, Lsn, Refusal, Versioned};
use rtdb_fold_persisted::durable_roots::{self, ColdRoot};
use rtdb_log::{DatabaseLog, Witnessed, database_scope::HeldSegment};
use rtdb_reclaim_ledger::collection::{LostLog, SegmentRetirement, SegmentRetirementState, segment_collection_frontier};

use super::*;
use crate::progress::{EraseProgress, EraseProgressRecords};

/// How often frames that are still held are reviewed before the erase's deadline margin. A review wakes no database.
const FRAME_REVIEW: std::time::Duration = std::time::Duration::from_secs(60 * 60);

pub use rtdb_typed::purge::FramesHeld;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameStanding {
    /// The destruction is recorded, or the erase's entry retired on a receipt that required it.
    Settled,
    Owed { held: FramesHeld, erase_by: Timestamp, review: Timestamp, late: bool },
}

/// Judges the frames at or below `through` against the drop journal.
pub(crate) fn frames_destroyed(through: u64, now: Witnessed, retirements: Vec<SegmentRetirement>) -> std::result::Result<(), FramesHeld> {
    let reaches = |record: &&SegmentRetirement| record.extent.base <= through;
    let held = if retirements.iter().filter(reaches).any(|record| record.state == SegmentRetirementState::Pending) {
        FramesHeld::KeyTombstone
    } else if retirements.iter().filter(reaches).any(|record| {
        matches!(record.state, SegmentRetirementState::Settled(until) if until.judge(now) != Verdict::Past)
    }) {
        FramesHeld::KeyLease
    } else {
        FramesHeld::Undropped
    };
    if segment_collection_frontier(Lsn(0), now, retirements).0 > through { Ok(()) } else { Err(held) }
}

/// The databases whose declared loss the history of `issuer` or of one of `members` continues. Their logs hold frames
/// the erase covers even once no root of theirs is left for a pass to reach.
pub(crate) async fn lost_databases(store: &UnitStore, issuer: Uuid, members: impl IntoIterator<Item = Uuid>) -> Result<BTreeSet<Uuid>> {
    let seeds = std::iter::once(issuer).chain(members);
    Ok(rtdb_lineage::lineage::loss_links(store, seeds).await?.into_iter().map(|(lost, _)| lost).collect())
}

impl Collector {
    /// Records the destruction of the frames of `log`'s database at or before the erase at `position` of `issuer` once the
    /// drop journal proves it, and otherwise says what holds them. Wakes no database.
    pub async fn review_frames(&self, log: &DatabaseLog, issuer: Uuid, position: u64) -> Result<FrameStanding> {
        let (store, domain, member) = (self.storage.store(), self.storage.domain_name(), log.database());
        let entry = match erase_ledger::written_entry(store.as_ref(), domain, issuer, position).await {
            Ok(Some(entry)) => entry,
            Ok(None) => return Ok(FrameStanding::Settled),
            Err(error) if error.code == rtdb_erase_ledger::errors::ERASE_RETIRED => return Ok(FrameStanding::Settled),
            Err(error) => return Err(error),
        };
        let evidence = EraseProgressRecords::new(store.as_ref(), domain).evidence(issuer, position).await?;
        if evidence.frames_destroyed(member) {
            return Ok(FrameStanding::Settled);
        }
        // The witness is read before the head: a frame above a closed head is appended after this read, so it is later
        // than the witnessed time. Read the other way round, a frame committed between the two could be earlier.
        let now = self.time.witness_scope().await?;
        let head = match log.head().await {
            Ok(head) => {
                log.check_head(&head.value).map_err(rtdb_log::log_error)?;
                Some(head)
            }
            Err(Refusal::NotFound) => None,
            Err(error) => return Err(rtdb_log::log_error(error)),
        };
        let covered = evidence.covered_from.get(&member).copied();
        let held = match self.frames_through(log, head.as_ref(), entry.t_e, covered, now).await? {
            Ok(through) => {
                self.record(issuer, position, &EraseProgress::FramesDestroyed { db: *member.as_bytes(), through }).await?;
                return Ok(FrameStanding::Settled);
            }
            Err(held) => held,
        };
        if evidence.frames_held(member).is_none_or(|(_, found)| found != held) {
            let finding = EraseProgress::FramesHeld { db: *member.as_bytes(), held, since_micros: now.upper().0 };
            // The finding only explains the pending receipt, so failing to store it must not stop the review that raises it.
            if let Err(error) = self.record(issuer, position, &finding).await {
                tracing::warn!(%issuer, position, database = %member, ?held, code = %error.code.name,
                    "Could not record what holds an erase's log frames");
            }
        }
        let paging = paging_from(entry.erase_by);
        let next = now.upper().0.saturating_add(i64::try_from(FRAME_REVIEW.as_micros()).unwrap_or(i64::MAX));
        Ok(FrameStanding::Owed {
            held, erase_by: entry.erase_by, review: Timestamp(next).min(paging), late: now.upper() >= paging,
        })
    }

    /// The position that bounds the member's frames at or before `t_e`, once every one of them is destroyed.
    async fn frames_through(
        &self, log: &DatabaseLog, head: Option<&Versioned<Head>>, t_e: Timestamp, covered: Option<u64>, now: Witnessed,
    ) -> Result<std::result::Result<u64, FramesHeld>> {
        let (store, member) = (self.storage.store().as_ref(), log.database());
        let records = CollectionRecords::new(store);
        if let Some(disposal) = records.disposal_settled(member).await? {
            return Ok(if disposal.lease_deadline.judge(now) == Verdict::Past { Ok(disposal.end) } else { Err(FramesHeld::KeyLease) });
        }
        // The complete key listing of an ended log proves every frame it ever held destroyed.
        if let Some(whole) = records.log_keys_retired(member).await? {
            return Ok(if whole.lease_deadline.judge(now) == Verdict::Past { Ok(whole.end) } else { Err(FramesHeld::KeyLease) });
        }
        // The lost segment may hold frames past the recorded end, so only the destruction of the whole log counts.
        if let Some(head) = head && rtdb_log::lost_end::LostEnd::is_lost(&head.value) {
            return Ok(match records.lost_log(log, head).await? {
                LostLog::Settled(until) if until.judge(now) == Verdict::Past => Ok(head.value.recorded().0),
                LostLog::Settled(_) => Err(FramesHeld::KeyLease),
                LostLog::Held if !records.has_final_retirement(member).await? && !records.is_disposed(member).await? => {
                    Err(FramesHeld::LossUnreleased)
                }
                LostLog::Held => {
                    let pending = records.segment_retirements(member).await?.iter()
                        .any(|(_, record)| record.state == SegmentRetirementState::Pending);
                    Err(if pending { FramesHeld::KeyTombstone } else { FramesHeld::Undropped })
                }
                LostLog::Unnamed => Err(FramesHeld::DeclaredLoss),
            });
        }
        let retirements: Vec<_> = records.segment_retirements(member).await?.into_iter().map(|(_, record)| record).collect();
        let closed = head.map(|head| &head.value).filter(|head| now.lower() > t_e && matches!(head, Head::Cold(..) | Head::End { .. }));
        if let Some(head) = closed
            && retirements.is_empty()
            && head.checkpoint().is_none_or(|checkpoint| !checkpoint.db.same_database(&log.db))
            && matches!(head, Head::Cold(..))
        {
            // A database still parked at its birth has written no frame of its own.
            return Ok(Ok(0));
        }
        // Commit times increase along a log, so a published root at or past the erase's time bounds every frame it covers.
        let published: BTreeSet<_> = match records.read_root_register(member).await? {
            Some(register) => register.root_published().collect(),
            None => BTreeSet::new(),
        };
        let rooted = durable_roots::root_objects(store, member).await?.into_iter().filter_map(|(_, root)| match root {
            ColdRoot::Root(root) if root.root_publish.t_through >= t_e
                && published.contains(&(root.root_publish.through.0, root.root_publish.root)) => Some(root.root_publish.through.0),
            _ => None,
        }).min();
        let Some(through) = rooted.into_iter().chain(closed.map(|head| head.recorded().0)).min() else {
            return Ok(Err(FramesHeld::Unpublished));
        };
        // A control record carries no commit time. One above that bound was appended after the erase's time, and a catalog
        // publication planned before the rewrite can still repeat the row bounds and unit filter of a file the erase
        // reached. The first covered root holds no such file, so nothing after it repeats them.
        let Some(covered) = covered else { return Ok(Err(FramesHeld::Unrewritten)) };
        let through = through.max(covered);
        let undestroyed = segment_collection_frontier(Lsn(0), now, retirements.clone());
        Ok(match frames_destroyed(through, now, retirements) {
            Ok(()) => Ok(through),
            Err(FramesHeld::Undropped) => Err(match head {
                Some(head) => match log.held_segment(&head.value, undestroyed).await.map_err(rtdb_log::log_error)? {
                    HeldSegment::Open => FramesHeld::OpenSegment,
                    HeldSegment::Sealed => FramesHeld::Undropped,
                    HeldSegment::Undescribed => FramesHeld::HistoryUnread,
                },
                None => FramesHeld::Undropped,
            }),
            Err(held) => Err(held),
        })
    }

    /// Writes one progress fact about the erase at `position` under the issuer's publication keyring.
    async fn record(&self, issuer: Uuid, position: u64, fact: &EraseProgress) -> Result<()> {
        let plan = ErasePlan::over(&self.storage);
        let lineage = match plan.member(issuer).await? {
            Some(own) => self.storage.open_head(&own.catalog)?.map(|meta| meta.lineage_id()),
            None => None,
        };
        let lineage = lineage.ok_or_else(|| Anomaly::from_code(crate::errors::ERASE_PROGRESS,
            "The issuer has no root to record a member's frames under"))?;
        let marks = Arc::new(PublicationKeys::new(Arc::clone(self.storage.units().keys()), lineage));
        let marking = self.storage.units().sealing(Arc::clone(&marks),
            rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(self.storage.store()), issuer, 0));
        EraseProgressRecords::new(marking.as_ref(), self.storage.domain_name())
            .write(issuer, position, fact).await?;
        marks.publish().await?;
        Ok(())
    }

    /// Raises the incident of frames still held within the deadline margin, and answers the error the review fails with.
    pub fn raise_frames_held(
        &self, issuer: Uuid, position: u64, database: Uuid, erase_by: Timestamp, held: FramesHeld, code: Option<String>,
    ) -> Anomaly {
        let incident = ErasureIncident::FramesHeldLate { issuer, position, database, erase_by, held, code };
        incident.raise(self.storage.incidents());
        ErasureIncident::failure(&[incident])
    }
}
