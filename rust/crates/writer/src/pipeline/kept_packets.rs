//! The packets this writer committed, until the archive has them.
//!
//! The log proves a commit to the one who appended it, and it proves the whole append at once. So nobody but this writer can
//! hand these proofs to the archive, and a log is trimmed only where the archive has every record. A proof therefore stays
//! here until its pack is indexed. Its frames stay only while the memory budget has room, because the log still has them.
//!
//! What memory holds also proves a fresh reply without a read. A miss sends the caller to the archive.

use std::{collections::VecDeque, ops::Range, sync::{Arc, Mutex, MutexGuard, PoisonError}};

use futures::TryStreamExt;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_log::{CommitProof, CommittedPacket, RtdbLog, StorageRefusal};
use rtdb_reclaim_ledger::seal_archive::Archive;
use rtdb_storage_encoding::coord::{DatabaseId, Lsn, Version};
use rtdb_unit_store::{publication::UploadTag, unit_store::{LineageStore, UnitStore}};
use rtdb_value::error::Result;

#[path = "kept_packets_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod kept_packets_step;
use kept_packets_step as step;
#[cfg(test)]
pub(super) use kept_packets_step::PACK_RECORDS;

/// The most frame bytes one database holds, charged to its writer's memory budget.
const LIMIT_BYTES: usize = 4 << 20;

#[derive(Clone)]
struct Commit {
    first: Lsn,
    last: Lsn,
    proof: CommitProof,
    bytes: usize,
    /// `None` once the frames gave way.
    held: Option<Held>,
}

#[derive(Clone)]
struct Held {
    packet: CommittedPacket,
    charge: Arc<MemoryReservation>,
}

impl Commit {
    fn records(&self) -> u64 { step::record_count(self.first.0, self.last.0) }

    /// Whether the archive lacks the commit, where it retired everything through `retired` and indexed the ranges in `indexed`.
    fn needs_index(&self, retired: Lsn, indexed: &[(Lsn, Lsn)]) -> bool {
        let covered = indexed.iter().any(|(start, end)| step::covered(self.first.0, self.last.0, start.0, end.0));
        step::needs_index(self.last.0, retired.0, covered)
    }

    /// The packet, with its frames read back from the log where memory let them go.
    async fn packet(&self, log: &dyn RtdbLog, database: DatabaseId) -> Result<CommittedPacket> {
        if let Some(held) = &self.held { return Ok(held.packet.clone()); }
        let read = async {
            let frames: Vec<_> = log.read(database, self.first, self.last)?.map_ok(|(_, frame)| frame).try_collect().await?;
            let packet = CommittedPacket::new(self.first, frames, self.proof.clone())?;
            packet.verify(log).map(|_| packet)
        };
        read.await.map_err(StorageRefusal::anomaly)
    }
}

#[derive(Default)]
struct Kept {
    /// In log order. A commit whose proof never reached this writer leaves a gap.
    commits: VecDeque<Commit>,
    /// The archive has every commit that was kept through here.
    archived: Lsn,
}

impl Kept {
    fn held_bytes(&self) -> usize { self.commits.iter().filter_map(|commit| commit.held.as_ref()).map(|held| held.charge.bytes()).sum() }

    /// Lets the oldest frames go until the rest take at most `available`.
    fn make_room(&mut self, available: usize) {
        let mut held = self.held_bytes();
        while step::evict(held, available)
            && let Some(oldest) = self.commits.iter_mut().find(|commit| commit.held.is_some())
        {
            held -= oldest.held.take().map_or(0, |gone| gone.charge.bytes());
        }
        self.forget();
    }

    fn forget(&mut self) {
        let archived = self.archived.0;
        self.commits.retain(|commit| step::retain_commit(commit.held.is_some(), commit.last.0, archived));
    }

    fn unarchived(&self, through: Lsn) -> impl Iterator<Item = &Commit> {
        self.commits.iter().filter(move |commit| step::owed_through(commit.last.0, self.archived.0, through.0))
    }
}

/// Splits `commits` into packs, each of commits that follow one another. The last pack of an unbroken run can be short.
fn packs(commits: &[Commit]) -> Vec<Range<usize>> {
    let mut packs = Vec::new();
    let (mut start, mut records, mut bytes) = (0, 0, 0);
    for (at, commit) in commits.iter().enumerate() {
        records += commit.records();
        bytes += commit.bytes;
        let following = commits.get(at + 1).map(|next| next.first.0);
        if step::close_pack(commit.last.0, following, records, bytes) {
            packs.push(start..at + 1);
            (start, records, bytes) = (at + 1, 0, 0);
        }
    }
    packs
}

/// Passive: shared by the writer that commits and by whoever archives or reads evidence beside it.
#[derive(Clone, Default)]
pub struct KeptPackets(Arc<Shared>);

#[derive(Default)]
struct Shared {
    kept: Mutex<Kept>,
    /// Held while packs are built. Two archivers would cut the same commits into packs that overlap.
    archiving: tokio::sync::Mutex<()>,
}

impl KeptPackets {
    fn kept(&self) -> MutexGuard<'_, Kept> { self.0.kept.lock().unwrap_or_else(PoisonError::into_inner) }

    /// Keeps an acknowledged packet. Its proof stays also where the budget cannot hold its frames.
    pub(super) fn keep(&self, packet: CommittedPacket, memory: &Arc<MemoryBudget>) {
        let bytes = packet.frames().iter().map(|frame| size_of_val(frame) + frame.body.len()).sum::<usize>();
        let (first, last, proof) = (packet.first(), packet.last(), packet.proof().clone());
        let mut kept = self.kept();
        let held = step::remaining(LIMIT_BYTES, bytes).and_then(|available| {
            kept.make_room(available);
            memory.try_reserve(bytes)
        }).map(|charge| Held { packet, charge });
        kept.commits.push_back(Commit { first, last, proof, bytes, held });
    }

    /// The packet that holds the record at `at`, if its frames are in memory.
    pub fn holding(&self, at: Lsn) -> Option<CommittedPacket> {
        let kept = self.kept();
        let commit = kept.commits.iter().rev().find(|commit| step::contains(commit.first.0, commit.last.0, at.0))?;
        commit.held.as_ref().map(|held| held.packet.clone())
    }

    /// The first record of `version` that memory holds, with its packet.
    pub fn home(&self, version: Version) -> Option<(Lsn, CommittedPacket)> {
        let kept = self.kept();
        kept.commits.iter().filter_map(|commit| commit.held.as_ref()).find_map(|held| {
            let index = held.packet.frames().iter().position(|frame| frame.cut.version() == version)?;
            Some((Lsn(step::frame_position(held.packet.first().0, index)), held.packet.clone()))
        })
    }

    fn archived(&self, through: Lsn) {
        let mut kept = self.kept();
        kept.archived = Lsn(step::archive_frontier(kept.archived.0, through.0));
        kept.forget();
    }

    /// Whether the archive lacks a full pack of what is kept.
    pub(super) fn owes_pack(&self) -> bool {
        let kept = self.kept();
        let (records, bytes) = kept.unarchived(Lsn(u64::MAX)).fold((0, 0), |(records, bytes), commit| {
            (records + commit.records(), bytes + commit.bytes)
        });
        step::full(records, bytes)
    }

    #[cfg(test)]
    pub(super) fn clear(&self) { *self.kept() = Kept::default(); }
}

/// What puts kept packets into the archive of one database, under the uploads of one writer.
#[derive(Clone)]
pub(super) struct ArchiveFeed {
    pub(super) kept: KeptPackets,
    pub(super) store: Arc<UnitStore>,
    pub(super) domain: String,
    pub(super) units: LineageStore,
    pub(super) log: Arc<dyn RtdbLog>,
    pub(super) database: uuid::Uuid,
    pub(super) tag: UploadTag,
    pub(super) incidents: Arc<dyn rtdb_observe::IncidentSink>,
}

impl ArchiveFeed {
    /// Tells an operator that the log stays as long as it is, since no archive holds the proof of the record at `at`. The
    /// writer that committed it stopped before it archived it.
    pub(super) fn report_gap(&self, at: Lsn) {
        self.incidents.record(rtdb_observe::Incident::new(
            crate::incidents::LOG_UNARCHIVED_TOTAL, crate::errors::PARK_TAIL_RETAINED.name,
            format!("No proof of the record at {} is archived, so the log from there on is not given up", at.0),
        ).with_database(self.database.to_string()));
        tracing::warn!(metric = crate::incidents::LOG_UNARCHIVED_TOTAL, database = %self.database, position = at.0,
            "The archive lacks the proof of a record, so the log is not given up");
    }

    /// Archives every packet that is kept and ends at or below `through`. The last pack can be short.
    pub(super) async fn archive(&self, through: Lsn) -> Result<()> { self.archive_owed(through, true).await }

    /// Archives the full packs alone. What is left is part of a later pack.
    pub(super) async fn archive_full(&self) -> Result<()> { self.archive_owed(Lsn(u64::MAX), false).await }

    async fn archive_owed(&self, through: Lsn, short: bool) -> Result<()> {
        let _alone = self.kept.0.archiving.lock().await;
        let mut owed: Vec<Commit> = self.kept.kept().unarchived(through).cloned().collect();
        let Some(end) = owed.last().map(|commit| commit.last) else { return Ok(()) };
        let archive = Archive::new(&self.store, &self.domain, self.database, self.log.as_ref());
        // An earlier attempt can have indexed a pack and lost the answer.
        let (retired, indexed) = archive.certified_ranges().await?;
        owed.retain(|commit| commit.needs_index(retired, &indexed));
        if owed.is_empty() { self.kept.archived(end); return Ok(()); }
        self.archive_packs(&archive, &owed, short).await
    }

    async fn archive_packs(&self, archive: &Archive<'_>, owed: &[Commit], short: bool) -> Result<()> {
        for pack in packs(owed) {
            let Some(commits) = owed.get(pack.clone()) else { continue };
            let Some(last) = commits.last().map(|commit| commit.last) else { continue };
            let (records, bytes) = (commits.iter().map(Commit::records).sum(), commits.iter().map(|commit| commit.bytes).sum());
            if step::waits_to_fill(short, pack.end, owed.len(), records, bytes) { break; }
            self.archive_pack(archive, commits).await?;
            self.kept.archived(last);
        }
        Ok(())
    }

    async fn archive_pack(&self, archive: &Archive<'_>, commits: &[Commit]) -> Result<()> {
        let mut packets = Vec::with_capacity(commits.len());
        for commit in commits { packets.push(commit.packet(self.log.as_ref(), DatabaseId::from_uuid(self.database)).await?); }
        let publication = super::flush::Publications::sealed(self.units.clone(), self.tag.clone()).publication();
        let pack = archive.keep(publication.store.as_ref(), &packets).await?;
        // The keys of a pack are durable before the index names it.
        publication.keys.publish().await?;
        archive.publish(pack).await
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use rtdb_log::{Frame, ProofKind};
    use rtdb_storage_encoding::coord::{Cut, WriterEpoch};

    use super::*;

    fn packet(first: u64, records: u64, bytes: usize) -> CommittedPacket {
        let frames = (first..first + records).map(|at| Frame {
            cut: Cut::new([2; 16], at), epoch: WriterEpoch(3), body: Bytes::from(vec![0; bytes]),
        }).collect();
        CommittedPacket::new(Lsn(first), frames, CommitProof { kind: ProofKind::Append, bytes: Bytes::from_static(b"proof") }).unwrap()
    }

    fn ends(kept: &KeptPackets) -> Vec<(u64, bool)> {
        kept.kept().commits.iter().map(|commit| (commit.last.0, commit.held.is_some())).collect()
    }

    #[test]
    fn frames_give_way_to_newer_ones_and_a_proof_stays_until_it_is_archived() {
        let memory = MemoryBudget::new(4 * LIMIT_BYTES);
        let kept = KeptPackets::default();
        for at in 1..=3 { kept.keep(packet(at, 1, LIMIT_BYTES / 2), &memory); }
        assert!(memory.used_bytes() <= LIMIT_BYTES);
        assert_eq!(ends(&kept), [(1, false), (2, false), (3, true)]);
        assert!(kept.holding(Lsn(1)).is_none() && kept.holding(Lsn(3)).is_some());
        kept.archived(Lsn(1));
        assert_eq!(ends(&kept), [(2, false), (3, true)]);
    }

    #[test]
    fn a_full_budget_keeps_the_proof_alone() {
        let kept = KeptPackets::default();
        kept.keep(packet(1, 4, 8), &MemoryBudget::new(1));
        assert_eq!(ends(&kept), [(4, false)]);
        kept.keep(packet(5, 1, 2 * LIMIT_BYTES), &MemoryBudget::new(4 * LIMIT_BYTES));
        assert_eq!(ends(&kept), [(4, false), (5, false)]);
    }

    #[test]
    fn a_pack_closes_when_it_is_full_and_never_spans_a_gap() {
        let memory = MemoryBudget::new(LIMIT_BYTES);
        let kept = KeptPackets::default();
        for (first, records) in [(1, 200), (201, 100), (301, 5), (400, 1)] { kept.keep(packet(first, records, 1), &memory); }
        let commits: Vec<_> = kept.kept().commits.iter().cloned().collect();
        assert_eq!(packs(&commits), [0..2, 2..3, 3..4]);
        assert!(kept.owes_pack());
    }

    #[test]
    fn a_version_is_found_at_the_record_that_made_it() {
        let kept = KeptPackets::default();
        kept.keep(packet(4, 3, 1), &MemoryBudget::new(LIMIT_BYTES));
        assert_eq!(kept.home(Version(5)).map(|(at, _)| at), Some(Lsn(5)));
        assert!(kept.home(Version(9)).is_none());
    }
}
