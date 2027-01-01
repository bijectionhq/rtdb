//! Single-log owner page evidence from Home's retained stream.

#[path = "home_archive_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod home_archive_step;
use home_archive_step as step;

use std::sync::Arc;

use rtdb_domain::cell::CellRange;
use rtdb_fold_persisted::head::HeadState;
use rtdb_frame_evidence::{
    certificate::{self, ClientState, EvidenceVerifier, Invalid, ReadKind, Selection, SingleLogTimeWitness, VerifiedOwnerPage},
    errors::CERTIFICATE_REQUIRED, frame_facts::{AlignedFacts, FrameClock, FrameFacts}, frame_header::FrameHeader, stored_frame::StoredFrame,
};
use rtdb_log::{CommittedPacket, RtdbLog, StorageRefusal};
use rtdb_storage_encoding::coord::{DatabaseId, Lsn, Version};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

use super::{ArchiveSource, home_step::{self, Candidate, Pick, Proving}};

/// Passive: reads what proves the pages of one database that Home serves whole.
pub struct HomeArchive {
    log: Arc<dyn RtdbLog>,
    source: ArchiveSource,
    /// Checks the time that an idle record witnesses.
    trust: Arc<dyn EvidenceVerifier>,
}

pub struct CertifiedHomePage {
    pub version: Version,
    pub frame: certificate::SealedFrame,
    pub witness: Option<SingleLogTimeWitness>,
    pub owner: VerifiedOwnerPage,
}

impl HomeArchive {
    pub fn new(log: Arc<dyn RtdbLog>, source: ArchiveSource, trust: Arc<dyn EvidenceVerifier>) -> Self { Self { log, source, trust } }

    pub fn log(&self) -> &Arc<dyn RtdbLog> { &self.log }

    fn database(&self) -> DatabaseId { DatabaseId::from_uuid(self.source.database) }

    #[allow(clippy::too_many_arguments)]
    pub async fn certify(
        &self, home: &HeadState, applied: Version, after: Version, through: Version, selection: &Selection,
        hint: Option<u32>, partial: bool,
    ) -> Result<CertifiedHomePage> {
        let missing = || owner_certificate_required(through);
        let index = step::selected_window(selection.windows.len(), selection.tables.len()).ok_or_else(missing)?;
        let window = selection.windows.get(index).ok_or_else(missing)?;
        let owner = single_log_scope_owner(window, hint)?;
        let limit = Version(step::applied_top(through.0, home.cut().basis.version().0));
        let top = Version(step::applied_top(through.0, applied.0));
        let (version, frame) = self.page_frame(home, through, after, limit, top, partial).await?;
        home.check_not_undone(version.0)?;
        let witness = self.page_witness(home, version, &frame.opening.header).await?;
        let mut client = ClientState::default();
        let kind = ReadKind::OwnerPage { after: after.0, owner, witness: witness.clone() };
        let verified = certificate::verify_single_log_owner_cut(
            &frame, self.source.database.into_bytes(), version.0, selection, &kind,
            &mut client, Some(self.trust.as_ref()),
        ).map_err(Invalid::anomaly)?;
        let owner = verified.owner_page.ok_or_else(missing)?;
        Ok(CertifiedHomePage { version, frame, witness, owner })
    }

    /// The version that a page shows and its frame: that of a later time alone where the page has no commit left, else its cut.
    async fn page_frame(
        &self, home: &HeadState, through: Version, after: Version, limit: Version, top: Version, partial: bool,
    ) -> Result<(Version, certificate::SealedFrame)> {
        let missing = || owner_certificate_required(through);
        let marker = Version(home.meta.newest_incarnation());
        let idle = if home_step::shows_time_alone(partial, after.0, limit.0, top.0) {
            let checkpoint = self.idle_time_checkpoint().await?;
            self.latest_home_certificate_frame(home, top, Version(step::idle_lower(limit.0, after.0, marker.0)), checkpoint)
                .await?.filter(|frame| time_folded(&frame.opening.header, home))
        } else {
            None
        };
        if let Some(frame) = idle {
            return Ok((Version(frame.open().map_err(Invalid::anomaly)?.version), frame));
        }
        let cut = single_log_page_cut(after, limit, partial).ok_or_else(missing)?;
        let frame = self.home_certificate_frame(cut).await?.ok_or_else(missing)?;
        Ok((cut, frame))
    }

    /// What proves the time of a page at `version`: its own record, where that can be judged, else the newest one that can.
    async fn page_witness(
        &self, home: &HeadState, version: Version, header: &FrameHeader,
    ) -> Result<Option<SingleLogTimeWitness>> {
        let judged = |proving| home_step::judges_itself(proving).then_some(SingleLogTimeWitness::Judge);
        let proving = Proving {
            timed: header.system_time()?.is_some(), folded: time_folded(header, home), version: version.0,
            restored: home.meta.incarnation_at(version.0), at: None, checkpoint: None,
        };
        if let Some(judge) = judged(proving) { return Ok(Some(judge)); }
        let checkpoint = self.idle_time_checkpoint().await?;
        let at = header.coordinates()?.lsn(version).map(|at| at.0);
        if let Some(judge) = judged(Proving { at, checkpoint: checkpoint.map(|through| through.0), ..proving }) {
            return Ok(Some(judge));
        }
        Ok(self.latest_home_certificate_frame(home, version, Version(proving.restored), checkpoint).await?
            .map(|frame| SingleLogTimeWitness::OwnerFrame(Box::new(frame))))
    }

    async fn idle_time_checkpoint(&self) -> Result<Option<Lsn>> {
        let root = self.log.durable_root(self.database()).await.map_err(StorageRefusal::anomaly)?;
        Ok(root.map(|root| root.cursor().through()))
    }

    /// The version below which the history was collected.
    async fn collected_before(&self) -> Result<Version> {
        let standing = self.source.standings.read(self.source.database).await.map_err(StorageRefusal::anomaly)?;
        Ok(Version(step::collection_floor(standing.map(|standing| standing.collected_before.0))))
    }

    /// The frame that made the version `cut`. Birth records prove no page.
    async fn home_certificate_frame(&self, cut: Version) -> Result<Option<certificate::SealedFrame>> {
        if super::evidence_step::below_floor(cut.0, self.collected_before().await?.0) { return Ok(None); }
        let found = match self.source.kept.home(cut) {
            Some(found) => Some(found),
            None => {
                let end = self.log.tip(self.database()).await.map_err(StorageRefusal::anomaly)?;
                self.source.archive(self.log.as_ref()).home(cut, end).await?
            }
        };
        let Some((at, packet)) = found else { return Ok(None) };
        Ok(aligned_frame(&packet, at)?.map(|(frame, _)| frame))
    }

    async fn latest_home_certificate_frame(
        &self, home: &HeadState, through: Version, after: Version, idle_through: Option<Lsn>,
    ) -> Result<Option<certificate::SealedFrame>> {
        let sought = Sought { home, floor: self.collected_before().await?, after, through, idle_through };
        let mut next = self.log.tip(self.database()).await.map_err(StorageRefusal::anomaly)?;
        while let Some(packet) = self.newest_packet(next).await? {
            if let Some((pick, at)) = sought.newest_in(&packet, next)? { return picked_frame(pick, &packet, at); }
            let Some(before) = packet.first().previous() else { break };
            next = before;
        }
        Ok(None)
    }

    /// The packet that holds `at`, or else the newest one below it.
    async fn newest_packet(&self, at: Lsn) -> Result<Option<CommittedPacket>> {
        let log = self.log.as_ref();
        if let Some(packet) = self.source.holding(log, at).await? { return Ok(Some(packet)); }
        let below = self.source.archive(log).packs_through(at).await?.last().map(|pack| Lsn(step::applied_top(at.0, pack.last.0)));
        match below {
            Some(below) => self.source.holding(log, below).await,
            None => Ok(None),
        }
    }
}

/// The record that the search for a time wants: the newest one after `after` and at most at `through` that tells a time.
struct Sought<'h> {
    home: &'h HeadState,
    /// The version below which the history was collected.
    floor: Version,
    after: Version,
    through: Version,
    idle_through: Option<Lsn>,
}

impl Sought<'_> {
    /// The newest record of `packet` at or below `last` that ends the search, and what it says.
    fn newest_in(&self, packet: &CommittedPacket, last: Lsn) -> Result<Option<(Pick, Lsn)>> {
        for at in (packet.first().0..=packet.last().0.min(last.0)).rev().map(Lsn) {
            let pick = self.pick(packet, at)?;
            if !matches!(pick, Pick::Older) { return Ok(Some((pick, at))); }
        }
        Ok(None)
    }

    /// What the record at `at` says of the search. A birth record says nothing.
    fn pick(&self, packet: &CommittedPacket, at: Lsn) -> Result<Pick> {
        let version = packet.frame(at).ok_or_else(super::invalid_evidence)?.cut.version();
        // Most records are newer than the page or tell no time, so no signature is checked before the pick.
        let Some((header, time)) = aligned_header(packet, at)? else { return Ok(Pick::Older) };
        let record = candidate(self.home, at, &header, version, time, self.idle_through);
        Ok(home_step::picks(record, self.floor.0, self.after.0, self.through.0))
    }
}

/// The checked certificate of the record that the search took.
fn picked_frame(pick: Pick, packet: &CommittedPacket, at: Lsn) -> Result<Option<certificate::SealedFrame>> {
    match pick {
        Pick::Take => Ok(aligned_frame(packet, at)?.map(|(frame, _)| frame)),
        Pick::Older | Pick::Stop => Ok(None),
    }
}

/// What the search for a time looks at in the record at `at`. A record that only witnesses a time tells it once a root covers it.
#[allow(clippy::let_and_return, reason = "The shell gate reads the record as one named value.")]
fn candidate(
    home: &HeadState, at: Lsn, header: &FrameHeader, version: Version, time: Option<Timestamp>, idle_through: Option<Lsn>,
) -> Candidate {
    let tells_time = step::tells_time(time.is_some(), header.idle_witness().is_some(), at.0, idle_through.map(|end| end.0));
    let record = Candidate {
        version: version.0, tells_time, undone: home.meta.undone_restore(version.0).is_some(),
    };
    record
}

/// Whether the head has taken in the time that `header` only witnessed.
fn time_folded(header: &FrameHeader, home: &HeadState) -> bool {
    home_step::time_folded(header.idle_witness().map(|at| at.0), home.meta.witnessed_lo().map(|at| at.0))
}

/// The header of the frame at `at` with the time that it commits. `None` for a birth record.
fn aligned_header(packet: &CommittedPacket, at: Lsn) -> Result<Option<(FrameHeader, Option<Timestamp>)>> {
    let frame = packet.frame(at).ok_or_else(super::invalid_evidence)?;
    let header = StoredFrame::decode(&frame.body)?.opening.header;
    match step::page_header(header.requires_extension(), header.is_genesis()) {
        step::Header::Unsupported => return Err(Invalid::FrameExtensionUnsupported.anomaly()),
        step::Header::Birth => return Ok(None),
        step::Header::Record => {}
    }
    let time = header.system_time()?;
    Ok(Some((header, time)))
}

/// The certificate of the frame at `at`, checked, with the time that it commits. `None` for a birth record.
fn aligned_frame(packet: &CommittedPacket, at: Lsn) -> Result<Option<(certificate::SealedFrame, Option<Timestamp>)>> {
    let frame = packet.certificate_frame(at).map_err(StorageRefusal::anomaly)?;
    let time = admit_aligned_frame(&frame)?;
    Ok(time.map(|(_, time)| (frame, time)))
}

fn admit_aligned_frame(frame: &certificate::SealedFrame) -> Result<Option<(Version, Option<Timestamp>)>> {
    let opened = frame.verified_opening().map_err(Invalid::anomaly)?;
    let version = AlignedFacts.home_version(&opened)?;
    if opened.opening().header.is_genesis() { return Ok(None); }
    let time = match AlignedFacts.clock(&opened).map_err(|_| Invalid::Malformed.anomaly())? {
        FrameClock::Untimed => None,
        FrameClock::Batch(time) => Some(time),
    };
    Ok(Some((version, time)))
}

pub fn owner_certificate_required(version: Version) -> Anomaly {
    Anomaly::from_code(CERTIFICATE_REQUIRED, "A verifying certificate is required for this cut")
        .with_context("cut", version.0.into())
}

/// The ordinal authenticated by the single-log certificate.
pub use rtdb_storage_encoding::coord::HOME_OWNER;

/// Home owns the entire address space.
pub fn single_log_scope_owner(window: &CellRange, hint: Option<u32>) -> Result<u32> {
    if !step::accepts_owner(CellRange::ALL.overlaps(window), hint, HOME_OWNER) {
        return Err(Invalid::Owners.anomaly());
    }
    Ok(HOME_OWNER)
}

pub fn single_log_page_cut(after: Version, limit: Version, partial: bool) -> Option<Version> {
    step::page_cut(after.0, limit.0, partial).map(Version)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn single_log_owner_pages_use_home_and_finish_a_partial_commit_before_advancing() {
        let part = CellRange::new(1, Some(2)).unwrap();
        assert_eq!(single_log_scope_owner(&part, None).unwrap(), HOME_OWNER);
        assert_eq!(single_log_scope_owner(&part, Some(HOME_OWNER)).unwrap(), HOME_OWNER);
        assert_eq!(single_log_scope_owner(&part, Some(1)).unwrap_err().code, rtdb_frame_evidence::errors::CERTIFICATE_INVALID);
        assert_eq!(single_log_page_cut(Version(2), Version(4), true), Some(Version(2)));
        assert_eq!(single_log_page_cut(Version(2), Version(4), false), Some(Version(4)));
        assert_eq!(single_log_page_cut(Version(4), Version(4), false), None);
    }
}
