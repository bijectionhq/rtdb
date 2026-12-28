//! Single-log owner page evidence from Home's retained stream.

#[path = "home_archive_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod home_archive_step;
use home_archive_step as step;

use rtdb_log::physical::{Head, Lsn};
use rtdb_fold_persisted::head::HeadState;
use rtdb_frame_evidence::{certificate::{self, ClientState, Invalid, ReadKind, Selection, SingleLogTimeWitness, VerifiedOwnerPage}, errors::CERTIFICATE_REQUIRED, frame_facts::{AlignedFacts, FrameClock, FrameFacts}};
use rtdb_log::{DatabaseLog, log_anomaly, restorable_floor::RetainedHistory, sealed_frame::SealedFrame};
use rtdb_storage_encoding::coord::Version;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use rtdb_domain::{cell::CellRange};

use super::{ArchiveSource, home_step::{self, Candidate, Pick, Proving}};

/// A passive reader of the checked Home log and its retained seal packs.
pub struct HomeArchive {
    log: DatabaseLog,
    source: ArchiveSource,
}

pub struct CertifiedHomePage {
    pub version: Version,
    pub frame: certificate::SealedFrame,
    pub witness: Option<SingleLogTimeWitness>,
    pub owner: VerifiedOwnerPage,
}

impl HomeArchive {
    pub fn new(log: DatabaseLog, source: ArchiveSource) -> Self { Self { log, source } }

    pub fn log(&self) -> &DatabaseLog { &self.log }

    #[allow(clippy::too_many_arguments)]
    pub async fn certify(
        &self, home: &HeadState, applied: Version, after: Version, through: Version, selection: &Selection,
        hint: Option<u32>, partial: bool,
    ) -> Result<CertifiedHomePage> {
        let missing = || owner_certificate_required(through);
        let index = step::selected_window(selection.windows.len(), selection.tables.len()).ok_or_else(missing)?;
        let window = selection.windows.get(index).ok_or_else(missing)?;
        let owner = single_log_scope_owner(window, hint)?;
        let limit = through.min(home.cut().basis.version());
        let top = Version(step::applied_top(through.0, applied.0));
        let (version, frame) = self.page_frame(home, through, after, limit, top, partial).await?;
        home.check_not_undone(version.0)?;
        let witness = self.page_witness(home, version, &frame.opening.header).await?;
        let mut client = ClientState::default();
        let kind = ReadKind::OwnerPage { after: after.0, owner, witness: witness.clone() };
        let verified = certificate::verify_single_log_owner_cut(
            &frame, self.log.database().into_bytes(), version.0, selection, &kind,
            &mut client, Some(self.log.verifier.as_ref()),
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
            self.latest_home_certificate_frame(home, top, limit.max(after).max(marker), checkpoint)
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
        &self, home: &HeadState, version: Version, header: &rtdb_frame_evidence::frame_header::FrameHeader,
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
        Ok(rtdb_fold_persisted::durable_roots::newest_checkpoint(self.source.store.as_ref(), self.log.database()).await?
            .map(|checkpoint| checkpoint.through))
    }

    async fn first_aligned(&self, middle: u64, high: u64) -> Result<Option<(u64, Version, SealedFrame)>> {
        for at in middle..=high {
            if let Some(frame) = self.source.frame(&self.log, Lsn(at)).await?
                && let Some((version, _)) = admit_aligned_frame(&frame)?
            {
                return Ok(Some((at, version, frame)));
            }
        }
        Ok(None)
    }

    /// The first continuing Home frame at this version. Search physical positions, keeping the logical collection floor.
    async fn home_certificate_frame(&self, cut: Version) -> Result<Option<certificate::SealedFrame>> {
        let (floor, end) = home_certificate_extent(&self.log).await?;
        let mut remaining = step::positions(1, end.0);
        let mut first = None;
        while let Some((low, high)) = remaining {
            let middle = step::middle(low, high);
            if let Some((at, version, frame)) = self.first_aligned(middle, high).await? {
                if super::evidence_step::below_certificate_cut(version.0, cut.0, floor.0) {
                    remaining = step::later(at, high);
                    continue;
                }
                first = Some((version, frame));
            }
            remaining = step::earlier(low, middle);
        }
        first.filter(|(version, _)| *version == cut).map(|(_, frame)| as_certificate_frame(frame)).transpose()
    }

    async fn latest_home_certificate_frame(
        &self, home: &HeadState, through: Version, after: Version, idle_through: Option<Lsn>,
    ) -> Result<Option<certificate::SealedFrame>> {
        let (floor, end) = home_certificate_extent(&self.log).await?;
        for at in (1..=end.0).rev().map(Lsn) {
            let Some(frame) = self.source.frame(&self.log, at).await? else { continue };
            let Some((version, time)) = admit_aligned_frame(&frame)? else { continue };
            let record = candidate(home, at, &frame, version, time, idle_through);
            match home_step::picks(record, floor.0, after.0, through.0) {
                Pick::Take => return as_certificate_frame(frame).map(Some),
                Pick::Older => {}
                Pick::Stop => break,
            }
        }
        Ok(None)
    }
}

/// What the search for a time looks at in the record at `at`. A record that only witnesses a time tells it once a root covers it.
#[allow(clippy::let_and_return, reason = "The shell gate reads the record as one named value.")]
fn candidate(
    home: &HeadState, at: Lsn, frame: &SealedFrame, version: Version, time: Option<Timestamp>, idle_through: Option<Lsn>,
) -> Candidate {
    let idle = idle_through.is_some_and(|checkpoint| at <= checkpoint)
        && frame.frame.opening.header.idle_witness().is_some();
    let record = Candidate {
        version: version.0, tells_time: time.is_some() || idle, undone: home.meta.undone_restore(version.0).is_some(),
    };
    record
}

/// Whether the head has taken in the time that `header` only witnessed.
fn time_folded(header: &rtdb_frame_evidence::frame_header::FrameHeader, home: &HeadState) -> bool {
    home_step::time_folded(header.idle_witness().map(|at| at.0), home.meta.witnessed_lo().map(|at| at.0))
}

/// Home's collection floor is a version, independent of the physical end where the search starts.
pub async fn home_certificate_extent(log: &DatabaseLog) -> Result<(Version, Lsn)> {
    let observed = log.head().await.map_err(log_anomaly)?;
    let end = certificate_log_end(log, &observed.value).await?;
    let retained = RetainedHistory::from_head(&observed).map_err(log_anomaly)?;
    Ok((Version(retained.collected_before), end))
}

pub async fn certificate_log_end(log: &DatabaseLog, head: &Head) -> Result<Lsn> {
    match head {
        Head::Ended { cut, .. } => {
            rtdb_log::checked_head(log, head)?;
            Ok(cut.through)
        }
        Head::Open { .. } | Head::Sealed { .. } => Ok(rtdb_log::FreshProbe::new(log.clone()).cut().await?.position()),
    }
}

fn admit_aligned_frame(frame: &SealedFrame) -> Result<Option<(Version, Option<Timestamp>)>> {
    let opened = frame.frame.verify(&frame.witness, frame.position()?)?;
    let version = AlignedFacts.home_version(&opened)?;
    if opened.opening().header.is_genesis() { return Ok(None); }
    let time = match AlignedFacts.clock(&opened).map_err(|_| Invalid::Malformed.anomaly())? {
        FrameClock::Untimed => None,
        FrameClock::Batch(time) => Some(time),
    };
    Ok(Some((version, time)))
}

pub fn as_certificate_frame(SealedFrame { witness, frame, .. }: SealedFrame) -> Result<certificate::SealedFrame> {
    let seal = witness.seal.ok_or_else(|| Anomaly::from_code(CERTIFICATE_REQUIRED,
        "The committed frame has no Exact seal"))?;
    Ok(certificate::SealedFrame { genesis: witness.genesis, seal, opening: frame.opening, path: frame.path })
}

pub fn owner_certificate_required(version: Version) -> Anomaly {
    Anomaly::from_code(CERTIFICATE_REQUIRED, "A verifying certificate is required for this cut")
        .with_context("cut", version.0.into())
}

/// The ordinal authenticated by the single-log certificate.
pub use rtdb_storage_encoding::coord::HOME_OWNER;

/// Home owns the entire address space.
pub fn single_log_scope_owner(window: &CellRange, hint: Option<u32>) -> Result<u32> {
    if !CellRange::ALL.overlaps(window) || hint.is_some_and(|hint| hint != HOME_OWNER) {
        return Err(Invalid::Owners.anomaly());
    }
    Ok(HOME_OWNER)
}

pub fn single_log_page_cut(after: Version, limit: Version, partial: bool) -> Option<Version> {
    if partial && after <= limit { Some(after) } else { (after < limit).then_some(limit) }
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

    #[test]
    fn archive_evidence_refuses_an_authenticated_retired_frame() {
        use rtdb_log::physical::{
            BatchSeal, KeeperId, LOG_FORMAT, Member, NO_ROOT, NodeId, Signer, Zone, chain_base, plain_root,
            Predecessor, SegmentGenesis,
        };
        use rtdb_frame_evidence::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, FrameOpening};
        use rtdb_log::{sealed_frame::SealedFrames, writer_seal::WriterSeal};

        let signer = Signer::draw(rtdb_effects::system::entropy().as_ref()).unwrap();
        let at = Lsn(1);
        let log_ref = rtdb_log::log_address::log_ref(&rtdb_log::memory::named("cell", "pool").db(uuid::Uuid::from_u128(1)));
        let genesis = logkeeper_testkit::bind_writer(SegmentGenesis {
            writer_binding: logkeeper_testkit::unbound_writer(),
            format: LOG_FORMAT, admission: 0, quiet_ms: 0, log_ref, writer: [1; 32],
            writer_node: NodeId(1), segment_key: signer.public_key(), base: at, predecessor: Predecessor::Empty { opaque_root_digest: NO_ROOT },
            members: (1..=3).map(|id| Member { keeper: KeeperId(id), zone: Zone::new(format!("euw1-az{id}")).unwrap(), store: rtdb_log::physical::StoreIncarnation::volatile(KeeperId(id)) }).collect(),
            nonce: 1, last_allowed: Lsn(rtdb_log::physical::MAX_SEGMENT_RECORDS),
        });
        let header = FrameHeader::Continuing(ContinuingHeader {
            segment: genesis.id(), idle_rounds: Vec::new(), time: ContinuingTime::Untimed,
            coordinates: FrameCoordinates::default(), digest: [3; 32], commitment: None,
        });
        let mut bytes = header.encode().unwrap();
        const FRAME_COORDINATES_TAG: usize = 2 + 16 + 32;
        const RETIRED_CONTROL_STREAM: u8 = 0x08;
        bytes[FRAME_COORDINATES_TAG] |= RETIRED_CONTROL_STREAM;
        let opening = FrameOpening { header: FrameHeader::decode(&bytes).unwrap(), record_leaf: [7; 32] };
        let root = plain_root(at, [opening.commitment().unwrap()].into_iter()).unwrap();
        let seal = BatchSeal::sign_batch(&signer, genesis.id(), at, Lsn(0), chain_base(genesis.id()), [9; 32], root, at);
        let mut frame = SealedFrames::open(WriterSeal { genesis, seal: Some(seal) }, vec![opening], rtdb_log::physical::Replication::Standard).unwrap().take(at).unwrap();
        assert_eq!(admit_aligned_frame(&frame).unwrap_err().code, rtdb_frame_evidence::errors::FRAME_EXTENSION_UNSUPPORTED);
        frame.frame.opening.record_leaf[0] ^= 1;
        assert_eq!(admit_aligned_frame(&frame).unwrap_err().code, rtdb_log::seal_pack::malformed().code);
    }
}
