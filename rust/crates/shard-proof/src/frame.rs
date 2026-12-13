//! The one admission of a placed database's signed frame for a decision (SHARD review 2 §2).
//!
//! A shard decision that reads a frame's version or committed time takes it from an [`AdmittedFrame`], whose only
//! constructor authenticates the frame under its Exact seal. An owner database's frames and a Mark judge are critical
//! placed frames, so this crate, not the base frame codec, is the authority that opens them for a decision.

use crate::XactOpening;
use logkeeper_contract::Lsn;
use rtdb_history::certificate::{Invalid, SealedFrame};
use rtdb_history::frame_facts::{AlignedFacts, FenceTime, FrameClock, FrameFacts, LineKind, LinePosition, RestoreCommitment, VerifiedOpening};
use rtdb_history::frame_header::{ControlCommitment, ControlKind, FrameHeader, FrameStream, xact_control_digest};
use rtdb_history::lineage::Birth;
use rtdb_value::{coord::Version, error::Result, timestamp::Timestamp};

mod codec;
mod successor_genesis;
pub use successor_genesis::{decode_successor_genesis, encode_successor_genesis};
pub use codec::{PlacedCommitment, PlacedFrameHeader, PlacedTime};

/// Interprets authenticated extension frames and delegates aligned frames to the base codec.
pub struct PlacedFrameFacts;

impl FrameFacts for PlacedFrameFacts {
    fn line(&self, frame: &VerifiedOpening) -> Result<LinePosition> {
        let header = &frame.opening().header;
        if let Some(birth) = checked_successor(frame)? {
            return Ok(LinePosition { version: birth.first, kind: LineKind::Anchor });
        }
        let Some(bytes) = header.extension_bytes() else { return AlignedFacts.line(frame) };
        let coordinates = PlacedFrameHeader::decode(bytes)?.coordinates;
        let kind = match (coordinates.stream, coordinates.ordinal) {
            (FrameStream::Home, 0) => LineKind::Anchor,
            (FrameStream::Home, _) => LineKind::Home,
            (FrameStream::Control | FrameStream::Shard { .. }, _) => LineKind::Off,
        };
        Ok(LinePosition { version: coordinates.version(frame.at())?, kind })
    }

    fn clock(&self, frame: &VerifiedOpening) -> Result<FrameClock> {
        let header = &frame.opening().header;
        if checked_successor(frame)?.is_some() { return Ok(FrameClock::Untimed); }
        let Some(bytes) = header.extension_bytes() else { return AlignedFacts.clock(frame) };
        let placed = PlacedFrameHeader::decode(bytes)?;
        Ok(match (placed.coordinates.stream, placed.time) {
            (FrameStream::Home | FrameStream::Shard { .. }, PlacedTime::Committed(time)) => FrameClock::Batch(time),
            _ => FrameClock::Untimed,
        })
    }

    fn restore_commitment(&self, frame: &VerifiedOpening) -> Result<Option<RestoreCommitment>> {
        let header = &frame.opening().header;
        if checked_successor(frame)?.is_some() { return Ok(None); }
        let Some(bytes) = header.extension_bytes() else { return AlignedFacts.restore_commitment(frame) };
        let placed = PlacedFrameHeader::decode(bytes)?;
        if placed.coordinates.stream != FrameStream::Home || placed.time != PlacedTime::Untimed {
            return Ok(None);
        }
        let Some(PlacedCommitment::Restore(digest)) = placed.commitment else { return Ok(None) };
        Ok(Some(RestoreCommitment { at: frame.at(), version: placed.coordinates.version(frame.at())?, digest }))
    }

    fn fence_time(&self, frame: &VerifiedOpening) -> Result<FenceTime> {
        let header = &frame.opening().header;
        if checked_successor(frame)?.is_some() { return Ok(FenceTime::Skip); }
        let Some(bytes) = header.extension_bytes() else { return AlignedFacts.fence_time(frame) };
        let placed = PlacedFrameHeader::decode(bytes)?;
        if placed.coordinates.stream == FrameStream::Control {
            return Ok(FenceTime::Skip);
        }
        Ok(match placed.time {
            PlacedTime::Untimed => FenceTime::Skip,
            PlacedTime::Committed(time) => FenceTime::Batch(time.0),
            PlacedTime::Pending(time) => FenceTime::Pending(time.0),
            PlacedTime::Terminal(original) => FenceTime::Terminal { original: placed.coordinates.own_lsn(original)? },
        })
    }

    fn birth(&self, frame: &VerifiedOpening) -> Result<Option<Birth>> {
        if let Some(birth) = checked_successor(frame)? { return Ok(Some(Birth::Forked(birth.birth))); }
        if frame.opening().header.is_genesis() { return AlignedFacts.birth(frame); }
        Ok(None)
    }

    fn succession_first(&self, frame: &VerifiedOpening) -> Result<Option<Version>> {
        if !frame.opening().header.requires_extension() {
            return AlignedFacts.succession_first(frame);
        }
        Ok(checked_successor(frame)?.map(|birth| birth.first))
    }
}

fn checked_successor(frame: &VerifiedOpening) -> Result<Option<rtdb_history::frame_header::SuccessorGenesis>> {
    let Some(birth) = decode_successor_genesis(&frame.opening().header)? else { return Ok(None); };
    if birth.at != frame.at() || !frame.opens_birth_of(birth.birth.child().0) {
        return Err(rtdb_value::error::Anomaly::from_code(rtdb_history::errors::FRAME_HEADER, "The signed successor names a different birth position"));
    }
    Ok(Some(birth))
}

/// A frame authenticated under its Exact seal, with what a decision may read from it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdmittedFrame {
    pub(crate) at: u64,
    pub(crate) version: u64,
    pub(crate) database: [u8; 16],
    pub(crate) segment: [u8; 16],
    pub(crate) genesis_digest: [u8; 32],
    placed_header: Option<PlacedFrameHeader>,
    time: Option<Timestamp>,
}

impl AdmittedFrame {
    /// The frame's log position in its database.
    pub fn at(&self) -> Lsn { Lsn(self.at) }

    /// The database version the frame commits.
    pub fn version(&self) -> Version { Version(self.version) }

    /// The committed time its sealed header carries, if any.
    pub fn time(&self) -> Option<Timestamp> { self.time }

    pub fn stream(&self) -> FrameStream {
        self.placed_header.map_or(FrameStream::Home, |header| header.coordinates.stream)
    }

    pub(crate) fn control(&self) -> Option<ControlCommitment> {
        match self.placed_header.and_then(|header| header.commitment) {
            Some(PlacedCommitment::Control(control)) => Some(control),
            Some(PlacedCommitment::Restore(_)) | None => None,
        }
    }

    pub(crate) fn placed(&self) -> bool {
        self.placed_header.is_some_and(|header| header.placed)
    }

    pub fn mark_digest(&self) -> Option<[u8; 32]> {
        self.control().filter(|control| control.kind == ControlKind::Mark).map(|control| control.digest)
    }

    pub(crate) fn owner(&self) -> u32 {
        match self.stream() {
            FrameStream::Home | FrameStream::Control => 0,
            FrameStream::Shard { shard, .. } => shard.get(),
        }
    }

    /// Checks the transaction opening that names this coordinator receipt.
    pub fn opens_xact(&self, opening: &XactOpening, version: u64) -> bool {
        opening.valid() && opening.version == version && version.checked_add(1) == Some(self.version)
            && self.owner() == opening.coordinator && self.placed()
            && self.control().is_some_and(|control| control.kind == ControlKind::Xact
                && control.digest == xact_control_digest(Version(version), opening.coordinator, &opening.participants))
    }

    /// Checks that this frame commits the requested ordinary receipt.
    pub fn opens_batch(&self, version: Version, time: Timestamp) -> bool {
        self.control().is_none() && self.time() == Some(time) && self.version() == version
    }
}

/// Authenticates `frame` under its Exact seal and opens its decision coordinates. A frame that fails its seal or does not
/// open is refused typed (`rtdb.shard/certificate-invalid`) before any decision reads it.
pub fn admit_for_decision(frame: &SealedFrame) -> Result<AdmittedFrame> {
    admit_continuing(frame).map_err(Invalid::anomaly)
}

pub(crate) fn admit_continuing(frame: &SealedFrame) -> std::result::Result<AdmittedFrame, Invalid> {
    let opened = frame.verified_opening()?;
    if opened.opening().header.is_genesis() {
        return Err(Invalid::Malformed);
    }
    admitted(&opened, &frame.genesis)
}

/// Authenticates a retained opening for placed stream search. Genesis never occupies a continuing stream slot.
pub fn admit_retained_frame(frame: &rtdb_log::sealed_frame::SealedFrame) -> Result<Option<AdmittedFrame>> {
    let opened = frame.frame.verify(&frame.witness, frame.position()?)?;
    if opened.opening().header.is_genesis() { return Ok(None); }
    admitted(&opened, &frame.witness.genesis).map(Some).map_err(Invalid::anomaly)
}

fn admitted(
    opened: &VerifiedOpening, genesis: &logkeeper_contract::SegmentGenesis,
) -> std::result::Result<AdmittedFrame, Invalid> {
    let header = &opened.opening().header;
    let (version, time, placed_header) = if let Some(bytes) = header.extension_bytes() {
        let placed = PlacedFrameHeader::decode(bytes).map_err(|_| Invalid::Malformed)?;
        let version = placed.coordinates.version(opened.at()).map_err(|_| Invalid::Malformed)?;
        let time = match placed.time {
            PlacedTime::Committed(time) => Some(time),
            _ => None,
        };
        (version, time, Some(placed))
    } else {
        let version = AlignedFacts.line(opened).map_err(|_| Invalid::Malformed)?.version;
        let time = match AlignedFacts.clock(opened).map_err(|_| Invalid::Malformed)? {
            FrameClock::Untimed => None,
            FrameClock::Batch(time) => Some(time),
        };
        (version, time, None)
    };
    Ok(AdmittedFrame {
        at: opened.at().0, version: version.0, time, placed_header,
        database: genesis.db.db.0.to_be_bytes(),
        segment: genesis.id().0.to_be_bytes(),
        genesis_digest: rtdb_history::writer_evidence::segment_genesis_digest(&genesis.bytes()),
    })
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::{
        BatchSeal, CellId, DbId, DbRef, FeedKey, KeeperId, LOG_FORMAT, Member, NodeId, PlainBatch, PoolId, Predecessor, SegmentGenesis,
        Signer, Zone, chain_base, plain_root,
    };
    use rtdb_history::frame_header::{
        FrameCoordinates, FrameHeader, FrameOpening, RestoredControlFields, RestoredRecordOpening,
    };

    use super::*;

    // Fixture guessed from `rtdb_history::certificate::tests` (`genesis`, `sealed`, `header`); unrun (VERIFY-DEBT).
    fn sealed(at: u64, version: u64, time: PlacedTime) -> SealedFrame {
        seal_frame(at, |segment| PlacedFrameHeader {
            segment, time,
            coordinates: FrameCoordinates::aligned(version as i64 - at as i64),
            digest: [version as u8; 32], placed: true, commitment: None,
        })
    }

    fn seal_frame(at: u64, header: impl FnOnce(logkeeper_contract::SegmentId) -> PlacedFrameHeader) -> SealedFrame {
        seal_opening(at, |segment| FrameHeader::decode(&header(segment).encode().unwrap()).unwrap())
    }

    fn seal_opening(at: u64, header: impl FnOnce(logkeeper_contract::SegmentId) -> FrameHeader) -> SealedFrame {
        let signer = Signer::from_seed(&[1; 32]);
        let genesis = SegmentGenesis {
            format: LOG_FORMAT,
            db: DbRef { cell: CellId::new("cell").unwrap(), pool: PoolId::new(logkeeper_contract::DomainId::new("domain").unwrap(), logkeeper_contract::PoolName::new("pool").unwrap()), db: DbId(1) },
            feed_key: FeedKey::for_database(DbId(1)),
            writer: [1; 32],
            writer_node: NodeId(1),
            segment_key: signer.public_key(),
            base: Lsn(1),
            predecessor: Predecessor::Empty,
            members: (1..=3).map(|n| Member { keeper: KeeperId(n), zone: Zone::new(format!("euw1-az{n}")).unwrap() }).collect(),
            masking_base: Lsn(0),
            nonce: 1,
            last_allowed: Lsn(logkeeper_contract::MAX_SEGMENT_RECORDS), time_floor: 0,
        };
        let opening = FrameOpening { header: header(genesis.id()), record_leaf: [at as u8; 32] };
        let commit = opening.commitment().unwrap();
        let root = plain_root(Lsn(at), [commit].into_iter()).unwrap();
        let chain = chain_base(genesis.id());
        let seal = BatchSeal::sign_batch(&signer, genesis.id(), Lsn(at), Lsn(at - 1), chain, chain, root, Lsn(at));
        let path = PlainBatch { seal, commits: vec![commit] }.path(Lsn(at)).unwrap();
        SealedFrame { genesis, seal, opening, path }
    }

    #[test]
    fn only_a_signed_loss_successor_cut_above_its_log_position_names_a_first_version() -> Result<()> {
        use rtdb_history::{frame_header::SuccessorGenesis, lineage::{ForkOrigin, ForkPoint, ForkedBirth, LossStart}};
        use rtdb_value::coord::{Cut, DatabaseId, TimedCut};

        let child = DatabaseId(1_u128.to_be_bytes());
        let lost = DatabaseId([3; 16]);
        let point = ForkPoint { cut: TimedCut { basis: Cut::new(lost.0, 30), system_time: Timestamp(300) }, filter: None };
        let birth = ForkedBirth::new(child, ForkOrigin::SucceedsLoss { lost, start: LossStart::At(point) })?;
        let base = Lsn(1);
        let successor = SuccessorGenesis { birth, at: base, first: Version(51), composed_root: [7; 32] };
        let signed = seal_opening(base.0, |segment| encode_successor_genesis(successor, segment, [3; 32]).unwrap());
        let opening = signed.verified_opening().unwrap();
        assert_eq!(PlacedFrameFacts.succession_first(&opening)?, Some(Version(51)));
        assert_eq!(PlacedFrameFacts.birth(&opening)?, Some(Birth::Forked(birth)));
        assert_eq!(AlignedFacts.succession_first(&opening).unwrap_err().code, rtdb_history::errors::FRAME_EXTENSION_UNSUPPORTED);

        let aligned = seal_opening(base.0, |segment| FrameHeader::Genesis {
            segment, birth: Birth::Forked(birth), coordinates: successor.coordinates().unwrap(), digest: [3; 32],
        }).verified_opening().unwrap();
        assert_eq!(AlignedFacts.succession_first(&aligned)?, Some(Version(51)));
        assert_eq!(PlacedFrameFacts.succession_first(&aligned)?, Some(Version(51)));

        let at_physical_position = seal_opening(base.0, |segment| FrameHeader::Genesis {
            segment, birth: Birth::Forked(birth), coordinates: FrameCoordinates::default(), digest: [3; 32],
        }).verified_opening().unwrap();
        assert_eq!(AlignedFacts.succession_first(&at_physical_position)?, None);

        let wrong_position = seal_opening(base.0 + 1, |segment| encode_successor_genesis(successor, segment, [3; 32]).unwrap());
        assert!(PlacedFrameFacts.succession_first(&wrong_position.verified_opening().unwrap()).is_err());
        let wrong_child = ForkedBirth::new(DatabaseId([4; 16]), birth.origin())?;
        let signed = seal_opening(base.0, |segment| encode_successor_genesis(
            SuccessorGenesis { birth: wrong_child, ..successor }, segment, [3; 32],
        ).unwrap());
        assert!(PlacedFrameFacts.succession_first(&signed.verified_opening().unwrap()).is_err());
        let continuing = sealed(4, 9, PlacedTime::Untimed).verified_opening().unwrap();
        assert_eq!(PlacedFrameFacts.succession_first(&continuing)?, None);
        assert_eq!(AlignedFacts.succession_first(&continuing).unwrap_err().code, rtdb_history::errors::FRAME_EXTENSION_UNSUPPORTED);
        Ok(())
    }

    #[test]
    fn an_admitted_frame_opens_its_sealed_position_version_and_time() {
        let frame = sealed(4, 9, PlacedTime::Committed(Timestamp(7)));
        let admitted = admit_for_decision(&frame).unwrap();
        assert_eq!((admitted.at(), admitted.version(), admitted.time()), (Lsn(4), Version(9), Some(Timestamp(7))));
    }

    #[test]
    fn a_frame_outside_its_seal_is_refused_before_a_decision_reads_it() {
        let mut frame = sealed(4, 9, PlacedTime::Untimed);
        frame.opening.record_leaf = [0xee; 32];
        assert_eq!(admit_for_decision(&frame).unwrap_err().code, rtdb_history::errors::CERTIFICATE_INVALID);
    }

    #[test]
    fn a_placed_pending_opening_is_untimed_and_requires_an_installed_interpreter() {
        let frame = sealed(4, 9, PlacedTime::Pending(Timestamp(7))).verified_opening().unwrap();
        assert_eq!(PlacedFrameFacts.line(&frame).unwrap(), LinePosition { version: Version(9), kind: LineKind::Anchor });
        assert_eq!(PlacedFrameFacts.clock(&frame).unwrap(), FrameClock::Untimed);
        assert_eq!(PlacedFrameFacts.fence_time(&frame).unwrap(), FenceTime::Pending(7));
        assert_eq!(PlacedFrameFacts.restore_commitment(&frame).unwrap(), None);
        for error in [
            AlignedFacts.line(&frame).unwrap_err(),
            AlignedFacts.clock(&frame).unwrap_err(),
            AlignedFacts.restore_commitment(&frame).unwrap_err(),
            AlignedFacts.fence_time(&frame).unwrap_err(),
        ] {
            assert_eq!(error.code, rtdb_history::errors::FRAME_EXTENSION_UNSUPPORTED);
        }
    }

    #[test]
    fn the_placed_codec_preserves_v10_and_refuses_the_reserved_coordinate_bit() {
        let sealed = sealed(9, 4, PlacedTime::Terminal(Version(3)));
        let bytes = sealed.opening.header.encode().unwrap();
        let placed = PlacedFrameHeader::decode(&bytes).unwrap();
        assert_eq!(placed.coordinates.offset, -5);
        assert_eq!(placed.time, PlacedTime::Terminal(Version(3)));
        assert_eq!(placed.encode().unwrap(), bytes);

        let mut reserved = bytes.clone();
        reserved[50] |= 0x04;
        assert!(PlacedFrameHeader::decode(&reserved).is_err());
        let mut trailer = bytes;
        trailer.push(0);
        assert!(PlacedFrameHeader::decode(&trailer).is_err());
    }

    #[test]
    fn a_control_mark_keeps_its_off_line_version_and_is_not_a_batch_clock() {
        let sealed = seal_frame(12, |segment| PlacedFrameHeader {
            segment, time: PlacedTime::Committed(Timestamp(7)),
            coordinates: FrameCoordinates { stream: FrameStream::Control, offset: -3, ordinal: 1 },
            digest: [3; 32], placed: true,
            commitment: Some(PlacedCommitment::Control(ControlCommitment { kind: ControlKind::Mark, digest: [5; 32] })),
        });
        let frame = sealed.verified_opening().unwrap();
        assert_eq!(PlacedFrameFacts.line(&frame).unwrap(), LinePosition { version: Version(9), kind: LineKind::Off });
        assert_eq!(PlacedFrameFacts.clock(&frame).unwrap(), FrameClock::Untimed);
        assert_eq!(PlacedFrameFacts.fence_time(&frame).unwrap(), FenceTime::Skip);
        assert_eq!(admit_for_decision(&sealed).unwrap().time(), Some(Timestamp(7)));
    }

    #[test]
    fn a_terminal_maps_its_original_through_its_signed_home_offset() {
        for (version, named, original) in [(20, 19, Lsn(19)), (30, 19, Lsn(9)), (15, 14, Lsn(19))] {
            let frame = sealed(20, version, PlacedTime::Terminal(Version(named))).verified_opening().unwrap();
            assert_eq!(PlacedFrameFacts.fence_time(&frame).unwrap(), FenceTime::Terminal { original });
        }
        let frame = sealed(20, 40, PlacedTime::Terminal(Version(19))).verified_opening().unwrap();
        assert_eq!(PlacedFrameFacts.fence_time(&frame).unwrap_err().code.name, "rtdb/version-unmapped");
    }

    #[test]
    fn a_signed_placed_restore_commits_its_version_position_and_fields() {
        let opening = RestoredRecordOpening {
            salt: [2; 32],
            fields: RestoredControlFields {
                marker_position: Lsn(4), marker_version: Version(9), cap_position: Version(7),
                cap_time_micros: Some(5), previous_marker: None, restore_time_micros: Some(5),
            },
        };
        let frame = seal_frame(4, |segment| PlacedFrameHeader {
            segment, time: PlacedTime::Untimed,
            coordinates: FrameCoordinates::aligned(5), digest: [4; 32], placed: true,
            commitment: Some(PlacedCommitment::Restore(opening.digest().unwrap())),
        }).verified_opening().unwrap();
        let commitment = PlacedFrameFacts.restore_commitment(&frame).unwrap().unwrap();
        assert!(opening.verifies_commitment(&commitment).unwrap());
        assert!(!opening.verifies_commitment(&RestoreCommitment { at: Lsn(5), ..commitment }).unwrap());
        assert!(!opening.verifies_commitment(&RestoreCommitment { version: Version(10), ..commitment }).unwrap());
        assert!(!opening.verifies_commitment(&RestoreCommitment { digest: [0; 32], ..commitment }).unwrap());
    }
}
