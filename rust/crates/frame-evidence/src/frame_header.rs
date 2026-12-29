//! Public metadata authenticated by the log writer's batch seal.

#![allow(unexpected_cfgs)]

use sha2::{Digest as _, Sha256};
use {logkeeper_contract::{BatchSeal, EvidenceVerifier, IdentityVerifier, Lsn, SegmentHeader, SegmentId}, logkeeper_proto::SegmentGenesis};
use std::collections::BTreeMap;
use crate::writer_evidence::BatchOpening;
use rtdb_history::lineage::Birth;
use rtdb_value::{error::Result, timestamp::Timestamp};

/// Aligned header fields supplied by the appender before committing to the payload.
pub enum HeaderInput {
    Genesis { birth: Birth },
    /// `decision` commits a typed decision's recorded outcome ([`HeaderCommitment::Decision`]).
    Continuing { time: ContinuingTime, decision: Option<[u8; 32]> },
    Restored { fields: RestoredControlFields },
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod restored;
pub use restored::RestoredControlFields;

impl RestoredControlFields {
    /// A compact marker followed by the physical slot, previous version
    /// and commit instant. The compact marker fixes the total length.
    pub fn encode_canonical(&self) -> Result<Vec<u8>> {
        self.write().ok_or_else(malformed)
    }

    /// Rejects extra bytes and any opening with an invalid control field.
    pub fn decode_canonical(bytes: &[u8]) -> Result<Self> {
        Self::read(bytes).ok_or_else(malformed)
    }
}

const RESTORED_OPENING_VERSION: u8 = 4;

/// Keyless opening of a `Record::Restored` through `FrameHeader.restore_digest`.
/// The compact marker binds both logical endpoints and the optional data time.
/// The suffix binds the physical slot, previous marker and commit time.
/// Only the domain-separated sub-salt `salt_r` leaves the protected record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RestoredRecordOpening {
    pub fields: RestoredControlFields,
    pub salt: [u8; 32],
}

impl RestoredRecordOpening {
    pub fn plaintext(&self) -> Result<Vec<u8>> {
        self.fields.encode_canonical()
    }

    pub fn from_plaintext(salt: [u8; 32], plaintext: &[u8]) -> Result<Self> {
        let fields = RestoredControlFields::decode_canonical(plaintext)?;
        Ok(Self { fields, salt })
    }

    pub fn digest(&self) -> Result<[u8; 32]> {
        restore_digest(&self.salt, &self.fields)
    }

    /// Checks the opening against an authenticated restore commitment.
    pub fn verifies_digest(&self, digest: [u8; 32]) -> Result<bool> {
        Ok(self.fields.valid() && self.digest()? == digest)
    }

    pub fn verifies_commitment(&self, commitment: &crate::frame_facts::RestoreCommitment) -> Result<bool> {
        Ok(commitment.at == self.fields.marker_position && commitment.version == self.fields.marker_version
            && self.verifies_digest(commitment.digest)?)
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let canonical = self.fields.encode_canonical()?;
        Ok(restored_opening_step::opening_bytes(RESTORED_OPENING_VERSION, &self.salt, &canonical))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let (salt, fields) = restored_opening_step::opened(bytes, RESTORED_OPENING_VERSION).ok_or_else(malformed)?;
        Self::from_plaintext(salt, fields)
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod coordinates;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod line_place;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decision_kind;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod header;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod local;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod placement;
mod plain_commitment;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod restored_opening_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod version_line;
pub use coordinates::{FrameAddress, FrameCoordinates, FrameStream};
pub use decision_kind::DecisionKind;
pub use header::{ContinuingHeader, ContinuingTime, ExtensionBytes, FrameHeader, HeaderCommitment, IdleEvidence};
pub use local::{LOCAL_CELL, LocalHeader, LocalPlace, is_local_cell};
pub(crate) use placement::open_receipt;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod refusal;
use refusal::{malformed, misaligned, unaligned_cut, unheld_version, unmapped_version, unsupported_stream};
pub use refusal::extension_unsupported;

const PLAIN_HEADER: &[u8] = b"rtdb/plain-header/v1\0";
const PLAIN_COMMIT: &[u8] = b"rtdb/plain-commit/v1\0";
const _: () = assert!(rtdb_value::framing::apart(PLAIN_HEADER, PLAIN_COMMIT));

/// The most bytes a continuing frame header encodes to ([`FrameHeader::encode`]): the header version, the variant and the
/// hiding digest (1 + 1 + 32), the tag byte (1), a time (8), an offset (8), a shard stream's shard, epoch and home
/// epoch (4 + 8 + 8), an ordinal (4), and a restore, decision or control commitment (1 + 32;
/// no two coexist, and a control
/// commitment's kind rides in its tag byte, R79 §3.1), each counted whether or not the others can occur with it.
const CONTINUING_FRAME_HEADER_MAX_BYTES: usize = (1 + 1 + 16 + 32) + 1 + 8 + 8 + (4 + 8 + 8) + 4 + (1 + 32);
/// Retained evidence keeps this header and the record leaf, never the body. `RTDB.Writer.LogHeadroom.openingBytes` is this
/// limit for every client record, whatever its submit holds.
const _: () = assert!(32 + CONTINUING_FRAME_HEADER_MAX_BYTES <= 160);
/// Genesis uses the same fixed prefix and coordinates, with a canonical birth in place of time and restore or control commitment.
const GENESIS_FRAME_HEADER_MAX_BYTES: usize = (1 + 1 + 16 + 32) + 1 + 8 + (4 + 8 + 8) + 4 + Birth::MAX_CANONICAL_BYTES;
pub const FRAME_HEADER_MAX_BYTES: usize = if GENESIS_FRAME_HEADER_MAX_BYTES > CONTINUING_FRAME_HEADER_MAX_BYTES {
    GENESIS_FRAME_HEADER_MAX_BYTES
} else {
    CONTINUING_FRAME_HEADER_MAX_BYTES
};

/// The magic, the opened frame's stored length, the opening length, and the record leaf.
const FRAME_ENVELOPE_MAX_BYTES: usize = 12 + 4 + 4 + 32;
/// The most a continuing frame can add to its payload, including the opened representation.
pub const CONTINUING_FRAME_OVERHEAD_MAX: usize = FRAME_ENVELOPE_MAX_BYTES + CONTINUING_FRAME_HEADER_MAX_BYTES;
/// The most any frame can add to its payload, including the opened representation and genesis birth evidence.
pub const FRAME_OVERHEAD_MAX: usize = FRAME_ENVELOPE_MAX_BYTES + FRAME_HEADER_MAX_BYTES;

mod idle;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod idle_bound;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod layout;
mod opening;
mod split_history;
mod wire;
pub use idle::{IdleRound, RoundJudge};
#[cfg(test)]
pub(crate) use idle::keeper_bounds;
pub use opening::FrameOpening;
pub use split_history::{IdleRefusal, SplitHistory, split_history};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod commitment;

mod control;
pub use control::{ControlCommitment, ControlKind, mark_fold_digest, xact_control_digest};

/// Single pure derivation of an idle Beacon's authenticated X-7 widened lower
/// bound from its committed signed rounds (`[unfolded_appends..., fresh]`) and
/// durable widening `floor`.
///
/// Every round (`fresh` and each unfolded append round, including rolled-over
/// predecessor tail segments) is verified against its segment header and
/// `judge`, and each keeper reading is widened by
/// `stamp.clock_bounds.union(floor)` (never shrinking any keeper's signed
/// bounds). Neither process state nor node deployment configuration participates
/// in the derivation during verification or replay, so writer sealing, log
/// reopen/replay, and offline certificate verification derive the exact same
/// [`rtdb_domain::lapse::SafeLowerBound`].
///
/// The writer that seals a Beacon judges its rounds as fresh evidence, and a reader of the frame as kept evidence.
/// `judge` says which.
pub fn derive_idle_witness(
    genesis: &SegmentHeader,
    tail: Option<&BTreeMap<SegmentId, SegmentHeader>>,
    rounds: &[IdleRound],
    at: Lsn,
    judge: RoundJudge<'_>,
    floor: rtdb_domain::lapse::ClockBounds,
) -> Option<rtdb_domain::lapse::SafeLowerBound> {
    let (fresh, appends) = rounds.split_last()?;
    if !floor.is_valid() || !idle_bound::is_whole(rounds, at) {
        return None;
    }
    let asked = judge.asked_bound(&fresh.stamps, genesis, floor)?;
    let mut folded = Vec::with_capacity(appends.len());
    for round in appends {
        let segment = round.stamps.segment;
        let header = if segment == genesis.id() { genesis } else { tail?.get(&segment)? };
        if !header.log_ref.same_log(&genesis.log_ref) {
            return None;
        }
        let bound = judge.append_bound(&round.stamps, header, floor)?;
        folded.push(idle_bound::Folded { through: round.through, segment, bound });
    }
    let older: Vec<SegmentId> = tail.into_iter().flat_map(|tail| tail.keys().copied()).collect();
    idle_bound::lower_bound(genesis.id(), at, &older, asked, &folded)
}

impl FrameHeader {
    /// Shortest encoded `FrameHeader::Continuing` (version, variant, hiding digest, zero flags).
    pub const MIN_CONTINUING_BYTES: usize = 1 + 1 + 16 + 32 + 1;
    /// Shortest encoded `FrameHeader::Genesis` (fixed continuing prefix plus minimal canonical `Birth`).
    pub const MIN_GENESIS_BYTES: usize = Self::MIN_CONTINUING_BYTES + Birth::MIN_CANONICAL_BYTES;

    pub fn idle_rounds(&self) -> &[IdleRound] {
        match self {
            Self::Continuing(next) => &next.idle_rounds,
            Self::Genesis { .. } | Self::Local(_) | Self::Extension { .. } => &[],
        }
    }

    /// Componentwise union of the authenticated widening floor and every
    /// keeper-signed [`rtdb_domain::lapse::ClockBounds`] across
    /// [`Self::idle_rounds`], or `None` if no idle rounds or invalid bounds
    /// are present.
    pub fn idle_rounds_clock_bounds(&self) -> Option<rtdb_domain::lapse::ClockBounds> {
        let Self::Continuing(next) = self else { return None };
        idle_bound::signed_bounds(next.idle_floor(), &next.idle_rounds)
    }

    /// Verifies an idle Beacon header's signed rounds under its durable widening
    /// floor (`stamp.clock_bounds.union(floor)`) and checks that
    /// `ContinuingTime::Idle` equals the exact derived lower bound.
    /// The witness of a stored frame. Kept evidence.
    pub fn checked_idle_witness(&self, genesis: &SegmentHeader, at: Lsn, verifier: &dyn EvidenceVerifier) -> Option<Timestamp> {
        self.checked_idle_witness_bound(genesis, at, verifier).ok().map(|bound| Timestamp(bound.as_micros()))
    }

    /// Verifies an idle Beacon header's signed rounds under its durable widening
    /// floor and returns its authenticated [`rtdb_domain::lapse::SafeLowerBound`]
    /// (carrying the union of the signed keeper bounds and widening floor) iff
    /// `ContinuingTime::Idle` equals the exact derived lower bound from
    /// [`derive_idle_witness`]. The refusal carries what the rounds prove about their keepers. Kept evidence.
    pub fn checked_idle_witness_bound(
        &self,
        genesis: &SegmentHeader,
        at: Lsn,
        verifier: &dyn EvidenceVerifier,
    ) -> std::result::Result<rtdb_domain::lapse::SafeLowerBound, IdleRefusal> {
        self.judged_idle_witness(genesis, at, RoundJudge::Kept(verifier))
    }

    /// [`Self::checked_idle_witness_bound`] for the writer that seals this header now. Fresh evidence.
    pub fn sealed_idle_witness(
        &self, genesis: &SegmentHeader, at: Lsn, verifier: &dyn IdentityVerifier,
    ) -> Option<rtdb_domain::lapse::SafeLowerBound> {
        self.judged_idle_witness(genesis, at, RoundJudge::Fresh(verifier)).ok()
    }

    /// The rule of both.
    fn judged_idle_witness(
        &self, genesis: &SegmentHeader, at: Lsn, judge: RoundJudge<'_>,
    ) -> std::result::Result<rtdb_domain::lapse::SafeLowerBound, IdleRefusal> {
        let Self::Continuing(next) = self else { return Err(IdleRefusal::Unproven) };
        let lo = self.idle_witness().ok_or(IdleRefusal::Unproven)?;
        if self.segment() != genesis.id() {
            return Err(IdleRefusal::Unproven);
        }
        let Some(proven) = derive_idle_witness(genesis, next.idle_tail(), self.idle_rounds(), at, judge, next.idle_floor()) else {
            return Err(match split_history(genesis, next.idle_tail(), self.idle_rounds(), judge) {
                Some(found) => IdleRefusal::SplitHistory(Box::new(found)),
                None => IdleRefusal::Unproven,
            });
        };
        if proven.as_micros() == lo.0 { Ok(proven) } else { Err(IdleRefusal::Unproven) }
    }

    /// What the writer's seal signs of this frame. A header whose bytes do not read back as itself has none, because two
    /// headers would then share one signature.
    pub fn commitment(&self, record_leaf: &[u8; 32]) -> Result<[u8; 32]> {
        let encoded = self.encode()?;
        if Self::decode(&encoded)? != *self {
            return Err(malformed());
        }
        Ok(plain_commitment::of(PLAIN_HEADER, PLAIN_COMMIT, &encoded, record_leaf))
    }
}

impl FrameOpening {
    pub const MIN_CONTINUING_BYTES: usize = 32 + FrameHeader::MIN_CONTINUING_BYTES;
    pub const MIN_GENESIS_BYTES: usize = 32 + FrameHeader::MIN_GENESIS_BYTES;

    pub fn commitment(&self) -> Result<[u8; 32]> {
        self.header.commitment(&self.record_leaf)
    }

    /// Physical member at this path index, including birth placement and
    /// lineage. Callers must also bind the segment ID and verify the seal.
    pub fn batch_position(&self, genesis: &SegmentGenesis, seal: &BatchSeal, index: u64) -> Option<Lsn> {
        let birth = self.header.birth();
        if let Some(birth) = birth
            && !placement::origin(
                genesis.log_ref.log.0, u128::from_be_bytes(birth.database().0),
                birth.created().map(|(_, epoch)| epoch.0),
                matches!(genesis.predecessor, logkeeper_proto::Predecessor::Empty { .. }),
            )
        {
            return None;
        }
        placement::position(
            genesis.base.0, genesis.last_allowed.0, seal.previous_last.0, seal.last.0, index, birth.is_some(),
        ).map(Lsn)
    }

    /// Checks the writer's seal and the appended `payload` carrying this opening at the supplied position in the named segment.
    /// Logkeeper folds `opaque_tag(payload)` into `BatchSeal.batch_digest`, so `payload` must decode to this exact opening
    /// for `genesis`'s database and `at`.
    pub fn matches_seal(
        &self, genesis: &SegmentGenesis, seal: &BatchSeal, at: Lsn, payload: &bytes::Bytes, path: &BatchOpening,
        replication: logkeeper_contract::Replication,
    ) -> Result<bool> {
        let Ok(parsed) = crate::stored_frame::AppendedPayload::decode(payload) else { return Ok(false); };
        if !self.header.payload_step(
            u128::from_be_bytes(parsed.database), genesis.log_ref.log.0,
            parsed.at, rtdb_storage_encoding::coord::Lsn(at.0), parsed.stored.opening == *self, parsed.version,
        ) {
            return Ok(false);
        }
        let encoded = self.header.encode()?;
        if FrameHeader::decode(&encoded)? != self.header {
            return Err(malformed());
        }
        let tag = crate::stored_frame::opaque_tag(payload);
        Ok(crate::writer_evidence::sealed_at(
            self.header.segment().0, genesis.id().0, self.batch_position(genesis, seal, path.index).map(|position| position.0), at.0,
            genesis.well_formed_with_replication(replication), &tag,
            |tag| {
                let header = genesis.header();
                path.opens(seal, tag)
                    && header.well_formed_with_replication(replication)
                    && logkeeper_contract::signed_seals::within(seal, header.base, header.last_allowed, header.id(), &header.segment_key)
            },
        ))
    }
}

pub fn record_leaf(salt: &[u8; 32], plaintext: &[u8]) -> [u8; 32] {
    hash(b"rtdb/plain-record/v1\0", &[salt, plaintext])
}

pub fn hiding_digest(salt: &[u8; 32], plaintext: &[u8]) -> [u8; 32] {
    hash(b"rtdb/frame-digest/v1\0", &[salt, plaintext])
}

pub fn restore_open_salt(record_salt: &[u8; 32]) -> [u8; 32] {
    hash(b"rtdb/restore-open-salt/v1\0", &[record_salt])
}

pub fn restore_digest(salt_r: &[u8; 32], fields: &RestoredControlFields) -> Result<[u8; 32]> {
    Ok(hash(b"rtdb/restore-open/v1\0", &[salt_r, &fields.encode_canonical()?]))
}

pub fn restore_digest_from_plaintext(salt_r: &[u8; 32], plaintext: &[u8]) -> Result<[u8; 32]> {
    let fields = RestoredControlFields::decode_canonical(plaintext)?;
    restore_digest(salt_r, &fields)
}

/// Derives the per-record audit row salt from a log record's erasure-puncturable salt.
/// Never placed in un-erased frame headers; disclosed only on opt-in audited reads.
pub fn audit_row_salt(record_salt: &[u8; 32]) -> [u8; 32] {
    hash(b"rtdb/audit-row-salt/v1\0", &[record_salt])
}

/// Verifies that `(record_salt, record_plaintext)` opens both `opening.record_leaf` and `opening.header.digest()`.
pub fn verify_record_opening(opening: &FrameOpening, record_salt: &[u8; 32], record_plaintext: &[u8]) -> bool {
    commitment::record_opening_matches(
        record_leaf(record_salt, record_plaintext) == opening.record_leaf,
        hiding_digest(record_salt, record_plaintext) == opening.header.digest(),
    )
}

fn hash(domain: &[u8], parts: &[&[u8]]) -> [u8; 32] {
    let mut hash = Sha256::new_with_prefix(domain);
    for part in parts { hash.update(part); }
    hash.finalize().into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_history::lineage::{ForkOrigin, ForkPoint, ForkedBirth, LossStart};
    use super::layout::{CONTINUING, CONTROL_MARK, CONTROL_XACT, GENESIS, HEADER_VERSION, OFFSET, PLACED_CONTINUING};
    use rtdb_storage_encoding::coord::{Cut, DatabaseId, Lsn, TimedCut, Version, WriterEpoch};
    use uuid::Uuid;

    fn created() -> Birth {
        Birth::Created { database: DatabaseId([2; 16]), writer_epoch: WriterEpoch(2), terms: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])) }
    }

    const FLAGS: usize = 2 + 16 + 32;

    fn continuing(time: ContinuingTime, coordinates: FrameCoordinates) -> FrameHeader {
        FrameHeader::Continuing(ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(), time, coordinates, digest: [1; 32], commitment: None })
    }

    fn genesis(birth: Birth, coordinates: FrameCoordinates) -> FrameHeader {
        FrameHeader::Genesis { segment: logkeeper_contract::SegmentId(0), birth, coordinates, digest: [3; 32] }
    }

    #[test]
    fn only_extensions_leave_the_payload_version_to_the_interpreter() {
        let header = continuing(ContinuingTime::Untimed, FrameCoordinates::aligned(10));
        assert!(header.payload_step(1, 1, 3, Lsn(3), true, 13));
        assert!(!header.payload_step(1, 1, 3, Lsn(3), true, 3));
        assert!(!header.payload_step(1, 1, u64::MAX, Lsn(u64::MAX), true, 9));
        let opaque = FrameHeader::extension(255, SegmentId(1), [0; 32], Vec::new());
        assert!(opaque.payload_step(1, 1, 3, Lsn(3), true, 99));
        assert!(!opaque.payload_step(2, 1, 3, Lsn(3), true, 99));
        assert!(!opaque.payload_step(1, 1, 2, Lsn(3), true, 99));
        assert!(!opaque.payload_step(1, 1, 3, Lsn(3), false, 99));
    }

    #[test]
    fn the_plain_commitment_uses_rtdbs_header_domain() {
        let header = continuing(ContinuingTime::Untimed, FrameCoordinates::default());
        let encoded = header.encode().unwrap();
        let record_leaf = [7; 32];
        let header_leaf = hash(b"rtdb/plain-header/v1\0", &[&encoded]);
        assert_eq!(header.commitment(&record_leaf).unwrap(), hash(b"rtdb/plain-commit/v1\0", &[&header_leaf, &record_leaf]));
    }

    #[test]
    fn a_database_that_never_split_maps_each_log_position_to_the_same_version() {
        let stream = FrameCoordinates::default();
        assert_eq!(FrameStream::default(), FrameStream::Home);
        assert_eq!(stream.stream, FrameStream::Home);
        assert_eq!(stream.ordinal, 0);
        assert_eq!(stream.offset, 0);
        for at in [0, 1, 7, u64::MAX] {
            assert_eq!(stream.version(Lsn(at)).unwrap(), Version(at));
            assert_eq!(stream.lsn(Version(at)), Some(Lsn(at)));
            stream.check_aligned(Lsn(at), Version(at)).unwrap();
        }
    }

    #[test]
    fn an_aligned_stream_offsets_every_version_and_holds_none_below_its_offset() {
        let stream = FrameCoordinates::aligned(10);
        assert_eq!(stream.version(Lsn(1)).unwrap(), Version(11));
        assert_eq!(stream.lsn(Version(11)), Some(Lsn(1)));
        assert_eq!(stream.lsn(Version(9)), None);
        assert_eq!(stream.own_lsn(Version(9)).unwrap_err().code.name, "rtdb/version-unmapped");
        assert_eq!(stream.version(Lsn(u64::MAX)).unwrap_err().code.name, "rtdb/version-unmapped");
        stream.check_aligned(Lsn(4), Version(14)).unwrap();
        assert_eq!(stream.check_aligned(Lsn(4), Version(4)).unwrap_err().code.name, "rtdb/stream-misaligned");
        assert_eq!(stream.check_aligned(Lsn(14), Version(4)).unwrap_err().code.name, "rtdb/stream-misaligned");
    }

    #[test]
    fn one_stream_requires_aligned_home_coordinates() {
        let aligned = FrameCoordinates::aligned(10);
        assert_eq!(aligned.require_aligned().unwrap(), aligned);
        assert_eq!(aligned.version(Lsn(3)).unwrap(), Version(13));
        let shard = FrameStream::Shard { shard: std::num::NonZeroU32::new(1).unwrap(), epoch: 1, home_epoch: 1 };
        for refused in [FrameCoordinates { stream: shard, ..aligned }, FrameCoordinates { ordinal: 1, ..aligned },
            FrameCoordinates::aligned(-1)]
        {
            assert_eq!(refused.require_aligned().unwrap_err().code, crate::errors::SHARD_FRAME_UNSUPPORTED, "{refused:?}");
        }
    }

    #[test]
    fn a_predecessor_cut_fixes_a_representable_alignment() {
        assert_eq!(FrameCoordinates::aligned_at(Lsn(7), Version(7)).unwrap(), FrameCoordinates::default());
        assert_eq!(FrameCoordinates::aligned_at(Lsn(7), Version(17)).unwrap(), FrameCoordinates::aligned(10));
        for (at, version) in [(7, 6), (0, (i64::MAX as u64) + 1)] {
            assert_eq!(FrameCoordinates::aligned_at(Lsn(at), Version(version)).unwrap_err().code.name, "rtdb/version-unmapped");
        }
    }

    #[test]
    fn a_negative_offset_can_name_an_original_at_the_full_signed_magnitude() {
        let coordinates = FrameCoordinates::aligned(i64::MIN);
        let at = Lsn(1_u64 << 63);
        assert_eq!(coordinates.version(at).unwrap(), Version(0));
        assert_eq!(coordinates.own_lsn(Version(0)).unwrap(), at);
        assert_eq!(coordinates.lsn(Version(at.0)), None);
    }

    #[test]
    fn a_publication_checks_the_physical_cut_before_its_version() {
        let line = FrameCoordinates::aligned(4);
        assert!(line.earlier_cut(Lsn(25), Lsn(24), Version(28)).unwrap());
        assert!(!line.earlier_cut(Lsn(25), Lsn(24), Version(24)).unwrap());
        assert!(!line.earlier_cut(Lsn(u64::MAX), Lsn(u64::MAX), Version(0)).unwrap());
        assert_eq!(line.earlier_cut(Lsn(u64::MAX), Lsn(u64::MAX - 1), Version(0)).unwrap_err().code,
            crate::errors::VERSION_UNMAPPED);
    }

    #[test]
    fn public_header_contains_only_time_and_a_hiding_digest_for_a_data_frame() {
        let plaintext = b"subject=patient-123;value=yes";
        let first = ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
            time: ContinuingTime::Committed(Timestamp(-17)),
            coordinates: FrameCoordinates::default(),
            digest: hiding_digest(&[1; 32], plaintext),
            commitment: None,
        };
        let second = ContinuingHeader { digest: hiding_digest(&[2; 32], plaintext), ..first.clone() };
        let bytes = FrameHeader::Continuing(first.clone()).encode().unwrap();
        assert_eq!(bytes.len(), FLAGS + 1 + 8);
        assert!(!bytes.windows(b"patient-123".len()).any(|part| part == b"patient-123"));
        assert_ne!(first.digest, second.digest);
        assert_eq!(FrameHeader::decode(&bytes).unwrap(), FrameHeader::Continuing(first));
    }

    #[test]
    fn created_header_binds_database_and_writer_epoch() {
        let header = genesis(created(), FrameCoordinates::default());
        let leaf = [4; 32];
        let commit = header.commitment(&leaf).unwrap();
        let bytes = header.encode().unwrap();
        assert_eq!(FrameHeader::decode(&bytes).unwrap(), header);
        let edited = Birth::Created { database: DatabaseId([2; 16]), writer_epoch: WriterEpoch(3), terms: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])) };
        assert_ne!(genesis(edited, FrameCoordinates::default()).commitment(&leaf).unwrap(), commit);
        for invalid in [
            Birth::Created { database: DatabaseId::default(), writer_epoch: WriterEpoch(2), terms: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])) },
            Birth::Created { database: DatabaseId([2; 16]), writer_epoch: WriterEpoch(0), terms: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])) },
        ] {
            let bad = genesis(invalid, FrameCoordinates::default());
            assert_eq!(bad.encode().unwrap_err().code.name, "rtdb.adapter/frame-header");
        }
    }

    #[test]
    fn loss_birth_round_trips_without_an_invented_start_point() {
        let child = DatabaseId([2; 16]);
        let origin = ForkOrigin::SucceedsLoss { lost: DatabaseId([1; 16]), start: LossStart::Empty };
        let birth = Birth::Forked(ForkedBirth::new(child, origin, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap());
        let header = genesis(birth, FrameCoordinates::default());
        let mut bytes = header.encode().unwrap();
        assert_eq!(FrameHeader::decode(&bytes).unwrap(), header);
        bytes.extend([0x78, 0x01]);
        assert!(FrameHeader::decode(&bytes).is_err());
    }

    #[test]
    fn pre_cutover_headers_are_refused() {
        for version in [3, 4, 5] {
            let mut legacy = vec![version];
            legacy.extend(21_i64.to_be_bytes());
            legacy.extend([3; 32]);
            legacy.push(1);
            assert_eq!(FrameHeader::decode(&legacy).unwrap_err().code.name, "rtdb.adapter/frame-header");
        }
        let mut v6 = vec![6, CONTINUING];
        v6.extend(21_i64.to_be_bytes());
        v6.extend([3; 32]);
        v6.push(1);
        assert_eq!(FrameHeader::decode(&v6).unwrap_err().code.name, "rtdb.adapter/frame-header");
        let mut v7 = vec![7, CONTINUING];
        v7.extend([3; 32]);
        v7.push(0);
        assert_eq!(FrameHeader::decode(&v7).unwrap_err().code.name, "rtdb.adapter/frame-header");
    }

    #[test]
    fn a_genesis_header_refuses_an_entry_time() {
        let header = genesis(
            created(),
            FrameCoordinates::default(),
        );
        let mut bytes = header.encode().unwrap();
        assert_eq!(bytes.len(), FLAGS + 1 + created().canonical_bytes().len());
        for invalid in [&bytes[..FLAGS + 1], &bytes[..FLAGS]] {
            assert_eq!(FrameHeader::decode(invalid).unwrap_err().code.name, "rtdb.adapter/frame-header");
        }
        bytes[FLAGS] = 1;
        assert_eq!(FrameHeader::decode(&bytes).unwrap_err().code.name, "rtdb.adapter/frame-header");
    }

    #[test]
    fn an_untimed_continuing_frame_omits_the_timestamp() {
        let header = continuing(ContinuingTime::Untimed, FrameCoordinates::default());
        let bytes = header.encode().unwrap();
        assert_eq!(bytes.len(), FLAGS + 1);
        let FrameHeader::Continuing(next) = FrameHeader::decode(&bytes).unwrap() else { panic!("continuing frame") };
        assert_eq!(next.system_time(), None);

        let header = continuing(ContinuingTime::Committed(Timestamp(0)), FrameCoordinates::default());
        let bytes = header.encode().unwrap();
        assert_eq!(bytes.len(), FLAGS + 1 + 8);
        let FrameHeader::Continuing(next) = FrameHeader::decode(&bytes).unwrap() else { panic!("continuing frame") };
        assert_eq!(next.system_time(), Some(Timestamp(0)));
        assert!(FrameHeader::decode(&bytes[..FLAGS + 1]).is_err());
    }

    #[test]
    fn a_continuing_frame_cannot_carry_a_birth() {
        let created = genesis(created(), FrameCoordinates::default()).encode().unwrap();
        let mut bytes = continuing(ContinuingTime::Untimed, FrameCoordinates::default()).encode().unwrap();
        bytes.extend_from_slice(&created[FLAGS + 1..]);
        assert_eq!(FrameHeader::decode(&bytes).unwrap_err().code.name, "rtdb.adapter/frame-header");
    }

    #[test]
    fn v10_aligned_offsets_keep_the_existing_signed_bytes() {
        let header = continuing(ContinuingTime::Committed(Timestamp(3)), FrameCoordinates::aligned(7));
        let mut bytes = vec![HEADER_VERSION, CONTINUING];
        bytes.extend(0_u128.to_be_bytes());
        bytes.extend([1; 32]);
        bytes.push(1 | OFFSET);
        bytes.extend(3_i64.to_be_bytes());
        bytes.extend(7_u64.to_be_bytes());
        assert_eq!(header.encode().unwrap(), bytes);
        assert_eq!(FrameHeader::decode(&bytes).unwrap(), header);
        let mut zero_offset = bytes;
        zero_offset[FLAGS + 1 + 8..].fill(0);
        assert!(FrameHeader::decode(&zero_offset).is_err());
    }

    fn verified_test_opening(mut header: FrameHeader, at: Lsn) -> crate::frame_facts::VerifiedOpening {
        use {logkeeper_contract::{
    ClusterId, LogId, LogRef, Lsn as Physical, ScopeId, KeeperId, LOG_FORMAT, Member, NodeId, GroupId, OwnerGroup, Signer, Zone,
    chain_base, batch_digest,
}, logkeeper_proto::Predecessor};

        let at = Physical(at.0);
        let signer = Signer::from_seed(&[1; 32]);
        let genesis = SegmentGenesis {
            writer_binding: logkeeper_contract::IdentitySignature::new(logkeeper_contract::SignerCredential::CertChain(Vec::new()), logkeeper_contract::ED25519, Vec::new()).unwrap(),
            format: LOG_FORMAT,
            admission: 0, quiet_ms: 0,
            log_ref: LogRef { cluster: ClusterId::new("cell").unwrap(), owner: GroupId::new(ScopeId::new("domain").unwrap(), OwnerGroup::new("pool").unwrap()), log: LogId(1) },
            writer: [1; 32],
            writer_node: NodeId(1),
            segment_key: signer.public_key(),
            base: Physical(1),
            predecessor: Predecessor::Empty { opaque_root_digest: [0x11; 32] },
            members: (1..=3).map(|n| Member { keeper: KeeperId(n), zone: Zone::new(format!("euw1-az{n}")).unwrap(), store: logkeeper_contract::StoreIncarnation::volatile(KeeperId(n)) }).collect(),
            nonce: 1,
            last_allowed: Physical(logkeeper_contract::MAX_SEGMENT_RECORDS),
        };
        let FrameHeader::Continuing(next) = &mut header else { unreachable!() };
        next.segment = genesis.id();
        let opening = FrameOpening { header, record_leaf: [7; 32] };
        let version = opening.header.coordinates().and_then(|c| c.version(Lsn(at.0))).map_or(at.0, |v| v.0);
        let payload = crate::stored_frame::AppendedPayload {
            database: genesis.log_ref.log.0.to_be_bytes(), at: at.0, version, epoch: 1,
            stored: crate::stored_frame::StoredFrame { opening: opening.clone(), ciphertext: bytes::Bytes::new() },
        }.encode().unwrap();
        let tag = crate::stored_frame::opaque_tag(&payload);
        let root = batch_digest(at, [tag].into_iter()).unwrap();
        let chain = chain_base(genesis.id());
        let seal = BatchSeal::sign_batch(&signer, genesis.id(), at, Physical(at.0 - 1), chain, chain, root, at);
        let path = crate::writer_evidence::BatchOpening::alone(tag);
        crate::frame_facts::VerifiedOpening::verify(at, opening, &payload, &genesis, &seal, &path, logkeeper_contract::Replication::Standard).unwrap()
    }

    #[test]
    fn canonical_restore_reuses_the_marker_and_has_one_closed_tail() {
        for cap_time_micros in [None, Some(-5)] {
            for previous_marker in [None, Some(Version(7))] {
                let fields = RestoredControlFields {
                    marker_position: Lsn(90),
                    marker_version: Version(11),
                    cap_position: Version(4),
                    cap_time_micros,
                    previous_marker,
                    restore_time_micros: Some(-1),
                };
                let bytes = fields.encode_canonical().unwrap();
                let mut words = if cap_time_micros.is_some() {
                    vec![11u64, 4, (-5i64) as u64]
                } else {
                    vec![4u64, 11]
                };
                words.extend([90, previous_marker.map_or(0, |p| p.0), u64::MAX]);
                assert_eq!(bytes, words.into_iter().flat_map(u64::to_be_bytes).collect::<Vec<_>>());
                assert_eq!(RestoredControlFields::decode_canonical(&bytes).unwrap(), fields);
                for n in 0..bytes.len() {
                    assert!(RestoredControlFields::decode_canonical(&bytes[..n]).is_err());
                }
                let mut extended = bytes;
                extended.extend_from_slice(&5_u64.to_be_bytes());
                assert!(RestoredControlFields::decode_canonical(&extended).is_err());
            }
        }
    }

    #[test]
    fn frame_opening_decodes_each_header_variant_at_its_own_minimum_and_refuses_the_other() {
        let genesis_opening = FrameOpening {
            header: genesis(
                Birth::Created { database: DatabaseId([2; 16]), writer_epoch: WriterEpoch(1), terms: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])) },
                FrameCoordinates::default(),
            ),
            record_leaf: [4; 32],
        };
        let continuing_opening = FrameOpening {
            header: continuing(ContinuingTime::Untimed, FrameCoordinates::default()),
            record_leaf: [5; 32],
        };
        let genesis_bytes = genesis_opening.encode().unwrap();
        let continuing_bytes = continuing_opening.encode().unwrap();
        assert_eq!(genesis_bytes.len(), FrameOpening::MIN_GENESIS_BYTES);
        assert_eq!(continuing_bytes.len(), FrameOpening::MIN_CONTINUING_BYTES);
        assert_eq!(FrameOpening::decode_genesis(&genesis_bytes).unwrap(), genesis_opening);
        assert_eq!(FrameOpening::decode_continuing(&continuing_bytes).unwrap(), continuing_opening);
        assert_eq!(FrameOpening::decode_genesis(&continuing_bytes).unwrap_err().code.name, "rtdb.adapter/frame-header");
        assert_eq!(FrameOpening::decode_continuing(&genesis_bytes).unwrap_err().code.name, "rtdb.adapter/frame-header");
    }

    #[test]
    fn aligned_frame_coordinates_refuse_retired_stream_bits_and_controls() {
        let header = continuing(ContinuingTime::Untimed, FrameCoordinates::default()).encode().unwrap();
        let coordinate_tag = 2 + 16 + 32;
        // Of the control stream (R87 2.10.6), of a shard's stream and of an ordinal.
        for bit in [0x08, 0x20, 0x40] {
            let mut placed = header.clone();
            placed[coordinate_tag] |= bit;
            let read = FrameHeader::decode(&placed).unwrap();
            assert!(read.requires_extension());
            assert_eq!(read.coordinates().unwrap_err().code, crate::errors::FRAME_EXTENSION_UNSUPPORTED);
        }
        for tag in [CONTROL_MARK, CONTROL_XACT] {
            let mut placed = header.clone();
            placed.push(tag);
            let read = FrameHeader::decode(&placed).unwrap();
            assert!(read.requires_extension());
            assert_eq!(read.coordinates().unwrap_err().code, crate::errors::FRAME_EXTENSION_UNSUPPORTED);
        }
        assert_eq!(FrameHeader::decode(&header).unwrap().coordinates().unwrap(), FrameCoordinates::default());
    }

    #[test]
    fn placed_is_bit_0x80_and_only_the_continuing_variant_carries_it() {
        let header = continuing(ContinuingTime::Committed(Timestamp(3)), FrameCoordinates::aligned(2));
        let mut bytes = header.encode().unwrap();
        bytes[1] = PLACED_CONTINUING;
        let placed = FrameHeader::decode(&bytes).unwrap();
        assert!(matches!(&placed, FrameHeader::Extension { tag: 0x81, digest, .. } if *digest == [1; 32]));
        assert_eq!(placed.encode().unwrap(), bytes);
        assert_eq!(placed.coordinates().unwrap_err().code, crate::errors::FRAME_EXTENSION_UNSUPPORTED);
        assert_eq!(placed.system_time().unwrap_err().code, crate::errors::FRAME_EXTENSION_UNSUPPORTED);
        assert_ne!(placed.commitment(&[4; 32]).unwrap(), header.commitment(&[4; 32]).unwrap());
        let mut genesis_bytes = genesis(created(), FrameCoordinates::default()).encode().unwrap();
        genesis_bytes[1] |= 0x80;
        assert_eq!(FrameHeader::decode(&genesis_bytes).unwrap_err().code, crate::errors::FRAME_HEADER);
        assert_eq!(FrameHeader::decode_genesis(&genesis_bytes).unwrap_err().code, crate::errors::FRAME_HEADER);
        assert_eq!(FrameHeader::decode_continuing(&genesis_bytes).unwrap_err().code, crate::errors::FRAME_HEADER);
    }
}
