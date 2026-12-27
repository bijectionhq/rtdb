//! Keyless openings under a writer's position-bound plaintext batch root.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sealed_frame_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sealed_frame_w41_step;

pub use logkeeper_contract::Lsn;
use logkeeper_contract::{LogRef, PlainBatch, PlainCommitmentPath, Replication};

use rtdb_history::lineage::{Birth, ForkPoint, ForkedBirth, RestoreMark};
use rtdb_frame_evidence::commit_proof::CommitProof;
use rtdb_frame_evidence::frame_facts::{FrameFacts, VerifiedOpening};
use rtdb_frame_evidence::frame_header::FrameCoordinates;
use rtdb_frame_evidence::writer_evidence::VerifiedSeal;
use rtdb_domain::placement::DbRef;
use rtdb_value::byte_reader::Reader;
use rtdb_value::coord::{Cut, DatabaseId, Version, WriterEpoch};

use {rtdb_value::error::Result, rtdb_frame_evidence::frame_header::{FrameOpening, RestoredRecordOpening}, crate::{log_address, seal_pack::malformed, search_window::{Round, Window}, writer_seal::WriterSeal}};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FrameProof {
    pub opening: FrameOpening,
    pub path: PlainCommitmentPath,
    replication: Replication,
}

impl FrameProof {
    pub fn new(opening: FrameOpening, path: PlainCommitmentPath, replication: Replication) -> Self {
        Self { opening, path, replication }
    }

    /// Canonical opening after the path index and its bounded sequence of sibling hashes.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let count = sealed_frame_step::wire_depth(self.path.siblings.len()).ok_or_else(malformed)?;
        let mut bytes = self.path.index.to_be_bytes().to_vec();
        bytes.push(count);
        for sibling in &self.path.siblings {
            bytes.extend_from_slice(sibling);
        }
        bytes.extend(self.opening.encode()?);
        Ok(bytes)
    }

    pub fn decode(bytes: &[u8], replication: Replication) -> Result<Self> {
        let mut reader = Reader::new(bytes);
        let index = reader.u64_be().map_err(|_| malformed())?;
        let count = reader.u8().map_err(|_| malformed())?;
        if !sealed_frame_step::depth_allowed(count) { return Err(malformed()); }
        let hashes = reader.take(sealed_frame_step::hash_bytes(count)).map_err(|_| malformed())?;
        let siblings = hashes.as_chunks::<32>().0.to_vec();
        Ok(Self {
            opening: FrameOpening::decode(reader.left())?,
            path: PlainCommitmentPath { index, siblings },
            replication,
        })
    }

    pub fn verify(&self, witness: &WriterSeal, at: Lsn) -> Result<VerifiedOpening> {
        let seal = witness.seal.as_ref().ok_or_else(malformed)?;
        self.replication.refuse_other(&witness.genesis.members).map_err(crate::log_error)?;
        VerifiedOpening::verify(at, self.opening.clone(), &witness.genesis, seal, &self.path, self.replication)
            .map_err(|_| malformed())
    }
}

/// A signed witness beside the ordered paths that were checked against its commitment tree.
///
/// ```compile_fail,E0451
/// fn paired(witness: rtdb_log::writer_seal::WriterSeal) {
///     let frames = rtdb_log::sealed_frame::SealedFrames { witness, frames: Vec::new() };
/// }
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealedFrames {
    witness: WriterSeal,
    frames: Vec<FrameProof>,
}

/// A stored pack carries openings, without the tree or per-frame paths.
fn pack_batch(witness: &WriterSeal, openings: &[FrameOpening]) -> Result<PlainBatch> {
    let seal = witness.seal.ok_or_else(malformed)?;
    let commits = openings.iter().map(FrameOpening::commitment).collect::<Result<Vec<_>>>()?;
    PlainBatch::new(seal, commits).ok_or_else(malformed)
}

impl SealedFrames {
    pub fn witness(&self) -> &WriterSeal { &self.witness }

    /// The complete signed span in physical order, including control records.
    pub fn frames(&self) -> &[FrameProof] { &self.frames }

    pub fn into_parts(self) -> (WriterSeal, Vec<FrameProof>) { (self.witness, self.frames) }

    pub fn open(witness: WriterSeal, openings: Vec<FrameOpening>, replication: Replication) -> Result<Self> {
        let batch = pack_batch(&witness, &openings)?;
        Self::from_validated(witness, openings, &batch, replication)
    }

    pub(crate) fn from_validated(
        witness: WriterSeal, openings: Vec<FrameOpening>, batch: &PlainBatch, replication: Replication,
    ) -> Result<Self> {
        let seal = batch.seal();
        let genesis = &witness.genesis;
        replication.refuse_other(&genesis.members).map_err(crate::log_error)?;
        if !sealed_frame_step::batch_admitted(
            witness.seal == Some(seal), genesis.well_formed_with_replication(replication),
            openings.len(), batch.commits().len(),
        ) || VerifiedSeal::verify(genesis, &seal).is_err()
        {
            return Err(malformed());
        }
        let segment = genesis.id();
        let frames = openings.into_iter().zip(batch.paths()).zip(batch.commits()).enumerate().map(|(index, ((opening, path), commit))| {
            if !sealed_frame_step::path_admitted(
                path.index, index as u64, opening.header.segment() == segment,
                opening.batch_position(genesis, &seal, path.index).is_some(),
            ) || opening.commitment()? != *commit
            {
                return Err(malformed());
            }
            Ok(FrameProof { opening, path, replication })
        }).collect::<Result<Vec<_>>>()?;
        if frames.len() != batch.commits().len() { return Err(malformed()); }
        Ok(Self { witness, frames })
    }

    /// The frame at log position `at` under its batch's seal, `at` being one of the batch's positions.
    pub fn take(self, at: Lsn) -> Result<SealedFrame> {
        let Self { witness, mut frames } = self;
        let seal = witness.seal.as_ref().ok_or_else(malformed)?;
        if !seal.holds(at) { return Err(malformed()); }
        let index = usize::try_from(sealed_frame_step::point_index(at.0, seal.previous_last.0)).map_err(|_| malformed())?;
        Ok(SealedFrame { frame: frames.swap_remove(index), witness, commit: CommitProof::default() })
    }
}

/// The writer's evidence of its committed tip, as an answer at or below it carries it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommittedTip {
    pub seal: WriterSeal,
    /// One frame of the sealed batch, on a database whose versions are not its log positions. A seal names log positions
    /// only, and the frame's signed header states how far this database's versions lie above them.
    pub frame: Option<FrameProof>,
    /// The last version the evidence reaches.
    pub through: Version,
}

/// One frame of a signed batch and the inclusion proof that opens it under the batch's original writer seal: the
/// Exact evidence of a cut, which a submit's reply and a read at that cut both carry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealedFrame {
    pub witness: WriterSeal,
    pub frame: FrameProof,
    /// What shows the frame committed past its own seal. A read that needs no such proof leaves it empty.
    pub commit: CommitProof,
}

impl SealedFrame {
    /// Reconstructs one path from an archived packet without materializing sibling proofs.
    pub fn from_pack(
        witness: WriterSeal, mut openings: Vec<FrameOpening>, at: Lsn, replication: Replication,
    ) -> Result<Self> {
        let batch = pack_batch(&witness, &openings)?;
        let path = batch.path(at).ok_or_else(malformed)?;
        let index = usize::try_from(path.index).map_err(|_| malformed())?;
        let frame = FrameProof::new(openings.swap_remove(index), path, replication);
        frame.verify(&witness, at)?;
        Ok(Self { witness, frame, commit: CommitProof::default() })
    }

    /// The frame's log position: its index in its batch above the batch's predecessor end.
    pub fn position(&self) -> Result<Lsn> {
        let seal = self.witness.seal.as_ref().ok_or_else(malformed)?;
        self.frame.opening.batch_position(&self.witness.genesis, seal, self.frame.path.index).ok_or_else(malformed)
    }

    /// The frame's authenticated hiding digest.
    pub fn digest(&self) -> [u8; 32] {
        self.frame.opening.header.digest()
    }

    pub fn verify(&self) -> Result<()> {
        self.frame.verify(&self.witness, self.position()?).map(|_| ())
    }

    /// Whether this frame carries a signed commit at or above it, or the votes of a quorum that held it.
    /// [`CommitProof::verify`] checks them.
    pub fn shows_commit(&self) -> bool {
        self.position().is_ok_and(|at| {
            self.witness.seal.is_some_and(|seal| sealed_frame_step::commit_covers(at.0, seal.commit.0))
                || sealed_frame_step::indirect_commit(self.commit.successor.is_some(), self.commit.held.is_some())
                || self.commit.links.iter().any(|link| sealed_frame_step::commit_covers(at.0, link.commit.0))
        })
    }

    /// Whether the header commits to a typed decision.
    pub fn signs_decision(&self) -> bool {
        self.frame.opening.header.decision_digest().is_some()
    }

    pub fn home_version(&self, facts: &dyn FrameFacts) -> Result<Version> {
        facts.home_version(&self.frame.verify(&self.witness, self.position()?)?)
    }

    /// Binds the opening to the database and physical position nominated by its reader.
    fn checked_opening(&self, database: DatabaseId, at: Lsn) -> Result<VerifiedOpening> {
        if !sealed_frame_step::opening_matches(self.position()?.0, at.0, self.witness.genesis.log_ref.log.0.to_be_bytes() == database.0) {
            return Err(malformed());
        }
        self.frame.verify(&self.witness, at)
    }

    pub fn checked_home_version(&self, database: DatabaseId, at: Lsn, facts: &dyn FrameFacts) -> Result<Version> {
        facts.home_version(&self.checked_opening(database, at)?)
    }

    /// An original-outcome reference names one exact Home frame.
    pub fn require_home_cut(&self, cut: Cut, at: Lsn, facts: &dyn FrameFacts) -> Result<VerifiedOpening> {
        let opening = self.checked_opening(cut.database, at)?;
        if facts.home_version(&opening)? != cut.version() {
            return Err(malformed());
        }
        Ok(opening)
    }
}

/// A signed Home anchor selected within the requested physical range.
#[derive(Debug)]
pub struct SignedHomeBoundary {
    cut: Cut,
    at: Lsn,
    frame: SealedFrame,
}

impl SignedHomeBoundary {
    pub fn cut(&self) -> Cut { self.cut }

    pub fn position(&self) -> Lsn { self.at }

    pub fn frame(&self) -> &SealedFrame { &self.frame }
}

/// Finds an authenticated home version in a physical range of retained frames.
pub async fn find_home_frame<F>(
    database: DatabaseId, version: Version, first: Lsn, last: Lsn, facts: &dyn FrameFacts,
    read: impl Fn(Lsn) -> F + Send,
) -> Result<Option<SignedHomeBoundary>>
where
    F: Future<Output = Result<Option<SealedFrame>>> + Send,
{
    let mut window = Window::new(first.0, last.0).ok_or_else(malformed)?;
    while let Some(middle) = window.middle() {
        let at = Lsn(middle);
        let frame = read(at).await?;
        let found = match &frame {
            Some(frame) => Some(frame.checked_home_version(database, at, facts)?.0),
            None => None,
        };
        match (window.told(middle, found, version.0), frame) {
            (Round::Found, Some(frame)) => return Ok(Some(SignedHomeBoundary { cut: Cut { database, version }, at, frame })),
            (Round::Goes(rest), _) => window = rest,
            (Round::Past, _) | (Round::Found, None) => return Err(malformed()),
        }
    }
    Ok(None)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealedBirth {
    pub witness: WriterSeal,
    pub frame: FrameProof,
}

impl SealedBirth {
    pub fn authenticates_fork_birth(
        proof: &[u8], database: [u8; 16], version: Version, time_micros: Option<i64>, facts: &dyn FrameFacts,
        replication: Replication,
    ) -> Result<bool> {
        let birth = Self::decode_with_replication(proof, replication)?;
        Ok(birth.forked(facts)?.is_some_and(|fork| fork.child().0 == database
            && match fork.point() {
                Some(point) => point.cut.basis.version() == version && point.time_micros() == time_micros,
                None => version == Version(0) && time_micros.is_none(),
            }))
    }

    /// Whether `proof` is the signed birth of `child` as a filtered branch, which holds a range of its parent and not all of it.
    pub fn births_range(proof: &[u8], child: [u8; 16], facts: &dyn FrameFacts) -> Result<bool> {
        Ok(Self::decode(proof)?.forked(facts)?.is_some_and(|fork| {
            sealed_frame_step::range_birth(fork.child().0 == child, fork.branch().is_some_and(|point| point.filter.is_some()))
        }))
    }

    pub fn from_batch(batch: SealedFrames) -> Result<Self> {
        let SealedFrames { witness, frames } = batch;
        let [frame] = <[FrameProof; 1]>::try_from(frames).map_err(|_| malformed())?;
        Self::from_frame(SealedFrame { witness, frame, commit: CommitProof::default() })
    }

    pub fn from_frame(SealedFrame { witness, frame, .. }: SealedFrame) -> Result<Self> {
        let birth = Self { witness, frame };
        birth.verify()?;
        Ok(birth)
    }

    pub fn opened_birth(&self, facts: &dyn FrameFacts) -> Result<Birth> {
        let birth = facts.birth(&self.verified()?)?.ok_or_else(malformed)?;
        if birth.database().0 != self.witness.genesis.log_ref.log.0.to_be_bytes() { return Err(malformed()); }
        Ok(birth)
    }

    /// How far the versions of this database lie above its log positions. The birth fixes it for good.
    pub fn version_line(&self, facts: &dyn FrameFacts) -> Result<FrameCoordinates> {
        FrameCoordinates::aligned_at(self.witness.genesis.base, facts.home_version(&self.verified()?)?)
    }

    pub fn created(&self) -> Option<(DatabaseId, WriterEpoch)> {
        self.frame.opening.header.birth().and_then(Birth::created)
    }

    pub fn forked(&self, facts: &dyn FrameFacts) -> Result<Option<ForkedBirth>> {
        Ok(self.opened_birth(facts)?.forked())
    }

    pub fn branch(&self, facts: &dyn FrameFacts) -> Result<Option<ForkPoint>> {
        Ok(self.forked(facts)?.and_then(ForkedBirth::branch))
    }

    pub fn is_created(&self) -> bool {
        self.created().is_some()
    }

    pub fn is_forked(&self) -> bool {
        sealed_frame_step::fork_genesis(self.frame.opening.header.is_genesis(), self.is_created())
    }

    fn verified(&self) -> Result<VerifiedOpening> {
        if !self.frame.opening.header.is_genesis() { return Err(malformed()); }
        self.frame.verify(&self.witness, self.witness.genesis.base)
    }

    pub fn verify(&self) -> Result<()> { self.verified().map(drop) }

    pub fn encode(&self) -> Result<Vec<u8>> {
        self.verify()?;
        let witness = self.witness.bytes().ok_or_else(malformed)?;
        let len = sealed_frame_step::witness_length(witness.len()).ok_or_else(malformed)?;
        let mut bytes = Vec::new();
        bytes.extend(len.to_be_bytes());
        bytes.extend(witness);
        bytes.extend(self.frame.opening.encode()?);
        Ok(bytes)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        Self::decode_with_replication(bytes, Replication::Standard)
    }

    pub fn decode_with_replication(bytes: &[u8], replication: Replication) -> Result<Self> {
        if let Some(rest) = bytes.strip_prefix(&0_u32.to_be_bytes()) {
            Reader::new(rest).prefixed32_be(usize::MAX).map_err(|_| malformed())?;
            return Err(rtdb_frame_evidence::frame_header::extension_unsupported());
        }
        let mut reader = Reader::new(bytes);
        let witness = reader.prefixed32_be(usize::MAX).map_err(|_| malformed())?;
        let opening = reader.left();
        let witness = WriterSeal::decode(witness).ok_or_else(malformed)?;
        let frame = FrameProof {
            opening: FrameOpening::decode(opening)?,
            path: PlainCommitmentPath { index: 0, siblings: Vec::new() },
            replication,
        };
        let birth = Self { witness, frame };
        birth.verify()?;
        Ok(birth)
    }
}

/// Keyless authenticated evidence of one `Record::Restored` control record: its Exact batch seal,
/// its frame Merkle opening, and the opening `(salt_r, canonical(marker, cap, previous_marker, restore_time))`
/// bound through `FrameHeader.restore_digest`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealedRestore {
    pub sealed: WriterSeal,
    pub frame: FrameProof,
    pub opening: RestoredRecordOpening,
}

impl SealedRestore {
    pub fn marker_position(&self) -> Lsn { self.opening.fields.marker_position }
    pub fn marker_version(&self) -> Version { self.opening.fields.marker_version }
    pub fn cap_position(&self) -> Version { self.opening.fields.cap_position }
    pub fn cap_time_micros(&self) -> Option<i64> { self.opening.fields.cap_time_micros }
    pub fn previous_marker(&self) -> Option<Version> { self.opening.fields.previous_marker }
    pub fn restore_time_micros(&self) -> Option<i64> { self.opening.fields.restore_time_micros }

    pub fn mark(&self) -> RestoreMark {
        self.opening.fields.link().mark()
    }

    /// Whether this restore belongs to `db` and its writer signed it.
    pub fn verify(&self, db: &DbRef, facts: &dyn FrameFacts) -> Result<()> {
        if !log_address::names(&self.sealed.genesis.log_ref, db) { return Err(malformed()); }
        self.verify_signed(facts)
    }

    fn verify_signed(&self, facts: &dyn FrameFacts) -> Result<()> {
        let genesis = &self.sealed.genesis;
        let seal = self.sealed.seal.as_ref().ok_or_else(malformed)?;
        let marker = self.opening.fields.marker_position;
        self.frame.replication.refuse_other(&genesis.members).map_err(crate::log_error)?;
        if !sealed_frame_w41_step::covers_marker(
            genesis.well_formed_with_replication(self.frame.replication), seal.holds(marker),
        ) {
            return Err(malformed());
        }
        let frame = self.frame.verify(&self.sealed, marker)?;
        let commitment = facts.restore_commitment(&frame)?.ok_or_else(malformed)?;
        if !self.opening.verifies_commitment(&commitment)? { return Err(malformed()); }
        Ok(())
    }

    pub fn encode(&self, facts: &dyn FrameFacts) -> Result<Vec<u8>> {
        self.verify_signed(facts)?;
        self.encoded()
    }

    pub(crate) fn encode_for(&self, log: &LogRef, facts: &dyn FrameFacts) -> Result<Vec<u8>> {
        if !self.sealed.genesis.log_ref.same_log(log) { return Err(malformed()); }
        self.encode(facts)
    }

    fn encoded(&self) -> Result<Vec<u8>> {
        let witness = self.sealed.bytes().ok_or_else(malformed)?;
        let frame_opening = self.frame.opening.encode()?;
        let opening = self.opening.encode()?;
        let mut bytes = Vec::new();
        bytes.push(1);
        bytes.extend_from_slice(&u32::try_from(witness.len()).map_err(|_| malformed())?.to_be_bytes());
        bytes.extend_from_slice(&witness);
        bytes.extend_from_slice(&u32::try_from(frame_opening.len()).map_err(|_| malformed())?.to_be_bytes());
        bytes.extend_from_slice(&frame_opening);
        bytes.extend_from_slice(&self.frame.path.index.to_be_bytes());
        bytes.extend_from_slice(&u32::try_from(self.frame.path.siblings.len()).map_err(|_| malformed())?.to_be_bytes());
        for sibling in &self.frame.path.siblings {
            bytes.extend_from_slice(sibling);
        }
        bytes.extend_from_slice(&u32::try_from(opening.len()).map_err(|_| malformed())?.to_be_bytes());
        bytes.extend_from_slice(&opening);
        Ok(bytes)
    }

    pub fn decode(bytes: &[u8], facts: &dyn FrameFacts) -> Result<Self> {
        Self::decode_with_replication(bytes, facts, Replication::Standard)
    }

    pub fn decode_with_replication(bytes: &[u8], facts: &dyn FrameFacts, replication: Replication) -> Result<Self> {
        let mut reader = Reader::new(bytes);
        if reader.u8().map_err(|_| malformed())? != 1 { return Err(malformed()); }
        let witness_bytes = reader.prefixed32_be(usize::MAX).map_err(|_| malformed())?;
        let frame_bytes = reader.prefixed32_be(usize::MAX).map_err(|_| malformed())?;
        let index = reader.u64_be().map_err(|_| malformed())?;
        let sibling_count = reader.u32_be().map_err(|_| malformed())?;
        let sibling_count = sealed_frame_w41_step::marker_depth(sibling_count).ok_or_else(malformed)?;
        let hashes = reader.take(sibling_count * 32).map_err(|_| malformed())?;
        let siblings = hashes.as_chunks::<32>().0.to_vec();
        let opening_bytes = reader.prefixed32_be(usize::MAX).map_err(|_| malformed())?;
        reader.finish().map_err(|_| malformed())?;
        let sealed = WriterSeal::decode(witness_bytes).ok_or_else(malformed)?;
        let frame = FrameProof {
            opening: FrameOpening::decode(frame_bytes)?,
            path: PlainCommitmentPath { index, siblings },
            replication,
        };
        let opening = RestoredRecordOpening::decode(opening_bytes)?;
        let restore = Self { sealed, frame, opening };
        restore.verify_signed(facts)?;
        Ok(restore)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use logkeeper_contract::{
        BatchSeal, ClusterId, FeedKey, KeeperId, LOG_FORMAT, LogId, LogRef, Lsn, Member, NodeId,
        Predecessor, SegmentGenesis, Signer, Zone, chain_base, plain_root, root_digest,
    };

    use rtdb_frame_evidence::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, FrameOpening, RestoredControlFields, RestoredRecordOpening, hiding_digest, record_leaf, restore_open_salt};
    use crate::writer_seal::WriterSeal;

    use super::{SealedFrame, SealedFrames, SealedRestore};

    pub(crate) fn test_genesis(signer: &Signer, base: Lsn) -> SegmentGenesis {
        let members = (1..=3)
            .map(|id| Member {
                keeper: KeeperId(id),
                zone: Zone::new(format!("euw1-az{id}")).unwrap(),
                store: logkeeper_contract::StoreIncarnation::volatile(KeeperId(id)),
            })
            .collect();
        logkeeper_testkit::bind_writer(SegmentGenesis {
            writer_binding: logkeeper_testkit::unbound_writer(),
            format: LOG_FORMAT,
            admission: 0, quiet_ms: 0,
            log_ref: LogRef {
                cluster: ClusterId::new("cell").unwrap(),
                owner: logkeeper_testkit::test_group("pool"),
                log: LogId(7),
            },
            feed_key: FeedKey::new(b"db-7".to_vec()).unwrap(),
            writer: [1; 32],
            writer_node: NodeId(1),
            segment_key: signer.public_key(),
            base,
            predecessor: Predecessor::Empty { opaque_root_digest: root_digest(b"root") },
            members,
            nonce: 1,
            last_allowed: Lsn(base.0 - 1 + logkeeper_contract::MAX_SEGMENT_RECORDS),
        })
    }

    #[test]
    fn a_framed_retired_parent_certificate_refuses_typed() {
        let retired = [0, 0, 0, 0, 0, 0, 0, 2, b'{', b'}'];
        let refusal = super::SealedBirth::decode(&retired).unwrap_err();
        assert_eq!(refusal.code, rtdb_frame_evidence::errors::FRAME_EXTENSION_UNSUPPORTED);
    }

    #[test]
    fn sealed_restore_round_trips_with_siblings_and_refuses_trailing_or_malformed_bytes() {
        let signer = Signer::generate().unwrap();
        let genesis = test_genesis(&signer, Lsn(1));

        let prior_opening = FrameOpening {
            header: FrameHeader::Continuing(ContinuingHeader { segment: genesis.id(), idle_rounds: Vec::new(),
                time: ContinuingTime::Untimed,
                coordinates: FrameCoordinates::default(),
                digest: hiding_digest(&[0x11; 32], b"prior-frame"),
                commitment: None,
            }),
            record_leaf: record_leaf(&[0x11; 32], b"prior-frame"),
        };

        let record_salt = [0xaa; 32];
        let salt_r = restore_open_salt(&record_salt);
        let fields = RestoredControlFields {
            marker_position: Lsn(2),
            marker_version: rtdb_value::coord::Version(2),
            cap_position: rtdb_value::coord::Version(1),
            cap_time_micros: Some(400),
            previous_marker: None,
            restore_time_micros: Some(900),
        };
        let restore_opening = RestoredRecordOpening { fields, salt: salt_r };
        let restore_frame_opening = FrameOpening {
            header: FrameHeader::Continuing(ContinuingHeader { segment: genesis.id(), idle_rounds: Vec::new(),
                time: ContinuingTime::Untimed,
                coordinates: FrameCoordinates::default(),
                digest: hiding_digest(&record_salt, b"restored-record"),
                commitment: Some(rtdb_frame_evidence::frame_header::HeaderCommitment::Restore(restore_opening.digest().unwrap())),
            }),
            record_leaf: record_leaf(&record_salt, b"restored-record"),
        };

        let commits = [
            prior_opening.commitment().unwrap(),
            restore_frame_opening.commitment().unwrap(),
        ];
        let root = plain_root(Lsn(1), commits.into_iter()).unwrap();
        let seal = BatchSeal::sign_batch(
            &signer,
            genesis.id(),
            Lsn(2),
            Lsn(0),
            chain_base(genesis.id()),
            [9; 32],
            root,
            Lsn(2),
        );
        let witness = WriterSeal { genesis, seal: Some(seal) };
        let batch = SealedFrames::open(witness.clone(), vec![prior_opening, restore_frame_opening], logkeeper_contract::Replication::Standard).unwrap();
        assert_eq!(batch.frames.len(), 2);
        let frame = batch.frames[1].clone();
        assert!(!frame.path.siblings.is_empty());

        let restore = SealedRestore {
            sealed: witness,
            frame,
            opening: restore_opening,
        };
        let facts = &rtdb_frame_evidence::frame_facts::AlignedFacts;
        let encoded = restore.encode(facts).unwrap();
        assert_eq!(SealedRestore::decode(&encoded, facts).unwrap(), restore);

        let mut trailing = encoded.clone();
        trailing.push(0);
        assert!(SealedRestore::decode(&trailing, facts).is_err());

        let mut wrong_version = encoded.clone();
        wrong_version[0] = 2;
        assert!(SealedRestore::decode(&wrong_version, facts).is_err());

        assert!(SealedRestore::decode(&encoded[..encoded.len() - 1], facts).is_err());
    }

    #[tokio::test]
    async fn a_signed_frame_binds_its_version_to_its_own_log_position() {
        let signer = Signer::generate().unwrap();
        let genesis = test_genesis(&signer, Lsn(1));
        let segment = genesis.id();
        let opening = |text: &[u8]| FrameOpening {
            header: FrameHeader::Continuing(ContinuingHeader { segment, idle_rounds: Vec::new(),
                time: ContinuingTime::Untimed,
                coordinates: FrameCoordinates::aligned(20),
                digest: hiding_digest(&[0x22; 32], text),
                commitment: None,
            }),
            record_leaf: record_leaf(&[0x22; 32], text),
        };
        let openings = vec![opening(b"first"), opening(b"second"), opening(b"third")];
        let commits = openings.iter().map(|opening| opening.commitment().unwrap()).collect::<Vec<_>>();
        let root = plain_root(Lsn(1), commits.into_iter()).unwrap();
        let seal = BatchSeal::sign_batch(&signer, genesis.id(), Lsn(3), Lsn(0), chain_base(genesis.id()), [9; 32], root, Lsn(3));
        let batch = SealedFrames::open(WriterSeal { genesis, seal: Some(seal) }, openings.clone(), logkeeper_contract::Replication::Standard).unwrap();

        for (at, opening) in (1..=3).zip(&openings) {
            let sealed = batch.clone().take(Lsn(at)).unwrap();
            assert_eq!(sealed.position().unwrap(), Lsn(at));
            assert_eq!(sealed.home_version(&rtdb_frame_evidence::frame_facts::AlignedFacts).unwrap(), super::Version(at + 20));
            assert_eq!(super::FrameProof::decode(&sealed.frame.encode().unwrap(), logkeeper_contract::Replication::Standard).unwrap(), sealed.frame);
            assert_eq!(sealed.digest(), opening.header.digest());
            sealed.verify().unwrap();
        }
        assert!(batch.clone().take(Lsn(0)).is_err(), "below the batch");
        assert!(batch.clone().take(Lsn(4)).is_err(), "above the batch");
        let database = super::DatabaseId(batch.witness.genesis.log_ref.log.0.to_be_bytes());
        let version = super::Version(22);
        let located = super::find_home_frame(database, version, Lsn(1), Lsn(3), &rtdb_frame_evidence::frame_facts::AlignedFacts, |at| {
            std::future::ready(batch.clone().take(at).map(Some))
        }).await.unwrap().unwrap();
        assert_eq!(located.position(), Lsn(2));
        let cut = super::Cut { database, version };
        assert_eq!(located.cut(), cut);
        let facts = &rtdb_frame_evidence::frame_facts::AlignedFacts;
        assert!(located.frame().require_home_cut(cut, Lsn(2), facts).is_ok());
        assert!(located.frame().require_home_cut(cut, Lsn(1), facts).is_err());
        assert!(located.frame().require_home_cut(super::Cut::new([9; 16], version.0), Lsn(2), facts).is_err());
        assert!(located.frame().require_home_cut(super::Cut { version: super::Version(2), ..cut }, Lsn(2), facts).is_err());
        assert!(super::find_home_frame(database, version, Lsn(1), Lsn(1), &rtdb_frame_evidence::frame_facts::AlignedFacts, |at| {
            std::future::ready(batch.clone().take(at).map(Some))
        }).await.unwrap().is_none());

        let mut other = batch.take(Lsn(2)).unwrap();
        other.frame.path.index = 0;
        assert!(other.home_version(&rtdb_frame_evidence::frame_facts::AlignedFacts).is_err(), "a path names the frame's own position");
        other.frame.path.index = 1;
        if let FrameHeader::Continuing(header) = &mut other.frame.opening.header {
            header.coordinates = FrameCoordinates::aligned(0);
        }
        assert!(other.home_version(&rtdb_frame_evidence::frame_facts::AlignedFacts).is_err(), "the offset is signed");
        let SealedFrame { mut frame, witness, commit } = other;
        frame.opening = opening(b"forged");
        assert!(SealedFrame { frame, witness, commit }.verify().is_err(), "an opening is the batch's own");
    }

    #[test]
    fn signed_birth_has_the_same_placement_in_a_point_packet_and_archive() {
        use logkeeper_contract::Replication;
        use rtdb_history::lineage::Birth;

        let signer = Signer::generate().unwrap();
        let genesis = test_genesis(&signer, Lsn(1));
        let segment = genesis.id();
        let born = |child: u128| FrameOpening {
            header: FrameHeader::Genesis {
                segment,
                birth: Birth::Created {
                    database: super::DatabaseId(child.to_be_bytes()),
                    writer_epoch: super::WriterEpoch(1),
                    lineage_policy: rtdb_history::lineage::LineagePolicy::Mutable, terms: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))
                },
                coordinates: FrameCoordinates::default(),
                digest: [3; 32],
            },
            record_leaf: [7; 32],
        };
        let check = |first: u64, openings: Vec<FrameOpening>, accepted: bool| {
            let last = Lsn(first + openings.len() as u64 - 1);
            let root = plain_root(Lsn(first), openings.iter().map(|o| o.commitment().unwrap())).unwrap();
            // Recompute the signed root even for malformed placements.
            let seal = BatchSeal::sign_batch(&signer, segment, last, Lsn(first - 1), chain_base(segment), [9; 32], root, last);
            let witness = WriterSeal { genesis: genesis.clone(), seal: Some(seal) };
            let policy = Replication::Standard;
            assert_eq!(crate::seal_pack::encode(&genesis, &[seal], &openings, policy).is_ok(), accepted);
            assert_eq!(SealedFrames::open(witness.clone(), openings.clone(), policy).is_ok(), accepted);
            assert_eq!(SealedFrame::from_pack(witness, openings, Lsn(first), policy).is_ok(), accepted);
        };
        let child = genesis.log_ref.log.0;
        check(1, vec![born(child)], true);
        check(1, vec![born(child + 1)], false);
        check(2, vec![born(child)], false);
        check(1, vec![born(child), born(child)], false);
    }

    #[test]
    fn a_parked_cut_accepts_the_original_signature_only_for_the_committed_batch() {
        use logkeeper_contract::{Checkpoint, CheckpointEvidence};

        let signer = Signer::generate().unwrap();
        let genesis = test_genesis(&signer, Lsn(1));
        let sign = |root, commit| BatchSeal::sign_batch(
            &signer, genesis.id(), Lsn(3), Lsn(0), chain_base(genesis.id()), [8; 32], root, commit,
        );
        let checkpoint = Checkpoint {
            log_ref: genesis.log_ref.clone(), through: Lsn(3), chain: [8; 32], opaque_root_digest: [6; 32],
            evidence: CheckpointEvidence::Committed { genesis: genesis.header(), batch_seal: sign([7; 32], Lsn(3)) },
        };
        let mut kept = WriterSeal { genesis: genesis.clone(), seal: Some(sign([7; 32], Lsn(0))) };
        assert!(kept.opens_checkpoint(&checkpoint, Lsn(1)));
        assert!(kept.opens_checkpoint(&checkpoint, Lsn(3)));
        assert!(!kept.opens_checkpoint(&checkpoint, Lsn(0)));
        assert!(!kept.opens_checkpoint(&checkpoint, Lsn(4)));
        kept.seal = Some(sign([9; 32], Lsn(3)));
        assert!(!kept.opens_checkpoint(&checkpoint, Lsn(3)));
        kept.seal = Some(sign([7; 32], Lsn(3)));
        kept.genesis.nonce += 1;
        assert!(!kept.opens_checkpoint(&checkpoint, Lsn(3)));
    }

    #[test]
    fn one_archived_path_agrees_with_seal_history_and_keeps_the_actual_signature() {
        use logkeeper_contract::{MAX_APPEND_RECORDS, Replication};

        let signer = Signer::generate().unwrap();
        let genesis = test_genesis(&signer, Lsn(1));
        let segment = genesis.id();
        let policy = Replication::Standard;
        for count in [1, 5, MAX_APPEND_RECORDS] {
            let openings = (1..=count).map(|p| FrameOpening {
                header: FrameHeader::Continuing(ContinuingHeader {
                    segment, idle_rounds: Vec::new(), time: ContinuingTime::Untimed,
                    coordinates: FrameCoordinates::aligned(40), digest: [3; 32], commitment: None,
                }),
                record_leaf: record_leaf(&[4; 32], &p.to_be_bytes()),
            }).collect::<Vec<_>>();
            let last = Lsn(count as u64);
            let root = plain_root(Lsn(1), openings.iter().map(|o| o.commitment().unwrap())).unwrap();
            let sign = |commit| BatchSeal::sign_batch(&signer, segment, last, Lsn(0), chain_base(segment), [9; 32], root, commit);
            let seal = sign(Lsn(0));
            let witness = WriterSeal { genesis: genesis.clone(), seal: Some(seal) };
            let all = SealedFrames::open(witness.clone(), openings.clone(), policy).unwrap();
            assert_eq!(all.frames().len(), count as usize);
            if count == 5 {
                let at_limit = WriterSeal { genesis: genesis.clone(), seal: Some(sign(genesis.last_allowed)) };
                assert!(SealedFrames::open(at_limit, openings.clone(), policy).is_ok());
                let past_limit = WriterSeal { genesis: genesis.clone(), seal: Some(sign(Lsn(genesis.last_allowed.0 + 1))) };
                assert!(SealedFrames::open(past_limit, openings.clone(), policy).is_err());
                let wrong_seed = BatchSeal::sign_batch(&signer, segment, last, Lsn(0), [7; 32], [9; 32], root, last);
                let unanchored = WriterSeal { genesis: genesis.clone(), seal: Some(wrong_seed) };
                assert!(SealedFrames::open(unanchored, openings.clone(), policy).is_err());
                for indices in [vec![], vec![0, 1, 3, 4], vec![0, 1, 1, 3, 4], vec![0, 2, 1, 3, 4], vec![0, 1, 2, 3, 4, 4]] {
                    let changed = indices.into_iter().map(|i: usize| openings[i].clone()).collect();
                    assert!(SealedFrames::open(witness.clone(), changed, policy).is_err());
                }
            }
            for at in [Lsn(1), Lsn(last.0 / 2 + 1), last] {
                let one = SealedFrame::from_pack(witness.clone(), openings.clone(), at, policy).unwrap();
                assert_eq!(one.frame, all.frames[at.0 as usize - 1]);
                assert_eq!(one.witness, witness);
                one.verify().unwrap();
            }
            let later = sign(last);
            assert!(later.reseals(&seal));
            let resealed = WriterSeal { genesis: genesis.clone(), seal: Some(later) };
            let readback = SealedFrame::from_pack(resealed, openings.clone(), last, policy).unwrap();
            assert_ne!(readback.witness, witness);
            assert_eq!(readback.witness.seal, Some(later));
            assert!(SealedFrame::from_pack(witness.clone(), openings.clone(), Lsn(last.0 + 1), policy).is_err());
            let mut other = witness.clone();
            other.genesis.nonce += 1;
            assert!(SealedFrame::from_pack(other, openings.clone(), last, policy).is_err());
            let mut bad = openings.clone();
            bad[0].record_leaf[0] ^= 1;
            assert!(SealedFrame::from_pack(witness.clone(), bad, last, policy).is_err());
            let mut short = openings;
            short.pop();
            assert!(SealedFrame::from_pack(witness, short, Lsn(1), policy).is_err());
        }
    }

    #[test]
    fn a_single_keeper_frame_requires_the_local_replication_policy() {
        use logkeeper_contract::Replication;

        let signer = Signer::generate().unwrap();
        let at = Lsn(1);
        let mut genesis = test_genesis(&signer, at);
        genesis.members.truncate(1);
        let segment = genesis.id();
        let opening = FrameOpening {
            header: FrameHeader::Continuing(ContinuingHeader {
                segment, idle_rounds: Vec::new(), time: ContinuingTime::Untimed,
                coordinates: FrameCoordinates::default(), digest: [3; 32], commitment: None,
            }),
            record_leaf: [7; 32],
        };
        let root = plain_root(at, [opening.commitment().unwrap()].into_iter()).unwrap();
        let seal = BatchSeal::sign_batch(&signer, segment, at, Lsn(0), chain_base(segment), [9; 32], root, at);
        let witness = WriterSeal { genesis, seal: Some(seal) };
        let frame = |replication| SealedFrames::open(witness.clone(), vec![opening.clone()], replication);

        assert!(frame(Replication::LocalSingleKeeper).unwrap().take(at).unwrap().verify().is_ok());
        assert!(frame(Replication::Standard).is_err());
    }

    #[tokio::test]
    async fn home_search_refuses_opaque_frames_after_authenticating_them() {
        let signer = Signer::generate().unwrap();
        let at = Lsn(1);
        let genesis = test_genesis(&signer, at);
        let header = FrameHeader::Continuing(ContinuingHeader {
            segment: genesis.id(),
            idle_rounds: Vec::new(),
            time: ContinuingTime::Untimed,
            coordinates: FrameCoordinates::default(),
            digest: [3; 32],
            commitment: None,
        });
        let mut bytes = header.encode().unwrap();
        const FRAME_COORDINATES_TAG: usize = 2 + 16 + 32;
        const RETIRED_CONTROL_STREAM: u8 = 0x08;
        bytes[FRAME_COORDINATES_TAG] |= RETIRED_CONTROL_STREAM;
        let opening = FrameOpening { header: FrameHeader::decode(&bytes).unwrap(), record_leaf: [7; 32] };
        let commitment = opening.commitment().unwrap();
        let root = plain_root(at, [commitment].into_iter()).unwrap();
        let seal = BatchSeal::sign_batch(&signer, genesis.id(), at, Lsn(0), chain_base(genesis.id()), [9; 32], root, at);
        let database = super::DatabaseId(genesis.log_ref.log.0.to_be_bytes());
        let frame = SealedFrames::open(WriterSeal { genesis, seal: Some(seal) }, vec![opening], logkeeper_contract::Replication::Standard).unwrap().take(at).unwrap();
        let search = |frame: SealedFrame| super::find_home_frame(
            database, super::Version(1), at, at, &rtdb_frame_evidence::frame_facts::AlignedFacts,
            move |_| std::future::ready(Ok(Some(frame.clone()))),
        );

        assert_eq!(search(frame.clone()).await.unwrap_err().code, rtdb_frame_evidence::errors::FRAME_EXTENSION_UNSUPPORTED);
        let mut tampered = frame;
        tampered.frame.opening.record_leaf[0] ^= 1;
        assert_eq!(search(tampered).await.unwrap_err().code, crate::seal_pack::malformed().code);
    }
}
