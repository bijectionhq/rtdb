//! Whether a signed batch was committed, from signatures alone.
//!
//! A writer signs a batch before a keeper quorum holds it, so a batch seal by itself proves only what the writer wrote. Its
//! `commit` field states how far the writer saw its segment committed. This proof reaches such a statement at or above a
//! position in one of three ways: in the batch's own seal, in a later seal of the same segment that links onto it, or in
//! the segment that continues it, whose certified writer signs only after its installation fixed where this one ends.
//! Those three rest on the word of a writer the cell certified.
//!
//! The fourth reads no commit field: a quorum of the segment's keepers signed, while the segment was open, that they held
//! the batch or a later one ([`HeldVotes`]). It rests on the cell's certificate authority alone. RTDB tries to save
//! these optional votes before fencing and retains at most 16 segment entries. A timeout, crash or eviction can leave
//! only writer evidence. Missing votes cannot establish a quorum. Supplied votes must always verify.

#[path = "commit_proof_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod commit_proof_step;
use commit_proof_step as step;
pub(crate) use commit_proof_step::{admits_envelope, matches_frame};

use {logkeeper_contract::{BatchSeal, EvidenceVerifier, Lsn}, logkeeper_proto::{HeldVotes, Predecessor, SegmentGenesis, SegmentRef}};

use crate::certificate::{Invalid, MAX_GENESIS_BYTES, verify_writer};
use crate::commit::CommitEnvelope;
use crate::writer_evidence::{BatchEnd, CommitEvidence, Continuation, VerifiedSeal, shown};

/// The proof a caller requires for this attempt. Never part of the durable decision or retry identity.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CommitRequirement {
    /// A certified writer or keeper quorum for a new decision. A replay may return a signed opening alone.
    #[default]
    Standard,
    /// Only a verified keeper quorum suffices, even on replay.
    KeeperQuorum,
}

impl CommitRequirement {
    pub fn for_reply(require_keeper_quorum: bool) -> Self {
        step::requirement(require_keeper_quorum, Self::KeeperQuorum, Self::Standard)
    }
}

/// The most later seals one proof carries, including the path inside its votes.
pub const MAX_LINKS: usize = 64;

/// How many seals may precede the votes in a proof. A vote set that
/// already exceeds the limit cannot prove even its own batch here.
pub fn link_budget(held: Option<&HeldVotes>) -> Option<usize> {
    step::budget(MAX_LINKS, held.map_or(0, HeldVotes::link_count))
}

/// The most bytes of keeper votes one proof carries. A quorum's votes with their certificate chains take a few kilobytes.
pub const MAX_HELD_BYTES: usize = 64 << 10;

/// Additional commit evidence. Keeper votes can accompany a seal that already commits the batch.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CommitProof {
    /// Later seals of the batch's segment, each linking onto the one before.
    pub links: Vec<BatchSeal>,
    /// The segment that continues the last link, and a seal of its writer whose commit reaches that segment's records.
    pub successor: Option<Box<(SegmentGenesis, BatchSeal)>>,
    /// A quorum's votes for the last link, or for the batch itself without links.
    pub held: Option<HeldVotes>,
}

impl CommitProof {
    /// Decode the optional path without granting it any evidentiary weight.
    pub fn from_envelope(proof: Option<CommitEnvelope<'_>>) -> Result<Self, Invalid> {
        let Some(proof) = proof else { return Ok(Self::default()) };
        let path = rtdb_history::proof::path(proof.kind, proof.bytes, MAX_LINKS).ok_or(Invalid::Malformed)?;
        Self::decode(&path.links, path.successor, path.seal, path.votes)
    }

    /// The proof of the wire evidence's fields: the links, then the successor's genesis and seal, both empty without one,
    /// then the votes, empty without any.
    /// Decoding verifies nothing: [`Self::verify`] does.
    pub fn decode<S: AsRef<[u8]>>(links: &[S], successor: &[u8], successor_seal: &[u8], held: &[u8]) -> Result<Self, Invalid> {
        let seal = |bytes: &[u8]| BatchSeal::decode(bytes).ok_or(Invalid::Malformed);
        if !crate::frame_header::commitment::commit_proof_sizes_ok(
            links.len(), MAX_LINKS, successor.len(), MAX_GENESIS_BYTES, held.len(), MAX_HELD_BYTES,
        ) {
            return Err(Invalid::Malformed);
        }
        let successor = match step::successor_form(successor.is_empty(), successor_seal.is_empty()) {
            step::Successor::Absent => None,
            step::Successor::Present => Some(Box::new((SegmentGenesis::decode(successor).ok_or(Invalid::Malformed)?, seal(successor_seal)?))),
            step::Successor::Torn => return Err(Invalid::Malformed),
        };
        let held = match held {
            [] => None,
            bytes => Some(HeldVotes::decode(bytes).ok_or(Invalid::Malformed)?),
        };
        if !step::links_fit(links.len(), link_budget(held.as_ref())) { return Err(Invalid::Malformed); }
        Ok(Self { links: links.iter().map(|link| seal(link.as_ref())).collect::<Result<_, _>>()?, successor, held })
    }

    /// The fields [`Self::decode`] takes.
    pub fn encode(&self) -> (Vec<Vec<u8>>, Vec<u8>, Vec<u8>, Vec<u8>) {
        let signed = |seal: &BatchSeal| {
            let mut bytes = Vec::new();
            seal.put(&mut bytes);
            bytes
        };
        let (successor, seal) = self.successor.as_deref().map(|(genesis, seal)| (genesis.bytes(), signed(seal))).unwrap_or_default();
        let mut held = Vec::new();
        if let Some(votes) = &self.held { votes.put(&mut held); }
        (self.links.iter().map(signed).collect(), successor, seal, held)
    }

    /// Classify the evidence at `at`, for a batch that `seal` seals in `segment` and that holds `at`.
    /// The caller has authenticated both. A proof that does not verify is an error, never a weaker answer.
    pub fn verify(
        &self, segment: &SegmentGenesis, seal: &BatchSeal, at: Lsn, trust: &dyn EvidenceVerifier,
    ) -> Result<CommitEvidence, Invalid> {
        if !step::links_fit(self.links.len(), link_budget(self.held.as_ref())) { return Err(Invalid::Malformed); }
        let links = self.links.iter().map(|link| VerifiedSeal::verify(segment, link)).collect::<Result<Vec<_>, _>>()
            .map_err(|_| Invalid::Seal)?;
        let next = continuation(segment, self.successor.as_deref(), trust)?;
        let held = match &self.held {
            None => None,
            // `check` binds the votes to certified members of this genesis, along `links` to the batch they were kept for.
            Some(votes) => {
                let round = votes.check(&SegmentRef::new(segment.clone()), seal, &self.links, trust).ok_or(Invalid::Seal)?;
                Some(BatchEnd { segment: round.segment(), last: round.last(), chain: round.chain() })
            }
        };
        let quorum = held.is_some();
        let committed = shown(segment.id(), seal, &links, next, held, at);
        step::graded(
            committed, quorum, CommitEvidence::KeeperQuorum, CommitEvidence::CertifiedWriter, CommitEvidence::SignedOnly,
        ).ok_or(Invalid::Seal)
    }
}

/// The segment that a proof says continues `segment`, with the verified seal of its certified writer.
fn continuation(
    segment: &SegmentGenesis, successor: Option<&(SegmentGenesis, BatchSeal)>, trust: &dyn EvidenceVerifier,
) -> Result<Option<Continuation>, Invalid> {
    let Some((next, sealed)) = successor else { return Ok(None) };
    // `next` continues the segment that the caller judged, and one log has one replication policy.
    verify_writer(next, trust)
        .map_err(|refused| step::writer_refusal(refused == Invalid::OtherReplication, Invalid::Writer, refused))?;
    if !next.log_ref.same_log(&segment.log_ref) { return Err(Invalid::Seal); }
    Ok(Some(Continuation {
        after: predecessor_end(next).ok_or(Invalid::Seal)?,
        base: next.base,
        seal: VerifiedSeal::verify(next, sealed).map_err(|_| Invalid::Seal)?,
    }))
}

/// The end of the segment `next` continues, or `None` when it continues no segment.
pub fn predecessor_end(next: &SegmentGenesis) -> Option<BatchEnd> {
    match &next.predecessor {
        Predecessor::Segment { id, end, chain, .. } => Some(BatchEnd { segment: *id, last: *end, chain: *chain }),
        Predecessor::Checkpoint(checkpoint) =>
            Some(BatchEnd { segment: checkpoint.genesis().id(), last: checkpoint.through, chain: checkpoint.chain }),
        Predecessor::Empty { .. } => None,
    }
}
