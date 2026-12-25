use std::collections::{BTreeMap, BTreeSet};

use logkeeper_contract::{
    ClockBounds, EvidenceVerifier, IdentitySignature, IdentityVerifier, KeeperId, Lsn, MEMBERS, PositionState, ReadResult,
    Replication, SafeLowerBound, SegmentHeader, SegmentId, SignedPosition, Stamps, StoreIncarnation, ZERO_NONCE,
};
use rtdb_value::{budget::ByteBudget, codec};
use sha2::{Digest, Sha256};

use super::{Result, malformed};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;
use stored::{Append, Asked, Body, Listed, Rounds, Text, Vote};

/// Who judges the signatures of a Beacon's rounds. The rule is the same for both, and only the trust anchors differ:
/// a retired CA vouches for what it signed before its retirement, and only in evidence that was kept.
#[derive(Clone, Copy)]
pub enum RoundJudge<'a> {
    /// Fresh evidence: the rounds of a Beacon that this process seals now.
    Fresh(&'a dyn IdentityVerifier),
    /// Kept evidence: the rounds of a stored frame.
    Kept(&'a dyn EvidenceVerifier),
}

impl RoundJudge<'_> {
    fn replication(self) -> Replication {
        match self {
            Self::Fresh(verifier) => verifier.replication(),
            Self::Kept(verifier) => verifier.now().replication(),
        }
    }

    fn admits(self, stamps: &Stamps, segment: &SegmentHeader) -> bool {
        let nonce = stamps.nonce.as_ref();
        match self {
            Self::Fresh(verifier) => stamps.check(segment, nonce, verifier),
            Self::Kept(verifier) => stamps.check_kept(segment, nonce, verifier),
        }
    }

    /// The lower bound of the round that answers the Beacon's own nonce.
    pub(super) fn asked_bound(self, stamps: &Stamps, segment: &SegmentHeader, floor: ClockBounds) -> Option<SafeLowerBound> {
        let nonce = stamps.nonce.as_ref()?;
        let bounds = match self {
            Self::Fresh(verifier) => stamps.offline_bounds(segment, nonce, verifier, floor),
            Self::Kept(verifier) => stamps.offline_bounds_kept(segment, nonce, verifier, floor),
        };
        Some(bounds.ok()?.lower_bound())
    }

    /// The lower bound of an append's round, which answers no nonce.
    pub(super) fn append_bound(self, stamps: &Stamps, segment: &SegmentHeader, floor: ClockBounds) -> ReadResult<SafeLowerBound> {
        match self {
            Self::Fresh(verifier) => stamps.append_lower_bound(segment, verifier, floor),
            Self::Kept(verifier) => stamps.append_lower_bound_kept(segment, verifier, floor),
        }
    }
}

/// One round of signed positions, referring to its membership by the segment ID in its stamps.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone)))]
pub struct IdleRound {
    pub through: Lsn,
    pub stamps: Stamps,
}

impl IdleRound {
    /// Whether a quorum of the segment's members signed this round, each once.
    pub(super) fn check_members(&self, segment: &SegmentHeader, judge: RoundJudge<'_>) -> bool {
        let replication = judge.replication();
        super::idle_bound::quorum_members_valid(
            segment.well_formed_with_replication(replication),
            self.stamps.keepers(),
            replication.quorum(),
            self.stamps.stamps.len(),
        ) && judge.admits(&self.stamps, segment)
    }
}

type Tail = BTreeMap<SegmentId, SegmentHeader>;
type Digest32 = [u8; 32];

// A digest reference must not let an opening expand beyond the log's append ceiling.
const MAX_CERTIFICATE_EXPANSION: u64 = 4 * 1024 * 1024;

/// The idle opening carries the authenticated widening floor, each prior segment header,
/// and each DER certificate once. Rounds follow in position order, naming segments by ID
/// and certificates by digest. The final round alone carries a nonce, shared by every
/// signature in that round. [`stored`] is the form of these bytes.
pub(super) fn encode(
    out: &mut Vec<u8>,
    segment: SegmentId,
    floor: ClockBounds,
    tail: Option<&Tail>,
    rounds: &[IdleRound],
) -> Result<()> {
    if !floor.is_valid() {
        return Err(malformed());
    }
    let (fresh, appends) = rounds.split_last().ok_or_else(malformed)?;
    let older: BTreeSet<_> = appends.iter().map(|round| round.stamps.segment).filter(|id| *id != segment).collect();
    if fresh.stamps.segment != segment || !older.iter().copied().eq(tail.into_iter().flat_map(|tail| tail.keys().copied())) {
        return Err(malformed());
    }
    let headers = tail.into_iter().flatten()
        .map(|(id, header)| if header.id() == *id { Text::new(header.bytes()) } else { None })
        .collect::<Option<Vec<_>>>();

    let mut certificates = BTreeMap::new();
    let mut expansion = ByteBudget::new(MAX_CERTIFICATE_EXPANSION);
    for stamp in rounds.iter().flat_map(|round| &round.stamps.stamps) {
        for cert in stamp.signature.chain() {
            if !expansion.spend(cert.len() as u64) {
                return Err(malformed());
            }
            certificates.insert(cert_digest(cert), cert);
        }
    }
    let certificates = certificates.into_values().map(|cert| Text::new(cert.clone())).collect::<Option<Vec<_>>>();

    let Some(nonce) = fresh.stamps.nonce.filter(|nonce| *nonce != ZERO_NONCE) else { return Err(malformed()) };
    let asked = Asked { through: fresh.through.0, segment: fresh.stamps.segment.0, nonce, votes: votes(fresh, nonce)? };
    let appends = appends.iter().map(|round| {
        if !matches!(round.stamps.nonce, None | Some(ZERO_NONCE)) {
            return Err(malformed());
        }
        Ok(Append { through: round.through.0, segment: round.stamps.segment.0, votes: votes(round, ZERO_NONCE)? })
    }).collect::<Result<Vec<_>>>()?;
    let body = Body {
        floor: floor.to_be_bytes(),
        headers: headers.and_then(Listed::new).ok_or_else(malformed)?,
        certificates: certificates.and_then(Listed::new).ok_or_else(malformed)?,
        rounds: Rounds::new(appends, asked).ok_or_else(malformed)?,
    };
    out.extend(codec::image(&body));
    Ok(())
}

pub(super) fn decode(bytes: &[u8], segment: SegmentId) -> Result<(ClockBounds, Vec<IdleRound>, Tail)> {
    let Body { floor, headers, certificates: listed, rounds } = codec::read_image(bytes).map_err(|_| malformed())?;
    let floor = ClockBounds::from_be_bytes(floor).ok_or_else(malformed)?;
    let mut tail = Tail::new();
    for header in headers.into_items() {
        let header = SegmentHeader::decode(&header.into_bytes()).ok_or_else(malformed)?;
        let id = header.id();
        if !super::idle_bound::strictly_ascending_segment(tail.last_key_value().map(|(previous, _)| previous.0), id.0, segment.0) {
            return Err(malformed());
        }
        tail.insert(id, header);
    }

    let mut certificates = BTreeMap::new();
    for cert in listed.into_items() {
        let cert = cert.into_bytes();
        let digest = cert_digest(&cert);
        if certificates.last_key_value().is_some_and(|(previous, _)| *previous >= digest) {
            return Err(malformed());
        }
        certificates.insert(digest, (cert, false));
    }

    let (appends, asked) = rounds.into_parts();
    if SegmentId(asked.segment) != segment || asked.nonce == ZERO_NONCE {
        return Err(malformed());
    }
    let mut older = BTreeSet::new();
    let mut rounds = Vec::new();
    let mut expansion = ByteBudget::new(MAX_CERTIFICATE_EXPANSION);
    for Append { through, segment: id, votes } in appends {
        let id = SegmentId(id);
        if id != segment {
            older.insert(id);
        }
        let stamps = signed(votes, ZERO_NONCE, &mut certificates, &mut expansion)?;
        rounds.push(IdleRound { through: Lsn(through), stamps: Stamps { segment: id, nonce: None, stamps } });
    }
    let stamps = signed(asked.votes, asked.nonce, &mut certificates, &mut expansion)?;
    rounds.push(IdleRound { through: Lsn(asked.through), stamps: Stamps { segment, nonce: Some(asked.nonce), stamps } });
    if !older.iter().eq(tail.keys()) || certificates.values().any(|(_, used)| !used) {
        return Err(malformed());
    }
    Ok((floor, rounds, tail))
}

/// The votes of a round that all answer `nonce`.
fn votes(round: &IdleRound, nonce: [u8; 32]) -> Result<Listed<Vote, 1>> {
    let stamps = &round.stamps.stamps;
    if !super::idle_bound::vote_count_valid(stamps.len(), MEMBERS) || stamps.iter().any(|stamp| stamp.nonce != nonce) {
        return Err(malformed());
    }
    stamps.iter().map(|stamp| {
        let signature = &stamp.signature;
        Some(Vote {
            keeper: stamp.keeper.0,
            store: stamp.store.0,
            state: [stamp.state.byte()],
            accepted: stamp.accepted.0,
            chain: stamp.chain,
            at_us: stamp.at_us,
            clock_bounds: stamp.clock_bounds.to_be_bytes(),
            certificates: Listed::new(signature.chain().iter().map(|cert| cert_digest(cert)).collect())?,
            scheme: signature.scheme,
            signature: Text::new(signature.signature().to_vec())?,
        })
    }).collect::<Option<Vec<_>>>().and_then(Listed::new).ok_or_else(malformed)
}

fn signed(
    votes: Listed<Vote, 1>, nonce: [u8; 32], certificates: &mut BTreeMap<Digest32, (Vec<u8>, bool)>,
    expansion: &mut ByteBudget,
) -> Result<Vec<SignedPosition>> {
    let votes = votes.into_items();
    if !super::idle_bound::vote_count_valid(votes.len(), MEMBERS) {
        return Err(malformed());
    }
    votes.into_iter().map(|vote| {
        let chain_der = vote.certificates.into_items().into_iter().map(|digest| {
            let (certificate, used) = certificates.get_mut(&digest).ok_or_else(malformed)?;
            if !expansion.spend(certificate.len() as u64) {
                return Err(malformed());
            }
            *used = true;
            Ok(certificate.clone())
        }).collect::<Result<Vec<_>>>()?;
        let [state] = vote.state;
        Ok(SignedPosition {
            keeper: KeeperId(vote.keeper),
            store: StoreIncarnation(vote.store),
            state: PositionState::from_byte(state).ok_or_else(malformed)?,
            accepted: Lsn(vote.accepted),
            chain: vote.chain,
            at_us: vote.at_us,
            clock_bounds: ClockBounds::from_be_bytes(vote.clock_bounds).ok_or_else(malformed)?,
            nonce,
            signature: IdentitySignature::new(chain_der, vote.scheme, vote.signature.into_bytes()).map_err(|_| malformed())?,
        })
    }).collect()
}

fn cert_digest(certificate: &[u8]) -> Digest32 {
    Sha256::digest(certificate).into()
}
