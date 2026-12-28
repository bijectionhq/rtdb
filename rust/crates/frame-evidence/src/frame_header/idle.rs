use std::collections::{BTreeMap, BTreeSet};

use {rtdb_domain::lapse::{ClockBounds, SafeLowerBound}, logkeeper_contract::{
    EvidenceVerifier, SignerCredential, IdentitySignature, IdentityVerifier, KeeperId, Lsn, MEMBERS, PositionState, SegmentHeader, SegmentId,
    SignedPosition, StoreIncarnation, ZERO_NONCE,
}, logkeeper_proto::{ReadResult, Stamps}};
use rtdb_storage_encoding::budget::ByteBudget;
use rtdb_value::codec;
use sha2::{Digest, Sha256};

use super::{Result, malformed};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;
use stored::{Append, Asked, Body, Listed, Rounds, Text, Vote};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rounds_step;
use rounds_step as step;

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
    /// A signed conflict can survive even if the clocks cannot establish a time.
    pub(super) fn admits(self, stamps: &Stamps, segment: &SegmentHeader) -> bool {
        match self {
            Self::Fresh(verifier) => stamps.verify_round_members(segment, None, verifier).is_ok(),
            Self::Kept(verifier) => stamps.verify_round_members_kept(segment, None, verifier).is_ok(),
        }
    }

    /// The lower bound of the round that answers the Beacon's own nonce.
    pub(super) fn asked_bound(self, stamps: &Stamps, segment: &SegmentHeader, floor: ClockBounds) -> Option<SafeLowerBound> {
        let nonce = stamps.nonce.as_ref()?;
        let bounds = match self {
            Self::Fresh(verifier) => stamps.offline_bounds(segment, nonce, verifier, keeper_bounds(floor)),
            Self::Kept(verifier) => stamps.offline_bounds_kept(segment, nonce, verifier, keeper_bounds(floor)),
        };
        rtdb_lower_bound(bounds.ok()?.lower_bound())
    }

    /// The lower bound of an append's round, which answers no nonce.
    pub(super) fn append_bound(self, stamps: &Stamps, segment: &SegmentHeader, floor: ClockBounds) -> Option<SafeLowerBound> {
        let bound = match self {
            Self::Fresh(verifier) => stamps.append_lower_bound(segment, verifier, keeper_bounds(floor)),
            Self::Kept(verifier) => stamps.append_lower_bound_kept(segment, verifier, keeper_bounds(floor)),
        };
        rtdb_lower_bound(bound.ok()?)
    }
}

/// Logkeeper's form of an RTDB clock policy, which its stamp checks take.
pub(crate) fn keeper_bounds(bounds: ClockBounds) -> logkeeper_law::ClockBounds {
    logkeeper_law::ClockBounds { max_behind_us: bounds.max_behind_us, max_ahead_us: bounds.max_ahead_us, max_rate_ppm: bounds.max_rate_ppm }
}

/// RTDB's form of the clock bounds that a keeper signed.
pub(super) fn rtdb_bounds(bounds: logkeeper_law::ClockBounds) -> ClockBounds {
    ClockBounds { max_behind_us: bounds.max_behind_us, max_ahead_us: bounds.max_ahead_us, max_rate_ppm: bounds.max_rate_ppm }
}

/// RTDB's form of a lower bound that Logkeeper widened, none where its bounds are not valid.
fn rtdb_lower_bound(bound: logkeeper_law::SafeLowerBound) -> Option<SafeLowerBound> {
    SafeLowerBound::from_widened(bound.as_micros(), rtdb_bounds(bound.clock_bounds()))
}

/// One round of signed positions, referring to its membership by the segment ID in its stamps.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone)))]
pub struct IdleRound {
    pub through: Lsn,
    pub stamps: Stamps,
}

type Tail = BTreeMap<SegmentId, SegmentHeader>;
type Digest32 = [u8; 32];
/// Each listed certificate by its digest, and whether a vote named it.
type Certificates = BTreeMap<Digest32, (Vec<u8>, bool)>;
/// Headers or certificates as they are stored.
type Texts = Listed<Text<4>, 4>;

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
    check_memberships(segment, fresh, appends, tail)?;
    let body = Body {
        floor: floor.to_be_bytes(),
        headers: stored_headers(tail)?,
        certificates: stored_certificates(rounds)?,
        rounds: Rounds::new(appends.iter().map(stored_append).collect::<Result<_>>()?, stored_asked(fresh)?).ok_or_else(malformed)?,
    };
    out.extend(codec::image(&body));
    Ok(())
}

/// The tail names each older segment of the appends, and no other.
fn check_memberships(segment: SegmentId, fresh: &IdleRound, appends: &[IdleRound], tail: Option<&Tail>) -> Result<()> {
    let older: BTreeSet<_> = appends.iter().map(|round| round.stamps.segment).filter(|id| step::is_older(id.0, segment.0)).collect();
    let same_headers = older.iter().copied().eq(tail.into_iter().flat_map(|tail| tail.keys().copied()));
    if !step::memberships_named(fresh.stamps.segment.0, segment.0, same_headers) {
        return Err(malformed());
    }
    Ok(())
}

fn stored_headers(tail: Option<&Tail>) -> Result<Texts> {
    tail.into_iter().flatten()
        .map(|(id, header)| if step::is_own(header.id().0, id.0) { Text::new(header.bytes()) } else { None })
        .collect::<Option<Vec<_>>>().and_then(Listed::new).ok_or_else(malformed)
}

fn parts(signature: &IdentitySignature) -> ([u8; 1], Vec<&[u8]>) {
    match signature.credential() {
        SignerCredential::CertChain(chain) => ([0], chain.iter().map(Vec::as_slice).collect()),
        SignerCredential::RawPublicKey(key) => ([1], vec![key.as_slice()]),
    }
}

fn stored_certificates(rounds: &[IdleRound]) -> Result<Texts> {
    let mut certificates = BTreeMap::new();
    let mut expansion = ByteBudget::new(MAX_CERTIFICATE_EXPANSION);
    for cert in rounds.iter().flat_map(|round| &round.stamps.stamps).flat_map(|stamp| parts(&stamp.signature).1) {
        if !expansion.spend(cert.len() as u64) {
            return Err(malformed());
        }
        certificates.insert(cert_digest(cert), cert);
    }
    certificates.into_values().map(|cert| Text::new(cert.to_vec()))
        .collect::<Option<Vec<_>>>().and_then(Listed::new).ok_or_else(malformed)
}

fn stored_append(round: &IdleRound) -> Result<Append> {
    if !step::is_append(round.stamps.nonce.map(|nonce| nonce == ZERO_NONCE)) {
        return Err(malformed());
    }
    Ok(Append { through: round.through.0, segment: round.stamps.segment.0, votes: votes(round, ZERO_NONCE)? })
}

fn stored_asked(round: &IdleRound) -> Result<Asked> {
    let nonce = round.stamps.nonce.ok_or_else(malformed)?;
    if !step::is_asked(Some(nonce == ZERO_NONCE)) {
        return Err(malformed());
    }
    Ok(Asked { through: round.through.0, segment: round.stamps.segment.0, nonce, votes: votes(round, nonce)? })
}

pub(super) fn decode(bytes: &[u8], segment: SegmentId) -> Result<(ClockBounds, Vec<IdleRound>, Tail)> {
    let Body { floor, headers, certificates, rounds } = codec::read_image(bytes).map_err(|_| malformed())?;
    let floor = ClockBounds::from_be_bytes(floor).ok_or_else(malformed)?;
    let tail = read_tail(headers, segment)?;
    let mut certificates = read_certificates(certificates)?;

    let (appends, asked) = rounds.into_parts();
    if !step::asked_stands(asked.segment, segment.0, asked.nonce == ZERO_NONCE) {
        return Err(malformed());
    }
    let mut expansion = ByteBudget::new(MAX_CERTIFICATE_EXPANSION);
    let mut rounds = appends.into_iter().map(|append| read_append(append, &mut certificates, &mut expansion))
        .collect::<Result<Vec<_>>>()?;
    let older: BTreeSet<_> = rounds.iter().map(|round| round.stamps.segment).filter(|id| step::is_older(id.0, segment.0)).collect();
    let stamps = signed(asked.votes, asked.nonce, &mut certificates, &mut expansion)?;
    rounds.push(IdleRound { through: Lsn(asked.through), stamps: Stamps { segment, nonce: Some(asked.nonce), stamps } });
    if !step::is_whole(older.iter().eq(tail.keys()), certificates.values().any(|(_, used)| !used)) {
        return Err(malformed());
    }
    Ok((floor, rounds, tail))
}

fn read_tail(headers: Texts, segment: SegmentId) -> Result<Tail> {
    let mut tail = Tail::new();
    for header in headers.into_items() {
        let header = SegmentHeader::decode(&header.into_bytes()).ok_or_else(malformed)?;
        let id = header.id();
        if !super::idle_bound::strictly_ascending_segment(tail.last_key_value().map(|(previous, _)| previous.0), id.0, segment.0) {
            return Err(malformed());
        }
        tail.insert(id, header);
    }
    Ok(tail)
}

fn read_certificates(listed: Texts) -> Result<Certificates> {
    let mut certificates = Certificates::new();
    for cert in listed.into_items() {
        let cert = cert.into_bytes();
        let digest = cert_digest(&cert);
        if !step::digest_follows(certificates.last_key_value().map(|(previous, _)| previous.cmp(&digest))) {
            return Err(malformed());
        }
        certificates.insert(digest, (cert, false));
    }
    Ok(certificates)
}

fn read_append(append: Append, certificates: &mut Certificates, expansion: &mut ByteBudget) -> Result<IdleRound> {
    let stamps = signed(append.votes, ZERO_NONCE, certificates, expansion)?;
    Ok(IdleRound { through: Lsn(append.through), stamps: Stamps { segment: SegmentId(append.segment), nonce: None, stamps } })
}

/// The votes of a round that all answer `nonce`.
fn votes(round: &IdleRound, nonce: [u8; 32]) -> Result<Listed<Vote, 1>> {
    let stamps = &round.stamps.stamps;
    if !super::idle_bound::vote_count_valid(stamps.len(), MEMBERS) || stamps.iter().any(|stamp| stamp.nonce != nonce) {
        return Err(malformed());
    }
    stamps.iter().map(|stamp| {
        let signature = &stamp.signature;
        let (credential, certificates) = parts(signature);
        Some(Vote {
            keeper: stamp.keeper.0,
            store: stamp.store.0,
            state: [stamp.state.byte()],
            accepted: stamp.accepted.0,
            chain: stamp.chain,
            at_us: stamp.at_us,
            clock_bounds: stamp.clock_bounds.to_be_bytes(),
            credential,
            certificates: Listed::new(certificates.into_iter().map(cert_digest).collect())?,
            scheme: signature.scheme,
            signature: Text::new(signature.signature().to_vec())?,
        })
    }).collect::<Option<Vec<_>>>().and_then(Listed::new).ok_or_else(malformed)
}

fn signed(
    votes: Listed<Vote, 1>, nonce: [u8; 32], certificates: &mut Certificates,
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
        let credential = match vote.credential {
            [0] => SignerCredential::CertChain(chain_der),
            [1] => {
                let [key] = chain_der.as_slice() else { return Err(malformed()) };
                SignerCredential::RawPublicKey(key.as_slice().try_into().map_err(|_| malformed())?)
            }
            _ => return Err(malformed()),
        };
        let [state] = vote.state;
        Ok(SignedPosition {
            keeper: KeeperId(vote.keeper),
            store: StoreIncarnation(vote.store),
            state: PositionState::from_byte(state).ok_or_else(malformed)?,
            accepted: Lsn(vote.accepted),
            chain: vote.chain,
            at_us: vote.at_us,
            clock_bounds: keeper_bounds(ClockBounds::from_be_bytes(vote.clock_bounds).ok_or_else(malformed)?),
            nonce,
            signature: IdentitySignature::new(credential, vote.scheme, vote.signature.into_bytes()).map_err(|_| malformed())?,
        })
    }).collect()
}

fn cert_digest(certificate: &[u8]) -> Digest32 {
    Sha256::digest(certificate).into()
}
