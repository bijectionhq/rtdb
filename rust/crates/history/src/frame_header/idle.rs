use std::collections::{BTreeMap, BTreeSet};

use logkeeper_contract::{
    ClockBounds, EvidenceVerifier, IdentitySignature, IdentityVerifier, KeeperId, Lsn, MEMBERS, PositionState, ReadResult,
    Replication, SafeLowerBound, SegmentHeader, SegmentId, SignedPosition, Stamps, StoreIncarnation, ZERO_NONCE,
};
use rtdb_value::budget::ByteBudget;
use sha2::{Digest, Sha256};

use super::{Result, malformed, take};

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
pub struct IdleRound {
    pub through: Lsn,
    pub stamps: Stamps,
}

impl IdleRound {
    fn check_members(&self, segment: &SegmentHeader, judge: RoundJudge<'_>) -> bool {
        let replication = judge.replication();
        segment.well_formed_with_replication(replication)
            && self.stamps.keepers() >= replication.quorum() && self.stamps.keepers() == self.stamps.stamps.len()
            && judge.admits(&self.stamps, segment)
    }

    pub(super) fn check(&self, genesis: &SegmentHeader, at: Lsn, judge: RoundJudge<'_>) -> bool {
        self.through == at && self.stamps.nonce.is_some_and(|nonce| nonce != ZERO_NONCE)
            && self.stamps.stamps.iter().all(|stamp| stamp.accepted < at)
            && self.check_members(genesis, judge)
    }

    pub(super) fn check_append(
        &self, genesis: &SegmentHeader, segment: &SegmentHeader, at: Lsn, judge: RoundJudge<'_>,
    ) -> bool {
        segment.db.same_database(&genesis.db)
            && self.through < at && self.stamps.nonce.is_none_or(|nonce| nonce == ZERO_NONCE)
            && self.stamps.stamps.iter().all(|stamp|
                self.through <= stamp.accepted && stamp.accepted < at && stamp.nonce == ZERO_NONCE && stamp.state == PositionState::Open)
            && self.stamps.stamps.is_sorted_by(|left, right| left.accepted != right.accepted || left.chain == right.chain)
            && self.check_members(segment, judge)
    }
}

type Tail = BTreeMap<SegmentId, SegmentHeader>;
type Digest32 = [u8; 32];

// A digest reference must not let an opening expand beyond the log's append ceiling.
const MAX_CERTIFICATE_EXPANSION: u64 = 4 * 1024 * 1024;

/// The idle opening carries the authenticated widening floor, each prior segment header,
/// and each DER certificate once. Rounds follow in position order, naming segments by ID
/// and certificates by digest. The final round alone carries a nonce, shared by every
/// signature in that round.
pub(super) fn encode(
    out: &mut Vec<u8>,
    segment: SegmentId,
    floor: logkeeper_contract::ClockBounds,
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
    out.extend(floor.to_be_bytes());
    put_count(out, older.len())?;
    for (id, header) in tail.into_iter().flatten() {
        if header.id() != *id {
            return Err(malformed());
        }
        put_sized(out, &header.bytes())?;
    }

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
    put_count(out, certificates.len())?;
    for cert in certificates.values() {
        put_sized(out, cert)?;
    }

    put_count(out, rounds.len())?;
    for (index, round) in rounds.iter().enumerate() {
        let fresh = index == appends.len();
        let nonce = match (fresh, round.stamps.nonce) {
            (true, Some(nonce)) if nonce != ZERO_NONCE => nonce,
            (false, None | Some(ZERO_NONCE)) => ZERO_NONCE,
            _ => return Err(malformed()),
        };
        out.extend(round.through.0.to_be_bytes());
        out.extend(round.stamps.segment.0.to_be_bytes());
        if fresh {
            out.extend(nonce);
        }
        if !(1..=MEMBERS).contains(&round.stamps.stamps.len()) {
            return Err(malformed());
        }
        out.push(round.stamps.stamps.len() as u8);
        for stamp in &round.stamps.stamps {
            if stamp.nonce != nonce {
                return Err(malformed());
            }
            put_stamp(out, stamp)?;
        }
    }
    Ok(())
}

pub(super) fn decode(
    mut bytes: &[u8],
    segment: SegmentId,
) -> Result<(logkeeper_contract::ClockBounds, Vec<IdleRound>, Tail)> {
    let floor = logkeeper_contract::ClockBounds::from_be_bytes(take(&mut bytes)?).ok_or_else(malformed)?;
    let mut tail = Tail::new();
    for _ in 0..take_count(&mut bytes, 4)? {
        let header = SegmentHeader::decode(take_sized(&mut bytes)?).ok_or_else(malformed)?;
        let id = header.id();
        if id == segment || tail.last_key_value().is_some_and(|(previous, _)| *previous >= id) {
            return Err(malformed());
        }
        tail.insert(id, header);
    }

    let mut certificates = BTreeMap::new();
    for _ in 0..take_count(&mut bytes, 4)? {
        let cert = take_sized(&mut bytes)?;
        let digest = cert_digest(cert);
        if certificates.last_key_value().is_some_and(|(previous, _)| *previous >= digest) {
            return Err(malformed());
        }
        certificates.insert(digest, (cert, false));
    }

    let count = take_count(&mut bytes, 25)?;
    if count == 0 {
        return Err(malformed());
    }
    let mut older = BTreeSet::new();
    let mut rounds = Vec::new();
    let mut expansion = ByteBudget::new(MAX_CERTIFICATE_EXPANSION);
    for index in 0..count {
        let through = Lsn(u64::from_be_bytes(take(&mut bytes)?));
        let id = SegmentId(u128::from_be_bytes(take(&mut bytes)?));
        let fresh = index == count - 1;
        let nonce = if fresh {
            let nonce = take(&mut bytes)?;
            if id != segment || nonce == ZERO_NONCE {
                return Err(malformed());
            }
            Some(nonce)
        } else {
            if id != segment {
                older.insert(id);
            }
            None
        };
        let [stamp_count] = take(&mut bytes)?;
        if !(1..=MEMBERS).contains(&usize::from(stamp_count)) {
            return Err(malformed());
        }
        let stamps = (0..stamp_count)
            .map(|_| take_stamp(&mut bytes, nonce.unwrap_or(ZERO_NONCE), &mut certificates, &mut expansion))
            .collect::<Result<Vec<_>>>()?;
        rounds.push(IdleRound { through, stamps: Stamps { segment: id, nonce, stamps } });
    }
    if !bytes.is_empty() || !older.iter().eq(tail.keys()) || certificates.values().any(|(_, used)| !used) {
        return Err(malformed());
    }
    Ok((floor, rounds, tail))
}

fn put_stamp(out: &mut Vec<u8>, stamp: &SignedPosition) -> Result<()> {
    out.extend(stamp.keeper.0.to_be_bytes());
    out.extend(stamp.store.0.to_be_bytes());
    out.push(stamp.state.byte());
    out.extend(stamp.accepted.0.to_be_bytes());
    out.extend(stamp.chain);
    out.extend(stamp.at_us.to_be_bytes());
    out.extend(stamp.clock_bounds.to_be_bytes());
    let signature = &stamp.signature;
    out.push(u8::try_from(signature.chain().len()).map_err(|_| malformed())?);
    for certificate in signature.chain() {
        out.extend(cert_digest(certificate));
    }
    out.extend(signature.scheme.to_be_bytes());
    out.extend(u16::try_from(signature.signature().len()).map_err(|_| malformed())?.to_be_bytes());
    out.extend(signature.signature());
    Ok(())
}

fn take_stamp(
    bytes: &mut &[u8], nonce: [u8; 32], certificates: &mut BTreeMap<Digest32, (&[u8], bool)>,
    expansion: &mut ByteBudget,
) -> Result<SignedPosition> {
    let keeper = KeeperId(u128::from_be_bytes(take(bytes)?));
    let store = StoreIncarnation(u128::from_be_bytes(take(bytes)?));
    let [state] = take(bytes)?;
    let state = PositionState::from_byte(state).ok_or_else(malformed)?;
    let accepted = Lsn(u64::from_be_bytes(take(bytes)?));
    let chain = take(bytes)?;
    let at_us = i64::from_be_bytes(take(bytes)?);
    let clock_bounds = logkeeper_contract::ClockBounds::from_be_bytes(take(bytes)?).ok_or_else(malformed)?;
    let [chain_len] = take(bytes)?;
    let chain_der = (0..chain_len).map(|_| {
        let digest: Digest32 = take(bytes)?;
        let (certificate, used) = certificates.get_mut(&digest).ok_or_else(malformed)?;
        if !expansion.spend(certificate.len() as u64) {
            return Err(malformed());
        }
        *used = true;
        Ok(certificate.to_vec())
    }).collect::<Result<Vec<_>>>()?;
    let scheme = u16::from_be_bytes(take(bytes)?);
    let length = usize::from(u16::from_be_bytes(take(bytes)?));
    let (signature, rest) = bytes.split_at_checked(length).ok_or_else(malformed)?;
    *bytes = rest;
    let signature = IdentitySignature::new(chain_der, scheme, signature.to_vec()).map_err(|_| malformed())?;
    Ok(SignedPosition { keeper, store, state, accepted, chain, at_us, clock_bounds, nonce, signature })
}

fn cert_digest(certificate: &[u8]) -> Digest32 {
    Sha256::digest(certificate).into()
}

fn put_count(out: &mut Vec<u8>, count: usize) -> Result<()> {
    out.extend(u32::try_from(count).map_err(|_| malformed())?.to_be_bytes());
    Ok(())
}

fn take_count(bytes: &mut &[u8], item_min_bytes: usize) -> Result<usize> {
    let count = u32::from_be_bytes(take(bytes)?) as usize;
    (count <= bytes.len() / item_min_bytes).then_some(count).ok_or_else(malformed)
}

fn put_sized(out: &mut Vec<u8>, bytes: &[u8]) -> Result<()> {
    put_count(out, bytes.len())?;
    out.extend(bytes);
    Ok(())
}

fn take_sized<'a>(bytes: &mut &'a [u8]) -> Result<&'a [u8]> {
    let len = u32::from_be_bytes(take(bytes)?) as usize;
    let (value, rest) = bytes.split_at_checked(len).ok_or_else(malformed)?;
    *bytes = rest;
    Ok(value)
}
