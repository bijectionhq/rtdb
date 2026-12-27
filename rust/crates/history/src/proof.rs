//! Closed, purpose-specific formats inside RTDB proof envelopes.
//! Each field is a big-endian byte count followed by exactly that many bytes.
//! Readers borrow the input and bound the field count before allocating.

use prost::Message;

#[path = "proof_w45_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod proof_w45_step;
use proof_w45_step::{LinkStep, has_evidence, link_step, payload_matches};

// Private spelling of the two-field CommitProof protobuf for transport-free implementations.
#[derive(Clone, PartialEq, Message)]
struct Envelope {
    #[prost(uint32, tag = "1")]
    kind: u32,
    #[prost(bytes, tag = "2")]
    bytes: Vec<u8>,
}

pub const HOSTED_CUT_V1: u32 = 6;
pub const EMBEDDED_CUT_V1: u32 = 7;
pub const DECISION_V1: u32 = 8;
/// Control's attestation of one replacement birth at its inherited version.
pub const REGIONAL_RESTORE_V1: u32 = 9;

pub fn wrap(kind: u32, bytes: Vec<u8>) -> Vec<u8> {
    Envelope { kind, bytes }.encode_to_vec()
}

pub fn open(kind: u32, bytes: &[u8]) -> Option<Vec<u8>> {
    let envelope = Envelope::decode(bytes).ok()?;
    if !payload_matches(envelope.kind, kind, envelope.bytes.len()) { return None; }
    (envelope.encode_to_vec() == bytes).then_some(envelope.bytes)
}

pub const BATCH_V1: u32 = 1;
pub const COMMIT_PATH_V1: u32 = 2;
pub const START_V1: u32 = 3;
pub const PARKED_V1: u32 = 4;
pub const FENCE_V1: u32 = 5;

pub fn encode<'a>(fields: impl IntoIterator<Item = &'a [u8]>) -> Vec<u8> {
    let mut out = Vec::new();
    for field in fields {
        out.extend_from_slice(&(field.len() as u64).to_be_bytes());
        out.extend_from_slice(field);
    }
    out
}

fn next<'a>(bytes: &mut &'a [u8]) -> Option<&'a [u8]> {
    let (size, data) = bytes.split_first_chunk::<8>()?;
    let (field, rest) = data.split_at_checked(usize::try_from(u64::from_be_bytes(*size)).ok()?)?;
    *bytes = rest;
    Some(field)
}

pub fn fields<const N: usize>(kind: u32, expected: u32, mut bytes: &[u8]) -> Option<[&[u8]; N]> {
    if kind != expected { return None; }
    let mut fields = [&[][..]; N];
    for field in &mut fields { *field = next(&mut bytes)?; }
    bytes.is_empty().then_some(fields)
}

pub struct Path<'a> {
    pub successor: &'a [u8],
    pub seal: &'a [u8],
    pub votes: &'a [u8],
    pub links: Vec<&'a [u8]>,
}

pub fn path(kind: u32, mut bytes: &[u8], max_links: usize) -> Option<Path<'_>> {
    if !payload_matches(kind, COMMIT_PATH_V1, bytes.len()) { return None; }
    let successor = next(&mut bytes)?;
    let seal = next(&mut bytes)?;
    let votes = next(&mut bytes)?;
    let mut links = Vec::new();
    loop {
        match link_step(bytes.len(), links.len(), max_links) {
            LinkStep::Read => links.push(next(&mut bytes)?),
            LinkStep::Full => return None,
            LinkStep::Done => break,
        }
    }
    has_evidence(successor.len(), votes.len(), links.len()).then_some(Path { successor, seal, votes, links })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn envelopes_require_the_right_kind_nonempty_content_and_canonical_bytes() {
        let mut bytes = wrap(DECISION_V1, vec![1]);
        assert_eq!(open(DECISION_V1, &bytes), Some(vec![1]));
        assert_eq!(open(HOSTED_CUT_V1, &bytes), None);
        assert_eq!(open(DECISION_V1, &wrap(DECISION_V1, vec![])), None);
        bytes.extend_from_slice(&[0x18, 1]); // Unknown protobuf field.
        assert_eq!(open(DECISION_V1, &bytes), None);
    }

    #[test]
    fn a_path_needs_evidence_and_never_reads_beyond_its_link_limit() {
        let seal_only = encode([b"".as_slice(), b"seal", b""]);
        assert!(path(COMMIT_PATH_V1, &seal_only, 0).is_none());
        for parts in [[b"s".as_slice(), b"", b""], [b"".as_slice(), b"", b"v"]] {
            let bytes = encode(parts);
            assert!(path(COMMIT_PATH_V1, &bytes, 0).unwrap().links.is_empty());
            assert!(path(BATCH_V1, &bytes, 0).is_none());
        }
        let mut linked = encode([b"".as_slice(), b"seal", b"", b""]);
        assert!(path(COMMIT_PATH_V1, &linked, 0).is_none());
        assert_eq!(path(COMMIT_PATH_V1, &linked, 1).unwrap().links, [b"".as_slice()]);
        linked.push(0);
        assert!(path(COMMIT_PATH_V1, &linked, 2).is_none());
    }

    #[test]
    fn proofs_are_closed_and_bound_to_their_purpose() {
        let parts = [b"a".as_slice(), b"bc", b""];
        let mut bytes = encode(parts);
        assert_eq!(fields(BATCH_V1, BATCH_V1, &bytes), Some(parts));
        assert!(fields::<3>(PARKED_V1, BATCH_V1, &bytes).is_none());
        for end in 0..bytes.len() {
            assert!(fields::<3>(BATCH_V1, BATCH_V1, &bytes[..end]).is_none());
        }
        bytes.push(0);
        assert!(fields::<3>(BATCH_V1, BATCH_V1, &bytes).is_none());
        assert!(fields::<1>(START_V1, START_V1, &[255; 8]).is_none());
    }
}
