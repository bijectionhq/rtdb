//! Closed, purpose-specific formats inside RTDB proof envelopes.
//! Each field is a big-endian byte count followed by exactly that many bytes.
//! Readers borrow the input and bound the field count before allocating.

use rtdb_storage_encoding::byte_reader::Reader;
use rtdb_storage_encoding::proto_field::{has, put_bytes, put_number, take_bytes, take_number};

#[path = "proof_w45_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod proof_w45_step;
use proof_w45_step::{LinkStep, has_evidence, link_step, payload_matches};

pub const HOSTED_CUT_V1: u32 = 6;
pub const EMBEDDED_CUT_V1: u32 = 7;
pub const DECISION_V1: u32 = 8;

// The same fields describe the production envelope and the independent reference encoder.
#[cfg_attr(test, derive(Clone, PartialEq, prost::Message))]
struct Envelope {
    #[cfg_attr(test, prost(uint32, tag = "1"))]
    kind: u32,
    #[cfg_attr(test, prost(bytes, tag = "2"))]
    bytes: Vec<u8>,
}

impl Envelope {
    fn into_wire(self) -> Vec<u8> {
        let mut out = Vec::new();
        let (kind, payload) = proof_w45_step::envelope_fields(self.kind, &self.bytes);
        if let Some(number) = kind { put_number(&mut out, 8, number); }
        if let Some(bytes) = payload { put_bytes(&mut out, 18, bytes); }
        out
    }
}

pub fn wrap(kind: u32, bytes: Vec<u8>) -> Vec<u8> {
    Envelope { kind, bytes }.into_wire()
}

pub fn open(kind: u32, bytes: &[u8]) -> Option<Vec<u8>> {
    let present = has(bytes, 8);
    let (actual, rest) = if present { take_number(bytes, 8).ok()? } else { (0, bytes) };
    let (payload, rest) = take_bytes(rest, 18).ok()?;
    proof_w45_step::envelope_step(present, actual, kind, payload.len(), rest.len()).then(|| payload.to_vec())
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

fn next<'a>(reader: &mut Reader<'a>) -> Option<&'a [u8]> {
    reader.prefixed64_be(usize::MAX).ok()
}

pub fn fields<const N: usize>(kind: u32, expected: u32, bytes: &[u8]) -> Option<[&[u8]; N]> {
    if !proof_w45_step::field_headers_fit(kind, expected, N, bytes.len()) { return None; }
    let mut reader = Reader::new(bytes);
    let mut fields = [&[][..]; N];
    for field in &mut fields { *field = next(&mut reader)?; }
    reader.finish().ok()?;
    Some(fields)
}

pub struct Path<'a> {
    pub successor: &'a [u8],
    pub seal: &'a [u8],
    pub votes: &'a [u8],
    pub links: Vec<&'a [u8]>,
}

pub fn path(kind: u32, bytes: &[u8], max_links: usize) -> Option<Path<'_>> {
    if !payload_matches(kind, COMMIT_PATH_V1, bytes.len()) { return None; }
    let mut reader = Reader::new(bytes);
    let successor = next(&mut reader)?;
    let seal = next(&mut reader)?;
    let votes = next(&mut reader)?;
    let mut links = Vec::new();
    loop {
        match link_step(reader.left().len(), links.len(), max_links) {
            LinkStep::Read => links.push(next(&mut reader)?),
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
    fn proof_fields_match_proto3_defaults_and_varint_boundaries() {
        use prost::Message;
        for kind in [0, 1, 127, 128, u32::MAX] {
            for length in [0, 1, 127, 128, 16384] {
                let bytes = vec![42; length];
                let encoded = wrap(kind, bytes.clone());
                assert_eq!(encoded, Envelope { kind, bytes: bytes.clone() }.encode_to_vec());
                assert_eq!(open(kind, &encoded), (length != 0).then_some(bytes));
            }
        }
        assert_eq!(open(0, &[8, 0, 18, 1, 1]), None);
        assert_eq!(open(1, &[8, 129, 128, 128, 128, 16, 18, 1, 1]), None);
        assert_eq!(open(1, &[8, 129, 0, 18, 1, 1]), None);
        assert_eq!(open(1, &[8, 1, 18, 129, 0, 1]), None);
    }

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
        assert_eq!(fields::<0>(BATCH_V1, BATCH_V1, &[]), Some([]));
        assert!(fields::<0>(BATCH_V1, BATCH_V1, &[0]).is_none());
        assert_eq!(fields::<1>(BATCH_V1, BATCH_V1, &[0; 8]), Some([b"".as_slice()]));
        assert!(fields::<1>(BATCH_V1, BATCH_V1, &[0; 7]).is_none());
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
