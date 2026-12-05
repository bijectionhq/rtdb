use bytes::BufMut;
use {rtdb_value::error::Result, crate::term::{Term, TermSequence}};

const VERSION: &[u8] = b"RTDB-SEALED-LOG\x01";
const SOURCE: u8 = 0;
const REPLICA: u8 = 1;
const BARRIER: u8 = 2;
const LINEAGE: u8 = 3;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SealCoordinate {
    Source { admission: [u8; 16] },
    Replica { term: u64, sequence: u64 },
    Barrier { term: u64, nonce: [u8; 16] },
    Lineage,
}

impl SealCoordinate {
    pub fn matches_replica(self, term: Term, sequence: Option<TermSequence>) -> bool {
        matches!(self, Self::Replica { term: sealed_term, sequence: sealed_sequence }
            if u64::try_from(term.0) == Ok(sealed_term)
                && sequence.and_then(|seq| u64::try_from(seq.0).ok()) == Some(sealed_sequence))
    }
}

/// The visible selector repeated inside the authenticated plaintext of a sealed log record.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SealHeader {
    pub stream: [u8; 32],
    pub coordinate: SealCoordinate,
}

impl SealHeader {
    pub const MAX_ENCODED_LEN: usize = VERSION.len() + 32 + 1 + 8 + 16;

    pub fn recognizes(bytes: &[u8]) -> bool {
        bytes.starts_with(VERSION)
    }

    pub fn encode(self, output: &mut impl BufMut) {
        output.put_slice(VERSION);
        output.put_slice(&self.stream);
        match self.coordinate {
            SealCoordinate::Source { admission } => {
                output.put_u8(SOURCE);
                output.put_slice(&admission);
            }
            SealCoordinate::Replica { term, sequence } => {
                output.put_u8(REPLICA);
                output.put_u64(term);
                output.put_u64(sequence);
            }
            SealCoordinate::Barrier { term, nonce } => {
                output.put_u8(BARRIER);
                output.put_u64(term);
                output.put_slice(&nonce);
            }
            SealCoordinate::Lineage => output.put_u8(LINEAGE),
        }
    }

    pub fn decode(expected_stream: [u8; 32], bytes: &[u8]) -> Result<(Self, &[u8])> {
        let invalid = || super::invalid("Invalid sealed log frame header");
        let rest = bytes.strip_prefix(VERSION).ok_or_else(invalid)?;
        let (stream, rest) = rest.split_first_chunk::<32>().ok_or_else(invalid)?;
        if *stream != expected_stream {
            return Err(super::invalid(
                "Sealed log frame names a different stream",
            ));
        }
        let (&kind, rest) = rest.split_first().ok_or_else(invalid)?;
        let (coordinate, payload) = match kind {
            SOURCE => {
                let (admission, payload) = rest.split_first_chunk::<16>().ok_or_else(invalid)?;
                (
                    SealCoordinate::Source {
                        admission: *admission,
                    },
                    payload,
                )
            }
            REPLICA => {
                let (term, rest) = rest.split_first_chunk::<8>().ok_or_else(invalid)?;
                let (sequence, payload) = rest.split_first_chunk::<8>().ok_or_else(invalid)?;
                (
                    SealCoordinate::Replica {
                        term: u64::from_be_bytes(*term),
                        sequence: u64::from_be_bytes(*sequence),
                    },
                    payload,
                )
            }
            BARRIER => {
                let (term, rest) = rest.split_first_chunk::<8>().ok_or_else(invalid)?;
                let (nonce, payload) = rest.split_first_chunk::<16>().ok_or_else(invalid)?;
                (
                    SealCoordinate::Barrier {
                        term: u64::from_be_bytes(*term),
                        nonce: *nonce,
                    },
                    payload,
                )
            }
            LINEAGE => (SealCoordinate::Lineage, rest),
            _ => return Err(invalid()),
        };
        if payload.is_empty() {
            return Err(invalid());
        }
        Ok((
            Self {
                stream: *stream,
                coordinate,
            },
            payload,
        ))
    }

    pub fn authenticated_payload(self, plaintext: &[u8]) -> Result<&[u8]> {
        let (authenticated, payload) = Self::decode(self.stream, plaintext)?;
        if authenticated != self {
            return Err(super::invalid(
                "Sealed log coordinate differs from its authenticated value",
            ));
        }
        Ok(payload)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encoded(header: SealHeader) -> Vec<u8> {
        let mut bytes = Vec::new();
        header.encode(&mut bytes);
        bytes.extend_from_slice(b"payload");
        bytes
    }

    #[test]
    fn sealing_selector_binds_the_original_stream_and_role() {
        let claim = SealHeader {
            stream: [1; 32],
            coordinate: SealCoordinate::Replica {
                term: 2,
                sequence: 0,
            },
        };
        let barrier = SealHeader {
            coordinate: SealCoordinate::Barrier {
                term: 2,
                nonce: [3; 16],
            },
            ..claim
        };
        let claim_bytes = encoded(claim);
        assert_eq!(
            SealHeader::decode(claim.stream, &claim_bytes).unwrap(),
            (claim, b"payload".as_slice())
        );
        assert!(SealHeader::decode([4; 32], &claim_bytes).is_err());
        assert!(barrier.authenticated_payload(&claim_bytes).is_err());
        assert_eq!(
            barrier.authenticated_payload(&encoded(barrier)).unwrap(),
            b"payload"
        );
    }

    #[test]
    fn sealing_selector_binds_a_preassigned_source_admission() {
        let source = SealHeader {
            stream: [1; 32],
            coordinate: SealCoordinate::Source { admission: [3; 16] },
        };
        let other = SealHeader {
            coordinate: SealCoordinate::Source { admission: [4; 16] },
            ..source
        };
        assert!(other.authenticated_payload(&encoded(source)).is_err());
        let encoded = encoded(source);
        let selector_len = encoded.len() - b"payload".len();
        for truncated in 0..=selector_len {
            assert!(SealHeader::decode(source.stream, &encoded[..truncated]).is_err());
        }
    }
}
