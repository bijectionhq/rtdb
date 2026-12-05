use {rtdb_value::error::Result, crate::term::Term};

use super::seal_header::SealCoordinate;
use crate::RTDB_EXTENSION_LOG_HEADER;

const PREFIX: [u8; 3] = [RTDB_EXTENSION_LOG_HEADER, 0, 2];
const TERM_LENGTH: usize = size_of::<i64>();
const NONCE_LENGTH: usize = 16;
const ENCODED_LEN: usize = PREFIX.len() + TERM_LENGTH + NONCE_LENGTH;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Barrier {
    term: Term,
    nonce: [u8; NONCE_LENGTH],
}

impl Barrier {
    pub fn new(term: Term, nonce: [u8; NONCE_LENGTH]) -> Result<Self> {
        if term.0 < 0 {
            return Err(super::invalid("Kafka barrier has a negative term"));
        }
        Ok(Self { term, nonce })
    }

    pub fn term(self) -> Term {
        self.term
    }

    pub fn nonce(self) -> [u8; NONCE_LENGTH] {
        self.nonce
    }

    pub fn matches_selector(self, selector: SealCoordinate) -> bool {
        matches!(selector, SealCoordinate::Barrier { term, nonce }
            if u64::try_from(self.term.0) == Ok(term) && self.nonce == nonce)
    }

    pub fn encode(self) -> [u8; ENCODED_LEN] {
        let mut bytes = [0; ENCODED_LEN];
        bytes[..PREFIX.len()].copy_from_slice(&PREFIX);
        bytes[PREFIX.len()..PREFIX.len() + TERM_LENGTH].copy_from_slice(&self.term.0.to_be_bytes());
        bytes[PREFIX.len() + TERM_LENGTH..].copy_from_slice(&self.nonce);
        bytes
    }

    pub fn decode(bytes: &[u8]) -> Result<Option<Self>> {
        let Some(body) = bytes.strip_prefix(&PREFIX) else {
            return Ok(None);
        };
        let (term, nonce) = body
            .split_first_chunk::<TERM_LENGTH>()
            .ok_or_else(|| super::invalid("Kafka barrier has no complete term"))?;
        let nonce = nonce
            .try_into()
            .map_err(|_| super::invalid("Kafka barrier has an invalid nonce width"))?;
        Self::new(Term(i64::from_be_bytes(*term)), nonce).map(Some)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn envelope_kafka_barrier_has_a_distinct_frame_and_exact_identity() {
        let barrier = Barrier::new(Term(7), [0x51; NONCE_LENGTH]).unwrap();
        let bytes = barrier.encode();
        assert_eq!(Barrier::decode(&bytes).unwrap(), Some(barrier));
        assert!(super::super::ReplicaEnvelope::decode(&bytes).is_err());
        assert_eq!(Barrier::decode(b"unrelated payload").unwrap(), None);
        for end in PREFIX.len()..ENCODED_LEN {
            assert!(Barrier::decode(&bytes[..end]).is_err());
        }
        assert!(Barrier::new(Term(-1), [0; NONCE_LENGTH]).is_err());
        let mut extended = bytes.to_vec();
        extended.push(0);
        assert!(Barrier::decode(&extended).is_err());
    }
}
