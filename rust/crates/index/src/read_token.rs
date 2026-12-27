//! What a read token may carry: its purposes, the limits of their payloads and the refusal of each.
//!
//! `rtdb-read-token` seals and opens them.

use sha2::{Digest, Sha256};

use rtdb_value::{codec::{image, read_image}, error::{Anomaly, IncorrectKind, Kind, Result}};

#[path = "read_token_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_token_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;

const LOCATOR_BYTES: usize = read_token_step::locator_width(16, 32);
/// Fixed derived-mode `Record` overhead: 5-byte magic + format + mode + 16-byte SIV tag.
const RECORD_DERIVED_OVERHEAD: usize = read_token_step::record_overhead(5, 16);
/// What the seal and the place of a token add to its payload. `rtdb-read-token` holds its envelope to this width.
pub const TOKEN_OVERHEAD: usize = read_token_step::token_overhead(LOCATOR_BYTES, RECORD_DERIVED_OVERHEAD);

/// Byte budget for a typed read request or the sealed answer recipes replayed by a Submit.
pub const READ_ENVELOPE_BYTES: usize = 4 * 1024 * 1024;

pub trait TokenPayload {
    const PURPOSE: &'static str;
    const MAX_BYTES: usize;
    /// The largest token including its wire envelope.
    const MAX_SEALED_BYTES: usize = read_token_step::sealed_limit(Self::MAX_BYTES, TOKEN_OVERHEAD);

    fn invalid() -> Anomaly;

    /// Whether a payload of `bytes` is one that this purpose may carry.
    fn fits(bytes: usize) -> bool { read_token_step::payload_fits(bytes, Self::MAX_BYTES) }
}

/// Distinct envelope purpose for typed derived-index read evidence.
pub struct DerivedReadToken;

impl TokenPayload for DerivedReadToken {
    const PURPOSE: &'static str = "rtdb.read/derived-witness/v1";
    const MAX_BYTES: usize = read_token_step::witness_limit();

    fn invalid() -> Anomaly {
        let kind = Kind::Incorrect(IncorrectKind::InvalidReadWitness);
        Anomaly::from_code(kind.code(), "The derived read witness is invalid or its cut is no longer retained")
    }
}

/// Distinct envelope purpose for the content address of a typed answer's held ranges.
pub struct AnswerReadToken;

impl TokenPayload for AnswerReadToken {
    const PURPOSE: &'static str = "rtdb.read/answer-handle/v1";
    const MAX_BYTES: usize = AnswerHandle::WIDTH;

    fn invalid() -> Anomaly { DerivedReadToken::invalid() }
}

/// Opaque caller-carried replay operands, separate from the held observation address.
pub struct AnswerRecipeToken;

impl TokenPayload for AnswerRecipeToken {
    const PURPOSE: &'static str = "rtdb.read/answer-recipe/v1";
    const MAX_BYTES: usize = READ_ENVELOPE_BYTES - TOKEN_OVERHEAD;

    fn invalid() -> Anomaly { AnswerReadToken::invalid() }
}

/// Content address of an answer observation within its retained cut.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct AnswerHandle {
    pub position: u64,
    pub digest: [u8; 32],
}

impl AnswerHandle {
    pub const WIDTH: usize = 8 + 32;

    pub fn from_body(position: u64, body: &[u8]) -> Self {
        Self { position, digest: Sha256::new_with_prefix(b"rtdb.read/held-answer/v1\0").chain_update(body).finalize().into() }
    }

    pub fn to_bytes(self) -> Vec<u8> {
        let Self { position, digest } = self;
        image(&stored::Handle { position, digest })
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        if !read_token_step::handle_width(bytes.len(), Self::WIDTH) {
            return Err(AnswerReadToken::invalid());
        }
        let stored::Handle { position, digest } = read_image(bytes).map_err(|_| AnswerReadToken::invalid())?;
        Ok(Self { position, digest })
    }
}

/// An opaque work position for a typed section scan.
pub struct SectionCursorToken;

impl TokenPayload for SectionCursorToken {
    const PURPOSE: &'static str = "rtdb.read/section-cursor/v1";
    const MAX_BYTES: usize = read_token_step::cursor_limit();

    fn invalid() -> Anomaly {
        let kind = Kind::Incorrect(IncorrectKind::InvalidPredicate);
        Anomaly::from_code(kind.code(), "The section cursor does not match the retained read")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_answer_handle_is_its_position_and_its_digest_and_nothing_else() {
        let handle = AnswerHandle { position: 0x0102_0304_0506_0708, digest: [9; 32] };
        let bytes = handle.to_bytes();
        assert_eq!(bytes, [&[1, 2, 3, 4, 5, 6, 7, 8][..], &[9; 32]].concat());
        assert_eq!(bytes.len(), AnswerHandle::WIDTH);
        assert_eq!(AnswerHandle::from_bytes(&bytes).unwrap(), handle);
        for other in [&bytes[1..], &bytes[..39], &[&bytes[..], &[0]].concat()] {
            assert_eq!(AnswerHandle::from_bytes(other).unwrap_err().code, AnswerReadToken::invalid().code);
        }
    }
}
