//! The one form in which a read guard leaves RTDB.
//!
//! A guarded read answers with a token, and the caller passes the same bytes back in a Submit. The premises inside, their
//! index sections and their summaries are RTDB's alone, so a caller neither decodes a token nor builds one.

#[path = "guard_token_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod guard_token_step;

use rtdb_value::error::Result;

use rtdb_storage_encoding::read_token::{AnswerReadToken, DerivedReadToken, TokenPayload};

/// A sealed read premise under the version of its form.
///
/// The version stands in the clear, so a token of another form is refused before any key is read. It is no authority: the
/// sealed bytes bind their own purpose and database, and an altered version is refused like an altered token.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GuardToken {
    version: u32,
    bytes: Vec<u8>,
}

impl GuardToken {
    /// The only version that this build issues or opens.
    pub const VERSION: u32 = 1;

    /// Includes the wire version as well as the sealed answer.
    pub const MAX_ANSWER_BYTES: usize = size_of::<u32>() + AnswerReadToken::MAX_SEALED_BYTES;
    /// Largest versioned guard the engine can issue.
    pub const MAX_BYTES: usize = {
        let derived = size_of::<u32>() + DerivedReadToken::MAX_SEALED_BYTES;
        if derived > Self::MAX_ANSWER_BYTES { derived } else { Self::MAX_ANSWER_BYTES }
    };

    /// Wraps a premise that a token sealer sealed.
    pub fn sealed(bytes: Vec<u8>) -> Self { Self { version: Self::VERSION, bytes } }

    /// The bytes that the caller holds: the version, big-endian, then the sealed premise.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(guard_token_step::token_len(self.bytes.len()));
        out.extend_from_slice(&self.version.to_be_bytes());
        out.extend_from_slice(&self.bytes);
        out
    }

    /// The sealed premise of a token that a caller returned. It is still to be authenticated by the sealer that opens it.
    pub fn open(token: &[u8]) -> Result<&[u8]> {
        match token.split_first_chunk() {
            Some((version, sealed)) if guard_token_step::opens(u32::from_be_bytes(*version), Self::VERSION) => Ok(sealed),
            _ => Err(DerivedReadToken::invalid()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_guard_token_opens_only_under_the_version_that_issued_it() {
        let token = GuardToken::sealed(vec![7, 8, 9]).encode();
        assert_eq!(GuardToken::open(&token).unwrap(), [7, 8, 9]);
        let later = GuardToken { version: GuardToken::VERSION + 1, bytes: vec![7, 8, 9] }.encode();
        for refused in [later.as_slice(), &token[..3], &[]] {
            assert_eq!(GuardToken::open(refused).unwrap_err().code, DerivedReadToken::invalid().code);
        }
    }
}
