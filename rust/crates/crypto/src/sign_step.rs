//! Pure validation and algorithm-code rules for public keys and COSE envelopes.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub type KeyDigest = [u8; 32];

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum ConnectionProof {
    Anonymous,
    Keyed(KeyDigest),
}

#[allow(clippy::derivable_impls, reason = "Verus needs the postcondition that the default is Anonymous.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for ConnectionProof {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Anonymous))]
    fn default() -> Self { Self::Anonymous }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ConnectionProof {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match self {
        ConnectionProof::Anonymous => out is None,
        ConnectionProof::Keyed(digest) => out == Some(digest),
    }))]
    pub fn key(self) -> Option<KeyDigest> {
        match self {
            Self::Anonymous => None,
            Self::Keyed(digest) => Some(digest),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (self is Keyed)))]
    pub fn is_keyed(self) -> bool {
        matches!(self, Self::Keyed(_))
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MAX_RAW_KEY_BYTES: usize = 65;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const COSE_ES256: i32 = -7;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const COSE_EDDSA: i32 = -8;

/// Whether a raw public key fits within the maximum P-256 uncompressed point width.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> len <= 65))]
pub(crate) fn raw_key_fits(len: usize) -> bool {
    len <= MAX_RAW_KEY_BYTES
}

/// Maps the signature algorithm family to its COSE algorithm header identifier.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == COSE_ES256 <==> is_p256,
    out == COSE_EDDSA <==> !is_p256,
))]
pub(crate) fn cose_algorithm_code(is_p256: bool) -> i32 {
    if is_p256 { COSE_ES256 } else { COSE_EDDSA }
}

/// Whether an envelope length fits within `max_payload + max_overhead` (saturating at `usize::MAX`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (len as int <= max_payload as int + max_overhead as int),
))]
pub(crate) fn envelope_fits(len: usize, max_payload: usize, max_overhead: usize) -> bool {
    let limit = if max_payload <= usize::MAX - max_overhead {
        max_payload + max_overhead
    } else {
        usize::MAX
    };
    len <= limit
}

/// Whether an encoded payload fits within `max_payload`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> len <= max_payload))]
pub(crate) fn payload_fits(len: usize, max_payload: usize) -> bool {
    len <= max_payload
}

/// Whether an inline envelope carries a payload that fits within `max_payload` before detaching.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (payload_len matches Some(len) && len <= max_payload),
))]
pub(crate) fn detached_payload_fits(payload_len: Option<usize>, max_payload: usize) -> bool {
    match payload_len {
        Some(len) => len <= max_payload,
        None => false,
    }
}

/// Whether a DER-encoded ECDSA signature may be attached (only P-256 uses DER signatures).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> is_p256))]
pub(crate) fn der_signature_allowed(is_p256: bool) -> bool {
    is_p256
}

/// The fixed-width signature of a COSE envelope, if there are as many bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) <==> (bytes@.len() == 64),
        out matches Some(sig) ==> (forall|j: int| 0 <= j < 64 ==> #[trigger] sig@[j] == bytes@[j]),
))]
pub(crate) fn cose_signature(bytes: &[u8]) -> Option<[u8; 64]> {
    if bytes.len() != 64 { return None; }
    let mut signature = [0u8; 64];
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            bytes@.len() == 64,
            i <= 64,
            forall|j: int| 0 <= j < i ==> #[trigger] signature@[j] == bytes@[j],
        decreases 64 - i,
    ))]
    while i < 64 {
        signature[i] = bytes[i];
        i += 1;
    }
    Some(signature)
}

#[cfg(test)]
mod tests {
    use super::{ConnectionProof, cose_signature};

    #[test]
    fn the_default_connection_has_no_key() {
        let anonymous = ConnectionProof::default();
        assert_eq!(anonymous, ConnectionProof::Anonymous);
        assert!(!anonymous.is_keyed());
        assert_eq!(anonymous.key(), None);
    }

    #[test]
    fn a_zero_digest_still_identifies_a_keyed_connection() {
        for digest in [[0; 32], [7; 32]] {
            let keyed = ConnectionProof::Keyed(digest);
            assert!(keyed.is_keyed());
            assert_eq!(keyed.key(), Some(digest));
        }
    }

    #[test]
    fn a_cose_signature_has_both_halves() {
        assert_eq!(cose_signature(&[0; 63]), None);
        assert_eq!(cose_signature(&[7; 64]), Some([7; 64]));
        assert_eq!(cose_signature(&[0; 65]), None);
    }
}
