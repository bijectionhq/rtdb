//! Pool signer admission, attestation lifetime and canonical statement framing.
use crate::{SignatureAlgorithm, cbor::{Reader, Writer}};
#[cfg(verus_keep_ghost)]
use {crate::cbor::{Kind, begun, begun_whole, carried, head, part, whole}, vstd::prelude::*};

#[cfg_attr(verus_keep_ghost, verus_verify)]
const ATTESTATION_MICROS: i64 = 30_000_000;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (version != 0 && algorithm is Ed25519),
))]
pub(crate) fn valid_slot(version: u64, algorithm: SignatureAlgorithm) -> bool {
    version > 0 && matches!(algorithm, SignatureAlgorithm::Ed25519)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (activation == version && now < expires_at),
))]
pub(crate) fn current(activation: u64, version: u64, now: i64, expires_at: i64) -> bool {
    activation == version && now < expires_at
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is None) <==> now as int + 30_000_000 > i64::MAX,
    out matches Some(end) ==> end as int == now as int + 30_000_000,
))]
pub(crate) fn expiry(now: i64) -> Option<i64> {
    now.checked_add(ATTESTATION_MICROS)
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn form(activation: u64, expires_at: i64, statement: Seq<u8>) -> Seq<u8> {
    head(Kind::List, 3) + head(Kind::Unsigned, activation) + whole(expires_at) + part(Kind::Bytes, statement)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == form(activation, expires_at, statement@)))]
pub(crate) fn encode(activation: u64, expires_at: i64, statement: &[u8]) -> Vec<u8> {
    let mut buffer = Writer::new();
    buffer.array(3);
    buffer.u64(activation);
    buffer.i64(expires_at);
    buffer.bytes(statement);
    let bytes = buffer.finish();
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= form(activation, expires_at, statement@)); }
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some((activation, expires_at, statement)) ==>
        bytes@ == form(activation, expires_at, statement@) && statement@.len() <= limit,
))]
pub(crate) fn decode(bytes: &[u8], limit: usize) -> Option<(u64, i64, &[u8])> {
    let mut input = Reader::new(bytes);
    if input.array()? != 3 { return None; }
    let activation = input.u64()?;
    let expires_at = input.i64()?;
    let statement = input.bytes()?;
    if statement.len() > limit || !input.finished() { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(input.rest() =~= Seq::empty());
        let tail = carried(Kind::Bytes, statement@, Seq::empty());
        assert(bytes@ == begun(Kind::List, 3, begun(Kind::Unsigned, activation, begun_whole(expires_at, tail))));
        assert(bytes@ =~= form(activation, expires_at, statement@));
    }
    Some((activation, expires_at, statement))
}

#[cfg(test)]
mod tests {
    use super::{SignatureAlgorithm, current, decode, encode, expiry, valid_slot};

    #[test]
    fn only_a_nonzero_ed25519_slot_is_valid() {
        assert!(valid_slot(1, SignatureAlgorithm::Ed25519));
        assert!(!valid_slot(0, SignatureAlgorithm::Ed25519));
        assert!(!valid_slot(1, SignatureAlgorithm::EcdsaP256Sha256));
    }

    #[test]
    fn activation_must_match_before_the_exclusive_deadline() {
        assert!(current(1, 1, -2, -1));
        assert!(!current(2, 1, -2, -1));
        assert!(!current(1, 1, -1, -1));
        assert_eq!(expiry(i64::MAX - 30_000_000), Some(i64::MAX));
        assert_eq!(expiry(i64::MAX - 29_999_999), None);
    }

    #[test]
    fn a_statement_at_the_limit_must_still_end_the_triple() {
        let bytes = [0x83, 0x18, 24, 0x20, 0x42, 7, 8];
        assert_eq!(encode(24, -1, &[7, 8]), bytes);
        assert_eq!(decode(&bytes, 2), Some((24, -1, [7, 8].as_slice())));
        assert_eq!(decode(&bytes, 1), None);
        assert_eq!(decode(&[0x83, 1, 0, 0x40, 0], 0), None);
        assert_eq!(decode(&[0x82, 1, 0, 0x40], 0), None);
    }
}
