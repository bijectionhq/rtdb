//! Pool signer admission, attestation lifetime and canonical statement framing.
//!
//! `verification/verus/pool_attestation` mounts this file and `rust/crates/crypto` verifies it in place.
use crate::{SignatureAlgorithm, cbor::{Reader, Writer}};
#[cfg(verus_keep_ghost)]
use {crate::cbor::{Kind, begun, begun_whole, carried, one_head, one_part, one_whole}, vstd::prelude::*};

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
pub(crate) open spec fn last(statement: Seq<u8>) -> Seq<u8> {
    carried(Kind::Bytes, statement, Seq::empty())
}

pub(crate) open spec fn fields(activation: u64, expires_at: i64, statement: Seq<u8>) -> Seq<u8> {
    begun(Kind::Unsigned, activation, begun_whole(expires_at, last(statement)))
}

pub(crate) open spec fn form(activation: u64, expires_at: i64, statement: Seq<u8>) -> Seq<u8> {
    begun(Kind::List, 3, fields(activation, expires_at, statement))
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
    out matches Some(statement) ==> old(input).rest() == last(statement@) && statement@.len() <= limit,
    forall|s: Seq<u8>| s.len() <= limit && old(input).rest() == #[trigger] last(s)
        ==> (out matches Some(statement) && statement@ == s),
))]
fn read_statement<'a>(input: &mut Reader<'a>, limit: usize) -> Option<&'a [u8]> {
    let item = input.bytes();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|s: Seq<u8>| s.len() <= limit && old(input).rest() == #[trigger] last(s)
            implies (item matches Some(statement) && statement@ == s && input.rest() == Seq::<u8>::empty()) by {
            assert(old(input).rest() == carried(Kind::Bytes, s, Seq::empty()));
            if let Some(value) = item {
                assert(value.len() == value@.len());
                one_part(Kind::Bytes, value@, input.rest(), s, Seq::empty());
            }
        }
    }
    let statement = item?;
    if statement.len() > limit || !input.finished() { return None; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(input.rest() =~= Seq::empty()); }
    Some(statement)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some((activation, expires_at, statement)) ==>
        bytes@ == form(activation, expires_at, statement@) && statement@.len() <= limit,
    forall|a: u64, e: i64, s: Seq<u8>| s.len() <= limit && bytes@ == #[trigger] form(a, e, s)
        ==> (out matches Some((activation, expires_at, statement)) &&
            activation == a && expires_at == e && statement@ == s),
))]
pub(crate) fn decode(bytes: &[u8], limit: usize) -> Option<(u64, i64, &[u8])> {
    let mut input = Reader::new(bytes);
    let count = input.array();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|a: u64, e: i64, s: Seq<u8>| bytes@ == #[trigger] form(a, e, s)
            implies count == Some(3u64) && input.rest() == fields(a, e, s) by {
            assert(fields(a, e, s).len() >= 3);
            if let Some(n) = count {
                one_head(Kind::List, n, input.rest(), 3, fields(a, e, s));
            } else {
                assert(bytes@ == begun(Kind::List, 3, fields(a, e, s)));
            }
        }
    }
    if count? != 3 { return None; }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost after_array = input.rest(); }
    let activation = input.u64();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|a: u64, e: i64, s: Seq<u8>| bytes@ == #[trigger] form(a, e, s)
            implies activation == Some(a) && input.rest() == begun_whole(e, last(s)) by {
            assert(after_array == fields(a, e, s));
            assert(after_array == begun(Kind::Unsigned, a, begun_whole(e, last(s))));
            if let Some(n) = activation {
                assert(after_array == begun(Kind::Unsigned, n, input.rest()));
                one_head(Kind::Unsigned, n, input.rest(), a, begun_whole(e, last(s)));
            } else {
                assert(after_array != begun(Kind::Unsigned, a as u64, begun_whole(e, last(s))));
            }
        }
    }
    let activation = activation?;
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost after_activation = input.rest(); }
    let expires_at = input.i64();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|a: u64, e: i64, s: Seq<u8>| bytes@ == #[trigger] form(a, e, s)
            implies expires_at == Some(e) && input.rest() == last(s) by {
            assert(after_activation == begun_whole(e, last(s)));
            if let Some(n) = expires_at {
                assert(after_activation == begun_whole(n, input.rest()));
                one_whole(n, input.rest(), e, last(s));
            } else {
                assert(after_activation != begun_whole(e as i64, last(s)));
            }
        }
    }
    let expires_at = expires_at?;
    let statement = read_statement(&mut input, limit);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|a: u64, e: i64, s: Seq<u8>| s.len() <= limit && bytes@ == #[trigger] form(a, e, s)
            implies (statement matches Some(value) && value@ == s) by {
            assert(last(s) == begun(Kind::Bytes, s.len() as u64, s + Seq::empty()));
        }
    }
    let statement = statement?;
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

    #[test]
    fn canonical_frames_round_trip_at_the_exact_limit() {
        for (activation, deadline) in [(0, i64::MIN), (23, -1), (24, 0), (u64::MAX, i64::MAX)] {
            for size in [0, 23, 24, 255, 256] {
                let statement = vec![0x80; size];
                let frame = encode(activation, deadline, &statement);
                assert_eq!(decode(&frame, size), Some((activation, deadline, statement.as_slice())));
                assert_eq!(decode(&frame, size + 1), Some((activation, deadline, statement.as_slice())));
            }
        }
    }
}
