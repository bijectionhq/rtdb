//! RFC 8410 short-form DER headers and fixed-width COSE signatures.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn sequence_header(len: u8) -> Seq<u8> { seq![0x30u8, len] }
pub open spec fn octet_header(len: u8) -> Seq<u8> { seq![0x04u8, len] }
pub open spec fn version() -> Seq<u8> { seq![0x02u8, 1u8, 0u8] }
pub open spec fn oid() -> Seq<u8> { seq![6u8, 3u8, 0x2bu8, 0x65u8, 0x70u8] }
pub open spec fn algorithm() -> Seq<u8> { sequence_header(5) + oid() }
pub open spec fn private_field() -> Seq<u8> { octet_header(34) + octet_header(32) }
pub open spec fn prefix() -> Seq<u8> {
    sequence_header(46) + version() + algorithm() + private_field()
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires len < 128,
    ensures out@ =~= sequence_header(len),
))]
pub(crate) fn sequence(len: u8) -> [u8; 2] {
    [0x30, len]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires len < 128,
    ensures out@ =~= octet_header(len),
))]
pub(crate) fn octets(len: u8) -> [u8; 2] {
    [0x04, len]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ =~= version(),
))]
pub(crate) fn version_zero() -> [u8; 3] {
    [0x02, 0x01, 0x00]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ =~= oid(),
))]
pub(crate) fn ed25519_oid() -> [u8; 5] {
    [0x06, 0x03, 0x2b, 0x65, 0x70]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ =~= algorithm(),
))]
pub(crate) fn algorithm_identifier() -> [u8; 7] {
    let header = sequence(5);
    let id = ed25519_oid();
    [header[0], header[1], id[0], id[1], id[2], id[3], id[4]]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ =~= private_field(),
))]
pub(crate) fn seed_headers() -> [u8; 4] {
    let outer = octets(34);
    let inner = octets(32);
    [outer[0], outer[1], inner[0], inner[1]]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ =~= prefix(),
))]
pub(crate) fn pkcs8_prefix() -> [u8; 16] {
    let header = sequence(46);
    let v = version_zero();
    let alg = algorithm_identifier();
    let seed = seed_headers();
    [
        header[0], header[1], v[0], v[1], v[2],
        alg[0], alg[1], alg[2], alg[3], alg[4], alg[5], alg[6],
        seed[0], seed[1], seed[2], seed[3],
    ]
}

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
