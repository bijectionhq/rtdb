//! An explicit TLS identity must spell the admitted host, ignoring only ASCII case.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn folded(byte: u8) -> int {
    if 65 <= byte <= 90 { byte + 32 } else { byte as int }
}

pub(super) open spec fn same_host(name: Seq<u8>, host: Seq<u8>) -> bool {
    name.len() == host.len()
    && (forall|i: int| 0 <= i < name.len() ==> folded(#[trigger] name[i]) == folded(host[i]))
}

pub(super) open spec fn admitted(name: Option<Seq<u8>>, host: Seq<u8>) -> bool {
    match name {
        None => true,
        Some(bytes) => same_host(bytes, host),
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == folded(byte)))]
fn host_byte(byte: u8) -> u8 {
    if byte >= b'A' && byte <= b'Z' { byte + 32 } else { byte }
}

#[allow(clippy::indexing_slicing, reason = "The loop guard bounds both equal-length slices.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires name@.len() == host@.len(),
    ensures out <==> same_host(name@, host@),
))]
fn equal_host_bytes(name: &[u8], host: &[u8]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            name@.len() == host@.len(),
            at <= name@.len(),
            forall|i: int| 0 <= i < at ==> folded(#[trigger] name@[i]) == folded(host@[i]),
        decreases name@.len() - at,
    ))]
    while at < name.len() {
        if host_byte(name[at]) != host_byte(host[at]) {
            return false;
        }
        at += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> admitted(match name {
        None => None,
        Some(bytes) => Some(bytes@),
    }, host@),
))]
pub(super) fn admits_server_name(name: Option<&[u8]>, host: &[u8]) -> bool {
    match name {
        None => true,
        Some(bytes) => bytes.len() == host.len() && equal_host_bytes(bytes, host),
    }
}
