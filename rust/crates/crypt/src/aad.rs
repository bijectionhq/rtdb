#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const HEADER: &'static [u8; 6] = b"RTDBE\x01";

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const SERVICE_HEADER: &'static [u8; 6] = b"RTDBE\x02";

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn big_endian(word: u64) -> Seq<u8> {
        seq![
            (word >> 56u64) as u8, (word >> 48u64) as u8, (word >> 40u64) as u8, (word >> 32u64) as u8,
            (word >> 24u64) as u8, (word >> 16u64) as u8, (word >> 8u64) as u8, word as u8,
        ]
    }

    pub open spec fn associated_prefix(database: Seq<u8>, generation: u64) -> Seq<u8> {
        HEADER@ + database + big_endian(generation)
    }

    pub open spec fn service_associated_prefix(domain: Seq<u8>, generation: u64) -> Seq<u8> {
        SERVICE_HEADER@ + domain + big_endian(generation)
    }

    pub open spec fn journal_binding(database: Seq<u8>, generation: u64, lsn: u64) -> Seq<u8> {
        associated_prefix(database, generation) + seq![3u8] + big_endian(lsn)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == big_endian(word)))]
fn encode(word: u64) -> [u8; 8] {
    let bytes = [
        (word >> 56u64) as u8,
        (word >> 48u64) as u8,
        (word >> 40u64) as u8,
        (word >> 32u64) as u8,
        (word >> 24u64) as u8,
        (word >> 16u64) as u8,
        (word >> 8u64) as u8,
        word as u8,
    ];
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= big_endian(word)); };
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == associated_prefix(database@, generation),
))]
pub(super) fn prefix(database: &[u8; 16], generation: u64) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(47);
    bytes.extend_from_slice(HEADER);
    bytes.extend_from_slice(database);
    bytes.extend_from_slice(&encode(generation));
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == service_associated_prefix(domain@, generation),
))]
pub(super) fn service_prefix(domain: &[u8; 32], generation: u64) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(56);
    bytes.extend_from_slice(SERVICE_HEADER);
    bytes.extend_from_slice(domain);
    bytes.extend_from_slice(&encode(generation));
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(bytes)@ == old(bytes)@.push(3u8) + big_endian(lsn),
))]
pub(super) fn bind_journal(bytes: &mut Vec<u8>, lsn: u64) {
    bytes.push(3);
    bytes.extend_from_slice(&encode(lsn));
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(bytes)@ == old(bytes)@.push(domain) + big_endian(position),
))]
pub(super) fn bind_position(bytes: &mut Vec<u8>, domain: u8, position: u64) {
    bytes.push(domain);
    bytes.extend_from_slice(&encode(position));
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(bytes)@ == old(bytes)@.push(domain) + big_endian(first) + big_endian(second),
))]
pub(super) fn bind_coordinate(bytes: &mut Vec<u8>, domain: u8, first: u64, second: u64) {
    bind_position(bytes, domain, first);
    bytes.extend_from_slice(&encode(second));
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(bytes)@ == old(bytes)@.push(domain) + identity@,
))]
pub(super) fn bind_identity(bytes: &mut Vec<u8>, domain: u8, identity: &[u8]) {
    bytes.push(domain);
    bytes.extend_from_slice(identity);
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(bytes)@ == old(bytes)@.push(domain) + producer@ + big_endian(sequence),
))]
pub(super) fn bind_name(bytes: &mut Vec<u8>, domain: u8, producer: &[u8; 32], sequence: u64) {
    bind_identity(bytes, domain, producer);
    bytes.extend_from_slice(&encode(sequence));
}
