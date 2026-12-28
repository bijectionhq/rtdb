//! Where a cut lies on the line of its log, and the twenty-four bytes of a basis: the database, then the version most
//! significant byte first.
//!
//! Versions of two logs have no order. `verification/verus/cut_line` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::big_endian;
use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn basis_spec(database: Seq<u8>, version: u64) -> Seq<u8> { database + big_endian::bytes(version) }

/// The order of two versions of one log.
pub open spec fn order_spec(one_log: bool, left: u64, right: u64) -> Option<Ordering> {
    if !one_log { None }
    else if left < right { Some(Ordering::Less) }
    else if left == right { Some(Ordering::Equal) }
    else { Some(Ordering::Greater) }
}

}

/// Whether two log identities are one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left@ == right@)))]
pub fn same_log(left: [u8; 32], right: [u8; 32]) -> bool {
    let same = left == right;
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(left@ =~= right@); } }
    same
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == order_spec(one_log, left, right)))]
pub fn order(one_log: bool, left: u64, right: u64) -> Option<Ordering> {
    if !one_log { return None; }
    if left < right { Some(Ordering::Less) }
    else if left == right { Some(Ordering::Equal) }
    else { Some(Ordering::Greater) }
}

/// The sixteen bytes of a database identity, or none for any other length.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (bytes@.len() == 16),
    out matches Some(database) ==> database@ == bytes@,
))]
pub fn database(bytes: &[u8]) -> Option<[u8; 16]> {
    if bytes.len() != 16 { return None; }
    let b = bytes;
    let out = [
        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15],
    ];
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= bytes@); }
    Some(out)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == basis_spec(database@, version)))]
pub fn encode(database: [u8; 16], version: u64) -> [u8; 24] {
    let d = database;
    let v = big_endian::encode(version);
    let out = [
        d[0], d[1], d[2], d[3], d[4], d[5], d[6], d[7],
        d[8], d[9], d[10], d[11], d[12], d[13], d[14], d[15],
        v[0], v[1], v[2], v[3], v[4], v[5], v[6], v[7],
    ];
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= basis_spec(database@, version)); }
    out
}

/// The basis whose bytes these are, or what `refuse` says of any other length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(refuse, ()),
    ensures
        (out is Ok) == (bytes@.len() == 24),
        out matches Ok(basis) ==> basis_spec(basis.0@, basis.1) == bytes@,
        out matches Err(refusal) ==> call_ensures(refuse, (), refusal),
))]
pub fn decode<E, F: FnOnce() -> E>(bytes: &[u8], refuse: F) -> Result<([u8; 16], u64), E> {
    if bytes.len() != 24 { return Err(refuse()); }
    let b = bytes;
    let database = [
        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15],
    ];
    let version = (b[16] as u64) << 56 | (b[17] as u64) << 48 | (b[18] as u64) << 40 | (b[19] as u64) << 32
        | (b[20] as u64) << 24 | (b[21] as u64) << 16 | (b[22] as u64) << 8 | b[23] as u64;
    #[cfg(verus_keep_ghost)]
    proof! {
        big_endian::bytes_value(bytes@.skip(16));
        assert(bytes@.skip(16).take(8) =~= bytes@.skip(16));
        assert(database@ =~= bytes@.take(16));
        assert(bytes@.take(16) + bytes@.skip(16) =~= bytes@);
    }
    Ok((database, version))
}
