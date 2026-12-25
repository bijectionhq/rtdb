//! What a read token says in the clear before its seal: the database, the generation of the key and the purpose.
//!
//! A token has one database, one generation and one purpose, and whoever opens it asks for the database and the purpose.
//! The seal authenticates the same three, so a forger who changes them gains nothing. Here a token of another place is
//! turned away before a key is asked for.
//!
//! The Verus area is `token_place`.

#![allow(unexpected_cfgs)]

use rtdb_value::big_endian;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The bytes in front of the sealed record.
pub const PLACE_BYTES: usize = 16 + 8 + 32;

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes of a token. `purpose` is the digest of the purpose's name.
pub open spec fn token(database: Seq<u8>, generation: u64, purpose: Seq<u8>, record: Seq<u8>) -> Seq<u8> {
    database + (big_endian::bytes(generation) + (purpose + record))
}

/// Each part of a token is found again where a reader looks for it.
pub proof fn parts_stand(database: Seq<u8>, generation: u64, purpose: Seq<u8>, record: Seq<u8>)
    requires database.len() == 16, purpose.len() == 32
    ensures
        token(database, generation, purpose, record).len() >= 56,
        token(database, generation, purpose, record).take(16) == database,
        token(database, generation, purpose, record).skip(16).skip(8).take(32) == purpose,
{
    let whole = token(database, generation, purpose, record);
    assert(whole.take(16) =~= database);
    assert(whole.skip(16) =~= big_endian::bytes(generation) + (purpose + record));
    assert(whole.skip(16).skip(8) =~= purpose + record);
    assert(whole.skip(16).skip(8).take(32) =~= purpose);
}

} // verus!

/// What follows `head` in `bytes`, if they begin with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> bytes@.len() >= head@.len() && bytes@.take(head@.len() as int) == head@,
        out matches Some(rest) ==> rest@ == bytes@.skip(head@.len() as int) && bytes@ == head@ + rest@,
))]
#[allow(clippy::indexing_slicing, reason = "`at` stays below the length of `head`, which is not longer than `bytes`.")]
fn after<'a>(head: &[u8], bytes: &'a [u8]) -> Option<&'a [u8]> {
    if bytes.len() < head.len() { return None; }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= head@.len(), head@.len() <= bytes@.len(),
            forall|i: int| 0 <= i < at ==> bytes@[i] == head@[i],
        decreases head@.len() - at,
    ))]
    while at < head.len() {
        if bytes[at] != head[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(bytes@.take(head@.len() as int)[at as int] != head@[at as int]); }
            return None;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes@.take(head@.len() as int) =~= head@);
        assert(bytes@ =~= head@ + bytes@.skip(head@.len() as int));
    }
    Some(&bytes[head.len()..])
}

/// The token of `record`, which was sealed for this place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == token(database@, generation, purpose@, record@),
))]
pub fn written(database: &[u8; 16], generation: u64, purpose: &[u8; 32], record: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(PLACE_BYTES);
    bytes.extend_from_slice(database);
    bytes.extend_from_slice(&big_endian::encode(generation));
    bytes.extend_from_slice(purpose);
    bytes.extend_from_slice(record);
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= token(database@, generation, purpose@, record@)); }
    bytes
}

/// The generation and the record of a token of this database and purpose. Any other token has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some((generation, record)) ==> bytes@ == token(database@, generation, purpose@, record@),
        out is None ==> forall|generation: u64, record: Seq<u8>|
            bytes@ != #[trigger] token(database@, generation, purpose@, record),
))]
pub fn read<'a>(database: &[u8; 16], purpose: &[u8; 32], bytes: &'a [u8]) -> Option<(u64, &'a [u8])> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|generation: u64, record: Seq<u8>|
            bytes@ == #[trigger] token(database@, generation, purpose@, record) implies
                bytes@.len() >= 56 && bytes@.take(16) == database@ && bytes@.skip(16).skip(8).take(32) == purpose@ by {
            parts_stand(database@, generation, purpose@, record);
        }
    }
    let Some(fields) = after(database, bytes) else { return None; };
    let Some((generation, rest)) = big_endian::split(fields) else { return None; };
    let Some(record) = after(purpose, rest) else { return None; };
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= token(database@, generation, purpose@, record@)); }
    Some((generation, record))
}

/// Whether a page token may still be used `now`: only before the time that was sealed in it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (now < expires_at)))]
pub const fn lasts(now: i64, expires_at: i64) -> bool { now < expires_at }

/// Whether what was sealed for the reading identity `sealed_for` is asked by the same one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (sealed_for@ == reader@)))]
pub fn of_reader(sealed_for: &[u8; 16], reader: &[u8; 16]) -> bool {
    match after(sealed_for, reader) {
        Some(_rest) => {
            #[cfg(verus_keep_ghost)]
            proof! { assert(reader@.take(16) =~= reader@); }
            true
        }
        None => {
            #[cfg(verus_keep_ghost)]
            proof! { assert(reader@.take(16) =~= reader@); }
            false
        }
    }
}
