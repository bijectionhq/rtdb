//! The `units` and `expires` entries a row write posts, and the `expires` entries a sweep takes away.
//!
//! `verification/verus/change_reach` mounts this file with the ranges that seek the entries ([`super::reach`]).
//! `RTDB.Read.IndexPostings` joins them over a history: an entry stays while a visible version needs it.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::index_key::ordered_bytes;
use rtdb_storage_encoding::signed_word::ordered_instant;

use super::posting::Entry;
use rtdb_storage_encoding::key_span::unit_entry;

#[cfg(all(verus_keep_ghost, typed_area))]
use {
    rtdb_storage_encoding::index_key::ordered_spec,
    rtdb_value::big_endian,
    rtdb_storage_encoding::signed_word::signed_spec,
};
#[cfg(all(verus_keep_ghost, typed_area))]
use vstd::{prelude::*, std_specs::iter::IteratorSpec};

#[cfg(all(verus_keep_ghost, typed_area))]
verus! {
pub open spec fn units_spec(digest: Seq<u8>, key: Seq<u8>) -> Seq<u8> { digest + key }

pub open spec fn expires_spec(place: Seq<u8>, at: i64, id: Seq<u8>) -> Seq<u8> {
    ordered_spec(place) + big_endian::bytes(signed_spec(at)) + id
}

/// The entry puts `key` of `index`, naming the row at storage key `row`.
pub open spec fn posts<Table>(entry: Entry<Table>, index: Table, key: Seq<u8>, row: Seq<u8>) -> bool {
    match entry {
        Entry::Put { index: at, key: posted, row: named, place: _ } => at == index && posted@ == key && named@ == row,
        _ => false,
    }
}

pub open spec fn erases<Table>(entry: Entry<Table>, index: Table, key: Seq<u8>) -> bool {
    match entry {
        Entry::Erase { index: at, key: erased, place: _ } => at == index && erased@ == key,
        _ => false,
    }
}

pub open spec fn expired(expires: Option<i64>, now: i64) -> bool {
    match expires { Some(end) => end <= now, None => false }
}
}

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out@ == bytes@))]
fn owned(bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(bytes.len());
    out.extend_from_slice(bytes);
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! { assert(out@ =~= bytes@); }
    out
}

/// The `expires` entry of the row `id` at `place` expiring at `expires`.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out@ == expires_spec(place@, expires, id@)))]
pub fn expires_key(place: &[u8], expires: i64, id: &[u8]) -> Vec<u8> {
    let mut entry = Vec::with_capacity(place.len().saturating_add(10).saturating_add(id.len()));
    ordered_bytes(place, &mut entry);
    entry.extend_from_slice(&ordered_instant(expires));
    entry.extend_from_slice(id);
    entry
}

/// One entry for each unit of a row write, in order: posted by a put or a delete, and erased where the units are.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures
    out@.len() == units@.len(),
    forall|u: int| 0 <= u < units@.len() ==> if erased {
        erases(#[trigger] out@[u], units@[u].0, units_spec(units@[u].1@, key@))
    } else {
        posts(out@[u], units@[u].0, units_spec(units@[u].1@, key@), key@)
    },
))]
pub fn unit_postings<Table>(units: Vec<(Table, [u8; 32])>, place: &[u8], key: &[u8], erased: bool) -> Vec<Entry<Table>> {
    let mut entries = Vec::with_capacity(units.len().saturating_add(1));
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof_decl! {
        let ghost all = units@;
    }
    let mut pending = units.into_iter();
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! { assert(all.skip(0) =~= all); }
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(invariant
        all == units@,
        entries@.len() <= all.len(),
        IteratorSpec::remaining(&pending) == all.skip(entries@.len() as int),
        IteratorSpec::obeys_prophetic_iter_laws(&pending),
        IteratorSpec::decrease(&pending) is Some,
        forall|u: int| 0 <= u < entries@.len() ==> if erased {
            erases(#[trigger] entries@[u], all[u].0, units_spec(all[u].1@, key@))
        } else {
            posts(entries@[u], all[u].0, units_spec(all[u].1@, key@), key@)
        },
        decreases IteratorSpec::decrease(&pending)->Some_0,
    ))]
    loop {
        let Some((index, digest)) = pending.next() else {
            #[cfg(all(verus_keep_ghost, typed_area))]
            proof! {
                assert(all.skip(entries@.len() as int).len() == 0);
                assert(entries@.len() == all.len());
            }
            return entries;
        };
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! { assert((index, digest) == all[entries@.len() as int]); }
        let entry = unit_entry(&digest, key);
        entries.push(if erased { Entry::Erase { index, key: entry, place: owned(place) } }
            else { Entry::Put { index, key: entry, row: owned(key), place: owned(place) } });
    }
}

/// What a put posts beside its place and its change: an entry for each unit, then one for its expiry.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures
    out@.len() == units@.len() + if expires is Some { 1nat } else { 0nat },
    forall|u: int| 0 <= u < units@.len()
        ==> posts(#[trigger] out@[u], units@[u].0, units_spec(units@[u].1@, key@), key@),
    expires matches Some((index, at)) ==> posts(out@[units@.len() as int], index, expires_spec(place@, at, id@), key@),
))]
pub fn put_postings<Table>(
    units: Vec<(Table, [u8; 32])>, expires: Option<(Table, i64)>, place: &[u8], id: &[u8], key: &[u8],
) -> Vec<Entry<Table>> {
    let mut entries = unit_postings(units, place, key, false);
    if let Some((index, at)) = expires {
        entries.push(Entry::Put { index, key: expires_key(place, at, id), row: owned(key), place: owned(place) });
    }
    entries
}

/// Whether a sweep at `now` removes a row: it has visible versions and each has expired.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures
    out == (versions@.len() > 0 && forall|v: int| 0 <= v < versions@.len() ==> expired(#[trigger] versions@[v], now)),
))]
pub fn swept(versions: &[Option<i64>], now: i64) -> bool {
    let mut index: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(
        invariant
            index <= versions@.len(),
            forall|v: int| 0 <= v < index ==> expired(#[trigger] versions@[v], now),
        decreases versions@.len() - index,
    ))]
    while index < versions.len() {
        let gone = match versions[index] { Some(end) => end <= now, None => false };
        if !gone { return false; }
        index += 1;
    }
    versions.len() > 0
}

/// Whether a sweep may end the `expires` entry at `expires` of a row whose versions `visible` it leaves: none of them
/// expires then.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures
    out == forall|v: int| 0 <= v < visible@.len() ==> #[trigger] visible@[v] != Some(expires),
))]
pub fn unneeded(expires: i64, visible: &[Option<i64>]) -> bool {
    let mut index: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(
        invariant
            index <= visible@.len(),
            forall|v: int| 0 <= v < index ==> #[trigger] visible@[v] != Some(expires),
        decreases visible@.len() - index,
    ))]
    while index < visible.len() {
        let needs = match visible[index] { Some(end) => end == expires, None => false };
        if needs { return false; }
        index += 1;
    }
    true
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn expiry_keys_keep_the_ordered_place_followed_by_the_exact_stamp_and_opaque_id() {
        use rtdb_storage_encoding::index_key::ordered_component;

        let id = [0xff; 257];
        for place in [b"".as_slice(), b"prefix", b"p\0x\0"] {
            for at in [i64::MIN, -1, 0, i64::MAX] {
                let mut expected = ordered_component(place);
                expected.extend_from_slice(&ordered_instant(at));
                expected.extend_from_slice(&id);
                assert_eq!(expires_key(place, at, &id), expected);
            }
        }
    }

    #[test]
    fn a_sweep_keeps_the_entry_of_a_version_it_leaves() {
        assert!(swept(&[Some(3), Some(4)], 4));
        assert!(!swept(&[Some(3), Some(5)], 4));
        assert!(!swept(&[Some(3), None], 4));
        assert!(!swept(&[], 4));
        assert!(unneeded(3, &[Some(5), None]));
        assert!(!unneeded(5, &[Some(5), None]));
        assert!(unneeded(3, &[]));
    }
}
