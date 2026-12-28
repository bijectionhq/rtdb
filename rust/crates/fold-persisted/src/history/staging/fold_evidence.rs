//! Copies above the database mark and the ordered issuer prefixes of a staged decision.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use {rtdb_scalar::lex, rtdb_value::record_field};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn above(mark: Option<u64>, at: u64) -> bool {
    match mark { None => true, Some(bound) => bound < at }
}

pub(super) open spec fn step_at(mark: Option<u64>, copies: Seq<u64>, i: int) -> bool {
    above(if i == 0 { mark } else { Some(copies[i - 1]) }, copies[i])
}

pub(super) open spec fn ordered(mark: Option<u64>, copies: Seq<u64>, end: int) -> bool {
    forall|i: int| 0 <= i < end ==> #[trigger] step_at(mark, copies, i)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == above(mark, at)))]
pub(super) fn separate(mark: Option<u64>, at: u64) -> bool {
    match mark { None => true, Some(bound) => at > bound }
}

#[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ordered(mark, copies@, copies@.len() as int),
))]
pub(super) fn canonical(mark: Option<u64>, copies: &[u64]) -> bool {
    let mut previous = mark;
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= copies@.len(),
            previous == (if i == 0 { mark } else { Some(copies@[i - 1]) }),
            ordered(mark, copies@, i as int),
        decreases copies@.len() - i,
    ))]
    while i < copies.len() {
        let at = copies[i];
        if !separate(previous, at) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!step_at(mark, copies@, i as int)); }
            return false;
        }
        previous = Some(at);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(step_at(mark, copies@, i as int));
        }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (forall|i: int| 0 < i < lineage@.len() ==> lex::before(lineage@[i - 1].0@, (#[trigger] lineage@[i]).0@)),
))]
pub(super) fn ordered_issuers(lineage: &[([u8; 16], Option<u64>)]) -> bool {
    let mut i = 1usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= i,
            forall|k: int| 0 < k < i ==> lex::before(lineage@[k - 1].0@, (#[trigger] lineage@[k]).0@),
        decreases lineage@.len() - i,
    ))]
    while i < lineage.len() {
        if !matches!(lex::compare(&lineage[i - 1].0, &lineage[i].0), Ordering::Less) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!lex::before(lineage@[i - 1].0@, lineage@[i as int].0@)); }
            return false;
        }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 matches Some(bytes) && bytes@ == database@,
    out.1 == through,
))]
pub(super) fn write_prefix(database: [u8; 16], through: Option<u64>) -> (Option<Vec<u8>>, Option<u64>) {
    let mut out = Vec::with_capacity(16);
    out.extend_from_slice(&database);
    (Some(out), through)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (database matches Some(bytes) && bytes@.len() == 16),
    out matches Some((id, mark)) ==> id@ == database->0@ && mark == through,
))]
pub(super) fn read_prefix(database: Option<Vec<u8>>, through: Option<u64>) -> Option<([u8; 16], Option<u64>)> {
    let Some(bytes) = database else { return None };
    let Some(id) = record_field::fixed::<16>(&bytes) else { return None };
    Some((id, through))
}
