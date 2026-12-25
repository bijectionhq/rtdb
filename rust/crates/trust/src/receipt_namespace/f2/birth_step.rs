//! Whether a birth and an account name what a receipt namespace needs, judged on their bytes.
//!
//! The Verus area `receipt_birth` proves this file.

#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "The place is compared with the length before it is read.")]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::lex;

/// The names of an account.
#[derive(Clone, Copy)]
pub enum Holder<'a> {
    Local { realm: &'a [u8], subject: &'a [u8] },
    Oidc { issuer: &'a [u8], subject: &'a [u8] },
}

#[cfg(verus_keep_ghost)]
verus! {

/// A database that has an id: one byte of it is not zero.
pub open spec fn is_named(database: Seq<u8>) -> bool { exists|i: int| 0 <= i < database.len() && #[trigger] database[i] != 0 }

/// An account that belongs to the cell: a local one is of exactly this realm, and none has an empty name.
pub open spec fn belongs(holder: Holder, cell: Seq<u8>) -> bool {
    match holder {
        Holder::Local { realm, subject } => realm@ == cell && subject@.len() > 0,
        Holder::Oidc { issuer, subject } => issuer@.len() > 0 && subject@.len() > 0,
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left@ == right@)))]
fn same(left: &[u8], right: &[u8]) -> bool {
    matches!(lex::compare(left, right), Ordering::Equal)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == is_named(database@)))]
fn has_id(database: &[u8]) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= database@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] database@[i] == 0,
        decreases database@.len() - at,
    ))]
    while at < database.len() {
        if database[at] != 0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(database@[at as int] != 0); }
            return true;
        }
        at += 1;
    }
    false
}

/// Whether a birth in `cell` has a database and a key, and its account, where one is known, belongs to the cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (is_named(database@) && key@.len() > 0 && (holder matches Some(holder) ==> belongs(holder, cell@))),
))]
pub fn is_exact(database: &[u8], key: &[u8], cell: &[u8], holder: Option<Holder<'_>>) -> bool {
    let of_the_cell = match holder {
        Some(Holder::Local { realm, subject }) => same(realm, cell) && subject.len() > 0,
        Some(Holder::Oidc { issuer, subject }) => issuer.len() > 0 && subject.len() > 0,
        None => true,
    };
    has_id(database) && key.len() > 0 && of_the_cell
}

/// Whether a capability was admitted in the cell and at the pool of the birth, by their whole names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (cell@ == birth_cell@ && pool@ == birth_pool@)))]
pub fn is_at_birth_pool(cell: &[u8], pool: &[u8], birth_cell: &[u8], birth_pool: &[u8]) -> bool {
    same(cell, birth_cell) && same(pool, birth_pool)
}
