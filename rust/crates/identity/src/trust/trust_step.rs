//! What makes a set of trust anchors, which use of a certificate is asked for, and when two sets share a key.
//! Verus area `w21_c07_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Each place is compared with the length before it is read.")]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Usage {
    Client,
    Server,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn holds(keys: Seq<&[u8]>, key: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < keys.len() && #[trigger] keys[i]@ == key
}

pub open spec fn shares(left: Seq<&[u8]>, right: Seq<&[u8]>) -> bool {
    exists|i: int| 0 <= i < left.len() && #[trigger] holds(right, left[i]@)
}

}

/// Whether a chain can end under any anchor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> anchors > 0))]
pub(crate) fn has_anchor(anchors: usize) -> bool {
    anchors > 0
}

/// Whether a chain is verified as that of a client.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> usage is Client))]
pub(crate) fn checks_client(usage: Usage) -> bool {
    matches!(usage, Usage::Client)
}

/// Whether a chain is valid only from the start of its next certificate, given how the start held so far compares with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held is Less))]
pub(crate) fn starts_later(held: Ordering) -> bool {
    matches!(held, Ordering::Less)
}

/// The place of the last certificate of a chain.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (if count == 0 { None } else { Some((count - 1) as usize) })))]
pub(crate) fn last_place(count: usize) -> Option<usize> {
    if count == 0 { None } else { Some(count - 1) }
}

/// Whether two encoded keys are one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left@ == right@)))]
pub(crate) fn same_key(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= left@.len(),
            left@.len() == right@.len(),
            forall|i: int| 0 <= i < at ==> left@[i] == #[trigger] right@[i],
        decreases left@.len() - at,
    ))]
    while at < left.len() {
        if left[at] != right[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(left@[at as int] != right@[at as int]); }
            return false;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(left@ =~= right@); }
    true
}

/// Whether `key` is among `keys`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == holds(keys@, key@)))]
pub(crate) fn holds_key(keys: &[&[u8]], key: &[u8]) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= keys@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] keys@[i]@ != key@,
        decreases keys@.len() - at,
    ))]
    while at < keys.len() {
        if same_key(keys[at], key) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(keys@[at as int]@ == key@); }
            return true;
        }
        at += 1;
    }
    false
}

/// Whether any key is in both sets.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == shares(left@, right@)))]
pub(crate) fn shares_key(left: &[&[u8]], right: &[&[u8]]) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= left@.len(),
            forall|i: int| 0 <= i < at ==> !#[trigger] holds(right@, left@[i]@),
        decreases left@.len() - at,
    ))]
    while at < left.len() {
        if holds_key(right, left[at]) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(holds(right@, left@[at as int]@)); }
            return true;
        }
        at += 1;
    }
    false
}
