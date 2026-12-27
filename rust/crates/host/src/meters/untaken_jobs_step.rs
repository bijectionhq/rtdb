//! The two columns of a list of counters: what each series is named after, and its count.
//!
//! `verification/verus/w27_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn firsts<K, V>(rows: Seq<(K, V)>) -> Seq<K> {
    Seq::new(rows.len(), |i: int| rows[i].0)
}

pub open spec fn seconds<K, V>(rows: Seq<(K, V)>) -> Seq<V> {
    Seq::new(rows.len(), |i: int| rows[i].1)
}

}

/// The kind of each counter, in the order of the counters.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == firsts(rows@),
))]
pub(crate) fn kinds<K: Copy, V: Copy>(rows: &[(K, V)]) -> Vec<K> {
    let mut out = Vec::with_capacity(rows.len());
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= rows@.len(),
            out@.len() == at,
            forall|i: int| 0 <= i < at ==> #[trigger] out@[i] == rows@[i].0,
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        out.push(rows[at].0);
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= firsts(rows@)); }
    out
}

/// The count of each counter, in the order of the counters.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == seconds(rows@),
))]
pub(crate) fn counts<K: Copy, V: Copy>(rows: &[(K, V)]) -> Vec<V> {
    let mut out = Vec::with_capacity(rows.len());
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= rows@.len(),
            out@.len() == at,
            forall|i: int| 0 <= i < at ==> #[trigger] out@[i] == rows@[i].1,
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        out.push(rows[at].1);
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= seconds(rows@)); }
    out
}
