//! What the parts of a durable Submit frame may say together.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn value<T, K: Fn(&T) -> u128>(key: K, item: T) -> u128 {
    choose|v: u128| call_ensures(key, (&item,), v)
}

pub(super) open spec fn projection<T, K: Fn(&T) -> u128>(key: K) -> bool {
    &&& forall|item: &T| #[trigger] call_requires(key, (item,))
    &&& forall|item: &T, v: u128| #[trigger] call_ensures(key, (item,), v) ==> v == value(key, *item)
}

pub(super) open spec fn rising<T, K: Fn(&T) -> u128>(items: Seq<T>, key: K, end: int) -> bool {
    forall|i: int, j: int| 0 <= i < j < end ==>
        value(key, #[trigger] items[i]) < value(key, #[trigger] items[j])
}

pub(super) open spec fn lists_stand(puts: usize, adds: usize, ordered_adds: bool, ordered_erasures: bool) -> bool {
    adds <= puts && ordered_adds && ordered_erasures
}

pub(super) open spec fn justified(effectless: bool, manifest: bool, metadata: bool) -> bool {
    !effectless || manifest || metadata
}

}

/// Compare adjacent keys once, ruling out repeats anywhere in the list.
#[allow(clippy::indexing_slicing, reason = "The empty check guards index zero and the loop guard bounds each later index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires projection::<T, K>(key),
    ensures out <==> rising(items@, key, items@.len() as int),
))]
pub(super) fn rises<T, K: Fn(&T) -> u128>(items: &[T], key: K) -> bool {
    if items.is_empty() { return true; }
    let mut previous = key(&items[0]);
    let mut at = 1usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            projection::<T, K>(key),
            1 <= at <= items@.len(),
            previous == value(key, items@[at - 1]),
            rising(items@, key, at as int),
        decreases items@.len() - at,
    ))]
    while at < items.len() {
        let next = key(&items[at]);
        if previous >= next {
            #[cfg(verus_keep_ghost)]
            proof! { assert(value(key, items@[at - 1]) >= value(key, items@[at as int])); }
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int, j: int| 0 <= i < j < at + 1 implies
                value(key, #[trigger] items@[i]) < value(key, #[trigger] items@[j]) by {
                if j == at && i < at - 1 {
                    assert(value(key, items@[i]) < value(key, items@[at - 1]));
                }
            }
        }
        previous = next;
        at += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> lists_stand(puts, adds, ordered_adds, ordered_erasures),
))]
pub(super) fn applied_lists(puts: usize, adds: usize, ordered_adds: bool, ordered_erasures: bool) -> bool {
    puts >= adds && ordered_adds && ordered_erasures
}

/// Whether the outcome of an applied batch holds nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (writes == 0 && adds == 0 && erasures == 0),
))]
pub(super) fn is_effectless(writes: usize, adds: usize, erasures: usize) -> bool {
    writes == 0 && adds == 0 && erasures == 0
}

/// Whether a frame has to say why it is ordered: it applied nothing, and nothing beside the outcome is bound to it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> justified(effectless, manifest, metadata),
))]
pub(super) fn needs_order(effectless: bool, manifest: bool, metadata: bool) -> bool {
    effectless && !manifest && !metadata
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (metadata && !applied),
))]
pub(super) fn companions_stand(metadata: bool, applied: bool) -> bool {
    !metadata || applied
}

/// Whether bounds that were reclaimed may stand: only a denial by a bound reports any.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (bounds > 0 && !denied),
))]
pub(super) fn bounds_stand(bounds: usize, denied: bool) -> bool {
    bounds == 0 || denied
}

/// Whether a publication may be recorded at `position`: it settles, and the position is after its predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (settles && position > through),
))]
pub(super) fn may_publish(position: u64, through: u64, settles: bool) -> bool {
    settles && through < position
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum WriteKind { Drop, Put, Delete, Erase, EndExpiries, SetGlobal, Other }

/// Every write entry is emitted under Writes field 2 (length-delimited wire tag byte 18).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 2u32 && ((out << 3u32) | 2u32) == 18u32,
))]
pub(super) fn write_entry_field(kind: WriteKind) -> u32 {
    #[cfg(verus_keep_ghost)]
    proof! { assert(((2u32 << 3u32) | 2u32) == 18u32) by(bit_vector); }
    match kind {
        WriteKind::Drop => 2,
        WriteKind::Put
        | WriteKind::Delete
        | WriteKind::Erase
        | WriteKind::EndExpiries
        | WriteKind::SetGlobal
        | WriteKind::Other => 2,
    }
}
