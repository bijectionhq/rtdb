//! Where the entries of a key range stand: in a run in memory, and in a stored section of which some restarts are known.
//!
//! The entries of a section are in key order, so those of a range are one run. A reader of a stored section knows the keys
//! of some restarts only, its fences. It reads from the last fence below the range to the first one past it, and no entry of
//! the range may lie outside of that. The Verus area is `section_fences`.

#![allow(unexpected_cfgs, clippy::len_zero)]

use std::cmp::Ordering;

use rtdb_storage_encoding::algebra::cut;
use rtdb_value::lex_native;
#[cfg(verus_keep_ghost)]
use {rtdb_storage_encoding::index_key::ends_above, rtdb_scalar::lex};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A restart whose key is known.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Debug)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone)))]
pub(super) struct Fence {
    pub slot: u64,
    pub offset: u64,
    pub key: Vec<u8>,
}

/// What a reader does with the key of a restart that it was told.
pub(super) enum Place {
    Known,
    /// The key joins the fences at this place.
    At(usize),
    /// It contradicts the order of the keys that are known.
    Damage,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) type KeyOf<T> = spec_fn(T) -> Seq<u8>;
pub(super) type OffsetOf = spec_fn(u64) -> u64;

/// `below` and `reached` judge `key_of` against `[low, high)`.
pub(super) open spec fn judges_range<T, B: Fn(&T) -> bool, R: Fn(&T) -> bool>(
    below: B, reached: R, key_of: KeyOf<T>, low: Seq<u8>, high: Seq<u8>,
) -> bool {
    &&& forall|item: &T, held: bool| #[trigger] call_ensures(below, (item,), held) ==> held == lex::before(key_of(*item), low)
    &&& forall|item: &T, held: bool| #[trigger] call_ensures(reached, (item,), held) ==> held == ends_above(high, key_of(*item))
}

/// `key_at` reads the `count` keys of `keys`.
pub(super) open spec fn reads_keys<'a, E, F: Fn(usize) -> Result<&'a [u8], E>>(
    key_at: F, count: usize, keys: Seq<Seq<u8>>,
) -> bool {
    &&& keys.len() == count
    &&& forall|slot: usize, key: Result<&'a [u8], E>| #[trigger] call_ensures(key_at, (slot,), key) && key is Ok
        ==> key->Ok_0@ == keys[slot as int]
}

/// `offset` reads the restart offsets of `offsets`.
pub(super) open spec fn reads_offsets<E, F: Fn(u64) -> Result<u64, E>>(
    offset: F, offsets: OffsetOf,
) -> bool {
    forall|slot: u64, at: Result<u64, E>| #[trigger] call_ensures(offset, (slot,), at) && at is Ok ==> at->Ok_0 == offsets(slot)
}

/// The keys do not fall.
pub(super) open spec fn in_key_order<T>(items: Seq<T>, key_of: spec_fn(T) -> Seq<u8>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < items.len() ==> !lex::before(key_of(#[trigger] items[j]), key_of(#[trigger] items[i]))
}

/// The fences are in the order of their slots, and their keys do not fall.
pub(super) open spec fn fenced(fences: Seq<Fence>) -> bool {
    &&& forall|i: int, j: int| 0 <= i <= j < fences.len() ==> !lex::before((#[trigger] fences[j]).key@, (#[trigger] fences[i]).key@)
    &&& forall|i: int, j: int| 0 <= i < j < fences.len() ==> (#[trigger] fences[i]).slot < (#[trigger] fences[j]).slot
}

/// A fence with a new slot and a key between those of its neighbours leaves the fences in order.
proof fn a_fence_between(fences: Seq<Fence>, at: int, new: Fence)
    requires
        fenced(fences), 0 <= at <= fences.len(),
        at > 0 ==> fences[at - 1].slot < new.slot && !lex::before(new.key@, fences[at - 1].key@),
        at < fences.len() ==> new.slot < fences[at].slot && !lex::before(fences[at].key@, new.key@),
    ensures fenced(fences.insert(at, new)),
{
    let all = fences.insert(at, new);
    let old = |i: int| if i < at { i } else { i - 1 };
    assert forall|i: int| 0 <= i < all.len() && i != at implies #[trigger] all[i] == fences[old(i)] by {}
    assert(all[at] == new);
    assert forall|i: int, j: int| 0 <= i <= j < all.len()
        implies !lex::before((#[trigger] all[j]).key@, (#[trigger] all[i]).key@) by {
        if i == j {
            lex::order(all[i].key@, all[i].key@);
        } else if j == at {
            assert(all[i] == fences[i]);
            lex::chained(fences[i].key@, fences[at - 1].key@, new.key@);
        } else if i == at {
            assert(all[j] == fences[j - 1]);
            lex::chained(new.key@, fences[at].key@, fences[j - 1].key@);
        } else {
            assert(all[i] == fences[old(i)] && all[j] == fences[old(j)]);
        }
    }
    assert forall|i: int, j: int| 0 <= i < j < all.len() implies (#[trigger] all[i]).slot < (#[trigger] all[j]).slot by {
        if j == at {
            assert(all[i] == fences[i]);
            assert(fences[i].slot <= fences[at - 1].slot);
        } else if i == at {
            assert(all[j] == fences[j - 1]);
            assert(fences[at].slot <= fences[j - 1].slot);
        } else {
            assert(all[i] == fences[old(i)] && all[j] == fences[old(j)]);
        }
    }
}

}

/// Where the items of a range start and end among items in key order. `below` tells that a key lies before the start of the
/// range, and `reached` that it lies before its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|item: &T| #[trigger] call_requires(below, (item,)),
        forall|item: &T| #[trigger] call_requires(reached, (item,)),
    ensures
        out.0 <= out.1 <= items@.len(),
        forall|key_of: KeyOf<T>, low: Seq<u8>, high: Seq<u8>|
            #[trigger] judges_range(below, reached, key_of, low, high) && in_key_order(items@, key_of) ==>
            forall|i: int| 0 <= i < items@.len() ==> (out.0 <= i < out.1)
                == (!lex::before(key_of(#[trigger] items@[i]), low) && ends_above(high, key_of(items@[i]))),
))]
pub(super) fn run<T, B: Fn(&T) -> bool, R: Fn(&T) -> bool>(items: &[T], below: B, reached: R) -> (usize, usize) {
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|_item: T| false) }
    let first = cut::partition_point(items, below);
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|_item: T| false) }
    let past = cut::partition_within(items, first, items.len(), reached);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|key_of: KeyOf<T>, low: Seq<u8>, high: Seq<u8>|
            #[trigger] judges_range(below, reached, key_of, low, high) && in_key_order(items@, key_of) implies
            forall|i: int| 0 <= i < items@.len() ==> (first <= i < past)
                == (!lex::before(key_of(#[trigger] items@[i]), low) && ends_above(high, key_of(items@[i]))) by {
            let starts = |item: T| lex::before(key_of(item), low);
            let goes_on = |item: T| ends_above(high, key_of(item));
            assert(cut::tests(below, starts));
            assert(cut::tests(reached, goes_on));
            assert forall|i: int, j: int| 0 <= i < j < items@.len() && starts(#[trigger] items@[j])
                implies starts(#[trigger] items@[i]) by { lex::trails(key_of(items@[i]), key_of(items@[j]), low); }
            assert forall|i: int, j: int| 0 <= i < j < items@.len() && goes_on(#[trigger] items@[j])
                implies goes_on(#[trigger] items@[i]) by {
                if high.len() > 0 { lex::trails(key_of(items@[i]), key_of(items@[j]), high); }
            }
            assert(cut::descends(items@, goes_on, first as int, items@.len() as int));
            assert(cut::cut(items@, starts, 0, first as int, items@.len() as int));
            assert(cut::cut(items@, goes_on, first as int, past as int, items@.len() as int));
            assert forall|i: int| 0 <= i < items@.len() implies (first <= i < past)
                == (!lex::before(key_of(#[trigger] items@[i]), low) && ends_above(high, key_of(items@[i]))) by {
                if i < first { assert(starts(items@[i])); } else { assert(!starts(items@[i])); }
                if first <= i {
                    if i < past { assert(goes_on(items@[i])); } else { assert(!goes_on(items@[i])); }
                }
            }
        }
    }
    (first, past)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lex::before(left@, right@)))]
fn before(left: &[u8], right: &[u8]) -> bool { matches!(lex_native::compare(left, right), Ordering::Less) }

/// The last fence below the range, or the first of all, and the first fence past the range, or their number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires fenced(fences@), fences@.len() > 0,
    ensures
        out.0 < out.1 <= fences@.len(),
        out.0 > 0 ==> lex::before(fences@[out.0 as int].key@, lo@),
        out.1 < fences@.len() ==> !ends_above(hi@, fences@[out.1 as int].key@),
))]
pub(super) fn around(fences: &[Fence], lo: &[u8], hi: &[u8]) -> (usize, usize) {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost starts = |fence: Fence| lex::before(fence.key@, lo@);
        let ghost goes_on = |fence: Fence| ends_above(hi@, fence.key@);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int, j: int| 0 <= i < j < fences@.len() && starts(#[trigger] fences@[j])
            implies starts(#[trigger] fences@[i]) by { lex::trails(fences@[i].key@, fences@[j].key@, lo@); }
        assert forall|i: int, j: int| 0 <= i < j < fences@.len() && goes_on(#[trigger] fences@[j])
            implies goes_on(#[trigger] fences@[i]) by {
            if hi@.len() > 0 { lex::trails(fences@[i].key@, fences@[j].key@, hi@); }
        }
    }
    let starts_below = {
        #[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == lex::before(fence.key@, lo@)))]
        |fence: &Fence| -> bool { before(fence.key.as_slice(), lo) }
    };
    let ends_past = {
        #[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == ends_above(hi@, fence.key@)))]
        |fence: &Fence| -> bool { hi.len() == 0 || before(fence.key.as_slice(), hi) }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(starts) }
    let below = cut::partition_point(fences, starts_below);
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(goes_on) }
    let reached = cut::partition_point(fences, ends_past);
    #[cfg(verus_keep_ghost)]
    proof! {
        if below > 0 { assert(starts(fences@[below - 1])); }
        assert forall|i: int| reached <= i < fences@.len() implies !ends_above(hi@, (#[trigger] fences@[i]).key@) by {
            assert(!goes_on(fences@[i]));
        }
    }
    let from = if below == 0 { 0 } else { below - 1 };
    (from, if reached > from { reached } else { from + 1 })
}

/// Whether a section between its first fence and its greatest key can hold an entry of the range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires fences@.len() > 0,
    ensures forall|key: Seq<u8>| !lex::before(key, fences@[0].key@) && !#[trigger] lex::before(last@, key)
        && !lex::before(key, lo@) && ends_above(hi@, key) ==> out,
))]
pub(super) fn may_hold(fences: &[Fence], last: &[u8], lo: &[u8], hi: &[u8]) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|key: Seq<u8>| !lex::before(key, fences@[0].key@) && !#[trigger] lex::before(last@, key)
            && !lex::before(key, lo@) && ends_above(hi@, key)
            implies !lex::before(last@, lo@) && ends_above(hi@, fences@[0].key@) by {
            lex::chained(lo@, key, last@);
            if hi@.len() > 0 { lex::trails(fences@[0].key@, key, hi@); }
        }
    }
    !before(last, lo) && (hi.len() == 0 || before(fences[0].key.as_slice(), hi))
}

/// Where the key of the restart in `slot` joins the fences of a section whose greatest key is `last`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires fenced(fences@),
    ensures
        out matches Place::At(at) ==> {
            &&& at <= fences@.len()
            &&& !lex::before(last@, key@)
            &&& forall|new: Fence| new.slot == slot && new.key@ == key@ ==> #[trigger] fenced(fences@.insert(at as int, new))
        },
        out is Known ==> exists|i: int| 0 <= i < fences@.len() && (#[trigger] fences@[i]).slot == slot,
))]
pub(super) fn joins(fences: &[Fence], slot: u64, key: &[u8], last: &[u8]) -> Place {
    let earlier = {
        #[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == (fence.slot < slot)))]
        |fence: &Fence| -> bool { fence.slot < slot }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|fence: Fence| fence.slot < slot) }
    let at = cut::partition_point(fences, earlier);
    if at < fences.len() {
        if fences[at].slot == slot { return Place::Known; }
        if before(fences[at].key.as_slice(), key) { return Place::Damage; }
    }
    if at > 0 && before(key, fences[at - 1].key.as_slice()) || before(last, key) { return Place::Damage; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|new: Fence| new.slot == slot && new.key@ == key@
            implies #[trigger] fenced(fences@.insert(at as int, new)) by { a_fence_between(fences@, at as int, new); }
    }
    Place::At(at)
}

/// The restart from which a reader finds every entry at or after `lo`: the last whose key lies below it, or the first.
/// `key_at` reads the key of a restart from the stored bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|slot: usize| slot < count ==> #[trigger] call_requires(key_at, (slot,)),
    ensures out matches Ok(slot) ==> {
        &&& slot < count || slot == 0
        &&& forall|keys: Seq<Seq<u8>>| #[trigger] reads_keys(key_at, count, keys) ==> {
            &&& slot > 0 ==> forall|entry: Seq<u8>| !#[trigger] lex::before(keys[slot as int], entry) ==> lex::before(entry, lo@)
            &&& slot + 1 < count ==> !lex::before(keys[slot + 1], lo@)
        }
    },
))]
pub(super) fn seek<'a, E, F: Fn(usize) -> Result<&'a [u8], E>>(count: usize, key_at: F, lo: &[u8]) -> Result<usize, E> {
    let to = if count == 0 { 1 } else { count };
    let key_at_ref = &key_at;
    let starts_below = {
        #[cfg_attr(verus_keep_ghost, verus_spec(held =>
            requires slot < count,
            ensures forall|keys: Seq<Seq<u8>>| #[trigger] reads_keys(*key_at_ref, count, keys) && held is Ok
                ==> held->Ok_0 == lex::before(keys[slot as int], lo@),
        ))]
        |slot: usize| -> Result<bool, E> {
            match key_at_ref(slot) {
                Ok(key) => Ok(before(key, lo)),
                Err(error) => Err(error),
            }
        }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|_slot: usize| false) }
    let found = cut::try_partition_places(1, to, starts_below);
    let past = match found { Ok(past) => past, Err(error) => return Err(error) };
    #[cfg(verus_keep_ghost)]
    proof! {
        let all = cut::places(to as int);
        assert forall|keys: Seq<Seq<u8>>| #[trigger] reads_keys(key_at, count, keys) implies {
            &&& past - 1 > 0 ==> forall|entry: Seq<u8>| !#[trigger] lex::before(keys[past - 1], entry) ==> lex::before(entry, lo@)
            &&& past < count ==> !lex::before(keys[past as int], lo@)
        } by {
            let starts = |slot: usize| lex::before(keys[slot as int], lo@);
            assert(cut::tries_places(starts_below, starts));
            assert(cut::boundary(all, starts, 1, past as int, to as int));
            if past > 1 {
                assert(all[past - 1] == (past - 1) as usize);
                assert(starts((past - 1) as usize));
                assert forall|entry: Seq<u8>| !#[trigger] lex::before(keys[past - 1], entry) implies lex::before(entry, lo@) by {
                    lex::trails(entry, keys[past - 1], lo@);
                }
            }
            if past < to {
                assert(all[past as int] == past);
                assert(!starts(past));
            }
        }
    }
    Ok(past - 1)
}

/// Where a part of a stored section is cut in two: at a restart inside it that leaves at least `bytes` before it, or after
/// it in reverse. `slots` are the first restart of the part and the one past it, `span` is where its bytes stand, and
/// `offset` reads where a restart stands. Both sides keep a restart, so the two together are the part.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|slot: u64| slots.0 < slot < slots.1 ==> #[trigger] call_requires(offset, (slot,)),
    ensures out matches Ok(Some(cut)) ==> {
        &&& slots.0 < cut.0 < slots.1
        &&& forall|offsets: OffsetOf| #[trigger] reads_offsets(offset, offsets) ==> cut.1 == offsets(cut.0)
        &&& if reverse { cut.1 + bytes <= span.1 } else { span.0 + bytes <= cut.1 }
    },
))]
pub(super) fn piece<E, F: Fn(u64) -> Result<u64, E>>(
    slots: (u64, u64), span: (u64, u64), bytes: u64, reverse: bool, offset: F,
) -> Result<Option<(u64, u64)>, E> {
    if slots.1 <= slots.0 || slots.1 - slots.0 < 2 || span.1 <= span.0 || span.1 - span.0 <= bytes { return Ok(None); }
    let mut from = slots.0 + 1;
    let mut to = slots.1 - 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            slots.0 < from <= to < slots.1,
            forall|slot: u64| slots.0 < slot < slots.1 ==> #[trigger] call_requires(offset, (slot,)),
        decreases to - from,
    ))]
    while from < to {
        let gap = to - from;
        let middle = from + gap / 2 + if reverse { gap % 2 } else { 0 };
        let at = match offset(middle) { Ok(at) => at, Err(error) => return Err(error) };
        match (reverse, leaves(span, bytes, reverse, at)) {
            (false, true) => to = middle,
            (false, false) => from = middle + 1,
            (true, true) => from = middle,
            (true, false) => to = middle - 1,
        }
    }
    let at = match offset(from) { Ok(at) => at, Err(error) => return Err(error) };
    Ok(if leaves(span, bytes, reverse, at) { Some((from, at)) } else { None })
}

/// Whether a cut at `at` leaves at least `bytes` on the side that is read first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if reverse { at + bytes <= span.1 } else { span.0 + bytes <= at }),
))]
fn leaves(span: (u64, u64), bytes: u64, reverse: bool, at: u64) -> bool {
    if reverse { at <= span.1 && span.1 - at >= bytes } else { span.0 <= at && at - span.0 >= bytes }
}
