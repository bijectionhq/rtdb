//! The key ranges of a footprint as one ascending list, and what each step to fewer ranges keeps.
//!
//! A step may widen the list and never narrows it. A key that a narrower list lost is a conflict that nobody sees.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use rtdb_storage_encoding::{algebra::cut, index_key::{KeySpan, intersection}};
use rtdb_value::lex_native;
#[cfg(verus_keep_ghost)]
use {rtdb_storage_encoding::index_key::{ends_above, lies_in}, rtdb_scalar::lex};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

type Range = (Vec<u8>, Vec<u8>);

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn covers(ranges: Seq<(Vec<u8>, Vec<u8>)>, key: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < ranges.len() && lies_in(#[trigger] ranges[i], key)
}

/// A range that holds its start.
pub open spec fn open(range: (Vec<u8>, Vec<u8>)) -> bool { ends_above(range.1@, range.0@) }

/// The first range ends before the second starts.
pub open spec fn ahead(left: (Vec<u8>, Vec<u8>), right: (Vec<u8>, Vec<u8>)) -> bool {
    left.1@.len() > 0 && lex::before(left.1@, right.0@)
}

/// Open ranges in ascending order, with a gap between two of them.
pub open spec fn separated(ranges: Seq<(Vec<u8>, Vec<u8>)>) -> bool {
    &&& forall|i: int| 0 <= i < ranges.len() ==> open(#[trigger] ranges[i])
    &&& forall|i: int, j: int| 0 <= i < j < ranges.len() ==> ahead(#[trigger] ranges[i], #[trigger] ranges[j])
}

pub open spec fn reversed(ranges: Seq<(Vec<u8>, Vec<u8>)>) -> Seq<(Vec<u8>, Vec<u8>)> {
    Seq::new(ranges.len(), |i: int| ranges[ranges.len() - 1 - i])
}

/// No range starts below one that stands behind it.
pub open spec fn descending(ranges: Seq<(Vec<u8>, Vec<u8>)>) -> bool {
    forall|i: int, j: int| 0 <= i < j < ranges.len() ==> !lex::before((#[trigger] ranges[i]).0@, (#[trigger] ranges[j]).0@)
}

pub open spec fn holds(range: Option<(Vec<u8>, Vec<u8>)>, key: Seq<u8>) -> bool {
    match range { Some(range) => lies_in(range, key), None => false }
}

/// The order of three keys, for each way in which two comparisons settle the third.
proof fn three(a: Seq<u8>, b: Seq<u8>, c: Seq<u8>)
    ensures
        !lex::before(b, a) && lex::before(b, c) ==> lex::before(a, c),
        lex::before(a, b) && !lex::before(c, b) ==> lex::before(a, c),
        !lex::before(b, a) && !lex::before(c, b) ==> !lex::before(c, a),
{
    lex::order(a, b);
    lex::order(b, c);
    lex::order(a, c);
    if lex::before(a, b) && lex::before(b, c) { lex::transitive(a, b, c); }
}

proof fn covers_pushed(ranges: Seq<(Vec<u8>, Vec<u8>)>, range: (Vec<u8>, Vec<u8>), key: Seq<u8>)
    ensures covers(ranges.push(range), key) == (covers(ranges, key) || lies_in(range, key)),
{
    let all = ranges.push(range);
    if covers(ranges, key) {
        let i = choose|i: int| 0 <= i < ranges.len() && lies_in(#[trigger] ranges[i], key);
        assert(all[i] == ranges[i]);
    }
    if lies_in(range, key) { assert(all[ranges.len() as int] == range); }
    if covers(all, key) {
        let i = choose|i: int| 0 <= i < all.len() && lies_in(#[trigger] all[i], key);
        if i < ranges.len() { assert(ranges[i] == all[i]); }
    }
}

/// The last range of a list, and those before it.
proof fn covers_popped(ranges: Seq<(Vec<u8>, Vec<u8>)>, key: Seq<u8>)
    requires ranges.len() > 0,
    ensures covers(ranges, key) == (covers(ranges.drop_last(), key) || lies_in(ranges.last(), key)),
{
    assert(ranges.drop_last().push(ranges.last()) =~= ranges);
    covers_pushed(ranges.drop_last(), ranges.last(), key);
}

/// Two ranges that meet hold together what the range over both holds.
proof fn meets(left: (Vec<u8>, Vec<u8>), right: (Vec<u8>, Vec<u8>), both: (Vec<u8>, Vec<u8>), key: Seq<u8>)
    requires
        !lex::before(right.0@, left.0@), ends_above(left.1@, right.0@) || left.1@ == right.0@,
        both.0@ == left.0@,
        both.1@ == (if left.1@.len() == 0 || (right.1@.len() > 0 && !lex::before(left.1@, right.1@)) { left.1@ } else { right.1@ }),
    ensures lies_in(both, key) == (lies_in(left, key) || lies_in(right, key)),
{
    three(left.0@, right.0@, key);
    three(key, left.1@, right.1@);
    three(key, right.1@, left.1@);
    three(right.0@, left.1@, key);
    lex::order(left.1@, right.0@);
    lex::order(left.1@, right.1@);
    lex::order(key, left.1@);
    lex::order(key, right.0@);
}

/// A range behind an open one that is ahead of an open one is ahead of both.
proof fn ahead_of_all(left: (Vec<u8>, Vec<u8>), middle: (Vec<u8>, Vec<u8>), right: (Vec<u8>, Vec<u8>))
    requires ahead(left, middle), open(middle), ahead(middle, right),
    ensures ahead(left, right),
{
    lex::transitive(middle.0@, middle.1@, right.0@);
    lex::transitive(left.1@, middle.0@, right.0@);
}

}

#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lex::before(left@, right@)))]
fn below(left: &[u8], right: &[u8]) -> bool { matches!(lex_native::compare(left, right), Ordering::Less) }

/// A registry interval has two literal bounds, including when its upper key is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!lex::before(key@, range.0@) && lex::before(key@, range.1@)),
))]
pub(crate) fn in_member_range(range: &Range, key: &[u8]) -> bool {
    !below(key, range.0.as_slice()) && below(key, range.1.as_slice())
}

/// The least list that holds the keys of `ranges`, which stands in descending order of its starts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        descending(ranges@) ==> separated(out@)
            && (forall|key: Seq<u8>| #[trigger] covers(out@, key) == covers(ranges@, key)),
))]
pub(crate) fn merged(ranges: Vec<Range>) -> Vec<Range> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = ranges@; }
    let mut rest = ranges;
    #[cfg(verus_keep_ghost)]
    proof! { assert(all.take(all.len() as int) =~= all); }
    let mut out: Vec<Range> = Vec::new();
    let mut last: Option<Range> = None;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            rest@.len() <= all.len(),
            rest@ == all.take(rest@.len() as int),
            descending(all) ==> {
                &&& separated(out@)
                &&& forall|key: Seq<u8>| covers(all, key)
                    == (#[trigger] covers(rest@, key) || covers(out@, key) || holds(last, key))
                &&& (last matches Some(range) ==> (open(range)
                    && (forall|i: int| 0 <= i < out@.len() ==> ahead(#[trigger] out@[i], range))
                    && (forall|i: int| 0 <= i < rest@.len() ==> !lex::before((#[trigger] rest@[i]).0@, range.0@))))
                &&& last is None ==> out@.len() == 0
            },
        ensures rest@.len() == 0,
        decreases rest@.len(),
    ))]
    loop {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = rest@;
            let ghost kept = out@;
            let ghost held = last;
        }
        let Some((lo, hi)) = rest.pop() else { break };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost next = before.last(); }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(rest@ =~= before.drop_last());
            assert(rest@ =~= all.take(rest@.len() as int));
            assert(next == all[rest@.len() as int]);
            assert(next.0 == lo && next.1 == hi);
            assert forall|key: Seq<u8>| #[trigger] covers(before, key) == (covers(rest@, key) || lies_in(next, key)) by {
                covers_popped(before, key);
            }
        }
        if !KeySpan::new(lo.as_slice(), hi.as_slice()).is_open() {
            #[cfg(verus_keep_ghost)]
            proof! {
                lex::order(next.0@, next.0@);
                assert forall|key: Seq<u8>| !(#[trigger] lies_in(next, key)) by { three(next.0@, key, next.1@); }
                assert forall|key: Seq<u8>| descending(all) implies covers(all, key)
                    == (#[trigger] covers(rest@, key) || covers(out@, key) || holds(last, key)) by {
                    assert(covers(before, key) == covers(rest@, key));
                }
            }
            continue;
        }
        last = match last {
            None => Some((lo, hi)),
            Some((start, end)) => if end.len() == 0 || !below(end.as_slice(), lo.as_slice()) {
                let stays = end.len() == 0 || (hi.len() != 0 && !below(end.as_slice(), hi.as_slice()));
                Some((start, if stays { end } else { hi }))
            } else {
                out.push((start, end));
                Some((lo, hi))
            },
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            if descending(all) {
                let ghost now = if last is Some { last->0 } else { next };
                assert forall|i: int| 0 <= i < rest@.len() implies !lex::before((#[trigger] rest@[i]).0@, next.0@) by {
                    assert(rest@[i] == all[i]);
                }
                match held {
                    None => {
                        assert(out@ =~= kept);
                        assert(now == next);
                    }
                    Some(range) => {
                        assert(before[before.len() - 1] == next);
                        assert(!lex::before(next.0@, range.0@));
                        lex::order(range.1@, next.0@);
                        if range.1@.len() == 0 || !lex::before(range.1@, next.0@) {
                            assert(out@ =~= kept);
                            assert forall|key: Seq<u8>| #[trigger] lies_in(now, key) == (lies_in(range, key) || lies_in(next, key)) by {
                                meets(range, next, now, key);
                            }
                            three(range.0@, range.1@, next.1@);
                            three(range.0@, next.0@, next.1@);
                            assert(open(now));
                            assert forall|i: int| 0 <= i < rest@.len() implies !lex::before((#[trigger] rest@[i]).0@, now.0@) by {
                                three(now.0@, next.0@, rest@[i].0@);
                            }
                        } else {
                            assert(out@ == kept.push(range));
                            assert(now == next);
                            assert forall|i: int| 0 <= i < out@.len() implies ahead(#[trigger] out@[i], now) by {
                                if i < kept.len() {
                                    assert(out@[i] == kept[i]);
                                    ahead_of_all(kept[i], range, now);
                                }
                            }
                            assert forall|key: Seq<u8>| #[trigger] covers(out@, key) == (covers(kept, key) || lies_in(range, key)) by {
                                covers_pushed(kept, range, key);
                            }
                        }
                    }
                }
                assert forall|key: Seq<u8>| covers(all, key)
                    == (#[trigger] covers(rest@, key) || covers(out@, key) || holds(last, key)) by {
                    assert(covers(before, key) == (covers(rest@, key) || lies_in(next, key)));
                    assert(holds(last, key) == lies_in(now, key));
                }
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost kept = out@;
        let ghost held = last;
    }
    if let Some(range) = last { out.push(range); }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|key: Seq<u8>| descending(all) implies #[trigger] covers(out@, key) == covers(all, key) by {
            assert(!covers(rest@, key));
            match held {
                Some(range) => { covers_pushed(kept, range, key); }
                None => { assert(out@ =~= kept); }
            }
        }
    }
    out
}

/// Joins each second range with the one before it where `joins` allows it. `ranges` is a separated list, back to front.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|left: &Range, right: &Range| #[trigger] call_requires(joins, (left, right)),
    ensures
        separated(reversed(ranges@)) ==> separated(out@)
            && (forall|key: Seq<u8>| #[trigger] covers(ranges@, key) ==> covers(out@, key)),
))]
pub(crate) fn paired<F: Fn(&Range, &Range) -> bool>(ranges: Vec<Range>, joins: F) -> Vec<Range> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = ranges@; }
    let mut rest = ranges;
    let mut out: Vec<Range> = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(all.take(all.len() as int) =~= all);
        if separated(reversed(all)) { behind(all); }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            forall|left: &Range, right: &Range| #[trigger] call_requires(joins, (left, right)),
            rest@.len() <= all.len(),
            rest@ == all.take(rest@.len() as int),
            separated(reversed(all)) ==> {
                &&& forall|i: int| 0 <= i < all.len() ==> open(#[trigger] all[i])
                &&& forall|i: int, j: int| 0 <= i < j < all.len() ==> ahead(#[trigger] all[j], #[trigger] all[i])
                &&& separated(out@)
                &&& forall|i: int, j: int| 0 <= i < out@.len() && 0 <= j < rest@.len() ==> ahead(#[trigger] out@[i], #[trigger] rest@[j])
                &&& forall|key: Seq<u8>| covers(all, key) ==> #[trigger] covers(rest@, key) || covers(out@, key)
            },
        ensures rest@.len() == 0,
        decreases rest@.len(),
    ))]
    loop {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = rest@;
            let ghost kept = out@;
        }
        let Some(range) = rest.pop() else { break };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(rest@ =~= before.drop_last());
            assert(rest@ =~= all.take(rest@.len() as int));
            assert(range == all[rest@.len() as int]);
        }
        let joined = rest.len() > 0 && joins(&range, &rest[rest.len() - 1]);
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost single = range;
            let ghost middle = rest@;
        }
        if joined {
            if let Some(next) = rest.pop() { out.push((range.0, next.1)); }
        } else {
            out.push(range);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            if separated(reversed(all)) {
                let wide = out@.last();
                assert(out@ =~= kept.push(wide));
                if joined {
                    let next = middle.last();
                    assert(rest@ =~= middle.drop_last());
                    assert(rest@ =~= all.take(rest@.len() as int));
                    assert(next == all[rest@.len() as int]);
                    assert(ahead(single, next));
                    lex::transitive(single.0@, single.1@, next.0@);
                    lex::order(single.0@, next.0@);
                    lex::order(single.1@, next.0@);
                    lex::order(next.0@, next.1@);
                    if next.1@.len() > 0 { lex::transitive(single.0@, next.0@, next.1@); }
                    assert forall|key: Seq<u8>| lies_in(single, key) || lies_in(next, key) implies #[trigger] lies_in(wide, key) by {
                        three(single.0@, next.0@, key);
                        three(key, single.1@, next.0@);
                        three(key, next.0@, next.1@);
                    }
                    assert forall|j: int| 0 <= j < rest@.len() implies ahead(wide, #[trigger] rest@[j]) by {
                        assert(rest@[j] == all[j]);
                        assert(ahead(next, all[j]));
                    }
                } else {
                    assert(wide == single);
                    assert forall|j: int| 0 <= j < rest@.len() implies ahead(wide, #[trigger] rest@[j]) by {
                        assert(rest@[j] == all[j]);
                    }
                }
                assert(before[before.len() - 1] == single);
                assert forall|i: int| 0 <= i < kept.len() implies ahead(#[trigger] kept[i], wide) by {
                    assert(ahead(kept[i], before[before.len() - 1]));
                }
                assert forall|i: int, j: int| 0 <= i < out@.len() && 0 <= j < rest@.len() implies
                    ahead(#[trigger] out@[i], #[trigger] rest@[j]) by {
                    if i < kept.len() { assert(out@[i] == kept[i]); assert(rest@[j] == before[j]); }
                }
                assert forall|key: Seq<u8>| covers(all, key) implies #[trigger] covers(rest@, key) || covers(out@, key) by {
                    assert(covers(before, key) || covers(kept, key));
                    covers_popped(before, key);
                    if joined { covers_popped(middle, key); }
                    covers_pushed(kept, wide, key);
                }
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|key: Seq<u8>| separated(reversed(all)) && #[trigger] covers(all, key) implies covers(out@, key) by {
            assert(!covers(rest@, key));
        }
    }
    out
}

#[cfg(verus_keep_ghost)]
verus! {

/// A list back to front, read by its own places.
proof fn behind(all: Seq<(Vec<u8>, Vec<u8>)>)
    requires separated(reversed(all)),
    ensures
        forall|i: int| 0 <= i < all.len() ==> open(#[trigger] all[i]),
        forall|i: int, j: int| 0 <= i < j < all.len() ==> ahead(#[trigger] all[j], #[trigger] all[i]),
{
    let front = reversed(all);
    assert forall|i: int| 0 <= i < all.len() implies open(#[trigger] all[i]) by {
        assert(front[all.len() - 1 - i] == all[i]);
    }
    assert forall|i: int, j: int| 0 <= i < j < all.len() implies ahead(#[trigger] all[j], #[trigger] all[i]) by {
        assert(front[all.len() - 1 - j] == all[j]);
        assert(front[all.len() - 1 - i] == all[i]);
    }
}

}

/// Whether the list holds open ranges in ascending order, with a gap between two of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == separated(ranges@)))]
pub(crate) fn is_separated(ranges: &[Range]) -> bool {
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= ranges@.len(),
            separated(ranges@.take(next as int)),
        decreases ranges@.len() - next,
    ))]
    while next < ranges.len() {
        let range = &ranges[next];
        #[cfg(verus_keep_ghost)]
        proof! { lex::order(range.0@, range.0@); }
        if !KeySpan::of(range).is_open() {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!open(ranges@[next as int])); }
            return false;
        }
        if next > 0 {
            let last = &ranges[next - 1];
            if last.1.len() == 0 || !below(last.1.as_slice(), range.0.as_slice()) {
                #[cfg(verus_keep_ghost)]
                proof! { assert(!ahead(ranges@[next - 1], ranges@[next as int])); }
                return false;
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let before = ranges@.take(next as int);
            let after = ranges@.take(next + 1);
            assert forall|i: int| 0 <= i < after.len() implies open(#[trigger] after[i]) by {
                if i < next { assert(before[i] == after[i]); }
            }
            assert forall|i: int, j: int| 0 <= i < j < after.len() implies ahead(#[trigger] after[i], #[trigger] after[j]) by {
                assert(before[i] == after[i]);
                if j < next {
                    assert(before[j] == after[j]);
                } else if i < next - 1 {
                    assert(before[next - 1] == after[next - 1]);
                    assert(ahead(before[i], before[next - 1]));
                    ahead_of_all(after[i], after[next - 1], after[j]);
                }
            }
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(ranges@.take(next as int) =~= ranges@); }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == bytes@))]
fn copied(bytes: &[u8]) -> Vec<u8> {
    let mut copy = Vec::with_capacity(bytes.len());
    copy.extend_from_slice(bytes);
    #[cfg(verus_keep_ghost)]
    proof! { assert(copy@ =~= bytes@); }
    copy
}

/// The keys of `ranges` that `part` holds, in the order of `ranges`.
///
/// An answer that starts or stops inside its ranges depends on this part of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|key: Seq<u8>| #[trigger] covers(out@, key) == (covers(ranges@, key) && lies_in(*part, key)),
))]
pub fn clipped(ranges: &[Range], part: &Range) -> Vec<Range> {
    let mut out: Vec<Range> = Vec::with_capacity(ranges.len());
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= ranges@.len(),
            forall|key: Seq<u8>| #[trigger] covers(out@, key) == (covers(ranges@.take(next as int), key) && lies_in(*part, key)),
        decreases ranges@.len() - next,
    ))]
    while next < ranges.len() {
        let range = &ranges[next];
        let held = (copied(range.0.as_slice()), copied(range.1.as_slice()));
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = out@;
            let ghost whole = held;
        }
        let kept = intersection(held, (copied(part.0.as_slice()), copied(part.1.as_slice())));
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost both = kept; }
        let open = KeySpan::of(&kept).is_open();
        if open { out.push(kept); }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(ranges@.take(next + 1) =~= ranges@.take(next as int).push(ranges@[next as int]));
            assert forall|key: Seq<u8>| #[trigger] covers(out@, key)
                == (covers(ranges@.take(next + 1), key) && lies_in(*part, key)) by {
                assert(covers(before, key) == (covers(ranges@.take(next as int), key) && lies_in(*part, key)));
                covers_pushed(ranges@.take(next as int), ranges@[next as int], key);
                assert(lies_in(whole, key) == lies_in(ranges@[next as int], key));
                assert(lies_in(both, key) == (lies_in(whole, key) && lies_in(*part, key)));
                if open {
                    covers_pushed(before, both, key);
                } else {
                    lex::order(both.0@, both.0@);
                    three(both.0@, key, both.1@);
                    assert(!lies_in(both, key));
                }
            }
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(ranges@.take(next as int) =~= ranges@); }
    out
}

/// Whether `outer` holds every key of `inner`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out ==> forall|key: Seq<u8>| #[trigger] lies_in(*inner, key) ==> lies_in(*outer, key),
))]
pub(crate) fn encloses(outer: &Range, inner: &Range) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|key: Seq<u8>| #[trigger] lies_in(*inner, key) && !lex::before(inner.0@, outer.0@)
            && (outer.1@.len() == 0 || (inner.1@.len() > 0 && !lex::before(outer.1@, inner.1@))) implies lies_in(*outer, key) by {
            three(outer.0@, inner.0@, key);
            three(key, inner.1@, outer.1@);
        }
    }
    !below(inner.0.as_slice(), outer.0.as_slice()) && (outer.1.len() == 0 || (inner.1.len() != 0 && !below(outer.1.as_slice(), inner.1.as_slice())))
}

/// Whether a range of the separated list `ranges` holds `key`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures separated(ranges@) ==> out == covers(ranges@, key@),
))]
pub(crate) fn contains(ranges: &[Range], key: &[u8]) -> bool {
    let test = {
        #[cfg_attr(verus_keep_ghost, verus_spec(started => ensures started == !lex::before(key@, range.0@)))]
        |range: &Range| -> bool { !below(key, range.0.as_slice()) }
    };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost starts = |range: Range| !lex::before(key@, range.0@); }
    #[cfg(verus_keep_ghost)]
    proof! {
        if separated(ranges@) {
            assert forall|i: int, j: int| 0 <= i < j < ranges@.len() && starts(#[trigger] ranges@[j]) implies
                starts(#[trigger] ranges@[i]) by {
                assert(ahead(ranges@[i], ranges@[j]));
                assert(open(ranges@[i]));
                lex::transitive(ranges@[i].0@, ranges@[i].1@, ranges@[j].0@);
                lex::order(ranges@[i].0@, ranges@[j].0@);
                three(ranges@[i].0@, ranges@[j].0@, key@);
            }
            assert(cut::descends(ranges@, starts, 0, ranges@.len() as int));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(starts) }
    let started = cut::partition_point(ranges, test);
    let held = started > 0 && KeySpan::of(&ranges[started - 1]).reaches(key);
    #[cfg(verus_keep_ghost)]
    proof! {
        if separated(ranges@) {
            if held {
                assert(starts(ranges@[started - 1]));
                assert(lies_in(ranges@[started - 1], key@));
            }
            if covers(ranges@, key@) {
                let i = choose|i: int| 0 <= i < ranges@.len() && lies_in(#[trigger] ranges@[i], key@);
                assert(starts(ranges@[i]));
                if i < started - 1 {
                    assert(ahead(ranges@[i], ranges@[started - 1]));
                    assert(starts(ranges@[started - 1]));
                    lex::order(key@, ranges@[i].1@);
                    three(ranges@[i].1@, ranges@[started - 1].0@, key@);
                }
            }
        }
    }
    held
}

/// The places `[start, end)` of the separated list `ranges` whose ranges can share a key with `range`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures separated(ranges@) ==> forall|i: int, key: Seq<u8>|
        0 <= i < ranges@.len() && #[trigger] lies_in(ranges@[i], key) && lies_in(*range, key) ==> out.0 <= i < out.1,
))]
pub(crate) fn sharing(ranges: &[Range], range: &Range) -> (usize, usize) {
    let ends = {
        #[cfg_attr(verus_keep_ghost, verus_spec(ended => ensures ended == !ends_above(held.1@, range.0@)))]
        |held: &Range| -> bool { !KeySpan::of(held).reaches(range.0.as_slice()) }
    };
    let starts = {
        #[cfg_attr(verus_keep_ghost, verus_spec(started => ensures started == ends_above(range.1@, held.0@)))]
        |held: &Range| -> bool { KeySpan::of(range).reaches(held.0.as_slice()) }
    };
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost ended = |held: Range| !ends_above(held.1@, range.0@);
        let ghost started = |held: Range| ends_above(range.1@, held.0@);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if separated(ranges@) {
            assert forall|i: int, j: int| 0 <= i < j < ranges@.len() && ended(#[trigger] ranges@[j]) implies
                ended(#[trigger] ranges@[i]) by {
                let (left, right) = (ranges@[i], ranges@[j]);
                assert(ahead(left, right) && open(right));
                lex::transitive(left.1@, right.0@, right.1@);
                three(left.1@, right.1@, range.0@);
                lex::order(left.1@, right.1@);
            }
            assert(cut::descends(ranges@, ended, 0, ranges@.len() as int));
            assert forall|i: int, j: int| 0 <= i < j < ranges@.len() && started(#[trigger] ranges@[j]) implies
                started(#[trigger] ranges@[i]) by {
                let (left, right) = (ranges@[i], ranges@[j]);
                assert(ahead(left, right) && open(left));
                lex::transitive(left.0@, left.1@, right.0@);
                if range.1@.len() > 0 { lex::transitive(left.0@, right.0@, range.1@); }
            }
            assert(cut::descends(ranges@, started, 0, ranges@.len() as int));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(ended) }
    let first = cut::partition_point(ranges, ends);
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(started) }
    let end = cut::partition_point(ranges, starts);
    #[cfg(verus_keep_ghost)]
    proof! {
        if separated(ranges@) {
            assert forall|i: int, key: Seq<u8>| 0 <= i < ranges@.len() && #[trigger] lies_in(ranges@[i], key) && lies_in(*range, key)
                implies first <= i < end by {
                let held = ranges@[i];
                three(range.0@, key, held.1@);
                three(held.0@, key, range.1@);
                if i < first { assert(ended(held)); }
                if end <= i { assert(!started(held)); }
            }
        }
    }
    (first, end)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn range(lo: &str, hi: &str) -> Range { (lo.into(), hi.into()) }

    fn descending(mut ranges: Vec<Range>) -> Vec<Range> {
        ranges.sort_unstable_by(|left, right| right.cmp(left));
        ranges
    }

    #[test]
    fn a_step_to_fewer_ranges_loses_no_key() {
        let ends = ["", "a", "b", "c", "d", "e"];
        let ranges: Vec<_> = ends.iter().flat_map(|lo| ends.iter().map(move |hi| range(lo, hi))).collect();
        let keys = ["", "a", "aa", "b", "bb", "c", "d", "dd", "e", "f"];
        for first in &ranges {
            for second in &ranges {
                for third in &ranges {
                    let input = vec![first.clone(), second.clone(), third.clone()];
                    let exact = merged(descending(input.clone()));
                    assert!(is_separated(&exact));
                    let part = clipped(&exact, first);
                    assert!(is_separated(&part));
                    let pairs = paired(exact.iter().rev().cloned().collect(), |_, _| true);
                    assert!(pairs.len() == exact.len().div_ceil(2));
                    for key in keys {
                        let held = input.iter().any(|range| KeySpan::of(range).holds(key.as_bytes()));
                        assert_eq!(contains(&exact, key.as_bytes()), held, "{key} in {input:?}");
                        assert!(!held || contains(&pairs, key.as_bytes()), "{key} in {pairs:?}");
                        assert_eq!(contains(&part, key.as_bytes()), held && KeySpan::of(first).holds(key.as_bytes()), "{key} in {part:?}");
                        let (start, end) = sharing(&exact, first);
                        for (at, range) in exact.iter().enumerate() {
                            let shared = KeySpan::of(range).holds(key.as_bytes()) && KeySpan::of(first).holds(key.as_bytes());
                            assert!(!shared || (start..end).contains(&at), "{key} in {range:?} and {first:?}");
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn a_range_encloses_only_what_it_holds() {
        assert!(encloses(&range("a", "c"), &range("b", "c")) && encloses(&range("a", ""), &range("b", "")));
        assert!(!encloses(&range("a", "c"), &range("b", "d")) && !encloses(&range("a", "c"), &range("b", "")));
        assert!(!encloses(&range("b", "c"), &range("a", "c")));
    }
}
