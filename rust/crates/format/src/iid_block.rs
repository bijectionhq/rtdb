#![allow(unexpected_cfgs)]

//! What a page's sorted block of entity ids says of the page.
//!
//! A read skips a page whose block holds none of the ids it wants, so a wrong miss loses rows. [`contains`], [`meets`] and
//! [`intersects`] answer exactly for a block that [`in_order`] accepts. The Verus area `iid_block` proves it.
//!
//! [`of_page`] makes the block that a new page is written with. It holds the id of every row of the page as often as the
//! page has it, and no other. A patch by an erase keeps the ids of a page, so it keeps the block.
//!
//! A read also skips a file, a branch of its page tree or a row by the ids between which it lies. [`selection_meets`] and
//! [`intervals_meet`] answer that for the ids a read wants, and [`SelectionWalk`] answers it for each row in turn.

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use rtdb_scalar::lex;
use rtdb_storage_encoding::{algebra::cut, id::Iid};

use crate::iid_native;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A selection, walked beside rows whose ids never descend. Each row passes over the selected ids below its own.
pub struct SelectionWalk<'a> {
    probes: &'a [Iid],
    at: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn ascending(keys: Seq<[u8; 16]>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < keys.len() ==> !lex::before(#[trigger] keys[j]@, #[trigger] keys[i]@)
}

/// The block has `rows` ids, one at least, which never descend from `first` to `last`.
pub open spec fn fenced(keys: Seq<[u8; 16]>, rows: int, first: Seq<u8>, last: Seq<u8>) -> bool {
    &&& 0 < rows && keys.len() == rows
    &&& keys[0]@ == first && keys[rows - 1]@ == last
    &&& ascending(keys)
}

pub open spec fn selected(probes: Seq<Iid>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < probes.len() ==> !lex::before(#[trigger] probes[j].0@, #[trigger] probes[i].0@)
}

/// Inclusive intervals in ascending order, none of which touches the next.
pub open spec fn disjoint(spans: Seq<(Iid, Iid)>) -> bool {
    &&& forall|i: int| 0 <= i < spans.len() ==> !lex::before((#[trigger] spans[i]).1.0@, spans[i].0.0@)
    &&& forall|i: int, j: int| 0 <= i < j < spans.len() ==> lex::before((#[trigger] spans[i]).1.0@, (#[trigger] spans[j]).0.0@)
}

pub open spec fn holds(keys: Seq<[u8; 16]>, key: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < keys.len() && #[trigger] keys[i]@ == key
}

pub open spec fn reads_page<E, F: Fn(usize) -> Result<[u8; 16], E>>(rows: usize, id_at: F, page: Seq<[u8; 16]>) -> bool {
    &&& page.len() == rows
    &&& forall|row: usize, id: Result<[u8; 16], E>| row < rows && #[trigger] call_ensures(id_at, (row,), id) && id is Ok
        ==> id->Ok_0 == page[row as int]
}

impl SelectionWalk<'_> {
    pub closed spec fn selection(self) -> Seq<Iid> { self.probes@ }

    pub closed spec fn cursor(self) -> int { self.at as int }

    /// The walk has passed over no selected id that a row from `id` on could have.
    pub closed spec fn reaches(self, id: Seq<u8>) -> bool {
        &&& selected(self.probes@)
        &&& self.at <= self.probes@.len()
        &&& forall|i: int| 0 <= i < self.at ==> lex::before(#[trigger] self.probes@[i].0@, id)
    }
}

}

#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lex::before(left@, right@)))]
fn less(left: &[u8; 16], right: &[u8; 16]) -> bool {
    iid_native::before(left, right)
}

#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if lex::before(left@, right@) { Ordering::Less } else if lex::before(right@, left@) { Ordering::Greater }
        else { Ordering::Equal },
))]
fn rank(left: &[u8; 16], right: &[u8; 16]) -> Ordering {
    if less(left, right) { Ordering::Less } else if less(right, left) { Ordering::Greater } else { Ordering::Equal }
}

/// The block of a page of `rows` rows, whose ids `id_at` reads. The first failure ends it.
///
/// The order is the premise that `sort_unstable_by` sorts. A reader checks it again ([`in_order`]) and refuses a block out
/// of order, so a wrong order hides no row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|row: usize| row < rows ==> #[trigger] call_requires(id_at, (row,)),
    ensures out matches Ok(keys) ==> forall|page: Seq<[u8; 16]>| #[trigger] reads_page(rows, id_at, page) ==> {
        &&& keys@.to_multiset() == page.to_multiset()
        &&& forall|row: int| 0 <= row < page.len() ==> holds(keys@, #[trigger] page[row]@)
    },
))]
pub(crate) fn of_page<E, F: Fn(usize) -> Result<[u8; 16], E>>(rows: usize, id_at: F) -> Result<Vec<[u8; 16]>, E> {
    let mut keys: Vec<[u8; 16]> = Vec::with_capacity(rows);
    let mut row = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            row <= rows, keys@.len() == row,
            forall|r: usize| r < rows ==> #[trigger] call_requires(id_at, (r,)),
            forall|r: int| 0 <= r < row ==> #[trigger] call_ensures(id_at, (r as usize,), Ok::<[u8; 16], E>(keys@[r])),
        decreases rows - row,
    ))]
    while row < rows {
        let id = match id_at(row) { Ok(id) => id, Err(error) => return Err(error) };
        keys.push(id);
        row += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost raw = keys@; }
    #[cfg(verus_keep_ghost)]
    proof! {
        let ids = keys@;
        assert forall|i: int, j: int, o1: Ordering, o2: Ordering|
            #![trigger call_ensures(rank, (&ids[i], &ids[j]), o1), call_ensures(rank, (&ids[j], &ids[i]), o2)]
            0 <= i < ids.len() && 0 <= j < ids.len()
                && call_ensures(rank, (&ids[i], &ids[j]), o1) && call_ensures(rank, (&ids[j], &ids[i]), o2)
            implies o2 == match o1 {
                Ordering::Less => Ordering::Greater, Ordering::Equal => Ordering::Equal, Ordering::Greater => Ordering::Less,
            } by {
            lex::order(ids[i]@, ids[j]@);
        }
        assert forall|i: int, j: int, k: int, o1: Ordering, o2: Ordering, o3: Ordering|
            #![trigger call_ensures(rank, (&ids[i], &ids[j]), o1), call_ensures(rank, (&ids[j], &ids[k]), o2),
                call_ensures(rank, (&ids[i], &ids[k]), o3)]
            0 <= i < ids.len() && 0 <= j < ids.len() && 0 <= k < ids.len()
                && call_ensures(rank, (&ids[i], &ids[j]), o1) && call_ensures(rank, (&ids[j], &ids[k]), o2)
                && call_ensures(rank, (&ids[i], &ids[k]), o3) && o1 != Ordering::Greater && o2 != Ordering::Greater
            implies o3 != Ordering::Greater && (o1 == Ordering::Less || o2 == Ordering::Less ==> o3 == Ordering::Less) by {
            let (a, b, c) = (ids[i]@, ids[j]@, ids[k]@);
            lex::order(a, b);
            lex::order(b, c);
            lex::order(a, c);
            lex::chained(a, b, c);
            if o1 == Ordering::Less { lex::leads(a, b, c); }
            if o2 == Ordering::Less { lex::trails(a, b, c); }
        }
        assert(vstd::std_specs::slice::cmp_fn_total_on(rank, ids));
    }
    keys.as_mut_slice().sort_unstable_by(rank);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|page: Seq<[u8; 16]>| #[trigger] reads_page(rows, id_at, page) implies {
            &&& keys@.to_multiset() == page.to_multiset()
            &&& forall|row: int| 0 <= row < page.len() ==> holds(keys@, #[trigger] page[row]@)
        } by {
            assert forall|r: int| 0 <= r < rows implies raw[r] == page[r] by {
                assert(call_ensures(id_at, (r as usize,), Ok::<[u8; 16], E>(raw[r])));
            }
            assert(raw =~= page);
            page.to_multiset_ensures();
            keys@.to_multiset_ensures();
            assert forall|row: int| 0 <= row < page.len() implies holds(keys@, #[trigger] page[row]@) by {
                assert(page.contains(page[row]));
                assert(keys@.to_multiset().count(page[row]) > 0);
                assert(keys@.contains(page[row]));
                let at = choose|at: int| 0 <= at < keys@.len() && keys@[at] == page[row];
                assert(keys@[at]@ == page[row]@);
            }
        }
    }
    Ok(keys)
}

/// Whether the keys never descend. A repeated key is another version of its entity.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ascending(keys@)))]
pub(crate) fn in_order(keys: &[[u8; 16]]) -> bool {
    let mut i = 1usize;
    #[cfg(verus_keep_ghost)]
    proof! { if keys@.len() > 0 { lex::order(keys@[0]@, keys@[0]@); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= i,
            i <= keys@.len() || i == 1,
            forall|a: int, b: int| 0 <= a <= b < i && b < keys@.len() ==> !lex::before(#[trigger] keys@[b]@, #[trigger] keys@[a]@),
        decreases keys@.len() - i,
    ))]
    while i < keys.len() {
        if less(&keys[i], &keys[i - 1]) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(lex::before(keys@[i as int]@, keys@[i - 1]@)); }
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|a: int, b: int| 0 <= a <= b < i + 1 && b < keys@.len()
                implies !lex::before(#[trigger] keys@[b]@, #[trigger] keys@[a]@) by {
                if b == i {
                    if a == i { lex::order(keys@[a]@, keys@[a]@); } else { lex::chained(keys@[a]@, keys@[i - 1]@, keys@[i as int]@); }
                }
            }
        }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left@ == right@)))]
fn same(left: &[u8; 16], right: &[u8; 16]) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { lex::order(left@, right@); }
    !less(left, right) && !less(right, left)
}

/// Whether the block is the one that an entry of a directory describes: `rows` ids, one at least, which never descend from
/// `first` to `last`. A read passes over the block by those three alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fenced(keys@, rows as int, first@, last@)))]
pub(crate) fn is_fenced(keys: &[[u8; 16]], rows: usize, first: &[u8; 16], last: &[u8; 16]) -> bool {
    if rows == 0 || keys.len() != rows { return false; }
    same(&keys[0], first) && same(&keys[rows - 1], last) && in_order(keys)
}

/// The first key at or after `from` that is not below `key`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ascending(keys@), from <= keys@.len(),
    ensures
        from <= out <= keys@.len(),
        forall|i: int| from <= i < out ==> lex::before(#[trigger] keys@[i]@, key@),
        forall|i: int| out <= i < keys@.len() ==> !lex::before(#[trigger] keys@[i]@, key@),
))]
fn seek(keys: &[[u8; 16]], from: usize, key: &[u8; 16]) -> usize {
    // Two lists with close neighbours step one key at a time.
    let near = from < keys.len() && !less(&keys[from], key);
    let to = if near { from } else { keys.len() };
    #[cfg(verus_keep_ghost)]
    proof! {
        if near {
            assert forall|i: int| from <= i < keys@.len() implies !lex::before(#[trigger] keys@[i]@, key@) by {
                lex::chained(key@, keys@[from as int]@, keys@[i]@);
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int, j: int| from <= i < j < to && lex::before(#[trigger] keys@[j]@, key@)
            implies lex::before(#[trigger] keys@[i]@, key@) by {
            lex::trails(keys@[i]@, keys@[j]@, key@);
        }
    }
    let test = {
        #[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == lex::before(item@, key@)))]
        |item: &[u8; 16]| -> bool { less(item, key) }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|item: [u8; 16]| lex::before(item@, key@)) }
    let at = cut::partition_within(keys, from, to, test);
    at
}

/// The rows of `key` from the cursor on, advancing past all of them even across a gap.
/// Strictly increasing probes leave only lesser keys behind the cursor.
///
/// The steps double until one reaches the key, and a bisection of the last step ends the search.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ascending(keys@), *old(cursor) <= keys@.len(),
    ensures
        *old(cursor) <= out.start <= out.end <= keys@.len(),
        *final(cursor) == out.end,
        forall|i: int| *old(cursor) <= i < out.start ==> lex::before(#[trigger] keys@[i]@, key@),
        forall|i: int| out.start <= i < out.end ==> #[trigger] keys@[i]@ == key@,
        forall|i: int| out.end <= i < keys@.len() ==> lex::before(key@, #[trigger] keys@[i]@),
))]
pub(crate) fn rows_of(keys: &[[u8; 16]], cursor: &mut usize, key: &[u8; 16]) -> std::ops::Range<usize> {
    let from = *cursor;
    let mut low = from;
    let mut step = 1usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            ascending(keys@), from <= low <= keys@.len(), 1 <= step, step <= keys@.len() || step == 1,
            forall|i: int| from <= i < low ==> lex::before(#[trigger] keys@[i]@, key@),
        ensures step <= keys@.len() - low ==> !lex::before(keys@[low + step - 1]@, key@),
        decreases keys@.len() - low,
    ))]
    while step <= keys.len() - low && less(&keys[low + step - 1], key) {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| from <= i < low + step implies lex::before(#[trigger] keys@[i]@, key@) by {
                if i >= low { lex::trails(keys@[i]@, keys@[low + step - 1]@, key@); }
            }
        }
        low += step;
        if step <= keys.len() / 2 { step *= 2; }
    }
    let high = if step <= keys.len() - low { low + step - 1 } else { keys.len() };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| high <= i < keys@.len() implies !lex::before(#[trigger] keys@[i]@, key@) by {
            lex::chained(key@, keys@[high as int]@, keys@[i]@);
        }
        assert forall|i: int, j: int| low <= i < j < high && lex::before(#[trigger] keys@[j]@, key@)
            implies lex::before(#[trigger] keys@[i]@, key@) by {
            lex::trails(keys@[i]@, keys@[j]@, key@);
        }
    }
    let test = {
        #[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == lex::before(item@, key@)))]
        |item: &[u8; 16]| -> bool { less(item, key) }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|item: [u8; 16]| lex::before(item@, key@)) }
    let start = cut::partition_within(keys, low, high, test);
    let mut end = start;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            ascending(keys@), start <= end <= keys@.len(),
            forall|i: int| start <= i < keys@.len() ==> !lex::before(#[trigger] keys@[i]@, key@),
            forall|i: int| start <= i < end ==> #[trigger] keys@[i]@ == key@,
        ensures end < keys@.len() ==> lex::before(key@, keys@[end as int]@),
        decreases keys@.len() - end,
    ))]
    while end < keys.len() && !less(key, &keys[end]) {
        #[cfg(verus_keep_ghost)]
        proof! { lex::order(key@, keys@[end as int]@); }
        end += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| end <= i < keys@.len() implies lex::before(key@, #[trigger] keys@[i]@) by {
            lex::leads(key@, keys@[end as int]@, keys@[i]@);
        }
    }
    *cursor = end;
    start..end
}

/// [`seek`] in a selection.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires selected(probes@), from <= probes@.len(),
    ensures
        from <= out <= probes@.len(),
        forall|i: int| from <= i < out ==> lex::before(#[trigger] probes@[i].0@, key@),
        forall|i: int| out <= i < probes@.len() ==> !lex::before(#[trigger] probes@[i].0@, key@),
))]
fn seek_probe(probes: &[Iid], from: usize, key: &[u8; 16]) -> usize {
    let near = from < probes.len() && !less(&probes[from].0, key);
    let to = if near { from } else { probes.len() };
    #[cfg(verus_keep_ghost)]
    proof! {
        if near {
            assert forall|i: int| from <= i < probes@.len() implies !lex::before(#[trigger] probes@[i].0@, key@) by {
                lex::chained(key@, probes@[from as int].0@, probes@[i].0@);
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int, j: int| from <= i < j < to && lex::before(#[trigger] probes@[j].0@, key@)
            implies lex::before(#[trigger] probes@[i].0@, key@) by {
            lex::trails(probes@[i].0@, probes@[j].0@, key@);
        }
    }
    let test = {
        #[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == lex::before(item.0@, key@)))]
        |item: &Iid| -> bool { less(&item.0, key) }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|item: Iid| lex::before(item.0@, key@)) }
    let at = cut::partition_within(probes, from, to, test);
    at
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ascending(keys@),
    ensures out == holds(keys@, key@),
))]
pub(crate) fn contains(keys: &[[u8; 16]], key: &[u8; 16]) -> bool {
    let at = seek(keys, 0, key);
    let found = at < keys.len() && !less(key, &keys[at]);
    #[cfg(verus_keep_ghost)]
    proof! {
        if found {
            lex::order(keys@[at as int]@, key@);
            assert(keys@[at as int]@ == key@);
        } else {
            assert forall|i: int| 0 <= i < keys@.len() implies #[trigger] keys@[i]@ != key@ by {
                if i < at { lex::order(keys@[i]@, key@); } else { lex::leads(key@, keys@[at as int]@, keys@[i]@); }
            }
        }
    }
    found
}

/// Whether a key lies between `lower` and `upper`, both included.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ascending(keys@),
    ensures out == exists|i: int| 0 <= i < keys@.len()
        && !lex::before(#[trigger] keys@[i]@, lower@) && !lex::before(upper@, keys@[i]@),
))]
pub(crate) fn meets(keys: &[[u8; 16]], lower: &[u8; 16], upper: &[u8; 16]) -> bool {
    let at = seek(keys, 0, lower);
    let found = at < keys.len() && !less(upper, &keys[at]);
    #[cfg(verus_keep_ghost)]
    proof! {
        if found {
            assert(!lex::before(keys@[at as int]@, lower@) && !lex::before(upper@, keys@[at as int]@));
        } else {
            assert forall|i: int| 0 <= i < keys@.len()
                implies lex::before(#[trigger] keys@[i]@, lower@) || lex::before(upper@, keys@[i]@) by {
                if i >= at { lex::leads(upper@, keys@[at as int]@, keys@[i]@); }
            }
        }
    }
    found
}

/// Whether the block holds a selected id. A selection can span many pages, so both sides skip what the other passes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ascending(keys@), selected(probes@),
    ensures out == exists|j: int| 0 <= j < probes@.len() && holds(keys@, #[trigger] probes@[j].0@),
))]
pub fn intersects(keys: &[[u8; 16]], probes: &[Iid]) -> bool {
    let (mut i, mut j) = (0usize, 0usize);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            ascending(keys@), selected(probes@), i <= keys@.len(), j <= probes@.len(),
            forall|a: int, b: int| 0 <= a < i && 0 <= b < probes@.len() ==> #[trigger] keys@[a]@ != #[trigger] probes@[b].0@,
            forall|a: int, b: int| 0 <= a < keys@.len() && 0 <= b < j ==> #[trigger] keys@[a]@ != #[trigger] probes@[b].0@,
        decreases probes@.len() - j,
    ))]
    while i < keys.len() && j < probes.len() {
        let probe = &probes[j].0;
        let at = seek(keys, i, probe);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|a: int, b: int| 0 <= a < at && 0 <= b < probes@.len()
                implies #[trigger] keys@[a]@ != #[trigger] probes@[b].0@ by {
                if a >= i && b >= j { lex::leads(keys@[a]@, probe@, probes@[b].0@); }
            }
        }
        i = at;
        if i < keys.len() {
            if !less(probe, &keys[i]) {
                #[cfg(verus_keep_ghost)]
                proof! {
                    lex::order(keys@[i as int]@, probe@);
                    assert(keys@[i as int]@ == probes@[j as int].0@);
                    assert(holds(keys@, probes@[j as int].0@));
                }
                return true;
            }
            let next = seek_probe(probes, j + 1, &keys[i]);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|a: int, b: int| 0 <= a < keys@.len() && 0 <= b < next
                    implies #[trigger] keys@[a]@ != #[trigger] probes@[b].0@ by {
                    if a >= i && b >= j { lex::leads(probes@[b].0@, keys@[i as int]@, keys@[a]@); }
                }
            }
            j = next;
        } else {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|b: int| 0 <= b < probes@.len() implies !holds(keys@, #[trigger] probes@[b].0@) by {}
            }
            return false;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|b: int| 0 <= b < probes@.len() implies !holds(keys@, #[trigger] probes@[b].0@) by {}
    }
    false
}

/// Whether a selected id lies between `first` and `last`, both included.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires selected(probes@),
    ensures out == exists|i: int| 0 <= i < probes@.len()
        && !lex::before((#[trigger] probes@[i]).0@, first.0@) && !lex::before(last.0@, probes@[i].0@),
))]
pub fn selection_meets(probes: &[Iid], first: &Iid, last: &Iid) -> bool {
    let at = seek_probe(probes, 0, &first.0);
    let found = at < probes.len() && !less(&last.0, &probes[at].0);
    #[cfg(verus_keep_ghost)]
    proof! {
        if found {
            assert(!lex::before(probes@[at as int].0@, first.0@) && !lex::before(last.0@, probes@[at as int].0@));
        } else {
            assert forall|i: int| 0 <= i < probes@.len()
                implies lex::before((#[trigger] probes@[i]).0@, first.0@) || lex::before(last.0@, probes@[i].0@) by {
                if i >= at { lex::leads(last.0@, probes@[at as int].0@, probes@[i].0@); }
            }
        }
    }
    found
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> SelectionWalk<'a> {
    /// The walk for rows from `lower` on.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires selected(probes@),
        ensures out.selection() == probes@, out.reaches(lower.0@),
    ))]
    pub fn from(probes: &'a [Iid], lower: &Iid) -> Self {
        let at = seek_probe(probes, 0, &lower.0);
        Self { probes, at }
    }

    /// The first candidate still in play. After a miss, an ordered page can seek to
    /// this IID without examining the rows between it and the missed IID.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> self.cursor() < self.selection().len(),
        out matches Some(iid) ==> iid == self.selection()[self.cursor()],
    ))]
    pub fn next_candidate(&self) -> Option<Iid> {
        if self.at < self.probes.len() { Some(self.probes[self.at]) } else { None }
    }

    /// Whether the selection holds `id`. No later question names a lower id.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).reaches(id.0@),
        ensures
            out == exists|i: int| 0 <= i < old(self).selection().len() && (#[trigger] old(self).selection()[i]).0@ == id.0@,
            final(self).selection() == old(self).selection(),
            forall|later: Seq<u8>| !lex::before(later, id.0@) ==> #[trigger] final(self).reaches(later),
    ))]
    pub fn holds(&mut self, id: &Iid) -> bool {
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.probes@ == old(self).probes@, selected(self.probes@), self.at <= self.probes@.len(),
                forall|i: int| 0 <= i < self.at ==> lex::before(#[trigger] self.probes@[i].0@, id.0@),
            decreases self.probes@.len() - self.at,
        ))]
        while self.at < self.probes.len() && less(&self.probes[self.at].0, &id.0) { self.at += 1; }
        let found = self.at < self.probes.len() && !less(&id.0, &self.probes[self.at].0);
        #[cfg(verus_keep_ghost)]
        proof! {
            let at = self.at as int;
            if found {
                lex::order(self.probes@[at].0@, id.0@);
                assert(old(self).selection()[at].0@ == id.0@);
            } else {
                assert forall|i: int| 0 <= i < self.probes@.len() implies (#[trigger] self.probes@[i]).0@ != id.0@ by {
                    if i < at { lex::order(self.probes@[i].0@, id.0@); } else { lex::leads(id.0@, self.probes@[at].0@, self.probes@[i].0@); }
                }
            }
            assert forall|later: Seq<u8>| !lex::before(later, id.0@) implies #[trigger] self.reaches(later) by {
                assert forall|i: int| 0 <= i < self.at implies lex::before(#[trigger] self.probes@[i].0@, later) by {
                    lex::leads(self.probes@[i].0@, id.0@, later);
                }
            }
        }
        found
    }
}

/// Whether one of the intervals `spans` holds an id between `first` and `last`, both included.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires disjoint(spans@),
    ensures out == exists|i: int| 0 <= i < spans@.len()
        && !lex::before((#[trigger] spans@[i]).1.0@, first.0@) && !lex::before(last.0@, spans@[i].0.0@),
))]
pub fn intervals_meet(spans: &[(Iid, Iid)], first: &Iid, last: &Iid) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int, j: int| 0 <= i < j < spans@.len() && lex::before((#[trigger] spans@[j]).1.0@, first.0@)
            implies lex::before((#[trigger] spans@[i]).1.0@, first.0@) by {
            lex::leads(spans@[i].1.0@, spans@[j].0.0@, spans@[j].1.0@);
            lex::transitive(spans@[i].1.0@, spans@[j].1.0@, first.0@);
        }
    }
    let test = {
        #[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == lex::before(span.1.0@, first.0@)))]
        |span: &(Iid, Iid)| -> bool { less(&span.1.0, &first.0) }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|span: (Iid, Iid)| lex::before(span.1.0@, first.0@)) }
    let low = cut::partition_point(spans, test);
    let found = low < spans.len() && !less(&last.0, &spans[low].0.0);
    #[cfg(verus_keep_ghost)]
    proof! {
        let at = low as int;
        if found {
            assert(!lex::before(spans@[at].1.0@, first.0@) && !lex::before(last.0@, spans@[at].0.0@));
        } else {
            assert forall|i: int| 0 <= i < spans@.len()
                implies lex::before((#[trigger] spans@[i]).1.0@, first.0@) || lex::before(last.0@, spans@[i].0.0@) by {
                if i > at {
                    lex::trails(spans@[at].0.0@, spans@[at].1.0@, spans@[i].0.0@);
                    lex::transitive(last.0@, spans@[at].0.0@, spans@[i].0.0@);
                }
            }
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(n: u8) -> [u8; 16] { let mut key = [0; 16]; key[15] = n; key }

    #[test]
    fn a_block_answers_as_a_scan_of_its_keys_does() {
        for mask in 0u16..256 {
            for repeated in [1, 3] {
                let keys: Vec<_> = (0..8u8).filter(|n| mask >> n & 1 == 1).flat_map(|n| vec![key(2 * n + 1); repeated]).collect();
                assert!(in_order(&keys));
                let mut cursor = 0;
                for lower in 0..18 {
                    let start = keys.partition_point(|held| *held < key(lower));
                    let end = keys.partition_point(|held| *held <= key(lower));
                    assert_eq!(rows_of(&keys, &mut cursor, &key(lower)), start..end);
                    assert_eq!(cursor, end);
                    assert_eq!(contains(&keys, &key(lower)), keys.contains(&key(lower)));
                    for upper in 0..18 {
                        let within = keys.iter().any(|held| *held >= key(lower) && *held <= key(upper));
                        assert_eq!(meets(&keys, &key(lower), &key(upper)), within, "{keys:?} {lower} {upper}");
                    }
                }
                for wanted in 0u16..256 {
                    let probes: Vec<_> = (0..8u8).filter(|n| wanted >> n & 1 == 1).map(|n| Iid(key(3 * n))).collect();
                    let scanned = probes.iter().any(|probe| keys.contains(&probe.0));
                    assert_eq!(intersects(&keys, &probes), scanned, "{keys:?} {probes:?}");
                }
            }
        }
    }

    #[test]
    fn a_selection_meets_what_a_scan_of_its_ids_does() {
        let id = |n| Iid(key(n));
        for mask in 0u16..256 {
            let held: Vec<u8> = (0..8u8).filter(|n| mask >> n & 1 == 1).map(|n| 2 * n + 1).collect();
            let probes: Vec<_> = held.iter().map(|&n| id(n)).collect();
            // Each run of set bits is one interval, so no interval touches the next.
            let mut spans: Vec<(u8, u8)> = Vec::new();
            for &n in &held {
                match spans.last_mut() {
                    Some(span) if span.1 + 2 == n => span.1 = n,
                    _ => spans.push((n, n)),
                }
            }
            let intervals: Vec<_> = spans.iter().map(|&(lo, hi)| (id(lo), id(hi))).collect();
            for first in 0..18 {
                let mut walk = SelectionWalk::from(&probes, &id(first));
                for row in first..18 {
                    for _ in 0..2 { assert_eq!(walk.holds(&id(row)), held.contains(&row), "{held:?} {first} {row}"); }
                }
                for last in first..18 {
                    assert_eq!(selection_meets(&probes, &id(first), &id(last)),
                        held.iter().any(|n| (first..=last).contains(n)), "{held:?} {first} {last}");
                    assert_eq!(intervals_meet(&intervals, &id(first), &id(last)),
                        spans.iter().any(|&(lo, hi)| first <= hi && lo <= last), "{spans:?} {first} {last}");
                }
            }
        }
    }

    #[test]
    fn a_new_block_has_the_id_of_every_row_as_often_as_its_page() {
        let mut high = [0; 16];
        high[0] = 0x80;
        for page in [vec![], vec![key(7)], vec![key(9), high, key(1), key(9), [255; 16], key(0), key(1), key(9)]] {
            let keys = of_page(page.len(), |row| Ok::<_, ()>(page[row])).unwrap();
            let mut sorted = page.clone();
            sorted.sort();
            assert_eq!(keys, sorted);
            assert!(in_order(&keys) && page.iter().all(|id| contains(&keys, id)));
        }
        assert_eq!(of_page(3, |row| if row == 1 { Err(row) } else { Ok(key(0)) }), Err(1));
    }

    #[test]
    fn a_block_is_the_one_described_only_with_its_count_and_both_of_its_ends() {
        let keys = [key(2), key(2), key(5)];
        assert!(super::is_fenced(&keys, 3, &key(2), &key(5)));
        assert!(!super::is_fenced(&keys, 2, &key(2), &key(5)) && !super::is_fenced(&[], 0, &key(2), &key(5)));
        assert!(!super::is_fenced(&keys, 3, &key(1), &key(5)) && !super::is_fenced(&keys, 3, &key(2), &key(4)));
        assert!(!super::is_fenced(&[key(2), key(6), key(5)], 3, &key(2), &key(5)));
    }

    #[test]
    fn a_block_out_of_order_is_refused() {
        assert!(in_order(&[]) && in_order(&[key(2)]) && in_order(&[key(2), key(2), key(3)]));
        assert!(!in_order(&[key(2), key(1)]) && !in_order(&[key(1), key(3), key(2)]));
        let mut high = [0; 16];
        high[0] = 0x80;
        assert!(in_order(&[key(255), high]) && !in_order(&[high, key(255)]), "bytes are unsigned");
    }
}
