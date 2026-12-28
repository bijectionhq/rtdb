#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::{algebra::heap, time::row_rank::{RowRank, precedes}};

#[cfg(verus_keep_ghost)]
use vstd::multiset::Multiset;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::time::row_rank::{no_later, one_order};

pub(super) type Head = (usize, usize);
/// A merge writes rows in the order in which a read takes them.
pub(crate) type Key = RowRank;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn valid_head(pages: Seq<Seq<Key>>, head: Head) -> bool {
        head.0 < pages.len() && head.1 < pages[head.0 as int].len()
    }

    pub open spec fn rank(pages: Seq<Seq<Key>>, head: Head) -> Key {
        pages[head.0 as int][head.1 as int]
    }

    pub open spec fn readable<K: Fn(Head) -> Key>(key_of: K, pages: Seq<Seq<Key>>) -> bool {
        &&& forall|head: Head| valid_head(pages, head) ==> #[trigger] call_requires(key_of, (head,))
        &&& forall|head: Head, result: Key| valid_head(pages, head) && #[trigger] call_ensures(key_of, (head,), result)
            ==> result == rank(pages, head)
    }

    pub open spec fn readable_lengths<L: Fn(usize) -> usize>(length_of: L, pages: Seq<Seq<Key>>) -> bool {
        &&& forall|stream: usize| stream < pages.len() ==> #[trigger] call_requires(length_of, (stream,))
        &&& forall|stream: usize, length: usize| stream < pages.len() && #[trigger] call_ensures(length_of, (stream,), length)
            ==> length == pages[stream as int].len()
    }

    pub open spec fn ordered_rows(page: Seq<Key>, end: int) -> bool {
        forall|i: int| 0 < i < end && i < page.len() ==> no_later(page[i - 1], #[trigger] page[i])
    }

    pub open spec fn ordered_pages(pages: Seq<Seq<Key>>, end: int) -> bool {
        forall|stream: int| 0 <= stream < end ==> ordered_rows(#[trigger] pages[stream], pages[stream].len() as int)
    }

    pub open spec fn initialized(heads: Seq<Head>, pages: Seq<Seq<Key>>, end: int) -> bool {
        forall|head: Head| #[trigger] heads.to_multiset().count(head) ==
            if head.0 < end && pages[head.0 as int].len() > 0 && head.1 == 0 { 1nat } else { 0nat }
    }

    pub open spec fn valid_heads(heads: Seq<Head>, pages: Seq<Seq<Key>>) -> bool {
        forall|i: int| 0 <= i < heads.len() ==> valid_head(pages, #[trigger] heads[i])
    }

    /// The keys of the heads that stand on a row of a page.
    pub open spec fn row_order(pages: Seq<Seq<Key>>) -> heap::Order<Head, Key> {
        heap::Order {
            valid: |head: Head| valid_head(pages, head),
            key: |head: Head| rank(pages, head),
            no_later: |left: Key, right: Key| no_later(left, right),
        }
    }

    pub proof fn row_order_is_lawful(pages: Seq<Seq<Key>>)
        ensures heap::lawful(row_order(pages)),
    {
        reveal(heap::lawful);
        let before = row_order(pages).no_later;
        assert forall|a: Key, b: Key| #[trigger] before(a, b) || #[trigger] before(b, a) by {
            one_order(a, b, a);
        }
        assert forall|a: Key, b: Key, c: Key| #[trigger] before(a, b) && #[trigger] before(b, c)
            implies before(a, c) by {
            one_order(a, b, c);
        }
    }

    pub open spec fn ordered_from(heads: Seq<Head>, pages: Seq<Seq<Key>>, start: int) -> bool {
        heap::ordered_from(row_order(pages), heads, start)
    }

    // lean-link: compaction_heap = RTDB.Repr.Heap.everyHead
    pub open spec fn all_heads<T>(active: Seq<T>, acceptable: spec_fn(T) -> bool) -> bool {
        forall|i: int| 0 <= i < active.len() ==> acceptable(#[trigger] active[i])
    }

    pub open spec fn minimum(heads: Seq<Head>, pages: Seq<Seq<Key>>) -> bool {
        all_heads(heads, |candidate: Head| no_later(rank(pages, heads[0]), rank(pages, candidate)))
    }

    proof fn heap_has_minimum(heads: Seq<Head>, pages: Seq<Seq<Key>>)
        requires ordered_from(heads, pages, 0),
        ensures minimum(heads, pages),
    {
        assert forall|i: int| 0 <= i < heads.len()
            implies no_later(rank(pages, heads[0]), rank(pages, #[trigger] heads[i])) by {
            row_order_is_lawful(pages);
            heap::root_is_least(row_order(pages), heads);
            assert(heap::no_later(row_order(pages), heads[0], heads[i]));
        }
    }

    pub open spec fn remaining_heads(heads: Seq<Head>, page_length: nat) -> Multiset<Head> {
        let root = heads[0];
        let others = heads.to_multiset().remove(root);
        if root.1 as int + 1 == page_length { others } else { others.insert((root.0, (root.1 + 1) as usize)) }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|stream: usize| stream < page_count ==> #[trigger] call_requires(length_of, (stream,)),
        forall|stream: usize, length: usize, row: usize|
            stream < page_count && #[trigger] call_ensures(length_of, (stream,), length) && row < length
            ==> #[trigger] call_requires(key_of, ((stream, row),)),
    ensures
        forall|pages: Seq<Seq<Key>>|
            page_count == pages.len() && #[trigger] readable_lengths(length_of, pages) && #[trigger] readable(key_of, pages) ==> {
                &&& out.is_some() == ordered_pages(pages, pages.len() as int)
                &&& out.is_some() ==> initialized(out.unwrap()@, pages, pages.len() as int)
                    && valid_heads(out.unwrap()@, pages)
                    && ordered_from(out.unwrap()@, pages, 0)
                    && minimum(out.unwrap()@, pages)
            },
))]
pub(super) fn from_pages<L: Fn(usize) -> usize, K: Fn(Head) -> Key + Copy>(page_count: usize,
    length_of: L, key_of: K) -> Option<Vec<Head>> {
    let mut heads = Vec::new();
    let mut stream = 0;
    #[cfg(verus_keep_ghost)]
    proof! { heads@.to_multiset_ensures(); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            stream <= page_count,
            forall|s: usize| s < page_count ==> #[trigger] call_requires(length_of, (s,)),
            forall|s: usize, length: usize, row: usize|
                s < page_count && #[trigger] call_ensures(length_of, (s,), length) && row < length
                ==> #[trigger] call_requires(key_of, ((s, row),)),
            forall|i: int| 0 <= i < heads@.len() ==> #[trigger] call_requires(key_of, (heads@[i],)),
            forall|pages: Seq<Seq<Key>>|
                page_count == pages.len() && #[trigger] readable_lengths(length_of, pages) && #[trigger] readable(key_of, pages) ==> {
                    &&& initialized(heads@, pages, stream as int)
                    &&& valid_heads(heads@, pages)
                    &&& ordered_pages(pages, stream as int)
                },
        decreases page_count - stream,
    ))]
    while stream < page_count {
        let length = length_of(stream);
        let mut row = 1;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                stream < page_count,
                call_ensures(length_of, (stream,), length),
                1 <= row && (row <= length || length == 0),
                forall|s: usize, len: usize, r: usize|
                    s < page_count && #[trigger] call_ensures(length_of, (s,), len) && r < len
                    ==> #[trigger] call_requires(key_of, ((s, r),)),
                forall|pages: Seq<Seq<Key>>|
                    page_count == pages.len() && #[trigger] readable_lengths(length_of, pages) && #[trigger] readable(key_of, pages)
                    ==> ordered_rows(pages[stream as int], row as int),
            decreases length as int - row,
        ))]
        while row < length {
            let previous = key_of((stream, row - 1));
            let current = key_of((stream, row));
            if precedes(current, previous) {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|pages: Seq<Seq<Key>>|
                        page_count == pages.len() && #[trigger] readable_lengths(length_of, pages) && #[trigger] readable(key_of, pages)
                        implies !ordered_pages(pages, pages.len() as int) by {
                        assert(valid_head(pages, (stream, row)));
                        assert(valid_head(pages, (stream, (row - 1) as usize)));
                        assert(!no_later(pages[stream as int][row as int - 1], pages[stream as int][row as int]));
                        assert(!ordered_rows(pages[stream as int], length as int));
                    }
                }
                return None;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|pages: Seq<Seq<Key>>|
                    page_count == pages.len() && #[trigger] readable_lengths(length_of, pages) && #[trigger] readable(key_of, pages)
                    implies ordered_rows(pages[stream as int], row as int + 1) by {
                    assert(valid_head(pages, (stream, row)));
                    assert(valid_head(pages, (stream, (row - 1) as usize)));
                    assert forall|i: int| 0 < i < row as int + 1 && i < length
                        implies no_later(pages[stream as int][i - 1], #[trigger] pages[stream as int][i]) by {
                        if i < row { assert(no_later(pages[stream as int][i - 1], pages[stream as int][i])); }
                    }
                }
            }
            row += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost previous_heads = heads@; }
        if length != 0 { heads.push((stream, 0)); }
        #[cfg(verus_keep_ghost)]
        proof! {
            broadcast use vstd::multiset::group_multiset_properties;
            previous_heads.to_multiset_ensures();
            assert forall|pages: Seq<Seq<Key>>|
                page_count == pages.len() && #[trigger] readable_lengths(length_of, pages) && #[trigger] readable(key_of, pages) implies {
                &&& initialized(heads@, pages, stream as int + 1)
                &&& valid_heads(heads@, pages)
                &&& ordered_pages(pages, stream as int + 1)
            } by {
                assert forall|h: Head| #[trigger] heads@.to_multiset().count(h) ==
                    if h.0 <= stream && pages[h.0 as int].len() > 0 && h.1 == 0 { 1nat } else { 0nat } by {
                    assert(previous_heads.to_multiset().count(h) ==
                        if h.0 < stream && pages[h.0 as int].len() > 0 && h.1 == 0 { 1nat } else { 0nat });
                }
                assert forall|i: int| 0 <= i < heads@.len() implies valid_head(pages, #[trigger] heads@[i]) by {
                    if i < previous_heads.len() { assert(valid_head(pages, previous_heads[i])); }
                }
                assert forall|s: int| 0 <= s <= stream
                    implies ordered_rows(#[trigger] pages[s], pages[s].len() as int) by {
                    if s == stream { assert(ordered_rows(pages[s], length as int)); }
                }
            }
        }
        stream += 1;
    }
    let before = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !no_later(right, left)))]
        |left: Key, right: Key| -> bool { precedes(left, right) }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(row_order(Seq::empty())) }
    heap::arrange(&mut heads, key_of, before);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|pages: Seq<Seq<Key>>|
            page_count == pages.len() && #[trigger] readable_lengths(length_of, pages) && #[trigger] readable(key_of, pages) implies {
            &&& ordered_pages(pages, pages.len() as int)
            &&& initialized(heads@, pages, pages.len() as int)
            &&& valid_heads(heads@, pages)
            &&& ordered_from(heads@, pages, 0)
            &&& minimum(heads@, pages)
        } by {
            row_order_is_lawful(pages);
            assert(heap::matches_order(key_of, before, row_order(pages)));
            heap_has_minimum(heads@, pages);
        }
    }
    Some(heads)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        old(heads)@.len() > 0,
        forall|i: int| 0 <= i < old(heads)@.len() ==> #[trigger] call_requires(key_of, (old(heads)@[i],)),
        old(heads)@[0].1 < page_length,
        old(heads)@[0].1 + 1 < page_length ==> call_requires(key_of, ((old(heads)@[0].0, (old(heads)@[0].1 + 1) as usize),)),
    ensures
        out == old(heads)@[0],
        final(heads)@.to_multiset() =~= remaining_heads(old(heads)@, page_length as nat),
        forall|pages: Seq<Seq<Key>>|
            #[trigger] readable(key_of, pages)
            && valid_heads(old(heads)@, pages)
            && ordered_from(old(heads)@, pages, 0)
            && page_length == pages[old(heads)@[0].0 as int].len() ==> {
                &&& minimum(old(heads)@, pages)
                &&& valid_heads(final(heads)@, pages)
                &&& ordered_from(final(heads)@, pages, 0)
                &&& minimum(final(heads)@, pages)
            },
))]
pub(super) fn take_minimum<K: Fn(Head) -> Key + Copy>(heads: &mut Vec<Head>, page_length: usize, key_of: K) -> Head {
    let root = heads[0];
    let next = if root.1 + 1 == page_length { None } else { Some((root.0, root.1 + 1)) };
    let before = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !no_later(right, left)))]
        |left: Key, right: Key| -> bool { precedes(left, right) }
    };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost original = heads@; }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(row_order(Seq::empty())) }
    let result = heap::replace_least(heads, next, key_of, before);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(heads@.to_multiset() =~= remaining_heads(original, page_length as nat));
        assert forall|pages: Seq<Seq<Key>>|
            #[trigger] readable(key_of, pages)
            && valid_heads(original, pages)
            && ordered_from(original, pages, 0)
            && page_length == pages[original[0].0 as int].len() implies {
            &&& minimum(original, pages)
            &&& valid_heads(heads@, pages)
            &&& ordered_from(heads@, pages, 0)
            &&& minimum(heads@, pages)
        } by {
            assert(valid_head(pages, original[0]));
            heap_has_minimum(original, pages);
            row_order_is_lawful(pages);
            assert(heap::matches_order(key_of, before, row_order(pages)));
            assert forall|i: int| 0 <= i < heads@.len() implies valid_head(pages, #[trigger] heads@[i]) by {
                assert((row_order(pages).valid)(heads@[i]));
            }
            heap_has_minimum(heads@, pages);
        }
    }
    result
}
