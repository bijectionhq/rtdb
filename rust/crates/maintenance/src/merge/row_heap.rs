#![allow(unexpected_cfgs)]

use rtdb_value::algebra::heap;

#[cfg(verus_keep_ghost)]
use vstd::multiset::Multiset;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) type Head = (usize, usize);
pub(crate) type Key = (u128, i64, (u128, u64), usize, usize, usize);

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn ordered_keys(left: Key, right: Key) -> bool {
        if left.0 != right.0 { left.0 < right.0 }
        else if left.1 != right.1 { left.1 > right.1 }
        else if left.2.0 != right.2.0 { left.2.0 > right.2.0 }
        else if left.2.1 != right.2.1 { left.2.1 > right.2.1 }
        else if left.3 != right.3 { left.3 < right.3 }
        else if left.4 != right.4 { left.4 < right.4 }
        else { left.5 <= right.5 }
    }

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
        forall|i: int| 0 < i < end && i < page.len() ==> ordered_keys(page[i - 1], #[trigger] page[i])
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
            no_later: |left: Key, right: Key| ordered_keys(left, right),
        }
    }

    pub proof fn row_order_is_lawful(pages: Seq<Seq<Key>>)
        ensures heap::lawful(row_order(pages)),
    {
        reveal(heap::lawful);
        let no_later = row_order(pages).no_later;
        assert forall|a: Key, b: Key| #[trigger] no_later(a, b) || #[trigger] no_later(b, a) by {
            assert(ordered_keys(a, b) || ordered_keys(b, a));
        }
        assert forall|a: Key, b: Key, c: Key| #[trigger] no_later(a, b) && #[trigger] no_later(b, c)
            implies no_later(a, c) by {
            assert(ordered_keys(a, b) && ordered_keys(b, c));
            assert(ordered_keys(a, c));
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
        all_heads(heads, |candidate: Head| ordered_keys(rank(pages, heads[0]), rank(pages, candidate)))
    }

    proof fn heap_has_minimum(heads: Seq<Head>, pages: Seq<Seq<Key>>)
        requires ordered_from(heads, pages, 0),
        ensures minimum(heads, pages),
    {
        assert forall|i: int| 0 <= i < heads.len()
            implies ordered_keys(rank(pages, heads[0]), rank(pages, #[trigger] heads[i])) by {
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
    ensures out == !ordered_keys(right, left),
))]
pub(super) fn precedes(left: Key, right: Key) -> bool {
    if left.0 != right.0 { return left.0 < right.0; }
    if left.1 != right.1 { return left.1 > right.1; }
    if left.2.0 != right.2.0 { return left.2.0 > right.2.0; }
    if left.2.1 != right.2.1 { return left.2.1 > right.2.1; }
    if left.3 != right.3 { return left.3 < right.3; }
    if left.4 != right.4 { return left.4 < right.4; }
    left.5 < right.5
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires page_count == pages@.len(), readable_lengths(length_of, pages@), readable(key_of, pages@),
    ensures
        out.is_some() == ordered_pages(pages@, pages@.len() as int),
        out.is_some() ==> initialized(out.unwrap()@, pages@, pages@.len() as int)
            && valid_heads(out.unwrap()@, pages@)
            && ordered_from(out.unwrap()@, pages@, 0)
            && minimum(out.unwrap()@, pages@),
))]
pub(super) fn from_pages<L: Fn(usize) -> usize, K: Fn(Head) -> Key + Copy>(page_count: usize,
    length_of: L, key_of: K, #[cfg(verus_keep_ghost)] pages: Ghost<Seq<Seq<Key>>>) -> Option<Vec<Head>> {
    let mut heads = Vec::new();
    let mut stream = 0;
    #[cfg(verus_keep_ghost)]
    proof! { heads@.to_multiset_ensures(); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            page_count == pages@.len(), stream <= page_count,
            readable_lengths(length_of, pages@), readable(key_of, pages@),
            initialized(heads@, pages@, stream as int), valid_heads(heads@, pages@),
            ordered_pages(pages@, stream as int),
        decreases page_count - stream,
    ))]
    while stream < page_count {
        let length = length_of(stream);
        let mut row = 1;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                stream < page_count == pages@.len(),
                length == pages@[stream as int].len(),
                1 <= row && (row <= length || length == 0),
                readable(key_of, pages@), ordered_rows(pages@[stream as int], row as int),
            decreases length as int - row,
        ))]
        while row < length {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(valid_head(pages@, (stream, row)));
                assert(valid_head(pages@, (stream, (row - 1) as usize)));
            }
            let previous = key_of((stream, row - 1));
            let current = key_of((stream, row));
            if precedes(current, previous) {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(!ordered_keys(pages@[stream as int][row as int - 1], pages@[stream as int][row as int]));
                    assert(!ordered_rows(pages@[stream as int], length as int));
                }
                return None;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|i: int| 0 < i < row as int + 1 && i < length
                    implies ordered_keys(pages@[stream as int][i - 1], #[trigger] pages@[stream as int][i]) by {
                    if i < row { assert(ordered_keys(pages@[stream as int][i - 1], pages@[stream as int][i])); }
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
            assert forall|h: Head| #[trigger] heads@.to_multiset().count(h) ==
                if h.0 <= stream && pages@[h.0 as int].len() > 0 && h.1 == 0 { 1nat } else { 0nat } by {
                assert(previous_heads.to_multiset().count(h) ==
                    if h.0 < stream && pages@[h.0 as int].len() > 0 && h.1 == 0 { 1nat } else { 0nat });
            }
            assert forall|i: int| 0 <= i < heads@.len() implies valid_head(pages@, #[trigger] heads@[i]) by {
                if i < previous_heads.len() { assert(valid_head(pages@, previous_heads[i])); }
            }
            assert forall|s: int| 0 <= s <= stream
                implies ordered_rows(#[trigger] pages@[s], pages@[s].len() as int) by {
                if s == stream { assert(ordered_rows(pages@[s], length as int)); }
            }
        }
        stream += 1;
    }
    let before = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !ordered_keys(right, left)))]
        |left: Key, right: Key| -> bool { precedes(left, right) }
    };
    #[cfg(verus_keep_ghost)]
    proof! { row_order_is_lawful(pages@); }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(row_order(pages@)) }
    heap::arrange(&mut heads, key_of, before);
    #[cfg(verus_keep_ghost)]
    proof! { heap_has_minimum(heads@, pages@); }
    Some(heads)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        old(heads)@.len() > 0,
        readable(key_of, pages@),
        valid_heads(old(heads)@, pages@),
        ordered_from(old(heads)@, pages@, 0),
        page_length == pages@[old(heads)@[0].0 as int].len(),
    ensures
        out == old(heads)@[0],
        minimum(old(heads)@, pages@),
        final(heads)@.to_multiset() =~= remaining_heads(old(heads)@, page_length as nat),
        valid_heads(final(heads)@, pages@),
        ordered_from(final(heads)@, pages@, 0),
        minimum(final(heads)@, pages@),
))]
pub(super) fn take_minimum<K: Fn(Head) -> Key + Copy>(heads: &mut Vec<Head>, page_length: usize, key_of: K,
    #[cfg(verus_keep_ghost)] pages: Ghost<Seq<Seq<Key>>>) -> Head {
    let root = heads[0];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(valid_head(pages@, heads@[0]));
        heap_has_minimum(heads@, pages@);
        row_order_is_lawful(pages@);
    }
    let next = if root.1 + 1 == page_length { None } else { Some((root.0, root.1 + 1)) };
    let before = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !ordered_keys(right, left)))]
        |left: Key, right: Key| -> bool { precedes(left, right) }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(row_order(pages@)) }
    let result = heap::replace_least(heads, next, key_of, before);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(heads@.to_multiset() =~= remaining_heads(old(heads)@, page_length as nat));
        assert forall|i: int| 0 <= i < heads@.len() implies valid_head(pages@, #[trigger] heads@[i]) by {
            assert((row_order(pages@).valid)(heads@[i]));
        }
        heap_has_minimum(heads@, pages@);
    }
    result
}
