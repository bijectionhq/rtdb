#![allow(unexpected_cfgs, clippy::len_zero)]

//! Which stored keys a primary page still owes, whichever layer holds them.
//!
//! A walk visits disjoint key ranges in its direction. A source reports every key it settles, in order, and says when a
//! range is drained. These decisions are what makes "nothing before the frontier is missing" follow from that report.

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use rtdb_value::lex;
use rtdb_value::{index_key::successor, lex_native};
#[cfg(verus_keep_ghost)]
use rtdb_value::index_key::{below_successor, extends, extension_is_not_before};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a condition on a row's id places the row's key against the key of the compared id.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum KeyIs {
    At,
    Above,
    AtOrAbove,
    Below,
    AtOrBelow,
}

#[cfg(verus_keep_ghost)]
verus! {

// The order arguments below are observations of the verified byte comparator.
// lean-link: key_walk = RTDB.Read.KeyWalk.ahead
pub open spec fn directed(reverse: bool, lt: bool, gt: bool) -> bool {
    if reverse { gt } else { lt }
}

// lean-link: key_walk = RTDB.Read.KeyWalk.inside
pub open spec fn in_span(below: bool, unbounded: bool, before_end: bool) -> bool {
    !below && (unbounded || before_end)
}

// lean-link: key_walk = RTDB.Read.KeyWalk.remaining
pub open spec fn still_owed(ahead: bool, again: bool, same: bool) -> bool {
    ahead || (again && same)
}

// lean-link: key_walk = RTDB.Read.KeyWalk.disjoint
pub open spec fn disjoint_spec(bounded: bool, overlaps: bool) -> bool {
    bounded && !overlaps
}

// lean-link: key_walk = RTDB.Read.KeyWalk.openRange
pub open spec fn open_spec(unbounded: bool, ordered: bool) -> bool {
    unbounded || ordered
}

// lean-link: key_walk = RTDB.Read.KeyWalk.settled
pub open spec fn settled_spec(ahead: bool) -> bool {
    !ahead
}

// lean-link: key_walk = RTDB.Read.KeyWalk.stop
pub open spec fn leaves_keys_spec(next: nat, ranges: nat, candidates: nat, limit: nat) -> Option<bool> {
    if next < ranges && candidates <= limit { None } else { Some(next < ranges) }
}

// lean-link: key_walk = RTDB.Read.KeyWalk.finish
pub open spec fn window_end_spec(left: bool, marked: bool) -> Option<bool> {
    if left { Some(marked) } else { None }
}

/// Whether the walk meets `a` before `b`.
pub open spec fn leads(reverse: bool, a: Seq<u8>, b: Seq<u8>) -> bool {
    directed(reverse, lex::before(a, b), lex::before(b, a))
}

/// Whether the range holds `key`. An empty end leaves it unbounded.
pub open spec fn holds(range: (Seq<u8>, Seq<u8>), key: Seq<u8>) -> bool {
    in_span(lex::before(key, range.0), range.1.len() == 0, lex::before(key, range.1))
}

pub open spec fn bytes(range: (Vec<u8>, Vec<u8>)) -> (Seq<u8>, Seq<u8>) { (range.0@, range.1@) }

/// Whether the walk leaves the whole of `first` before it enters `second`.
pub open spec fn apart(reverse: bool, first: (Seq<u8>, Seq<u8>), second: (Seq<u8>, Seq<u8>)) -> bool {
    let (lower, upper) = if reverse { (second, first) } else { (first, second) };
    lower.1.len() > 0 && !lex::before(upper.0, lower.1)
}

/// Whether the page after `cursor` still owes `key`. `again` keeps the cursor's own key for its later valid slices.
pub open spec fn owed(reverse: bool, cursor: Seq<u8>, again: bool, key: Seq<u8>) -> bool {
    still_owed(leads(reverse, cursor, key), again, key == cursor)
}

impl KeyIs {
    pub(crate) open spec fn meets(self, held: Seq<u8>, key: Seq<u8>) -> bool {
        match self {
            KeyIs::At => held == key,
            KeyIs::Above => lex::before(key, held),
            KeyIs::AtOrAbove => held == key || lex::before(key, held),
            KeyIs::Below => lex::before(held, key),
            KeyIs::AtOrBelow => held == key || lex::before(held, key),
        }
    }
}

/// The keys below `key` followed by a zero byte are `key` and the keys below it.
pub proof fn below_next(key: Seq<u8>, held: Seq<u8>)
    ensures lex::before(held, key.push(0u8)) == (held == key || lex::before(held, key)),
{
    let end = key.push(0u8);
    let n = key.len() as int;
    if held == key {
        assert(lex::shared(held, end, n));
        assert(lex::smaller(held, end, n));
    }
    if lex::before(held, key) {
        let i = choose|i: int| #[trigger] lex::shared(held, key, i) && lex::smaller(held, key, i);
        assert(lex::shared(held, end, i));
        assert(lex::smaller(held, end, i));
    }
    if lex::before(held, end) {
        let i = choose|i: int| #[trigger] lex::shared(held, end, i) && lex::smaller(held, end, i);
        if i < n {
            assert(lex::shared(held, key, i));
            assert(lex::smaller(held, key, i));
        } else {
            assert(i == n && held.len() == n);
            assert(held =~= key);
        }
    }
}

/// The lesser of two bounds has the fewer keys below it.
pub proof fn nearer(a: Seq<u8>, b: Seq<u8>)
    ensures
        lex::before(a, b) ==> forall|key: Seq<u8>| #[trigger] lex::before(key, a) ==> lex::before(key, b),
        !lex::before(a, b) ==> forall|key: Seq<u8>| #[trigger] lex::before(key, b) ==> lex::before(key, a),
{
    lex::order(a, b);
    if lex::before(a, b) {
        assert forall|key: Seq<u8>| #[trigger] lex::before(key, a) implies lex::before(key, b) by {
            lex::transitive(key, a, b);
        }
    } else if a != b {
        assert forall|key: Seq<u8>| #[trigger] lex::before(key, b) implies lex::before(key, a) by {
            lex::transitive(key, b, a);
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == lex::before(a@, b@),
))]
fn precedes(a: &[u8], b: &[u8]) -> bool { matches!(lex_native::compare(a, b), Ordering::Less) }

/// Exclusive end of a single storage key, even when another id extends it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out@ == key@.push(0u8),
        forall|held: Seq<u8>| #[trigger] lex::before(held, out@) == (held == key@ || lex::before(held, key@)),
))]
pub(crate) fn after_row(key: &[u8]) -> Vec<u8> {
    let mut end = Vec::with_capacity(key.len().saturating_add(1));
    end.extend_from_slice(key);
    end.push(0);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(end@ =~= key@.push(0u8));
        assert forall|held: Seq<u8>| #[trigger] lex::before(held, end@)
            == (held == key@ || lex::before(held, key@)) by {
            below_next(key@, held);
        }
    }
    end
}

/// Whether a range ending at `lower_end` lies wholly below one starting at `upper_start`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == disjoint_spec(lower_end@.len() > 0, lex::before(upper_start@, lower_end@)),
))]
pub(crate) fn disjoint(lower_end: &[u8], upper_start: &[u8]) -> bool {
    lower_end.len() > 0 && !precedes(upper_start, lower_end)
}

/// Whether the range may hold a key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == open_spec(end@.len() == 0, lex::before(start@, end@)),
        !out ==> forall|key: Seq<u8>| !#[trigger] holds((start@, end@), key),
))]
pub(crate) fn open(start: &[u8], end: &[u8]) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { nearer(start@, end@); }
    end.len() == 0 || precedes(start, end)
}

/// Whether a source may report `key` next: in the range it walks, and past the last key it reported.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (
        holds((start@, end@), key@) && (last matches Some(at) ==> leads(reverse, at@, key@))
    ),
))]
pub(crate) fn reports(reverse: bool, start: &[u8], end: &[u8], last: Option<&[u8]>, key: &[u8]) -> bool {
    if precedes(key, start) || (end.len() > 0 && !precedes(key, end)) { return false; }
    match last {
        Some(at) => if reverse { precedes(key, at) } else { precedes(at, key) },
        None => true,
    }
}

/// Whether the walk has settled `key` by the time its last reported key is `frontier`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == settled_spec(leads(reverse, frontier@, key@)),
))]
pub(crate) fn settled(reverse: bool, frontier: &[u8], key: &[u8]) -> bool {
    if reverse { !precedes(key, frontier) } else { !precedes(frontier, key) }
}

/// The part of a range the page after the key `cursor` owes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires cursor@.len() > 0 || !reverse || again,
    ensures forall|key: Seq<u8>| #[trigger] holds(bytes(out), key)
        == (holds(bytes(range), key) && owed(reverse, cursor@, again, key)),
))]
pub(crate) fn after(reverse: bool, range: (Vec<u8>, Vec<u8>), cursor: &[u8], again: bool) -> (Vec<u8>, Vec<u8>) {
    let (start, end) = range;
    let edge = if reverse == again {
        after_row(cursor)
    } else {
        let mut edge = Vec::with_capacity(cursor.len());
        edge.extend_from_slice(cursor);
        #[cfg(verus_keep_ghost)]
        proof! { assert(edge@ =~= cursor@); }
        edge
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|key: Seq<u8>|
            #![trigger lex::before(key, edge@)]
            #![trigger owed(reverse, cursor@, again, key)]
            (if reverse { lex::before(key, edge@) } else { !lex::before(key, edge@) })
            == owed(reverse, cursor@, again, key) by {
            lex::order(key, cursor@);
        }
        nearer(edge@, end@);
        nearer(start@, edge@);
    }
    if reverse {
        if end.len() == 0 || precedes(&edge, &end) { (start, edge) } else { (start, end) }
    } else if precedes(&start, &edge) {
        (edge, end)
    } else {
        (start, end)
    }
}

/// The part of a range at or above `lower` and below `upper`. An absent bound narrows nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires upper matches Some(bound) ==> bound@.len() > 0,
    ensures forall|key: Seq<u8>| #[trigger] holds(bytes(out), key) == (
        holds(bytes(range), key)
        && (lower matches Some(bound) ==> !lex::before(key, bound@))
        && (upper matches Some(bound) ==> lex::before(key, bound@))
    ),
))]
pub(crate) fn narrow(range: (Vec<u8>, Vec<u8>), lower: Option<Vec<u8>>, upper: Option<Vec<u8>>) -> (Vec<u8>, Vec<u8>) {
    let (start, end) = range;
    let start = match lower {
        Some(bound) => {
            #[cfg(verus_keep_ghost)]
            proof! { nearer(start@, bound@); }
            if precedes(&start, &bound) { bound } else { start }
        }
        None => start,
    };
    let end = match upper {
        Some(bound) => {
            #[cfg(verus_keep_ghost)]
            proof! { nearer(bound@, end@); }
            if end.len() == 0 || precedes(&bound, &end) { bound } else { end }
        }
        None => end,
    };
    (start, end)
}

/// The keys of a range that lie against `key` as asked: none that does is lost, and none that does not is kept.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires key@.len() > 0,
    ensures forall|held: Seq<u8>| #[trigger] holds(bytes(out), held)
        == (holds(bytes(range), held) && side.meets(held, key@)),
))]
pub(crate) fn compared(range: (Vec<u8>, Vec<u8>), side: KeyIs, key: Vec<u8>) -> (Vec<u8>, Vec<u8>) {
    let (lower, upper) = match side {
        KeyIs::At => {
            let end = after_row(&key);
            (Some(key), Some(end))
        }
        KeyIs::Above => (Some(after_row(&key)), None),
        KeyIs::AtOrAbove => (Some(key), None),
        KeyIs::Below => (None, Some(key)),
        KeyIs::AtOrBelow => (None, Some(after_row(&key))),
    };
    let out = narrow(range, lower, upper);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|held: Seq<u8>| #[trigger] holds(bytes(out), held)
            == (holds(bytes(range), held) && side.meets(held, key@)) by {
            lex::order(held, key@);
            below_next(key@, held);
        }
    }
    out
}

/// The keys of a range that `prefix` begins.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|held: Seq<u8>| #[trigger] holds(bytes(out), held)
        == (holds(bytes(range), held) && extends(held, prefix@)),
))]
pub(crate) fn begun(range: (Vec<u8>, Vec<u8>), prefix: Vec<u8>) -> (Vec<u8>, Vec<u8>) {
    let end = successor(&prefix);
    let upper = if end.len() > 0 { Some(end) } else { None };
    let out = narrow(range, Some(prefix), upper);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|held: Seq<u8>| #[trigger] holds(bytes(out), held)
            == (holds(bytes(range), held) && extends(held, prefix@)) by {
            below_successor(held, prefix@);
            if extends(held, prefix@) { extension_is_not_before(held, prefix@); }
        }
    }
    out
}

/// How many bytes of a `units` entry its unit digest takes.
pub(crate) const DIGEST_BYTES: usize = 32;

/// The `units` entry of a unit on the row at storage key `key`: the unit's digest, then the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == digest@ + key@,
))]
pub(crate) fn unit_entry(digest: &[u8], key: &[u8]) -> Vec<u8> {
    let mut entry = Vec::with_capacity(digest.len().saturating_add(key.len()));
    entry.extend_from_slice(digest);
    entry.extend_from_slice(key);
    #[cfg(verus_keep_ghost)]
    proof! { assert(entry@ =~= digest@ + key@); }
    entry
}

/// The storage key of the row a `units` entry names: what follows the digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (entry@.len() > 32),
        out matches Some(key) ==> key@ == entry@.skip(32),
))]
pub(crate) fn entry_row(entry: &[u8]) -> Option<Vec<u8>> {
    if entry.len() <= DIGEST_BYTES { return None; }
    let mut key = Vec::with_capacity(entry.len() - DIGEST_BYTES);
    key.extend_from_slice(&entry[DIGEST_BYTES..entry.len()]);
    #[cfg(verus_keep_ghost)]
    proof! { assert(key@ =~= entry@.skip(32)); }
    Some(key)
}

/// Whether a walk that stopped with `next` of its `ranges` drained leaves keys behind. `None` while it may still
/// observe one: it stops only at its last range or one candidate past its limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == leaves_keys_spec(next as nat, ranges as nat, candidates as nat, limit as nat),
))]
pub(crate) fn leaves_keys(next: usize, ranges: usize, candidates: usize, limit: usize) -> Option<bool> {
    if next < ranges && candidates <= limit { return None; }
    Some(next < ranges)
}

/// How a page ends when its window holds no matching row past it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum WindowEnd {
    /// The page is the last.
    Exhausted,
    /// Keys are left, and the last key that the page looked at says where to go on.
    Partial,
    /// Keys are left and no key marks the place, so an empty page would pass for the last.
    Unmarked,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures window_end_spec(keys_left, marked) == (match out {
        WindowEnd::Exhausted => None,
        WindowEnd::Partial => Some(true),
        WindowEnd::Unmarked => Some(false),
    }),
))]
pub(crate) fn window_end(keys_left: bool, marked: bool) -> WindowEnd {
    if !keys_left { WindowEnd::Exhausted } else if marked { WindowEnd::Partial } else { WindowEnd::Unmarked }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_id_condition_only_narrows() {
        let range = |start: &[u8], end: &[u8]| (start.to_vec(), end.to_vec());
        let some = |bound: &[u8]| Some(bound.to_vec());
        assert_eq!(narrow(range(b"b", b"m"), some(b"a"), some(b"z")), range(b"b", b"m"));
        assert_eq!(narrow(range(b"b", b"m"), some(b"c"), some(b"d")), range(b"c", b"d"));
        assert_eq!(narrow(range(b"b", b""), None, some(b"d")), range(b"b", b"d"));
        assert_eq!(narrow(range(b"b", b"m"), None, None), range(b"b", b"m"));
    }

    #[test]
    fn a_condition_on_an_id_keeps_exactly_the_keys_that_meet_it() {
        let keys: [&[u8]; 6] = [b"a", b"ab", b"ab\0", b"abc", b"ac", b"b"];
        let kept = |range: &(Vec<u8>, Vec<u8>)| keys.iter().copied()
            .filter(|key| rtdb_value::index_key::KeySpan::of(range).holds(key))
            .collect::<Vec<_>>();
        let whole = || (Vec::new(), Vec::new());
        let cases: [(KeyIs, fn(&[u8]) -> bool); 5] = [
            (KeyIs::At, |key| key == b"ab".as_slice()),
            (KeyIs::Above, |key| key > b"ab".as_slice()),
            (KeyIs::AtOrAbove, |key| key >= b"ab".as_slice()),
            (KeyIs::Below, |key| key < b"ab".as_slice()),
            (KeyIs::AtOrBelow, |key| key <= b"ab".as_slice()),
        ];
        for (side, meets) in cases {
            let met = keys.iter().copied().filter(|key| meets(key)).collect::<Vec<_>>();
            assert_eq!(kept(&compared(whole(), side, b"ab".to_vec())), met, "{side:?}");
        }
        assert_eq!(kept(&begun(whole(), b"ab".to_vec())), [b"ab".as_slice(), b"ab\0", b"abc"]);
        assert_eq!(begun(whole(), vec![0xff]), (vec![0xff], Vec::new()));
    }

    #[test]
    fn a_page_ends_the_chain_only_with_no_range_left() {
        assert_eq!(leaves_keys(0, 2, 3, 3), None);
        assert_eq!(leaves_keys(1, 2, 4, 3), Some(true));
        assert_eq!(leaves_keys(2, 2, 0, 3), Some(false));
        assert_eq!(window_end(false, false), WindowEnd::Exhausted);
        assert_eq!(window_end(true, true), WindowEnd::Partial);
        assert_eq!(window_end(true, false), WindowEnd::Unmarked);
    }
}
