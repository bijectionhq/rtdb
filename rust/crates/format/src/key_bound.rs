#![allow(unexpected_cfgs)]

//! How a page's truncated key bounds are taken from its keys, what they then say of those keys, and when they let a walk
//! settle a key.

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use {rtdb_storage_encoding::flat_truth::text_order, rtdb_scalar::{lex, truth::holds}};
use {rtdb_value::lex_native, rtdb_scalar::truth::Relation};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub const BYTE_BOUND_PREFIX: usize = 64;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn cut(value: Seq<u8>) -> Seq<u8> {
    if value.len() <= BYTE_BOUND_PREFIX { value } else { value.take(BYTE_BOUND_PREFIX as int) }
}

/// Whether a page with these bounds may hold `value`: the bounds enclose its prefix.
pub open spec fn encloses(bounds: (Seq<u8>, Seq<u8>), value: Seq<u8>) -> bool {
    !lex::before(cut(value), bounds.0) && !lex::before(bounds.1, cut(value))
}

/// Whether the walk meets every key a page with these bounds may hold after `key`.
pub open spec fn trails(reverse: bool, key: Seq<u8>, bounds: (Seq<u8>, Seq<u8>)) -> bool {
    if reverse { lex::before(bounds.1, cut(key)) } else { lex::before(cut(key), bounds.0) }
}

/// Truncation keeps byte order where it separates two values.
pub proof fn cuts_order(a: Seq<u8>, b: Seq<u8>)
    requires lex::before(cut(a), cut(b)),
    ensures lex::before(a, b),
{
    let (p, q) = (cut(a), cut(b));
    let i = choose|i: int| #[trigger] lex::shared(p, q, i) && lex::smaller(p, q, i);
    assert forall|n: int| 0 <= n < i implies a[n] == b[n] by {
        assert(p[n] == a[n] && q[n] == b[n] && p[n] == q[n]);
    }
    assert(lex::shared(a, b, i));
    if i < p.len() { assert(p[i] == a[i] && q[i] == b[i]); }
    assert(lex::smaller(a, b, i));
}

/// Truncation never moves a value up.
pub proof fn cut_leads(value: Seq<u8>)
    ensures !lex::before(value, cut(value)),
{
    let prefix = cut(value);
    lex::order(prefix, value);
    if prefix != value {
        assert(lex::shared(prefix, value, prefix.len() as int));
        assert(lex::smaller(prefix, value, prefix.len() as int));
    }
}

/// Whether a page with these bounds may hold a key of `[lo, hi)`. An empty `hi` leaves the range unbounded.
pub open spec fn overlaps(bounds: (Seq<u8>, Seq<u8>), lo: Seq<u8>, hi: Seq<u8>) -> bool {
    !lex::before(bounds.1, cut(lo)) && (hi.len() == 0 || lex::before(bounds.0, hi))
}

/// Law PAGE-BOUND-1. A range that holds a key of the page meets the page's bounds, so no such page is skipped.
pub proof fn a_key_in_range_keeps_its_page(bounds: (Seq<u8>, Seq<u8>), value: Seq<u8>, lo: Seq<u8>, hi: Seq<u8>)
    requires encloses(bounds, value), !lex::before(value, lo), hi.len() == 0 || lex::before(value, hi),
    ensures overlaps(bounds, lo, hi),
{
    let v = cut(value);
    if lex::before(v, cut(lo)) { cuts_order(value, lo); }
    lex::chained(cut(lo), v, bounds.1);
    if hi.len() != 0 {
        cut_leads(value);
        lex::chained(bounds.0, v, value);
        lex::order(bounds.0, value);
        if bounds.0 != value { lex::transitive(bounds.0, value, hi); }
    }
}

/// Law READ-SETTLE-1. No key of a trailing page equals the settled key or comes before it.
pub proof fn trailing_page_holds_later_keys(reverse: bool, key: Seq<u8>, bounds: (Seq<u8>, Seq<u8>), value: Seq<u8>)
    requires trails(reverse, key, bounds), encloses(bounds, value),
    ensures if reverse { lex::before(value, key) } else { lex::before(key, value) },
{
    let (k, v) = (cut(key), cut(value));
    if reverse {
        lex::order(bounds.1, v);
        if v != bounds.1 { lex::transitive(v, bounds.1, k); }
        cuts_order(value, key);
    } else {
        lex::order(v, bounds.0);
        if v != bounds.0 { lex::transitive(k, bounds.0, v); }
        cuts_order(key, value);
    }
}

}

/// The part of a value that a stored prefix bound can be compared with.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == cut(value@),
))]
pub fn byte_bound_prefix(value: &[u8]) -> &[u8] {
    if value.len() <= BYTE_BOUND_PREFIX { return value; }
    let prefix = &value[0..BYTE_BOUND_PREFIX];
    #[cfg(verus_keep_ghost)]
    proof! { assert(prefix@ =~= cut(value@)); }
    prefix
}

/// The least and greatest prefix of the keys added so far. Only a key makes or moves them.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Debug, PartialEq)]
pub struct ByteBounds {
    min: Vec<u8>,
    max: Vec<u8>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl ByteBounds {
    pub closed spec fn bounds(self) -> (Seq<u8>, Seq<u8>) { (self.min@, self.max@) }
}

/// `after` encloses `value` and everything `before` encloses.
pub open spec fn widens(before: Option<(Seq<u8>, Seq<u8>)>, value: Seq<u8>, after: (Seq<u8>, Seq<u8>)) -> bool {
    &&& encloses(after, value)
    &&& before matches Some(held) ==> forall|other: Seq<u8>| #[trigger] encloses(held, other) ==> encloses(after, other)
}

pub open spec fn known(bounds: Option<ByteBounds>) -> Option<(Seq<u8>, Seq<u8>)> {
    match bounds { Some(bounds) => Some(bounds.bounds()), None => None }
}

/// `after[i]` are the bounds once the keys through `i` are added.
pub open spec fn added(values: Seq<Seq<u8>>, after: Seq<(Seq<u8>, Seq<u8>)>, i: int) -> bool {
    widens(if i == 0 { None } else { Some(after[i - 1]) }, values[i], after[i])
}

/// Law PAGE-BOUND-2. The bounds of a page enclose every key added to it, whatever the order of the keys.
pub proof fn a_page_encloses_its_keys(values: Seq<Seq<u8>>, after: Seq<(Seq<u8>, Seq<u8>)>, i: int, n: int)
    requires
        0 <= i <= n < values.len(),
        after.len() == values.len(),
        forall|k: int| 0 <= k < values.len() ==> #[trigger] added(values, after, k),
    ensures encloses(after[n], values[i]),
    decreases n - i,
{
    assert(added(values, after, n));
    if i < n {
        let prev = Some(after[n - 1]);
        assert(widens(prev, values[n], after[n]));
        assert(prev->0 == after[n - 1]);
        a_page_encloses_its_keys(values, after, i, n - 1);
        assert(encloses(prev->0, values[i]));
    }
}

/// Lower and higher bounds enclose at least as much.
proof fn wider(inner: (Seq<u8>, Seq<u8>), outer: (Seq<u8>, Seq<u8>))
    requires !lex::before(inner.0, outer.0), !lex::before(outer.1, inner.1),
    ensures forall|value: Seq<u8>| #[trigger] encloses(inner, value) ==> encloses(outer, value),
{
    assert forall|value: Seq<u8>| #[trigger] encloses(inner, value) implies encloses(outer, value) by {
        lex::chained(outer.0, inner.0, cut(value));
        lex::chained(cut(value), inner.1, outer.1);
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == bytes@))]
fn copied(bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(bytes.len());
    out.extend_from_slice(bytes);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= bytes@); }
    out
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ByteBounds {
    /// The bounds once `value` is on the page as well.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures widens(known(held), value@, out.bounds()),
    ))]
    pub fn with(held: Option<Self>, value: &[u8]) -> Self {
        let prefix = byte_bound_prefix(value);
        #[cfg(verus_keep_ghost)]
        proof! { lex::order(prefix@, prefix@); }
        let Some(mut bounds) = held else { return Self { min: copied(prefix), max: copied(prefix) }; };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = bounds.bounds(); }
        #[cfg(verus_keep_ghost)]
        proof! { lex::order(before.0, before.0); lex::order(before.1, before.1); }
        if matches!(lex_native::compare(prefix, bounds.min.as_slice()), Ordering::Less) {
            #[cfg(verus_keep_ghost)]
            proof! { lex::order(prefix@, before.0); }
            if prefix.len() == bounds.min.len() {
                bounds.min.as_mut_slice().copy_from_slice(prefix);
            } else {
                bounds.min = copied(prefix);
            }
        }
        if matches!(lex_native::compare(prefix, bounds.max.as_slice()), Ordering::Greater) {
            #[cfg(verus_keep_ghost)]
            proof! { lex::order(before.1, prefix@); }
            if prefix.len() == bounds.max.len() {
                bounds.max.as_mut_slice().copy_from_slice(prefix);
            } else {
                bounds.max = copied(prefix);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! { wider(before, bounds.bounds()); }
        bounds
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures (out.0@, out.1@) == self.bounds()))]
    pub fn parts(&self) -> (&[u8], &[u8]) { (self.min.as_slice(), self.max.as_slice()) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures (out.0@, out.1@) == self.bounds()))]
    pub fn into_parts(self) -> (Vec<u8>, Vec<u8>) { (self.min, self.max) }
}

/// The bounds of a page that two leaves route to. A leaf without bounds leaves the page without them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some == (left is Some && right is Some),
        out matches Some(both) ==> forall|value: Seq<u8>|
            encloses(((left->0).0@, (left->0).1@), value) || encloses(((right->0).0@, (right->0).1@), value)
                ==> #[trigger] encloses((both.0@, both.1@), value),
))]
pub fn joined(left: Option<(Vec<u8>, Vec<u8>)>, right: Option<(&[u8], &[u8])>) -> Option<(Vec<u8>, Vec<u8>)> {
    let (Some((mut min, mut max)), Some((other_min, other_max))) = (left, right) else { return None; };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = (min@, max@); }
    #[cfg(verus_keep_ghost)]
    proof! {
        lex::order(before.0, before.0);
        lex::order(before.1, before.1);
        lex::order(other_min@, other_min@);
        lex::order(other_max@, other_max@);
        lex::order(other_min@, before.0);
        lex::order(other_max@, before.1);
    }
    if matches!(lex_native::compare(other_min, min.as_slice()), Ordering::Less) {
        if other_min.len() == min.len() { min.as_mut_slice().copy_from_slice(other_min); }
        else { min = copied(other_min); }
    }
    if matches!(lex_native::compare(other_max, max.as_slice()), Ordering::Greater) {
        if other_max.len() == max.len() { max.as_mut_slice().copy_from_slice(other_max); }
        else { max = copied(other_max); }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        wider(before, (min@, max@));
        wider((other_min@, other_max@), (min@, max@));
    }
    Some((min, max))
}

/// Whether a page whose byte column has `bounds` may hold a value in `[lo, hi)`, an empty `hi` leaving it unbounded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == overlaps((bounds.0@, bounds.1@), lo@, hi@)))]
pub fn byte_bounds_meet(bounds: (&[u8], &[u8]), lo: &[u8], hi: &[u8]) -> bool {
    !matches!(lex_native::compare(bounds.1, byte_bound_prefix(lo)), Ordering::Less)
        && (hi.is_empty() || matches!(lex_native::compare(bounds.0, hi), Ordering::Less))
}

/// Whether a page whose byte column has `bounds` may hold a value equal to `target`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == encloses((bounds.0@, bounds.1@), target@)))]
pub fn byte_bounds_contain(bounds: (&[u8], &[u8]), target: &[u8]) -> bool {
    let prefix = byte_bound_prefix(target);
    !matches!(lex_native::compare(prefix, bounds.0), Ordering::Less) && !matches!(lex_native::compare(bounds.1, prefix), Ordering::Less)
}

#[cfg(verus_keep_ghost)]
verus! {

/// `value relation named` is true, in the words of `rtdb_storage_encoding::flat_truth`.
pub open spec fn accepted(relation: Relation, value: Seq<u8>, named: Seq<u8>) -> bool {
    holds(relation, text_order(value, named))
}

/// The bounds leave room for an accepted value. A value above a short `named` has a prefix above it too. A long `named` can
/// share its whole prefix with a value above it. Bounds say nothing against `<>`.
pub open spec fn admits(bounds: (Seq<u8>, Seq<u8>), relation: Relation, named: Seq<u8>) -> bool {
    match relation {
        Relation::Eq => encloses(bounds, named),
        Relation::NotEq => true,
        Relation::Lt => lex::before(bounds.0, named),
        Relation::LtEq => !lex::before(named, bounds.0),
        Relation::Gt => if named.len() < BYTE_BOUND_PREFIX { lex::before(named, bounds.1) } else { !lex::before(bounds.1, cut(named)) },
        Relation::GtEq => !lex::before(bounds.1, cut(named)),
    }
}

/// Law PAGE-BOUND-3. A page that holds a value the comparison accepts is admitted, so no such page is skipped.
pub proof fn an_accepted_value_keeps_its_page(bounds: (Seq<u8>, Seq<u8>), relation: Relation, value: Seq<u8>, named: Seq<u8>)
    requires encloses(bounds, value), accepted(relation, value, named),
    ensures admits(bounds, relation, named),
{
    let v = cut(value);
    cut_leads(value);
    lex::chained(bounds.0, v, value);
    lex::order(bounds.0, value);
    lex::order(named, value);
    match relation {
        Relation::Eq => {},
        Relation::NotEq => {},
        Relation::Lt => { if bounds.0 != value { lex::transitive(bounds.0, value, named); } },
        Relation::LtEq => { lex::chained(bounds.0, value, named); },
        _ => {
            if lex::before(v, cut(named)) { cuts_order(value, named); }
            lex::chained(cut(named), v, bounds.1);
            if relation is Gt && named.len() < BYTE_BOUND_PREFIX {
                assert(v != named) by { if v == named { assert(value.len() <= BYTE_BOUND_PREFIX); } }
                lex::order(named, v);
                lex::order(v, bounds.1);
                if v != bounds.1 { lex::transitive(named, v, bounds.1); }
            }
        },
    }
}

}

/// Whether a page whose byte column has `bounds` may hold a value that the comparison with `named` accepts.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admits((bounds.0@, bounds.1@), relation, named@)))]
pub fn byte_bounds_admit(bounds: (&[u8], &[u8]), relation: Relation, named: &[u8]) -> bool {
    match relation {
        Relation::Eq => byte_bounds_contain(bounds, named),
        Relation::NotEq => true,
        Relation::Lt => matches!(lex_native::compare(bounds.0, named), Ordering::Less),
        Relation::LtEq => !matches!(lex_native::compare(named, bounds.0), Ordering::Less),
        Relation::Gt => {
            if named.len() < BYTE_BOUND_PREFIX { return matches!(lex_native::compare(named, bounds.1), Ordering::Less); }
            !matches!(lex_native::compare(bounds.1, byte_bound_prefix(named)), Ordering::Less)
        }
        Relation::GtEq => !matches!(lex_native::compare(bounds.1, byte_bound_prefix(named)), Ordering::Less),
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// The handle of an id: the tag of its type, then its payload.
pub open spec fn tagged(tag: u8, body: Seq<u8>) -> Seq<u8> { seq![tag] + body }

/// `handle` lies in the range from `start` to before `end`, or without an end.
pub open spec fn ranged(start: Seq<u8>, end: Option<Seq<u8>>, handle: Seq<u8>) -> bool {
    !lex::before(handle, start) && (end matches Some(last) ==> lex::before(handle, last))
}

/// `body` lies in `[lo, hi)`. An empty `hi` leaves it unbounded.
pub open spec fn within(lo: Seq<u8>, hi: Seq<u8>, body: Seq<u8>) -> bool {
    !lex::before(body, lo) && (hi.len() == 0 || lex::before(body, hi))
}

pub open spec fn end_of(end: Option<&[u8]>) -> Option<Seq<u8>> { match end { Some(last) => Some(last@), None => None } }

/// What holds of the payloads `[lo, hi)` of a range of handles: a payload lies in them exactly where its handle lies in the
/// range, and the range has no handle of another type.
pub open spec fn is_payload(start: Seq<u8>, end: Option<Seq<u8>>, binary: u8, lo: Seq<u8>, hi: Seq<u8>) -> bool {
    &&& start.len() > 0
    &&& forall|body: Seq<u8>| #[trigger] within(lo, hi, body) == ranged(start, end, tagged(start[0], body))
    &&& forall|handle: Seq<u8>| #[trigger] ranged(start, end, handle) && handle.len() > 0 && handle[0] <= binary
        ==> handle[0] == start[0]
}

/// A range that starts in a type and ends in it, or where the next type begins, is the range of its payloads.
proof fn a_range_of_one_type(start: Seq<u8>, end: Option<Seq<u8>>, binary: u8, lo: Seq<u8>, hi: Seq<u8>)
    requires
        start.len() > 0, start == tagged(start[0], lo),
        match end {
            None => start[0] == binary && hi.len() == 0,
            Some(last) => last.len() > 0 && (
                (hi.len() > 0 && last == tagged(start[0], hi)) || (hi.len() == 0 && last.len() == 1 && last[0] == start[0] + 1)),
        },
    ensures is_payload(start, end, binary, lo, hi),
{
    let tag = start[0];
    assert forall|body: Seq<u8>| #[trigger] within(lo, hi, body) == ranged(start, end, tagged(tag, body)) by {
        lex::shifted(seq![tag], body, lo);
        if let Some(last) = end {
            if hi.len() > 0 {
                lex::shifted(seq![tag], body, hi);
            } else {
                assert(tagged(tag, body)[0] == tag);
                lex::first_difference(tagged(tag, body), last, 0);
            }
        }
    }
    assert forall|handle: Seq<u8>| #[trigger] ranged(start, end, handle) && handle.len() > 0 && handle[0] <= binary
        implies handle[0] == tag by {
        if handle[0] != tag { lex::first_difference(handle, start, 0); }
        if let Some(last) = end {
            if handle[0] != last[0] {
                lex::first_difference(handle, last, 0);
            } else if handle[0] != tag {
                assert(lex::shared(handle, last, 1));
                lex::first_difference(handle, last, 1);
            }
        }
    }
}

}

/// The payloads `[lo, hi)` that a range of handles selects, where it selects ids of one type that are bytes. `string` and
/// `binary` are the tags of the two such types, and no type has a tag above `binary`. The ends of a page's `_id` are
/// payloads, so they can be compared with no other range.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(ends) ==> is_payload(start@, end_of(end), binary, ends.0@, ends.1@)
        && (start@[0] == string || start@[0] == binary),
))]
pub fn payload<'r>(start: &'r [u8], end: Option<&'r [u8]>, string: u8, binary: u8) -> Option<(&'r [u8], &'r [u8])> {
    if start.len() == 0 { return None; }
    let tag = start[0];
    if tag != string && tag != binary { return None; }
    let lo = &start[1..start.len()];
    let hi = match end {
        None => if tag == binary { &start[0..0] } else { return None; },
        Some(last) => {
            if last.len() == 0 { return None; }
            if last[0] == tag && last.len() > 1 {
                &last[1..last.len()]
            } else if last.len() == 1 && last[0] > tag && last[0] - tag == 1 {
                &last[0..0]
            } else {
                return None;
            }
        }
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(start@ =~= tagged(tag, lo@));
        if let Some(last) = end { if last@[0] == tag { assert(last@ =~= tagged(tag, hi@)); } }
        a_range_of_one_type(start@, end_of(end), binary, lo@, hi@);
    }
    Some((lo, hi))
}

/// Whether the payload `body` lies in `[lo, hi)`, an empty `hi` leaving it unbounded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == within(lo@, hi@, body@)))]
pub fn in_payload(lo: &[u8], hi: &[u8], body: &[u8]) -> bool {
    !matches!(lex_native::compare(body, lo), Ordering::Less)
        && (hi.is_empty() || matches!(lex_native::compare(body, hi), Ordering::Less))
}

/// Whether `[lo, hi)` is the range of the one key `lo`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (hi@ == lo@.push(0u8)),
))]
pub fn is_point(lo: &[u8], hi: &[u8]) -> bool {
    let n = lo.len();
    if hi.len() == 0 || hi.len() - 1 != n || hi[n] != 0 { return false; }
    let head = &hi[0..n];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(head@.push(0u8) =~= hi@);
        assert(lo@.push(0u8).drop_last() =~= lo@);
        assert(head@.push(0u8).drop_last() =~= head@);
    }
    matches!(lex_native::compare(head, lo), Ordering::Equal)
}

/// Whether a walk in the direction of `reverse` meets `key` strictly before `other`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if reverse { lex::before(other@, key@) } else { lex::before(key@, other@) }),
))]
pub fn precedes(reverse: bool, key: &[u8], other: &[u8]) -> bool {
    matches!(if reverse { lex_native::compare(other, key) } else { lex_native::compare(key, other) }, Ordering::Less)
}

/// Whether a walk may settle `key`: no page left unread and no live key left can be `key` or come before it.
/// `following` is the first unread page, `Some(None)` where it has no usable bounds. A live tie settles nothing: it may
/// still name another version of the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (
        (following matches Some(page) ==> (page matches Some(bounds) && trails(reverse, key@, (bounds.0@, bounds.1@))))
        && (live matches Some(at) ==> if reverse { lex::before(at@, key@) } else { lex::before(key@, at@) })
    ),
))]
pub fn settles(reverse: bool, key: &[u8], following: Option<Option<(&[u8], &[u8])>>, live: Option<&[u8]>) -> bool {
    let pages = match following {
        None => true,
        Some(None) => false,
        Some(Some((min, max))) => {
            let prefix = byte_bound_prefix(key);
            matches!(if reverse { lex_native::compare(max, prefix) } else { lex_native::compare(prefix, min) }, Ordering::Less)
        }
    };
    if !pages { return false; }
    match live {
        None => true,
        Some(at) => matches!(if reverse { lex_native::compare(at, key) } else { lex_native::compare(key, at) }, Ordering::Less),
    }
}

/// What a walk does once it can take no live key.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WalkStep {
    /// Nominate the keys of the first unread page.
    ReadPage,
    /// Resolve the settled candidates.
    Resolve,
    /// No key of the range is left.
    Drained,
}

/// The next step with `settled` of at most `room` candidates settled, and `unread` while a page is left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires settled <= room, 0 < room,
    ensures match out {
        WalkStep::ReadPage => unread,
        WalkStep::Resolve => 0 < settled,
        WalkStep::Drained => !unread && settled == 0,
    },
))]
pub fn walk_step(settled: usize, room: usize, unread: bool) -> WalkStep {
    if settled < room && unread { return WalkStep::ReadPage; }
    if settled == 0 { WalkStep::Drained } else { WalkStep::Resolve }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sorted_iids_and_truncated_keys_reuse_both_ends_at_their_stored_width() {
        for width in [16, BYTE_BOUND_PREFIX + 1] {
            let mut bounds = ByteBounds::with(None, &vec![128; width]);
            let pointers = (bounds.min.as_ptr(), bounds.max.as_ptr());
            for byte in 1u8..=126 {
                bounds = ByteBounds::with(Some(bounds), &vec![128 - byte; width]);
                bounds = ByteBounds::with(Some(bounds), &vec![128 + byte; width]);
                assert_eq!((bounds.min.as_ptr(), bounds.max.as_ptr()), pointers);
                assert_eq!(bounds.parts().0, &vec![128 - byte; width.min(BYTE_BOUND_PREFIX)]);
                assert_eq!(bounds.parts().1, &vec![128 + byte; width.min(BYTE_BOUND_PREFIX)]);
            }
            let least = vec![1; width.min(BYTE_BOUND_PREFIX)];
            let most = vec![255; least.len()];
            let ends = joined(Some(bounds.into_parts()), Some((&least, &most))).unwrap();
            assert_eq!((ends.0.as_ptr(), ends.1.as_ptr()), pointers);
            assert_eq!(ends, (least, most));
            let short = joined(Some(ends), Some((b"", &[255; BYTE_BOUND_PREFIX + 1]))).unwrap();
            assert_eq!(short, (Vec::<u8>::new(), vec![255; BYTE_BOUND_PREFIX + 1]));
        }
    }

    #[test]
    fn a_page_encloses_every_key_added_in_any_order_and_a_joined_page_both_sides() {
        let long = |last: u8| { let mut key = vec![b'k'; BYTE_BOUND_PREFIX]; key.push(last); key };
        let mut keys = [b"m".to_vec(), long(2), Vec::new(), b"m\0".to_vec(), long(1), vec![255; 80]];
        for _ in 0..keys.len() {
            keys.rotate_left(1);
            let page = |keys: &[Vec<u8>]| keys.iter().fold(None, |held, key| Some(ByteBounds::with(held, key))).unwrap();
            let whole = page(&keys);
            let (left, right) = keys.split_at(2);
            let both = joined(Some(page(left).into_parts()), Some(page(right).parts())).unwrap();
            assert_eq!((both.0.as_slice(), both.1.as_slice()), whole.parts());
            for key in &keys {
                assert!(byte_bounds_contain(whole.parts(), key));
                let after = [key.as_slice(), &[0]].concat();
                assert!(byte_bounds_meet(whole.parts(), key, &after));
                assert!(byte_bounds_meet(whole.parts(), key, &[]));
            }
        }
        assert_eq!(joined(None, Some((b"a", b"b"))), None);
        assert_eq!(joined(Some((b"a".to_vec(), b"b".to_vec())), None), None);
    }

    #[test]
    fn a_key_settles_only_strictly_before_every_unread_and_live_key() {
        let long = |last: u8| { let mut key = vec![b'k'; BYTE_BOUND_PREFIX]; key.push(last); key };
        let bound = vec![b'k'; BYTE_BOUND_PREFIX];
        for reverse in [false, true] {
            // Two keys that agree on the whole stored prefix may lie in either order.
            assert!(!settles(reverse, &long(1), Some(Some((&bound, &bound))), None));
            assert!(!settles(reverse, b"k", Some(None), None));
            assert!(!settles(reverse, b"k", None, Some(b"k")));
            assert!(settles(reverse, b"k", None, None));
        }
        assert!(settles(false, b"a", Some(Some((b"b", b"c"))), Some(b"aa")));
        assert!(!settles(true, b"a", Some(Some((b"b", b"c"))), None));
        assert!(settles(true, b"d", Some(Some((b"b", b"c"))), Some(b"c")));
    }

    #[test]
    fn a_walk_reads_on_until_its_room_is_settled() {
        assert_eq!(walk_step(1, 2, true), WalkStep::ReadPage);
        assert_eq!(walk_step(2, 2, true), WalkStep::Resolve);
        assert_eq!(walk_step(1, 2, false), WalkStep::Resolve);
        assert_eq!(walk_step(0, 2, false), WalkStep::Drained);
    }

    #[test]
    fn a_point_is_its_key_and_a_zero_byte() {
        assert!(is_point(b"k", b"k\0"));
        assert!(is_point(b"", b"\0"));
        for hi in [b"".as_slice(), b"k", b"k\x01", b"j\0", b"k\0\0"] { assert!(!is_point(b"k", hi)); }
    }
}
