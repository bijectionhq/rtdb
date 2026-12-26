//! The bounds of a half-open range of keys, whose upper end may be absent.
//!
//! [`KeyRange`](crate::key_range::KeyRange) and the feed intervals of `rtdb_log` store such a range in two types. Whether
//! two ranges meet, the keys that they share and their one sequence are decided here for both.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use crate::lex;
use crate::lex_native::compare;

/// The keys from `low` on, and below `high` where there is one.
#[derive(Clone, Copy)]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct KeyBounds<'a> {
    pub low: &'a [u8],
    pub high: Option<&'a [u8]>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn below(key: Seq<u8>, high: Option<&[u8]>) -> bool {
    match high {
        Some(high) => lex::before(key, high@),
        None => true,
    }
}

impl KeyBounds<'_> {
    pub open spec fn stop_bytes(self) -> Option<Seq<u8>> {
        match self.high { Some(end) => Some(end@), None => None }
    }

    pub open spec fn holds(self, key: Seq<u8>) -> bool { !lex::before(key, self.low@) && below(key, self.high) }

    /// It holds its own lower bound, so it is not empty.
    pub open spec fn proper(self) -> bool { below(self.low@, self.high) }

    /// The place of the lower bounds, and among equal ones that of the upper bounds, an absent one last.
    pub open spec fn precedes(self, other: Self) -> bool {
        lex::before(self.low@, other.low@) || self.low@ == other.low@ && match (self.high, other.high) {
            (Some(high), Some(other)) => lex::before(high@, other@),
            (Some(_), None) => true,
            (None, _) => false,
        }
    }

    pub open spec fn same(self, other: Self) -> bool {
        self.low@ == other.low@ && match (self.high, other.high) {
            (Some(high), Some(other)) => high@ == other@,
            (None, None) => true,
            _ => false,
        }
    }
}

/// `later` is the greater of two lower bounds.
proof fn from_the_later(key: Seq<u8>, one: Seq<u8>, other: Seq<u8>, later: Seq<u8>)
    requires !lex::before(later, one), !lex::before(later, other), later == one || later == other,
    ensures !lex::before(key, later) == (!lex::before(key, one) && !lex::before(key, other)),
{
    if !lex::before(key, later) {
        lex::chained(one, later, key);
        lex::chained(other, later, key);
    }
}

/// `earlier` is the lesser of two upper bounds.
proof fn to_the_earlier(key: Seq<u8>, one: Seq<u8>, other: Seq<u8>, earlier: Seq<u8>)
    requires !lex::before(one, earlier), !lex::before(other, earlier), earlier == one || earlier == other,
    ensures lex::before(key, earlier) == (lex::before(key, one) && lex::before(key, other)),
{
    if lex::before(key, earlier) {
        lex::leads(key, earlier, one);
        lex::leads(key, earlier, other);
    }
}

/// Bounds that hold a key hold their own lower bound.
proof fn a_range_with_a_key_is_proper(bounds: KeyBounds<'_>, key: Seq<u8>)
    requires bounds.holds(key),
    ensures bounds.proper(),
{
    if let Some(high) = bounds.high { lex::trails(bounds.low@, key, high@); }
}

} // verus!

/// Whether a key lies below an upper bound, where there is one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == below(key@, high)))]
fn is_below(key: &[u8], high: Option<&[u8]>) -> bool {
    match high {
        Some(high) => matches!(compare(key, high), Ordering::Less),
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> KeyBounds<'a> {
    /// Whether the range holds a key at all.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.proper(),
        out ==> self.holds(self.low@),
        !out ==> forall|key: Seq<u8>| !#[trigger] self.holds(key),
    ))]
    pub fn is_proper(self) -> bool {
        let proper = is_below(self.low, self.high);
        #[cfg(verus_keep_ghost)]
        proof! {
            lex::order(self.low@, self.low@);
            assert forall|key: Seq<u8>| #[trigger] self.holds(key) implies proper by { a_range_with_a_key_is_proper(self, key); }
        }
        proper
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.holds(key@),
        out == lex::selects_key(self.low@, self.stop_bytes(), key@),
    ))]
    pub fn contains(self, key: &[u8]) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! {
            lex::before_is_precedes(key@, self.low@);
            if let Some(end) = self.high { lex::before_is_precedes(key@, end@); }
        }
        !matches!(compare(key, self.low), Ordering::Less) && is_below(key, self.high)
    }

    /// The bounds of the keys that both ranges hold, or `None` where they share none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Some(shared) => {
            &&& shared.proper()
            &&& shared.low == self.low || shared.low == other.low
            &&& shared.high == self.high || shared.high == other.high
            &&& (shared.high == None) == (self.high == None && other.high == None)
            &&& forall|key: Seq<u8>| #[trigger] shared.holds(key) == (self.holds(key) && other.holds(key))
        },
        None => forall|key: Seq<u8>| !(#[trigger] self.holds(key) && other.holds(key)),
    }))]
    pub fn shared(self, other: Self) -> Option<Self> {
        let low = if matches!(compare(self.low, other.low), Ordering::Less) { other.low } else { self.low };
        let high = match (self.high, other.high) {
            (Some(one), Some(two)) => Some(if matches!(compare(two, one), Ordering::Less) { two } else { one }),
            (Some(one), None) => Some(one),
            (None, two) => two,
        };
        let shared = Self { low, high };
        #[cfg(verus_keep_ghost)]
        proof! {
            lex::order(self.low@, other.low@);
            lex::order(self.low@, self.low@);
            lex::order(other.low@, other.low@);
            assert forall|key: Seq<u8>| #[trigger] shared.holds(key) == (self.holds(key) && other.holds(key)) by {
                from_the_later(key, self.low@, other.low@, low@);
                if let (Some(one), Some(two), Some(both)) = (self.high, other.high, high) {
                    lex::order(one@, two@);
                    lex::order(one@, one@);
                    lex::order(two@, two@);
                    to_the_earlier(key, one@, two@, both@);
                }
            }
            assert forall|key: Seq<u8>| #[trigger] self.holds(key) && other.holds(key) implies shared.proper() by {
                assert(shared.holds(key));
                a_range_with_a_key_is_proper(shared, key);
            }
        }
        if shared.is_proper() { Some(shared) } else { None }
    }

    /// Whether each range begins before the other ends. For two ranges that hold a key each, they then share one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == lex::crosses_ranges(self.low@, self.stop_bytes(), other.low@, other.stop_bytes()),
        !out ==> forall|key: Seq<u8>| !(#[trigger] self.holds(key) && other.holds(key)),
        out && self.proper() && other.proper() ==> exists|key: Seq<u8>| #[trigger] self.holds(key) && other.holds(key),
    ))]
    pub fn meets(self, other: Self) -> bool {
        let met = is_below(other.low, self.high) && is_below(self.low, other.high);
        #[cfg(verus_keep_ghost)]
        proof! {
            if let Some(end) = self.high { lex::before_is_precedes(other.low@, end@); }
            if let Some(end) = other.high { lex::before_is_precedes(self.low@, end@); }
            assert forall|key: Seq<u8>| #[trigger] self.holds(key) && other.holds(key) implies met by {
                if let Some(high) = self.high { lex::trails(other.low@, key, high@); }
                if let Some(high) = other.high { lex::trails(self.low@, key, high@); }
            }
            if met && self.proper() && other.proper() {
                lex::order(self.low@, other.low@);
                lex::order(self.low@, self.low@);
                lex::order(other.low@, other.low@);
                let key = if lex::before(self.low@, other.low@) { other.low@ } else { self.low@ };
                assert(self.holds(key) && other.holds(key));
            }
        }
        met
    }

    /// Whether each key of `other` is one of `self`, for an `other` that holds a key.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out ==> forall|key: Seq<u8>| #[trigger] other.holds(key) ==> self.holds(key),
        out == (!lex::before(other.low@, self.low@) && match (self.high, other.high) {
            (None, _) => true,
            (Some(high), Some(inner)) => !lex::before(high@, inner@),
            (Some(_), None) => false,
        }),
    ))]
    pub fn covers(self, other: Self) -> bool {
        let covered = !matches!(compare(other.low, self.low), Ordering::Less) && match (self.high, other.high) {
            (None, _) => true,
            (Some(high), Some(inner)) => !matches!(compare(high, inner), Ordering::Less),
            (Some(_), None) => false,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            if covered {
                assert forall|key: Seq<u8>| #[trigger] other.holds(key) implies self.holds(key) by {
                    lex::chained(self.low@, other.low@, key);
                    if let (Some(high), Some(inner)) = (self.high, other.high) { lex::leads(key, inner@, high@); }
                }
            }
        }
        covered
    }

    /// The one sequence of ranges: by the lower bound, then by the upper one, a range without an end last.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out == Ordering::Less) == self.precedes(other),
        (out == Ordering::Greater) == other.precedes(self),
        (out == Ordering::Equal) == self.same(other),
    ))]
    pub fn order(self, other: Self) -> Ordering {
        #[cfg(verus_keep_ghost)]
        proof! {
            lex::order(self.low@, other.low@);
            if let (Some(high), Some(end)) = (self.high, other.high) { lex::order(high@, end@); }
        }
        match compare(self.low, other.low) {
            Ordering::Equal => match (self.high, other.high) {
                (Some(high), Some(other)) => compare(high, other),
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (None, None) => Ordering::Equal,
            },
            decided => decided,
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn shared_bounds_hold_exactly_the_keys_of_both_ranges() {
        let keys: [&[u8]; 6] = [b"", b"a", b"ab", b"b", b"b\0", b"c"];
        let ends = || keys.iter().map(|key| Some(*key)).chain([None]);
        let ranges: Vec<_> = keys.iter().flat_map(|low| ends().map(move |high| KeyBounds { low, high })).collect();
        for one in &ranges {
            for other in &ranges {
                let both = one.shared(*other);
                assert!(both.is_none_or(KeyBounds::is_proper));
                for key in keys {
                    assert_eq!(both.is_some_and(|both| both.contains(key)), one.contains(key) && other.contains(key));
                }
                if one.is_proper() && other.is_proper() { assert_eq!(one.meets(*other), both.is_some()); }
                assert!(!one.covers(*other) || keys.iter().all(|key| !other.contains(key) || one.contains(key)));
                assert_eq!(one.order(*other), other.order(*one).reverse());
                assert_eq!(one.order(*other).is_eq(), one.low == other.low && one.high == other.high);
            }
        }
    }
}
