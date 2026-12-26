//! The line of fence lineages, and the span of it that one seal takes.
//!
//! Lineages stand in the order of their ledger, then their marker, then their epoch. A span lies on one ledger: it starts at a
//! lineage and ends before its upper bound, or at the end of the ledger. A lineage that a span forgets lets a fenced writer in
//! again, and one that it takes too many shuts out a writer that nobody fenced. The Verus area is `fence_line`.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use rtdb_value::coord::DatabaseId;
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use rtdb_value::{
    byte_order_keys::{byte_order, two_byte_strings},
    lex::{before, first_difference, order, shared, smaller, transitive},
};
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq, obeys_cmp_ord, obeys_cmp_partial_ord, obeys_partial_cmp_spec_properties},
    laws_eq::{obeys_eq, obeys_eq_spec_properties},
    prelude::*,
    std_specs::cmp::{self as orders, OrdSpec, PartialEqSpec, PartialOrdSpec},
};

#[allow(clippy::derived_hash_with_manual_eq, reason = "Equality and the hash both read all three fields.")]
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Hash, Serialize, Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct FenceLineage {
    pub ledger: DatabaseId,
    pub marker: u64,
    pub epoch: u32,
}

/// The exclusive endpoint of a range on one ledger.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize)))]
pub enum FenceUpper {
    To(FenceLineage),
    IdEnd,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize)))]
pub struct FenceSpan {
    pub(super) from: FenceLineage,
    pub(super) upper: FenceUpper,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether `one` stands before `other` on the line.
pub open spec fn lower(one: FenceLineage, other: FenceLineage) -> bool {
    ||| before(one.ledger.0@, other.ledger.0@)
    ||| one.ledger == other.ledger && one.marker < other.marker
    ||| one.ledger == other.ledger && one.marker == other.marker && one.epoch < other.epoch
}

pub open spec fn line_order(one: FenceLineage, other: FenceLineage) -> Ordering {
    if lower(one, other) { Ordering::Less } else if lower(other, one) { Ordering::Greater } else { Ordering::Equal }
}

/// Whether `lineage` stands before the end of a range on its ledger.
pub open spec fn ends_after(upper: FenceUpper, lineage: FenceLineage) -> bool {
    match upper {
        FenceUpper::To(end) => lower(lineage, end),
        FenceUpper::IdEnd => true,
    }
}

/// `next` is the ledger after `one`: no ledger stands between them.
pub open spec fn neighbours(one: Seq<u8>, next: Seq<u8>) -> bool {
    before(one, next) && forall|c: Seq<u8>| c.len() == 16 ==> !(#[trigger] before(one, c) && before(c, next))
}

/// The lineages from `from` up to `to` are some, and all of them are on the ledger of `from`.
pub open spec fn on_one_ledger(from: FenceLineage, to: FenceLineage) -> bool {
    if from.ledger == to.ledger {
        lower(from, to)
    } else {
        neighbours(from.ledger.0@, to.ledger.0@) && to.marker == 0 && to.epoch == 0
    }
}

/// The lineages that a range from `from` to `upper` names, on whatever ledger they are.
pub open spec fn ranged(from: FenceLineage, upper: FenceUpper, lineage: FenceLineage) -> bool {
    !lower(lineage, from) && match upper {
        FenceUpper::To(to) => lower(lineage, to),
        FenceUpper::IdEnd => lineage.ledger == from.ledger,
    }
}

impl FenceSpan {
    pub closed spec fn start(self) -> FenceLineage { self.from }

    pub closed spec fn end(self) -> FenceUpper { self.upper }

    /// The lineages that the span takes.
    pub open spec fn takes(self, lineage: FenceLineage) -> bool {
        lineage.ledger == self.start().ledger && !lower(lineage, self.start()) && ends_after(self.end(), lineage)
    }
}

/// Two ledgers are one or stand in one order.
proof fn two_ledgers(a: DatabaseId, b: DatabaseId)
    ensures
        a == b <==> !before(a.0@, b.0@) && !before(b.0@, a.0@),
        !(before(a.0@, b.0@) && before(b.0@, a.0@)),
{
    order(a.0@, b.0@);
    if a.0@ == b.0@ { assert(a.0 =~= b.0); }
}

/// Two lineages are one or stand in one order.
pub proof fn two_lineages(a: FenceLineage, b: FenceLineage)
    ensures
        a == b <==> !lower(a, b) && !lower(b, a),
        !(lower(a, b) && lower(b, a)),
{
    two_ledgers(a.ledger, b.ledger);
}

pub proof fn three_lineages(a: FenceLineage, b: FenceLineage, c: FenceLineage)
    requires lower(a, b), lower(b, c),
    ensures lower(a, c),
{
    if before(a.ledger.0@, b.ledger.0@) && before(b.ledger.0@, c.ledger.0@) {
        transitive(a.ledger.0@, b.ledger.0@, c.ledger.0@);
    }
}

/// What the ordered map of the seals needs. Two lineages that compare equal are one.
pub proof fn lineages_are_ordered()
    ensures obeys_cmp::<FenceLineage>(), obeys_cmp_concrete_eq::<FenceLineage>(),
{
    reveal(obeys_eq_spec_properties);
    reveal(obeys_partial_cmp_spec_properties);
    reveal(obeys_cmp_partial_ord);
    reveal(obeys_cmp_ord);
    assert(obeys_eq_spec_properties::<FenceLineage>());
    assert(obeys_eq::<FenceLineage>());
    assert forall|x: FenceLineage, y: FenceLineage| (#[trigger] x.cmp_spec(&y) == Ordering::Equal) <==> x == y by {
        two_lineages(x, y);
    }
    assert forall|x: FenceLineage, y: FenceLineage| #[trigger] x.partial_cmp_spec(&y) == Some(Ordering::Equal) <==> x.eq_spec(&y) by {
        two_lineages(x, y);
    }
    assert forall|x: FenceLineage, y: FenceLineage| #[trigger] x.partial_cmp_spec(&y) == Some(Ordering::Less)
        <==> y.partial_cmp_spec(&x) == Some(Ordering::Greater) by {
        two_lineages(x, y);
    }
    assert forall|x: FenceLineage, y: FenceLineage, z: FenceLineage|
        x.partial_cmp_spec(&y) == Some(Ordering::Less) && #[trigger] y.partial_cmp_spec(&z) == Some(Ordering::Less)
        implies #[trigger] x.partial_cmp_spec(&z) == Some(Ordering::Less) by {
        three_lineages(x, y, z);
    }
    assert forall|x: FenceLineage, y: FenceLineage, z: FenceLineage|
        x.partial_cmp_spec(&y) == Some(Ordering::Greater) && #[trigger] y.partial_cmp_spec(&z) == Some(Ordering::Greater)
        implies #[trigger] x.partial_cmp_spec(&z) == Some(Ordering::Greater) by {
        three_lineages(z, y, x);
        two_lineages(x, z);
    }
    assert(obeys_partial_cmp_spec_properties::<FenceLineage>());
    assert(obeys_cmp_partial_ord::<FenceLineage>());
    assert(obeys_cmp_ord::<FenceLineage>());
}

/// `next` counts one more than `one` at `at`, and every byte after it rolls over.
spec fn rolls_over(one: Seq<u8>, next: Seq<u8>, at: int) -> bool {
    &&& 0 <= at < 16 && one.len() == 16 && next.len() == 16
    &&& shared(one, next, at)
    &&& next[at] == one[at] + 1
    &&& forall|i: int| at < i < 16 ==> #[trigger] one[i] == 255
    &&& forall|i: int| at < i < 16 ==> #[trigger] next[i] == 0
}

proof fn nothing_between(one: Seq<u8>, next: Seq<u8>, at: int)
    requires rolls_over(one, next, at),
    ensures neighbours(one, next),
{
    first_difference(one, next, at);
    assert forall|c: Seq<u8>| c.len() == 16 implies !(#[trigger] before(one, c) && before(c, next)) by {
        if before(one, c) && before(c, next) {
            let i = choose|i: int| #[trigger] shared(one, c, i) && smaller(one, c, i);
            let j = choose|j: int| #[trigger] shared(c, next, j) && smaller(c, next, j);
            assert(one[i] < c[i] && c[j] < next[j]);
            if i < at {
                assert(one[i] == next[i]);
                if j < i { assert(one[j] == c[j] && one[j] == next[j]); }
                if i < j { assert(c[i] == next[i]); }
            } else if j < at {
                assert(one[j] == c[j] && one[j] == next[j]);
            } else {
                assert(i < 16 && j < 16);
                if i > at { assert(one[i] == 255); }
                if j > at { assert(one[j] == 255 && next[j] == 0); }
            }
        }
    }
}

/// Where the first difference isn't one step with a roll over after it, some ledger stands between.
proof fn something_between(one: Seq<u8>, next: Seq<u8>, at: int, i: int)
    requires
        one.len() == 16, next.len() == 16, 0 <= at <= i < 16,
        shared(one, next, at), one[at] < next[at],
        if i == at { one[at] + 1 < next[at] } else { one[i] != 255 || next[i] != 0 },
    ensures !neighbours(one, next),
{
    let c = if i == at || one[i] != 255 { one.update(i, (one[i] + 1) as u8) } else { next.update(i, (next[i] - 1) as u8) };
    assert(c.len() == 16);
    if i == at || one[i] != 255 {
        assert(shared(one, c, i));
        assert(smaller(one, c, i));
        assert(shared(c, next, at));
        assert(smaller(c, next, at));
    } else {
        assert(shared(one, c, at));
        assert(smaller(one, c, at));
        assert(shared(c, next, i));
        assert(smaller(c, next, i));
    }
    assert(before(one, c) && before(c, next));
}

impl orders::PartialEqSpecImpl for FenceLineage {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { *self == *other }
}

impl orders::PartialOrdSpecImpl for FenceLineage {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    open spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(line_order(*self, *other)) }
}

impl orders::OrdSpecImpl for FenceLineage {
    open spec fn obeys_cmp_spec() -> bool { true }
    open spec fn cmp_spec(&self, other: &Self) -> Ordering { line_order(*self, *other) }
}

}

impl PartialEq for FenceLineage {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self == *other)))]
    fn eq(&self, other: &Self) -> bool {
        self.ledger.same(other.ledger) && self.marker == other.marker && self.epoch == other.epoch
    }
}

impl Eq for FenceLineage {}

impl PartialOrd for FenceLineage {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(line_order(*self, *other))))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl Ord for FenceLineage {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == line_order(*self, *other)))]
    fn cmp(&self, other: &Self) -> Ordering {
        #[cfg(verus_keep_ghost)]
        proof! {
            two_lineages(*self, *other);
            two_ledgers(self.ledger, other.ledger);
            two_byte_strings(self.ledger.0@, other.ledger.0@);
        }
        match self.ledger.cmp(&other.ledger) {
            Ordering::Equal => {
                if self.marker < other.marker {
                    Ordering::Less
                } else if other.marker < self.marker {
                    Ordering::Greater
                } else if self.epoch < other.epoch {
                    Ordering::Less
                } else if other.epoch < self.epoch {
                    Ordering::Greater
                } else {
                    Ordering::Equal
                }
            }
            decided => decided,
        }
    }
}

/// Whether `next` is the ledger after `one`, with none between them.
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == neighbours(one.0@, next.0@)))]
fn neighbouring(one: DatabaseId, next: DatabaseId) -> bool {
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= 16, shared(one.0@, next.0@, at as int),
        decreases 16 - at,
    ))]
    while at < 16 {
        if one.0[at] != next.0[at] {
            return steps_once(one, next, at);
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { first_difference(one.0@, next.0@, 16); }
    false
}

/// The same, where `at` is the first byte in which the two differ.
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at < 16, shared(one.0@, next.0@, at as int), one.0@[at as int] != next.0@[at as int],
    ensures out == neighbours(one.0@, next.0@),
))]
fn steps_once(one: DatabaseId, next: DatabaseId, at: usize) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { first_difference(one.0@, next.0@, at as int); }
    if next.0[at] < one.0[at] { return false; }
    if next.0[at] - one.0[at] != 1 {
        #[cfg(verus_keep_ghost)]
        proof! { something_between(one.0@, next.0@, at as int, at as int); }
        return false;
    }
    let mut after: usize = at + 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at < after <= 16,
            shared(one.0@, next.0@, at as int),
            next.0@[at as int] == one.0@[at as int] + 1,
            forall|i: int| at < i < after ==> #[trigger] one.0@[i] == 255,
            forall|i: int| at < i < after ==> #[trigger] next.0@[i] == 0,
        decreases 16 - after,
    ))]
    while after < 16 {
        if one.0[after] != 255 || next.0[after] != 0 {
            #[cfg(verus_keep_ghost)]
            proof! { something_between(one.0@, next.0@, at as int, after as int); }
            return false;
        }
        after += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { nothing_between(one.0@, next.0@, at as int); }
    true
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FenceLineage {
    /// Enrollment at the opening and an active issuer of this exact lineage are both necessary.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (open_enrolled && active == Some(self)),
    ))]
    pub(crate) fn permits_claim(self, open_enrolled: bool, active: Option<Self>) -> bool {
        match active {
            Some(lineage) => open_enrolled && lineage == self,
            None => false,
        }
    }

    /// The lineage that a ledger begins with.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (FenceLineage { ledger, marker: 0, epoch: 0 })))]
    pub const fn first(ledger: DatabaseId) -> Self {
        Self {
            ledger,
            marker: 0,
            epoch: 0,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lower(self, other)))]
    fn precedes(self, other: Self) -> bool { matches!(self.cmp(&other), Ordering::Less) }

    /// The end of the range that holds this lineage and no later one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches FenceUpper::To(end) ==> end.ledger == self.ledger,
        forall|other: FenceLineage| other.ledger == self.ledger ==> #[trigger] ends_after(out, other) == !lower(self, other),
    ))]
    pub fn upper(self) -> FenceUpper {
        #[cfg(verus_keep_ghost)]
        proof! { two_ledgers(self.ledger, self.ledger); }
        if self.epoch < u32::MAX {
            FenceUpper::To(Self { ledger: self.ledger, marker: self.marker, epoch: self.epoch + 1 })
        } else if self.marker < u64::MAX {
            FenceUpper::To(Self { ledger: self.ledger, marker: self.marker + 1, epoch: 0 })
        } else {
            FenceUpper::IdEnd
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FenceSpan {
    /// The span of the lineages from `from` up to `upper`, where there are some and all are on one ledger. The first lineage
    /// of the next ledger ends the ledger of `from`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Some) == (upper matches FenceUpper::To(to) ==> on_one_ledger(from, to)),
        out matches Some(span) ==> {
            &&& span.start() == from
            &&& span.takes(from)
            &&& forall|lineage: FenceLineage| #[trigger] span.takes(lineage) == ranged(from, upper, lineage)
        },
    ))]
    pub fn new(from: FenceLineage, upper: FenceUpper) -> Option<Self> {
        #[cfg(verus_keep_ghost)]
        proof! { two_lineages(from, from); }
        let to = match upper {
            FenceUpper::To(to) => to,
            FenceUpper::IdEnd => return Some(Self { from, upper }),
        };
        if from.ledger.same(to.ledger) {
            if !from.precedes(to) { return None; }
            let span = Self { from, upper };
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|lineage: FenceLineage| #[trigger] span.takes(lineage) == ranged(from, upper, lineage) by {
                    two_ledgers(lineage.ledger, from.ledger);
                }
            }
            return Some(span);
        }
        if to.marker != 0 || to.epoch != 0 || !neighbouring(from.ledger, to.ledger) { return None; }
        let span = Self { from, upper: FenceUpper::IdEnd };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|lineage: FenceLineage| #[trigger] span.takes(lineage) == ranged(from, upper, lineage) by {
                two_ledgers(lineage.ledger, from.ledger);
                two_ledgers(lineage.ledger, to.ledger);
                assert(!(before(from.ledger.0@, lineage.ledger.0@) && before(lineage.ledger.0@, to.ledger.0@)));
            }
        }
        Some(span)
    }

    /// The span of one lineage alone.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.start() == only,
        forall|other: FenceLineage| #[trigger] out.takes(other) == (other == only),
    ))]
    pub fn lineage(only: FenceLineage) -> Self {
        let span = Self { from: only, upper: only.upper() };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|other: FenceLineage| #[trigger] span.takes(other) == (other == only) by {
                two_lineages(other, only);
                if other.ledger == only.ledger { assert(ends_after(span.upper, other) == !lower(only, other)); }
            }
        }
        span
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.start()))]
    pub const fn from(self) -> FenceLineage {
        self.from
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.end()))]
    pub const fn upper(self) -> FenceUpper {
        self.upper
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.takes(lineage)))]
    pub fn contains(self, lineage: FenceLineage) -> bool {
        lineage.ledger.same(self.from.ledger)
            && !lineage.precedes(self.from)
            && match self.upper {
                FenceUpper::To(end) => lineage.precedes(end),
                FenceUpper::IdEnd => true,
            }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(ledger: u128, marker: u64, epoch: u32) -> FenceLineage {
        FenceLineage { ledger: DatabaseId::from_log_number(ledger), marker, epoch }
    }

    #[test]
    fn lineages_stand_by_ledger_and_then_marker_and_then_epoch() {
        let line = [at(1, 0, 0), at(1, 0, 9), at(1, 1, 0), at(1, u64::MAX, u32::MAX), at(2, 0, 0), at(256, 0, 0)];
        for (i, one) in line.iter().enumerate() {
            for (j, other) in line.iter().enumerate() {
                assert_eq!((one.cmp(other), one.partial_cmp(other), one == other), (i.cmp(&j), Some(i.cmp(&j)), i == j));
            }
        }
    }

    #[test]
    fn only_the_next_ledger_ends_a_span() {
        let numbers = [0, 1, 0xfe, 0xff, 0x100, 0x101, 0xffff, 0x1_0000, 1 << 120, (1 << 120) - 1, u128::MAX - 1, u128::MAX];
        for one in numbers {
            for next in numbers {
                let expected = one.checked_add(1) == Some(next);
                assert_eq!(neighbouring(DatabaseId::from_log_number(one), DatabaseId::from_log_number(next)), expected, "{one} {next}");
                if one != next {
                    let span = FenceSpan::new(at(one, 3, 4), FenceUpper::To(at(next, 0, 0)));
                    assert_eq!(span.map(FenceSpan::upper), expected.then_some(FenceUpper::IdEnd));
                    assert_eq!(FenceSpan::new(at(one, 3, 4), FenceUpper::To(at(next, 0, 1))), None);
                }
            }
        }
    }

    #[test]
    fn a_span_takes_its_start_and_not_its_end() {
        let span = FenceSpan::new(at(7, 1, 2), FenceUpper::To(at(7, 3, 0))).unwrap();
        for (lineage, taken) in [(at(7, 1, 1), false), (at(7, 1, 2), true), (at(7, 2, u32::MAX), true), (at(7, 3, 0), false),
            (at(6, 2, 0), false), (at(8, 2, 0), false)] {
            assert_eq!(span.contains(lineage), taken, "{lineage:?}");
        }
        assert_eq!(FenceSpan::new(at(7, 1, 2), FenceUpper::To(at(7, 1, 2))), None);
        for lineage in [at(7, 1, 2), at(7, 1, u32::MAX), at(7, u64::MAX, u32::MAX)] {
            let alone = FenceSpan::lineage(lineage);
            assert!(alone.contains(lineage));
            assert!([at(7, 1, 1), at(7, 1, 3), at(7, 2, 0), at(8, 0, 0)].iter().all(|other| !alone.contains(*other)));
        }
        assert_eq!(FenceSpan::lineage(at(7, u64::MAX, u32::MAX)).upper(), FenceUpper::IdEnd);
    }
}
