//! The order of erase marks: by time, then by version, then by ordinal.
//!
//! The exactly erased versions of a table are a map under a row and a mark, so a proof over that map first needs
//! [`marks_are_ordered`]. The order is the one that the derived comparison had.
//!
//! Verus area `bound_erases`.
#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use rtdb_value::{lawful_keys::lawful_through, timestamp::Timestamp, timestamp_order::{time_cmp_is_order, time_order, times_are_ordered}};
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{group_laws_cmp, obeys_cmp, obeys_cmp_concrete_eq}, prelude::*,
    std_specs::cmp::{self as orders, OrdSpec, PartialEqSpec, PartialOrdSpec},
};

use super::mark_step::EraseMark;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn number_order(a: u64, b: u64) -> Ordering {
    if a < b { Ordering::Less } else if a > b { Ordering::Greater } else { Ordering::Equal }
}

pub open spec fn mark_order(a: EraseMark, b: EraseMark) -> Ordering {
    match time_order(a.time, b.time) {
        Ordering::Equal => match number_order(a.version, b.version) {
            Ordering::Equal => number_order(a.ordinal, b.ordinal),
            decided => decided,
        },
        decided => decided,
    }
}

/// What an ordered set or map of marks needs. Two that compare equal are one.
pub proof fn marks_are_ordered()
    ensures obeys_cmp::<EraseMark>(), obeys_cmp_concrete_eq::<EraseMark>(),
{
    broadcast use group_laws_cmp;
    times_are_ordered();
    assert(obeys_cmp::<(u64, u64)>());
    assert(obeys_cmp::<(Timestamp, (u64, u64))>());
    let parts = |mark: EraseMark| (mark.time, (mark.version, mark.ordinal));
    assert forall|x: EraseMark, y: EraseMark| #[trigger] x.eq_spec(&y) == parts(x).eq_spec(&parts(y)) by {
        time_cmp_is_order(x.time, y.time);
        assert(parts(x).1.eq_spec(&parts(y).1) == (x.version == y.version && x.ordinal == y.ordinal));
    }
    assert forall|x: EraseMark, y: EraseMark| #[trigger] x.partial_cmp_spec(&y) == parts(x).partial_cmp_spec(&parts(y)) by {
        time_cmp_is_order(x.time, y.time);
        assert(x.time.partial_cmp_spec(&y.time) == Some(time_order(x.time, y.time)));
        assert(parts(x).1.partial_cmp_spec(&parts(y).1) == Some(mark_order(EraseMark { time: y.time, ..x }, y)));
    }
    assert forall|x: EraseMark, y: EraseMark| #[trigger] x.cmp_spec(&y) == parts(x).cmp_spec(&parts(y)) by {
        time_cmp_is_order(x.time, y.time);
        assert(x.time.cmp_spec(&y.time) == time_order(x.time, y.time));
        assert(parts(x).1.cmp_spec(&parts(y).1) == mark_order(EraseMark { time: y.time, ..x }, y));
    }
    lawful_through::<EraseMark, (Timestamp, (u64, u64))>(parts);
    assert forall|a: EraseMark, b: EraseMark| (#[trigger] a.cmp_spec(&b) == Ordering::Equal) <==> a == b by {}
}

impl orders::PartialEqSpecImpl for EraseMark {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { *self == *other }
}

impl orders::PartialOrdSpecImpl for EraseMark {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    open spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(mark_order(*self, *other)) }
}

impl orders::OrdSpecImpl for EraseMark {
    open spec fn obeys_cmp_spec() -> bool { true }
    open spec fn cmp_spec(&self, other: &Self) -> Ordering { mark_order(*self, *other) }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PartialEq for EraseMark {
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self == *other)))]
    fn eq(&self, other: &Self) -> bool {
        self.time.0 == other.time.0 && self.version == other.version && self.ordinal == other.ordinal
    }
}

impl Eq for EraseMark {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PartialOrd for EraseMark {
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(mark_order(*self, *other))))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        if self.time.0 != other.time.0 { return Some(if self.time.0 < other.time.0 { Ordering::Less } else { Ordering::Greater }); }
        if self.version != other.version { return Some(if self.version < other.version { Ordering::Less } else { Ordering::Greater }); }
        Some(if self.ordinal < other.ordinal { Ordering::Less } else if other.ordinal < self.ordinal { Ordering::Greater } else { Ordering::Equal })
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Ord for EraseMark {
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == mark_order(*self, *other)))]
    fn cmp(&self, other: &Self) -> Ordering {
        if self.time.0 != other.time.0 { return if self.time.0 < other.time.0 { Ordering::Less } else { Ordering::Greater }; }
        if self.version != other.version { return if self.version < other.version { Ordering::Less } else { Ordering::Greater }; }
        if self.ordinal < other.ordinal { Ordering::Less } else if other.ordinal < self.ordinal { Ordering::Greater } else { Ordering::Equal }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use rtdb_value::timestamp::Timestamp;

    use super::EraseMark;

    #[test]
    fn marks_compare_by_time_then_version_then_ordinal() {
        let parts: Vec<_> = [i64::MIN, 0, i64::MAX].into_iter()
            .flat_map(|time| [0, u64::MAX].into_iter().flat_map(move |version| [0, 7].map(|ordinal| (time, version, ordinal)))).collect();
        let mark = |(time, version, ordinal): (i64, u64, u64)| EraseMark { time: Timestamp(time), version, ordinal };
        for &one in &parts {
            for &other in &parts {
                assert_eq!((mark(one).cmp(&mark(other)), mark(one) == mark(other)), (one.cmp(&other), one == other));
            }
        }
    }
}
