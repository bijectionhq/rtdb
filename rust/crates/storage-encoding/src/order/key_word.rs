//! What a hash may read of a key without members.
//!
//! A table of keys compares only the rows whose hash is the probe's, so two keys that `=` or a group puts together must be
//! read alike, or the row is lost. [`OrderKey::word`] is all that such a hash reads. LAW `equal_heads_have_one_word`: keys
//! that `node::equal` finds equal have one word. A number is read as the double nearest to its value, with one zero and one
//! NaN, whatever its type and its scale. The caller rounds, and the law asks that it rounds by the value alone
//! ([`rounds_by_value`]). Only equal URIs can differ in how they are written, and a hash reads those by their normal form.

#![allow(unexpected_cfgs)]

use super::{key::{OrderKey, text_of}, local_time::TimePlace};
use rtdb_value::float_bits::numeric;
#[cfg(verus_keep_ghost)]
use super::{
    date_order::dates_that_tie_have_one_place, key::{buffer_of, is_date, is_number, place_of},
    node::{KeyHead, Rest, has_members, head_equality}, number::{Height, a_height_has_a_positive_divisor, heights, key_height, reads_heights},
    placed::placed_by,
    settled::settled_order,
};
#[cfg(verus_keep_ghost)]
use {
    rtdb_value::float_bits::numeric_of,
    rtdb_scalar::truth::{NullEquality, Order},
    crate::zone::{Zone, steady},
};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Word<'k> {
    Absent,
    Truth(bool),
    /// The bits of the double nearest to the number, with one zero and one NaN.
    Number(u64),
    /// A text, a keyword, a binary value or a UUID: `=` compares all four by their bytes.
    Bytes(&'k [u8]),
    /// A URI as it was written.
    Uri(&'k str),
    Time(TimePlace),
    /// The counts of a time, a duration, an interval, an object id or a range.
    One(i128),
    Two(i64, i64),
    Three(i32, i32, i64),
    /// A list, a set, a map or a struct, which is read by its members.
    Members,
}

#[cfg(verus_keep_ghost)]
verus! {

/// [`Word`], with its bytes and its text by content.
pub ghost enum Read {
    Absent,
    Truth(bool),
    Number(u64),
    Bytes(Seq<u8>),
    Uri(Seq<char>),
    Time(TimePlace),
    One(int),
    Two(int, int),
    Three(int, int, int),
    Members,
}

impl Word<'_> {
    pub open spec fn read(self) -> Read {
        match self {
            Word::Absent => Read::Absent,
            Word::Truth(truth) => Read::Truth(truth),
            Word::Number(bits) => Read::Number(bits),
            Word::Bytes(bytes) => Read::Bytes(bytes@),
            Word::Uri(text) => Read::Uri(text@),
            Word::Time(place) => Read::Time(place),
            Word::One(a) => Read::One(a as int),
            Word::Two(a, b) => Read::Two(a as int, b as int),
            Word::Three(a, b, c) => Read::Three(a as int, b as int, c as int),
            Word::Members => Read::Members,
        }
    }
}

/// The numeric form of the double nearest to a value.
pub type Rounding = spec_fn(Height) -> u64;

/// Numbers of one value round to one double.
pub open spec fn rounds_by_value(round: Rounding) -> bool {
    forall|a: Height, b: Height| a.2 > 0 && b.2 > 0 && #[trigger] heights(a, b) == Order::Equal ==> round(a) == round(b)
}

/// `nearest` gives the bits of the double that `round` names for the value of a number.
pub open spec fn rounds<'a, N: Fn(&OrderKey<'a>) -> u64>(nearest: N, round: Rounding) -> bool {
    &&& forall|key: &OrderKey<'a>| #[trigger] call_requires(nearest, (key,))
    &&& forall|key: &OrderKey<'a>, bits: u64| #[trigger] call_ensures(nearest, (key,), bits) && is_number(*key)
        ==> numeric_of(bits) == round(key_height(*key))
}

pub open spec fn read_of(round: Rounding, key: OrderKey<'_>) -> Read {
    match key {
        OrderKey::Null => Read::Absent,
        OrderKey::Bool(truth) => Read::Truth(truth),
        OrderKey::Int(_) | OrderKey::Decimal { .. } | OrderKey::Float(_) => Read::Number(round(key_height(key))),
        OrderKey::Text(_) | OrderKey::Keyword(_) | OrderKey::Binary(_) | OrderKey::Uuid(_) => Read::Bytes(buffer_of(key)->0),
        OrderKey::Uri(text) => Read::Uri(text@),
        OrderKey::Day(_) | OrderKey::Local(_) | OrderKey::Instant(_) => Read::Time(place_of(key)->0),
        OrderKey::TimeNanos(count) => Read::One(count as int),
        OrderKey::DurationNanos(count) => Read::One(count as int),
        OrderKey::IntervalDayNanos(count) => Read::One(count as int),
        OrderKey::IntervalYearMonth(count) => Read::One(count as int),
        OrderKey::Oid(id) => Read::One(id as int),
        OrderKey::RegClass(id) => Read::One(id as int),
        OrderKey::RegProc(id) => Read::One(id as int),
        OrderKey::IntervalDayTime { days, millis } => Read::Two(days as int, millis as int),
        OrderKey::TimestampTzRange { lower, upper } => Read::Two(lower as int, upper as int),
        OrderKey::IntervalMonthDayNano { months, days, nanos } => Read::Three(months as int, days as int, nanos as int),
        OrderKey::List(_) | OrderKey::Set(_) | OrderKey::Map(_) | OrderKey::Struct(_) => Read::Members,
    }
}

/// The place of a key is the settled order wherever that decides (`node::decide`).
pub open spec fn follows_settled<'a>(place: Rest<'a>) -> bool {
    forall|a: OrderKey<'a>, b: OrderKey<'a>| settled_order(a, b) is Some ==> #[trigger] place(a, b) == settled_order(a, b)->0
}

// LAW: keys that one zone placed and that `=` or a group puts together have one word, except that equal URIs may differ in
// how they are written.
pub proof fn equal_heads_have_one_word<'a>(
    nulls: NullEquality, place: Rest<'a>, zone: Zone, round: Rounding, a: OrderKey<'a>, b: OrderKey<'a>,
)
    requires
        follows_settled(place), reads_heights(place), rounds_by_value(round), steady(zone), placed_by(zone, a), placed_by(zone, b), !has_members(a), !has_members(b),
        head_equality(nulls, place, KeyHead::Key(a), KeyHead::Key(b)) == Some(Some(true)),
    ensures
        read_of(round, a) == read_of(round, b) || (a is Uri && b is Uri),
{
    if a is Null || b is Null {
        assert(a is Null && b is Null);
    } else if buffer_of(a) is Some && buffer_of(b) is Some {
        assert(buffer_of(a) == buffer_of(b));
    } else {
        assert(place(a, b) == Order::Equal);
        assert(settled_order(a, b) is None || settled_order(a, b) == Some(Order::Equal));
        if is_date(a) && is_date(b) { dates_that_tie_have_one_place(zone, a, b); }
        if is_number(a) && is_number(b) {
            a_height_has_a_positive_divisor(a);
            a_height_has_a_positive_divisor(b);
            assert(heights(key_height(a), key_height(b)) == Order::Equal);
        }
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> OrderKey<'a> {
    /// All that the hash of a key without members reads of it. `nearest` rounds a number to the nearest double and is asked
    /// for numbers only.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires is_number(*self) ==> call_requires(nearest, (self,)),
        ensures
            is_number(*self) ==> exists|bits: u64| #[trigger] call_ensures(nearest, (self,), bits)
                && out.read() == Read::Number(numeric_of(bits)),
            forall|round: Rounding| !is_number(*self) || #[trigger] rounds(nearest, round)
                ==> out.read() == read_of(round, *self),
    ))]
    pub fn word<N: Fn(&OrderKey<'a>) -> u64>(&self, nearest: N) -> Word<'_> {
        if let Some(bytes) = self.byte_buffer() { return Word::Bytes(bytes); }
        if let Some(place) = self.time_place() { return Word::Time(place); }
        match self {
            Self::Null => Word::Absent,
            Self::Bool(truth) => Word::Truth(*truth),
            Self::Int(_) | Self::Decimal { .. } | Self::Float(_) => Word::Number(numeric(nearest(self))),
            Self::Uri(text) => Word::Uri(text_of(text)),
            Self::TimeNanos(count) | Self::DurationNanos(count) | Self::IntervalDayNanos(count) => Word::One(*count),
            Self::IntervalYearMonth(count) | Self::Oid(count) | Self::RegClass(count) | Self::RegProc(count) => Word::One(*count as i128),
            Self::IntervalDayTime { days, millis } => Word::Two(*days as i64, *millis as i64),
            Self::TimestampTzRange { lower, upper } => Word::Two(*lower, *upper),
            Self::IntervalMonthDayNano { months, days, nanos } => Word::Three(*months, *days, *nanos),
            _ => Word::Members,
        }
    }
}
