//! What a hash may read of a key without members.
//!
//! A table of keys compares only the rows whose hash is the probe's, so two keys that `=` or a group puts together must be
//! read alike, or the row is lost. [`OrderKey::word`] is all that such a hash reads. LAW `equal_heads_have_one_word`: keys
//! that `node::equal` finds equal have one word. Only two families need a further step, since their equal keys can look
//! different: numbers, which a hash reads by `scalar_order::numeral` or as the double nearest to them, and URIs, which it
//! reads by their normal form.

#![allow(unexpected_cfgs)]

use super::{key::{OrderKey, text_of}, local_time::TimePlace};
#[cfg(verus_keep_ghost)]
use super::{
    key::{buffer_of, is_number, place_of}, local_time::{day_order, instant_order},
    node::{KeyHead, Rest, has_members, head_equality}, settled::settled_order,
};
#[cfg(verus_keep_ghost)]
use crate::truth::{NullEquality, Order};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Word<'k> {
    Absent,
    Truth(bool),
    /// The key itself says which number.
    Number,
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
    Number,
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
            Word::Number => Read::Number,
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

pub open spec fn read_of(key: OrderKey<'_>) -> Read {
    match key {
        OrderKey::Null => Read::Absent,
        OrderKey::Bool(truth) => Read::Truth(truth),
        OrderKey::Int(_) | OrderKey::Decimal { .. } | OrderKey::Float(_) => Read::Number,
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

/// Two dates or local times that show one reading stand at one place, as one session zone puts them (Lean
/// `RTDB.Query.KeyHash.Time.same_iff_place`).
pub open spec fn one_zone(a: OrderKey<'_>, b: OrderKey<'_>) -> bool {
    match (a, b) {
        (OrderKey::Local(x), OrderKey::Local(y)) =>
            instant_order(x.shown(), y.shown()) == Order::Equal ==> x.placed_at() == y.placed_at(),
        (OrderKey::Day(day), OrderKey::Local(local)) | (OrderKey::Local(local), OrderKey::Day(day)) =>
            day_order(day, local.shown()) == Order::Equal ==> Some(local.placed_at()) == place_of(OrderKey::Day(day)),
        _ => true,
    }
}

// LAW: keys that `=` or a group puts together have one word, except that equal numbers and equal URIs may differ in how
// they are written.
pub proof fn equal_heads_have_one_word<'a>(nulls: NullEquality, place: Rest<'a>, a: OrderKey<'a>, b: OrderKey<'a>)
    requires
        follows_settled(place), one_zone(a, b), !has_members(a), !has_members(b),
        head_equality(nulls, place, KeyHead::Key(a), KeyHead::Key(b)) == Some(Some(true)),
    ensures
        read_of(a) == read_of(b) || (a is Uri && b is Uri),
        is_number(a) == is_number(b),
{
    if a is Null || b is Null {
        assert(a is Null && b is Null);
    } else if buffer_of(a) is Some && buffer_of(b) is Some {
        assert(buffer_of(a) == buffer_of(b));
    } else {
        assert(place(a, b) == Order::Equal);
        assert(settled_order(a, b) is None || settled_order(a, b) == Some(Order::Equal));
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl OrderKey<'_> {
    /// All that the hash of a key without members reads of it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.read() == read_of(*self)))]
    pub fn word(&self) -> Word<'_> {
        if let Some(bytes) = self.byte_buffer() { return Word::Bytes(bytes); }
        if let Some(place) = self.time_place() { return Word::Time(place); }
        match self {
            Self::Null => Word::Absent,
            Self::Bool(truth) => Word::Truth(*truth),
            Self::Int(_) | Self::Decimal { .. } | Self::Float(_) => Word::Number,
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
