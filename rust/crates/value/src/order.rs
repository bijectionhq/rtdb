//! Exact structural ordering for RTDB values, Arrow cells, and index bounds (Pass I §3.4, X4').
//!
//! [`OrderKey`] is the single total order across RTDB:
//! - Integers (signed and unsigned) compare as exact `i128` (never signed-cast unsigned).
//! - Decimals compare exactly across arbitrary signed 32-bit scales and 128/256-bit coefficients.
//! - Floats (`TotalF64`) compare exactly against integers and decimals by mathematical value:
//!   `-inf < exact/finite < +inf < NaN`, with `-0.0 == +0.0 == 0` and all `NaN` values equal.
//! - Two dates or local timestamps compare as stored, and two zoned timestamps as instants.
//!   Only a date or local timestamp beside a zoned one is placed in an explicit [`ZoneId`].
//! - Nested collections (`List`, `Set`, `Map`, `Struct`) have a stated lexicographic total order.
//! - Every interval has a place in the order, also one with months. That place serves sorts alone. [`OrderKey`] has no
//!   `Ord`: a sort asks [`Direction`] or [`OrderBound`], and a comparison asks [`OrderKey::sql_cmp`], [`compare_values`] or
//!   its siblings, which refuse an interval without a fixed length.
//! - [`Direction`] and [`OrderBound`] provide the `(OrderKey, Iid)` total order used by sorts, cursors, and side-index
//!   bounds.

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod coefficient;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key;
#[cfg_attr(not(feature = "arrow"), allow(dead_code, reason = "Only a value or an Arrow cell makes the key of an interval."))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod compared;
#[cfg_attr(not(feature = "arrow"), allow(dead_code, reason = "Only a value or an Arrow cell makes the key of an interval."))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod interval;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_word;
#[cfg(verus_keep_ghost)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod date_order;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod local_time;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod matching;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod node;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod placed;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod settled;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod number;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod order_step;
#[cfg_attr(not(feature = "arrow"), allow(dead_code, reason = "Only a value shows its zeros."))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod zeros;
pub use interval::Refused;
pub use key::{DecimalCoeff, OrderKey, TotalF64};
pub use key_word::Word;
pub use local_time::{LocalTime, TimePlace};
use node::KeyNode;
use number::{Number, Part};

use std::borrow::Cow;
use std::cmp::Ordering;
use std::convert::Infallible;

use num_bigint::BigInt;
use num_traits::Zero;
use serde::{Deserialize, Serialize};

use crate::calendar::{CivilDate, CivilDateTime};
use crate::error::{Anomaly, Result};
use crate::id::Iid;
use crate::instant_text::Instant;
use crate::key_order;
use crate::{tree, truth};
use crate::logical::TimeUnit;
use crate::zone::ZoneId;

impl TotalF64 {
    /// Canonicalizes `-0.0` to `+0.0` and any `NaN` to canonical `f64::NAN`.
    pub fn new(value: f64) -> Self {
        Self(f64::from_bits(crate::float_bits::numeric(value.to_bits())))
    }

    pub const fn get(self) -> f64 {
        self.0
    }
}

impl PartialEq for TotalF64 {
    fn eq(&self, other: &Self) -> bool {
        crate::native_order::ties(self.cmp(other))
    }
}

impl Eq for TotalF64 {}

impl PartialOrd for TotalF64 {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for TotalF64 {
    fn cmp(&self, other: &Self) -> Ordering {
        crate::float_order::cmp_f64(self.0, other.0)
    }
}

impl Serialize for TotalF64 {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let canonical = Self::new(self.0);
        serializer.serialize_u64(canonical.0.to_bits())
    }
}

impl<'de> Deserialize<'de> for TotalF64 {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        u64::deserialize(deserializer).map(|bits| Self::new(f64::from_bits(bits)))
    }
}

impl<'a> DecimalCoeff<'a> {
    pub fn into_owned(self) -> DecimalCoeff<'static> {
        match self {
            Self::I128(v) => DecimalCoeff::I128(v),
            Self::Bytes(b) => DecimalCoeff::Bytes(Cow::Owned(b.into_owned())),
        }
    }

    pub fn to_bigint(&self) -> BigInt {
        match self {
            Self::I128(v) => BigInt::from(*v),
            Self::Bytes(bytes) if order_step::decimal_bytes_empty(bytes.len()) => BigInt::zero(),
            Self::Bytes(bytes) => BigInt::from_signed_bytes_be(bytes),
        }
    }
}

/// Where `zone` resolves a reading of its clocks.
fn found(reading: Instant, zone: ZoneId) -> Result<placed::Found> {
    zone.locate(reading.seconds()).map(|(offset, skipped)| (offset.seconds(), skipped))
}

/// An owned [`OrderKey`] that can outlive the batch or value it was constructed from.
pub type OwnedOrderKey = OrderKey<'static>;

impl<'a> OrderKey<'a> {
    fn into_owned_temporal(self) -> OwnedOrderKey {
        match self {
            Self::Day(d) => OrderKey::Day(d),
            Self::Local(local) => OrderKey::Local(local),
            Self::Instant(i) => OrderKey::Instant(i),
            Self::TimeNanos(t) => OrderKey::TimeNanos(t),
            Self::DurationNanos(d) => OrderKey::DurationNanos(d),
            other => other.into_owned_interval(),
        }
    }

    fn into_owned_interval(self) -> OwnedOrderKey {
        match self {
            Self::IntervalYearMonth(m) => OrderKey::IntervalYearMonth(m),
            Self::IntervalDayNanos(n) => OrderKey::IntervalDayNanos(n),
            Self::IntervalDayTime { days, millis } => OrderKey::IntervalDayTime { days, millis },
            Self::IntervalMonthDayNano { months, days, nanos } => OrderKey::IntervalMonthDayNano { months, days, nanos },
            other => other.into_owned_bytes_or_oid(),
        }
    }

    fn into_owned_bytes_or_oid(self) -> OwnedOrderKey {
        match self {
            Self::Text(s) => OrderKey::Text(Cow::Owned(s.into_owned())),
            Self::Binary(b) => OrderKey::Binary(Cow::Owned(b.into_owned())),
            Self::Uuid(u) => OrderKey::Uuid(u),
            Self::Keyword(k) => OrderKey::Keyword(Cow::Owned(k.into_owned())),
            Self::Uri(u) => OrderKey::Uri(Cow::Owned(u.into_owned())),
            other => other.into_owned_oid_or_collection(),
        }
    }

    fn into_owned_oid_or_collection(self) -> OwnedOrderKey {
        match self {
            Self::Oid(o) => OrderKey::Oid(o),
            Self::RegClass(r) => OrderKey::RegClass(r),
            Self::RegProc(r) => OrderKey::RegProc(r),
            Self::TimestampTzRange { lower, upper } => OrderKey::TimestampTzRange { lower, upper },
            other => other.into_owned_collection(),
        }
    }

    fn into_owned_collection(self) -> OwnedOrderKey {
        match self {
            Self::List(items) => OrderKey::List(items.into_iter().map(OrderKey::into_owned).collect()),
            Self::Set(items) => OrderKey::Set(items.into_iter().map(OrderKey::into_owned).collect()),
            Self::Map(entries) => OrderKey::Map(entries.into_iter().map(|(k, v)| (k.into_owned(), v.into_owned())).collect()),
            Self::Struct(fields) => OrderKey::Struct(fields.into_iter().map(|(k, v)| (Cow::Owned(k.into_owned()), v.into_owned())).collect()),
            _ => OrderKey::Null,
        }
    }

    pub fn into_owned(self) -> OwnedOrderKey {
        match self {
            Self::Null => OrderKey::Null,
            Self::Bool(b) => OrderKey::Bool(b),
            Self::Int(i) => OrderKey::Int(i),
            Self::Decimal { unscaled, scale } => OrderKey::Decimal { unscaled: unscaled.into_owned(), scale },
            Self::Float(f) => OrderKey::Float(f),
            other => other.into_owned_temporal(),
        }
    }

    fn as_borrowed_temporal(&self) -> OrderKey<'_> {
        match self {
            Self::Day(d) => OrderKey::Day(*d),
            Self::Local(local) => OrderKey::Local(*local),
            Self::Instant(i) => OrderKey::Instant(*i),
            Self::TimeNanos(t) => OrderKey::TimeNanos(*t),
            Self::DurationNanos(d) => OrderKey::DurationNanos(*d),
            other => other.as_borrowed_interval(),
        }
    }

    fn as_borrowed_interval(&self) -> OrderKey<'_> {
        match self {
            Self::IntervalYearMonth(m) => OrderKey::IntervalYearMonth(*m),
            Self::IntervalDayNanos(n) => OrderKey::IntervalDayNanos(*n),
            Self::IntervalDayTime { days, millis } => OrderKey::IntervalDayTime { days: *days, millis: *millis },
            Self::IntervalMonthDayNano { months, days, nanos } => OrderKey::IntervalMonthDayNano { months: *months, days: *days, nanos: *nanos },
            other => other.as_borrowed_bytes_or_oid(),
        }
    }

    fn as_borrowed_bytes_or_oid(&self) -> OrderKey<'_> {
        match self {
            Self::Text(s) => OrderKey::Text(Cow::Borrowed(s.as_ref())),
            Self::Binary(b) => OrderKey::Binary(Cow::Borrowed(b.as_ref())),
            Self::Uuid(u) => OrderKey::Uuid(*u),
            Self::Keyword(k) => OrderKey::Keyword(Cow::Borrowed(k.as_ref())),
            Self::Uri(u) => OrderKey::Uri(Cow::Borrowed(u.as_ref())),
            other => other.as_borrowed_oid_or_collection(),
        }
    }

    fn as_borrowed_oid_or_collection(&self) -> OrderKey<'_> {
        match self {
            Self::Oid(o) => OrderKey::Oid(*o),
            Self::RegClass(r) => OrderKey::RegClass(*r),
            Self::RegProc(r) => OrderKey::RegProc(*r),
            Self::TimestampTzRange { lower, upper } => OrderKey::TimestampTzRange { lower: *lower, upper: *upper },
            other => other.as_borrowed_collection(),
        }
    }

    fn as_borrowed_collection(&self) -> OrderKey<'_> {
        match self {
            Self::List(items) => OrderKey::List(items.iter().map(OrderKey::as_borrowed).collect()),
            Self::Set(items) => OrderKey::Set(items.iter().map(OrderKey::as_borrowed).collect()),
            Self::Map(entries) => OrderKey::Map(entries.iter().map(|(k, v)| (k.as_borrowed(), v.as_borrowed())).collect()),
            Self::Struct(fields) => OrderKey::Struct(fields.iter().map(|(k, v)| (Cow::Borrowed(k.as_ref()), v.as_borrowed())).collect()),
            _ => OrderKey::Null,
        }
    }

    pub fn as_borrowed(&self) -> OrderKey<'_> {
        match self {
            Self::Null => OrderKey::Null,
            Self::Bool(b) => OrderKey::Bool(*b),
            Self::Int(i) => OrderKey::Int(*i),
            Self::Decimal { unscaled, scale } => OrderKey::Decimal { unscaled: unscaled.as_borrowed(), scale: *scale },
            Self::Float(f) => OrderKey::Float(*f),
            other => other.as_borrowed_temporal(),
        }
    }

    /// The order of SQL's `<`, `<=`, `>`, `>=` and BETWEEN: byte buffers of any kinds by their unsigned bytes, and any
    /// other pair as [`Self::compared`] says. Over byte buffers it is a total order whose ties are exactly those of
    /// [`Self::sql_eq`] (`lex::order`, `lex::transitive`).
    pub fn sql_cmp(&self, other: &OrderKey<'a>) -> std::result::Result<Ordering, Refused> {
        self.predicate(other, &|left: &OrderKey<'a>, right: &OrderKey<'a>| {
            left.byte_buffer().zip(right.byte_buffer()).map(|(left, right)| crate::lex_native::compare(left, right))
        })
    }

    /// The order of a predicate whose `=` is [`Self::sql_eq`], with `bytes` deciding two byte buffers of any kinds, or
    /// leaving them to the walk. It reads the members of lists and structs as `=` does, so a pair that `=` holds for is
    /// neither less nor greater. `=` compares two sets or two maps by their places, and so does this.
    fn predicate(
        &self, other: &OrderKey<'a>, bytes: &impl Fn(&OrderKey<'a>, &OrderKey<'a>) -> Option<Ordering>,
    ) -> std::result::Result<Ordering, Refused> {
        self.walk(other, &|left: &OrderKey<'a>, right: &OrderKey<'a>| {
            if let Some(refused) = compared::refused(left, right) { return Err(refused); }
            Ok(match (left, right) {
                (Self::Set(_), Self::Set(_)) | (Self::Map(_), Self::Map(_)) => Some(left.compared(right)?),
                _ => bytes(left, right),
            })
        })
    }

    /// Which of two values is the greater, or why that has no answer. Every pair of intervals that the walk reads must
    /// have two lengths of one unit (`compared::refused`), at any depth of a list, a set, a map or a struct.
    fn compared(&self, other: &OrderKey<'a>) -> std::result::Result<Ordering, Refused> {
        self.walk(other, &|left: &OrderKey<'a>, right: &OrderKey<'a>| compared::refused(left, right).map_or(Ok(None), Err))
    }

    /// The place of a key beside another in the one sequence that every sort follows. It answers no comparison of values:
    /// an interval with months has a place and no length. So it is private here, and [`Direction`] and [`OrderBound`]
    /// are its only readers outside.
    fn place(&self, other: &OrderKey<'a>) -> Ordering {
        let Ok(order) = self.walk(other, &|_: &OrderKey<'a>, _: &OrderKey<'a>| Ok::<_, Infallible>(None));
        order
    }

    /// The one walk behind [`Self::place`] and [`Self::compared`], so a comparison that is not refused gives the place.
    /// `first` is asked about each pair before the pair is read: it refuses the pair, or orders it, or leaves it to the walk.
    fn walk<E>(
        &self, other: &OrderKey<'a>, first: &impl Fn(&OrderKey<'a>, &OrderKey<'a>) -> std::result::Result<Option<Ordering>, E>,
    ) -> std::result::Result<Ordering, E> {
        tree::walk(&KeyNode::Key(self), &KeyNode::Key(other), |left, right| {
            node::decide(left, right, |left, right| Ok(first(left, right)?.map(truth::Order::from)), unsettled)
        }).map(Ordering::from)
    }

    /// SQL three-valued equality over two order keys: the equality of the order a predicate compares by
    /// ([`compare_predicate_values`]: the total order, with byte buffers of different families compared by their bytes).
    /// So `=` holds exactly when `<=` and `>=` do, for every family (Lean `Relational.compared_eq_le_ge`,
    /// `Relational.key_equality_is_order`).
    /// Returns `None` if an outer operand is `Null` (or a nested element is `Null` with all other
    /// elements equal). Every NaN equals every other NaN and no number; `-0.0 = 0` yields `Some(true)`.
    /// URIs are equal when their normal forms are, and a local time meets an instant where the session zone places it.
    pub fn sql_eq(&self, other: &OrderKey<'a>) -> Option<bool> {
        self.equality(other, truth::NullEquality::Unknown)
    }

    /// SQL equality with `nulls` deciding for an absent key, in the elements of a list and the fields of a struct as for
    /// the key itself (Lean `Operators.together`).
    fn equality(&self, other: &OrderKey<'a>, nulls: truth::NullEquality) -> Option<bool> {
        tree::agree(&KeyNode::Key(self), &KeyNode::Key(other), |left, right| {
            node::equal(left, right, nulls, |left, right| left.place(right).into())
        })
    }

    /// Whether SQL's GROUP BY, DISTINCT and set operations put two keys together. Both zeros are one group.
    /// A native typed read groups by another relation, which keeps the zeros apart (`rtdb_typed_model` `tuple_expr::GroupKey`).
    ///
    /// It is SQL equality with NULL equal to NULL at any depth, except that a zoned timestamp never joins a date or a
    /// local timestamp: a group holds values of one kind, so the kind of the value it shows does not depend on which row
    /// arrived first. The relation is an equivalence, so every value is in one group with itself.
    pub fn same_sql_group(&self, other: &OrderKey<'a>) -> bool {
        self.not_distinct(other) && self.same_kind(other)
    }

    /// `IS NOT DISTINCT FROM`: SQL equality with NULL equal to NULL at any depth.
    pub fn not_distinct(&self, other: &OrderKey<'a>) -> bool {
        self.equality(other, truth::NullEquality::Grouped) == Some(true)
    }

    /// Whether two equal keys hold zoned timestamps at the same positions.
    fn same_kind(&self, other: &OrderKey<'a>) -> bool {
        matching::of_one_kind(&KeyNode::Key(self), &KeyNode::Key(other), nodes_tie, node::kinds)
    }
}

/// Whether two nodes stand at one place in the sequence of [`OrderKey::place`].
fn nodes_tie<'k, 'a>(left: &KeyNode<'k, 'a>, right: &KeyNode<'k, 'a>) -> bool {
    let Ok(order) = tree::walk(left, right, |left, right| node::decide(left, right, |_, _| Ok::<_, Infallible>(None), unsettled));
    matches!(order, truth::Order::Equal)
}

impl PartialEq for OrderKey<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.place(other) == Ordering::Equal
    }
}

impl Eq for OrderKey<'_> {}

/// The order of two numbers that are not both integers, or of two URIs: what `settled` leaves to a caller.
#[allow(clippy::unreachable, reason = "`settled` and the members answer every other pair.")]
#[allow(clippy::expect_used, reason = "`to_str_radix(10)` writes a sign and at least one digit, and any default order would be a wrong answer.")]
fn unsettled(left: &OrderKey<'_>, right: &OrderKey<'_>) -> truth::Order {
    if let (Some(left), Some(right)) = (number_in(left), number_in(right)) {
        return number::compare(left, right, digits).expect("a big integer's radix-10 text is a numeral");
    }
    match (left, right) {
        (OrderKey::Uri(a), OrderKey::Uri(b)) => uri_form(a).cmp(&uri_form(b)).into(),
        _ => unreachable!("`settled` answers every other pair"),
    }
}

fn number_in<'k, 'a>(key: &'k OrderKey<'a>) -> Option<Number<'k, 'a>> {
    match key {
        OrderKey::Int(value) => Some(Number::Integer(*value)),
        OrderKey::Decimal { unscaled, scale } => Some(Number::Decimal(unscaled, *scale)),
        OrderKey::Float(value) => Some(Number::Double(value.get().to_bits())),
        _ => None,
    }
}

/// The digits of a big integer. Trusted: `num-bigint` multiplies, shifts and writes exactly.
fn digits(part: Part<'_, '_>) -> Vec<u8> {
    match part {
        Part::Integer(value) => BigInt::from(value),
        Part::Coefficient(coefficient) => coefficient.to_bigint(),
        Part::Product { significand, negative, of_five, times } => {
            let size = if of_five { BigInt::from(significand) * BigInt::from(5u8).pow(times as u32) } else { BigInt::from(significand) << times };
            if negative { -size } else { size }
        }
    }.to_str_radix(10).into_bytes()
}

/// Ordering direction for one key column (ascending/descending and null placement).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Direction {
    pub descending: bool,
    pub nulls_first: bool,
}

impl Direction {
    pub const ASC_NULLS_LAST: Self = Self { descending: false, nulls_first: false };
    pub const DESC_NULLS_FIRST: Self = Self { descending: true, nulls_first: true };
    pub const DESC_NULLS_LAST: Self = Self { descending: true, nulls_first: false };

    pub const fn new(descending: bool, nulls_first: bool) -> Self {
        Self { descending, nulls_first }
    }

    /// Compares two [`OrderKey`]s under this direction's sort order and null placement. Every sort, window order and merge
    /// uses this one sequence. It gives an interval with months a fixed place that says nothing of its length, so it
    /// answers no comparison of values: those go through [`OrderKey::sql_cmp`], [`compare_values`],
    /// [`compare_predicate_values`] or [`compare_sql_values`], which refuse such an interval.
    pub fn compare_key<'a>(self, left: &OrderKey<'a>, right: &OrderKey<'a>) -> Ordering {
        match key_order::by_absence(self.nulls_first, left.is_null(), right.is_null()) {
            Some(order) => order.into(),
            None => key_order::directed(self.descending, left.place(right).into()).into(),
        }
    }

    /// Compares two values under this direction. It answers as [`Self::compare_key`] does or refuses.
    #[cfg(feature = "arrow")]
    fn compare_present<'a>(self, left: &OrderKey<'a>, right: &OrderKey<'a>) -> std::result::Result<Ordering, Refused> {
        Ok(match key_order::by_absence(self.nulls_first, left.is_null(), right.is_null()) {
            Some(order) => order.into(),
            None => key_order::directed(self.descending, left.compared(right)?.into()).into(),
        })
    }

    /// Compares two `(OrderKey, Iid)` pairs under this direction's total order.
    pub fn compare_row<'a>(
        self,
        left_key: &OrderKey<'a>,
        left_iid: Iid,
        right_key: &OrderKey<'a>,
        right_iid: Iid,
    ) -> Ordering {
        self.compare_key(left_key, right_key).then_with(|| {
            key_order::directed(self.descending, left_iid.cmp(&right_iid).into()).into()
        })
    }
}

/// An owned lower bound on remaining rows in a cursor's direction (cross-pass X4').
/// Owns its [`OwnedOrderKey`] because it outlives the batch from which it was read.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderBound {
    pub key: OwnedOrderKey,
    pub iid: Option<Iid>,
    pub direction: Direction,
}

impl OrderBound {
    pub fn new(key: OwnedOrderKey, iid: Option<Iid>, direction: Direction) -> Self {
        Self { key, iid, direction }
    }

    pub fn key(&self) -> &OwnedOrderKey {
        &self.key
    }

    pub fn iid(&self) -> Option<Iid> {
        self.iid
    }

    pub fn direction(&self) -> Direction {
        self.direction
    }

    /// Compares a candidate `(key, iid)` against this bound in `self.direction`.
    /// When `self.iid` is `None`, ties on `key` return [`Ordering::Equal`] (any iid at that key).
    pub fn compare_row(&self, key: &OrderKey<'_>, iid: Iid) -> Ordering {
        match self.iid {
            Some(bound_iid) => self.direction.compare_row(key, iid, &self.key, bound_iid),
            None => self.direction.compare_key(key, &self.key),
        }
    }

    /// Returns `true` if `(key, iid)` falls strictly before this bound in `self.direction`.
    pub fn precedes(&self, key: &OrderKey<'_>, iid: Iid) -> bool {
        order_step::bound_precedes(self.compare_row(key, iid) == Ordering::Less)
    }
}

impl From<Refused> for Anomaly {
    fn from(refused: Refused) -> Self {
        match refused {
            Refused::Units =>
                Self::from_code(crate::errors::INTERVAL_UNITS_DIFFER, "Cannot compare intervals with different units"),
            Refused::DayTime =>
                Self::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "compare is not applicable to day-time intervals"),
            Refused::Months => Self::from_code(crate::errors::INTERVAL_MONTHS_UNCOMPARABLE,
                "Cannot compare month-day-micro/nano intervals when month component is non-zero."),
        }
    }
}

// ---------------------------------------------------------------------------
// Exact numeric and temporal comparison helpers
// ---------------------------------------------------------------------------

/// What a URI compares by: its normal form, or its text where that does not parse. The texts that do not parse
/// come after every URI.
fn uri_form(text: &str) -> std::result::Result<crate::uri::UriForm<'_>, &str> {
    crate::uri::UriParts::parse(text).map(|parts| parts.form()).map_err(|_| text)
}

// ---------------------------------------------------------------------------
// Temporal constructors (usable without the `arrow` feature)
// ---------------------------------------------------------------------------

impl<'a> OrderKey<'a> {
    /// Converts a calendar epoch day into an [`OrderKey`] under an explicit timezone.
    /// Under UTC this produces [`OrderKey::Day`]; elsewhere it is the reading of the day's midnight, placed at the
    /// first instant of the day.
    pub fn from_day(epoch_day: i64, zone: ZoneId) -> Result<Self> {
        if order_step::day_uses_utc_fast_path(zone.fixed_offset() == Some(crate::zone::FixedOffset::UTC)) {
            return Ok(placed::utc_day(epoch_day));
        }
        let midnight = CivilDateTime::midnight(CivilDate::from_epoch_day(epoch_day)?);
        placed::midnight(Instant::new(midnight.epoch_second(), midnight.nano())?, |reading| found(reading, zone))
    }

    /// Converts a timestamp tick count into an [`OrderKey::Instant`] if it is `zoned`, and otherwise into an
    /// [`OrderKey::Local`] placed in `zone`.
    pub fn from_timestamp(value: i64, unit: TimeUnit, zoned: bool, zone: ZoneId) -> Result<Self> {
        let per_sec = unit.units_per_second();
        let secs = value.div_euclid(per_sec);
        let rem = value.rem_euclid(per_sec);
        let nanos = (rem * (1_000_000_000 / per_sec)) as u32;
        // Only a local time must lie in the calendar.
        if order_step::timestamp_needs_calendar_check(zoned) { CivilDateTime::from_epoch_second(secs, nanos)?; }
        placed::timestamp(Instant::new(secs, nanos)?, zoned, |reading| found(reading, zone))
    }

    /// Converts a time-of-day tick count into [`OrderKey::TimeNanos`].
    pub fn from_time(value: i64, unit: TimeUnit) -> Self {
        Self::TimeNanos(unit.nanos(value))
    }

    /// Converts a duration tick count into [`OrderKey::DurationNanos`].
    pub fn from_duration(value: i64, unit: TimeUnit) -> Self {
        Self::DurationNanos(unit.nanos(value))
    }
}

// ---------------------------------------------------------------------------
// Value and Arrow conversions (feature = "arrow")
// ---------------------------------------------------------------------------

/// Which order the ordered comparisons of a predicate read. The two differ only where byte buffers of two kinds meet.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PredicateOrder {
    /// Two kinds of byte buffers compare by their signed bytes ([`compare_predicate_values`]).
    Shared,
    /// SQL's own order ([`compare_sql_values`]).
    Sql,
}

#[cfg(feature = "arrow")]
pub use arrow_support::{compare_extremum_values, compare_predicate_values, compare_sql_values, compare_values};

#[cfg(feature = "arrow")]
mod arrow_support {
    use super::*;
    use super::{compared::month_day_key, interval::Interval, zeros::Zeros};
    use crate::calendar::MILLIS_PER_DAY;
    use crate::decimal_arrow::decimal_scale;
    use crate::extension::{EXTENSION_NAME_KEY, ExtensionType};
    use crate::period_relation::Period;
    use crate::value::Value;

    /// Compares two [`Value`]s using [`OrderKey`] under an explicit [`Direction`] and [`ZoneId`].
    /// Refuses incomparable interval pairs (different units, day-time intervals, or month-day-nano
    /// intervals with a non-zero month component) with typed anomalies, also where they are members of a collection.
    pub fn compare_values(
        left: &Value,
        right: &Value,
        direction: Direction,
        zone: ZoneId,
    ) -> Result<Ordering> {
        check_interval_comparability(left, right)?;
        let left_key = OrderKey::from_value(left, zone)?;
        let right_key = OrderKey::from_value(right, zone)?;
        Ok(direction.compare_present(&left_key, &right_key)?)
    }

    /// Compares two inputs of MIN, MAX, GREATEST or LEAST: [`compare_values`], and where two values tie, -0.0 below every
    /// other zero ([`zeros::by_zeros`]). In two collections that tie, the first zero that differs decides.
    pub fn compare_extremum_values(left: &Value, right: &Value, zone: ZoneId) -> Result<Ordering> {
        let order = compare_values(left, right, Direction::ASC_NULLS_LAST, zone)?;
        if !order_step::extremum_needs_zeros(order.is_eq()) { return Ok(order); }
        Ok(zeros::by_zeros(order.into(), &zeros_of(left, zone)?, &zeros_of(right, zone)?).into())
    }

    /// The zeros of `value` in the shape of its [`OrderKey`]. Members of a set or a map that tie are put in the order of
    /// their zeros, so the answer does not depend on how they are stored.
    fn zeros_of(value: &Value, zone: ZoneId) -> Result<Zeros> {
        let entry = |key: &Value, value: &Value| Ok::<_, Anomaly>(Zeros::Members(vec![zeros_of(key, zone)?, zeros_of(value, zone)?]));
        let mut members: Vec<(OrderKey<'_>, Zeros)> = match value {
            Value::List(values) | Value::FixedSizeList(values) =>
                return Ok(Zeros::Members(values.iter().map(|member| zeros_of(&member, zone)).collect::<Result<_>>()?)),
            Value::Struct(fields) =>
                return Ok(Zeros::Members(fields.sorted().into_iter().map(|(_, field)| zeros_of(field, zone)).collect::<Result<_>>()?)),
            Value::Set(values) => values.iter()
                .map(|member| Ok((OrderKey::from_value(member, zone)?, zeros_of(member, zone)?))).collect::<Result<_>>()?,
            Value::Map { entries, .. } => entries.iter()
                .map(|(key, value)| Ok((OrderKey::List(vec![OrderKey::from_value(key, zone)?, OrderKey::from_value(value, zone)?]),
                    entry(key, value)?))).collect::<Result<_>>()?,
            scalar => return Ok(Zeros::Scalar(negative_zero(scalar))),
        };
        members.sort_by(|a, b| a.0.place(&b.0).then_with(|| zeros::by_zeros(truth::Order::Equal, &a.1, &b.1).into()));
        Ok(Zeros::Members(members.into_iter().map(|(_, zeros)| zeros).collect()))
    }

    fn negative_zero(value: &Value) -> bool {
        match value {
            Value::F16(bits) => order_step::is_negative_zero_f16(*bits),
            Value::F32(value) => order_step::is_negative_zero_f32(value.to_bits()),
            Value::F64(value) => order_step::is_negative_zero_f64(value.to_bits()),
            _ => false,
        }
    }

    /// Compares the operands of an ordered predicate. Distinct byte-buffer types compare
    /// their signed bytes; operands of the same type use their ordinary value order.
    pub fn compare_predicate_values(left: &Value, right: &Value, zone: ZoneId) -> Result<Ordering> {
        check_interval_comparability(left, right)?;
        let left = OrderKey::from_value(left, zone)?;
        let right = OrderKey::from_value(right, zone)?;
        // A pair with an absent operand is no predicate's: it is placed as every sort places it.
        if order_step::predicate_pair_has_null(left.is_null(), right.is_null()) {
            return Ok(Direction::ASC_NULLS_LAST.compare_key(&left, &right));
        }
        Ok(left.predicate(&right, &|left: &OrderKey<'_>, right: &OrderKey<'_>| {
            let (one, other) = left.byte_buffer().zip(right.byte_buffer())?;
            order_step::cross_family_bytes(left.family_rank(), right.family_rank())
                .then(|| one.iter().map(|&byte| byte as i8).cmp(other.iter().map(|&byte| byte as i8)))
        })?)
    }

    /// Compares the present operands of SQL's `<`, `<=`, `>`, `>=` or BETWEEN ([`OrderKey::sql_cmp`]).
    pub fn compare_sql_values(left: &Value, right: &Value, zone: ZoneId) -> Result<Ordering> {
        check_interval_comparability(left, right)?;
        Ok(OrderKey::from_value(left, zone)?.sql_cmp(&OrderKey::from_value(right, zone)?)?)
    }

    impl PredicateOrder {
        /// Compares two present operands in this order.
        pub fn compare(self, left: &Value, right: &Value, zone: ZoneId) -> Result<Ordering> {
            match self {
                Self::Shared => compare_predicate_values(left, right, zone),
                Self::Sql => compare_sql_values(left, right, zone),
            }
        }
    }

    fn interval_of(value: &Value) -> Option<(Interval, &'static str)> {
        Some(match *value {
            Value::IntervalYearMonth(months) => (Interval::YearMonth(months), "year-month"),
            Value::IntervalDayTime { .. } => (Interval::DayTime, "day-time"),
            Value::IntervalMonthDayMicro { months, days, nanoseconds: nanos } =>
                (Interval::MonthDayMicro { months, days, nanos }, "month-day-micro"),
            Value::IntervalMonthDayNano { months, days, nanoseconds: nanos } =>
                (Interval::MonthDayNano { months, days, nanos }, "month-day-nano"),
            _ => return None,
        })
    }

    fn check_interval_comparability(left: &Value, right: &Value) -> Result<()> {
        let (Some((left, left_unit)), Some((right, right_unit))) = (interval_of(left), interval_of(right)) else {
            return Ok(());
        };
        Err(match interval::refused(left, right) {
            None => return Ok(()),
            Some(Refused::Units) => Anomaly::from(Refused::Units)
                .with_context("x-unit", left_unit.into())
                .with_context("y-unit", right_unit.into()),
            Some(refused) => refused.into(),
        })
    }

    use arrow_array::{
        Array, BinaryArray, BooleanArray, Date32Array, Date64Array, Decimal32Array, Decimal64Array,
        Decimal128Array, Decimal256Array, DictionaryArray, DurationMicrosecondArray,
        DurationMillisecondArray, DurationNanosecondArray, DurationSecondArray,
        FixedSizeBinaryArray, FixedSizeListArray, Float16Array, Float32Array, Float64Array,
        Int8Array, Int16Array, Int32Array, Int64Array, IntervalDayTimeArray,
        IntervalMonthDayNanoArray, IntervalYearMonthArray, LargeBinaryArray, LargeStringArray,
        ListArray, MapArray, RunArray, StringArray, StructArray, Time32MillisecondArray,
        Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
        TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
        TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array, UnionArray,
        types::{
            ArrowDictionaryKeyType, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type,
            UInt16Type, UInt32Type, UInt64Type,
        },
    };
    use arrow_schema::{DataType, Field, IntervalUnit as ArrowIntervalUnit, TimeUnit as ArrowTimeUnit, UnionMode};

    fn arrow_unit(unit: ArrowTimeUnit) -> TimeUnit {
        match unit {
            ArrowTimeUnit::Second => TimeUnit::Second,
            ArrowTimeUnit::Millisecond => TimeUnit::Millisecond,
            ArrowTimeUnit::Microsecond => TimeUnit::Microsecond,
            ArrowTimeUnit::Nanosecond => TimeUnit::Nanosecond,
        }
    }

    fn format_err(message: impl crate::error::Wording) -> Anomaly {
        Anomaly::from_code(crate::errors::ORDER_KEY, message)
    }

    fn downcast<'a, T: 'static>(array: &'a dyn Array) -> Result<&'a T> {
        array
            .as_any()
            .downcast_ref::<T>()
            .ok_or_else(|| format_err("Arrow array type does not match its schema field"))
    }

    impl<'a> OrderKey<'a> {
        fn from_value_signed_int(value: &'a Value) -> Option<Self> {
            match value {
                Value::I8(v) => Some(Self::Int(i128::from(*v))),
                Value::I16(v) => Some(Self::Int(i128::from(*v))),
                Value::I32(v) => Some(Self::Int(i128::from(*v))),
                Value::I64(v) => Some(Self::Int(i128::from(*v))),
                _ => None,
            }
        }

        fn from_value_unsigned_int(value: &'a Value) -> Option<Self> {
            match value {
                Value::U8(v) => Some(Self::Int(i128::from(*v))),
                Value::U16(v) => Some(Self::Int(i128::from(*v))),
                Value::U32(v) => Some(Self::Int(i128::from(*v))),
                Value::U64(v) => Some(Self::Int(i128::from(*v))),
                _ => None,
            }
        }

        fn from_value_float_decimal(value: &'a Value) -> Option<Self> {
            match value {
                Value::F16(bits) => Some(Self::Float(TotalF64::new(half::f16::from_bits(*bits).to_f64()))),
                Value::F32(v) => Some(Self::Float(TotalF64::new(f64::from(*v)))),
                Value::F64(v) => Some(Self::Float(TotalF64::new(*v))),
                Value::Decimal(d) => Some(Self::Decimal {
                    unscaled: DecimalCoeff::Bytes(Cow::Borrowed(d.unscaled.as_slice())),
                    scale: d.scale,
                }),
                _ => None,
            }
        }

        fn from_value_scalar(value: &'a Value) -> Option<Self> {
            if let Some(int) = Self::from_value_signed_int(value) { return Some(int); }
            if let Some(int) = Self::from_value_unsigned_int(value) { return Some(int); }
            if let Some(fd) = Self::from_value_float_decimal(value) { return Some(fd); }
            match value {
                Value::Null | Value::Undefined => Some(Self::Null),
                Value::Bool(b) => Some(Self::Bool(*b)),
                _ => None,
            }
        }

        fn from_value_temporal(value: &'a Value, zone: ZoneId) -> Result<Option<Self>> {
            Ok(Some(match value {
                Value::Date(_) | Value::DateDay(_) | Value::DateMilli(_) => {
                    let days = value.date_days().ok_or_else(|| format_err("Date value has no epoch day"))?;
                    Self::from_day(days, zone)?
                }
                Value::Timestamp { value, unit, timezone } => Self::from_timestamp(*value, *unit, timezone.is_some(), zone)?,
                Value::Time { value, unit, .. } => Self::from_time(*value, *unit),
                Value::Duration { value, unit } => Self::from_duration(*value, *unit),
                Value::IntervalYearMonth(m) => Self::IntervalYearMonth(*m),
                Value::IntervalDayTime { days, milliseconds } => Self::IntervalDayTime { days: *days, millis: *milliseconds },
                Value::IntervalMonthDayNano { months, days, nanoseconds }
                | Value::IntervalMonthDayMicro { months, days, nanoseconds } => month_day_key(*months, *days, *nanoseconds),
                _ => return Ok(None),
            }))
        }

        fn from_value_bytes_oid(value: &'a Value) -> Option<Self> {
            match value {
                Value::Utf8(s) => Some(Self::Text(Cow::Borrowed(s.as_str()))),
                Value::Binary(b) | Value::FixedSizeBinary(b) => Some(Self::Binary(Cow::Borrowed(b.as_slice()))),
                Value::Uuid(u) => Some(Self::Uuid(*u)),
                Value::Keyword(k) => Some(Self::Keyword(Cow::Borrowed(k.as_str()))),
                Value::Uri(u) => Some(Self::Uri(Cow::Borrowed(u.as_str()))),
                _ => Self::from_value_oid_range(value),
            }
        }

        fn from_value_oid_range(value: &'a Value) -> Option<Self> {
            Some(match value {
                Value::Oid(o) => Self::Oid(*o),
                Value::RegClass(r) => Self::RegClass(*r),
                Value::RegProc(r) => Self::RegProc(*r),
                Value::TimestampTzRange(period) => Self::TimestampTzRange { lower: period.lower(), upper: period.upper() },
                _ => return None,
            })
        }

        fn from_value_collection(value: &'a Value, zone: ZoneId) -> Result<Self> {
            match value {
                Value::List(_) | Value::FixedSizeList(_) => {
                    let view = value.list_view().ok_or_else(|| format_err("List value has no view"))?;
                    let items = view.iter().map(|item| Ok(OrderKey::from_value(item.as_ref(), zone)?.into_owned())).collect::<Result<_>>()?;
                    Ok(Self::List(items))
                }
                Value::Set(values) => {
                    let mut items = values.iter().map(|item| Self::from_value(item, zone)).collect::<Result<Vec<_>>>()?;
                    items.sort_by(OrderKey::place);
                    Ok(Self::Set(items))
                }
                Value::Map { entries, .. } => {
                    let mut pairs = entries.iter().map(|(k, v)| Ok((Self::from_value(k, zone)?, Self::from_value(v, zone)?))).collect::<Result<Vec<_>>>()?;
                    pairs.sort_by(|a, b| a.0.place(&b.0).then_with(|| a.1.place(&b.1)));
                    Ok(Self::Map(pairs))
                }
                Value::Struct(fields) => {
                    let sorted = fields.sorted().into_iter().map(|(name, v)| Ok((Cow::Borrowed(name.as_str()), Self::from_value(v, zone)?))).collect::<Result<_>>()?;
                    Ok(Self::Struct(sorted))
                }
                _ => Ok(Self::Null),
            }
        }

        /// Converts a [`Value`] into an [`OrderKey`] under an explicit timezone for temporals.
        pub fn from_value(value: &'a Value, zone: ZoneId) -> Result<Self> {
            if let Some(key) = Self::from_value_scalar(value) { return Ok(key); }
            if let Some(key) = Self::from_value_temporal(value, zone)? { return Ok(key); }
            if let Some(key) = Self::from_value_bytes_oid(value) { return Ok(key); }
            Self::from_value_collection(value, zone)
        }

        fn from_arrow_union(
            fields: &'a arrow_schema::UnionFields,
            mode: UnionMode,
            array: &'a dyn Array,
            row: usize,
            zone: ZoneId,
        ) -> Result<Self> {
            let union = downcast::<UnionArray>(array)?;
            let type_id = union.type_id(row);
            let child_field = fields.iter().find_map(|(tag, child)| (tag == type_id).then_some(child))
                .ok_or_else(|| format_err("Union array references an unknown type id"))?;
            let child_row = order_step::union_child_row(matches!(mode, UnionMode::Dense), union.value_offset(row), row);
            Self::from_arrow(child_field.as_ref(), union.child(type_id).as_ref(), child_row, zone)
        }

        fn from_arrow_ree(
            ends: &'a Field,
            values: &'a Field,
            array: &'a dyn Array,
            row: usize,
            zone: ZoneId,
        ) -> Result<Self> {
            match ends.data_type() {
                DataType::Int16 => {
                    let runs = downcast::<RunArray<Int16Type>>(array)?;
                    Self::from_arrow(values, runs.values().as_ref(), runs.get_physical_index(row), zone)
                }
                DataType::Int32 => {
                    let runs = downcast::<RunArray<Int32Type>>(array)?;
                    Self::from_arrow(values, runs.values().as_ref(), runs.get_physical_index(row), zone)
                }
                DataType::Int64 => {
                    let runs = downcast::<RunArray<Int64Type>>(array)?;
                    Self::from_arrow(values, runs.values().as_ref(), runs.get_physical_index(row), zone)
                }
                _ => Err(format_err("Unsupported run-end index type")),
            }
        }

        fn from_arrow_dict(
            field: &'a Field,
            key_type: &DataType,
            value_type: &DataType,
            array: &'a dyn Array,
            row: usize,
            zone: ZoneId,
        ) -> Result<Self> {
            if array.is_null(row) { return Ok(Self::Null); }
            let value_field = Field::new(field.name(), value_type.clone(), field.is_nullable())
                .with_metadata(field.metadata().clone());
            let key = dictionary_lookup(key_type, array, row)?;
            Ok(OrderKey::from_arrow(&value_field, key.0, key.1, zone)?.into_owned())
        }

        fn from_arrow_ext_scalar(ext: ExtensionType, array: &'a dyn Array, row: usize) -> Result<Option<Self>> {
            match ext {
                ExtensionType::Uuid => {
                    let uuid: [u8; 16] = downcast::<FixedSizeBinaryArray>(array)?.value(row)
                        .try_into().map_err(|_| format_err("UUID extension column must have width 16"))?;
                    Ok(Some(Self::Uuid(uuid)))
                }
                ExtensionType::Keyword => Ok(Some(Self::Keyword(Cow::Borrowed(downcast::<StringArray>(array)?.value(row))))),
                ExtensionType::Uri => Ok(Some(Self::Uri(Cow::Borrowed(downcast::<StringArray>(array)?.value(row))))),
                ExtensionType::Oid => Ok(Some(Self::Oid(downcast::<Int32Array>(array)?.value(row)))),
                ExtensionType::RegClass => Ok(Some(Self::RegClass(downcast::<Int32Array>(array)?.value(row)))),
                ExtensionType::RegProc => Ok(Some(Self::RegProc(downcast::<Int32Array>(array)?.value(row)))),
                _ => Ok(None),
            }
        }

        fn from_arrow_extension(
            ext_name: &str,
            field: &'a Field,
            array: &'a dyn Array,
            row: usize,
            zone: ZoneId,
        ) -> Result<Option<Self>> {
            let Some(ext) = ExtensionType::from_name(ext_name) else {
                return Err(Anomaly::from_code(crate::errors::UNKNOWN_ARROW_EXTENSION, format!("Unknown Arrow extension {ext_name}")));
            };
            if let Some(key) = Self::from_arrow_ext_scalar(ext, array, row)? { return Ok(Some(key)); }
            match ext {
                ExtensionType::TimestampTzRange => Ok(Some(Self::from_arrow_ts_range(array, row)?)),
                ExtensionType::Set => Ok(Some(Self::from_arrow_set(field, array, row, zone)?)),
                _ => Ok(None),
            }
        }

        fn from_arrow_ts_range(array: &'a dyn Array, row: usize) -> Result<Self> {
            let fixed = downcast::<FixedSizeListArray>(array)?;
            let values = fixed.value(row);
            let ts = downcast::<TimestampMicrosecondArray>(values.as_ref())?;
            if !order_step::ts_range_len_valid(ts.len()) {
                return Err(format_err("TimestampTzRange must hold two timestamps"));
            }
            let period = Period::new(Some(ts.value(0)), Some(ts.value(1)))
                .ok_or_else(|| format_err("TimestampTzRange must start before it ends"))?;
            Ok(Self::TimestampTzRange { lower: period.lower(), upper: period.upper() })
        }

        fn from_arrow_set(field: &'a Field, array: &'a dyn Array, row: usize, zone: ZoneId) -> Result<Self> {
            let list = downcast::<ListArray>(array)?;
            let values = list.value(row);
            let DataType::List(child_field) = field.data_type() else {
                return Err(format_err("Set extension must wrap a List field"));
            };
            let mut items = Vec::with_capacity(values.len());
            for idx in 0..values.len() {
                items.push(OrderKey::from_arrow(child_field.as_ref(), values.as_ref(), idx, zone)?.into_owned());
            }
            items.sort_by(OrderKey::place);
            Ok(Self::Set(items))
        }

        fn from_arrow_signed_int(array: &'a dyn Array, row: usize) -> Result<Option<Self>> {
            Ok(Some(match array.data_type() {
                DataType::Int8 => Self::Int(i128::from(downcast::<Int8Array>(array)?.value(row))),
                DataType::Int16 => Self::Int(i128::from(downcast::<Int16Array>(array)?.value(row))),
                DataType::Int32 => Self::Int(i128::from(downcast::<Int32Array>(array)?.value(row))),
                DataType::Int64 => Self::Int(i128::from(downcast::<Int64Array>(array)?.value(row))),
                _ => return Ok(None),
            }))
        }

        fn from_arrow_unsigned_int(array: &'a dyn Array, row: usize) -> Result<Option<Self>> {
            Ok(Some(match array.data_type() {
                DataType::UInt8 => Self::Int(i128::from(downcast::<UInt8Array>(array)?.value(row))),
                DataType::UInt16 => Self::Int(i128::from(downcast::<UInt16Array>(array)?.value(row))),
                DataType::UInt32 => Self::Int(i128::from(downcast::<UInt32Array>(array)?.value(row))),
                DataType::UInt64 => Self::Int(i128::from(downcast::<UInt64Array>(array)?.value(row))),
                _ => return Ok(None),
            }))
        }

        fn from_arrow_bool_float(array: &'a dyn Array, row: usize) -> Result<Option<Self>> {
            Ok(Some(match array.data_type() {
                DataType::Boolean => Self::Bool(downcast::<BooleanArray>(array)?.value(row)),
                DataType::Float16 => Self::Float(TotalF64::new(downcast::<Float16Array>(array)?.value(row).to_f64())),
                DataType::Float32 => Self::Float(TotalF64::new(f64::from(downcast::<Float32Array>(array)?.value(row)))),
                DataType::Float64 => Self::Float(TotalF64::new(downcast::<Float64Array>(array)?.value(row))),
                _ => return Ok(None),
            }))
        }

        fn from_arrow_decimal(field: &'a Field, array: &'a dyn Array, row: usize) -> Result<Option<Self>> {
            Ok(Some(match array.data_type() {
                DataType::Decimal32(_, s) => Self::Decimal {
                    unscaled: DecimalCoeff::I128(i128::from(downcast::<Decimal32Array>(array)?.value(row))),
                    scale: decimal_scale_or(field, *s)?,
                },
                DataType::Decimal64(_, s) => Self::Decimal {
                    unscaled: DecimalCoeff::I128(i128::from(downcast::<Decimal64Array>(array)?.value(row))),
                    scale: decimal_scale_or(field, *s)?,
                },
                DataType::Decimal128(_, s) => Self::Decimal {
                    unscaled: DecimalCoeff::I128(downcast::<Decimal128Array>(array)?.value(row)),
                    scale: decimal_scale_or(field, *s)?,
                },
                DataType::Decimal256(_, s) => Self::Decimal {
                    unscaled: DecimalCoeff::Bytes(Cow::Owned(downcast::<Decimal256Array>(array)?.value(row).to_be_bytes().to_vec())),
                    scale: decimal_scale_or(field, *s)?,
                },
                _ => return Ok(None),
            }))
        }

        fn from_arrow_temporal(array: &'a dyn Array, row: usize, zone: ZoneId) -> Result<Option<Self>> {
            Ok(Some(match array.data_type() {
                DataType::Date32 => Self::from_day(i64::from(downcast::<Date32Array>(array)?.value(row)), zone)?,
                DataType::Date64 => Self::from_day(downcast::<Date64Array>(array)?.value(row).div_euclid(MILLIS_PER_DAY), zone)?,
                DataType::Timestamp(unit, tz) => Self::from_timestamp(arrow_timestamp_ticks(*unit, array, row)?, arrow_unit(*unit), tz.is_some(), zone)?,
                DataType::Time32(unit) => Self::from_time(arrow_time32_ticks(*unit, array, row)?, arrow_unit(*unit)),
                DataType::Time64(unit) => Self::from_time(arrow_time64_ticks(*unit, array, row)?, arrow_unit(*unit)),
                DataType::Duration(unit) => Self::from_duration(arrow_duration_ticks(*unit, array, row)?, arrow_unit(*unit)),
                DataType::Interval(unit) => Self::from_arrow_interval(*unit, array, row)?,
                _ => return Ok(None),
            }))
        }

        fn from_arrow_interval(unit: ArrowIntervalUnit, array: &'a dyn Array, row: usize) -> Result<Self> {
            Ok(match unit {
                ArrowIntervalUnit::YearMonth => Self::IntervalYearMonth(downcast::<IntervalYearMonthArray>(array)?.value(row)),
                ArrowIntervalUnit::DayTime => {
                    let v = downcast::<IntervalDayTimeArray>(array)?.value(row);
                    Self::IntervalDayTime { days: v.days, millis: v.milliseconds }
                }
                ArrowIntervalUnit::MonthDayNano => {
                    let v = downcast::<IntervalMonthDayNanoArray>(array)?.value(row);
                    month_day_key(v.months, v.days, v.nanoseconds)
                }
            })
        }

        fn from_arrow_bytes(array: &'a dyn Array, row: usize) -> Result<Option<Self>> {
            Ok(Some(match array.data_type() {
                DataType::Utf8 => Self::Text(Cow::Borrowed(downcast::<StringArray>(array)?.value(row))),
                DataType::LargeUtf8 => Self::Text(Cow::Borrowed(downcast::<LargeStringArray>(array)?.value(row))),
                DataType::Binary => Self::Binary(Cow::Borrowed(downcast::<BinaryArray>(array)?.value(row))),
                DataType::LargeBinary => Self::Binary(Cow::Borrowed(downcast::<LargeBinaryArray>(array)?.value(row))),
                DataType::FixedSizeBinary(_) => Self::Binary(Cow::Borrowed(downcast::<FixedSizeBinaryArray>(array)?.value(row))),
                _ => return Ok(None),
            }))
        }

        fn from_arrow_list(child_field: &'a Field, values: &dyn Array, zone: ZoneId) -> Result<Self> {
            let mut items = Vec::with_capacity(values.len());
            for idx in 0..values.len() {
                items.push(OrderKey::from_arrow(child_field, values, idx, zone)?.into_owned());
            }
            Ok(Self::List(items))
        }

        fn from_arrow_map(entries_field: &'a Field, array: &'a dyn Array, row: usize, zone: ZoneId) -> Result<Self> {
            let map = downcast::<MapArray>(array)?;
            let entries = map.value(row);
            let DataType::Struct(entry_fields) = entries_field.data_type() else {
                return Err(format_err("Map entries field must be a Struct"));
            };
            let [key_field, value_field] = &**entry_fields else {
                return Err(format_err("Map entries struct must have key and value fields"));
            };
            let mut pairs = Vec::with_capacity(entries.len());
            for idx in 0..entries.len() {
                let k = OrderKey::from_arrow(key_field.as_ref(), entries.column(0).as_ref(), idx, zone)?.into_owned();
                let v = OrderKey::from_arrow(value_field.as_ref(), entries.column(1).as_ref(), idx, zone)?.into_owned();
                pairs.push((k, v));
            }
            pairs.sort_by(|a, b| a.0.place(&b.0).then_with(|| a.1.place(&b.1)));
            Ok(Self::Map(pairs))
        }

        fn from_arrow_nested(array: &'a dyn Array, row: usize, zone: ZoneId) -> Result<Self> {
            match array.data_type() {
                DataType::List(child_field) => Self::from_arrow_list(child_field.as_ref(), downcast::<ListArray>(array)?.value(row).as_ref(), zone),
                DataType::FixedSizeList(child_field, _) => Self::from_arrow_list(child_field.as_ref(), downcast::<FixedSizeListArray>(array)?.value(row).as_ref(), zone),
                DataType::Struct(child_fields) => {
                    let strukt = downcast::<StructArray>(array)?;
                    let mut entries = Vec::with_capacity(child_fields.len());
                    for (idx, child_field) in child_fields.iter().enumerate() {
                        let key = Self::from_arrow(child_field.as_ref(), strukt.column(idx).as_ref(), row, zone)?;
                        entries.push((Cow::Borrowed(child_field.name().as_str()), key));
                    }
                    entries.sort_by(|(a, _), (b, _)| a.cmp(b));
                    Ok(Self::Struct(entries))
                }
                DataType::Map(entries_field, _) => Self::from_arrow_map(entries_field.as_ref(), array, row, zone),
                other => Err(format_err(format!("Unsupported Arrow type for OrderKey: {other}"))),
            }
        }

        fn from_arrow_primitive(field: &'a Field, array: &'a dyn Array, row: usize) -> Result<Option<Self>> {
            if let Some(key) = Self::from_arrow_signed_int(array, row)? { return Ok(Some(key)); }
            if let Some(key) = Self::from_arrow_unsigned_int(array, row)? { return Ok(Some(key)); }
            if let Some(key) = Self::from_arrow_bool_float(array, row)? { return Ok(Some(key)); }
            Self::from_arrow_decimal(field, array, row)
        }

        fn from_arrow_value(field: &'a Field, array: &'a dyn Array, row: usize, zone: ZoneId) -> Result<Self> {
            if let Some(ext_name) = field.metadata().get(EXTENSION_NAME_KEY)
                && let Some(key) = Self::from_arrow_extension(ext_name, field, array, row, zone)?
            {
                return Ok(key);
            }
            if let Some(key) = Self::from_arrow_primitive(field, array, row)? { return Ok(key); }
            if let Some(key) = Self::from_arrow_temporal(array, row, zone)? { return Ok(key); }
            if let Some(key) = Self::from_arrow_bytes(array, row)? { return Ok(key); }
            Self::from_arrow_nested(array, row, zone)
        }

        /// Converts one Arrow cell into an [`OrderKey`] under an explicit timezone for temporals.
        pub fn from_arrow(field: &'a Field, array: &'a dyn Array, row: usize, zone: ZoneId) -> Result<Self> {
            if !order_step::row_in_array_bounds(row, array.len()) {
                return Err(format_err("Row index exceeds Arrow array length"));
            }
            match array.data_type() {
                DataType::Union(fields, mode) => return Self::from_arrow_union(fields, *mode, array, row, zone),
                DataType::RunEndEncoded(ends, values) => return Self::from_arrow_ree(ends.as_ref(), values.as_ref(), array, row, zone),
                DataType::Dictionary(k, v) => return Self::from_arrow_dict(field, k.as_ref(), v.as_ref(), array, row, zone),
                _ => {}
            }
            if order_step::arrow_cell_is_null(array.is_null(row), array.data_type() == &DataType::Null) {
                return Ok(Self::Null);
            }
            Self::from_arrow_value(field, array, row, zone)
        }
    }

    fn decimal_scale_or(field: &Field, fallback: i8) -> Result<i32> {
        match decimal_scale(field)? {
            Some(scale) => Ok(scale),
            None => Ok(i32::from(fallback)),
        }
    }

    fn arrow_timestamp_ticks(unit: ArrowTimeUnit, array: &dyn Array, row: usize) -> Result<i64> {
        Ok(match unit {
            ArrowTimeUnit::Second => downcast::<TimestampSecondArray>(array)?.value(row),
            ArrowTimeUnit::Millisecond => downcast::<TimestampMillisecondArray>(array)?.value(row),
            ArrowTimeUnit::Microsecond => downcast::<TimestampMicrosecondArray>(array)?.value(row),
            ArrowTimeUnit::Nanosecond => downcast::<TimestampNanosecondArray>(array)?.value(row),
        })
    }

    fn arrow_time32_ticks(unit: ArrowTimeUnit, array: &dyn Array, row: usize) -> Result<i64> {
        match unit {
            ArrowTimeUnit::Second => Ok(i64::from(downcast::<Time32SecondArray>(array)?.value(row))),
            ArrowTimeUnit::Millisecond => Ok(i64::from(downcast::<Time32MillisecondArray>(array)?.value(row))),
            _ => Err(format_err("Invalid Time32 unit")),
        }
    }

    fn arrow_time64_ticks(unit: ArrowTimeUnit, array: &dyn Array, row: usize) -> Result<i64> {
        match unit {
            ArrowTimeUnit::Microsecond => Ok(downcast::<Time64MicrosecondArray>(array)?.value(row)),
            ArrowTimeUnit::Nanosecond => Ok(downcast::<Time64NanosecondArray>(array)?.value(row)),
            _ => Err(format_err("Invalid Time64 unit")),
        }
    }

    fn arrow_duration_ticks(unit: ArrowTimeUnit, array: &dyn Array, row: usize) -> Result<i64> {
        Ok(match unit {
            ArrowTimeUnit::Second => downcast::<DurationSecondArray>(array)?.value(row),
            ArrowTimeUnit::Millisecond => downcast::<DurationMillisecondArray>(array)?.value(row),
            ArrowTimeUnit::Microsecond => downcast::<DurationMicrosecondArray>(array)?.value(row),
            ArrowTimeUnit::Nanosecond => downcast::<DurationNanosecondArray>(array)?.value(row),
        })
    }

    fn dictionary_lookup_signed<'a>(key_type: &DataType, array: &'a dyn Array, row: usize) -> Result<Option<(&'a dyn Array, usize)>> {
        match key_type {
            DataType::Int8 => dictionary_value::<Int8Type>(array, row).map(Some),
            DataType::Int16 => dictionary_value::<Int16Type>(array, row).map(Some),
            DataType::Int32 => dictionary_value::<Int32Type>(array, row).map(Some),
            DataType::Int64 => dictionary_value::<Int64Type>(array, row).map(Some),
            _ => Ok(None),
        }
    }

    fn dictionary_lookup<'a>(key_type: &DataType, array: &'a dyn Array, row: usize) -> Result<(&'a dyn Array, usize)> {
        if let Some(found) = dictionary_lookup_signed(key_type, array, row)? { return Ok(found); }
        match key_type {
            DataType::UInt8 => dictionary_value::<UInt8Type>(array, row),
            DataType::UInt16 => dictionary_value::<UInt16Type>(array, row),
            DataType::UInt32 => dictionary_value::<UInt32Type>(array, row),
            DataType::UInt64 => dictionary_value::<UInt64Type>(array, row),
            _ => Err(format_err("Unsupported dictionary key type")),
        }
    }

    fn dictionary_value<'a, K>(
        array: &'a dyn Array,
        row: usize,
    ) -> Result<(&'a dyn Array, usize)>
    where
        K: ArrowDictionaryKeyType,
        usize: TryFrom<K::Native>,
    {
        let dict = downcast::<DictionaryArray<K>>(array)?;
        let key_index = dict.keys().value(row);
        let idx = usize::try_from(key_index)
            .map_err(|_| format_err("Negative dictionary key index"))?;
        Ok((dict.values().as_ref(), idx))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "arrow")]
    #[test]
    fn the_zeros_of_two_collections_decide_only_where_all_else_ties() {
        use crate::{ordered::StructFields, value::Value};
        let list = |numbers: &[f64]| Value::list(numbers.iter().map(|number| Value::F64(*number)).collect());
        let record = |first: (&str, f64), second: (&str, f64)|
            Value::Struct(StructFields::from([first, second].map(|(name, number)| (name.to_owned(), Value::F64(number)))));
        let set = |numbers: &[f64]| Value::Set(numbers.iter().map(|number| Value::F64(*number)).collect());
        let compare = |left: &Value, right: &Value| compare_extremum_values(left, right, ZoneId::utc()).unwrap();
        for (less, greater) in [
            (Value::F64(-0.0), Value::F64(0.0)), (list(&[1.0, -0.0]), list(&[1.0, 0.0])), (list(&[-0.0, 0.0]), list(&[0.0, -0.0])),
            // A later member decides before any zero does.
            (list(&[0.0, 1.0]), list(&[-0.0, 2.0])),
            (record(("a", 0.0), ("b", -0.0)), record(("b", 0.0), ("a", 0.0))),
            (Value::list(vec![list(&[-0.0])]), Value::list(vec![list(&[0.0])])), (set(&[1.0, -0.0]), set(&[0.0, 1.0])),
        ] {
            assert_eq!((compare(&less, &greater), compare(&greater, &less)), (Ordering::Less, Ordering::Greater), "{less:?} {greater:?}");
        }
        assert_eq!(compare(&set(&[1.0, -0.0]), &set(&[-0.0, 1.0])), Ordering::Equal);
        assert_eq!(compare(&record(("a", 0.0), ("b", -0.0)), &record(("b", -0.0), ("a", 0.0))), Ordering::Equal);
    }

    fn dec(unscaled: i128, scale: i32) -> OwnedOrderKey {
        OrderKey::Decimal {
            unscaled: DecimalCoeff::I128(unscaled),
            scale,
        }
    }

    #[test]
    fn sql_orders_bytes_of_every_kind_totally_and_ties_them_exactly_where_it_finds_them_equal() {
        let mut keys: Vec<OwnedOrderKey> = vec![OrderKey::Uuid(*b"abcdefghijklmnop"), OrderKey::Uuid([0xff; 16])];
        for text in ["", "a", "z", "zz", "\u{e9}", "abcdefghijklmnop"] {
            keys.push(OrderKey::Text(text.to_owned().into()));
            keys.push(OrderKey::Keyword(text.to_owned().into()));
            keys.push(OrderKey::Binary(text.as_bytes().to_vec().into()));
        }
        for a in &keys {
            for b in &keys {
                let order = a.sql_cmp(b).unwrap();
                assert_eq!(order, b.sql_cmp(a).unwrap().reverse(), "{a:?} {b:?}");
                assert_eq!(a.sql_eq(b), Some(order.is_eq()), "{a:?} {b:?}");
                for c in &keys {
                    if order.is_le() && b.sql_cmp(c).unwrap().is_le() {
                        assert_eq!(a.sql_cmp(c).unwrap(), order.then(b.sql_cmp(c).unwrap()), "{a:?} {b:?} {c:?}");
                    }
                }
            }
        }
        let nan = OrderKey::Float(TotalF64::new(f64::NAN));
        assert!(nan.sql_cmp(&nan).unwrap().is_eq() && nan.sql_cmp(&OrderKey::Float(TotalF64::new(f64::INFINITY))).unwrap().is_gt());
    }

    #[test]
    fn exact_numeric_order_handles_unsigned_i128_decimals_and_floats() {
        let neg_inf = OrderKey::Float(TotalF64::new(f64::NEG_INFINITY));
        let min_i64 = OrderKey::Int(i128::from(i64::MIN));
        let neg_half_dec = dec(-5, 1);
        let neg_half_f64 = OrderKey::Float(TotalF64::new(-0.5));
        let neg_zero = OrderKey::Float(TotalF64::new(-0.0));
        let zero_int = OrderKey::Int(0);
        let zero_dec = dec(0, 6);
        let pos_zero = OrderKey::Float(TotalF64::new(0.0));
        let tenth_dec = dec(1, 1);
        // Binary64 0.1 is 0.1000000000000000055511151231257827021181583404541015625 > 1/10.
        let tenth_f64 = OrderKey::Float(TotalF64::new(0.1));
        let exact_53 = OrderKey::Int(9_007_199_254_740_992);
        let exact_53_f64 = OrderKey::Float(TotalF64::new(9_007_199_254_740_992.0));
        let exact_53_plus_1 = OrderKey::Int(9_007_199_254_740_993);
        let max_i64 = OrderKey::Int(i128::from(i64::MAX));
        let max_u64 = OrderKey::Int(i128::from(u64::MAX));
        let pos_inf = OrderKey::Float(TotalF64::new(f64::INFINITY));
        let nan_a = OrderKey::Float(TotalF64::new(f64::NAN));
        let nan_b = OrderKey::Float(TotalF64::new(f64::from_bits(0x7ff8_0000_0000_0001)));

        assert_eq!(neg_half_dec, neg_half_f64);

        for z in [&neg_zero, &zero_int, &zero_dec, &pos_zero] {
            assert_eq!(z, &zero_int);
        }

        assert_eq!(exact_53, exact_53_f64);
        assert!(exact_53_f64.place(&exact_53_plus_1).is_lt());
        assert!(tenth_dec.place(&tenth_f64).is_lt());
        assert!(max_i64.place(&max_u64).is_lt());
        assert_eq!(nan_a, nan_b);

        let ordered = [
            neg_inf,
            min_i64,
            neg_half_dec,
            zero_int,
            tenth_dec,
            tenth_f64,
            exact_53,
            exact_53_plus_1,
            max_i64,
            max_u64,
            pos_inf,
            nan_a,
        ];
        for i in 0..ordered.len() {
            for j in (i + 1)..ordered.len() {
                assert_eq!(ordered[i].place(&ordered[j]), Ordering::Less, "index {i} vs {j}");
                assert_eq!(ordered[j].place(&ordered[i]), Ordering::Greater, "index {j} vs {i}");
            }
        }
    }

    #[test]
    fn a_float_ties_with_its_exact_decimal_and_with_no_neighbour_of_it() {
        let float = |value: f64| OrderKey::Float(TotalF64::new(value));
        let decimal = |digits: &str, scale: i32| {
            let coefficient: BigInt = digits.parse().unwrap();
            OrderKey::Decimal { unscaled: DecimalCoeff::Bytes(coefficient.to_signed_bytes_be().into()), scale }
        };
        let tenth = float(0.1);
        assert_eq!(decimal("1000000000000000055511151231257827021181583404541015625", 55), tenth);
        assert!(decimal("1000000000000000055511151231257827021181583404541015624", 55).place(&tenth).is_lt());
        assert!(decimal("1000000000000000055511151231257827021181583404541015626", 55).place(&tenth).is_gt());
        assert_eq!(decimal("-25", 1), float(-2.5));
        assert!(decimal("-26", 1).place(&float(-2.5)).is_lt() && float(-2.5).place(&decimal("-24", 1)).is_lt());
        assert_eq!(dec(1, -22), float(1e22));
        assert!(dec(1, -23).place(&float(1e23)).is_gt(), "1e23 rounds down in binary64");
        assert!(dec(1, 400).place(&float(f64::from_bits(1))).is_lt() && dec(5, 324).place(&float(f64::from_bits(1))).is_gt());
    }

    /// (Unrun.)
    #[test]
    fn integers_decimals_and_doubles_stand_in_one_order() {
        let float = |value: f64| OrderKey::Float(TotalF64::new(value));
        let ladder = [
            vec![float(f64::NEG_INFINITY)],
            vec![dec(-9_007_199_254_740_993, 0), OrderKey::Int(-9_007_199_254_740_993)],
            vec![float(-9_007_199_254_740_992.0), dec(-90_071_992_547_409_920, 1)],
            vec![float(-0.5), dec(-5, 1), dec(-50, 2)],
            vec![float(-0.0), OrderKey::Int(0), dec(0, 7), dec(0, -7)],
            vec![dec(1, 1)],
            vec![float(0.1)],
            vec![float(9_007_199_254_740_992.0), OrderKey::Int(9_007_199_254_740_992)],
            vec![dec(90_071_992_547_409_925, 1)],
            vec![OrderKey::Int(9_007_199_254_740_993)],
            vec![float(1e22), dec(1, -22)],
            vec![dec(1, -400)],
            vec![float(f64::INFINITY)],
            vec![float(f64::NAN)],
        ];
        for (low, lower) in ladder.iter().enumerate() {
            for (high, higher) in ladder.iter().enumerate() {
                for (a, b) in lower.iter().flat_map(|a| higher.iter().map(move |b| (a, b))) {
                    assert_eq!(a.place(b), low.cmp(&high), "{a:?} beside {b:?}");
                }
            }
        }
    }

    #[test]
    fn extreme_scale_decimals_compare_without_huge_powers() {
        let tiny = dec(1, i32::MAX);
        let small = dec(1, 100_000);
        let huge = dec(1, i32::MIN + 1);
        assert!(tiny.place(&small).is_lt());
        assert!(small.place(&huge).is_lt());
        assert!(tiny.place(&OrderKey::Float(TotalF64::new(f64::MIN_POSITIVE))).is_lt());
        assert!(huge.place(&OrderKey::Float(TotalF64::new(f64::MAX))).is_gt());
    }

    #[test]
    fn a_day_and_an_instant_share_one_order() {
        let day = OrderKey::Day(0);
        let epoch = OrderKey::Instant(Instant::new(0, 0).unwrap());
        let after = OrderKey::Instant(Instant::new(0, 1).unwrap());
        assert_eq!(day, epoch);
        assert!(day.place(&after).is_lt());

        let ny = ZoneId::parse("America/New_York").unwrap();
        let ny_day = OrderKey::from_day(0, ny).unwrap();
        // 1970-01-01T00:00:00-05:00 = 1970-01-01T05:00:00Z
        assert_eq!(ny_day, OrderKey::Instant(Instant::new(5 * 3600, 0).unwrap()));
    }

    #[test]
    fn local_times_compare_as_stored_and_meet_a_zoned_timestamp_in_the_session_zone() {
        let new_york = ZoneId::parse("America/New_York").unwrap();
        let at = |second, zoned| OrderKey::from_timestamp(second, TimeUnit::Second, zoned, new_york).unwrap();
        // New York skipped 02:00 to 03:00 on 2026-03-08. 02:30 resolves to the instant of 03:30, but it sits just before
        // the transition, so it equals no instant: `=` is the order's.
        let (skipped, shown, instant) = (at(1_772_937_000, false), at(1_772_940_600, false), at(1_772_955_000, true));
        assert_eq!(skipped.sql_eq(&shown), Some(false));
        assert_eq!(skipped.place(&shown), Ordering::Less);
        assert_eq!(skipped.sql_eq(&instant), Some(false));
        assert_eq!(skipped.place(&instant), Ordering::Less);
        assert_eq!(instant.sql_eq(&shown), Some(true));
        // 02:45 resolves after 03:15 does, and still sorts and compares as the earlier reading.
        let (skipped, shown) = (at(1_772_937_900, false), at(1_772_939_700, false));
        assert_eq!(skipped.place(&shown), Ordering::Less);
        assert_eq!(skipped.place(&instant), Ordering::Less);
        assert_eq!(shown.place(&instant), Ordering::Less);

        // Samoa skipped 2011-12-30.
        let apia = ZoneId::parse("Pacific/Apia").unwrap();
        let day = |day| OrderKey::from_day(day, apia).unwrap();
        assert_eq!(day(15_338).place(&day(15_339)), Ordering::Less);
        assert_eq!(day(15_338).sql_eq(&day(15_339)), Some(false));
        for zone in [apia, new_york, ZoneId::utc()] {
            for bound in 15_336..15_342 {
                for stored in 15_336..15_342 {
                    assert_eq!(OrderKey::Day(bound).place(&OrderKey::from_day(stored, zone).unwrap()), bound.cmp(&stored));
                }
                let midnight = OrderKey::from_timestamp(bound * 86_400, TimeUnit::Second, false, zone).unwrap();
                assert_eq!(OrderKey::from_day(bound, zone).unwrap().sql_eq(&midnight), Some(true));
            }
        }
    }

    #[test]
    fn local_and_zoned_times_share_one_total_order_around_every_transition() {
        // Each zone with the UTC reading of a second near a transition. Toronto skipped 23:30 to 00:30 over a midnight.
        for (zone, around) in [
            ("America/New_York", 1_772_935_200), ("America/New_York", 1_793_498_400), ("Pacific/Apia", 15_338 * 86_400),
            ("America/Toronto", -1_601_769_600),
        ] {
            let zone = ZoneId::parse(zone).unwrap();
            let mut keys = Vec::new();
            for quarter in -104..=104 {
                let second = around + quarter * 900;
                keys.push(OrderKey::from_timestamp(second, TimeUnit::Second, false, zone).unwrap());
                keys.push(OrderKey::from_timestamp(second, TimeUnit::Second, true, zone).unwrap());
                if second.rem_euclid(86_400) == 0 { keys.push(OrderKey::from_day(second.div_euclid(86_400), zone).unwrap()); }
            }
            keys.sort_by(OrderKey::place);
            for (index, left) in keys.iter().enumerate() {
                for right in &keys[index..] {
                    assert!(left.place(right).is_le() && right.place(left).is_ge(), "{left:?} {right:?}");
                    assert_eq!(left == right, left.time_place() == right.time_place(), "{left:?} {right:?}");
                    assert_eq!(left.sql_eq(right), Some(left == right), "{left:?} {right:?}");
                }
            }
        }
    }

    #[test]
    fn a_predicate_over_lists_and_structs_ties_exactly_the_pairs_that_are_equal() {
        let leaves = [Value::Utf8("a".into()), Value::Binary(b"a".to_vec()), Value::Keyword(String::from("a").into()), Value::Binary(vec![0xff]),
            Value::Utf8("b".into()), Value::I64(1), Value::F64(1.0)];
        let wrap: [fn(Value) -> Value; 5] = [
            |leaf| leaf, |leaf| Value::list(vec![Value::I64(1), leaf]), |leaf| Value::Set(vec![leaf]),
            |leaf| Value::Struct(crate::ordered::StructFields::from([("a".to_owned(), leaf)])),
            |leaf| Value::list(vec![Value::Set(vec![Value::list(vec![leaf])])]),
        ];
        for wrap in wrap {
            for left in &leaves {
                for right in &leaves {
                    let (left, right) = (wrap(left.clone()), wrap(right.clone()));
                    let equal = OrderKey::from_value(&left, ZoneId::utc()).unwrap()
                        .sql_eq(&OrderKey::from_value(&right, ZoneId::utc()).unwrap()) == Some(true);
                    for order in [PredicateOrder::Shared, PredicateOrder::Sql] {
                        let compared = order.compare(&left, &right, ZoneId::utc()).unwrap();
                        assert_eq!(compared.is_eq(), equal, "{left:?} and {right:?}");
                        assert_eq!(compared, order.compare(&right, &left, ZoneId::utc()).unwrap().reverse(), "{left:?} and {right:?}");
                    }
                }
            }
        }
    }

    #[test]
    fn a_comparison_gives_the_place_or_refuses_an_interval_without_a_length_at_any_depth() {
        let month = || OrderKey::IntervalMonthDayNano { months: 1, days: 0, nanos: 0 };
        let days = |days: i128| OrderKey::IntervalDayNanos(days * 86_400_000_000_000);
        let within = |key: OwnedOrderKey| [
            OrderKey::List(vec![OrderKey::Int(1), key.clone()]), OrderKey::Map(vec![(OrderKey::Int(1), key.clone())]),
            OrderKey::Struct(vec![("a".into(), key.clone())]), OrderKey::List(vec![OrderKey::Set(vec![key.clone()])]), key,
        ];
        for (long, short) in within(month()).iter().zip(&within(days(30))) {
            assert!(long.place(short).is_gt() && long.sql_cmp(short) == Err(Refused::Months) && short.sql_cmp(long) == Err(Refused::Months), "{long:?}");
            assert_eq!(long.sql_eq(short), Some(false), "equality needs no length");
        }
        for (long, short) in within(days(31)).iter().zip(&within(days(30))) {
            assert_eq!(long.sql_cmp(short), Ok(long.place(short)), "{long:?}");
            assert!(long.place(short).is_gt());
        }
        // A member before the interval decides, so the interval is never read.
        let list = |first, key| OrderKey::List(vec![OrderKey::Int(first), key]);
        assert_eq!(list(1, month()).sql_cmp(&list(2, days(30))), Ok(Ordering::Less));
        assert_eq!(OrderKey::IntervalYearMonth(1).sql_cmp(&days(30)), Err(Refused::Units));
        let day_time = OrderKey::IntervalDayTime { days: 1, millis: 0 };
        assert_eq!(day_time.sql_cmp(&day_time), Err(Refused::DayTime));
        assert_eq!(OrderKey::Null.sql_cmp(&month()), Ok(Ordering::Less));
    }

    #[test]
    fn directions_and_order_bounds_break_ties_by_iid() {
        let iid_lo = Iid([0; 16]);
        let iid_hi = Iid([1; 16]);

        let asc = Direction::ASC_NULLS_LAST;
        assert_eq!(
            asc.compare_row(&OrderKey::Int(1), iid_lo, &OrderKey::Int(1), iid_hi),
            Ordering::Less
        );
        assert_eq!(
            asc.compare_key(&OrderKey::Null, &OrderKey::Int(1)),
            Ordering::Greater
        );

        let desc = Direction::DESC_NULLS_FIRST;
        assert_eq!(
            desc.compare_key(&OrderKey::Null, &OrderKey::Int(1)),
            Ordering::Less
        );
        assert_eq!(
            desc.compare_row(&OrderKey::Int(1), iid_lo, &OrderKey::Int(1), iid_hi),
            Ordering::Greater
        );

        let bound = OrderBound::new(OrderKey::Int(10), Some(iid_hi), Direction::ASC_NULLS_LAST);
        assert!(bound.precedes(&OrderKey::Int(10), iid_lo));
        assert!(!bound.precedes(&OrderKey::Int(10), iid_hi));
        assert!(!bound.precedes(&OrderKey::Int(11), iid_lo));
    }

    #[test]
    fn sql_eq_implements_three_valued_null_and_nan_logic() {
        assert_eq!(OrderKey::Null.sql_eq(&OrderKey::Int(1)), None);
        assert_eq!(OrderKey::Int(1).sql_eq(&OrderKey::Null), None);
        assert_eq!(
            OrderKey::Float(TotalF64::new(f64::NAN)).sql_eq(&OrderKey::Float(TotalF64::new(f64::from_bits(0xfff8_0000_0000_1357)))),
            Some(true)
        );
        for number in [OrderKey::Float(TotalF64::new(f64::INFINITY)), OrderKey::Int(i128::MAX)] {
            let nan = OrderKey::Float(TotalF64::new(f64::NAN));
            assert_eq!(nan.sql_eq(&number), Some(false));
            assert!(number.place(&nan).is_lt());
        }
        assert_eq!(OrderKey::Float(TotalF64::new(f64::NAN)).sql_eq(&OrderKey::Null), None);
        assert_eq!(
            OrderKey::Float(TotalF64::new(-0.0)).sql_eq(&OrderKey::Int(0)),
            Some(true)
        );
        let a = OrderKey::List(vec![OrderKey::Int(1), OrderKey::Null]);
        let b = OrderKey::List(vec![OrderKey::Int(1), OrderKey::Int(2)]);
        let c = OrderKey::List(vec![OrderKey::Int(9), OrderKey::Int(2)]);
        assert_eq!(a.sql_eq(&b), None);
        assert_eq!(a.sql_eq(&c), Some(false));
    }

    #[test]
    fn grouping_is_an_equivalence_that_keeps_zoned_values_apart() {
        use crate::logical::TimeUnit::Second;

        let zone = ZoneId::parse("America/New_York").unwrap();
        let at = |value, zoned| OrderKey::from_timestamp(value, Second, zoned, zone).unwrap();
        let float = |value| OrderKey::Float(TotalF64::new(value));
        // New York skipped 02:30 on 2026-03-08, which resolves to the instant of 03:30 and equals no instant.
        let (skipped, shown, instant) = (at(1_772_937_000, false), at(1_772_940_600, false), at(1_772_955_000, true));
        assert_eq!(skipped.sql_eq(&instant), Some(false));
        assert_eq!(shown.sql_eq(&instant), Some(true));
        let times = [skipped, shown, instant];
        let set = |mut members: Vec<OrderKey<'static>>, flip: bool| {
            if flip { members.reverse(); }
            OrderKey::Set(members)
        };
        let mut keys = vec![
            OrderKey::Null, float(f64::NAN), float(-f64::NAN), float(f64::INFINITY), OrderKey::Int(1), float(1.0),
            OrderKey::from_day(20_520, zone).unwrap(), at(20_520 * 86_400, false), at(20_520 * 86_400 + 5 * 3_600, true),
            set(vec![times[1].clone(), times[2].clone()], false), set(vec![times[1].clone(), times[2].clone()], true),
            set(vec![times[1].clone(), times[1].clone()], false),
        ];
        let nested = keys.len();
        let list = OrderKey::List;
        keys.extend([
            list(vec![OrderKey::Null]), list(vec![OrderKey::Int(1), OrderKey::Null]),
            list(vec![float(1.0), OrderKey::Null]), list(vec![OrderKey::Null, OrderKey::Null]),
            list(vec![list(vec![OrderKey::Null])]), OrderKey::Struct(vec![("a".into(), OrderKey::Null)]),
            OrderKey::Struct(vec![("b".into(), OrderKey::Null)]), list(vec![float(1.0), OrderKey::Int(2)]),
        ]);
        for time in times {
            keys.push(OrderKey::List(vec![time.clone()]));
            keys.push(OrderKey::Struct(vec![("at".into(), time.clone())]));
            keys.push(time);
        }
        for a in &keys {
            assert!(a.same_sql_group(a), "{a:?}");
            for b in &keys {
                assert_eq!(a.same_sql_group(b), b.same_sql_group(a), "{a:?} and {b:?}");
                for c in &keys {
                    assert!(!(a.same_sql_group(b) && b.same_sql_group(c)) || a.same_sql_group(c), "{a:?}, {b:?} and {c:?}");
                }
            }
        }
        assert!(keys[1].same_sql_group(&keys[2]) && !keys[1].same_sql_group(&keys[3]) && keys[4].same_sql_group(&keys[5]));
        assert!(keys[6].same_sql_group(&keys[7]) && !keys[7].same_sql_group(&keys[8]) && !keys[6].same_sql_group(&keys[8]));
        assert_eq!(keys[6].sql_eq(&keys[8]), Some(true));
        assert!(keys[9].same_sql_group(&keys[10]) && !keys[9].same_sql_group(&keys[11]));
        assert!(!OrderKey::Null.same_sql_group(&keys[1]));
        for (index, key) in keys[nested..nested + 8].iter().enumerate() {
            for (other, right) in keys[nested..nested + 8].iter().enumerate() {
                assert_eq!(key.same_sql_group(right), index == other || (index.min(other), index.max(other)) == (1, 2), "{key:?} and {right:?}");
            }
            assert!(!key.same_sql_group(&OrderKey::Null));
        }
        assert_eq!(keys[nested].sql_eq(&keys[nested]), None, "a filter does not put two NULLs together");
    }

    #[cfg(feature = "arrow")]
    #[test]
    fn value_conversion_preserves_unsigned_integers_and_exact_decimals() {
        use crate::decimal_text::DecimalValue;
        use crate::value::Value;

        let u64_key = OrderKey::from_value(&Value::U64(u64::MAX), ZoneId::utc()).unwrap();
        let i64_key = OrderKey::from_value(&Value::I64(i64::MAX), ZoneId::utc()).unwrap();
        assert!(i64_key.place(&u64_key).is_lt());

        let decimal = Value::Decimal(DecimalValue::new(100_i128.to_be_bytes().to_vec(), 38, 2, 128).unwrap());
        let dec_key = OrderKey::from_value(&decimal, ZoneId::utc()).unwrap();
        assert_eq!(dec_key, OrderKey::Int(1));
    }
}
