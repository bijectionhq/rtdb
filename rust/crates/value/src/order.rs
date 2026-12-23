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
//! - [`TotalOrder`], [`RowOrderKey`], and [`OrderBound`] provide the `(OrderKey, Iid)` total order
//!   with explicit [`Direction`] used by sorts, cursors, and side-index bounds.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::hash::{Hash, Hasher};

use num_bigint::{BigInt, BigUint, Sign};
use num_traits::Zero;
use serde::{Deserialize, Serialize};

use crate::calendar::{CivilDate, CivilDateTime};
use crate::error::Result;
use crate::id::Iid;
use crate::instant_text::Instant;
use crate::key_order;
use crate::scalar_order;
use crate::truth::{self, Relation};
use crate::logical::TimeUnit;
use crate::zone::ZoneId;

/// Binary64 with a mathematical total order compatible with exact integers and decimals:
/// `-inf < finite < +inf < NaN`, `-0.0 == +0.0`, and all `NaN`s are equal.
#[derive(Clone, Copy, Debug)]
pub struct TotalF64(f64);

impl TotalF64 {
    /// Canonicalizes `-0.0` to `+0.0` and any `NaN` to canonical `f64::NAN`.
    pub fn new(value: f64) -> Self {
        Self(f64::from_bits(crate::float_bits::numeric(value.to_bits())))
    }

    pub const fn get(self) -> f64 {
        self.0
    }

    pub fn is_nan(self) -> bool {
        self.0.is_nan()
    }

    pub fn is_infinite(self) -> bool {
        self.0.is_infinite()
    }

    pub fn is_finite(self) -> bool {
        self.0.is_finite()
    }
}

impl PartialEq for TotalF64 {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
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

impl Hash for TotalF64 {
    fn hash<H: Hasher>(&self, state: &mut H) {
        crate::float_bits::numeric(self.0.to_bits()).hash(state);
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

/// Signed two's-complement decimal coefficient, borrowing Arrow/Value storage without allocation when possible.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum DecimalCoeff<'a> {
    I128(i128),
    /// Big-endian two's-complement bytes (at least 1 byte; empty is treated as 0).
    Bytes(Cow<'a, [u8]>),
}

impl<'a> DecimalCoeff<'a> {
    pub fn into_owned(self) -> DecimalCoeff<'static> {
        match self {
            Self::I128(v) => DecimalCoeff::I128(v),
            Self::Bytes(b) => DecimalCoeff::Bytes(Cow::Owned(b.into_owned())),
        }
    }

    pub fn as_borrowed(&self) -> DecimalCoeff<'_> {
        match self {
            Self::I128(v) => DecimalCoeff::I128(*v),
            Self::Bytes(b) => DecimalCoeff::Bytes(Cow::Borrowed(b.as_ref())),
        }
    }

    pub fn as_i128(&self) -> Option<i128> {
        match self {
            Self::I128(v) => Some(*v),
            Self::Bytes(bytes) => {
                let Some(first) = bytes.first() else {
                    return Some(0);
                };
                let sign_byte = if first & 0x80 != 0 { 0xff } else { 0x00 };
                let Some((prefix, low)) = bytes.split_last_chunk::<16>() else {
                    let mut buf = [sign_byte; 16];
                    for (slot, byte) in buf.iter_mut().rev().zip(bytes.iter().rev()) {
                        *slot = *byte;
                    }
                    return Some(i128::from_be_bytes(buf));
                };
                (prefix.iter().all(|&b| b == sign_byte) && ((low[0] & 0x80 != 0) == (sign_byte != 0)))
                    .then(|| i128::from_be_bytes(*low))
            }
        }
    }

    pub fn to_bigint(&self) -> BigInt {
        match self {
            Self::I128(v) => BigInt::from(*v),
            Self::Bytes(bytes) if bytes.is_empty() => BigInt::zero(),
            Self::Bytes(bytes) => BigInt::from_signed_bytes_be(bytes),
        }
    }

    fn sign(&self) -> Ordering {
        if let Some(v) = self.as_i128() {
            return scalar_order::integers(v, 0).into();
        }
        match self {
            Self::I128(v) => scalar_order::integers(*v, 0).into(),
            Self::Bytes(bytes) => {
                if bytes.is_empty() {
                    Ordering::Equal
                } else if bytes.first().is_some_and(|byte| byte & 0x80 != 0) {
                    Ordering::Less
                } else if bytes.iter().any(|&b| b != 0) {
                    Ordering::Greater
                } else {
                    Ordering::Equal
                }
            }
        }
    }
}

/// A date or local timestamp: the reading as stored, and where the session zone places it.
///
/// A zone can skip a reading. Two skipped readings, or a skipped one and a later one, may then resolve to one instant or
/// to instants in the other order, so the instant never decides between two readings. Beside an instant a reading
/// takes its place among instants ([`LocalTime::cmp_instant`]) for sorting, `=` and every other comparison alike:
/// a skipped reading equals no instant and sits just before its transition. No order that keeps two readings apart can
/// let both equal the instant they resolve to (Lean `Relational.shared_instant_is_no_order`).
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct LocalTime {
    reading: Instant,
    /// The instant a predicate compares with a zoned timestamp.
    instant: Instant,
    /// The transition that skipped the reading.
    skipped_at: Option<Instant>,
}

impl LocalTime {
    fn placed(local: CivilDateTime, zone: ZoneId) -> Result<Self> {
        let second = local.epoch_second();
        let (offset, skipped_at) = zone.locate(second)?;
        Ok(Self {
            reading: Instant::new(second, local.nano())?,
            instant: Instant::new(second.saturating_sub(i64::from(offset.seconds())), local.nano())?,
            skipped_at: skipped_at.map(|transition| Instant::new(transition, 0)).transpose()?,
        })
    }

    /// The instant the session zone resolves the reading to. It decides no comparison: a skipped reading resolves past
    /// its transition, out of order with the readings that follow it.
    pub const fn instant(self) -> Instant {
        self.instant
    }

    /// The place among instants that keeps readings in order: a skipped reading comes just before its transition.
    fn cmp_instant(self, instant: Instant) -> Ordering {
        match self.skipped_at {
            Some(transition) => scalar_order::then(instants(transition, instant).into(), truth::Order::Less).into(),
            None => instants(self.instant, instant),
        }
    }
}

/// The normal form of a date or a time in one session zone: two of them are equal exactly when their places are
/// (Lean `RTDB.Query.KeyHash.Time.same_iff_place`).
///
/// The zone showed every reading that it did not skip, so the instant of such a reading decides it. A skipped reading
/// equals no instant and no other reading, so it stands for itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TimePlace {
    At { seconds: i128, nanos: u32 },
    Skipped { seconds: i128, nanos: u32 },
}

/// Structural order key: the sole total order over RTDB values.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum OrderKey<'a> {
    Null,
    Bool(bool),
    Int(i128),
    Decimal { unscaled: DecimalCoeff<'a>, scale: i32 },
    Float(TotalF64),
    Day(i64),
    Local(LocalTime),
    Instant(Instant),
    TimeNanos(i128),
    DurationNanos(i128),
    IntervalYearMonth(i32),
    IntervalDayNanos(i128),
    IntervalDayTime { days: i32, millis: i32 },
    IntervalMonthDayNano { months: i32, days: i32, nanos: i64 },
    Text(Cow<'a, str>),
    Binary(Cow<'a, [u8]>),
    Uuid([u8; 16]),
    Keyword(Cow<'a, str>),
    Uri(Cow<'a, str>),
    Oid(i32),
    RegClass(i32),
    RegProc(i32),
    TimestampTzRange { lower: i64, upper: i64 },
    List(Vec<OrderKey<'a>>),
    Set(Vec<OrderKey<'a>>),
    Map(Vec<(OrderKey<'a>, OrderKey<'a>)>),
    Struct(Vec<(Cow<'a, str>, OrderKey<'a>)>),
}

/// An owned [`OrderKey`] that can outlive the batch or value it was constructed from.
pub type OwnedOrderKey = OrderKey<'static>;

impl<'a> OrderKey<'a> {
    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    pub fn into_owned(self) -> OwnedOrderKey {
        match self {
            Self::Null => OrderKey::Null,
            Self::Bool(b) => OrderKey::Bool(b),
            Self::Int(i) => OrderKey::Int(i),
            Self::Decimal { unscaled, scale } => OrderKey::Decimal {
                unscaled: unscaled.into_owned(),
                scale,
            },
            Self::Float(f) => OrderKey::Float(f),
            Self::Day(d) => OrderKey::Day(d),
            Self::Local(local) => OrderKey::Local(local),
            Self::Instant(i) => OrderKey::Instant(i),
            Self::TimeNanos(t) => OrderKey::TimeNanos(t),
            Self::DurationNanos(d) => OrderKey::DurationNanos(d),
            Self::IntervalYearMonth(m) => OrderKey::IntervalYearMonth(m),
            Self::IntervalDayNanos(n) => OrderKey::IntervalDayNanos(n),
            Self::IntervalDayTime { days, millis } => OrderKey::IntervalDayTime { days, millis },
            Self::IntervalMonthDayNano { months, days, nanos } => {
                OrderKey::IntervalMonthDayNano { months, days, nanos }
            }
            Self::Text(s) => OrderKey::Text(Cow::Owned(s.into_owned())),
            Self::Binary(b) => OrderKey::Binary(Cow::Owned(b.into_owned())),
            Self::Uuid(u) => OrderKey::Uuid(u),
            Self::Keyword(k) => OrderKey::Keyword(Cow::Owned(k.into_owned())),
            Self::Uri(u) => OrderKey::Uri(Cow::Owned(u.into_owned())),
            Self::Oid(o) => OrderKey::Oid(o),
            Self::RegClass(r) => OrderKey::RegClass(r),
            Self::RegProc(r) => OrderKey::RegProc(r),
            Self::TimestampTzRange { lower, upper } => OrderKey::TimestampTzRange { lower, upper },
            Self::List(items) => OrderKey::List(items.into_iter().map(OrderKey::into_owned).collect()),
            Self::Set(items) => OrderKey::Set(items.into_iter().map(OrderKey::into_owned).collect()),
            Self::Map(entries) => OrderKey::Map(
                entries
                    .into_iter()
                    .map(|(k, v)| (k.into_owned(), v.into_owned()))
                    .collect(),
            ),
            Self::Struct(fields) => OrderKey::Struct(
                fields
                    .into_iter()
                    .map(|(k, v)| (Cow::Owned(k.into_owned()), v.into_owned()))
                    .collect(),
            ),
        }
    }

    pub fn as_borrowed(&self) -> OrderKey<'_> {
        match self {
            Self::Null => OrderKey::Null,
            Self::Bool(b) => OrderKey::Bool(*b),
            Self::Int(i) => OrderKey::Int(*i),
            Self::Decimal { unscaled, scale } => OrderKey::Decimal {
                unscaled: unscaled.as_borrowed(),
                scale: *scale,
            },
            Self::Float(f) => OrderKey::Float(*f),
            Self::Day(d) => OrderKey::Day(*d),
            Self::Local(local) => OrderKey::Local(*local),
            Self::Instant(i) => OrderKey::Instant(*i),
            Self::TimeNanos(t) => OrderKey::TimeNanos(*t),
            Self::DurationNanos(d) => OrderKey::DurationNanos(*d),
            Self::IntervalYearMonth(m) => OrderKey::IntervalYearMonth(*m),
            Self::IntervalDayNanos(n) => OrderKey::IntervalDayNanos(*n),
            Self::IntervalDayTime { days, millis } => OrderKey::IntervalDayTime {
                days: *days,
                millis: *millis,
            },
            Self::IntervalMonthDayNano { months, days, nanos } => OrderKey::IntervalMonthDayNano {
                months: *months,
                days: *days,
                nanos: *nanos,
            },
            Self::Text(s) => OrderKey::Text(Cow::Borrowed(s.as_ref())),
            Self::Binary(b) => OrderKey::Binary(Cow::Borrowed(b.as_ref())),
            Self::Uuid(u) => OrderKey::Uuid(*u),
            Self::Keyword(k) => OrderKey::Keyword(Cow::Borrowed(k.as_ref())),
            Self::Uri(u) => OrderKey::Uri(Cow::Borrowed(u.as_ref())),
            Self::Oid(o) => OrderKey::Oid(*o),
            Self::RegClass(r) => OrderKey::RegClass(*r),
            Self::RegProc(r) => OrderKey::RegProc(*r),
            Self::TimestampTzRange { lower, upper } => OrderKey::TimestampTzRange {
                lower: *lower,
                upper: *upper,
            },
            Self::List(items) => OrderKey::List(items.iter().map(OrderKey::as_borrowed).collect()),
            Self::Set(items) => OrderKey::Set(items.iter().map(OrderKey::as_borrowed).collect()),
            Self::Map(entries) => OrderKey::Map(
                entries
                    .iter()
                    .map(|(k, v)| (k.as_borrowed(), v.as_borrowed()))
                    .collect(),
            ),
            Self::Struct(fields) => OrderKey::Struct(
                fields
                    .iter()
                    .map(|(k, v)| (Cow::Borrowed(k.as_ref()), v.as_borrowed()))
                    .collect(),
            ),
        }
    }

    /// Coarse type-family rank used to order heterogeneous union keys consistently.
    /// Numeric variants share one rank (`2`); dates, local times and instants share one temporal rank (`3`).
    const fn family_rank(&self) -> u8 {
        match self {
            Self::Null => 0,
            Self::Bool(_) => 1,
            Self::Int(_) | Self::Decimal { .. } | Self::Float(_) => 2,
            Self::Day(_) | Self::Local(_) | Self::Instant(_) => 3,
            Self::TimeNanos(_) => 4,
            Self::DurationNanos(_) => 5,
            Self::IntervalYearMonth(_) => 6,
            Self::IntervalDayNanos(_) => 7,
            Self::IntervalDayTime { .. } => 8,
            Self::IntervalMonthDayNano { .. } => 9,
            Self::Text(_) => 10,
            Self::Binary(_) => 11,
            Self::Uuid(_) => 12,
            Self::Keyword(_) => 13,
            Self::Uri(_) => 14,
            Self::Oid(_) => 15,
            Self::RegClass(_) => 16,
            Self::RegProc(_) => 17,
            Self::TimestampTzRange { .. } => 18,
            Self::List(_) => 20,
            Self::Set(_) => 21,
            Self::Map(_) => 22,
            Self::Struct(_) => 23,
        }
    }

    fn byte_buffer(&self) -> Option<&[u8]> {
        match self {
            Self::Text(text) | Self::Keyword(text) => Some(text.as_bytes()),
            Self::Binary(bytes) => Some(bytes),
            Self::Uuid(bytes) => Some(bytes),
            _ => None,
        }
    }

    /// The order of SQL's `<`, `<=`, `>`, `>=` and BETWEEN: byte buffers of any kinds by their unsigned bytes, and any
    /// other pair in the total order. Over byte buffers it is a total order whose ties are exactly those of
    /// [`Self::sql_eq`] (`lex::order`, `lex::transitive`).
    pub fn sql_cmp(&self, other: &Self) -> Ordering {
        match (self.byte_buffer(), other.byte_buffer()) {
            (Some(left), Some(right)) => crate::lex_native::compare(left, right),
            _ => self.cmp(other),
        }
    }

    /// The normal form of a date or a time, and `None` for a key of any other family.
    pub fn time_place(&self) -> Option<TimePlace> {
        let at = |instant: Instant| TimePlace::At { seconds: instant.seconds().into(), nanos: instant.nanos() };
        match self {
            Self::Day(day) => Some(TimePlace::At { seconds: i128::from(*day) * 86_400, nanos: 0 }),
            Self::Local(LocalTime { reading, skipped_at: Some(_), .. }) =>
                Some(TimePlace::Skipped { seconds: reading.seconds().into(), nanos: reading.nanos() }),
            Self::Local(local) => Some(at(local.instant)),
            Self::Instant(instant) => Some(at(*instant)),
            _ => None,
        }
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
        if let Some(decided) = truth::absent_equality(nulls, self.is_null(), other.is_null()) {
            return decided;
        }
        if let (Some(left), Some(right)) = (self.byte_buffer(), other.byte_buffer()) {
            return Some(left == right);
        }
        match (self, other) {
            (Self::List(a), Self::List(b)) => {
                if a.len() != b.len() {
                    return Some(false);
                }
                let mut equal = Some(true);
                for (x, y) in a.iter().zip(b.iter()) {
                    equal = truth::and(equal, x.equality(y, nulls));
                    if equal == Some(false) {
                        return equal;
                    }
                }
                equal
            }
            (Self::Struct(a), Self::Struct(b)) => {
                if a.len() != b.len() {
                    return Some(false);
                }
                let mut equal = Some(true);
                for ((ka, va), (kb, vb)) in a.iter().zip(b.iter()) {
                    if ka != kb {
                        return Some(false);
                    }
                    equal = truth::and(equal, va.equality(vb, nulls));
                    if equal == Some(false) {
                        return equal;
                    }
                }
                equal
            }
            _ => truth::compared(Relation::Eq, Some(self.cmp(other).into())),
        }
    }

    /// Whether SQL's GROUP BY, DISTINCT and set operations put two keys together. Both zeros are one group.
    /// A native typed read groups by another relation, which keeps the zeros apart (`rtdb_typed` `tuple_expr::GroupKey`).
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
        // Members that tie in the order can be stored either way round, so each is matched with an unused one.
        fn pairs<T>(left: &[T], right: &[T], same: impl Fn(&T, &T) -> bool) -> bool {
            let mut used = vec![false; right.len()];
            let mut first = 0;
            left.len() == right.len() && left.iter().all(|member| {
                while used.get(first) == Some(&true) { first += 1; }
                let found = used.iter_mut().zip(right).skip(first).find(|(used, other)| !**used && same(member, *other));
                found.is_some_and(|(used, _)| { *used = true; true })
            })
        }
        let same = |left: &OrderKey<'a>, right: &OrderKey<'a>| left == right && left.same_kind(right);
        match (self, other) {
            (Self::Day(_) | Self::Local(_), Self::Instant(_)) | (Self::Instant(_), Self::Day(_) | Self::Local(_)) => false,
            (Self::List(a), Self::List(b)) => a.iter().zip(b).all(|(a, b)| a.same_kind(b)),
            (Self::Struct(a), Self::Struct(b)) => a.iter().zip(b).all(|((_, a), (_, b))| a.same_kind(b)),
            (Self::Set(a), Self::Set(b)) => pairs(a, b, same),
            (Self::Map(a), Self::Map(b)) => pairs(a, b, |a, b| same(&a.0, &b.0) && same(&a.1, &b.1)),
            _ => true,
        }
    }
}

impl PartialEq for OrderKey<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for OrderKey<'_> {}

impl PartialOrd for OrderKey<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrderKey<'_> {
    #[allow(clippy::unreachable, reason = "`by_rank` orders two families that differ, and the arms take every pair of one family.")]
    fn cmp(&self, other: &Self) -> Ordering {
        if let Some(order) = key_order::by_rank(self.family_rank(), other.family_rank()) {
            return order.into();
        }
        match (self, other) {
            (Self::Null, Self::Null) => Ordering::Equal,
            (Self::Bool(a), Self::Bool(b)) => scalar_order::bools(*a, *b).into(),

            // Unified exact numeric order: Int(i128), Decimal, Float(TotalF64)
            (Self::Int(a), Self::Int(b)) => scalar_order::integers(*a, *b).into(),
            (Self::Float(a), Self::Float(b)) => a.cmp(b),
            (
                Self::Decimal { unscaled: a, scale: sa },
                Self::Decimal { unscaled: b, scale: sb },
            ) => compare_decimals(a, *sa, b, *sb),
            (Self::Int(a), Self::Decimal { unscaled, scale }) => {
                compare_int_decimal(*a, unscaled, *scale)
            }
            (Self::Decimal { unscaled, scale }, Self::Int(b)) => {
                compare_int_decimal(*b, unscaled, *scale).reverse()
            }
            // Exact at every magnitude: an integer is never rounded through binary64 (verified `int_float`).
            (Self::Int(a), Self::Float(b)) => scalar_order::int_float(*a, b.get().to_bits()).into(),
            (Self::Float(a), Self::Int(b)) => Ordering::from(scalar_order::int_float(*b, a.get().to_bits())).reverse(),
            (Self::Decimal { unscaled, scale }, Self::Float(b)) => {
                compare_decimal_float(unscaled, *scale, *b)
            }
            (Self::Float(a), Self::Decimal { unscaled, scale }) => {
                compare_decimal_float(unscaled, *scale, *a).reverse()
            }

            // Dates and local times compare by their readings, in whatever zone they were placed.
            (Self::Day(a), Self::Day(b)) => scalar_order::integers((*a).into(), (*b).into()).into(),
            (Self::Local(a), Self::Local(b)) => instants(a.reading, b.reading),
            (Self::Day(day), Self::Local(local)) => compare_day_instant(*day, local.reading),
            (Self::Local(local), Self::Day(day)) => compare_day_instant(*day, local.reading).reverse(),
            // A key outside UTC holds its date as `Local`, so a bare day meets an instant only at UTC midnight.
            (Self::Instant(a), Self::Instant(b)) => instants(*a, *b),
            (Self::Day(d), Self::Instant(inst)) => compare_day_instant(*d, *inst),
            (Self::Instant(inst), Self::Day(d)) => compare_day_instant(*d, *inst).reverse(),
            (Self::Local(local), Self::Instant(instant)) => local.cmp_instant(*instant),
            (Self::Instant(instant), Self::Local(local)) => local.cmp_instant(*instant).reverse(),

            (Self::TimeNanos(a), Self::TimeNanos(b))
            | (Self::DurationNanos(a), Self::DurationNanos(b))
            | (Self::IntervalDayNanos(a), Self::IntervalDayNanos(b)) => scalar_order::integers(*a, *b).into(),
            (Self::IntervalYearMonth(a), Self::IntervalYearMonth(b))
            | (Self::Oid(a), Self::Oid(b))
            | (Self::RegClass(a), Self::RegClass(b))
            | (Self::RegProc(a), Self::RegProc(b)) => scalar_order::integers((*a).into(), (*b).into()).into(),
            (
                Self::IntervalDayTime { days: da, millis: ma },
                Self::IntervalDayTime { days: db, millis: mb },
            ) => scalar_order::then(
                scalar_order::integers((*da).into(), (*db).into()),
                scalar_order::integers((*ma).into(), (*mb).into()),
            ).into(),
            (
                Self::IntervalMonthDayNano { months: ma, days: da, nanos: na },
                Self::IntervalMonthDayNano { months: mb, days: db, nanos: nb },
            ) => scalar_order::then(
                scalar_order::integers((*ma).into(), (*mb).into()),
                scalar_order::then(
                    scalar_order::integers((*da).into(), (*db).into()),
                    scalar_order::integers((*na).into(), (*nb).into()),
                ),
            ).into(),
            // Text, keywords, binary values and UUIDs order by their bytes.
            (Self::Text(a), Self::Text(b)) | (Self::Keyword(a), Self::Keyword(b)) =>
                crate::lex_native::compare(a.as_bytes(), b.as_bytes()),
            (Self::Binary(a), Self::Binary(b)) => crate::lex_native::compare(a, b),
            (Self::Uuid(a), Self::Uuid(b)) => crate::lex_native::compare(a, b),
            (Self::Uri(a), Self::Uri(b)) => compare_uris(a, b),
            (
                Self::TimestampTzRange { lower: la, upper: ua },
                Self::TimestampTzRange { lower: lb, upper: ub },
            ) => scalar_order::then(
                scalar_order::integers((*la).into(), (*lb).into()),
                scalar_order::integers((*ua).into(), (*ub).into()),
            ).into(),
            (Self::List(a), Self::List(b)) => a.cmp(b),
            (Self::Set(a), Self::Set(b)) => a.cmp(b),
            (Self::Map(a), Self::Map(b)) => a.cmp(b),
            (Self::Struct(a), Self::Struct(b)) => a.cmp(b),
            _ => unreachable!("matching family_rank guarantees matching arms"),
        }
    }
}

impl Hash for OrderKey<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.family_rank().hash(state);
        match self {
            Self::Null => {}
            Self::Bool(b) => b.hash(state),
            Self::Int(v) => hash_canonical_int(*v, state),
            Self::Decimal { unscaled, scale } => hash_canonical_decimal(unscaled, *scale, state),
            Self::Float(f) => hash_canonical_float(*f, state),
            Self::Day(_) | Self::Local(_) | Self::Instant(_) => self.time_place().hash(state),
            Self::TimeNanos(t) => t.hash(state),
            Self::DurationNanos(d) => d.hash(state),
            Self::IntervalYearMonth(m) => m.hash(state),
            Self::IntervalDayNanos(n) => n.hash(state),
            Self::IntervalDayTime { days, millis } => {
                days.hash(state);
                millis.hash(state);
            }
            Self::IntervalMonthDayNano { months, days, nanos } => {
                months.hash(state);
                days.hash(state);
                nanos.hash(state);
            }
            Self::Text(s) => s.as_ref().hash(state),
            Self::Binary(b) => b.as_ref().hash(state),
            Self::Uuid(u) => u.hash(state),
            Self::Keyword(k) => k.as_ref().hash(state),
            Self::Uri(u) => match crate::uri::UriParts::parse(u) {
                Ok(parts) => Some(parts.java_hash_code()).hash(state),
                Err(_) => u.as_ref().hash(state),
            },
            Self::Oid(o) => o.hash(state),
            Self::RegClass(r) => r.hash(state),
            Self::RegProc(r) => r.hash(state),
            Self::TimestampTzRange { lower, upper } => {
                lower.hash(state);
                upper.hash(state);
            }
            Self::List(items) => items.hash(state),
            Self::Set(items) => items.hash(state),
            Self::Map(entries) => entries.hash(state),
            Self::Struct(fields) => fields.hash(state),
        }
    }
}

/// Ordering direction for one key column (ascending/descending and null placement).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Direction {
    pub descending: bool,
    pub nulls_first: bool,
}

impl Direction {
    pub const ASC_NULLS_LAST: Self = Self { descending: false, nulls_first: false };
    pub const ASC_NULLS_FIRST: Self = Self { descending: false, nulls_first: true };
    pub const DESC_NULLS_FIRST: Self = Self { descending: true, nulls_first: true };
    pub const DESC_NULLS_LAST: Self = Self { descending: true, nulls_first: false };

    pub const fn new(descending: bool, nulls_first: bool) -> Self {
        Self { descending, nulls_first }
    }

    /// Compares two [`OrderKey`]s under this direction's sort order and null placement.
    pub fn compare_key<'a>(self, left: &OrderKey<'a>, right: &OrderKey<'a>) -> Ordering {
        match key_order::by_absence(self.nulls_first, left.is_null(), right.is_null()) {
            Some(order) => order.into(),
            None => key_order::directed(self.descending, left.cmp(right).into()).into(),
        }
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

/// A borrowed `(OrderKey, Iid)` pair for total-order tie breaking.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowOrderKey<'a> {
    pub key: OrderKey<'a>,
    pub iid: Iid,
}

impl<'a> RowOrderKey<'a> {
    pub const fn new(key: OrderKey<'a>, iid: Iid) -> Self {
        Self { key, iid }
    }

    pub fn into_owned(self) -> RowOrderKey<'static> {
        RowOrderKey {
            key: self.key.into_owned(),
            iid: self.iid,
        }
    }
}

/// The `(OrderKey, Iid)` total order under a fixed [`Direction`] (cross-pass X4').
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TotalOrder {
    pub direction: Direction,
}

impl TotalOrder {
    pub const fn new(direction: Direction) -> Self {
        Self { direction }
    }

    pub fn compare_key<'a>(self, left: &OrderKey<'a>, right: &OrderKey<'a>) -> Ordering {
        self.direction.compare_key(left, right)
    }

    pub fn compare_row<'a>(self, left: &RowOrderKey<'a>, right: &RowOrderKey<'a>) -> Ordering {
        self.direction.compare_row(&left.key, left.iid, &right.key, right.iid)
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
        self.compare_row(key, iid) == Ordering::Less
    }
}

// ---------------------------------------------------------------------------
// Exact numeric and temporal comparison helpers
// ---------------------------------------------------------------------------

/// Instants order by their seconds, then their nanoseconds (`scalar_order::then`).
fn instants(left: Instant, right: Instant) -> Ordering {
    scalar_order::then(
        scalar_order::integers(left.seconds().into(), right.seconds().into()),
        scalar_order::integers(left.nanos().into(), right.nanos().into()),
    ).into()
}

/// URIs order by their normal form ([`crate::uri::UriParts::compare`]). A spelling that does not parse orders after
/// every URI, by its bytes.
fn compare_uris(left: &str, right: &str) -> Ordering {
    use crate::uri::UriParts;
    match (UriParts::parse(left), UriParts::parse(right)) {
        (Ok(left), Ok(right)) => left.compare(&right),
        (Ok(_), Err(_)) => Ordering::Less,
        (Err(_), Ok(_)) => Ordering::Greater,
        (Err(_), Err(_)) => crate::lex_native::compare(left.as_bytes(), right.as_bytes()),
    }
}

/// A day is the instant of its UTC midnight: seconds, then nanoseconds (`scalar_order::then`).
fn compare_day_instant(day: i64, instant: Instant) -> Ordering {
    scalar_order::then(
        scalar_order::integers(i128::from(day) * 86_400, instant.seconds().into()),
        scalar_order::integers(0, instant.nanos().into()),
    ).into()
}

/// Decimals order by value: verified `decimal_order::decimals` within `i128`, and verified `decimal_order::numerals`
/// over big integers when a coefficient or a rescaled one leaves `i128`; both decide `decimal_order` (Lean
/// `Relational.decimalOrder`).
fn compare_decimals(a: &DecimalCoeff<'_>, scale_a: i32, b: &DecimalCoeff<'_>, scale_b: i32) -> Ordering {
    if let (Some(av), Some(bv)) = (a.as_i128(), b.as_i128())
        && let Some(order) = crate::decimal_order::decimals(av, scale_a, bv, scale_b)
    {
        return order.into();
    }
    compare_bigint_decimals(&a.to_bigint(), i64::from(scale_a), &b.to_bigint(), i64::from(scale_b))
}

fn compare_int_decimal(int_val: i128, dec_coeff: &DecimalCoeff<'_>, dec_scale: i32) -> Ordering {
    compare_decimals(&DecimalCoeff::I128(int_val), 0, dec_coeff, dec_scale)
}

/// Big decimals order by the verified `decimal_order::numerals` over their coefficients' radix-10 numerals, the same
/// `decimal_order` as the `i128` path. Trusted: `num-bigint` writes a big integer's value as a numeral.
#[allow(clippy::expect_used, reason = "`to_str_radix(10)` writes a sign and at least one digit, and any default order would be a wrong answer.")]
fn compare_bigint_decimals(a: &BigInt, scale_a: i64, b: &BigInt, scale_b: i64) -> Ordering {
    crate::decimal_order::numerals(a.to_str_radix(10).as_bytes(), scale_a, b.to_str_radix(10).as_bytes(), scale_b)
        .expect("a big integer's radix-10 text is a numeral")
        .into()
}

fn decimal_digit_len(n: &BigUint) -> usize {
    if n.is_zero() {
        return 1;
    }
    n.to_str_radix(10).len()
}

/// Decomposes a finite non-zero `f64` into `(negative, odd_mantissa, exp2)` such that
/// `value = (-1)^negative * odd_mantissa * 2^exp2`.
fn decompose_finite_nonzero_f64(value: f64) -> (bool, u64, i32) {
    let bits = value.to_bits();
    let neg = (bits >> 63) != 0;
    let raw_exp = ((bits >> 52) & 0x7ff) as i32;
    let frac = bits & ((1u64 << 52) - 1);
    let (mut mantissa, mut exp2) = if raw_exp == 0 {
        (frac, -1074)
    } else {
        ((1u64 << 52) | frac, raw_exp - 1023 - 52)
    };
    let tz = mantissa.trailing_zeros();
    mantissa >>= tz;
    exp2 += tz as i32;
    (neg, mantissa, exp2)
}

/// Exact comparison of `Decimal { unscaled, scale }` against `TotalF64`.
fn compare_decimal_float(unscaled: &DecimalCoeff<'_>, scale: i32, float_val: TotalF64) -> Ordering {
    let f = float_val.get();
    if f.is_nan() {
        return Ordering::Less;
    }
    if f.is_infinite() {
        return if f.is_sign_positive() {
            Ordering::Less
        } else {
            Ordering::Greater
        };
    }

    let dec_sign = unscaled.sign();
    if f == 0.0 {
        return dec_sign;
    }
    let f_neg = f.is_sign_negative();
    match (dec_sign, f_neg) {
        (Ordering::Equal, true) => return Ordering::Greater,
        (Ordering::Equal, false) => return Ordering::Less,
        (Ordering::Less, false) => return Ordering::Less,
        (Ordering::Greater, true) => return Ordering::Greater,
        _ => {}
    }

    // Both non-zero and same sign.
    if scale == 0 {
        if let Some(int_val) = unscaled.as_i128() {
            return scalar_order::int_float(int_val, f.to_bits()).into();
        }
    }

    let (_, mantissa, exp2) = decompose_finite_nonzero_f64(f);
    let coeff = unscaled.to_bigint();
    let mag_ord = compare_positive_decimal_dyadic(coeff.magnitude(), i64::from(scale), mantissa, exp2);
    if f_neg { mag_ord.reverse() } else { mag_ord }
}

/// Exact comparison of `coeff * 10^(-scale)` vs `mantissa * 2^exp2` (both strictly positive).
fn compare_positive_decimal_dyadic(coeff: &BigUint, scale: i64, mantissa: u64, exp2: i32) -> Ordering {
    // Quick base-10 order-of-magnitude check to avoid constructing huge powers of 10.
    // Finite f64 is in [2^-1074, 2^1024), so floor(log10(f)) is in [-324, 308].
    let dec_digits = decimal_digit_len(coeff) as i128;
    let dec_mag10 = dec_digits - 1 - i128::from(scale);
    if dec_mag10 > 309 {
        return Ordering::Greater;
    }
    if dec_mag10 < -325 {
        return Ordering::Less;
    }

    // Now |scale| is bounded by dec_digits + 325, so exact integer cross-multiplication is fast.
    // Compare: coeff * 10^(-scale)  vs  mantissa * 2^exp2.
    let mut lhs = coeff.clone();
    let mut rhs = BigUint::from(mantissa);

    if scale > 0 {
        rhs *= BigUint::from(10u8).pow(scale as u32);
    } else if scale < 0 {
        lhs *= BigUint::from(10u8).pow((-scale) as u32);
    }

    if exp2 > 0 {
        rhs <<= exp2 as usize;
    } else if exp2 < 0 {
        lhs <<= (-exp2) as usize;
    }

    lhs.cmp(&rhs)
}

// ---------------------------------------------------------------------------
// Canonical numeric hashing (guarantees a == b => hash(a) == hash(b))
// ---------------------------------------------------------------------------

const HASH_NUM_ZERO: u8 = 0;
const HASH_NUM_FINITE: u8 = 1;
const HASH_NUM_NEG_INF: u8 = 2;
const HASH_NUM_POS_INF: u8 = 3;
const HASH_NUM_NAN: u8 = 4;

fn hash_canonical_finite<H: Hasher>(negative: bool, mut mag: BigUint, mut exp10: i64, state: &mut H) {
    if mag.is_zero() {
        HASH_NUM_ZERO.hash(state);
        return;
    }
    // Strip trailing factors of 10 so every equal terminating decimal hashes identically.
    let ten = BigUint::from(10u8);
    loop {
        let rem = &mag % &ten;
        if !rem.is_zero() {
            break;
        }
        mag /= &ten;
        exp10 += 1;
    }
    HASH_NUM_FINITE.hash(state);
    negative.hash(state);
    exp10.hash(state);
    mag.to_bytes_be().hash(state);
}

fn hash_canonical_int<H: Hasher>(value: i128, state: &mut H) {
    if value == 0 {
        HASH_NUM_ZERO.hash(state);
        return;
    }
    let negative = value < 0;
    let mut mag = value.unsigned_abs();
    let mut exp10 = 0i64;
    while mag % 10 == 0 {
        mag /= 10;
        exp10 += 1;
    }
    HASH_NUM_FINITE.hash(state);
    negative.hash(state);
    exp10.hash(state);
    BigUint::from(mag).to_bytes_be().hash(state);
}

fn hash_canonical_decimal<H: Hasher>(unscaled: &DecimalCoeff<'_>, scale: i32, state: &mut H) {
    let bigint = unscaled.to_bigint();
    if bigint.is_zero() {
        HASH_NUM_ZERO.hash(state);
        return;
    }
    let negative = bigint.sign() == Sign::Minus;
    hash_canonical_finite(negative, bigint.magnitude().clone(), -i64::from(scale), state);
}

fn hash_canonical_float<H: Hasher>(value: TotalF64, state: &mut H) {
    let f = value.get();
    if f.is_nan() {
        HASH_NUM_NAN.hash(state);
        return;
    }
    if f.is_infinite() {
        if f.is_sign_positive() {
            HASH_NUM_POS_INF.hash(state);
        } else {
            HASH_NUM_NEG_INF.hash(state);
        }
        return;
    }
    if f == 0.0 {
        HASH_NUM_ZERO.hash(state);
        return;
    }
    let (neg, mantissa, exp2) = decompose_finite_nonzero_f64(f);
    if exp2 >= 0 {
        let mag = BigUint::from(mantissa) << (exp2 as usize);
        hash_canonical_finite(neg, mag, 0, state);
    } else {
        // mantissa is odd, so mantissa * 5^k is odd (never divisible by 10); already canonical!
        let k = (-exp2) as u32;
        let mag = BigUint::from(mantissa) * BigUint::from(5u8).pow(k);
        HASH_NUM_FINITE.hash(state);
        neg.hash(state);
        (-i64::from(k)).hash(state);
        mag.to_bytes_be().hash(state);
    }
}

// ---------------------------------------------------------------------------
// Temporal constructors (usable without the `arrow` feature)
// ---------------------------------------------------------------------------

impl<'a> OrderKey<'a> {
    /// Converts a calendar epoch day into an [`OrderKey`] under an explicit timezone.
    /// Under UTC this produces [`OrderKey::Day`]; elsewhere it is the reading of the day's midnight, placed at the
    /// first instant of the day.
    pub fn from_day(epoch_day: i64, zone: ZoneId) -> Result<Self> {
        if zone.fixed_offset() == Some(crate::zone::FixedOffset::UTC) {
            return Ok(Self::Day(epoch_day));
        }
        let date = CivilDate::from_epoch_day(epoch_day)?;
        let mut midnight = LocalTime::placed(CivilDateTime::midnight(date), zone)?;
        midnight.instant = midnight.skipped_at.unwrap_or(midnight.instant);
        Ok(Self::Local(midnight))
    }

    /// Converts a timestamp tick count into an [`OrderKey::Instant`] if it is `zoned`, and otherwise into an
    /// [`OrderKey::Local`] placed in `zone`.
    pub fn from_timestamp(value: i64, unit: TimeUnit, zoned: bool, zone: ZoneId) -> Result<Self> {
        let per_sec = unit.units_per_second();
        let secs = value.div_euclid(per_sec);
        let rem = value.rem_euclid(per_sec);
        let nanos = (rem * (1_000_000_000 / per_sec)) as u32;
        Ok(if zoned {
            Self::Instant(Instant::new(secs, nanos)?)
        } else {
            Self::Local(LocalTime::placed(CivilDateTime::from_epoch_second(secs, nanos)?, zone)?)
        })
    }

    /// Converts a time-of-day tick count into [`OrderKey::TimeNanos`].
    pub fn from_time(value: i64, unit: TimeUnit) -> Self {
        Self::TimeNanos(i128::from(value) * (1_000_000_000_i128 / i128::from(unit.units_per_second())))
    }

    /// Converts a duration tick count into [`OrderKey::DurationNanos`].
    pub fn from_duration(value: i64, unit: TimeUnit) -> Self {
        Self::DurationNanos(i128::from(value) * (1_000_000_000_i128 / i128::from(unit.units_per_second())))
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
pub use arrow_support::{compare_predicate_values, compare_sql_values, compare_values};

#[cfg(feature = "arrow")]
mod arrow_support {
    use super::*;
    use crate::calendar::MILLIS_PER_DAY;
    use crate::decimal_arrow::decimal_scale;
    use crate::error::Anomaly;
    use crate::extension::{EXTENSION_NAME_KEY, ExtensionType};
    use crate::value::Value;

    /// Compares two [`Value`]s using [`OrderKey`] under an explicit [`Direction`] and [`ZoneId`].
    /// Refuses incomparable interval pairs (different units, day-time intervals, or month-day-nano
    /// intervals with a non-zero month component) with typed anomalies.
    pub fn compare_values(
        left: &Value,
        right: &Value,
        direction: Direction,
        zone: ZoneId,
    ) -> Result<Ordering> {
        check_interval_comparability(left, right)?;
        let left_key = OrderKey::from_value(left, zone)?;
        let right_key = OrderKey::from_value(right, zone)?;
        Ok(direction.compare_key(&left_key, &right_key))
    }

    /// Compares the operands of an ordered predicate. Distinct byte-buffer types compare
    /// their signed bytes; operands of the same type use their ordinary value order.
    pub fn compare_predicate_values(left: &Value, right: &Value, zone: ZoneId) -> Result<Ordering> {
        check_interval_comparability(left, right)?;
        let left = OrderKey::from_value(left, zone)?;
        let right = OrderKey::from_value(right, zone)?;
        if left.family_rank() != right.family_rank() {
            if let (Some(left), Some(right)) = (left.byte_buffer(), right.byte_buffer()) {
                return Ok(left.iter().map(|&byte| byte as i8).cmp(right.iter().map(|&byte| byte as i8)));
            }
        }
        Ok(Direction::ASC_NULLS_LAST.compare_key(&left, &right))
    }

    /// Compares the present operands of SQL's `<`, `<=`, `>`, `>=` or BETWEEN ([`OrderKey::sql_cmp`]).
    pub fn compare_sql_values(left: &Value, right: &Value, zone: ZoneId) -> Result<Ordering> {
        check_interval_comparability(left, right)?;
        Ok(OrderKey::from_value(left, zone)?.sql_cmp(&OrderKey::from_value(right, zone)?))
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

    fn interval_unit_name(value: &Value) -> Option<&'static str> {
        match value {
            Value::IntervalYearMonth(_) => Some("year-month"),
            Value::IntervalDayTime { .. } => Some("day-time"),
            Value::IntervalMonthDayMicro { .. } => Some("month-day-micro"),
            Value::IntervalMonthDayNano { .. } => Some("month-day-nano"),
            _ => None,
        }
    }

    fn check_interval_comparability(left: &Value, right: &Value) -> Result<()> {
        let (Some(lu), Some(ru)) = (interval_unit_name(left), interval_unit_name(right)) else {
            return Ok(());
        };
        if lu != ru {
            return Err(Anomaly::from_code(crate::errors::INTERVAL_UNITS_DIFFER,
                "Cannot compare intervals with different units",
            )
            .with_context("x-unit", lu.into())
            .with_context("y-unit", ru.into()));
        }
        if matches!(left, Value::IntervalDayTime { .. }) {
            return Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH,
                "compare is not applicable to day-time intervals",
            ));
        }
        if let Value::IntervalMonthDayNano { months, .. }
        | Value::IntervalMonthDayMicro { months, .. } = left
        {
            if *months != 0 {
                return Err(Anomaly::from_code(crate::errors::INTERVAL_MONTHS_UNCOMPARABLE,
                    "Cannot compare month-day-micro/nano intervals when month component is non-zero.",
                ));
            }
        }
        if let Value::IntervalMonthDayNano { months, .. }
        | Value::IntervalMonthDayMicro { months, .. } = right
        {
            if *months != 0 {
                return Err(Anomaly::from_code(crate::errors::INTERVAL_MONTHS_UNCOMPARABLE,
                    "Cannot compare month-day-micro/nano intervals when month component is non-zero.",
                ));
            }
        }
        Ok(())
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
        /// Converts a [`Value`] into an [`OrderKey`] under an explicit timezone for temporals.
        pub fn from_value(value: &'a Value, zone: ZoneId) -> Result<Self> {
            Ok(match value {
                Value::Null | Value::Undefined => Self::Null,
                Value::Bool(b) => Self::Bool(*b),
                Value::I8(v) => Self::Int(i128::from(*v)),
                Value::I16(v) => Self::Int(i128::from(*v)),
                Value::I32(v) => Self::Int(i128::from(*v)),
                Value::I64(v) => Self::Int(i128::from(*v)),
                Value::U8(v) => Self::Int(i128::from(*v)),
                Value::U16(v) => Self::Int(i128::from(*v)),
                Value::U32(v) => Self::Int(i128::from(*v)),
                Value::U64(v) => Self::Int(i128::from(*v)),
                Value::F16(bits) => Self::Float(TotalF64::new(half::f16::from_bits(*bits).to_f64())),
                Value::F32(v) => Self::Float(TotalF64::new(f64::from(*v))),
                Value::F64(v) => Self::Float(TotalF64::new(*v)),
                Value::Decimal(d) => Self::Decimal {
                    unscaled: DecimalCoeff::Bytes(Cow::Borrowed(d.unscaled.as_slice())),
                    scale: d.scale,
                },
                Value::Date(_) | Value::DateDay(_) | Value::DateMilli(_) => {
                    let days = value
                        .date_days()
                        .ok_or_else(|| format_err("Date value has no epoch day"))?;
                    Self::from_day(days, zone)?
                }
                Value::Timestamp { value, unit, timezone } => {
                    Self::from_timestamp(*value, *unit, timezone.is_some(), zone)?
                }
                Value::Time { value, unit, .. } => Self::from_time(*value, *unit),
                Value::Duration { value, unit } => Self::from_duration(*value, *unit),
                Value::IntervalYearMonth(m) => Self::IntervalYearMonth(*m),
                Value::IntervalDayTime { days, milliseconds } => Self::IntervalDayTime {
                    days: *days,
                    millis: *milliseconds,
                },
                Value::IntervalMonthDayNano { months, days, nanoseconds }
                | Value::IntervalMonthDayMicro { months, days, nanoseconds } => {
                    if *months == 0 {
                        let total = i128::from(*days) * 86_400_000_000_000_i128
                            + i128::from(*nanoseconds);
                        Self::IntervalDayNanos(total)
                    } else {
                        Self::IntervalMonthDayNano {
                            months: *months,
                            days: *days,
                            nanos: *nanoseconds,
                        }
                    }
                }
                Value::Utf8(s) => Self::Text(Cow::Borrowed(s.as_str())),
                Value::Binary(b) | Value::FixedSizeBinary(b) => {
                    Self::Binary(Cow::Borrowed(b.as_slice()))
                }
                Value::Uuid(u) => Self::Uuid(*u),
                Value::Keyword(k) => Self::Keyword(Cow::Borrowed(k.as_str())),
                Value::Uri(u) => Self::Uri(Cow::Borrowed(u.as_str())),
                Value::Oid(o) => Self::Oid(*o),
                Value::RegClass(r) => Self::RegClass(*r),
                Value::RegProc(r) => Self::RegProc(*r),
                Value::TimestampTzRange { lower, upper } => Self::TimestampTzRange {
                    lower: *lower,
                    upper: *upper,
                },
                Value::List(_) | Value::FixedSizeList(_) => {
                    let view = value
                        .list_view()
                        .ok_or_else(|| format_err("List value has no view"))?;
                    let mut items = Vec::with_capacity(view.len());
                    for item in view.iter() {
                        items.push(OrderKey::from_value(item.as_ref(), zone)?.into_owned());
                    }
                    Self::List(items)
                }
                Value::Set(values) => {
                    let mut items = Vec::with_capacity(values.len());
                    for item in values {
                        items.push(Self::from_value(item, zone)?);
                    }
                    items.sort();
                    Self::Set(items)
                }
                Value::Map { entries, .. } => {
                    let mut pairs = Vec::with_capacity(entries.len());
                    for (k, v) in entries {
                        pairs.push((Self::from_value(k, zone)?, Self::from_value(v, zone)?));
                    }
                    pairs.sort();
                    Self::Map(pairs)
                }
                Value::Struct(fields) => {
                    let mut sorted = Vec::with_capacity(fields.len());
                    for (name, field_value) in fields.sorted() {
                        sorted.push((
                            Cow::Borrowed(name.as_str()),
                            Self::from_value(field_value, zone)?,
                        ));
                    }
                    Self::Struct(sorted)
                }
            })
        }

        /// Converts one Arrow cell into an [`OrderKey`] under an explicit timezone for temporals.
        pub fn from_arrow(field: &'a Field, array: &'a dyn Array, row: usize, zone: ZoneId) -> Result<Self> {
            if row >= array.len() {
                return Err(format_err("Row index exceeds Arrow array length"));
            }
            if let DataType::Union(fields, mode) = array.data_type() {
                let union = downcast::<UnionArray>(array)?;
                let type_id = union.type_id(row);
                let child_field = fields
                    .iter()
                    .find_map(|(tag, child)| (tag == type_id).then_some(child))
                    .ok_or_else(|| format_err("Union array references an unknown type id"))?;
                let child_row = match mode {
                    UnionMode::Dense => union.value_offset(row),
                    UnionMode::Sparse => row,
                };
                return Self::from_arrow(child_field.as_ref(), union.child(type_id).as_ref(), child_row, zone);
            }
            if let DataType::RunEndEncoded(ends, values) = array.data_type() {
                return match ends.data_type() {
                    DataType::Int16 => {
                        let runs = downcast::<RunArray<Int16Type>>(array)?;
                        Self::from_arrow(values.as_ref(), runs.values().as_ref(), runs.get_physical_index(row), zone)
                    }
                    DataType::Int32 => {
                        let runs = downcast::<RunArray<Int32Type>>(array)?;
                        Self::from_arrow(values.as_ref(), runs.values().as_ref(), runs.get_physical_index(row), zone)
                    }
                    DataType::Int64 => {
                        let runs = downcast::<RunArray<Int64Type>>(array)?;
                        Self::from_arrow(values.as_ref(), runs.values().as_ref(), runs.get_physical_index(row), zone)
                    }
                    _ => Err(format_err("Unsupported run-end index type")),
                };
            }
            if let DataType::Dictionary(key_type, value_type) = array.data_type() {
                if array.is_null(row) {
                    return Ok(Self::Null);
                }
                let value_field = Field::new(field.name(), value_type.as_ref().clone(), field.is_nullable())
                    .with_metadata(field.metadata().clone());
                let key = match key_type.as_ref() {
                    DataType::Int8 => dictionary_value::<Int8Type>(array, row)?,
                    DataType::Int16 => dictionary_value::<Int16Type>(array, row)?,
                    DataType::Int32 => dictionary_value::<Int32Type>(array, row)?,
                    DataType::Int64 => dictionary_value::<Int64Type>(array, row)?,
                    DataType::UInt8 => dictionary_value::<UInt8Type>(array, row)?,
                    DataType::UInt16 => dictionary_value::<UInt16Type>(array, row)?,
                    DataType::UInt32 => dictionary_value::<UInt32Type>(array, row)?,
                    DataType::UInt64 => dictionary_value::<UInt64Type>(array, row)?,
                    _ => return Err(format_err("Unsupported dictionary key type")),
                };
                return Ok(OrderKey::from_arrow(&value_field, key.0, key.1, zone)?.into_owned());
            }

            if array.is_null(row) || array.data_type() == &DataType::Null {
                return Ok(Self::Null);
            }

            if let Some(ext_name) = field.metadata().get(EXTENSION_NAME_KEY) {
                match ExtensionType::from_name(ext_name) {
                    Some(ExtensionType::Uuid) => {
                        let bytes = downcast::<FixedSizeBinaryArray>(array)?.value(row);
                        let uuid: [u8; 16] = bytes
                            .try_into()
                            .map_err(|_| format_err("UUID extension column must have width 16"))?;
                        return Ok(Self::Uuid(uuid));
                    }
                    Some(ExtensionType::Keyword) => {
                        return Ok(Self::Keyword(Cow::Borrowed(downcast::<StringArray>(array)?.value(row))));
                    }
                    Some(ExtensionType::Uri) => {
                        return Ok(Self::Uri(Cow::Borrowed(downcast::<StringArray>(array)?.value(row))));
                    }
                    Some(ExtensionType::Oid) => {
                        return Ok(Self::Oid(downcast::<Int32Array>(array)?.value(row)));
                    }
                    Some(ExtensionType::RegClass) => {
                        return Ok(Self::RegClass(downcast::<Int32Array>(array)?.value(row)));
                    }
                    Some(ExtensionType::RegProc) => {
                        return Ok(Self::RegProc(downcast::<Int32Array>(array)?.value(row)));
                    }
                    Some(ExtensionType::TimestampTzRange) => {
                        let fixed = downcast::<FixedSizeListArray>(array)?;
                        let values = fixed.value(row);
                        let ts = downcast::<TimestampMicrosecondArray>(values.as_ref())?;
                        if ts.len() != 2 {
                            return Err(format_err("TimestampTzRange must hold two timestamps"));
                        }
                        return Ok(Self::TimestampTzRange {
                            lower: ts.value(0),
                            upper: ts.value(1),
                        });
                    }
                    Some(ExtensionType::Set) => {
                        let list = downcast::<ListArray>(array)?;
                        let values = list.value(row);
                        let DataType::List(child_field) = field.data_type() else {
                            return Err(format_err("Set extension must wrap a List field"));
                        };
                        let mut items = Vec::with_capacity(values.len());
                        for idx in 0..values.len() {
                            items.push(
                                OrderKey::from_arrow(child_field.as_ref(), values.as_ref(), idx, zone)?
                                    .into_owned(),
                            );
                        }
                        items.sort();
                        return Ok(Self::Set(items));
                    }
                    Some(ExtensionType::Interval) => {}
                    None => {
                        return Err(Anomaly::from_code(crate::errors::UNKNOWN_ARROW_EXTENSION,
                            format!("Unknown Arrow extension {ext_name}"),
                        ));
                    }
                }
            }

            Ok(match array.data_type() {
                DataType::Boolean => Self::Bool(downcast::<BooleanArray>(array)?.value(row)),
                DataType::Int8 => Self::Int(i128::from(downcast::<Int8Array>(array)?.value(row))),
                DataType::Int16 => Self::Int(i128::from(downcast::<Int16Array>(array)?.value(row))),
                DataType::Int32 => Self::Int(i128::from(downcast::<Int32Array>(array)?.value(row))),
                DataType::Int64 => Self::Int(i128::from(downcast::<Int64Array>(array)?.value(row))),
                DataType::UInt8 => Self::Int(i128::from(downcast::<UInt8Array>(array)?.value(row))),
                DataType::UInt16 => Self::Int(i128::from(downcast::<UInt16Array>(array)?.value(row))),
                DataType::UInt32 => Self::Int(i128::from(downcast::<UInt32Array>(array)?.value(row))),
                DataType::UInt64 => Self::Int(i128::from(downcast::<UInt64Array>(array)?.value(row))),
                DataType::Float16 => {
                    Self::Float(TotalF64::new(downcast::<Float16Array>(array)?.value(row).to_f64()))
                }
                DataType::Float32 => {
                    Self::Float(TotalF64::new(f64::from(downcast::<Float32Array>(array)?.value(row))))
                }
                DataType::Float64 => {
                    Self::Float(TotalF64::new(downcast::<Float64Array>(array)?.value(row)))
                }
                DataType::Decimal32(_, s) => {
                    let scale = decimal_scale(field)?.unwrap_or(i32::from(*s));
                    Self::Decimal {
                        unscaled: DecimalCoeff::I128(i128::from(downcast::<Decimal32Array>(array)?.value(row))),
                        scale,
                    }
                }
                DataType::Decimal64(_, s) => {
                    let scale = decimal_scale(field)?.unwrap_or(i32::from(*s));
                    Self::Decimal {
                        unscaled: DecimalCoeff::I128(i128::from(downcast::<Decimal64Array>(array)?.value(row))),
                        scale,
                    }
                }
                DataType::Decimal128(_, s) => {
                    let scale = decimal_scale(field)?.unwrap_or(i32::from(*s));
                    Self::Decimal {
                        unscaled: DecimalCoeff::I128(downcast::<Decimal128Array>(array)?.value(row)),
                        scale,
                    }
                }
                DataType::Decimal256(_, s) => {
                    let scale = decimal_scale(field)?.unwrap_or(i32::from(*s));
                    let bytes = downcast::<Decimal256Array>(array)?.value(row).to_be_bytes();
                    Self::Decimal {
                        unscaled: DecimalCoeff::Bytes(Cow::Owned(bytes.to_vec())),
                        scale,
                    }
                }
                DataType::Date32 => {
                    Self::from_day(i64::from(downcast::<Date32Array>(array)?.value(row)), zone)?
                }
                DataType::Date64 => {
                    let millis = downcast::<Date64Array>(array)?.value(row);
                    Self::from_day(millis.div_euclid(MILLIS_PER_DAY), zone)?
                }
                DataType::Timestamp(unit, tz) => {
                    let ticks = match unit {
                        ArrowTimeUnit::Second => downcast::<TimestampSecondArray>(array)?.value(row),
                        ArrowTimeUnit::Millisecond => downcast::<TimestampMillisecondArray>(array)?.value(row),
                        ArrowTimeUnit::Microsecond => downcast::<TimestampMicrosecondArray>(array)?.value(row),
                        ArrowTimeUnit::Nanosecond => downcast::<TimestampNanosecondArray>(array)?.value(row),
                    };
                    Self::from_timestamp(ticks, arrow_unit(*unit), tz.is_some(), zone)?
                }
                DataType::Time32(unit) => {
                    let ticks = match unit {
                        ArrowTimeUnit::Second => i64::from(downcast::<Time32SecondArray>(array)?.value(row)),
                        ArrowTimeUnit::Millisecond => i64::from(downcast::<Time32MillisecondArray>(array)?.value(row)),
                        _ => return Err(format_err("Invalid Time32 unit")),
                    };
                    Self::from_time(ticks, arrow_unit(*unit))
                }
                DataType::Time64(unit) => {
                    let ticks = match unit {
                        ArrowTimeUnit::Microsecond => downcast::<Time64MicrosecondArray>(array)?.value(row),
                        ArrowTimeUnit::Nanosecond => downcast::<Time64NanosecondArray>(array)?.value(row),
                        _ => return Err(format_err("Invalid Time64 unit")),
                    };
                    Self::from_time(ticks, arrow_unit(*unit))
                }
                DataType::Duration(unit) => {
                    let ticks = match unit {
                        ArrowTimeUnit::Second => downcast::<DurationSecondArray>(array)?.value(row),
                        ArrowTimeUnit::Millisecond => downcast::<DurationMillisecondArray>(array)?.value(row),
                        ArrowTimeUnit::Microsecond => downcast::<DurationMicrosecondArray>(array)?.value(row),
                        ArrowTimeUnit::Nanosecond => downcast::<DurationNanosecondArray>(array)?.value(row),
                    };
                    Self::from_duration(ticks, arrow_unit(*unit))
                }
                DataType::Interval(ArrowIntervalUnit::YearMonth) => {
                    Self::IntervalYearMonth(downcast::<IntervalYearMonthArray>(array)?.value(row))
                }
                DataType::Interval(ArrowIntervalUnit::DayTime) => {
                    let v = downcast::<IntervalDayTimeArray>(array)?.value(row);
                    Self::IntervalDayTime {
                        days: v.days,
                        millis: v.milliseconds,
                    }
                }
                DataType::Interval(ArrowIntervalUnit::MonthDayNano) => {
                    let v = downcast::<IntervalMonthDayNanoArray>(array)?.value(row);
                    if v.months == 0 {
                        let total = i128::from(v.days) * 86_400_000_000_000_i128
                            + i128::from(v.nanoseconds);
                        Self::IntervalDayNanos(total)
                    } else {
                        Self::IntervalMonthDayNano {
                            months: v.months,
                            days: v.days,
                            nanos: v.nanoseconds,
                        }
                    }
                }
                DataType::Utf8 => Self::Text(Cow::Borrowed(downcast::<StringArray>(array)?.value(row))),
                DataType::LargeUtf8 => {
                    Self::Text(Cow::Borrowed(downcast::<LargeStringArray>(array)?.value(row)))
                }
                DataType::Binary => {
                    Self::Binary(Cow::Borrowed(downcast::<BinaryArray>(array)?.value(row)))
                }
                DataType::LargeBinary => {
                    Self::Binary(Cow::Borrowed(downcast::<LargeBinaryArray>(array)?.value(row)))
                }
                DataType::FixedSizeBinary(_) => {
                    Self::Binary(Cow::Borrowed(downcast::<FixedSizeBinaryArray>(array)?.value(row)))
                }
                DataType::List(child_field) => {
                    let list = downcast::<ListArray>(array)?;
                    let values = list.value(row);
                    let mut items = Vec::with_capacity(values.len());
                    for idx in 0..values.len() {
                        items.push(
                            OrderKey::from_arrow(child_field.as_ref(), values.as_ref(), idx, zone)?
                                .into_owned(),
                        );
                    }
                    Self::List(items)
                }
                DataType::FixedSizeList(child_field, _) => {
                    let list = downcast::<FixedSizeListArray>(array)?;
                    let values = list.value(row);
                    let mut items = Vec::with_capacity(values.len());
                    for idx in 0..values.len() {
                        items.push(
                            OrderKey::from_arrow(child_field.as_ref(), values.as_ref(), idx, zone)?
                                .into_owned(),
                        );
                    }
                    Self::List(items)
                }
                DataType::Struct(child_fields) => {
                    let strukt = downcast::<StructArray>(array)?;
                    let mut entries = Vec::with_capacity(child_fields.len());
                    for (idx, child_field) in child_fields.iter().enumerate() {
                        let key = Self::from_arrow(
                            child_field.as_ref(),
                            strukt.column(idx).as_ref(),
                            row,
                            zone,
                        )?;
                        entries.push((Cow::Borrowed(child_field.name().as_str()), key));
                    }
                    entries.sort_by(|(a, _), (b, _)| a.cmp(b));
                    Self::Struct(entries)
                }
                DataType::Map(entries_field, _) => {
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
                        let k = OrderKey::from_arrow(
                            key_field.as_ref(),
                            entries.column(0).as_ref(),
                            idx,
                            zone,
                        )?
                        .into_owned();
                        let v = OrderKey::from_arrow(
                            value_field.as_ref(),
                            entries.column(1).as_ref(),
                            idx,
                            zone,
                        )?
                        .into_owned();
                        pairs.push((k, v));
                    }
                    pairs.sort();
                    Self::Map(pairs)
                }
                other => return Err(format_err(format!("Unsupported Arrow type for OrderKey: {other}"))),
            })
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
    use std::collections::hash_map::DefaultHasher;

    fn hash_of<T: Hash>(value: &T) -> u64 {
        let mut hasher = DefaultHasher::new();
        value.hash(&mut hasher);
        hasher.finish()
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
                let order = a.sql_cmp(b);
                assert_eq!(order, b.sql_cmp(a).reverse(), "{a:?} {b:?}");
                assert_eq!(a.sql_eq(b), Some(order.is_eq()), "{a:?} {b:?}");
                for c in &keys {
                    if order.is_le() && b.sql_cmp(c).is_le() {
                        assert_eq!(a.sql_cmp(c), order.then(b.sql_cmp(c)), "{a:?} {b:?} {c:?}");
                    }
                }
            }
        }
        let nan = OrderKey::Float(TotalF64::new(f64::NAN));
        assert!(nan.sql_cmp(&nan).is_eq() && nan.sql_cmp(&OrderKey::Float(TotalF64::new(f64::INFINITY))).is_gt());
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
        assert_eq!(hash_of(&neg_half_dec), hash_of(&neg_half_f64));

        for z in [&neg_zero, &zero_int, &zero_dec, &pos_zero] {
            assert_eq!(z, &zero_int);
            assert_eq!(hash_of(z), hash_of(&zero_int));
        }

        assert_eq!(exact_53, exact_53_f64);
        assert_eq!(hash_of(&exact_53), hash_of(&exact_53_f64));
        assert!(exact_53_f64 < exact_53_plus_1);
        assert!(tenth_dec < tenth_f64);
        assert!(max_i64 < max_u64);
        assert_eq!(nan_a, nan_b);
        assert_eq!(hash_of(&nan_a), hash_of(&nan_b));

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
                assert_eq!(ordered[i].cmp(&ordered[j]), Ordering::Less, "index {i} vs {j}");
                assert_eq!(ordered[j].cmp(&ordered[i]), Ordering::Greater, "index {j} vs {i}");
            }
        }
    }

    #[test]
    fn extreme_scale_decimals_compare_without_huge_powers() {
        let tiny = dec(1, i32::MAX);
        let small = dec(1, 100_000);
        let huge = dec(1, i32::MIN + 1);
        assert!(tiny < small);
        assert!(small < huge);
        assert!(tiny < OrderKey::Float(TotalF64::new(f64::MIN_POSITIVE)));
        assert!(huge > OrderKey::Float(TotalF64::new(f64::MAX)));
    }

    #[test]
    fn temporal_day_and_instant_share_a_consistent_order_and_hash() {
        let day = OrderKey::Day(0);
        let epoch = OrderKey::Instant(Instant::new(0, 0).unwrap());
        let after = OrderKey::Instant(Instant::new(0, 1).unwrap());
        assert_eq!(day, epoch);
        assert_eq!(hash_of(&day), hash_of(&epoch));
        assert!(day < after);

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
        assert_eq!(skipped.cmp(&shown), Ordering::Less);
        assert_eq!(skipped.sql_eq(&instant), Some(false));
        assert_eq!(skipped.cmp(&instant), Ordering::Less);
        assert_eq!(instant.sql_eq(&shown), Some(true));
        // 02:45 resolves after 03:15 does, and still sorts and compares as the earlier reading.
        let (skipped, shown) = (at(1_772_937_900, false), at(1_772_939_700, false));
        assert_eq!(skipped.cmp(&shown), Ordering::Less);
        assert_eq!(skipped.cmp(&instant), Ordering::Less);
        assert_eq!(shown.cmp(&instant), Ordering::Less);

        // Samoa skipped 2011-12-30.
        let apia = ZoneId::parse("Pacific/Apia").unwrap();
        let day = |day| OrderKey::from_day(day, apia).unwrap();
        assert_eq!(day(15_338).cmp(&day(15_339)), Ordering::Less);
        assert_eq!(day(15_338).sql_eq(&day(15_339)), Some(false));
        for zone in [apia, new_york, ZoneId::utc()] {
            for bound in 15_336..15_342 {
                for stored in 15_336..15_342 {
                    assert_eq!(OrderKey::Day(bound).cmp(&OrderKey::from_day(stored, zone).unwrap()), bound.cmp(&stored));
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
            keys.sort();
            for (index, left) in keys.iter().enumerate() {
                for right in &keys[index..] {
                    assert!(left <= right && right >= left, "{left:?} {right:?}");
                    assert_eq!(left == right, left.time_place() == right.time_place(), "{left:?} {right:?}");
                    if left == right { assert_eq!(hash_of(left), hash_of(right), "{left:?} {right:?}"); }
                    assert_eq!(left.sql_eq(right), Some(left == right), "{left:?} {right:?}");
                }
            }
        }
    }

    #[test]
    fn total_order_and_order_bound_respect_direction_and_iid_tie_break() {
        let iid_lo = Iid([0; 16]);
        let iid_hi = Iid([1; 16]);

        let asc = TotalOrder::new(Direction::ASC_NULLS_LAST);
        assert_eq!(
            asc.compare_row(&RowOrderKey::new(OrderKey::Int(1), iid_lo), &RowOrderKey::new(OrderKey::Int(1), iid_hi)),
            Ordering::Less
        );
        assert_eq!(
            asc.compare_key(&OrderKey::Null, &OrderKey::Int(1)),
            Ordering::Greater
        );

        let desc = TotalOrder::new(Direction::DESC_NULLS_FIRST);
        assert_eq!(
            desc.compare_key(&OrderKey::Null, &OrderKey::Int(1)),
            Ordering::Less
        );
        assert_eq!(
            desc.compare_row(&RowOrderKey::new(OrderKey::Int(1), iid_lo), &RowOrderKey::new(OrderKey::Int(1), iid_hi)),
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
            assert!(number < nan);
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
        assert!(i64_key < u64_key);

        let decimal = Value::Decimal(DecimalValue::new(100_i128.to_be_bytes().to_vec(), 38, 2, 128).unwrap());
        let dec_key = OrderKey::from_value(&decimal, ZoneId::utc()).unwrap();
        assert_eq!(dec_key, OrderKey::Int(1));
    }
}
