//! IDENTITY of values: two values are the same only where no expression can tell them apart.
//!
//! [`Held`] is what one value is without its members: its kind, its numbers bit for bit and its bytes. A list, a set, a
//! map and a record hold the number of their members, and the members follow, so the heads of a value in this order are
//! that value and no other. Both readers of identity go through the same parts of a head: [`same`] compares them, and
//! [`Identity`] writes them. So two heads are the same exactly where their bytes are, and whatever follows a head, its end
//! is known (`a_head_ends`, `heads_bind`).
//!
//! This is no equality of SQL: there 0.0 equals -0.0, and a timestamp equals the same instant in another unit. Whoever
//! asks which rows a client has seen, or whether one literal may stand for another, asks here.

#![allow(unexpected_cfgs)]

use crate::{canonical::is_encoding, framing::Framing, index_key::signed_order, logical::TimeUnit};
#[cfg(verus_keep_ghost)]
use crate::{big_endian, framing::{count_layout, framed_ends, framed_layout, word}, index_key::{signed_spec, signed_words}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One value without its members. A float is its bits, and a text its bytes.
#[derive(Clone, Copy)]
pub enum Held<'a> {
    Undefined,
    Null,
    Bool(bool),
    Signed { bits: u8, value: i64 },
    Unsigned { bits: u8, value: u64 },
    Float { bits: u8, word: u64 },
    Utf8(&'a [u8]),
    Keyword(&'a [u8]),
    Uri(&'a [u8]),
    Binary(&'a [u8]),
    FixedSizeBinary(&'a [u8]),
    Uuid(&'a [u8]),
    Decimal { coefficient: &'a [u8], precision: i32, scale: i32, bits: u16 },
    /// A calendar date before its admission, of days or of milliseconds.
    Date { day: i64, millis: bool },
    DateDay(i32),
    DateMilli(i64),
    Time { value: i64, unit: TimeUnit, bits: u8 },
    Timestamp { value: i64, unit: TimeUnit, zone: Option<&'a [u8]> },
    Duration { value: i64, unit: TimeUnit },
    IntervalYearMonth(i32),
    IntervalDayTime { days: i32, millis: i32 },
    IntervalMonthDayNano { months: i32, days: i32, nanos: i64 },
    IntervalMonthDayMicro { months: i32, days: i32, nanos: i64 },
    Oid(i32),
    RegClass(i32),
    RegProc(i32),
    TimestampTzRange { lower: i64, upper: i64 },
    List(u64),
    FixedSizeList(u64),
    Set(u64),
    Map { sorted: bool, entries: u64 },
    Struct(u64),
}

/// What tells one head from another.
#[derive(Clone, Copy)]
struct Parts<'a> {
    tag: u8,
    first: u64,
    second: u64,
    third: u64,
    content: Option<&'a [u8]>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A head with its bytes as a sequence: the value that a head is.
pub enum Shown {
    Undefined,
    Null,
    Bool(bool),
    Signed(u8, i64),
    Unsigned(u8, u64),
    Float(u8, u64),
    Utf8(Seq<u8>),
    Keyword(Seq<u8>),
    Uri(Seq<u8>),
    Binary(Seq<u8>),
    FixedSizeBinary(Seq<u8>),
    Uuid(Seq<u8>),
    Decimal(Seq<u8>, i32, i32, u16),
    Date(i64, bool),
    DateDay(i32),
    DateMilli(i64),
    Time(i64, TimeUnit, u8),
    Timestamp(i64, TimeUnit, Option<Seq<u8>>),
    Duration(i64, TimeUnit),
    IntervalYearMonth(i32),
    IntervalDayTime(i32, i32),
    IntervalMonthDayNano(i32, i32, i64),
    IntervalMonthDayMicro(i32, i32, i64),
    Oid(i32),
    RegClass(i32),
    RegProc(i32),
    TimestampTzRange(i64, i64),
    List(u64),
    FixedSizeList(u64),
    Set(u64),
    Map(bool, u64),
    Struct(u64),
}

pub open spec fn shown(held: Held<'_>) -> Shown {
    match held {
        Held::Undefined => Shown::Undefined,
        Held::Null => Shown::Null,
        Held::Bool(flag) => Shown::Bool(flag),
        Held::Signed { bits, value } => Shown::Signed(bits, value),
        Held::Unsigned { bits, value } => Shown::Unsigned(bits, value),
        Held::Float { bits, word } => Shown::Float(bits, word),
        Held::Utf8(text) => Shown::Utf8(text@),
        Held::Keyword(text) => Shown::Keyword(text@),
        Held::Uri(text) => Shown::Uri(text@),
        Held::Binary(bytes) => Shown::Binary(bytes@),
        Held::FixedSizeBinary(bytes) => Shown::FixedSizeBinary(bytes@),
        Held::Uuid(bytes) => Shown::Uuid(bytes@),
        Held::Decimal { coefficient, precision, scale, bits } => Shown::Decimal(coefficient@, precision, scale, bits),
        Held::Date { day, millis } => Shown::Date(day, millis),
        Held::DateDay(day) => Shown::DateDay(day),
        Held::DateMilli(millis) => Shown::DateMilli(millis),
        Held::Time { value, unit, bits } => Shown::Time(value, unit, bits),
        Held::Timestamp { value, unit, zone } => Shown::Timestamp(value, unit, match zone {
            Some(name) => Some(name@),
            None => None,
        }),
        Held::Duration { value, unit } => Shown::Duration(value, unit),
        Held::IntervalYearMonth(months) => Shown::IntervalYearMonth(months),
        Held::IntervalDayTime { days, millis } => Shown::IntervalDayTime(days, millis),
        Held::IntervalMonthDayNano { months, days, nanos } => Shown::IntervalMonthDayNano(months, days, nanos),
        Held::IntervalMonthDayMicro { months, days, nanos } => Shown::IntervalMonthDayMicro(months, days, nanos),
        Held::Oid(id) => Shown::Oid(id),
        Held::RegClass(id) => Shown::RegClass(id),
        Held::RegProc(id) => Shown::RegProc(id),
        Held::TimestampTzRange { lower, upper } => Shown::TimestampTzRange(lower, upper),
        Held::List(length) => Shown::List(length),
        Held::FixedSizeList(length) => Shown::FixedSizeList(length),
        Held::Set(length) => Shown::Set(length),
        Held::Map { sorted, entries } => Shown::Map(sorted, entries),
        Held::Struct(length) => Shown::Struct(length),
    }
}

pub open spec fn tag_of(head: Shown) -> u8 {
    match head {
        Shown::Undefined => 0,
        Shown::Null => 1,
        Shown::Bool(_) => 2,
        Shown::Signed(_, _) => 3,
        Shown::Unsigned(_, _) => 4,
        Shown::Float(_, _) => 5,
        Shown::Utf8(_) => 6,
        Shown::Keyword(_) => 7,
        Shown::Uri(_) => 8,
        Shown::Binary(_) => 9,
        Shown::FixedSizeBinary(_) => 10,
        Shown::Uuid(_) => 11,
        Shown::Decimal(_, _, _, _) => 12,
        Shown::Date(_, _) => 13,
        Shown::DateDay(_) => 14,
        Shown::DateMilli(_) => 15,
        Shown::Time(_, _, _) => 16,
        Shown::Timestamp(_, _, _) => 17,
        Shown::Duration(_, _) => 18,
        Shown::IntervalYearMonth(_) => 19,
        Shown::IntervalDayTime(_, _) => 20,
        Shown::IntervalMonthDayNano(_, _, _) => 21,
        Shown::IntervalMonthDayMicro(_, _, _) => 22,
        Shown::Oid(_) => 23,
        Shown::RegClass(_) => 24,
        Shown::RegProc(_) => 25,
        Shown::TimestampTzRange(_, _) => 26,
        Shown::List(_) => 27,
        Shown::FixedSizeList(_) => 28,
        Shown::Set(_) => 29,
        Shown::Map(_, _) => 30,
        Shown::Struct(_) => 31,
    }
}

pub open spec fn flag_word(flag: bool) -> u64 { if flag { 1 } else { 0 } }

pub open spec fn unit_word(unit: TimeUnit) -> u64 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 1,
        TimeUnit::Microsecond => 2,
        TimeUnit::Nanosecond => 3,
    }
}

/// The numbers of a head, each in a place of its own. A place that a kind does not use holds 0.
pub open spec fn words_of(head: Shown) -> (u64, u64, u64) {
    match head {
        Shown::Bool(flag) => (flag_word(flag), 0, 0),
        Shown::Signed(bits, value) => (signed_spec(value), bits as u64, 0),
        Shown::Unsigned(bits, value) => (value, bits as u64, 0),
        Shown::Float(bits, float) => (float, bits as u64, 0),
        Shown::Decimal(_, precision, scale, bits) => (signed_spec(precision as i64), signed_spec(scale as i64), bits as u64),
        Shown::Date(day, millis) => (signed_spec(day), flag_word(millis), 0),
        Shown::DateDay(day) => (signed_spec(day as i64), 0, 0),
        Shown::DateMilli(millis) => (signed_spec(millis), 0, 0),
        Shown::Time(value, unit, bits) => (signed_spec(value), unit_word(unit), bits as u64),
        Shown::Timestamp(value, unit, zone) => (signed_spec(value), unit_word(unit), flag_word(zone is Some)),
        Shown::Duration(value, unit) => (signed_spec(value), unit_word(unit), 0),
        Shown::IntervalYearMonth(months) => (signed_spec(months as i64), 0, 0),
        Shown::IntervalDayTime(days, millis) => (signed_spec(days as i64), signed_spec(millis as i64), 0),
        Shown::IntervalMonthDayNano(months, days, nanos) =>
            (signed_spec(months as i64), signed_spec(days as i64), signed_spec(nanos)),
        Shown::IntervalMonthDayMicro(months, days, nanos) =>
            (signed_spec(months as i64), signed_spec(days as i64), signed_spec(nanos)),
        Shown::Oid(id) => (signed_spec(id as i64), 0, 0),
        Shown::RegClass(id) => (signed_spec(id as i64), 0, 0),
        Shown::RegProc(id) => (signed_spec(id as i64), 0, 0),
        Shown::TimestampTzRange(lower, upper) => (signed_spec(lower), signed_spec(upper), 0),
        Shown::List(length) => (length, 0, 0),
        Shown::FixedSizeList(length) => (length, 0, 0),
        Shown::Set(length) => (length, 0, 0),
        Shown::Map(sorted, entries) => (entries, flag_word(sorted), 0),
        Shown::Struct(length) => (length, 0, 0),
        _ => (0, 0, 0),
    }
}

/// The bytes of a head, and none for a kind that has no bytes.
pub open spec fn content_of(head: Shown) -> Seq<u8> {
    match head {
        Shown::Utf8(bytes) => bytes,
        Shown::Keyword(bytes) => bytes,
        Shown::Uri(bytes) => bytes,
        Shown::Binary(bytes) => bytes,
        Shown::FixedSizeBinary(bytes) => bytes,
        Shown::Uuid(bytes) => bytes,
        Shown::Decimal(coefficient, _, _, _) => coefficient,
        Shown::Timestamp(_, _, Some(name)) => name,
        _ => Seq::empty(),
    }
}

/// The bytes that identify a head.
pub open spec fn code(head: Shown) -> Seq<u8> {
    seq![tag_of(head)] + word(words_of(head).0) + word(words_of(head).1) + word(words_of(head).2)
        + framed_layout(content_of(head))
}

/// The bytes of heads one after the other: of a value with its members, and of a row.
pub open spec fn codes(heads: Seq<Shown>) -> Seq<u8>
    decreases heads.len(),
{
    if heads.len() == 0 { Seq::empty() } else { code(heads[0]) + codes(heads.drop_first()) }
}

pub open spec fn fits(head: Shown) -> bool { content_of(head).len() <= u64::MAX }

spec fn content_view(content: Option<&[u8]>) -> Seq<u8> {
    match content {
        Some(bytes) => bytes@,
        None => Seq::empty(),
    }
}

spec fn splits(parts: Parts<'_>, head: Shown) -> bool {
    &&& parts.tag == tag_of(head)
    &&& (parts.first, parts.second, parts.third) == words_of(head)
    &&& content_view(parts.content) == content_of(head)
}

// LAW: the parts of a head are of that head alone.
pub proof fn parts_bind(a: Shown, b: Shown)
    requires tag_of(a) == tag_of(b), words_of(a) == words_of(b), content_of(a) == content_of(b),
    ensures a == b,
{
    match (a, b) {
        (Shown::Signed(_, x), Shown::Signed(_, y)) => { signed_words(x, y); }
        (Shown::Decimal(_, p, s, _), Shown::Decimal(_, q, t, _)) => {
            signed_words(p as i64, q as i64);
            signed_words(s as i64, t as i64);
        }
        (Shown::Date(x, _), Shown::Date(y, _)) => { signed_words(x, y); }
        (Shown::DateDay(x), Shown::DateDay(y)) => { signed_words(x as i64, y as i64); }
        (Shown::DateMilli(x), Shown::DateMilli(y)) => { signed_words(x, y); }
        (Shown::Time(x, _, _), Shown::Time(y, _, _)) => { signed_words(x, y); }
        (Shown::Timestamp(x, _, _), Shown::Timestamp(y, _, _)) => { signed_words(x, y); }
        (Shown::Duration(x, _), Shown::Duration(y, _)) => { signed_words(x, y); }
        (Shown::IntervalYearMonth(x), Shown::IntervalYearMonth(y)) => { signed_words(x as i64, y as i64); }
        (Shown::IntervalDayTime(x, m), Shown::IntervalDayTime(y, n)) => {
            signed_words(x as i64, y as i64);
            signed_words(m as i64, n as i64);
        }
        (Shown::IntervalMonthDayNano(x, d, m), Shown::IntervalMonthDayNano(y, e, n)) => {
            signed_words(x as i64, y as i64);
            signed_words(d as i64, e as i64);
            signed_words(m, n);
        }
        (Shown::IntervalMonthDayMicro(x, d, m), Shown::IntervalMonthDayMicro(y, e, n)) => {
            signed_words(x as i64, y as i64);
            signed_words(d as i64, e as i64);
            signed_words(m, n);
        }
        (Shown::Oid(x), Shown::Oid(y)) => { signed_words(x as i64, y as i64); }
        (Shown::RegClass(x), Shown::RegClass(y)) => { signed_words(x as i64, y as i64); }
        (Shown::RegProc(x), Shown::RegProc(y)) => { signed_words(x as i64, y as i64); }
        (Shown::TimestampTzRange(x, m), Shown::TimestampTzRange(y, n)) => {
            signed_words(x, y);
            signed_words(m, n);
        }
        _ => {}
    }
}

// LAW: whatever follows a head, its bytes name it and no other, and where it ends is known.
pub proof fn a_head_ends(a: Shown, b: Shown, x: Seq<u8>, y: Seq<u8>)
    requires fits(a), fits(b), code(a) + x == code(b) + y,
    ensures a == b, x == y,
{
    let (la, lb) = (framed_layout(content_of(a)) + x, framed_layout(content_of(b)) + y);
    let (ca, cb) = (word(words_of(a).2) + la, word(words_of(b).2) + lb);
    let (sa, sb) = (word(words_of(a).1) + ca, word(words_of(b).1) + cb);
    let (fa, fb) = (word(words_of(a).0) + sa, word(words_of(b).0) + sb);
    let (ta, tb) = (seq![tag_of(a)], seq![tag_of(b)]);
    assert(code(a) + x =~= ta + fa);
    assert(code(b) + y =~= tb + fb);
    big_endian::heads(ta, tb, fa, fb);
    assert(ta[0] == tb[0]);
    big_endian::ends(words_of(a).0, words_of(b).0, sa, sb);
    big_endian::ends(words_of(a).1, words_of(b).1, ca, cb);
    big_endian::ends(words_of(a).2, words_of(b).2, la, lb);
    framed_ends(content_of(a), content_of(b), x, y);
    parts_bind(a, b);
}

// LAW: two rows of values with their members share their bytes only where they hold the same heads in the same order.
pub proof fn heads_bind(a: Seq<Shown>, b: Seq<Shown>)
    requires
        forall|i: int| 0 <= i < a.len() ==> fits(#[trigger] a[i]),
        forall|i: int| 0 <= i < b.len() ==> fits(#[trigger] b[i]),
        codes(a) == codes(b),
    ensures a == b,
    decreases a.len(),
{
    if a.len() == 0 {
        if b.len() != 0 {
            assert(codes(b).len() >= code(b[0]).len());
            assert(code(b[0]).len() >= 1);
            assert(false);
        }
        assert(a =~= b);
    } else if b.len() == 0 {
        assert(codes(a).len() >= code(a[0]).len());
        assert(code(a[0]).len() >= 1);
        assert(false);
    } else {
        let (p, q) = (a.drop_first(), b.drop_first());
        assert forall|i: int| 0 <= i < p.len() implies fits(#[trigger] p[i]) by { assert(p[i] == a[i + 1]); }
        assert forall|i: int| 0 <= i < q.len() implies fits(#[trigger] q[i]) by { assert(q[i] == b[i + 1]); }
        a_head_ends(a[0], b[0], codes(p), codes(q));
        heads_bind(p, q);
        assert(a =~= seq![a[0]] + p);
        assert(b =~= seq![b[0]] + q);
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == flag_word(set)))]
fn flag(set: bool) -> u64 { if set { 1 } else { 0 } }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == unit_word(unit)))]
fn unit_number(unit: TimeUnit) -> u64 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 1,
        TimeUnit::Microsecond => 2,
        TimeUnit::Nanosecond => 3,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == signed_spec(number as i64)))]
fn small(number: i32) -> u64 { signed_order(number as i64) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures splits(out, shown(held))))]
fn parts(held: Held<'_>) -> Parts<'_> {
    let (tag, first, second, third, content) = match held {
        Held::Undefined => (0, 0, 0, 0, None),
        Held::Null => (1, 0, 0, 0, None),
        Held::Bool(value) => (2, flag(value), 0, 0, None),
        Held::Signed { bits, value } => (3, signed_order(value), bits as u64, 0, None),
        Held::Unsigned { bits, value } => (4, value, bits as u64, 0, None),
        Held::Float { bits, word } => (5, word, bits as u64, 0, None),
        Held::Utf8(text) => (6, 0, 0, 0, Some(text)),
        Held::Keyword(text) => (7, 0, 0, 0, Some(text)),
        Held::Uri(text) => (8, 0, 0, 0, Some(text)),
        Held::Binary(bytes) => (9, 0, 0, 0, Some(bytes)),
        Held::FixedSizeBinary(bytes) => (10, 0, 0, 0, Some(bytes)),
        Held::Uuid(bytes) => (11, 0, 0, 0, Some(bytes)),
        Held::Decimal { coefficient, precision, scale, bits } => (12, small(precision), small(scale), bits as u64, Some(coefficient)),
        Held::Date { day, millis } => (13, signed_order(day), flag(millis), 0, None),
        Held::DateDay(day) => (14, small(day), 0, 0, None),
        Held::DateMilli(millis) => (15, signed_order(millis), 0, 0, None),
        Held::Time { value, unit, bits } => (16, signed_order(value), unit_number(unit), bits as u64, None),
        Held::Timestamp { value, unit, zone } => (17, signed_order(value), unit_number(unit), flag(zone.is_some()), zone),
        Held::Duration { value, unit } => (18, signed_order(value), unit_number(unit), 0, None),
        Held::IntervalYearMonth(months) => (19, small(months), 0, 0, None),
        Held::IntervalDayTime { days, millis } => (20, small(days), small(millis), 0, None),
        Held::IntervalMonthDayNano { months, days, nanos } => (21, small(months), small(days), signed_order(nanos), None),
        Held::IntervalMonthDayMicro { months, days, nanos } => (22, small(months), small(days), signed_order(nanos), None),
        Held::Oid(id) => (23, small(id), 0, 0, None),
        Held::RegClass(id) => (24, small(id), 0, 0, None),
        Held::RegProc(id) => (25, small(id), 0, 0, None),
        Held::TimestampTzRange { lower, upper } => (26, signed_order(lower), signed_order(upper), 0, None),
        Held::List(length) => (27, length, 0, 0, None),
        Held::FixedSizeList(length) => (28, length, 0, 0, None),
        Held::Set(length) => (29, length, 0, 0, None),
        Held::Map { sorted, entries } => (30, entries, flag(sorted), 0, None),
        Held::Struct(length) => (31, length, 0, 0, None),
    };
    Parts { tag, first, second, third, content }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (content_view(left) == content_view(right))))]
fn same_content(left: Option<&[u8]>, right: Option<&[u8]>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => is_encoding(left, right),
        (Some(bytes), None) | (None, Some(bytes)) => {
            #[cfg(verus_keep_ghost)]
            proof! { if bytes@.len() == 0 { assert(bytes@ =~= Seq::<u8>::empty()); } }
            bytes.len() == 0
        }
        (None, None) => true,
    }
}

/// Whether two values are the same but for their members.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (shown(left) == shown(right))))]
pub fn same(left: Held<'_>, right: Held<'_>) -> bool {
    let a = parts(left);
    let b = parts(right);
    let same = a.tag == b.tag && a.first == b.first && a.second == b.second && a.third == b.third
        && same_content(a.content, b.content);
    #[cfg(verus_keep_ghost)]
    proof! {
        let (x, y) = (shown(left), shown(right));
        if tag_of(x) == tag_of(y) && words_of(x) == words_of(y) && content_of(x) == content_of(y) { parts_bind(x, y); }
    }
    same
}

/// The bytes that identify the values given to it, one after the other: IDENTITY, where 0.0 and -0.0 are two values.
///
/// A digest that says "the same rows" is taken over these bytes, so two rows that differ share it only where the digest
/// itself collides. A table of keys needs the other relation, the KEY EQUALITY of GROUP BY, DISTINCT and joins, where the
/// two zeros are one key and every NaN is one: that is `KeyHash` of `rtdb-query-operators`, and it never reads these bytes.
pub struct Identity(Framing);

#[cfg(verus_keep_ghost)]
verus! {
impl Identity {
    pub closed spec fn view(self) -> Seq<u8> { self.0@ }
}
}

impl Default for Identity {
    fn default() -> Self { Self::new() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Identity {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == Seq::<u8>::empty()))]
    pub fn new() -> Self {
        let bytes = Framing::new(&[]);
        #[cfg(verus_keep_ghost)]
        proof! { assert(bytes@ =~= Seq::<u8>::empty()); }
        Self(bytes)
    }

    /// Appends one value but for its members. The members come next, as many as the head counts.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(self)@ == old(self)@ + code(shown(held))))]
    pub fn head(&mut self, held: Held<'_>) {
        let head = parts(held);
        self.0.tag(head.tag);
        self.0.word(head.first);
        self.0.word(head.second);
        self.0.word(head.third);
        match head.content {
            Some(bytes) => self.0.bytes(bytes),
            None => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(framed_layout(Seq::<u8>::empty()) =~= count_layout(0)); }
                self.0.count(0);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(self@ =~= old(self)@ + code(shown(held))); }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self@))]
    pub fn into_bytes(self) -> Vec<u8> { self.0.into_bytes() }
}
