//! SQL and ISO temporal literal parsing and query-clock resolution (Pass H D22).
//!
//! What stands in the bytes is read and proved here: the date, the clock, the offset, and the local time that they name.
//! The name of a region, the words of a message and the text of a SQL DATE or TIME are not. Within the module a refusal
//! is a [`TimestampParseError`]. It becomes an [`Anomaly`] in `into_anomaly`, `into_date_time_parse` and `invalid` alone.

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, string::StringSliceAdditionalSpecFns};

#[cfg(verus_keep_ghost)]
use crate::{
    calendar::{MAX_CALENDAR_YEAR, MIN_CALENDAR_YEAR, day_number, in_calendar, month_days, writes_pair},
    decimal20::{extent, number, spelled},
};
use crate::{
    calendar::{CivilDate, CivilDateTime, two_digits},
    error::{Anomaly, Result},
    instant_text::Instant,
    logical::TimeUnit,
    timestamp::Timestamp,
    zone::{FixedOffset, ZoneId},
};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sql_time_step;
use sql_time_step as step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sql_time_w29_step;
use sql_time_w29_step as placed;

#[cfg(verus_keep_ghost)]
verus! {

/// Two digits that write `n` stand at `at`.
spec fn pair_at(bytes: Seq<u8>, at: int, n: u32) -> bool {
    0 <= at && at + 2 <= bytes.len() && writes_pair(bytes[at], bytes[at + 1], n)
}

/// A colon stands at `at`, and behind it two digits that write `n`.
spec fn colon_pair(bytes: Seq<u8>, at: int, n: u32) -> bool {
    0 <= at < bytes.len() && bytes[at] == 58 && pair_at(bytes, at + 1, n)
}

spec fn no_colon_pair(bytes: Seq<u8>, at: int) -> bool { forall|n: u32| !#[trigger] colon_pair(bytes, at, n) }

/// A point and at most nine digits stand from `at` to `end`, and they are `nanos` billionths. Without a point there is
/// nothing. A digit is left out only behind nine others.
spec fn fraction_from(bytes: Seq<u8>, at: int, nanos: u32, end: int) -> bool {
    if 0 <= at < bytes.len() && bytes[at] == 46 {
        let digits = bytes.subrange(at + 1, end);
        &&& at + 1 <= end <= at + 10 && end <= bytes.len()
        &&& spelled(digits)
        &&& nanos == number(digits) * extent(9 - (end - at - 1))
        &&& end < at + 10 && end < bytes.len() ==> !(48 <= bytes[end] <= 57)
    } else {
        nanos == 0 && end == at
    }
}

/// A `T` or a space, the hour and the minute stand at `start`.
spec fn clock_head(bytes: Seq<u8>, start: int, hour: u32, minute: u32) -> bool {
    &&& 0 <= start < bytes.len() && (bytes[start] == 84 || bytes[start] == 32)
    &&& pair_at(bytes, start + 1, hour)
    &&& colon_pair(bytes, start + 3, minute)
}

/// The clock that stands from `start` to `end`. The seconds, and the fraction behind them, belong to it where they stand.
spec fn clock_from(bytes: Seq<u8>, start: int, clock: [u32; 4], end: int) -> bool {
    &&& clock_head(bytes, start, clock@[0], clock@[1])
    &&& if no_colon_pair(bytes, start + 6) {
        clock@[2] == 0 && clock@[3] == 0 && end == start + 6
    } else {
        colon_pair(bytes, start + 6, clock@[2]) && fraction_from(bytes, start + 9, clock@[3], end)
    }
}

/// A sign and an hour stand from `at` to `end`, and the minutes and the seconds where they follow.
spec fn offset_from(bytes: Seq<u8>, at: int, hour: u32, minute: u32, second: u32, end: int) -> bool {
    &&& 0 <= at < bytes.len() && (bytes[at] == 43 || bytes[at] == 45)
    &&& pair_at(bytes, at + 1, hour)
    &&& if no_colon_pair(bytes, at + 3) {
        minute == 0 && second == 0 && end == at + 3
    } else {
        &&& colon_pair(bytes, at + 3, minute)
        &&& if no_colon_pair(bytes, at + 6) {
            second == 0 && end == at + 6
        } else {
            colon_pair(bytes, at + 6, second) && end == at + 9
        }
    }
}

/// Seconds east of UTC. The sign 45 is a minus and lies west.
spec fn seconds_east(sign: u8, hour: u32, minute: u32, second: u32) -> int {
    let size = hour * 3600 + minute * 60 + second;
    if sign == 45 { -size } else { size }
}

/// The text from `at` to `end` is an offset, and `offset` is what it says: `Z`, or at most 18 hours to either side.
spec fn reads_offset(bytes: Seq<u8>, at: int, offset: FixedOffset, end: int) -> bool {
    &&& -64_800 <= offset.east() <= 64_800
    &&& {
        ||| 0 <= at < bytes.len() && bytes[at] == 90 && offset.east() == 0 && end == at + 1
        ||| exists|hour: u32, minute: u32, second: u32| {
            &&& #[trigger] offset_from(bytes, at, hour, minute, second, end)
            &&& hour <= 23 && minute <= 59 && second <= 59
            &&& offset.east() == seconds_east(bytes[at], hour, minute, second)
        }
    }
}

/// The digits of a year of `YYYY-MM-DD` stand from `first` to `dash`, and a minus at `dash`.
spec fn date_from(bytes: Seq<u8>, year: int, month: u32, day: u32, end: int) -> bool {
    let first = year_start(bytes);
    let dash = end - 6;
    &&& first < dash <= first + 9 && end <= bytes.len()
    &&& spelled(bytes.subrange(first, dash))
    &&& year == if bytes[0] == 45 { -number(bytes.subrange(first, dash)) } else { number(bytes.subrange(first, dash)) }
    &&& bytes[dash] == 45 && pair_at(bytes, dash + 1, month)
    &&& bytes[dash + 3] == 45 && pair_at(bytes, dash + 4, day)
}

/// A year may have a sign in front of its digits.
spec fn year_start(bytes: Seq<u8>) -> int {
    if bytes.len() > 0 && (bytes[0] == 43 || bytes[0] == 45) { 1 } else { 0 }
}

/// 24:00 is the end of its day.
spec fn ends_day(clock: [u32; 4]) -> bool { clock@[0] == 24 && clock@[1] == 0 && clock@[2] == 0 && clock@[3] == 0 }

spec fn day_nanos(clock: [u32; 4]) -> int {
    (clock@[0] * 3600 + clock@[1] * 60 + clock@[2]) * 1_000_000_000 + clock@[3]
}

/// Every field is one that some date and some clock have.
spec fn fields_valid(month: u32, day: u32, clock: Option<[u32; 4]>) -> bool {
    &&& 1 <= month <= 12 && 1 <= day <= 31
    &&& clock matches Some(clock) ==> ends_day(clock) || clock@[0] <= 23 && clock@[1] <= 59 && clock@[2] <= 59
}

/// The day of a date whose day of the month is no later than the last one, and one more where its clock ends the day.
spec fn local_day(year: int, month: int, day: int, clock: Option<[u32; 4]>) -> int {
    let last = month_days(year, month);
    let carried = if clock is Some && ends_day(clock->0) { 1int } else { 0 };
    day_number(year, month, if day <= last { day } else { last }) + carried
}

spec fn local_nanos(clock: Option<[u32; 4]>) -> int {
    if clock is Some && !ends_day(clock->0) { day_nanos(clock->0) } else { 0 }
}

proof fn tens(size: int)
    requires 0 <= size <= 9,
    ensures extent(size) <= 1_000_000_000,
    decreases 9 - size,
{
    if size == 9 {
        assert(extent(9) == 1_000_000_000) by (compute_only);
    } else {
        tens(size + 1);
        assert(extent(size + 1) == 10 * extent(size));
    }
}

/// One more digit.
proof fn digit_follows(bytes: Seq<u8>, first: int, end: int)
    requires 0 <= first <= end < bytes.len(), end - first < 9, spelled(bytes.subrange(first, end)), 48 <= bytes[end] <= 57,
    ensures
        spelled(bytes.subrange(first, end + 1)),
        number(bytes.subrange(first, end + 1)) == 10 * number(bytes.subrange(first, end)) + (bytes[end] - 48),
        extent(end + 1 - first) == 10 * extent(end - first),
        extent(end + 1 - first) <= 1_000_000_000,
{
    let (before, after) = (bytes.subrange(first, end), bytes.subrange(first, end + 1));
    assert(after.drop_last() =~= before);
    assert(after.last() == bytes[end]);
    assert forall|i: int| 0 <= i < after.len() implies 48 <= #[trigger] after[i] <= 57 by {
        if i < before.len() { assert(after[i] == before[i]); }
    }
    tens(end + 1 - first);
}

proof fn one_pair(bytes: Seq<u8>, at: int, n: u32, m: u32)
    requires pair_at(bytes, at, n), pair_at(bytes, at, m),
    ensures n == m,
{
    assert(n == 10 * (n / 10) + n % 10);
    assert(m == 10 * (m / 10) + m % 10);
}

/// The fields of an offset stand in the text once, so an offset read at one place has these.
proof fn same_offset(bytes: Seq<u8>, at: int, hour: u32, minute: u32, second: u32, end: int, offset: FixedOffset, other: int)
    requires offset_from(bytes, at, hour, minute, second, end), reads_offset(bytes, at, offset, other),
    ensures
        other == end, hour <= 23, minute <= 59, second <= 59,
        offset.east() == seconds_east(bytes[at], hour, minute, second),
{
    let (h, m, s) = choose|h: u32, m: u32, s: u32| {
        &&& #[trigger] offset_from(bytes, at, h, m, s, other)
        &&& h <= 23 && m <= 59 && s <= 59
        &&& offset.east() == seconds_east(bytes[at], h, m, s)
    };
    one_pair(bytes, at + 1, hour, h);
    if !no_colon_pair(bytes, at + 3) {
        one_pair(bytes, at + 4, minute, m);
        if !no_colon_pair(bytes, at + 6) { one_pair(bytes, at + 7, second, s); }
    }
}

/// Two offsets that are read at one place end at one place.
proof fn one_offset_end(bytes: Seq<u8>, at: int, a: FixedOffset, x: int, b: FixedOffset, y: int)
    requires reads_offset(bytes, at, a, x), reads_offset(bytes, at, b, y),
    ensures x == y,
{
    if bytes[at] != 90 {
        let (h, m, s) = choose|h: u32, m: u32, s: u32| {
            &&& #[trigger] offset_from(bytes, at, h, m, s, x)
            &&& h <= 23 && m <= 59 && s <= 59
            &&& a.east() == seconds_east(bytes[at], h, m, s)
        };
        same_offset(bytes, at, h, m, s, x, b, y);
    }
}

/// The digits of a year end where the first other byte stands, or behind nine of them.
proof fn year_ends_here(bytes: Seq<u8>, at: int)
    requires
        year_start(bytes) <= at <= bytes.len(), at <= year_start(bytes) + 9,
        spelled(bytes.subrange(year_start(bytes), at)),
        at < bytes.len() && at < year_start(bytes) + 9 ==> !(48 <= bytes[at] <= 57),
    ensures
        forall|year: int, month: u32, day: u32, end: int| #[trigger] date_from(bytes, year, month, day, end) ==> end == at + 6,
{
    let first = year_start(bytes);
    assert forall|year: int, month: u32, day: u32, end: int| #[trigger] date_from(bytes, year, month, day, end)
        implies end == at + 6 by {
        let dash = end - 6;
        if dash < at { assert(bytes.subrange(first, at)[dash - first] == bytes[dash]); }
        if dash > at { assert(bytes.subrange(first, dash)[at - first] == bytes[at]); }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::INVALID_TIMESTAMP)))]
fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_TIMESTAMP, "Invalid SQL temporal literal")
}

struct ParsedTimestamp<'a> {
    local: CivilDateTime,
    has_clock: bool,
    zone: Option<&'a str>,
    offset: Option<FixedOffset>,
}

/// The offset that is the whole text.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(offset) ==> reads_offset(text.spec_bytes(), 0, offset, text.spec_bytes().len() as int),
    out is None ==> forall|offset: FixedOffset| !#[trigger] reads_offset(text.spec_bytes(), 0, offset, text.spec_bytes().len() as int),
))]
fn offset(text: &str) -> Option<FixedOffset> {
    let bytes = text.as_bytes();
    let Ok((Some(offset), end)) = timestamp_offset(bytes, 0) else { return None; };
    if end != bytes.len() {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|other: FixedOffset| !#[trigger] reads_offset(bytes@, 0, other, bytes@.len() as int) by {
                if reads_offset(bytes@, 0, other, bytes@.len() as int) {
                    one_offset_end(bytes@, 0, offset, end as int, other, bytes@.len() as int);
                }
            }
        }
        return None;
    }
    Some(offset)
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
enum TimestampParseError {
    Expected(usize),
    Trailing(usize),
    InvalidField { field: &'static str, range: &'static str, value: u32 },
    OffsetFields,
    OffsetRange,
    DateOverflow,
}

impl TimestampParseError {
    fn into_anomaly(self, source: &str) -> Anomaly {
        match self.parse_message(source) {
            Some(message) => Anomaly::from_code(crate::errors::INVALID_DATE_TIME,
                format!("invalid timestamp: {message}"),
            )
            .with_context("timestamp", source.into()),
            None => invalid(),
        }
    }

    fn into_date_time_parse(self, source: &str) -> Anomaly {
        match self.parse_message(source) {
            Some(message) => Anomaly::from_code(crate::errors::DATE_TIME_PARSE, message)
                .with_context("date-time", source.replace(' ', "T").into()),
            None => invalid(),
        }
    }

    fn parse_message(self, source: &str) -> Option<String> {
        let mut text = source.replace(' ', "T");
        if let Some((index, _)) = text.char_indices().nth(64) {
            text.truncate(index);
            text.push_str("...");
        }
        let description = match self {
            Self::Expected(index) => format!(" at index {index}"),
            Self::Trailing(index) => format!(", unparsed text found at index {index}"),
            Self::InvalidField { field, range, value } => {
                format!(": Invalid value for {field} (valid values {range}): {value}")
            }
            Self::OffsetFields => ": Value out of range: Hour[0-23], Minute[0-59], Second[0-59]".into(),
            Self::OffsetRange => ": Zone offset not in valid range: -18:00 to +18:00".into(),
            Self::DateOverflow => return None,
        };
        Some(format!("Text '{text}' could not be parsed{description}"))
    }
}

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(n) ==> pair_at(bytes@, start as int, n),
    out is None ==> forall|n: u32| !#[trigger] pair_at(bytes@, start as int, n),
))]
fn digits(bytes: &[u8], start: usize) -> Option<u32> {
    if bytes.len() < 2 || bytes.len() - 2 < start { return None; }
    two_digits(bytes[start], bytes[start + 1])
}

/// Reads a colon and two digits at `end` and moves `end` behind them, or leaves it.
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(n) ==> colon_pair(bytes@, *old(end) as int, n) && *final(end) == *old(end) + 3,
    out is None ==> no_colon_pair(bytes@, *old(end) as int) && *final(end) == *old(end),
))]
fn optional_pair(bytes: &[u8], end: &mut usize) -> Option<u32> {
    let at = *end;
    if at >= bytes.len() || bytes[at] != b':' { return None; }
    let value = digits(bytes, at + 1)?;
    *end = at + 3;
    Some(value)
}

/// The billionths of a second that stand at `at`, and where they end.
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures fraction_from(bytes@, at as int, out.0, out.1 as int)))]
fn fraction(bytes: &[u8], at: usize) -> (u32, usize) {
    if at >= bytes.len() || bytes[at] != b'.' { return (0, at); }
    let first = at + 1;
    let mut end = first;
    let mut nanos = 0u32;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes@.subrange(first as int, first as int).len() == 0);
        assert(extent(0) == 1);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            first <= end <= bytes@.len(), end - first <= 9,
            spelled(bytes@.subrange(first as int, end as int)),
            nanos == number(bytes@.subrange(first as int, end as int)), nanos < extent(end - first),
        decreases bytes@.len() - end,
    ))]
    while end < bytes.len() && end - first < 9 && b'0' <= bytes[end] && bytes[end] <= b'9' {
        #[cfg(verus_keep_ghost)]
        proof! { digit_follows(bytes@, first as int, end as int); }
        nanos = nanos * 10 + (bytes[end] - b'0') as u32;
        end += 1;
    }
    let mut places = end - first;
    #[cfg(verus_keep_ghost)]
    proof! {
        let text = number(bytes@.subrange(first as int, end as int));
        assert(extent(0) == 1);
        assert(text * extent(0) == text) by (nonlinear_arith) requires extent(0) == 1;
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            first <= end <= bytes@.len(), end - first <= places <= 9,
            nanos == number(bytes@.subrange(first as int, end as int)) * extent(places - (end - first)),
            nanos < extent(places as int),
        decreases 9 - places,
    ))]
    while places < 9 {
        #[cfg(verus_keep_ghost)]
        proof! {
            let text = number(bytes@.subrange(first as int, end as int));
            let behind = places - (end - first);
            assert(extent(behind + 1) == 10 * extent(behind));
            assert(text * extent(behind + 1) == 10 * (text * extent(behind))) by (nonlinear_arith)
                requires extent(behind + 1) == 10 * extent(behind);
            assert(extent(places + 1) == 10 * extent(places as int));
            tens(places + 1);
        }
        nanos *= 10;
        places += 1;
    }
    (nanos, end)
}

/// The hour, minute, second and billionths of the clock at `start`, and where it ends.
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some((clock, end)) ==> clock_from(bytes@, start as int, clock, end as int),
    out is None ==> forall|hour: u32, minute: u32| !#[trigger] clock_head(bytes@, start as int, hour, minute),
))]
fn clock_prefix(bytes: &[u8], start: usize) -> Option<([u32; 4], usize)> {
    if start >= bytes.len() || bytes[start] != b'T' && bytes[start] != b' ' { return None; }
    let hour = digits(bytes, start + 1)?;
    let mut end = start + 3;
    let minute = optional_pair(bytes, &mut end)?;
    let Some(second) = optional_pair(bytes, &mut end) else { return Some(([hour, minute, 0, 0], end)); };
    let (nanos, end) = fraction(bytes, end);
    Some(([hour, minute, second, nanos], end))
}

/// The offset at `start` and where it ends. Text that begins no offset is left to the caller.
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok((Some(offset), end)) ==> reads_offset(bytes@, start as int, offset, end as int),
    out matches Ok((None, end)) ==> end == start,
    !(out matches Ok((Some(_), _))) ==>
        forall|offset: FixedOffset, end: int| !#[trigger] reads_offset(bytes@, start as int, offset, end),
    out matches Err(refusal) ==> refusal is OffsetFields || refusal is OffsetRange,
))]
fn timestamp_offset(
    bytes: &[u8],
    start: usize,
) -> std::result::Result<(Option<FixedOffset>, usize), TimestampParseError> {
    if start >= bytes.len() { return Ok((None, start)); }
    let sign = bytes[start];
    if sign == b'Z' {
        return match FixedOffset::from_seconds(0) {
            Ok(offset) => Ok((Some(offset), start + 1)),
            Err(_) => Err(TimestampParseError::OffsetRange),
        };
    }
    if sign != b'+' && sign != b'-' { return Ok((None, start)); }
    let Some(hour) = digits(bytes, start + 1) else { return Ok((None, start)); };
    let mut end = start + 3;
    let minute = optional_pair(bytes, &mut end);
    let second = if minute.is_some() { optional_pair(bytes, &mut end).unwrap_or(0) } else { 0 };
    let minute = minute.unwrap_or(0);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(offset_from(bytes@, start as int, hour, minute, second, end as int));
        assert forall|offset: FixedOffset, other: int| #[trigger] reads_offset(bytes@, start as int, offset, other)
            implies hour <= 23 && minute <= 59 && second <= 59
                && -64_800 <= seconds_east(sign, hour, minute, second) <= 64_800 by {
            same_offset(bytes@, start as int, hour, minute, second, end as int, offset, other);
        }
    }
    if hour > 23 || minute > 59 || second > 59 { return Err(TimestampParseError::OffsetFields); }
    let size = (hour * 3600 + minute * 60 + second) as i32;
    match FixedOffset::from_seconds(if sign == b'-' { -size } else { size }) {
        Ok(offset) => Ok((Some(offset), end)),
        Err(_) => Err(TimestampParseError::OffsetRange),
    }
}

/// A field outside its bounds is refused by its own name, its own range and the value that stood there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Ok) == (bounds.0 <= value <= bounds.1),
    out matches Err(refusal) ==> refusal == (TimestampParseError::InvalidField { field, range, value }),
))]
fn valid_field(
    value: u32,
    field: &'static str,
    range: &'static str,
    bounds: (u32, u32),
) -> std::result::Result<(), TimestampParseError> {
    if bounds.0 <= value && value <= bounds.1 {
        Ok(())
    } else {
        Err(TimestampParseError::InvalidField { field, range, value })
    }
}

/// The year, month and day that the text begins with, and where they end. The fields are not yet a day of the calendar.
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok((year, month, day, end)) ==>
        date_from(bytes@, year as int, month, day, end as int) && MIN_CALENDAR_YEAR <= year <= MAX_CALENDAR_YEAR,
    out matches Err(refusal) ==> (refusal matches TimestampParseError::Expected(at) && at <= bytes@.len())
        && forall|year: int, month: u32, day: u32, end: int| !#[trigger] date_from(bytes@, year, month, day, end),
))]
fn date_prefix(bytes: &[u8]) -> std::result::Result<(i32, u32, u32, usize), TimestampParseError> {
    let before_zero = !bytes.is_empty() && bytes[0] == b'-';
    let first: usize = if before_zero || !bytes.is_empty() && bytes[0] == b'+' { 1 } else { 0 };
    let mut at = first;
    let mut size = 0u32;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes@.subrange(first as int, first as int).len() == 0);
        assert(extent(0) == 1);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            first == year_start(bytes@), first <= at <= bytes@.len(), at - first <= 9,
            spelled(bytes@.subrange(first as int, at as int)),
            size == number(bytes@.subrange(first as int, at as int)), size < extent(at - first),
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() && at - first < 9 && b'0' <= bytes[at] && bytes[at] <= b'9' {
        #[cfg(verus_keep_ghost)]
        proof! { digit_follows(bytes@, first as int, at as int); }
        size = size * 10 + (bytes[at] - b'0') as u32;
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        year_ends_here(bytes@, at as int);
        tens(at - first);
    }
    if at == first { return Err(TimestampParseError::Expected(first)); }
    if at >= bytes.len() || bytes[at] != b'-' { return Err(TimestampParseError::Expected(at)); }
    let year = if before_zero { -(size as i32) } else { size as i32 };
    let Some(month) = digits(bytes, at + 1) else { return Err(TimestampParseError::Expected(at + 1)); };
    let dash = at + 3;
    if dash >= bytes.len() || bytes[dash] != b'-' { return Err(TimestampParseError::Expected(dash)); }
    let Some(day) = digits(bytes, dash + 1) else { return Err(TimestampParseError::Expected(dash + 1)); };
    #[cfg(verus_keep_ghost)]
    proof! {
        let read = number(bytes@.subrange(first as int, at as int));
        assert(read == size && size < 1_000_000_000);
        assert(year == if bytes@[0] == 45 { -read } else { read });
        assert(pair_at(bytes@, at + 1, month) && pair_at(bytes@, at + 4, day));
        assert(date_from(bytes@, year as int, month, day, at + 6));
        assert(MIN_CALENDAR_YEAR <= year <= MAX_CALENDAR_YEAR);
    }
    Ok((year, month, day, dash + 3))
}

/// The local time that the fields name. A day behind the last one of its month is the last one, and 24:00 is midnight of
/// the next day.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    ({
        let held = fields_valid(month, day, clock) && MIN_CALENDAR_YEAR <= year <= MAX_CALENDAR_YEAR
            && in_calendar(local_day(year as int, month as int, day as int, clock))
            && local_nanos(clock) < 86_400_000_000_000;
        &&& held ==> (out matches Ok(local)
            && local.date_spec().day_spec() == local_day(year as int, month as int, day as int, clock)
            && local.nanos_spec() == local_nanos(clock))
        &&& !held ==> out is Err
    }),
    out matches Err(refusal) ==> refusal is InvalidField || refusal is DateOverflow,
    out matches Err(refusal) && refusal is InvalidField ==> !fields_valid(month, day, clock),
))]
fn local_of(
    year: i32,
    month: u32,
    day: u32,
    clock: Option<[u32; 4]>,
) -> std::result::Result<CivilDateTime, TimestampParseError> {
    valid_field(month, "MonthOfYear", "1 - 12", (1, 12))?;
    valid_field(day, "DayOfMonth", "1 - 28/31", (1, 31))?;
    let last = CivilDate::month_length(year, month);
    let Ok(date) = CivilDate::from_ymd(year, month, if day <= last { day } else { last }) else { return Err(TimestampParseError::DateOverflow); };
    let (date, nanos) = match clock {
        None => (date, 0),
        Some(clock) => {
            let (hour, minute, second, nanos) = (clock[0], clock[1], clock[2], clock[3]);
            if hour == 24 && minute == 0 && second == 0 && nanos == 0 {
                let Ok(next) = date.plus_days(1) else { return Err(TimestampParseError::DateOverflow); };
                (next, 0)
            } else {
                valid_field(hour, "HourOfDay", "0 - 23", (0, 23))?;
                valid_field(minute, "MinuteOfHour", "0 - 59", (0, 59))?;
                valid_field(second, "SecondOfMinute", "0 - 59", (0, 59))?;
                (date, (hour * 3600 + minute * 60 + second) as u64 * 1_000_000_000 + nanos as u64)
            }
        }
    };
    match CivilDateTime::new(date, nanos) {
        Ok(local) => Ok(local),
        Err(_) => Err(TimestampParseError::DateOverflow),
    }
}

fn scan_timestamp(text: &str) -> std::result::Result<ParsedTimestamp<'_>, TimestampParseError> {
    let bytes = text.as_bytes();
    let (year, month, day, date_end) = date_prefix(bytes)?;
    let clock = clock_prefix(bytes, date_end);
    let (offset, mut end) = timestamp_offset(bytes, clock.map_or(date_end, |(_, end)| end))?;
    let mut zone = None;
    if placed::opens_region(bytes.get(end).copied())
        && let Some((name, _)) = text.get(end + 1..).and_then(|rest| rest.split_once(']'))
        && ZoneId::parse(name).is_ok()
    {
        zone = Some(name);
        end = placed::behind_region(end, name.len());
    }
    if !placed::reads_whole(end, bytes.len()) {
        return Err(TimestampParseError::Trailing(text.char_indices().take_while(|(at, _)| *at < end).count()));
    }

    let local = local_of(year, month, day, clock.map(|(fields, _)| fields))?;
    Ok(ParsedTimestamp {
        local,
        has_clock: clock.is_some(),
        zone,
        offset,
    })
}

fn parse(text: &str) -> Result<ParsedTimestamp<'_>> {
    scan_timestamp(text).map_err(|_| invalid())
}

impl ParsedTimestamp<'_> {
    fn has_zone(&self) -> bool { step::names_zone(self.zone.is_some(), self.offset.is_some()) }

    fn instant(&self, default_zone: &str) -> Result<Instant> {
        if step::offset_decides(self.has_clock, self.zone.is_some())
            && let Some(offset) = self.offset
        {
            return Instant::new(
                placed::utc_second(self.local.epoch_second(), offset.seconds()),
                self.local.nano(),
            );
        }
        ZoneId::parse(self.zone.unwrap_or(default_zone))
            .map_err(|_| invalid())?
            .resolve_local(self.local, None)
    }
}

/// Parses a timestamp string or `infinity`/`-infinity` into epoch microseconds.
pub fn parse_timestamp(text: &str, timezone: &str) -> Result<Timestamp> {
    if text == "infinity" {
        return Ok(Timestamp::MAX);
    }
    if text == "-infinity" {
        return Ok(Timestamp::MIN);
    }
    parse_sql_timestamp_instant(text, timezone)?.as_micros()
}

/// Resolves the SQL timestamp grammar to an instant, using `default_zone` when no offset or region is present.
pub fn parse_sql_timestamp_instant(text: &str, default_zone: &str) -> Result<Instant> {
    scan_timestamp(text)
        .map_err(|error| error.into_date_time_parse(text))?
        .instant(default_zone)
}

/// Extracts local date/time fields from the SQL timestamp grammar without applying an offset or region.
pub fn parse_sql_local_datetime(text: &str) -> Result<CivilDateTime> {
    let parsed = parse(text)?;
    if !parsed.has_clock {
        return Err(invalid());
    }
    Ok(parsed.local)
}

/// Resolves a SQL timestamp carrying an explicit offset or region into its instant and normalized zone.
pub fn parse_sql_zoned_datetime(text: &str) -> Result<(Instant, ZoneId)> {
    let parsed = parse(text)?;
    let zone = if let Some(zone) = parsed.zone {
        ZoneId::parse(zone)?
    } else if let Some(offset) = parsed.offset {
        ZoneId::parse(&offset.to_string())?
    } else {
        return Err(invalid());
    };
    Ok((parsed.instant("UTC")?, zone))
}

/// Parses text of a type of microseconds, and cuts it there. A literal keeps its nanoseconds ([`parse_sql_timestamp_literal`]).
pub fn parse_sql_timestamp_micros(text: &str) -> Result<(i64, Option<String>)> {
    let (instant, timezone) = instant_and_zone(text)?;
    Ok((instant.as_micros()?.0, timezone))
}

/// Parses a SQL timestamp literal into its exact ticks ([`Instant::exact_ticks`]) and its optional zone.
pub fn parse_sql_timestamp_literal(text: &str) -> Result<(i64, TimeUnit, Option<String>)> {
    let (instant, timezone) = instant_and_zone(text)?;
    let (value, unit) = instant.exact_ticks()?;
    Ok((value, unit, timezone))
}

/// The instant of a timestamp with a zone, or a local time read as if in UTC.
fn instant_and_zone(text: &str) -> Result<(Instant, Option<String>)> {
    let parsed = parse(text)?;
    let timezone = parsed.zone.map(str::to_owned).or_else(|| parsed.offset.map(|offset| offset.to_string()));
    let instant = if timezone.is_some() {
        parsed.instant("UTC")?
    } else {
        Instant::new(parsed.local.epoch_second(), parsed.local.nano())?
    };
    Ok((instant, timezone))
}

/// Parses the SQL timestamp grammar with full nanosecond precision for casts.
pub fn parse_sql_timestamp_cast(text: &str, zoned: bool) -> Result<i128> {
    let parsed = scan_timestamp(text).map_err(|error| error.into_anomaly(text))?;
    if step::misses_zone(zoned, parsed.has_zone()) {
        return Err(invalid());
    }
    if zoned {
        let instant = parsed.instant("UTC")?;
        return Ok(step::unix_nanos(instant.seconds(), instant.nanos()));
    }
    let local = if let Some(name) = parsed.zone {
        let instant = parsed.instant("UTC")?;
        ZoneId::parse(name).map_err(|_| invalid())?.local_datetime(instant)?
    } else {
        parsed.local
    };
    Ok(local.epoch_nanos())
}

/// Parses a SQL DATE literal.
pub fn parse_sql_date_literal(text: &str) -> Result<CivilDate> {
    CivilDate::parse_iso(text).map_err(|_| match date_field_message(text) {
        Some(message) => Anomaly::from_code(crate::errors::DATE_TIME_PARSE,
            format!("Text '{text}' could not be parsed: {message}"),
        ),
        None => invalid(),
    })
}

fn date_field_message(text: &str) -> Option<String> {
    const MONTHS: [&str; 12] = [
        "JANUARY", "FEBRUARY", "MARCH", "APRIL", "MAY", "JUNE", "JULY", "AUGUST", "SEPTEMBER",
        "OCTOBER", "NOVEMBER", "DECEMBER",
    ];
    let (year, month, day) = date_fields(text)?;
    let Some(name) = step::month_index(month).and_then(|index| MONTHS.get(index)) else {
        return Some(format!("Invalid value for MonthOfYear (valid values 1 - 12): {month}"));
    };
    if !step::day_possible(day) {
        return Some(format!("Invalid value for DayOfMonth (valid values 1 - 28/31): {day}"));
    }
    if step::day_exists(day, CivilDate::month_length(year, month)) {
        return None;
    }
    Some(if step::leap_day(month, day) {
        format!("Invalid date 'February 29' as '{year}' is not a leap year")
    } else {
        format!("Invalid date '{name} {day}'")
    })
}

/// The year, the month and the day that a text writes between its last two minus signs.
fn date_fields(text: &str) -> Option<(i32, u32, u32)> {
    let mut parts = text.rsplitn(3, '-');
    let (day, month, year) = (parts.next()?, parts.next()?, parts.next()?);
    if !step::date_sized(month.len(), day.len()) {
        return None;
    }
    Some((year.parse().ok()?, month.parse().ok()?, day.parse().ok()?))
}

/// Validates SQL TIME literal spelling, including optional offset and fractional seconds.
pub fn validate_sql_time_literal(text: &str) -> Result<()> {
    let clock = time_clock(text)?;
    let (clock, fraction) = match clock.split_once('.') {
        Some((clock, fraction)) => (clock, Some(fraction)),
        None => (clock, None),
    };
    let mut fields = clock.split(':');
    let (hours, minutes, seconds) = (time_field(fields.next())?, time_field(fields.next())?, time_field(fields.next())?);
    if fields.next().is_some() {
        return Err(invalid());
    }
    let nanos = fraction.map(fraction_nanos).transpose()?.unwrap_or(0);
    if !step::time_in_day(hours, minutes, seconds, nanos) {
        return Err(invalid());
    }
    Ok(())
}

/// The part of a TIME in front of its offset.
fn time_clock(text: &str) -> Result<&str> {
    match text.find(['+', '-']).and_then(|at| text.split_at_checked(at)) {
        Some((clock, zone)) if step::time_offset_admitted(zone.len(), offset(zone).is_some()) => Ok(clock),
        Some(_) => Err(invalid()),
        None => Ok(text),
    }
}

/// An hour, a minute or a second of a TIME.
fn time_field(value: Option<&str>) -> Result<u32> {
    let value = value.ok_or_else(invalid)?;
    if !step::time_field_sized(value.len()) || !step::all_digits(value.as_bytes()) {
        return Err(invalid());
    }
    value.parse().map_err(|_| invalid())
}

/// The billionths that a fraction writes. One of more than nine digits counts for none.
fn fraction_nanos(fraction: &str) -> Result<i64> {
    if fraction.is_empty() || !step::all_digits(fraction.as_bytes()) {
        return Err(invalid());
    }
    let value = fraction.parse::<i64>().map_err(|_| invalid())?;
    Ok(step::fraction_scale(fraction.len()).map_or(0, |places| value * 10i64.pow(places)))
}

/// Resolves a query CLOCK_TIME string, resolving bare dates at midnight in `default_zone`.
pub fn parse_query_clock(text: &str, default_zone: &str) -> Result<Instant> {
    let parsed = parse(text)?;
    if !parsed.has_zone() {
        return ZoneId::parse(default_zone)?
            .resolve_local(CivilDateTime::midnight(parsed.local.date()), None);
    }
    parsed.instant(default_zone)
}
