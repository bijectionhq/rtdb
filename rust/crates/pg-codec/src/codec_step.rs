//! Pure wire-format, epoch-conversion, numeric-width and binary-header validation steps
//! for PostgreSQL text and binary codecs.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const PG_EPOCH_MICROS_VAL: i64 = 946_684_800_000_000;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const PG_EPOCH_DAYS_VAL: i32 = 10_957;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MICROS_PER_DAY: i64 = 86_400_000_000;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MAX_NUMERIC_TEXT_DIGITS: usize = 64;

/// Pure wire-format tag matching PostgreSQL format codes 0 (text) and 1 (binary).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum WireFormat {
    Text,
    Binary,
}

/// Pure length check outcome for fixed-width PostgreSQL binary values.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum BinaryLengthVerdict {
    Truncated,
    Exact,
    Trailing,
}

/// Pure classification of a PostgreSQL binary array header's dimensionality and null flags.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum BinaryArrayShape {
    Empty,
    OneDim,
    Invalid,
}

/// Decodes a PostgreSQL wire format code (`0` = text, `1` = binary).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(WireFormat::Text) <==> code == 0i16,
    out == Some(WireFormat::Binary) <==> code == 1i16,
    out is None <==> (code != 0i16 && code != 1i16),
))]
pub(crate) fn format_from_code(code: i16) -> Option<WireFormat> {
    match code {
        0 => Some(WireFormat::Text),
        1 => Some(WireFormat::Binary),
        _ => None,
    }
}

/// Encodes a PostgreSQL wire format to its protocol integer code.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match format { WireFormat::Text => 0i16, WireFormat::Binary => 1i16 },
))]
pub(crate) fn format_to_code(format: WireFormat) -> i16 {
    match format {
        WireFormat::Text => 0,
        WireFormat::Binary => 1,
    }
}

/// Computes the overflow-checked memory reservation bound `input_len * 64 + structural * 4096 + 8192`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bound) ==> bound as int == (input_len as int) * 64 + (structural as int) * 4096 + 8192,
    out is None <==> ((input_len as int) * 64 + (structural as int) * 4096 + 8192 > usize::MAX as int),
))]
pub(crate) fn decode_reservation_bound(input_len: usize, structural: usize) -> Option<usize> {
    if input_len > usize::MAX / 64 || structural > usize::MAX / 4096 {
        return None;
    }
    let a = input_len * 64;
    let b = structural * 4096;
    if a > usize::MAX - b {
        return None;
    }
    let ab = a + b;
    if ab > usize::MAX - 8192 {
        return None;
    }
    Some(ab + 8192)
}

/// Checks whether a fixed-width binary slice is truncated, exact, or has trailing bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Truncated <==> actual_len < expected_len,
    out is Exact <==> actual_len == expected_len,
    out is Trailing <==> actual_len > expected_len,
))]
pub(crate) fn fixed_binary_check(actual_len: usize, expected_len: usize) -> BinaryLengthVerdict {
    if actual_len < expected_len {
        BinaryLengthVerdict::Truncated
    } else if actual_len == expected_len {
        BinaryLengthVerdict::Exact
    } else {
        BinaryLengthVerdict::Trailing
    }
}

/// Decodes a single PostgreSQL binary boolean byte (`0` => `false`, `1` => `true`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(false) <==> byte == 0u8,
    out == Some(true) <==> byte == 1u8,
    out is None <==> (byte != 0u8 && byte != 1u8),
))]
pub(crate) fn binary_bool_decode(byte: u8) -> Option<bool> {
    match byte {
        0 => Some(false),
        1 => Some(true),
        _ => None,
    }
}

/// Shifts PostgreSQL microsecond timestamp (2000-01-01 epoch) to Arrow Unix epoch microseconds without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(unix) ==> unix as int == pg_micros as int + PG_EPOCH_MICROS_VAL as int,
    out is None <==> (pg_micros as int + PG_EPOCH_MICROS_VAL as int > i64::MAX as int),
))]
pub(crate) fn pg_timestamp_to_arrow_micros(pg_micros: i64) -> Option<i64> {
    if pg_micros > i64::MAX - PG_EPOCH_MICROS_VAL {
        return None;
    }
    Some(pg_micros + PG_EPOCH_MICROS_VAL)
}

/// Shifts Arrow Unix epoch microseconds to PostgreSQL microsecond timestamp (2000-01-01 epoch) without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(pg) ==> pg as int == arrow_micros as int - PG_EPOCH_MICROS_VAL as int,
    out is None <==> ((arrow_micros as int - PG_EPOCH_MICROS_VAL as int) < (i64::MIN as int)),
))]
pub(crate) fn arrow_micros_to_pg_timestamp(arrow_micros: i64) -> Option<i64> {
    if arrow_micros < i64::MIN + PG_EPOCH_MICROS_VAL {
        return None;
    }
    Some(arrow_micros - PG_EPOCH_MICROS_VAL)
}

/// Shifts PostgreSQL date days (2000-01-01 epoch) to Arrow Date32 Unix epoch days without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(unix) ==> unix as int == pg_days as int + PG_EPOCH_DAYS_VAL as int,
    out is None <==> (pg_days as int + PG_EPOCH_DAYS_VAL as int > i32::MAX as int),
))]
pub(crate) fn pg_date_to_arrow_days(pg_days: i32) -> Option<i32> {
    if pg_days > i32::MAX - PG_EPOCH_DAYS_VAL {
        return None;
    }
    Some(pg_days + PG_EPOCH_DAYS_VAL)
}

/// Shifts Arrow Unix epoch days to PostgreSQL 32-bit date days (2000-01-01 epoch) without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(pg) ==> pg as int == arrow_days as int - PG_EPOCH_DAYS_VAL as int,
    out is None <==> ((arrow_days as int - PG_EPOCH_DAYS_VAL as int) < (i32::MIN as int)
        || (arrow_days as int - PG_EPOCH_DAYS_VAL as int) > (i32::MAX as int)),
))]
pub(crate) fn arrow_days_to_pg_date(arrow_days: i64) -> Option<i32> {
    let min_arrow: i64 = (i32::MIN as i64) + (PG_EPOCH_DAYS_VAL as i64);
    let max_arrow: i64 = (i32::MAX as i64) + (PG_EPOCH_DAYS_VAL as i64);
    if arrow_days < min_arrow || arrow_days > max_arrow {
        return None;
    }
    Some((arrow_days - (PG_EPOCH_DAYS_VAL as i64)) as i32)
}

/// Converts a PostgreSQL binary time-of-day microsecond count in `[0, 86_400_000_000)` to nanoseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(nanos) ==> (0 <= micros && micros < MICROS_PER_DAY
        && nanos as int == (micros as int) * 1000),
    out is None <==> (micros < 0 || micros >= MICROS_PER_DAY),
))]
pub(crate) fn pg_time_micros_to_nanos(micros: i64) -> Option<i64> {
    if micros < 0 || micros >= MICROS_PER_DAY {
        return None;
    }
    Some(micros * 1000)
}

/// Converts a PostgreSQL binary interval microsecond component to nanoseconds with overflow check.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(nanos) ==> nanos as int == (micros as int) * 1000,
    out is None <==> ((micros as int) * 1000 < i64::MIN as int
        || (micros as int) * 1000 > i64::MAX as int),
))]
pub(crate) fn pg_interval_micros_to_nanos(micros: i64) -> Option<i64> {
    if micros > i64::MAX / 1000 || micros < i64::MIN / 1000 {
        return None;
    }
    Some(micros * 1000)
}

/// Validates the dimensionality and null-flag fields of a PostgreSQL binary array header.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Empty <==> dimensions == 0,
    out is OneDim <==> (dimensions == 1 && (flags == 0 || (nullable && flags == 1))),
    out is Invalid <==> (dimensions != 0 && !(dimensions == 1 && (flags == 0 || (nullable && flags == 1)))),
))]
pub(crate) fn binary_array_header_valid(
    dimensions: i32,
    flags: i32,
    nullable: bool,
) -> BinaryArrayShape {
    if dimensions == 0 {
        BinaryArrayShape::Empty
    } else if dimensions == 1 && (flags == 0 || (nullable && flags == 1)) {
        BinaryArrayShape::OneDim
    } else {
        BinaryArrayShape::Invalid
    }
}

/// Whether a declared binary array element count fits within the 4-byte length headers remaining in the buffer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count <= remaining_bytes / 4))]
pub(crate) fn binary_array_count_fits(count: usize, remaining_bytes: usize) -> bool {
    count <= remaining_bytes / 4
}

/// Returns the Arrow decimal `(precision, bit_width)` layout for narrow (128-bit) vs wide (256-bit) numeric values.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if is_narrow { (32i32, 128u16) } else { (64i32, 256u16) },
))]
pub(crate) fn numeric_precision_layout(is_narrow: bool) -> (i32, u16) {
    if is_narrow { (32, 128) } else { (64, 256) }
}

/// Whether the count of significant decimal text digits fits within the 64-digit value writer ceiling.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> significant_digits <= MAX_NUMERIC_TEXT_DIGITS))]
pub(crate) fn numeric_text_digits_within_limit(significant_digits: usize) -> bool {
    significant_digits <= MAX_NUMERIC_TEXT_DIGITS
}

/// Computes the overflow-checked allocation bound for writing a PostgreSQL binary numeric payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    scale == i32::MIN ==> out is None,
    out matches Some(bytes) ==> (scale != i32::MIN
        && bytes >= 8
        && bytes as int == ((if scale < 0 && has_nonzero { (-(scale as int)) / 4 } else { 0 }) + unscaled_len as int) * 2 + 8),
))]
pub(crate) fn numeric_binary_alloc_bound(
    unscaled_len: usize,
    scale: i32,
    has_nonzero: bool,
) -> Option<usize> {
    if scale == i32::MIN {
        return None;
    }
    let zero_groups_u32: u32 = if scale < 0 && has_nonzero {
        ((-scale) as u32) / 4u32
    } else {
        0u32
    };
    if (zero_groups_u32 as u64) > (usize::MAX as u64) {
        return None;
    }
    let zero_groups: usize = zero_groups_u32 as usize;
    if zero_groups > usize::MAX - unscaled_len {
        return None;
    }
    let groups = zero_groups + unscaled_len;
    if groups > (usize::MAX - 8) / 2 {
        return None;
    }
    Some(groups * 2 + 8)
}

/// Whether a signed integer fits within the PostgreSQL integer wire width (`2` = int2, `4` = int4, otherwise int8).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> if width_bytes == 2 {
        i16::MIN as i128 <= value && value <= i16::MAX as i128
    } else if width_bytes == 4 {
        i32::MIN as i128 <= value && value <= i32::MAX as i128
    } else {
        i64::MIN as i128 <= value && value <= i64::MAX as i128
    },
))]
pub(crate) fn integer_fits_pg_width(width_bytes: u8, value: i128) -> bool {
    if width_bytes == 2 {
        (i16::MIN as i128) <= value && value <= (i16::MAX as i128)
    } else if width_bytes == 4 {
        (i32::MIN as i128) <= value && value <= (i32::MAX as i128)
    } else {
        (i64::MIN as i128) <= value && value <= (i64::MAX as i128)
    }
}

/// Unpacks `(precision, scale)` from a PostgreSQL `numeric` type modifier `modifier >= 4`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some((precision, scale)) ==> (modifier >= 4
        && 0 <= precision && precision <= 0xffff
        && 0 <= scale && scale <= 0xffff
        && precision == ((modifier - 4) / 65536) % 65536
        && scale == (modifier - 4) % 65536),
    out is None <==> modifier < 4,
))]
pub(crate) fn pg_numeric_modifier_parts(modifier: i32) -> Option<(i32, i32)> {
    if modifier < 4 {
        return None;
    }
    let adjusted = modifier - 4;
    let precision = (adjusted / 65536) % 65536;
    let scale = adjusted % 65536;
    Some((precision, scale))
}

/// Whether an ISO interval component index strictly increases past the previous component index.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match previous {
        None => true,
        Some(prev) => prev < index,
    },
))]
pub(crate) fn interval_component_order_ok(previous: Option<usize>, index: usize) -> bool {
    match previous {
        None => true,
        Some(prev) => prev < index,
    }
}

/// Computes the inclusive element count `upper - lower + 1` of explicit `[lower:upper]` PostgreSQL text array bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(count) ==> (lower <= upper
        && count as int == (upper as int) - (lower as int) + 1),
    out is None <==> (lower > upper || (upper as int) - (lower as int) + 1 > usize::MAX as int),
))]
pub(crate) fn float_array_bounds_count(lower: i32, upper: i32) -> Option<usize> {
    if lower > upper {
        return None;
    }
    let span: i64 = (upper as i64) - (lower as i64) + 1i64;
    if (span as u64) > (usize::MAX as u64) {
        return None;
    }
    Some(span as usize)
}
