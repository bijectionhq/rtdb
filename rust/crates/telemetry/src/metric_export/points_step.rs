//! The size, the tags and the value that a metric has as a CloudWatch point.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The bit of a double that holds its sign.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const SIGN: u64 = 0x8000_0000_0000_0000;
/// The bits of positive infinity. Those of a number that is none are above them.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const INFINITY: u64 = 0x7ff0_0000_0000_0000;
/// The most dimensions of one CloudWatch datum.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MAX_TAGS: usize = 30;
/// What a tag costs beside its text.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const TAG_BYTES: usize = 64;

#[cfg(verus_keep_ghost)]
verus! {

/// The bits of a double without its sign. They stand in the order of the absolute values.
pub(crate) open spec fn size_of(bits: u64) -> u64 { if bits >= SIGN { (bits - SIGN) as u64 } else { bits } }

/// Zero stays zero, and any other size is brought between the two ends.
pub(crate) open spec fn brought(size: u64, lowest: u64, highest: u64) -> u64 {
    if size == 0 { 0 } else if size < lowest { lowest } else if size > highest { highest } else { size }
}

/// `size` with the sign of `bits`. There is one zero, without a sign.
pub(crate) open spec fn with_sign_of(bits: u64, size: u64) -> u64 {
    if bits >= SIGN && 0 < size < SIGN { (SIGN + size) as u64 } else { size }
}

}

/// The bytes of a name of two parts, unless a `usize` does not hold them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes == name + suffix,
    out is None <==> name + suffix > usize::MAX,
))]
pub(super) fn named_bytes(name: usize, suffix: usize) -> Option<usize> {
    if suffix <= usize::MAX - name { Some(name + suffix) } else { None }
}

/// The bytes of a point with one more tag, unless a `usize` does not hold them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes == point + key + value + TAG_BYTES,
    out is None <==> point + key + value + TAG_BYTES > usize::MAX,
))]
pub(super) fn tagged_bytes(point: usize, key: usize, value: usize) -> Option<usize> {
    if key > usize::MAX - point {
        return None;
    }
    let keyed = point + key;
    if value > usize::MAX - keyed {
        return None;
    }
    let valued = keyed + value;
    if TAG_BYTES > usize::MAX - valued { None } else { Some(valued + TAG_BYTES) }
}

/// Whether a tag goes with the point, after `taken` others. CloudWatch takes no blank value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !blank && taken < MAX_TAGS))]
pub(super) fn takes_tag(blank: bool, taken: usize) -> bool {
    !blank && taken < MAX_TAGS
}

/// The UTF-16 units that are left after a character of `size`. A character that does not fit ends the text.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(rest) ==> rest + size == left,
    out is None <==> size > left,
))]
pub(super) fn units_after(left: usize, size: usize) -> Option<usize> {
    if size > left { None } else { Some(left - size) }
}

/// Whether Java calls a character white space, by its code point and what Unicode says. Java adds four separators and leaves
/// out the spaces that do not break a line.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> 0x1c <= code <= 0x1f || (unicode && code != 0x85 && code != 0xa0 && code != 0x2007 && code != 0x202f),
))]
pub(super) fn java_white(code: u32, unicode: bool) -> bool {
    (0x1c <= code && code <= 0x1f) || (unicode && code != 0x85 && code != 0xa0 && code != 0x2007 && code != 0x202f)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> bits >= SIGN))]
fn is_negative(bits: u64) -> bool {
    bits >= SIGN
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == size_of(bits), out < SIGN))]
fn magnitude(bits: u64) -> u64 {
    if is_negative(bits) { bits - SIGN } else { bits }
}

/// Whether the bits are of no number. Such a value has no point.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> size_of(bits) > INFINITY))]
pub(super) fn is_no_number(bits: u64) -> bool {
    magnitude(bits) > INFINITY
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == brought(size, lowest, highest)))]
fn bounded(size: u64, lowest: u64, highest: u64) -> u64 {
    if size == 0 {
        0
    } else if size < lowest {
        lowest
    } else if size > highest {
        highest
    } else {
        size
    }
}

/// The bits of the value that CloudWatch takes for the one with `bits`, where `lowest` and `highest` are the bits of its
/// least and its greatest size.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == with_sign_of(bits, brought(size_of(bits), lowest, highest)),
))]
pub(super) fn clamped_bits(bits: u64, lowest: u64, highest: u64) -> u64 {
    let size = bounded(magnitude(bits), lowest, highest);
    if is_negative(bits) && 0 < size && size < SIGN { SIGN + size } else { size }
}

/// A meter without a value has no average and no maximum.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count > 0))]
pub(super) fn shows_extremes(count: i64) -> bool {
    count > 0
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_bits_are_judged_as_the_machine_judges_the_values() {
        let (lowest, highest) = (8.515920e-109_f64, 1.174271e108_f64);
        let values = [0.0, -0.0, 1.5, -1.5, lowest, -lowest, highest, -highest, 1e-300, -1e-300, 1e300, -1e300, f64::MIN_POSITIVE,
            f64::from_bits(1), f64::MAX, f64::INFINITY, f64::NEG_INFINITY, f64::NAN, -f64::NAN];
        for value in values {
            assert_eq!(is_no_number(value.to_bits()), value.is_nan(), "{value}");
            if value.is_nan() { continue; }
            let expected = if value == 0.0 { 0.0 } else { value.abs().clamp(lowest, highest).copysign(value) };
            assert_eq!(clamped_bits(value.to_bits(), lowest.to_bits(), highest.to_bits()), expected.to_bits(), "{value}");
        }
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Unit { None, Count, Milliseconds, Bytes, Seconds }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    maximum matches Some(ns) ==> out == ns,
    maximum is None ==> out == 0,
))]
pub(super) fn timer_maximum(maximum: Option<i64>) -> i64 {
    match maximum { Some(ns) => ns, None => 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match unit {
        Unit::None => out == none,
        Unit::Count => out == count,
        Unit::Milliseconds => out == millis,
        Unit::Bytes => out == bytes,
        Unit::Seconds => out == seconds,
    },
))]
pub(crate) fn standard_unit<T>(unit: Unit, none: T, count: T, millis: T, bytes: T, seconds: T) -> T {
    match unit {
        Unit::None => none,
        Unit::Count => count,
        Unit::Milliseconds => millis,
        Unit::Bytes => bytes,
        Unit::Seconds => seconds,
    }
}
