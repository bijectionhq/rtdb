//! How many digits the type of a decimal SUM has, and which times MIN and MAX refuse beside one another.
//!
//! The other parts of the type of a SUM are the common type of its inputs (`common_type`) and that it can be NULL
//! (`aggregate_absence`). The Verus area is `aggregate_inputs`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

#[verifier::opaque]
pub open spec fn tens(digits: nat) -> int
    decreases digits,
{
    if digits == 0 { 1 } else { 10 * tens((digits - 1) as nat) }
}

/// One more than the largest coefficient that a signed integer of the width holds.
pub open spec fn limit(bit_width: u16) -> int {
    if bit_width == 32 { 2_147_483_648int }
    else if bit_width == 64 { 9_223_372_036_854_775_808int }
    else if bit_width == 128 { 170_141_183_460_469_231_731_687_303_715_884_105_728int }
    else { 57_896_044_618_658_097_711_785_492_504_343_953_926_634_992_332_820_282_019_728_792_003_956_564_819_968int }
}

pub open spec fn is_width(bit_width: u16) -> bool { bit_width == 32 || bit_width == 64 || bit_width == 128 || bit_width == 256 }

/// Every coefficient of so many digits fits the width.
pub open spec fn holds(bit_width: u16, digits: int) -> bool { digits <= 0 || tens(digits as nat) <= limit(bit_width) }

proof fn tens_rise(few: nat, many: nat)
    requires few <= many,
    ensures 1 <= tens(few) <= tens(many),
    decreases many,
{
    reveal(tens);
    if few < many { tens_rise(few, (many - 1) as nat); }
    else if many > 0 { tens_rise((few - 1) as nat, (many - 1) as nat); }
}

pub open spec fn one(present: bool) -> int { if present { 1 } else { 0 } }

}

/// The digits of a decimal SUM over inputs of `precision` digits. A total can have more digits than each input, so it has
/// every digit that its width holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    is_width(bit_width) && holds(bit_width, precision as int) ==>
        out >= precision && holds(bit_width, out as int) && !holds(bit_width, out + 1),
    !(is_width(bit_width) && holds(bit_width, precision as int)) ==> out == precision,
))]
pub fn sum_digits(precision: i32, bit_width: u16) -> i32 {
    let most = match bit_width { 32 => 9, 64 => 18, 128 => 38, 256 => 76, _ => precision };
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal(tens);
        assert(tens(9) == 1_000_000_000 && tens(10) == 10_000_000_000) by (compute_only);
        assert(tens(18) == 1_000_000_000_000_000_000 && tens(19) == 10_000_000_000_000_000_000) by (compute_only);
        assert(tens(38) <= 170_141_183_460_469_231_731_687_303_715_884_105_728int) by (compute_only);
        assert(tens(39) > 170_141_183_460_469_231_731_687_303_715_884_105_728int) by (compute_only);
        assert(tens(76) <= 57_896_044_618_658_097_711_785_492_504_343_953_926_634_992_332_820_282_019_728_792_003_956_564_819_968int)
            by (compute_only);
        assert(tens(77) > 57_896_044_618_658_097_711_785_492_504_343_953_926_634_992_332_820_282_019_728_792_003_956_564_819_968int)
            by (compute_only);
        if is_width(bit_width) && precision > 0 {
            if precision <= most { tens_rise(precision as nat, most as nat); } else { tens_rise((most + 1) as nat, precision as nat); }
        }
    }
    if precision < most { most } else { precision }
}

/// Whether the inputs of a MIN or a MAX are of more than one of these kinds: days, local times and instants. They have a
/// common type, but one of them is refused beside another. The answer would show a day as its midnight, and an order between
/// an instant and one of the other two depends on the zone of the session.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (one(day) + one(local) + one(zoned) > 1)))]
pub fn mixes_clocks(day: bool, local: bool, zoned: bool) -> bool { day && (local || zoned) || local && zoned }

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    /// (Unrun.)
    #[test]
    fn a_sum_has_every_digit_of_its_width() {
        assert_eq!([(5, 32), (18, 64), (20, 128), (39, 256), (77, 256), (40, 128)].map(|(precision, width)| sum_digits(precision, width)), [9, 18, 38, 76, 77, 40]);
    }

    /// (Unrun.)
    #[test]
    fn one_kind_of_time_is_compared_alone() {
        assert!(![(false, false, false), (true, false, false), (false, true, false), (false, false, true)].iter().any(|&(day, local, zoned)| mixes_clocks(day, local, zoned)));
        assert!([(true, true, false), (true, false, true), (false, true, true), (true, true, true)].iter().all(|&(day, local, zoned)| mixes_clocks(day, local, zoned)));
    }
}
