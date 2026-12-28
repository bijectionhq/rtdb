//! Which form each field of a `tzdb.dat` takes, and how the word of a recurring rule divides into its fields.
//!
//! `verification/verus/w29_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The fields of the word that opens a recurring rule, each as it is stored but the day, which is stored 32 higher.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct RuleFields {
    pub(crate) month: u8,
    pub(crate) day: i8,
    pub(crate) weekday: u8,
    pub(crate) time: u8,
    pub(crate) definition: u8,
    pub(crate) standard: u8,
    pub(crate) before: u8,
    pub(crate) after: u8,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn day_of(bits: u32) -> int { (bits as int / 4_194_304) % 64 - 32 }

pub open spec fn time_of(bits: u32) -> int { (bits as int / 16_384) % 32 }

pub open spec fn standard_of(bits: u32) -> int { (bits as int / 16) % 256 }

pub open spec fn before_of(bits: u32) -> int { (bits as int / 4) % 4 }

pub open spec fn after_of(bits: u32) -> int { bits as int % 4 }

/// The value of a byte that is read as a signed one.
pub open spec fn signed(byte: u8) -> int { if byte < 128 { byte as int } else { byte as int - 256 } }

/// The full clock follows a rule whose time is this.
pub open spec fn clock_follows(time: int) -> bool { time == 31 }

/// The full offset follows a rule whose wall code is this.
pub open spec fn wall_follows(code: int) -> bool { code == 3 }

pub open spec fn midnight_after(time: int) -> bool { time == 24 }

}

/// The fields stand side by side from the highest bit to the lowest: 4, 6, 3, 5, 2, 8, 2 and 2 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.month as int == bits as int / 268_435_456,
        out.day as int == day_of(bits),
        out.weekday as int == (bits as int / 524_288) % 8,
        out.time as int == time_of(bits),
        out.definition as int == (bits as int / 4_096) % 4,
        out.standard as int == standard_of(bits),
        out.before as int == before_of(bits),
        out.after as int == after_of(bits),
))]
pub(crate) fn rule_fields(bits: u32) -> RuleFields {
    RuleFields {
        month: (bits / 268_435_456) as u8,
        day: ((bits / 4_194_304) % 64) as i8 - 32,
        weekday: ((bits / 524_288) % 8) as u8,
        time: ((bits / 16_384) % 32) as u8,
        definition: ((bits / 4_096) % 4) as u8,
        standard: ((bits / 16) % 256) as u8,
        before: ((bits / 4) % 4) as u8,
        after: (bits % 4) as u8,
    }
}

/// The quarter hours of a short offset. At 127 the offset follows as a whole word.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> byte == 127,
        out matches Some(code) ==> code as int == signed(byte),
))]
pub(crate) fn short_offset(byte: u8) -> Option<i8> {
    if byte == 127 {
        None
    } else if byte < 128 {
        Some(byte as i8)
    } else {
        Some((byte as i16 - 256) as i8)
    }
}

/// Whether the full second of a transition follows its first byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> first == 255,
))]
pub(crate) fn epoch_follows(first: u8) -> bool {
    first == 255
}

/// Whether the full clock of a rule follows its word.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> clock_follows(time as int),
))]
pub(crate) fn clock_is_word(time: u8) -> bool {
    time == 31
}

/// Whether the full standard offset of a rule follows its word.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> code == 255,
))]
pub(crate) fn standard_is_word(code: u8) -> bool {
    code == 255
}

/// Whether the full wall offset of a rule follows its word.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> wall_follows(code as int),
))]
pub(crate) fn wall_is_word(code: u8) -> bool {
    code == 3
}

/// Whether a rule takes effect at the midnight that ends its day.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> midnight_after(time as int),
))]
pub(crate) fn ends_day(time: u8) -> bool {
    time == 24
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> before != after,
))]
pub(crate) fn changes_offset(before: i32, after: i32) -> bool {
    before != after
}

/// Whether a tag is the one that the file and each of its rule records open with.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> tag == 1,
))]
pub(crate) fn opens_record(tag: u8) -> bool {
    tag == 1
}

/// Whether a record may hold as many recurring rules.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count <= 16,
))]
pub(crate) fn recurring_fit(count: u8) -> bool {
    count <= 16
}

/// Whether a list that may not be empty holds something.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count > 0,
))]
pub(crate) fn holds_one(count: usize) -> bool {
    count != 0
}

/// Whether a text of `length` bytes, all of them `graphic` or not, is an identifier.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> length > 0 && graphic,
))]
pub(crate) fn is_identifier(length: usize, graphic: bool) -> bool {
    length != 0 && graphic
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_fields_of_a_rule_are_its_bits() {
        for bits in [0, 1, u32::MAX, 0x8000_0000, 0x7fff_ffff, 0x1234_5678, 0xfedc_ba98, 0x0fc0_0000, 0x0007_c000] {
            let fields = rule_fields(bits);
            assert_eq!(u32::from(fields.month), bits >> 28);
            assert_eq!(fields.day, ((bits >> 22) & 63) as i8 - 32);
            assert_eq!(u32::from(fields.weekday), (bits >> 19) & 7);
            assert_eq!(u32::from(fields.time), (bits >> 14) & 31);
            assert_eq!(u32::from(fields.definition), (bits >> 12) & 3);
            assert_eq!(u32::from(fields.standard), (bits >> 4) & 255);
            assert_eq!(u32::from(fields.before), (bits >> 2) & 3);
            assert_eq!(u32::from(fields.after), bits & 3);
        }
    }

    #[test]
    fn a_short_offset_is_its_signed_byte() {
        for byte in 0..=u8::MAX {
            assert_eq!(short_offset(byte), (byte != 127).then_some(byte as i8));
        }
    }
}
