//! RTDB: which numbers of a stated type name a type.
//!
//! A schema message states its types as numbers, and none of them is trusted yet. `convert::checked_schema` asks these
//! rules before it builds a type, since the conversion itself asserts on a number that it does not know.
//! `verification/verus/decoder_types` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an integer has `bits` bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (bits == 8 || bits == 16 || bits == 32 || bits == 64)))]
pub(crate) fn integer(bits: i32) -> bool {
    bits == 8 || bits == 16 || bits == 32 || bits == 64
}

/// Whether run ends are integers of `bits` bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (signed && (bits == 16 || bits == 32 || bits == 64))))]
pub(crate) fn run_ends(bits: i32, signed: bool) -> bool {
    signed && (bits == 16 || bits == 32 || bits == 64)
}

/// Whether `unit` is one of the first `units` of its kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (0 <= unit < units)))]
pub(crate) fn known(unit: i16, units: i16) -> bool {
    0 <= unit && unit < units
}

/// Whether a time of day has `bits` bits in the unit `unit`: 32 for seconds and milliseconds, 64 for the finer ones.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (bits == 32 && 0 <= unit <= 1 || bits == 64 && 2 <= unit <= 3),
))]
pub(crate) fn time_of_day(bits: i32, unit: i16) -> bool {
    if bits == 32 { unit == 0 || unit == 1 } else { bits == 64 && (unit == 2 || unit == 3) }
}

/// Whether Arrow can hold a decimal of these numbers. Its precision and its scale each lie in one byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((bits == 32 || bits == 64 || bits == 128 || bits == 256) && 0 <= precision <= 255 && -128 <= scale <= 127),
))]
pub(crate) fn decimal(bits: i32, precision: i32, scale: i32) -> bool {
    (bits == 32 || bits == 64 || bits == 128 || bits == 256) && 0 <= precision && precision <= 255 && -128 <= scale && scale <= 127
}

/// Whether the values of a column can have the fixed size `stated`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (stated >= 0)))]
pub(crate) fn fixed_size(stated: i32) -> bool {
    stated >= 0
}

/// Whether a union that states no ids can have `legs` legs. They are numbered from zero, and an id is a byte from 0 to 127.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (legs <= 128)))]
pub(crate) fn numbered_legs(legs: usize) -> bool {
    legs <= 128
}

#[cfg(verus_keep_ghost)]
verus! {

/// Each leg has one id, no two have the same, and a type id can state each of them.
pub open spec fn names_each_leg(ids: Seq<i32>, legs: int) -> bool {
    &&& ids.len() == legs
    &&& forall|at: int| 0 <= at < ids.len() ==> 0 <= #[trigger] ids[at] < 128
    &&& forall|one: int, other: int| 0 <= one < other < ids.len() ==> #[trigger] ids[one] != #[trigger] ids[other]
}

}

/// Whether `ids` name the `legs` legs of a union.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == names_each_leg(ids@, legs as int)))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(crate) fn leg_ids(ids: &[i32], legs: usize) -> bool {
    if ids.len() != legs { return false; }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= ids.len(), ids.len() == legs,
            forall|k: int| 0 <= k < at ==> 0 <= #[trigger] ids@[k] < 128,
            forall|one: int, other: int| 0 <= one < other < at ==> #[trigger] ids@[one] != #[trigger] ids@[other],
        decreases ids.len() - at,
    ))]
    while at < ids.len() {
        let id = ids[at];
        if id < 0 || id >= 128 { return false; }
        let mut before = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                before <= at, at < ids.len(), id == ids@[at as int],
                forall|k: int| 0 <= k < before ==> #[trigger] ids@[k] != id,
            decreases at - before,
        ))]
        while before < at {
            if ids[before] == id { return false; }
            before += 1;
        }
        at += 1;
    }
    true
}

/// What a field states of its type. A parameter that belongs to another type, or that the message leaves out, is `None`.
pub(crate) struct Stated {
    /// The number of the type in `Type` of `Schema.fbs`.
    pub(crate) tag: u8,
    pub(crate) children: usize,
    pub(crate) integer_bits: Option<i32>,
    pub(crate) binary_width: Option<i32>,
    pub(crate) precision: Option<i16>,
    pub(crate) date: Option<i16>,
    pub(crate) time: Option<(i32, i16)>,
    pub(crate) timestamp: Option<i16>,
    pub(crate) interval: Option<i16>,
    pub(crate) duration: Option<i16>,
    pub(crate) list_size: Option<i32>,
    pub(crate) map: bool,
    pub(crate) decimal: Option<(i32, i32, i32)>,
    pub(crate) union_mode: Option<i16>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The types of `Schema.fbs` that a field can state, each with the children and the parameters that it takes.
pub(crate) open spec fn names_a_type(stated: Stated) -> bool {
    let tag = stated.tag;
    // Null, Binary, Utf8, Bool, Struct_, LargeBinary, LargeUtf8, BinaryView and Utf8View take none.
    ||| tag == 1 || tag == 4 || tag == 5 || tag == 6 || tag == 13 || tag == 19 || tag == 20 || tag == 23 || tag == 24
    // Int and FloatingPoint.
    ||| tag == 2 && stated.integer_bits is Some
        && ({ let bits = stated.integer_bits->0; bits == 8 || bits == 16 || bits == 32 || bits == 64 })
    ||| tag == 3 && stated.precision is Some && 0 <= stated.precision->0 < 3
    // Decimal.
    ||| tag == 7 && stated.decimal is Some
        && ({
            let (bits, precision, scale) = stated.decimal->0;
            (bits == 32 || bits == 64 || bits == 128 || bits == 256) && 0 <= precision <= 255 && -128 <= scale <= 127
        })
    // Date, Time, Timestamp, Interval and Duration.
    ||| tag == 8 && stated.date is Some && 0 <= stated.date->0 < 2
    ||| tag == 9 && stated.time is Some
        && ({ let (bits, unit) = stated.time->0; bits == 32 && 0 <= unit <= 1 || bits == 64 && 2 <= unit <= 3 })
    ||| tag == 10 && stated.timestamp is Some && 0 <= stated.timestamp->0 < 4
    ||| tag == 11 && stated.interval is Some && 0 <= stated.interval->0 < 3
    ||| tag == 18 && stated.duration is Some && 0 <= stated.duration->0 < 4
    // List, LargeList, ListView and LargeListView.
    ||| (tag == 12 || tag == 21 || tag == 25 || tag == 26) && stated.children == 1
    // Union, FixedSizeBinary, FixedSizeList, Map and RunEndEncoded.
    ||| tag == 14 && stated.union_mode is Some && 0 <= stated.union_mode->0 < 2
    ||| tag == 15 && stated.binary_width is Some && stated.binary_width->0 >= 0
    ||| tag == 16 && stated.children == 1 && stated.list_size is Some && stated.list_size->0 >= 0
    ||| tag == 17 && stated.children == 1 && stated.map
    ||| tag == 22 && stated.children == 2
}

}

/// Passes what holds, and refuses the rest as `what`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Ok <==> held))]
pub(crate) fn hold(held: bool, what: &'static str) -> Result<(), &'static str> {
    if held { Ok(()) } else { Err(what) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Err))]
fn absent() -> Result<(), &'static str> {
    Err("a type without its parameters")
}

/// Whether a unit that the message states is one of the first `units` of its kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Ok <==> unit is Some && 0 <= unit->0 < units))]
fn known_unit(unit: Option<i16>, units: i16, what: &'static str) -> Result<(), &'static str> {
    match unit {
        Some(unit) => hold(known(unit, units), what),
        None => absent(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Ok <==> size is Some && size->0 >= 0))]
fn known_size(size: Option<i32>, what: &'static str) -> Result<(), &'static str> {
    match size {
        Some(size) => hold(fixed_size(size), what),
        None => absent(),
    }
}

/// Whether a field states a type that Arrow has, with the parameters and the number of children that it takes. The error says what
/// it states in place of one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Ok <==> names_a_type(*stated)))]
pub(crate) fn stated_type(stated: &Stated) -> Result<(), &'static str> {
    let tag = stated.tag;
    let children = stated.children;
    if tag == 1 || tag == 4 || tag == 5 || tag == 6 || tag == 13 || tag == 19 || tag == 20 || tag == 23 || tag == 24 {
        return Ok(());
    }
    let wanted = if tag == 22 { 2 } else { 1 };
    let counted = tag == 12 || tag == 16 || tag == 17 || tag == 21 || tag == 22 || tag == 25 || tag == 26;
    if counted && children != wanted {
        return Err("a type with another number of children than it has");
    }
    if tag == 12 || tag == 21 || tag == 22 || tag == 25 || tag == 26 {
        return Ok(());
    }
    if tag == 2 {
        return match stated.integer_bits {
            Some(bits) => hold(integer(bits), "an integer of an unknown width"),
            None => absent(),
        };
    }
    if tag == 7 {
        return match stated.decimal {
            Some((bits, precision, scale)) => hold(decimal(bits, precision, scale), "an unknown decimal"),
            None => absent(),
        };
    }
    if tag == 9 {
        return match stated.time {
            Some((bits, unit)) => hold(time_of_day(bits, unit), "an unknown time of day"),
            None => absent(),
        };
    }
    if tag == 3 { return known_unit(stated.precision, 3, "an unknown precision"); }
    if tag == 8 { return known_unit(stated.date, 2, "an unknown unit"); }
    if tag == 10 { return known_unit(stated.timestamp, 4, "an unknown unit"); }
    if tag == 11 { return known_unit(stated.interval, 3, "an unknown unit"); }
    if tag == 18 { return known_unit(stated.duration, 4, "an unknown unit"); }
    if tag == 14 { return known_unit(stated.union_mode, 2, "an unknown union mode"); }
    if tag == 15 { return known_size(stated.binary_width, "a negative width"); }
    if tag == 16 { return known_size(stated.list_size, "a negative list size"); }
    if tag == 17 { return if stated.map { Ok(()) } else { absent() }; }
    Err("an unknown type")
}

/// Whether the one child of a map can hold its entries: a struct of a key and a value, where neither an entry nor a key is null.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> !dictionary && structure && children == 2 && !nullable && !nullable_key,
))]
pub(crate) fn map_entries(
    dictionary: bool,
    structure: bool,
    children: usize,
    nullable: bool,
    nullable_key: bool,
) -> Result<(), &'static str> {
    if dictionary || !structure || children != 2 {
        return Err("map entries that are no pair");
    }
    if nullable {
        return Err("nullable map entries");
    }
    hold(!nullable_key, "nullable map keys")
}

/// The bits of a time of day in the unit `unit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 <= unit < 4,
    ensures out == (if unit <= 1 { 32int } else { 64int }),
))]
pub(crate) fn time_bits(unit: i16) -> i32 {
    if unit <= 1 { 32 } else { 64 }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use crate::Type;

    fn stated(tag: Type, children: usize) -> Stated {
        Stated {
            tag: tag.0, children, integer_bits: None, binary_width: None, precision: None, date: None, time: None, timestamp: None,
            interval: None, duration: None, list_size: None, map: false, decimal: None, union_mode: None,
        }
    }

    #[test]
    fn a_type_has_the_children_and_the_parameters_that_it_takes() {
        for tag in [Type::Null, Type::Bool, Type::Binary, Type::BinaryView, Type::LargeBinary, Type::Utf8, Type::Utf8View, Type::LargeUtf8, Type::Struct_] {
            assert_eq!(stated_type(&stated(tag, 3)), Ok(()));
        }
        for tag in [Type::List, Type::LargeList, Type::ListView, Type::LargeListView] {
            assert!(stated_type(&stated(tag, 1)).is_ok() && stated_type(&stated(tag, 2)).is_err());
        }
        assert!(stated_type(&stated(Type::RunEndEncoded, 2)).is_ok() && stated_type(&stated(Type::RunEndEncoded, 1)).is_err());
        let parameters = Stated {
            integer_bits: Some(8), binary_width: Some(0), precision: Some(2), date: Some(1), time: Some((64, 3)), timestamp: Some(3),
            interval: Some(2), duration: Some(3), list_size: Some(0), map: true, decimal: Some((128, 38, 0)), union_mode: Some(1),
            ..stated(Type::NONE, 1)
        };
        assert!(stated_type(&parameters).is_err());
        for tag in [
            Type::Int, Type::FloatingPoint, Type::Decimal, Type::Date, Type::Time, Type::Timestamp, Type::Interval, Type::Duration,
            Type::Union, Type::FixedSizeBinary, Type::FixedSizeList, Type::Map,
        ] {
            assert_eq!(stated_type(&Stated { tag: tag.0, ..parameters }), Ok(()), "{tag:?}");
            assert_eq!(stated_type(&stated(tag, 1)), absent(), "{tag:?}");
        }
        assert!(stated_type(&Stated { tag: Type::LargeListView.0 + 1, ..parameters }).is_err());
    }

    #[test]
    fn a_map_has_keys_that_are_never_null() {
        assert_eq!(map_entries(false, true, 2, false, false), Ok(()));
        assert!(map_entries(true, true, 2, false, false).is_err() && map_entries(false, false, 2, false, false).is_err());
        assert!(map_entries(false, true, 1, false, false).is_err() && map_entries(false, true, 2, true, false).is_err());
        assert!(map_entries(false, true, 2, false, true).is_err());
        assert!((0..4).all(|unit| time_of_day(time_bits(unit), unit)));
    }

    #[test]
    fn a_number_that_names_no_type_is_refused() {
        assert!(integer(8) && integer(64) && !integer(7) && !integer(128) && !integer(-8));
        assert!(run_ends(16, true) && !run_ends(8, true) && !run_ends(32, false));
        assert!(known(0, 2) && known(1, 2) && !known(2, 2) && !known(-1, 2));
        assert!(time_of_day(32, 0) && time_of_day(64, 3) && !time_of_day(32, 2) && !time_of_day(64, 1) && !time_of_day(16, 0));
        assert!(decimal(128, 38, -128) && !decimal(128, 256, 0) && !decimal(128, 38, 128) && !decimal(16, 4, 0));
        assert!(fixed_size(0) && !fixed_size(-1) && numbered_legs(128) && !numbered_legs(129));
    }

    #[test]
    fn the_ids_of_a_union_name_each_leg_once() {
        assert!(leg_ids(&[], 0) && leg_ids(&[5, 0, 127], 3));
        assert!(!leg_ids(&[0], 2) && !leg_ids(&[0, 1], 1));
        assert!(!leg_ids(&[0, 1, 0], 3) && !leg_ids(&[128], 1) && !leg_ids(&[256], 1) && !leg_ids(&[-1], 1));
    }
}
