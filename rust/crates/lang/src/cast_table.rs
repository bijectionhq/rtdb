//! Which cast exists between two scalar types, and whether it can refuse a value.
//!
//! The planner reads the table to know that a cast has a value for every row, and execution reads it before it converts a
//! value, so neither takes a pair that the other does not know. NULL is no kind: every cast gives NULL for it.
//! `verification/verus/cast_table` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coercion::Width;
use rtdb_storage_encoding::widening::widens;

#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::coercion::{fits, most};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A scalar type, as far as a cast tells two of them apart.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Bool,
    Signed(Width),
    Unsigned(Width),
    /// A float of 16 bits, which no cast makes of another type.
    HalfFloat,
    Float,
    Decimal,
    Text,
    Binary,
    /// A binary of one length, which no cast makes of another type.
    FixedBinary,
    Date,
    Timestamp,
    Time,
    Duration,
    Interval,
    Keyword,
    Uuid,
    Uri,
    /// The number of a catalog object: an oid, a regclass or a regproc, each a signed integer of 32 bits.
    Object,
}

/// Preserve both the integer range and the signedness supplied by the storage projection.
#[cfg_attr(verus_keep_ghost, verus_spec(kind => ensures
    signed ==> kind == Kind::Signed(width),
    !signed ==> kind == Kind::Unsigned(width),
))]
pub(crate) fn integer_kind(width: Width, signed: bool) -> Kind {
    if signed { Kind::Signed(width) } else { Kind::Unsigned(width) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(kind =>
    requires !(duration && interval),
    ensures
        duration ==> kind == Some(Kind::Duration),
        interval ==> kind == Some(Kind::Interval),
        kind is None <==> (!duration && !interval),
))]
pub(crate) fn span_kind(duration: bool, interval: bool) -> Option<Kind> {
    if duration { Some(Kind::Duration) }
    else if interval { Some(Kind::Interval) }
    else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn cast_classes_preserve_integer_ranges_and_distinguish_spans() {
    for width in [Width::W8, Width::W16, Width::W32, Width::W64] {
        assert_eq!(integer_kind(width, true), Kind::Signed(width));
        assert_eq!(integer_kind(width, false), Kind::Unsigned(width));
    }
    assert_eq!(span_kind(true, false), Some(Kind::Duration));
    assert_eq!(span_kind(false, true), Some(Kind::Interval));
    assert_eq!(span_kind(false, false), None);
}

/// What a cast does to the values of its source type.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cast {
    /// There is none: every value is refused.
    Missing,
    /// A value can be refused, or it is not known that none is.
    Checked,
    /// Every value has one of the target type.
    Total,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `value` is a number of the kind `kind`. Truth values are the numbers 0 and 1.
pub open spec fn is_number_of(kind: Kind, value: int) -> bool {
    match kind {
        Kind::Bool => 0 <= value <= 1,
        Kind::Signed(width) => fits(value, width),
        Kind::Unsigned(width) => 0 <= value <= 2 * most(width) + 1,
        Kind::Object => fits(value, Width::W32),
        _ => false,
    }
}

/// The kinds whose values are whole numbers of a fixed range.
pub open spec fn is_whole(kind: Kind) -> bool { kind is Bool || kind is Signed || kind is Unsigned || kind is Object }

/// The least and the greatest number of a kind of whole numbers.
pub open spec fn least(kind: Kind) -> int {
    match kind {
        Kind::Signed(width) => -most(width) - 1,
        Kind::Object => -most(Width::W32) - 1,
        _ => 0,
    }
}

pub open spec fn greatest(kind: Kind) -> int {
    match kind {
        Kind::Bool => 1,
        Kind::Signed(width) => most(width),
        Kind::Unsigned(width) => 2 * most(width) + 1,
        Kind::Object => most(Width::W32),
        _ => 0,
    }
}

/// The kinds of numbers that a cast reads as such.
pub open spec fn is_numeric(kind: Kind) -> bool { kind is Signed || kind is Unsigned || kind is Float || kind is Decimal }

/// Whether a cast of `from` to `to` exists.
pub open spec fn exists_cast(from: Kind, to: Kind) -> bool {
    from == to || match to {
        Kind::Bool => from is Signed || from is Unsigned || from is Text,
        Kind::Signed(_) | Kind::Unsigned(_) | Kind::Object => is_whole(from) || is_numeric(from) || from is Text,
        Kind::Float => is_numeric(from) || from is HalfFloat || from is Text,
        Kind::Decimal => is_numeric(from) || from is Text,
        Kind::Text => !(from is HalfFloat || from is Duration || from is Interval),
        Kind::Binary => from is FixedBinary || from is Uuid || from is Text,
        Kind::Uuid => from is Binary || from is FixedBinary || from is Text,
        Kind::Date => from is Timestamp || from is Text,
        Kind::Timestamp => from is Date || from is Text,
        Kind::Time => from is Timestamp || from is Text,
        Kind::Duration => from is Float || from is Text,
        Kind::Interval => from is Duration || from is Text,
        Kind::Keyword | Kind::Uri => from is Text,
        Kind::HalfFloat | Kind::FixedBinary => false,
    }
}

/// The numbers that a row may hold where its plan says `planned`. Arithmetic over integers of any width is exact up to BIGINT
/// (`integer_result`), and its type is judged only where the value leaves, so a row can hold a longer number than its type.
pub open spec fn row_holds(planned: Kind, value: int) -> bool {
    is_number_of(planned, value) || (planned is Signed || planned is Unsigned) && fits(value, Width::W64)
}

/// Law CAST-TABLE-1. Between whole numbers a cast is total exactly where the target holds the least and the greatest number
/// of the source, and it then holds every one between them.
pub proof fn a_total_cast_holds_each_number(from: Kind, to: Kind, value: int)
    requires
        is_whole(from),
        is_whole(to),
        least(to) <= least(from),
        greatest(from) <= greatest(to),
        is_number_of(from, value),
    ensures
        is_number_of(to, value),
{
}

/// Law CAST-TABLE-2. A cast between whole numbers that is not total has a value to refuse, so the table calls none of them
/// checked without a reason.
pub proof fn a_checked_cast_has_a_number_to_refuse(from: Kind, to: Kind)
    requires
        is_whole(from),
        is_whole(to),
        !(least(to) <= least(from) && greatest(from) <= greatest(to)),
    ensures
        exists|value: int| is_number_of(from, value) && !is_number_of(to, value),
{
    if least(from) < least(to) {
        assert(is_number_of(from, least(from)) && !is_number_of(to, least(from)));
    } else {
        assert(is_number_of(from, greatest(from)) && !is_number_of(to, greatest(from)));
    }
}

}

/// The cast of a value of the kind `from` to the kind `to`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Missing <==> !exists_cast(from, to),
    // A number is total where the target holds its whole range. To a truth value it always is, because only zero is false.
    is_whole(from) && is_whole(to) && !(to is Bool) && out is Total ==> least(to) <= least(from) && greatest(from) <= greatest(to),
    is_whole(from) && is_whole(to) && !(to is Bool) && out is Checked ==> !(least(to) <= least(from) && greatest(from) <= greatest(to)),
    to is Bool && (from is Signed || from is Unsigned) ==> out is Total,
    // Text can say anything.
    from is Text && !(to is Text) && out is Total ==> false,
    out is Total ==> is_whole(from) || from == to || (from is Uuid && (to is Text || to is Binary)) || (from is FixedBinary && to is Binary),
    // A tick can leave the range of its unit, a number that of a decimal or a REAL, and a binary can have another length.
    to is Date || to is Timestamp || to is Time || to is Duration || to is Interval || to is Decimal || to is Float || to is FixedBinary
        ==> !(out is Total),
))]
pub fn cast_of(from: Kind, to: Kind) -> Cast {
    match to {
        Kind::Bool => match from {
            Kind::Bool | Kind::Signed(_) | Kind::Unsigned(_) => Cast::Total,
            Kind::Text => Cast::Checked,
            _ => Cast::Missing,
        },
        Kind::Signed(wide) => to_signed(from, wide),
        Kind::Object => to_signed(from, Width::W32),
        Kind::Unsigned(wide) => match from {
            Kind::Bool => Cast::Total,
            Kind::Unsigned(narrow) => if widens(narrow, wide) { Cast::Total } else { Cast::Checked },
            Kind::Signed(_) | Kind::Object | Kind::Float | Kind::Decimal | Kind::Text => Cast::Checked,
            _ => Cast::Missing,
        },
        Kind::Float => match from {
            Kind::Signed(_) | Kind::Unsigned(_) | Kind::HalfFloat | Kind::Float | Kind::Decimal | Kind::Text => Cast::Checked,
            _ => Cast::Missing,
        },
        Kind::Decimal => match from {
            Kind::Signed(_) | Kind::Unsigned(_) | Kind::Float | Kind::Decimal | Kind::Text => Cast::Checked,
            _ => Cast::Missing,
        },
        Kind::Text => match from {
            Kind::Bool | Kind::Signed(_) | Kind::Unsigned(_) | Kind::Text | Kind::Uuid => Cast::Total,
            Kind::HalfFloat | Kind::Duration | Kind::Interval => Cast::Missing,
            _ => Cast::Checked,
        },
        Kind::Binary => match from {
            Kind::Binary | Kind::FixedBinary | Kind::Uuid => Cast::Total,
            Kind::Text => Cast::Checked,
            _ => Cast::Missing,
        },
        Kind::Uuid => match from {
            Kind::Uuid => Cast::Total,
            Kind::Binary | Kind::FixedBinary | Kind::Text => Cast::Checked,
            _ => Cast::Missing,
        },
        Kind::Date => match from {
            Kind::Date | Kind::Timestamp | Kind::Text => Cast::Checked,
            _ => Cast::Missing,
        },
        Kind::Timestamp => match from {
            Kind::Date | Kind::Timestamp | Kind::Text => Cast::Checked,
            _ => Cast::Missing,
        },
        Kind::Time => match from {
            Kind::Time | Kind::Timestamp | Kind::Text => Cast::Checked,
            _ => Cast::Missing,
        },
        Kind::Duration => match from {
            Kind::Duration | Kind::Float | Kind::Text => Cast::Checked,
            _ => Cast::Missing,
        },
        Kind::Interval => match from {
            Kind::Interval | Kind::Duration | Kind::Text => Cast::Checked,
            _ => Cast::Missing,
        },
        Kind::Keyword => match from {
            Kind::Keyword => Cast::Total,
            Kind::Text => Cast::Checked,
            _ => Cast::Missing,
        },
        Kind::Uri => match from {
            Kind::Uri => Cast::Total,
            Kind::Text => Cast::Checked,
            _ => Cast::Missing,
        },
        Kind::HalfFloat => match from { Kind::HalfFloat => Cast::Total, _ => Cast::Missing },
        Kind::FixedBinary => match from { Kind::FixedBinary => Cast::Checked, _ => Cast::Missing },
    }
}

/// The cast to an interval with a qualifier, such as `DAY TO SECOND`. It also takes a whole number, which counts in the unit of
/// the qualifier.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Missing <==> !(exists_cast(from, Kind::Interval) || from is Signed || from is Unsigned),
    !(out is Total),
))]
pub fn qualified_interval_of(from: Kind) -> Cast {
    match from {
        Kind::Signed(_) | Kind::Unsigned(_) => Cast::Checked,
        _ => cast_of(from, Kind::Interval),
    }
}

/// Whether a cast to `to` has a value for every row of an expression that is planned as `planned`. The type of an integer
/// does not bound its row, so a cast of one to INTEGER can refuse a row although the plan says INTEGER.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out && is_whole(planned) && is_whole(to) && !(to is Bool) ==> forall|value: int| #[trigger] row_holds(planned, value) ==> is_number_of(to, value),
    planned is Signed && to == Kind::Signed(Width::W64) ==> out,
    out ==> exists_cast(planned, to),
))]
pub fn is_total_for_rows(planned: Kind, to: Kind) -> bool {
    match planned {
        Kind::Signed(_) | Kind::Unsigned(_) => is_total(planned, to) && is_total(Kind::Signed(Width::W64), to),
        _ => is_total(planned, to),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> exists_cast(from, to),
    is_whole(from) && is_whole(to) && !(to is Bool) ==> out == (least(to) <= least(from) && greatest(from) <= greatest(to)),
))]
fn is_total(from: Kind, to: Kind) -> bool {
    match cast_of(from, to) {
        Cast::Total => true,
        Cast::Checked | Cast::Missing => false,
    }
}

/// The cast to a signed integer of the width `wide`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Missing <==> !(is_whole(from) || is_numeric(from) || from is Text),
    out is Total <==> is_whole(from) && -most(wide) - 1 <= least(from) && greatest(from) <= most(wide),
))]
fn to_signed(from: Kind, wide: Width) -> Cast {
    let total = match from {
        Kind::Bool => true,
        Kind::Signed(narrow) => widens(narrow, wide),
        Kind::Object => widens(Width::W32, wide),
        // The signed type has to be the longer one.
        Kind::Unsigned(narrow) => !widens(wide, narrow),
        Kind::Float | Kind::Decimal | Kind::Text => false,
        _ => return Cast::Missing,
    };
    if total { Cast::Total } else { Cast::Checked }
}
