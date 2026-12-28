//! Which columns hold keys that are read as they lie, and what their cells stand for.
//!
//! [`of_type`] gives the kind of a key from its declared type and [`of_column`] from its column. By the table of columns and
//! types (`rtdb_storage_encoding::scalar_table`) both give one answer for a column and the type of its values, so a grouping that was
//! planned by type and read by column compares the cells it was planned for. Law KEY-KIND-1 in Verus area `key_kind`: two
//! types of one kind differ at most in the name of a time zone, so equal cells are equal keys.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::column_type::{self, ColumnKind};
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::scalar_table::plain;
use rtdb_storage_encoding::logical::{ScalarType, TimeUnit};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the cells of a key column stand for.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum KeyKind {
    I64,
    /// A timestamp with a time zone.
    Instant(TimeUnit),
    Bool,
    Utf8,
    Binary,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn keyed(scalar: ScalarType) -> Option<KeyKind> {
    match scalar {
        ScalarType::I64 => Some(KeyKind::I64),
        ScalarType::Bool => Some(KeyKind::Bool),
        ScalarType::Utf8 => Some(KeyKind::Utf8),
        ScalarType::Binary => Some(KeyKind::Binary),
        ScalarType::Timestamp { unit, timezone } => if timezone is Some { Some(KeyKind::Instant(unit)) } else { None },
        _ => None,
    }
}

} // verus!

/// The kind of a key of the type `scalar`. `None` for one that takes the general path.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == keyed(*scalar)))]
pub fn of_type(scalar: &ScalarType) -> Option<KeyKind> {
    match scalar {
        ScalarType::I64 => Some(KeyKind::I64),
        ScalarType::Bool => Some(KeyKind::Bool),
        ScalarType::Utf8 => Some(KeyKind::Utf8),
        ScalarType::Binary => Some(KeyKind::Binary),
        ScalarType::Timestamp { unit, timezone } => if timezone.is_some() { Some(KeyKind::Instant(*unit)) } else { None },
        _ => None,
    }
}

/// The kind of the keys in a column without an extension name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|scalar: ScalarType| #[trigger] plain(column, scalar) ==> out == keyed(scalar),
    out is Some ==> exists|scalar: ScalarType| #[trigger] plain(column, scalar),
))]
pub fn of_column(column: ColumnKind) -> Option<KeyKind> {
    let kind = match column {
        ColumnKind::Int64 => KeyKind::I64,
        ColumnKind::Boolean => KeyKind::Bool,
        ColumnKind::Utf8 => KeyKind::Utf8,
        ColumnKind::Binary => KeyKind::Binary,
        ColumnKind::Timestamp { unit, zoned: true } => KeyKind::Instant(match unit {
            column_type::TimeUnit::Second => TimeUnit::Second,
            column_type::TimeUnit::Millisecond => TimeUnit::Millisecond,
            column_type::TimeUnit::Microsecond => TimeUnit::Microsecond,
            column_type::TimeUnit::Nanosecond => TimeUnit::Nanosecond,
        }),
        _ => return None,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        match kind {
            KeyKind::I64 => assert(plain(column, ScalarType::I64)),
            KeyKind::Bool => assert(plain(column, ScalarType::Bool)),
            KeyKind::Utf8 => assert(plain(column, ScalarType::Utf8)),
            KeyKind::Binary => assert(plain(column, ScalarType::Binary)),
            KeyKind::Instant(unit) => {
                let zone: Option<String> = Some(arbitrary());
                assert(plain(column, ScalarType::Timestamp { unit, timezone: zone }));
            },
        }
    }
    Some(kind)
}
