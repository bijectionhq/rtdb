//! A null column fits every reader.
//! Other columns need a supported physical kind and the same kind for any declared type.

#![allow(unexpected_cfgs)]

use crate::key_kind::{KeyKind, of_column};
use rtdb_storage_encoding::{column_type::ColumnKind, logical::TimeUnit};
#[cfg(verus_keep_ghost)]
use {crate::key_kind::keyed, rtdb_storage_encoding::{logical::ScalarType, scalar_table::plain}, vstd::prelude::*};

/// Outer absence declines the direct path.
/// Inner absence binds an all-null array without inventing a key kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == Some(None)) <==> column is Null,
    out matches Some(Some(_)) ==> exists|s: ScalarType| #[trigger] plain(column, s),
    forall|s: ScalarType| #[trigger] plain(column, s) ==> out == match keyed(s) {
        Some(kind) => Some(Some(kind)),
        None => None,
    },
))]
pub(super) fn physical(column: ColumnKind) -> Option<Option<KeyKind>> {
    match column {
        ColumnKind::Null => Some(None),
        _ => match of_column(column) {
            Some(kind) => Some(Some(kind)),
            None => None,
        },
    }
}

/// The declared type is present here, so an unsupported type refuses the direct path.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> declared == Some(kind)))]
pub(super) fn agrees(kind: KeyKind, declared: Option<KeyKind>) -> bool {
    match (kind, declared) {
        (KeyKind::I64, Some(KeyKind::I64))
        | (KeyKind::Bool, Some(KeyKind::Bool))
        | (KeyKind::Utf8, Some(KeyKind::Utf8))
        | (KeyKind::Binary, Some(KeyKind::Binary))
        | (KeyKind::Instant(TimeUnit::Second), Some(KeyKind::Instant(TimeUnit::Second)))
        | (KeyKind::Instant(TimeUnit::Millisecond), Some(KeyKind::Instant(TimeUnit::Millisecond)))
        | (KeyKind::Instant(TimeUnit::Microsecond), Some(KeyKind::Instant(TimeUnit::Microsecond)))
        | (KeyKind::Instant(TimeUnit::Nanosecond), Some(KeyKind::Instant(TimeUnit::Nanosecond))) => true,
        _ => false,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use rtdb_storage_encoding::column_type::TimeUnit as Unit;

    #[test]
    fn only_a_null_column_can_bind_without_a_kind() {
        assert_eq!(physical(ColumnKind::Null), Some(None));
        assert_eq!(physical(ColumnKind::Int32), None);
        assert_eq!(physical(ColumnKind::Timestamp { unit: Unit::Second, zoned: false }), None);
        assert!(!agrees(KeyKind::Utf8, None));
        assert!(!agrees(KeyKind::Utf8, Some(KeyKind::Binary)));
    }

    #[test]
    fn an_instant_keeps_its_physical_tick_width() {
        let clocks = [
            (Unit::Second, TimeUnit::Second),
            (Unit::Millisecond, TimeUnit::Millisecond),
            (Unit::Microsecond, TimeUnit::Microsecond),
            (Unit::Nanosecond, TimeUnit::Nanosecond),
        ];
        for (unit, expected) in clocks {
            let kind = physical(ColumnKind::Timestamp { unit, zoned: true }).unwrap().unwrap();
            for (_, declared) in clocks {
                assert_eq!(agrees(kind, Some(KeyKind::Instant(declared))), expected == declared);
            }
        }
    }
}
