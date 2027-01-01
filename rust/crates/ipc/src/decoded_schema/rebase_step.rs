//! Which columns of a slice must be moved to zero before a stream carries them.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::column_type::ColumnKind;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::decoded_schema_step::{list_may_be_empty, union_may_be_empty};

/// Whether the offsets or runs of a column must be moved to zero before a stream carries it.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy)]
pub(crate) enum Rebase {
    Never,
    Now,
    /// The children decide, as columns below a list or ones that can have no rows.
    Below { in_list: bool, may_be_empty: bool },
}

/// A list cuts its child, so a union below one is always moved. Runs are moved where no run may cover a row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Now <==> (kind is Union && in_list) || (kind is RunEnds && may_be_empty),
    out is Below <==> !(out is Now) && (kind is Union || kind is RunEnds || kind is Struct || kind is Dictionary || kind is Map
        || kind is List || kind is LargeList || kind is FixedSizeList || kind is ListView || kind is LargeListView),
    out matches Rebase::Below { in_list: below, .. } ==> (below <==> !(kind is Dictionary)
        && (in_list || kind is List || kind is LargeList || kind is Map || kind is FixedSizeList)),
    out matches Rebase::Below { may_be_empty: below, .. } ==> (below <==> match kind {
        ColumnKind::Struct => may_be_empty,
        ColumnKind::Union { dense } => may_be_empty || dense,
        ColumnKind::FixedSizeList(width) => may_be_empty || width == 0,
        ColumnKind::RunEnds(_) => false,
        _ => true,
    }),
))]
pub(crate) fn rebase_rule(kind: ColumnKind, in_list: bool, may_be_empty: bool) -> Rebase {
    match kind {
        ColumnKind::Union { dense } =>
            if in_list { Rebase::Now } else { Rebase::Below { in_list, may_be_empty: union_may_be_empty(may_be_empty, dense) } },
        ColumnKind::RunEnds(_) => if may_be_empty { Rebase::Now } else { Rebase::Below { in_list, may_be_empty: false } },
        ColumnKind::Struct => Rebase::Below { in_list, may_be_empty },
        ColumnKind::List | ColumnKind::LargeList | ColumnKind::Map { .. } => Rebase::Below { in_list: true, may_be_empty: true },
        ColumnKind::FixedSizeList(width) => Rebase::Below { in_list: true, may_be_empty: list_may_be_empty(may_be_empty, width) },
        ColumnKind::ListView | ColumnKind::LargeListView => Rebase::Below { in_list, may_be_empty: true },
        ColumnKind::Dictionary(_) => Rebase::Below { in_list: false, may_be_empty: true },
        ColumnKind::Null | ColumnKind::Boolean | ColumnKind::Int8 | ColumnKind::Int16 | ColumnKind::Int32 | ColumnKind::Int64
            | ColumnKind::UInt8 | ColumnKind::UInt16 | ColumnKind::UInt32 | ColumnKind::UInt64
            | ColumnKind::Float16 | ColumnKind::Float32 | ColumnKind::Float64 | ColumnKind::Timestamp { .. }
            | ColumnKind::Date32 | ColumnKind::Date64 | ColumnKind::Time32(_) | ColumnKind::Time64(_)
            | ColumnKind::Duration(_) | ColumnKind::Interval(_) | ColumnKind::Decimal32(..) | ColumnKind::Decimal64(..)
            | ColumnKind::Decimal128(..) | ColumnKind::Decimal256(..) | ColumnKind::Binary | ColumnKind::FixedSizeBinary(_)
            | ColumnKind::LargeBinary | ColumnKind::BinaryView | ColumnKind::Utf8 | ColumnKind::LargeUtf8
            | ColumnKind::Utf8View => Rebase::Never,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use rtdb_storage_encoding::column_type::EndWidth;

    use super::*;

    #[test]
    fn a_union_moves_below_a_list_and_runs_move_without_rows() {
        let runs = ColumnKind::RunEnds(EndWidth::Int32);
        assert!(matches!(rebase_rule(ColumnKind::Union { dense: false }, true, false), Rebase::Now));
        assert!(matches!(rebase_rule(ColumnKind::Union { dense: true }, false, false), Rebase::Below { in_list: false, may_be_empty: true }));
        assert!(matches!(rebase_rule(runs, false, true), Rebase::Now));
        assert!(matches!(rebase_rule(runs, true, false), Rebase::Below { in_list: true, may_be_empty: false }));
        assert!(matches!(rebase_rule(ColumnKind::FixedSizeList(0), false, false), Rebase::Below { in_list: true, may_be_empty: true }));
        assert!(matches!(rebase_rule(ColumnKind::Int64, true, true), Rebase::Never));
    }
}
