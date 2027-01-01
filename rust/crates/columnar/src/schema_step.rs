//! Arrow union cardinality, nullability and physical field constraints.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn dense(non_null: usize) -> bool { non_null >= 2 }
pub open spec fn has_null(total: usize, non_null: usize) -> bool { total != non_null }
pub open spec fn count(total: usize, nullable: bool) -> int {
    if nullable && total > 0 { total - 1 } else { total as int }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (legs <= 127),
))]
pub(crate) fn union_fits(legs: usize) -> bool {
    legs <= 127
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == dense(non_null),
))]
pub(crate) fn needs_union(non_null: usize) -> bool {
    non_null > 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == has_null(total, non_null),
))]
pub(crate) fn null_leg(total: usize, non_null: usize) -> bool {
    total != non_null
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (size >= 0),
))]
pub(crate) fn valid_list_size(size: i32) -> bool {
    size >= 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nullable && dense),
))]
pub(crate) fn clear_key_nullability(nullable: bool, dense: bool) -> bool {
    nullable && dense
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!empty && !encoded),
))]
pub(crate) fn run_value(empty: bool, encoded: bool) -> bool {
    !empty && !encoded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if size <= i32::MAX { Some(size as i32) } else { None },
))]
pub(crate) fn binary_width(size: u32) -> Option<i32> {
    if size <= i32::MAX as u32 { Some(size as i32) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!nullable && !key_null && key@ == "key"@ && value@ == "value"@),
))]
pub(crate) fn map_layout(nullable: bool, key_null: bool, key: &str, value: &str) -> bool {
    !nullable && !key_null && key == "key" && value == "value"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nullable && !null_type),
))]
pub(crate) fn wrap_nullable(nullable: bool, null_type: bool) -> bool {
    nullable && !null_type
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == count(total, nullable),
))]
pub(crate) fn non_null_count(total: usize, nullable: bool) -> usize {
    if nullable && total != 0 { total - 1 } else { total }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nullable || empty),
))]
pub(crate) fn initial_null(nullable: bool, empty: bool) -> bool {
    nullable || empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nullable == seen_null && distinct == expected),
))]
pub(crate) fn same_legs(nullable: bool, seen_null: bool, distinct: usize, expected: usize) -> bool {
    nullable == seen_null && distinct == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!nullable && !end_null && ends@ == "run_ends"@ && values@ == "values"@),
))]
pub(crate) fn run_layout(nullable: bool, end_null: bool, ends: &str, values: &str) -> bool {
    !nullable && !end_null && ends == "run_ends" && values == "values"
}

/// How a struct array is built from its children, or the length that disagrees with that of the struct.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StructBuild {
    /// The struct has neither fields nor children, so only its length is stored.
    Empty,
    /// The children go through the array data builder.
    ByData,
    /// The children go straight into the struct array.
    Direct,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StructFault {
    WrongNulls(usize),
    WrongChild(usize),
}

/// Chooses how to build a struct of `length` rows with `fields` fields, whose first child has `first` rows and whose validity has `nulls` rows.
/// `by_data` says that a child is run-end encoded or a union.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match first {
            Some(found) => if found != length { out == Err(StructFault::WrongChild(found)) }
                else { out == Ok(if by_data { StructBuild::ByData } else { StructBuild::Direct }) },
            None => fields != 0 ==> out == Ok(if by_data { StructBuild::ByData } else { StructBuild::Direct }),
        },
        first is None && fields == 0 ==> match nulls {
            Some(found) => out == (if found == length { Ok(StructBuild::Empty) } else { Err(StructFault::WrongNulls(found)) }),
            None => out == Ok(StructBuild::Empty),
        },
))]
pub(crate) fn struct_build(fields: usize, first: Option<usize>, length: usize, nulls: Option<usize>, by_data: bool) -> Result<StructBuild, StructFault> {
    if let Some(found) = first {
        if found != length { return Err(StructFault::WrongChild(found)); }
    } else if fields == 0 {
        return match nulls {
            Some(found) if found != length => Err(StructFault::WrongNulls(found)),
            _ => Ok(StructBuild::Empty),
        };
    }
    Ok(if by_data { StructBuild::ByData } else { StructBuild::Direct })
}

/// Arrow's direct constructor cannot represent these children under the declared field.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (run || union_child || (null && !nullable)),
))]
pub(crate) fn needs_array_data(run: bool, union_child: bool, null: bool, nullable: bool) -> bool {
    run || union_child || (null && !nullable)
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum UnionLayout { TooWide, Normalize, Dense(bool) }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        total > 127 ==> out is TooWide,
        total <= 127 && non_null < 2 ==> out is Normalize,
        total <= 127 && non_null >= 2 ==> out == UnionLayout::Dense(total != non_null),
))]
pub(crate) fn union_layout(total: usize, non_null: usize) -> UnionLayout {
    if !union_fits(total) { return UnionLayout::TooWide; }
    if !needs_union(non_null) { return UnionLayout::Normalize; }
    UnionLayout::Dense(null_leg(total, non_null))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == if sorted { "map-sorted"@ } else { "map-unsorted"@ },
))]
pub(crate) fn map_name(sorted: bool) -> &'static str {
    if sorted { "map-sorted" } else { "map-unsorted" }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == if map { "entries"@ } else { "$data$"@ },
))]
pub(crate) fn item_name(map: bool) -> &'static str {
    if map { "entries" } else { "$data$" }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (width == 2 && range),
))]
pub(crate) fn timestamp_pair(width: i32, range: bool) -> bool {
    width == 2 && range
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires distinct < usize::MAX,
    ensures out == if present { distinct as int } else { distinct + 1 },
))]
pub(crate) fn count_leg(distinct: usize, present: bool) -> usize {
    if present { distinct } else { distinct + 1 }
}

#[test]
fn union_capacity_precedes_normalization_and_dense_nullability() {
    assert_eq!(union_layout(128, 1), UnionLayout::TooWide);
    assert_eq!(union_layout(2, 1), UnionLayout::Normalize);
    assert_eq!(union_layout(127, 127), UnionLayout::Dense(false));
    assert_eq!(union_layout(127, 126), UnionLayout::Dense(true));
}
