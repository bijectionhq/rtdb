//! Which buffers a column has of its own in an Arrow message, before those of its children.
//!
//! The writers, the projection of a page, the null counts and the cut of a page by columns all count a column's buffers
//! from here. Arrow's type is translated first
//! ([`ColumnKind`]). `verification/verus/column_shape` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::column_type::ColumnKind;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The types of one arrangement of buffers.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ColumnShape {
    Null,
    RunEnds,
    SparseUnion,
    DenseUnion,
    /// A struct or a list of one size, whose rows lie in the children alone.
    Children,
    /// A list or a map.
    Lists,
    /// Text or bytes behind offsets.
    Texts,
    /// Lists that each state their offset and their size.
    ListViews,
    /// Views of texts, whose bytes lie in any number of further buffers.
    Views,
    Values,
}

/// What must be inspected before lending a column of one record.
/// A map uses list offsets, but only a single exact record may lend it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum SpanWalk {
    Direct,
    Bitmap,
    Fields,
    List32,
    Map32,
    List64,
    Fixed(u32),
    Unsupported,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match kind {
    ColumnKind::Boolean => SpanWalk::Bitmap,
    ColumnKind::Struct => SpanWalk::Fields,
    ColumnKind::List => SpanWalk::List32,
    ColumnKind::Map { .. } => SpanWalk::Map32,
    ColumnKind::LargeList => SpanWalk::List64,
    ColumnKind::FixedSizeList(width) => SpanWalk::Fixed(width),
    ColumnKind::Null | ColumnKind::FixedSizeBinary(_) | ColumnKind::Utf8 | ColumnKind::LargeUtf8
        | ColumnKind::Binary | ColumnKind::LargeBinary => SpanWalk::Direct,
    _ => if primitive { SpanWalk::Direct } else { SpanWalk::Unsupported },
}))]
pub(super) fn span_walk(kind: ColumnKind, primitive: bool) -> SpanWalk {
    match kind {
        ColumnKind::Null | ColumnKind::FixedSizeBinary(_) | ColumnKind::Utf8 | ColumnKind::LargeUtf8
            | ColumnKind::Binary | ColumnKind::LargeBinary => SpanWalk::Direct,
        ColumnKind::Boolean => SpanWalk::Bitmap,
        ColumnKind::List => SpanWalk::List32,
        ColumnKind::Map { .. } => SpanWalk::Map32,
        ColumnKind::LargeList => SpanWalk::List64,
        ColumnKind::FixedSizeList(width) => SpanWalk::Fixed(width),
        ColumnKind::Struct => SpanWalk::Fields,
        ColumnKind::Int8 | ColumnKind::Int16 | ColumnKind::Int32 | ColumnKind::Int64
            | ColumnKind::UInt8 | ColumnKind::UInt16 | ColumnKind::UInt32 | ColumnKind::UInt64
            | ColumnKind::Float16 | ColumnKind::Float32 | ColumnKind::Float64 | ColumnKind::Timestamp { .. }
            | ColumnKind::Date32 | ColumnKind::Date64 | ColumnKind::Time32(_) | ColumnKind::Time64(_)
            | ColumnKind::Duration(_) | ColumnKind::Interval(_) | ColumnKind::Decimal32(..) | ColumnKind::Decimal64(..)
            | ColumnKind::Decimal128(..) | ColumnKind::Decimal256(..) | ColumnKind::BinaryView | ColumnKind::Utf8View
            | ColumnKind::ListView | ColumnKind::LargeListView | ColumnKind::Union { .. } | ColumnKind::Dictionary(_)
            | ColumnKind::RunEnds(_) => if primitive { SpanWalk::Direct } else { SpanWalk::Unsupported },
    }
}

/// Each child must separately qualify for concatenation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !(walk is Unsupported || walk is Map32),
))]
pub(super) fn concatenable(walk: SpanWalk) -> bool {
    match walk {
        SpanWalk::Direct | SpanWalk::Bitmap | SpanWalk::Fields | SpanWalk::List32
            | SpanWalk::List64 | SpanWalk::Fixed(_) => true,
        SpanWalk::Map32 | SpanWalk::Unsupported => false,
    }
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) enum Role { Validity, Types, Offsets, Sizes, Views, Data }

/// The buffers of a column in their order, without the further ones of [`ColumnShape::Views`]. A message before the
/// fifth version of the metadata has a validity bitmap for a union as well.
pub(super) open spec fn roles(shape: ColumnShape, legacy: bool) -> Seq<Role> {
    match shape {
        ColumnShape::Null | ColumnShape::RunEnds => Seq::empty(),
        ColumnShape::SparseUnion => if legacy { seq![Role::Validity, Role::Types] } else { seq![Role::Types] },
        ColumnShape::DenseUnion =>
            if legacy { seq![Role::Validity, Role::Types, Role::Offsets] } else { seq![Role::Types, Role::Offsets] },
        ColumnShape::Children => seq![Role::Validity],
        ColumnShape::Lists => seq![Role::Validity, Role::Offsets],
        ColumnShape::Texts => seq![Role::Validity, Role::Offsets, Role::Data],
        ColumnShape::ListViews => seq![Role::Validity, Role::Offsets, Role::Sizes],
        ColumnShape::Views => seq![Role::Validity, Role::Views],
        ColumnShape::Values => seq![Role::Validity, Role::Data],
    }
}

/// Whether each row states where its texts or values begin, in the Arrow columnar format.
pub(super) open spec fn has_offsets(kind: ColumnKind) -> bool {
    match kind {
        ColumnKind::Binary | ColumnKind::LargeBinary | ColumnKind::Utf8 | ColumnKind::LargeUtf8 | ColumnKind::List
            | ColumnKind::LargeList | ColumnKind::ListView | ColumnKind::LargeListView | ColumnKind::Map { .. } => true,
        ColumnKind::Union { dense } => dense,
        _ => false,
    }
}

pub(super) open spec fn has_sizes(kind: ColumnKind) -> bool { kind is ListView || kind is LargeListView }

pub(super) open spec fn has_views(kind: ColumnKind) -> bool { kind is BinaryView || kind is Utf8View }

/// Whether the values lie in a buffer of the column, and not in its children, its views or nowhere. A dictionary has its
/// keys there.
pub(super) open spec fn has_data(kind: ColumnKind) -> bool {
    match kind {
        ColumnKind::Null | ColumnKind::BinaryView | ColumnKind::Utf8View | ColumnKind::List | ColumnKind::ListView
            | ColumnKind::FixedSizeList(_) | ColumnKind::LargeList | ColumnKind::LargeListView | ColumnKind::Struct
            | ColumnKind::Union { .. } | ColumnKind::Map { .. } | ColumnKind::RunEnds(_) => false,
        _ => true,
    }
}

/// The buffers that Arrow gives a column of this type, in a message of the fifth version.
pub(super) open spec fn buffers_of(kind: ColumnKind) -> Seq<Role> {
    let unmarked = kind is Null || kind is Union || kind is RunEnds;
    let validity = if unmarked { Seq::empty() } else { seq![Role::Validity] };
    let types = if kind is Union { validity.push(Role::Types) } else { validity };
    let offsets = if has_offsets(kind) { types.push(Role::Offsets) } else { types };
    let sizes = if has_sizes(kind) { offsets.push(Role::Sizes) } else { offsets };
    let views = if has_views(kind) { sizes.push(Role::Views) } else { sizes };
    if has_data(kind) { views.push(Role::Data) } else { views }
}

/// Whether a column of the fifth version begins with a validity bitmap.
pub(super) open spec fn has_bitmap(shape: ColumnShape) -> bool {
    roles(shape, false).len() > 0 && roles(shape, false)[0] == Role::Validity
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ColumnShape {
    /// The shape of a column of this type. A dictionary column has the shape of its keys.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        roles(out, false) =~= buffers_of(kind), out is Null <==> kind is Null, out is Views <==> has_views(kind),
        out is DenseUnion <==> kind == (ColumnKind::Union { dense: true }),
    ))]
    pub(super) fn of_kind(kind: ColumnKind) -> Self {
        match kind {
            ColumnKind::Null => Self::Null,
            ColumnKind::RunEnds(_) => Self::RunEnds,
            ColumnKind::Union { dense } => if dense { Self::DenseUnion } else { Self::SparseUnion },
            ColumnKind::Struct | ColumnKind::FixedSizeList(_) => Self::Children,
            ColumnKind::List | ColumnKind::LargeList | ColumnKind::Map { .. } => Self::Lists,
            ColumnKind::Utf8 | ColumnKind::LargeUtf8 | ColumnKind::Binary | ColumnKind::LargeBinary => Self::Texts,
            ColumnKind::ListView | ColumnKind::LargeListView => Self::ListViews,
            ColumnKind::Utf8View | ColumnKind::BinaryView => Self::Views,
            ColumnKind::Boolean | ColumnKind::Int8 | ColumnKind::Int16 | ColumnKind::Int32 | ColumnKind::Int64
                | ColumnKind::UInt8 | ColumnKind::UInt16 | ColumnKind::UInt32 | ColumnKind::UInt64 | ColumnKind::Float16
                | ColumnKind::Float32 | ColumnKind::Float64 | ColumnKind::Timestamp { .. } | ColumnKind::Date32
                | ColumnKind::Date64 | ColumnKind::Time32(_) | ColumnKind::Time64(_) | ColumnKind::Duration(_)
                | ColumnKind::Interval(_) | ColumnKind::FixedSizeBinary(_) | ColumnKind::Dictionary(_)
                | ColumnKind::Decimal32(..) | ColumnKind::Decimal64(..) | ColumnKind::Decimal128(..)
                | ColumnKind::Decimal256(..) => Self::Values,
        }
    }

    /// How many buffers the column has, where `further` stand behind its views. `None` where the count fits no `usize`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        ({
            let count = roles(self, legacy).len() as int + (if self is Views { further as int } else { 0 });
            match out { Some(held) => held == count, None => count > usize::MAX }
        }),
    ))]
    pub(super) fn buffers(self, legacy: bool, further: usize) -> Option<usize> {
        match self {
            Self::Null | Self::RunEnds => Some(0),
            Self::SparseUnion => Some(if legacy { 2 } else { 1 }),
            Self::DenseUnion => Some(if legacy { 3 } else { 2 }),
            Self::Children => Some(1),
            Self::Lists | Self::Values => Some(2),
            Self::Texts | Self::ListViews => Some(3),
            Self::Views => if further <= usize::MAX - 2 { Some(further + 2) } else { None },
        }
    }

    /// How many of `rows` are null in a column that has no bitmap to say it, in a message of the fifth version.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is None <==> has_bitmap(self),
        out matches Some(nulls) ==> nulls == (if self is Null { rows } else { 0 }),
    ))]
    pub(super) fn nulls_without_bitmap(self, rows: usize) -> Option<usize> {
        match self {
            Self::Null => Some(rows),
            Self::RunEnds | Self::SparseUnion | Self::DenseUnion => Some(0),
            _ => None,
        }
    }
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
impl ColumnShape {
    /// The shape of a column of Arrow's type.
    pub(super) fn of(data_type: &arrow_schema::DataType) -> rtdb_value::error::Result<Self> {
        ColumnKind::of(data_type).map(Self::of_kind).ok_or_else(|| super::invalid(format!("No Arrow column has the type {data_type}")))
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{ColumnKind, ColumnShape, SpanWalk, concatenable, span_walk};

    #[test]
    fn only_a_single_exact_record_can_borrow_map_offsets() {
        for sorted in [false, true] {
            let map = span_walk(ColumnKind::Map { sorted }, false);
            assert_eq!(map, SpanWalk::Map32);
            assert!(!concatenable(map));
        }
        assert_eq!(span_walk(ColumnKind::List, false), SpanWalk::List32);
        assert_eq!(span_walk(ColumnKind::LargeList, false), SpanWalk::List64);
        assert_eq!(span_walk(ColumnKind::FixedSizeList(17), false), SpanWalk::Fixed(17));
        assert_eq!(span_walk(ColumnKind::Boolean, false), SpanWalk::Bitmap);
        assert_eq!(span_walk(ColumnKind::Int64, true), SpanWalk::Direct);
        assert!(!concatenable(span_walk(ColumnKind::Utf8View, false)));
        assert!(concatenable(span_walk(ColumnKind::List, false)));
    }

    #[test]
    fn only_views_count_further_buffers() {
        assert_eq!((ColumnShape::Views.buffers(false, 3), ColumnShape::Views.buffers(false, usize::MAX)), (Some(5), None));
        assert_eq!((ColumnShape::Texts.buffers(false, 3), ColumnShape::DenseUnion.buffers(true, 0)), (Some(3), Some(3)));
        assert_eq!((ColumnShape::Null.nulls_without_bitmap(4), ColumnShape::SparseUnion.nulls_without_bitmap(4)), (Some(4), Some(0)));
        assert_eq!(ColumnShape::Values.nulls_without_bitmap(4), None);
        assert_eq!(ColumnShape::of(&arrow_schema::DataType::Utf8View).unwrap(), ColumnShape::Views);
    }
}
