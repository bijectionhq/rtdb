//! Which buffers a column has of its own in an Arrow message, before those of its children.
//!
//! The writers, the projection of a page, the null counts and the cut of a page by columns all count a column's buffers
//! from here. `verification/verus/column_shape` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The types of one arrangement of buffers.
#[derive(Clone, Copy)]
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

/// Whether a column of the fifth version begins with a validity bitmap.
pub(super) open spec fn has_bitmap(shape: ColumnShape) -> bool {
    roles(shape, false).len() > 0 && roles(shape, false)[0] == Role::Validity
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ColumnShape {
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

#[cfg(not(verus_keep_ghost))]
impl ColumnShape {
    /// The shape of a column of this type. A dictionary column has the shape of its keys.
    pub(super) fn of(data_type: &arrow_schema::DataType) -> Self {
        use arrow_schema::{DataType, UnionMode};
        match data_type {
            DataType::Null => Self::Null,
            DataType::RunEndEncoded(..) => Self::RunEnds,
            DataType::Union(_, UnionMode::Sparse) => Self::SparseUnion,
            DataType::Union(_, UnionMode::Dense) => Self::DenseUnion,
            DataType::Struct(_) | DataType::FixedSizeList(..) => Self::Children,
            DataType::List(_) | DataType::LargeList(_) | DataType::Map(..) => Self::Lists,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary => Self::Texts,
            DataType::ListView(_) | DataType::LargeListView(_) => Self::ListViews,
            DataType::Utf8View | DataType::BinaryView => Self::Views,
            DataType::Dictionary(key, _) => Self::of(key),
            _ => Self::Values,
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::ColumnShape;

    #[test]
    fn only_views_count_further_buffers() {
        assert_eq!((ColumnShape::Views.buffers(false, 3), ColumnShape::Views.buffers(false, usize::MAX)), (Some(5), None));
        assert_eq!((ColumnShape::Texts.buffers(false, 3), ColumnShape::DenseUnion.buffers(true, 0)), (Some(3), Some(3)));
        assert_eq!((ColumnShape::Null.nulls_without_bitmap(4), ColumnShape::SparseUnion.nulls_without_bitmap(4)), (Some(4), Some(0)));
        assert_eq!(ColumnShape::Values.nulls_without_bitmap(4), None);
    }
}
