//! Spatial aggregate identities, member retention and group results.

use crate::call_id::AggregateId;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Spatial reductions share the scalar geometry input domain and always
/// answer a nullable tagged binary, including over a nonempty group.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SpatialAggregate { Extent, Collect }

/// An absent group has no non-null input.
/// An extent can retain zero members from present inputs.
#[cfg_attr(not(verus_keep_ghost), allow(dead_code))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Reduction<T> {
    Absent,
    Single(T),
    Extent(Vec<T>),
    Collection(Vec<T>),
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SpatialAggregate {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out@ == if self is Extent { "st_extent"@ } else { "st_collect"@ },
    ))]
    pub fn name(self) -> &'static str {
        match self {
            Self::Extent => "st_extent",
            Self::Collect => "st_collect",
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is StExtent <==> self is Extent,
        out is StCollect <==> self is Collect,
    ))]
    pub fn id(self) -> AggregateId {
        match self {
            Self::Extent => AggregateId::StExtent,
            Self::Collect => AggregateId::StCollect,
        }
    }

    /// Collection retains every member without walking its coordinates.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self is Extent ==> call_requires(empty, ()),
        ensures
            self is Collect ==> !out,
            self is Extent ==> call_ensures(empty, (), out),
    ))]
    pub(crate) fn release_empty<F: FnOnce() -> bool>(self, empty: F) -> bool {
        match self {
            Self::Extent => empty(),
            Self::Collect => false,
        }
    }

    /// A single retained extent member goes directly to ST_Envelope to preserve an existing band.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match members {
            None => out is Absent,
            Some(items) => match self {
                Self::Collect => out == Reduction::Collection(items),
                Self::Extent => if items@.len() == 1 {
                    out == Reduction::Single(items@[0])
                } else {
                    out == Reduction::Extent(items)
                },
            },
        },
    ))]
    #[cfg_attr(not(verus_keep_ghost), allow(dead_code))]
    pub(crate) fn reduction<T>(self, members: Option<Vec<T>>) -> Reduction<T> {
        let Some(mut items) = members else { return Reduction::Absent };
        match self {
            Self::Collect => Reduction::Collection(items),
            Self::Extent if items.len() == 1 => Reduction::Single(items.remove(0)),
            Self::Extent => Reduction::Extent(items),
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn spatial_groups_preserve_presence_order_and_singleton_extents() {
    use SpatialAggregate::{Collect, Extent};
    assert!(!Collect.release_empty(|| panic!("collection inspected a member")));
    assert!(Extent.release_empty(|| true));
    assert!(!Extent.release_empty(|| false));
    for operation in [Extent, Collect] {
        assert!(matches!(operation.reduction::<u8>(None), Reduction::Absent));
    }
    assert!(matches!(Extent.reduction(Some(Vec::<u8>::new())), Reduction::Extent(v) if v.is_empty()));
    assert!(matches!(Extent.reduction(Some(vec![7])), Reduction::Single(7)));
    assert!(matches!(Extent.reduction(Some(vec![3, 5])), Reduction::Extent(v) if v == [3, 5]));
    assert!(matches!(Collect.reduction(Some(vec![7])), Reduction::Collection(v) if v == [7]));
    assert!(matches!(Collect.reduction(Some(vec![5, 3, 5])), Reduction::Collection(v) if v == [5, 3, 5]));
}
