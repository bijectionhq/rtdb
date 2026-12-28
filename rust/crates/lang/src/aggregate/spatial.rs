//! Spatial aggregate identities, member retention and group results.

use crate::call_id::AggregateId;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Spatial reductions share the scalar geometry input domain and always
/// answer a nullable tagged binary, including over a nonempty group.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SpatialAggregate { Extent, Collect, Union }

/// Created on the first present input, even if the operation then releases it.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Reduction<S, T> {
    Extent { state: S, band: Option<T> },
    Collect(Vec<T>),
    Union(UnionState<T>),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum UnionState<T> { Empty, Single(T), Dissolved(T) }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SpatialAggregate {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out@ == if self is Extent { "st_extent"@ } else if self is Collect { "st_collect"@ } else { "st_union"@ },
    ))]
    pub fn name(self) -> &'static str {
        match self {
            Self::Extent => "st_extent",
            Self::Collect => "st_collect",
            Self::Union => "st_union",
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is StExtent <==> self is Extent,
        out is StCollect <==> self is Collect,
        out is StUnion <==> self is Union,
    ))]
    pub fn id(self) -> AggregateId {
        match self {
            Self::Extent => AggregateId::StExtent,
            Self::Collect => AggregateId::StCollect,
            Self::Union => AggregateId::StUnion,
        }
    }

    /// Collection retains every member without walking its coordinates.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires !(self is Collect) ==> call_requires(empty, ()),
        ensures
            self is Collect ==> !out,
            !(self is Collect) ==> call_ensures(empty, (), out),
    ))]
    pub(crate) fn release_empty<F: FnOnce() -> bool>(self, empty: F) -> bool {
        match self {
            Self::Extent | Self::Union => empty(),
            Self::Collect => false,
        }
    }

    /// The two-argument scalar owns the ST_Union catalog spelling.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is None <==> self is Union,
        self is Extent ==> (out matches Some(name) && name@ == "st_extent"@),
        self is Collect ==> (out matches Some(name) && name@ == "st_collect"@),
    ))]
    pub(crate) fn catalog_name(self) -> Option<&'static str> {
        match self {
            Self::Union => None,
            Self::Extent | Self::Collect => Some(self.name()),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self is Extent ==> call_requires(init, ()),
        ensures match self {
            Self::Extent => out matches Reduction::Extent { state, band }
                && band is None && call_ensures(init, (), state),
            Self::Collect => out matches Reduction::Collect(items) && items@.len() == 0,
            Self::Union => out == Reduction::Union(UnionState::Empty),
        },
    ))]
    pub(crate) fn reduction<S, T, F: FnOnce() -> S>(self, init: F) -> Reduction<S, T> {
        match self {
            Self::Extent => Reduction::Extent { state: init(), band: None },
            Self::Collect => Reduction::Collect(Vec::new()),
            Self::Union => Reduction::Union(UnionState::Empty),
        }
    }
}

/// A completed band remains exact while all nonempty inputs repeat it.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Band { Hold, Repeat, Fold }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires duplicate is None && pristine ==> call_requires(complete, ()),
    ensures
        out is Repeat <==> duplicate == Some(true),
        (duplicate is Some || !pristine) ==> !(out is Hold),
        duplicate is None && pristine ==> call_ensures(complete, (), out is Hold),
))]
pub(crate) fn band_step<F: FnOnce() -> bool>(duplicate: Option<bool>, pristine: bool, complete: F) -> Band {
    match duplicate {
        Some(true) => Band::Repeat,
        Some(false) => Band::Fold,
        None => if pristine && complete() { Band::Hold } else { Band::Fold },
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn the_first_present_member_starts_the_selected_stream() {
    use SpatialAggregate::{Collect, Extent, Union};
    assert_eq!(Union.catalog_name(), None);
    assert_eq!(Extent.catalog_name(), Some("st_extent"));
    assert_eq!(Collect.catalog_name(), Some("st_collect"));
    assert!(!Collect.release_empty(|| panic!("collection inspected a member")));
    for operation in [Extent, Union] {
        assert!(operation.release_empty(|| true));
        assert!(!operation.release_empty(|| false));
    }
    let start = |op: SpatialAggregate| -> Reduction<usize, u8> { op.reduction(|| 7) };
    assert!(matches!(start(Extent), Reduction::Extent { state: 7, band: None }));
    assert!(matches!(start(Collect), Reduction::Collect(items) if items.is_empty()));
    assert!(matches!(start(Union), Reduction::Union(UnionState::Empty)));
    assert!(matches!(band_step(None, true, || true), Band::Hold));
    assert!(matches!(band_step(None, true, || false), Band::Fold));
    assert!(matches!(band_step(None, false, || true), Band::Fold));
    assert!(matches!(band_step(Some(true), true, || false), Band::Repeat));
    assert!(matches!(band_step(Some(false), true, || true), Band::Fold));
}
