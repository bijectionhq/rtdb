//! The application columns a total can read when units are erased.

#![allow(unexpected_cfgs)]

use std::collections::BTreeSet;

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, laws_cmp::{obeys_cmp, obeys_cmp_deep_eq}, std_specs::btree::btree_set_inv};

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone)))]
pub enum SumColumn {
    Int64(String),
    Decimal { column: String, precision: u8, scale: u8 },
}

/// A typed row with whole-row unit membership covers every application column.
#[derive(Clone, Copy)]
pub enum ErasedColumns<'a> {
    WholeRow,
    Columns(&'a BTreeSet<String>),
    Except(&'a BTreeSet<String>),
}

#[cfg(verus_keep_ghost)]
verus! {
proof fn columns_compare()
    ensures obeys_cmp::<String>(), obeys_cmp_deep_eq::<String>(),
{
    rtdb_scalar::text_order::texts_are_ordered();
    reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
    reveal(vstd::laws_cmp::obeys_cmp_ord);
    reveal(obeys_cmp_deep_eq);
}

pub open spec fn valid(erased: ErasedColumns) -> bool {
    match erased {
        ErasedColumns::WholeRow => true,
        ErasedColumns::Columns(names) | ErasedColumns::Except(names) => btree_set_inv(names),
    }
}

pub open spec fn covered(erased: ErasedColumns, name: Seq<char>) -> bool {
    match erased {
        ErasedColumns::WholeRow => true,
        ErasedColumns::Columns(names) => names.deep_view().contains(name),
        ErasedColumns::Except(names) => !names.deep_view().contains(name),
    }
}

pub open spec fn measure(sum: SumColumn) -> Seq<char> {
    match sum {
        SumColumn::Int64(name) | SumColumn::Decimal { column: name, .. } => name@,
    }
}

pub open spec fn reads(erased: ErasedColumns, fields: Seq<String>) -> bool {
    exists|i: int| 0 <= i < fields.len() && covered(erased, #[trigger] fields[i]@)
}

pub open spec fn measures(erased: ErasedColumns, sums: Seq<SumColumn>) -> bool {
    exists|i: int| 0 <= i < sums.len() && covered(erased, #[trigger] measure(sums[i]))
}
}

impl SumColumn {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == measure(*self)))]
    pub(crate) fn name(&self) -> &String {
        match self {
            Self::Int64(column) | Self::Decimal { column, .. } => column,
        }
    }
}

impl ErasedColumns<'_> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires valid(self),
        ensures out == covered(self, column@),
    ))]
    fn covers(self, column: &String) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! { columns_compare(); }
        match self {
            Self::WholeRow => true,
            Self::Columns(columns) => columns.contains(column),
            Self::Except(columns) => !columns.contains(column),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires valid(self),
        ensures out == reads(self, fields@),
    ))]
    fn covers_any(self, fields: &[String]) -> bool {
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                valid(self), i <= fields.len(),
                forall|j: int| 0 <= j < i ==> !covered(self, #[trigger] fields@[j]@),
            decreases fields.len() - i,
        ))]
        while i < fields.len() {
            if self.covers(&fields[i]) {
                return true;
            }
            i += 1;
        }
        false
    }

    /// The typed declaration of a total has no partitions or filters.
    /// Both forms of expiry fold retain the contributing fields.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires valid(self),
        ensures out == ((keep || fold) && (reads(self, group_by@) || reads(self, sums@))),
    ))]
    pub fn covers_declaration(self, keep: bool, fold: bool, group_by: &[String], sums: &[String]) -> bool {
        (keep || fold) && (self.covers_any(group_by) || self.covers_any(sums))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires valid(self),
        ensures out == (reads(self, partitions@) || reads(self, group_by@)
            || reads(self, filters@) || measures(self, sums@)),
    ))]
    pub(crate) fn covers_projection(
        self, partitions: &[String], group_by: &[String], filters: &[String], sums: &[SumColumn],
    ) -> bool {
        if self.covers_any(partitions) || self.covers_any(group_by) || self.covers_any(filters) {
            return true;
        }
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                valid(self), i <= sums.len(),
                forall|j: int| 0 <= j < i ==> !covered(self, #[trigger] measure(sums@[j])),
            decreases sums.len() - i,
        ))]
        while i < sums.len() {
            if self.covers(sums[i].name()) {
                return true;
            }
            i += 1;
        }
        false
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match *sum {
        SumColumn::Int64(_) => None,
        SumColumn::Decimal { precision, scale, .. } => Some((precision, scale)),
    },
))]
pub(super) fn decimal_shape(sum: &SumColumn) -> Option<(u8, u8)> {
    match sum {
        SumColumn::Int64(_) => None,
        SumColumn::Decimal { precision, scale, .. } => Some((*precision, *scale)),
    }
}
