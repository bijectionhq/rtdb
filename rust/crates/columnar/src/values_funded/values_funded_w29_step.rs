//! Which lists of a funded column keep their packed children, and what each cell gives to the packed child column.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a value holds the children of a list.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum View {
    /// It is no list.
    Absent,
    /// One value for each child.
    Cells { empty: bool },
    /// Bins that are computed as they are read.
    Bins,
    /// An Arrow array of scalars.
    Scalars,
    /// An Arrow array of numbers, or of a union of numbers.
    Numbers,
}

/// One row of a list column. A list comes with the count of its children.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Cell<T> {
    Missing,
    List(T, usize),
    Other,
}

/// What a row gives to the packed child column.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Plan<T> {
    /// So many null children, since a layout of a fixed width has no gaps.
    Pad(usize),
    Nothing,
    Take(T),
    /// The packed layout cannot hold the row. The cell writer builds the column.
    Unpacked,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) open spec fn packs(view: View, numeric: bool) -> bool {
        view is Scalars || (view is Numbers && numeric)
    }

    pub(crate) open spec fn celled(view: View) -> bool {
        view is Bins || view == (View::Cells { empty: false })
    }

    pub(crate) open spec fn planned<T>(cell: Cell<T>, width: Option<i32>) -> Plan<T> {
        match cell {
            Cell::Missing => match width {
                Some(most) => if most > 0 { Plan::Pad(most as usize) } else { Plan::Nothing },
                None => Plan::Nothing,
            },
            Cell::List(list, children) => {
                if width is Some && children as int != width->Some_0 as int {
                    Plan::Unpacked
                } else if children == 0 {
                    Plan::Nothing
                } else {
                    Plan::Take(list)
                }
            },
            Cell::Other => Plan::Unpacked,
        }
    }
}

/// Whether a value asks for the packed layout. `numeric` says that the item type of the column stores numeric arrays.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == packs(view, numeric),
))]
pub(super) fn takes_packed(view: View, numeric: bool) -> bool {
    match view {
        View::Scalars => true,
        View::Numbers => numeric,
        View::Absent | View::Cells { .. } | View::Bins => false,
    }
}

/// Whether a value has children that only the cell writer takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == celled(view),
))]
pub(super) fn needs_cells(view: View) -> bool {
    match view {
        View::Cells { empty } => !empty,
        View::Bins => true,
        View::Absent | View::Scalars | View::Numbers => false,
    }
}

/// What the row `cell` gives to the child column of a layout with this fixed `width`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == planned(cell, width),
))]
pub(super) fn packed_cell<T>(cell: Cell<T>, width: Option<i32>) -> Plan<T> {
    match cell {
        Cell::Missing => match width {
            Some(most) if most > 0 => Plan::Pad(most as usize),
            _ => Plan::Nothing,
        },
        Cell::List(list, children) => {
            let fits = match width {
                Some(most) => most >= 0 && children == most as usize,
                None => true,
            };
            if !fits {
                Plan::Unpacked
            } else if children == 0 {
                Plan::Nothing
            } else {
                Plan::Take(list)
            }
        }
        Cell::Other => Plan::Unpacked,
    }
}

/// Whether a packed array goes into the child column as it is. A `nested` layout has parts of its own that must agree too.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_type && same_metadata && !nested),
))]
pub(super) fn keeps_layout(same_type: bool, same_metadata: bool, nested: bool) -> bool {
    same_type && same_metadata && !nested
}

/// The bytes to reserve before `children` null children of at most `each` bytes are made. `None` where no index reaches that far.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes as int == each as int * children as int + 4096,
        out is None ==> each as int * children as int + 4096 > usize::MAX as int,
))]
pub(super) fn padding_bound(each: usize, children: usize) -> Option<usize> {
    match each.checked_mul(children) {
        Some(bytes) => bytes.checked_add(4096),
        None => None,
    }
}
