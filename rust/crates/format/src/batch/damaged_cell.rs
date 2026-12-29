//! Whether the copy of a column takes the bytes of one stored cell.
//!
//! `verification/verus/damaged_cell` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the copy of a column takes one stored cell.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Taken {
    /// Its bytes are copied.
    Copied,
    /// Another way of copying the column reads the cell, and writes it in the form of its type or refuses it.
    Read,
}

/// How the copy takes a cell. `whole`: nothing below it is missing or malformed. `own_type`: the copy has the type that the cell is
/// stored under.
/// `unread`: no reader decodes the cell.
///
/// A damaged cell goes on as it is, so that it stops neither the merge of its file nor the erase of another row there. Under its
/// own type each reader still refuses the copy. Under another one a reader could take its bytes for a value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    whole ==> out is Copied,
    unread && own_type ==> out is Copied,
    !whole && !own_type ==> out is Read,
    !whole && !unread ==> out is Read,
))]
pub fn taken_cell(whole: bool, own_type: bool, unread: bool) -> Taken {
    if whole || (own_type && unread) { Taken::Copied } else { Taken::Read }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_damaged_cell_is_copied_under_its_own_type_alone() {
        assert_eq!([(true, true), (true, false), (false, true), (false, false)].map(|(own, unread)| taken_cell(false, own, unread)),
            [Taken::Copied, Taken::Read, Taken::Read, Taken::Read]);
        assert_eq!(taken_cell(true, false, false), Taken::Copied);
    }
}
