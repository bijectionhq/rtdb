//! What a page without a key says, where the masks in memory left rows of old erases in the ledger.
//!
//! The audit of an erase counts a page whose key is destroyed as clean, so a kept root may still name one after the erase is
//! settled. The page reads as absent where an erase names all that it may hold, and is a loss otherwise. So the rows that were
//! left out are asked before anyone says "lost", and a ledger that was not read says neither.
//!
//! Verus area `settled_erases`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the rows that the masks left in the ledger say of the page.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum LeftRows {
    /// The masks left out no row of the page's table.
    Nothing,
    /// They were read. Whether an erase among them hides all that the page may hold.
    Read(bool),
    /// They could not be read.
    NotKnown,
}

/// What a reader says of the page.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum KeylessPage {
    /// Absent: an erase took all that it held.
    Erased,
    /// Its key is lost and no erase explains that.
    Lost,
    /// Neither can be said now.
    NotKnown,
}

/// The answer from what the masks in memory explain, `held`, and from the rows that they left out.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Erased <==> held || left == LeftRows::Read(true),
        out is NotKnown <==> !held && left is NotKnown,
))]
pub fn judged(held: bool, left: LeftRows) -> KeylessPage {
    if held { return KeylessPage::Erased; }
    match left {
        LeftRows::Read(true) => KeylessPage::Erased,
        LeftRows::Read(false) | LeftRows::Nothing => KeylessPage::Lost,
        LeftRows::NotKnown => KeylessPage::NotKnown,
    }
}
