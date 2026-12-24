//! What a page of rows does when the window that it read is used up.
//!
//! A window ends where its allowance does, so a row that the reader may not see moves its end. A page that ended there would
//! tell of that row: by its cursor, or by being shorter than asked. So a reader whose label restricts it reads on, window by
//! window, until the page is full or its ranges are read. Only a reader who may see every row gets the early end.
//!
//! The Verus area is `page_windows`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum AfterWindow {
    /// The page is the last one.
    Exhausted,
    /// The page reads another window, after the last key of this one.
    GoesOn,
    /// The page ends, and its cursor names the last key that it looked at.
    EndsEarly,
}

/// `keys_left` tells whether the window left keys of the page's ranges, and `restricted` whether a label hides rows from the
/// reader.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Exhausted == !keys_left,
        out is GoesOn == (keys_left && restricted),
        out is EndsEarly == (keys_left && !restricted),
))]
pub(super) fn after_window(keys_left: bool, restricted: bool) -> AfterWindow {
    if !keys_left {
        AfterWindow::Exhausted
    } else if restricted {
        AfterWindow::GoesOn
    } else {
        AfterWindow::EndsEarly
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_reader_of_every_row_gets_an_early_end() {
        assert_eq!(after_window(true, false), AfterWindow::EndsEarly);
        assert_eq!(after_window(true, true), AfterWindow::GoesOn);
        assert_eq!(after_window(false, true), AfterWindow::Exhausted);
        assert_eq!(after_window(false, false), AfterWindow::Exhausted);
    }
}
