//! What a caller hears whose page cannot be continued.
//!
//! A continuation names the cut, the erase state and the index generation of its first page. Several events end it, and an
//! erase of a row that the caller may not read is one of them. So each of them is told in the same word: begin again. The
//! Verus area is `ended_page`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What ended a continuation. Only the operator hears it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PageLoss {
    /// An erase after the first page.
    Erased,
    /// The cut or the evidence of the first page is no longer kept.
    Retired,
    /// A restore took the cut back, or began another incarnation of the database.
    Restored,
    /// The cursor was checked and names another state than the read has. It does not say which part differs.
    Differs,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PageTold {
    /// The refusal as it stands.
    AsItIs,
    /// This page cannot be continued.
    BeginAgain,
}

/// `continues` tells that the request goes on from an earlier page, and `loss` what its refusal says of the state behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        // No answer to a continuation tells which event ended it.
        continues && loss is Some ==> out is BeginAgain,
        // A first read has nothing to begin again, and a refusal of another sort keeps its cure.
        !continues || loss is None ==> out is AsItIs,
))]
pub fn page_told(continues: bool, loss: Option<PageLoss>) -> PageTold {
    match (continues, loss) {
        (true, Some(PageLoss::Erased | PageLoss::Retired | PageLoss::Restored | PageLoss::Differs)) => PageTold::BeginAgain,
        _ => PageTold::AsItIs,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_event_that_ends_a_page_is_told_in_one_word() {
        for loss in [PageLoss::Erased, PageLoss::Retired, PageLoss::Restored, PageLoss::Differs] {
            assert_eq!(page_told(true, Some(loss)), PageTold::BeginAgain);
            assert_eq!(page_told(false, Some(loss)), PageTold::AsItIs);
        }
        assert_eq!(page_told(true, None), PageTold::AsItIs);
    }
}
