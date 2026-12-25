// What the bound of a page says of its rows.

use crate::key_reach::*;
use vstd::prelude::*;

verus! {

/// KEY-REACH-1: a page has one end. A page whose last row lies before the bound has not passed it, so the run goes on.
fn a_page_goes_on_until_a_row_is_behind(behind: &[bool])
    requires behind@.len() > 0, !behind@.last(),
{
    if let Some(end) = reach(behind) {
        assert(behind@[behind@.len() - 1] == (end <= behind@.len() - 1));
        assert(end == behind@.len());
    }
}

}
