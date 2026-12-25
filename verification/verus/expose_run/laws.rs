//! What a receipt of another head may do.

use crate::{contract::Next, expose_run::*};
use vstd::prelude::*;

verus! {

/// A receipt that was written for another position starts no act on this head.
fn a_foreign_receipt_shows_no_head(named: Named, scoped: bool) -> (out: Next<Ask, ExposeRun, Result<(), Refusal<u8>>>)
    requires
        named.receipt_at != named.at,
    ensures
        !(out is Ask),
{
    begin::<u8>(named, scoped)
}

}
