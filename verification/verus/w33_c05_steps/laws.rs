//! Composition laws for the rows of an owner.

use crate::adapter_changes_w33_step as feed;
use vstd::prelude::*;

verus! {

/// Which rows of a table an owner of all of it holds.
proof fn an_owner_of_all_holds_each_row(held: bool)
    ensures feed::owned(None), feed::owned(Some(held)) == held,
{
}

}
