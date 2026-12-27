//! Composition laws for carrier bindings.

use crate::judge_w30_step;
use vstd::prelude::*;

verus! {

/// An attachment without a descendant is that of no binding.
proof fn an_attachment_names_its_descendant()
    ensures
        !judge_w30_step::names_database(None),
        !judge_w30_step::names_database(Some(0usize)),
{
}

}
