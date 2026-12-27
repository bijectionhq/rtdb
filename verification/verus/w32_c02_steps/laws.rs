//! Composition laws for the copies in a family image.

use crate::image_w32_step as image;
use vstd::prelude::*;

verus! {

/// A copy that keeps its positions was taken at one position only.
proof fn a_kept_root_names_one_position(root: u64, one: u64, other: u64)
    requires image::rooted(Some(root), one), image::rooted(Some(root), other),
    ensures one == other,
{
}

/// A history that is gone refuses no copy.
proof fn a_history_that_is_gone_refuses_nothing()
    ensures image::agrees(None),
{
}

}
