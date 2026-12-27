//! Composition laws for the frame of a checkpoint, the bounds of a file and the body of a staged part.

use crate::{iid_path_step, stored_body_step};
use vstd::prelude::*;

verus! {




/// The bounds that a file records do not depend on the partition that they narrow.
proof fn recorded_bounds_ignore_the_partition<R>(bounds: R, one: R, other: R)
    ensures iid_path_step::narrowing(Some(bounds), one) == iid_path_step::narrowing(Some(bounds), other),
{
}

/// A part whose bytes answer another one has no stored body, whatever its bytes are.
proof fn an_ambiguous_part_has_no_body<B>(one: B, other: B)
    ensures
        stored_body_step::stored(false, one) == stored_body_step::stored(false, other),
        stored_body_step::stored(true, one) != stored_body_step::stored(false, one),
{
}

}
