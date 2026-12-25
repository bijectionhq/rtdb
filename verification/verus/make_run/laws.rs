//! What drifted media may do.

use crate::make_run::{Refusal, true_of};
use vstd::prelude::*;

verus! {

/// On media that could keep a destroyed key no generation is told as made.
proof fn drifted_media_make_no_key<E>(drifted: bool, end: Result<u8, Refusal<E>>)
    requires
        drifted,
        true_of(drifted, end),
    ensures
        !(end is Ok),
{
}

}
