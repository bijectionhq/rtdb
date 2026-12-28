//! Logs of ended nodes and letter classification.

use crate::{ended_nodes_step, letters_step};
use vstd::prelude::*;

verus! {

/// Time that goes on never leads back to an earlier turn.
proof fn turns_never_go_back(one: int, other: int)
    requires one <= other,
    ensures ended_nodes_step::turn(one) <= ended_nodes_step::turn(other),
{
}

/// An operator who has been told is not told again, however long the work goes on.
proof fn an_operator_is_told_once(elapsed: u128, least: u128)
    ensures !ended_nodes_step::reported(true, elapsed, least),
{
}

/// The lowercase of an ASCII character is ASCII, is its own lowercase, and is no capital.
proof fn lowercase_is_settled(code: u32)
    requires code < 0x80,
    ensures
        0 <= letters_step::lowered(code) < 0x80,
        !letters_step::capital(letters_step::lowered(code) as u32),
        letters_step::lowered(letters_step::lowered(code) as u32) == letters_step::lowered(code),
{
}

/// What case passes over is no letter and no digit, so it never decides a sigma.
proof fn what_case_passes_over_has_none(code: u32)
    requires letters_step::passed_over(code),
    ensures !letters_step::capital(code), !letters_step::small(code), !letters_step::digit(code),
{
}

}
