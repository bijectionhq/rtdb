//! What the refusals, disclosures and names of the five callers give together.

use crate::{due_signing_step, fork_attachable_step, front_step, role};
use vstd::prelude::*;

verus! {

/// A client of another pool gets one answer, whatever protocols the node serves.
proof fn another_pool_learns_no_protocol<T>(own_pool: Option<bool>, one: Option<T>, other: Option<T>)
    requires own_pool != Some(true),
    ensures front_step::admission(own_pool, one) == front_step::admission(own_pool, other),
{
}

/// A handshake that is admitted finds its protocol again once it is over.
proof fn an_admitted_protocol_is_served<T>(own_pool: Option<bool>, served: Option<T>)
    requires front_step::admission(own_pool, served) is Ok,
    ensures
        own_pool == Some(true),
        front_step::present(served, front_step::Refusal::Unserved) == front_step::admission(own_pool, served),
{
}

/// A caller whose grant does not cover the fork hears the same of a reserved one, of another one and of an unread head.
proof fn an_uncovered_caller_hears_nothing<E>(one: bool, other: bool, failure: E)
    ensures
        fork_attachable_step::heard(false, one) == fork_attachable_step::heard(false, other),
        fork_attachable_step::heard(false, one) is Nothing,
        fork_attachable_step::disclosed(false, failure) is None,
{
}

/// Where the route's pool holds the head, no look is made that the answer would have to withhold.
proof fn a_look_through_the_route_is_answered(covered: bool, reserved: bool)
    ensures
        fork_attachable_step::looks(Some(covered)) <==> !(fork_attachable_step::heard(covered, reserved) is Nothing),
{
}

/// A name of a deadline is ASCII and holds no separator of a path or an address, and no NUL.
proof fn a_role_byte_separates_nothing(byte: u8)
    requires role::role_byte(byte),
    ensures byte < 0x80, byte != 0, byte != 0x20, byte != 0x2e, byte != 0x2f, byte != 0x3a,
{
}

/// Only a denial is told as one, and it keeps what storage named.
proof fn a_told_denial_was_a_denial<D>(denial: Option<D>)
    ensures
        due_signing_step::telling(denial) is Denied <==> denial is Some,
        denial is Some ==> due_signing_step::telling(denial) == due_signing_step::Told::Denied(denial->Some_0),
{
}

}
