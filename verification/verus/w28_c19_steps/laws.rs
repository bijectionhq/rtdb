//! What the refusals and names of the four callers give together.

use crate::{due_signing_step, front_step, role};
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
