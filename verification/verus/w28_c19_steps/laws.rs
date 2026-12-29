//! What a client learns from protocol admission.

use crate::front_step;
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

/// Only a client of this pool can learn that no protocol matched.
proof fn no_offer_identifies_the_pool<T>(own_pool: Option<bool>, served: Option<T>)
    ensures
        front_step::admission(own_pool, served) == Err(front_step::Refusal::NoOffer)
            <==> (own_pool == Some(true) && served is None),
{
}

}
