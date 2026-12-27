//! Composition laws for the floor requests and the signer of a pool's observed roots.

use vstd::prelude::*;

verus! {

/// The signed act raises no floor over rows that its holder may not read and write.
proof fn the_act_alone_raises_no_floor(held: roots::FloorAuthority)
    requires !held.reads || !held.writes || !held.unrestricted,
    ensures !(held.act && roots::whole_rows(held)),
{
}

/// A signer of a slot that the pool replaced states nothing, and the answer is told as one to retry.
proof fn a_replaced_signer_states_nothing<S>(open: Option<S>)
    ensures roots::stated(true, roots::kept(false, open)) == roots::Stating::<S>::Unavailable,
{
}

/// A read that finds the same slot changes nothing about how an answer is stated.
proof fn an_unchanged_slot_keeps_the_statement<S>(has_slot: bool, open: Option<S>)
    ensures roots::stated(has_slot, roots::kept(true, open)) == roots::stated(has_slot, open),
{
}

/// An answer goes unsigned only where the pool names no signer, never because one is not open here.
proof fn a_closed_signer_is_never_told_as_none<S>(has_slot: bool, open: Option<S>)
    ensures roots::stated(has_slot, open) is Unsigned <==> !has_slot,
{
}

/// A signer that one read closed is not opened again by a later one.
proof fn a_closed_signer_stays_closed<S>(first: bool, second: bool, open: Option<S>)
    ensures roots::kept(second, roots::kept(first, open)) == roots::kept(first && second, open),
{
}

}
