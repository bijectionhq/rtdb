//! Composition laws for the decisions of the six production callers.

use crate::{interests_step, maintenance_step, materialized_w40_step, placement_step, root_w39_step, subscription_step};
use vstd::prelude::*;

verus! {

/// Of two runs, at most one takes the stream that is open.
proof fn a_stream_belongs_to_one_run(open: Option<u64>, one: u64, other: u64)
    requires interests_step::current(open, one), interests_step::current(open, other),
    ensures one == other,
{
}

/// A stream that stood longer than one that counts as recovered counts as well.
proof fn standing_longer_never_costs_a_send(one: u128, other: u128, standing: u128)
    requires one <= other, interests_step::recovered(Some(one), standing),
    ensures interests_step::recovered(Some(other), standing),
{
}

/// The cut of a wake does not depend on the order in which its changes are told.
proof fn a_wake_ignores_the_order_of_changes(held: u64, one: u64, other: u64)
    ensures
        subscription_step::later(subscription_step::later(held, one), other)
            == subscription_step::later(subscription_step::later(held, other), one),
        subscription_step::later(held, one) >= held,
        subscription_step::later(held, one) >= one,
{
}

/// How far all selections are known does not depend on the order in which they were given.
proof fn what_is_known_ignores_the_order_of_selections(held: Option<u64>, one: u64, other: u64)
    ensures
        subscription_step::earliest(Some(subscription_step::earliest(held, one)), other)
            == subscription_step::earliest(Some(subscription_step::earliest(held, other)), one),
{
}

/// Two placements that name the database of a third name one database.
proof fn a_database_has_one_identity(one: u128, other: u128, third: u128, cells: (u64, u64, u64), domains: (u64, u64, u64))
    requires
        placement_step::one_database(one, other, cells.0 == cells.1, domains.0 == domains.1),
        placement_step::one_database(other, third, cells.1 == cells.2, domains.1 == domains.2),
    ensures placement_step::one_database(one, third, cells.0 == cells.2, domains.0 == domains.2),
{
}

/// The pauses of turns without a rotation never get shorter and never pass the longest.
proof fn a_pause_grows_up_to_the_longest(pause: u64, first: u64, last: u64)
    requires pause <= last,
    ensures pause <= maintenance_step::after_pause(false, pause, first, last) <= last,
{
}

/// The turn after a full image waits at the sequence of that image, and the one after any other failure at none.
proof fn only_a_full_image_waits(at: u64, collected: u64)
    ensures
        maintenance_step::blocks(at, false) is None,
        maintenance_step::blocks(at, true) == Some(collected) <==> at == collected,
{
}

proof fn a_later_cut_keeps_a_row(foreign: bool, position: u64, earlier: u64, later: u64)
    requires materialized_w40_step::stands(foreign, position, earlier), earlier <= later,
    ensures materialized_w40_step::stands(foreign, position, later),
{
}

fn an_unseen_order_has_a_hidden_key(primary: bool, hidden: bool) -> (order: materialized_w40_step::RowOrder)
    ensures order is Unseen ==> hidden && !primary,
{
    materialized_w40_step::row_order(primary, hidden)
}

/// A slice starts where the one before it ends, so nothing of the image is written twice or left out.
proof fn slices_follow_each_other(slot: nat, bytes: nat, width: nat)
    ensures
        root_w39_step::slice(slot as int, bytes as int, width as int).1
            == root_w39_step::slice(slot as int + 1, bytes as int, width as int).0,
{
    assert((slot + 1) * width == slot * width + width) by (nonlinear_arith);
}

/// The last of the slices that hold an image ends with it.
proof fn the_last_slice_ends_the_image(count: nat, bytes: nat, width: nat)
    requires count > 0, root_w39_step::holds(count as int, bytes as int, width as int),
    ensures root_w39_step::slice(count - 1, bytes as int, width as int).1 == bytes,
{
}

}
