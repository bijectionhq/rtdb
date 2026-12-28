//! Table schemas, Arrow pages, row charges, backup admission and key services.

use crate::{backup_step, wire_charge, logical::ScalarType, pages_step, schema_step, service_step};
use vstd::prelude::*;

verus! {

/// A type that widens to a key and is itself a key type is that key's type, so two key types are never taken for one another.
proof fn key_types_stay_apart(one: ScalarType, other: ScalarType)
    requires schema_step::key_type(one), schema_step::key_type(other), schema_step::widens(one, other),
    ensures one == other,
{
}

/// Declaring a column a second time with its own type adds nothing and refuses nothing.
proof fn a_repeated_column_is_kept(temporal: bool, prior: Option<bool>)
    requires schema_step::field_of(false, temporal, prior) is Added,
    ensures schema_step::field_of(false, temporal, Some(true)) is Kept,
{
}

/// Two lists of fields own together what each of them owns.
proof fn buffers_add_up(one: Seq<usize>, other: Seq<usize>)
    ensures pages_step::total(one + other) == pages_step::total(one) + pages_step::total(other),
    decreases other.len(),
{
    reveal(pages_step::total);
    if other.len() == 0 {
        assert(one + other =~= one);
    } else {
        assert((one + other).drop_last() =~= one + other.drop_last());
        assert((one + other).last() == other.last());
        buffers_add_up(one, other.drop_last());
    }
}

/// A time that a pin may hold stays one while the head moves on.
proof fn a_later_head_refuses_no_pin(time: int, from: int, through: int, later: int, feed: bool)
    requires through <= later, backup_step::restorable(time, from, through, feed),
    ensures backup_step::restorable(time, from, later, feed),
{
}

/// A witness that moved lets the pin be judged again, and one that did not move ends the attempt. So no attempt repeats another.
proof fn a_pin_is_judged_once_under_each_witness(newest: Option<i64>, judged: Option<i64>)
    ensures
        backup_step::says_no_more(judged, judged),
        !backup_step::says_no_more(newest, judged) ==> backup_step::says_no_more(judged, newest),
{
}

/// Neither of the two positions of a head lies past the last one.
proof fn the_last_position_covers_both(ordered: u64, cut: u64)
    ensures
        ordered <= backup_step::later(ordered, cut),
        cut <= backup_step::later(ordered, cut),
        backup_step::later(ordered, cut) == backup_step::later(cut, ordered),
{
}

/// An identity that is given is above every one before it, so no two services share one.
proof fn a_given_identity_is_new(earlier: u64, held: u64)
    requires earlier <= held, service_step::following(held) is Some,
    ensures earlier < service_step::following(held)->Some_0,
{
}

/// A row costs the same in whatever order its parts are charged, also where the sum stays at its greatest value.
proof fn a_charge_ignores_the_order_of_its_parts(sum: nat, one: nat, other: nat)
    ensures
        wire_charge::capped(wire_charge::capped((sum + one) as int) + other) == wire_charge::capped(wire_charge::capped((sum + other) as int) + one),
{
}

}
