//! What the decisions of the six production callers hold together.

use crate::counter_step::stands;
use crate::epoch_timestamp_step::{fits, micros, valid};
use crate::funding::{admission, EmittedFunding};
use crate::live_step::{coordinates, fields};
use crate::read_step::{last_step, open_step};
use crate::record_step::{charge, header, resident};
use crate::staged_selection_step::{ending, selected, selection, punctured};
use crate::sample_step::Meter;
use vstd::prelude::*;

verus! {

/// A second look at the same instant tells what the first one told, and changes nothing.
proof fn a_second_look_tells_the_same<T>(meter: Meter<T>, after: Meter<T>, now: i64, zero: T)
    requires
        after.position == crate::counter_step::position_after(meter.position, now, false),
        after.previous == last_step(meter, now, zero),
        after.current == open_step(meter, now, zero),
    ensures
        stands(after.position, now, false),
        last_step(after, now, zero) == last_step(meter, now, zero),
        open_step(after, now, zero) == open_step(meter, now, zero),
{
}

/// A closed meter tells its last step at every later instant.
proof fn a_closed_meter_tells_its_last_step<T>(meter: Meter<T>, now: i64, zero: T)
    requires meter.position == i64::MAX,
    ensures last_step(meter, now, zero) == meter.previous,
{
}

/// The same instant cannot lose its moment or aggregate in the summary.
proof fn clocks_survive_projection<A>(time: i64, moment: i64, aggregate: A)
    ensures fields(coordinates(time, moment), aggregate) == (time, moment, aggregate),
{
}

proof fn a_successor_never_uses_another_childs_key<T>(owner: u128, child: u128, size: usize, bytes: T)
    requires owner != child,
    ensures selected(child, Some((owner, size, bytes))) is None,
{
}

proof fn an_empty_filter_has_no_key<T>(owner: u128, bytes: T)
    ensures selected(owner, Some((owner, 0, bytes))) is None,
{
}

/// A key home that fails without the loss of the keyring never passes for a destroyed key.
proof fn a_failed_destruction_stands<E>(error: E, unreadable: bool)
    ensures ending(Err::<(), E>(error), unreadable) is Ok <==> unreadable,
{
}

/// The key's database and bytes come from the same matching, nonempty image.
fn a_filter_and_its_key_stay_together<T>(parent: u128, owner: u128, child: u128, size: usize, bytes: T) {
    let output = selection(parent, child, Some((owner, size, bytes)));
    assert(output == if owner == child && size > 0 { Some((owner, bytes)) } else { None });
}

/// A refusal is classified by its own code. Only an unreadable unit can settle it.
fn a_puncture_keeps_its_refusal<E, F: FnOnce(&E) -> bool>(error: E, unreadable: F)
    requires call_requires(unreadable, (&error,)),
{
    let output = punctured(Err(error), unreadable);
    assert(output == Ok(()) ==> call_ensures(unreadable, (&error,), true));
    assert(output is Err ==> output == Err(error) && call_ensures(unreadable, (&error,), false));
}

/// A record that pays for an array pays no less than one that borrows it.
proof fn an_owned_column_costs_no_less(array: usize, field: usize)
    requires charge(resident(Some(array)) + field) is Some,
    ensures
        charge(resident(None) + field) is Some,
        charge(resident(Some(array)) + field)->Some_0 >= charge(resident(None) + field)->Some_0,
{
}

/// A record opens with more than its schema.
proof fn an_opening_covers_the_schema(schema: usize)
    requires charge(schema + header()) is Some,
    ensures charge(schema + header())->Some_0 > schema,
{
}

/// No output is compared with an input array that nobody pays for.
fn a_compared_input_is_paid_for<A, R>(funding: EmittedFunding<A, R>) -> (out: (Option<A>, Option<R>, bool))
    ensures
        out.0 is Some ==> out.1 is Some && !out.2,
        out.2 ==> out.1 is Some && out.0 is None,
        funding matches EmittedFunding::Relayout(source, owner) ==> out == (Some(source), Some(owner), false),
{
    admission(funding)
}

/// Precision below a microsecond cannot change admission or the selected bucket.
proof fn aligned_parts_keep_the_instant(seconds: i64, nanos: i32, aligned: i32)
    requires valid(nanos), aligned == nanos / 1_000 * 1_000,
    ensures
        valid(aligned),
        micros(seconds, nanos) == micros(seconds, aligned),
        fits(seconds, nanos) == fits(seconds, aligned),
{
}

/// The last nanosecond before the epoch is in the preceding microsecond.
proof fn negative_fraction_floors_before_zero()
    ensures fits(-1i64, 999_999_999i32), micros(-1i64, 999_999_999i32) == -1,
{
}

}
