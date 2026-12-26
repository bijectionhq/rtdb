//! Composition laws for the decisions used by the six production callers.

use crate::{aside_step, control_step, pool_keys_step, recorded_step, row_fate::RowFate, seal_pack_step, selection_step, time::EventOp};
use vstd::prelude::*;

verus! {

/// No later seal, even an out-of-order one, changes the prefix for an interior cut.
fn first_cover_ends_the_prefix(ends: &[u64], through: u64, last: u64, hit: usize)
    requires
        through < last,
        hit < ends@.len(),
        through <= ends@[hit as int],
        forall|i: int| 0 <= i < hit ==> #[trigger] ends@[i] < through,
{
    let reaches = |end: &u64| -> (yes: bool)
        ensures yes <==> through <= *end,
    {
        !seal_pack_step::ends_before(Some(*end), through)
    };
    let ghost rule = reaches;
    let count = seal_pack_step::requested_prefix(ends, through, last, reaches);
    proof {
        if count <= hit {
            assert(count > 0);
            assert(rule.ensures((&ends@[count - 1],), true));
            assert(ends@[count - 1] < through);
            assert(false);
        }
        if hit + 1 < count {
            assert(rule.ensures((&ends@[hit as int],), false));
            assert(false);
        }
    }
    assert(count == hit + 1);
}

fn a_read_without_a_cell_left_out_is_refused<T, C, E>(event: T, refusal: E) {
    let result = aside_step::set_aside(refusal, Some((event, Vec::<C>::new())));
    assert(result == Result::<(T, Vec<C>), E>::Err(refusal));
}

fn a_read_of_all_columns_shows_each(included: bool) {
    let all = aside_step::is_shown(None);
    let shown = aside_step::is_shown(Some(included));
    let cut = aside_step::is_cut(included);
    assert(all);
    assert(shown == included && cut != shown);
}

fn a_mark_refuses_only_its_surviving_put(iid: u128, at: i64, tx: u64, ordinal: u64, op: EventOp) {
    let version = aside_step::version_name(at, tx, ordinal);
    let marked = aside_step::may_lack(version, op);
    let first = aside_step::lacking(iid, marked);
    let fate = aside_step::settled::<_, u8>(first);
    assert(op is Put ==> fate == RowFate::<(u128, (i64, u64, u64)), u8>::Refused((iid, (at, tx, ordinal))));
    assert(!(op is Put) ==> fate is Taken);
}

fn a_folded_time_does_not_advance_the_clock_again(prior: Option<i64>, offered: i64) {
    let advance = control_step::advances_clock(prior, offered);
    if advance {
        let replay = control_step::advances_clock(Some(offered), offered);
        assert(!replay);
    }
}

fn a_decision_moves_the_head_by_one_at_most(previous: u64, current: u64) {
    let movement = control_step::register_motion(previous, current);
    match movement {
        control_step::RegisterMotion::Invalid => {
            assert(current < previous || previous as int + 1 < current);
        },
        control_step::RegisterMotion::Stationary => {
            let head = control_step::register_head(previous, None);
            assert(head == current && current == previous);
        },
        control_step::RegisterMotion::Advance => {
            let head = control_step::register_head(previous, Some(current));
            assert(head == current && current as int == previous as int + 1);
        },
    }
}

fn a_collected_floor_is_admitted_by_a_register(retained: u64, recorded: u64, requested: u64, head: u64) {
    let request = control_step::collection_request(retained, recorded, requested, head, 0);
    if let Some(target) = request {
        let admitted = control_step::register_floor(retained, recorded, target);
        assert(admitted && target <= head);
    }
}

/// The first put of a place is the same in whatever order two puts are read.
proof fn the_first_put_ignores_the_order_of_rows(one: i64, other: i64)
    requires one != other,
    ensures selection_step::older(Some(one), other) <==> !selection_step::older(Some(other), one),
{
}

/// A receipt that is taken names an operation of the arm.
proof fn a_named_place_is_in_the_arm(ordinal: u32, count: usize)
    ensures
        recorded_step::place_in(ordinal, count) matches Ok(place) ==> place < count,
        count == 0 ==> recorded_step::place_in(ordinal, count) is Err,
{
}

/// The envelope that a drawn key is stored in opens under the same format.
proof fn a_written_envelope_is_read(format: Seq<u8>, ciphertext: Seq<u8>)
    requires ciphertext.len() > 0,
    ensures pool_keys_step::enveloped(format + ciphertext, format),
{
    let wrapped = format + ciphertext;
    assert forall|i: int| 0 <= i < format.len() implies #[trigger] wrapped[i] == format[i] by {}
}

/// The openings of a batch begin where those of the batch before it end, so none is left out and none is read twice.
proof fn successive_batches_share_one_boundary(start: u64, previous: u64, middle: u64, last: u64)
    requires
        start <= previous <= middle <= last,
        last - start <= usize::MAX,
    ensures
        seal_pack_step::span(start, previous, middle) is Some,
        seal_pack_step::span(start, middle, last) is Some,
        seal_pack_step::span(start, previous, middle).unwrap().1 == seal_pack_step::span(start, middle, last).unwrap().0,
{
}

/// A pack that the writer admits, with a birth only at the base, is one whose segment the reader admits.
proof fn an_admitted_pack_is_based(frames: u64, openings: usize, most: u64, first: u64, base: u64, birth: bool)
    requires
        seal_pack_step::packs(frames, openings, most, first, base),
        birth ==> base == first,
    ensures seal_pack_step::based(birth, base, first), openings > 0,
{
}

}
