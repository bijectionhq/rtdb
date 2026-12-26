// Three records of the control plane that a step rules on.
use crate::{admission_floor_step::{HeldFloor, generation_available, opening_floor, replay_candidate, settling},
    kek_order_step::{ordering, successor, telling}, register::Ruling,
    roster_step::{HeldSeat, lease_held, seating, stays}};
use vstd::prelude::*;

verus! {

/// CONTROL-WORDS-1: a control replica whose lease runs loses its seat only to a caller that names its registration.
fn a_running_seat_is_given_only_to_its_holder(expires_at_millis: i64, names_one: bool, now_millis: i64)
    requires expires_at_millis > now_millis,
{
    let ruling: Ruling<(), ()> = seating(Some(HeldSeat { named: false, expires_at_millis }), names_one, now_millis);
    assert(ruling is Keep);
}

/// CONTROL-WORDS-2: a write leaves out no lease that still runs, so whoever is left out could be replaced already.
fn only_an_ended_lease_is_left_out(expires_at_millis: i64, now_millis: i64) {
    let kept = stays(expires_at_millis, now_millis);
    let protected = lease_held(Some(expires_at_millis), now_millis);
    let ruling: Ruling<(), ()> = seating(Some(HeldSeat { named: false, expires_at_millis }), false, now_millis);
    assert(!kept <==> ruling is Write);
    assert(protected <==> ruling is Keep);
}

/// CONTROL-WORDS-3: keepers refuse an older generation only once no keeper can accept an append that was allowed under it.
/// `allowed` is any instant at which one was allowed, so it is no later than the end of the first round.
fn the_floor_waits_for_every_older_append(
    generation: u64, floor: u64, first_lo: i64, first_hi: i64, later_lo: i64, later_hi: i64, term: u32, behind: u64,
    allowed: i64,
)
    requires
        floor != generation,
        allowed <= first_hi,
{
    let opened = opening_floor(Some(floor));
    let held = Some((generation, HeldFloor { generation, floor: opened.floor, closes_after_micros: opened.closes_after_micros }));
    let first: Ruling<_, ()> = settling(held, generation, first_lo, first_hi, term, behind);
    assert(first is Write);
    if let Ruling::Write((record, waits)) = first {
        assert(record == generation);
        assert(waits.floor == floor);
        let held = Some((record, HeldFloor { generation, floor: waits.floor, closes_after_micros: waits.closes_after_micros }));
        let second: Ruling<_, ()> = settling(held, generation, later_lo, later_hi, term, behind);
        assert(second is Write ==> later_lo > allowed + term + behind);
        assert(second is Write <==> later_lo > first_hi + term + behind);
        assert(second matches Ruling::Write((kept, _)) ==> kept == generation);
    }
}

/// CONTROL-WORDS-3: an unchanged list at the seen generation starts a fresh wait.
/// The same request at its successor can be acknowledged without starting another.
fn a_new_generation_is_distinct_from_its_replay(seen: u64, current: u64, same: bool) {
    let available = generation_available(seen);
    let replay = replay_candidate(current, seen, same);
    assert(!available <==> seen == u64::MAX);
    assert(current == seen ==> !replay);
    assert(current == seen + 1 ==> available && (replay <==> same));
    let first = opening_floor(None);
    assert(first.floor == 0 && first.closes_after_micros is None);
}

/// CONTROL-WORDS-4: a round for a generation that is no longer recorded changes nothing.
fn an_older_round_moves_no_floor(held: HeldFloor, judged: u64, lo: i64, hi: i64, term: u32, behind: u64)
    requires held.generation != judged,
{
    let ruling: Ruling<_, ()> = settling(Some(((), held)), judged, lo, hi, term, behind);
    assert(ruling is Keep);
}

/// CONTROL-WORDS-5: the first order and the first word on it stay, and a word orders nothing.
fn the_first_order_and_the_first_word_stay(order: u64, replaced: u32) {
    let following = successor(replaced);
    assert(following is None <==> replaced == u32::MAX);
    assert(following matches Some(next) ==> next > replaced && next == replaced + 1);
    let second: Ruling<(), ()> = ordering(true);
    assert(second is Keep);
    let first: Ruling<u64, ()> = telling(Some((order, false)));
    assert(first == Ruling::Write(order));
    let repeated: Ruling<u64, ()> = telling(Some((order, true)));
    assert(repeated is Keep);
    let unordered: Ruling<u64, ()> = telling(None);
    assert(unordered is Keep);
}

}
