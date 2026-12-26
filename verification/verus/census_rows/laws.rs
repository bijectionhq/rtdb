//! Laws of the rows that a census holds.

use crate::{
    counter_slots::{amount, ascending, contribution, slots},
    held::{ShownRow, forget, hold, in_step, reads_next, schedule},
    keyed::{Contained, Members, Rows, Tables},
    timestamp::Timestamp,
};
use vstd::prelude::*;

verus! {

/// Both directions are total on the successful domain of the first operation.
fn row_totals_cancel(before: crate::sums::Four, row: crate::sums::Four) {
    if let Some(held) = crate::sums::plus(before, row) {
        let after = crate::sums::without(held, row);
        assert(after == Some(before));
    }
    if let Some(rest) = crate::sums::without(before, row) {
        let restored = crate::sums::plus(rest, row);
        assert(restored == Some(before));
    }
}


/// CENSUS-ROWS-1: a row that an erase ended leaves no time in the calendar, and the times of the others stay.
fn an_ended_row_leaves_no_time<K: Copy, R: ShownRow, Held: Rows<K, R>, Times: Members<(Timestamp, K)>, F: Fn(&R) -> Option<Timestamp>>(
    rows: &mut Held, times: &mut Times, id: K, next_change: F,
)
    requires in_step(*old(rows), *old(times)), reads_next(next_change),
    ensures
        in_step(*final(rows), *final(times)),
        forall|time: Timestamp| !#[trigger] final(times).has((time, id)),
        forall|time: Timestamp, other: K| other != id ==> #[trigger] final(times).has((time, other)) == old(times).has((time, other)),
{
    forget(rows, times, id, next_change);
    assert(rows.held(id) is None);
    assert forall|time: Timestamp, other: K| other != id implies #[trigger] times.has((time, other)) == old(times).has((time, other)) by {
        assert(rows.held(other) == old(rows).held(other));
    }
}

/// CENSUS-ROWS-2: a commit and the replay of its record, from equal rows, leave equal rows and equal calendars.
fn a_replay_leaves_what_the_commit_left<K: Copy, R: ShownRow + Copy, Held: Rows<K, R>, Times: Members<(Timestamp, K)>, F: Copy + Fn(&R) -> Option<Timestamp>>(
    live: &mut Held, live_times: &mut Times, replayed: &mut Held, replayed_times: &mut Times, id: K, row: R, counts: bool, next_change: F,
)
    requires
        in_step(*old(live), *old(live_times)), in_step(*old(replayed), *old(replayed_times)),
        reads_next(next_change),
        forall|other: K| old(live).held(other) == #[trigger] old(replayed).held(other),
    ensures
        forall|other: K| final(live).held(other) == #[trigger] final(replayed).held(other),
        forall|time: Timestamp, other: K| final(live_times).has((time, other)) == #[trigger] final(replayed_times).has((time, other)),
{
    hold(live, live_times, id, row, counts, next_change);
    hold(replayed, replayed_times, id, row, counts, next_change);
    assert forall|other: K| live.held(other) == #[trigger] replayed.held(other) by {
        assert(old(live).held(other) == old(replayed).held(other));
    }
    assert forall|time: Timestamp, other: K| live_times.has((time, other)) == #[trigger] replayed_times.has((time, other)) by {
        assert(live.held(other) == replayed.held(other));
    }
}

/// `id` is one of the first `n` of `ids`.
spec fn among<K>(ids: Seq<K>, n: int, id: K) -> bool { exists|k: int| 0 <= k < n && #[trigger] ids[k] == id }

/// CENSUS-ROWS-3: the calendar that a restore lays from the rows is the one that the commits kept.
fn a_restored_calendar_is_the_kept_one<K: Copy, R: ShownRow, Held: Rows<K, R>, Times: Members<(Timestamp, K)>, F: Fn(&R) -> Option<Timestamp>>(
    rows: &Held, kept: Ghost<Times>, ids: &Vec<K>, none: Times, next_change: F,
) -> (made: Times)
    requires
        in_step(*rows, kept@), reads_next(next_change),
        forall|time: Timestamp, id: K| !#[trigger] none.has((time, id)),
        forall|id: K| #[trigger] rows.held(id) is Some ==> among(ids@, ids@.len() as int, id),
    ensures forall|time: Timestamp, id: K| #[trigger] made.has((time, id)) == kept@.has((time, id)),
{
    let mut made = none;
    let mut at: usize = 0;
    while at < ids.len()
        invariant
            at <= ids@.len(), in_step(*rows, kept@), reads_next(next_change),
            forall|time: Timestamp, id: K| #[trigger] made.has((time, id)) == (among(ids@, at as int, id) && kept@.has((time, id))),
        decreases ids@.len() - at,
    {
        let id = ids[at];
        let ghost before = made;
        if let Some(row) = rows.get(&id) {
            schedule(&mut made, id, next_change(row));
        }
        proof {
            assert forall|time: Timestamp, other: K| #[trigger] made.has((time, other))
                == (among(ids@, at + 1, other) && kept@.has((time, other))) by {
                assert(before.has((time, other)) == (among(ids@, at as int, other) && kept@.has((time, other))));
                if other == id { assert(ids@[at as int] == other); }
                if among(ids@, at as int, other) {
                    let k = choose|k: int| 0 <= k < at && #[trigger] ids@[k] == other;
                    assert(0 <= k < at + 1 && ids@[k] == other);
                }
            }
        }
        at += 1;
    }
    proof {
        assert forall|time: Timestamp, id: K| #[trigger] made.has((time, id)) == kept@.has((time, id)) by {
            if kept@.has((time, id)) { assert(rows.held(id) is Some); }
        }
    }
    made
}

/// CENSUS-ROWS-4: the slots that a commit writes for a row ascend, as a restore requires, so no counter counts a row twice.
fn a_restore_takes_the_slots_of_a_commit(count: usize, one: usize, other: usize) -> (out: Vec<u8>)
    requires count <= 256, one < count, other < count,
    ensures ascending(out@), out@.contains(one as u8), out@.contains(other as u8),
{
    slots(count, |slot: usize| -> (named: bool) ensures named == (slot == one || slot == other) { slot == one || slot == other })
}

/// A zero or absent amount has the same membership as a negative or positive amount.
fn counter_membership(binary: bool, value: Option<i64>, count: usize, target: usize)
    requires count <= 256, target < count,
{
    let projected = amount(binary, value);
    let (hits, total) = contribution(projected, count, |slot: usize| -> (named: bool)
        ensures named == (slot == target)
    { slot == target });
    assert(ascending(hits@));
    assert(hits@.contains(target as u8) <==> binary);
    if binary {
        assert(hits@.len() > 0);
        assert(total == match value { Some(n) => n, None => 0i64 });
    } else {
        assert(hits@.len() == 0 && total == 0);
    }
}

/// M59 at the protobuf field boundary. The aggregate is carried intact, even when the clocks differ.
fn summary_round_trip<A>(time: i64, moment: i64, aggregate: A) {
    let ghost original = aggregate;
    let (t, m, a) = crate::summary::write(time, moment, aggregate);
    let read = crate::summary::read(t, m, a);
    assert(read == Ok((time, moment, original)));
}

/// M59 from the two live accessors through the stored fields and back to the restored accessors.
fn live_clocks_round_trip<A>(time: i64, moment: i64, aggregate: A) {
    let ghost expected = aggregate;
    let source = crate::live_step::clocks(time, moment);
    let (t, m, payload) = crate::summary::write(
        crate::live_step::time(source), crate::live_step::moment_time(source), aggregate,
    );
    let decoded = crate::summary::read(t, m, payload);
    assert(decoded is Ok);
    if let Ok((row_at, moment_at, restored)) = decoded {
        let opened = crate::live_step::clocks(row_at, moment_at);
        let row_time = crate::live_step::time(opened);
        let moment_time = crate::live_step::moment_time(opened);
        assert((row_time, moment_time, restored) == (time, moment, expected));
    }
}

/// Both genesis instants are present. Neither decodes as a missing field or as the Unix epoch.
fn genesis_snapshot<A>(empty: A) {
    let ghost original = empty;
    let (time, moment, aggregate) = crate::live_step::genesis(empty);
    let (t, m, payload) = crate::summary::write(time, moment, aggregate);
    let opened = crate::summary::read(t, m, payload);
    assert(opened == Ok((i64::MIN, i64::MIN, original)));
}

fn summary_canonical<A>(time: Option<i64>, moment: Option<i64>, aggregate: Option<A>) {
    let ghost original = (time, moment, aggregate);
    if let Ok((t, m, a)) = crate::summary::read(time, moment, aggregate) {
        let fields = crate::summary::write(t, m, a);
        assert(fields == original);
    }
}

}
