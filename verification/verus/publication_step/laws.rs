//! What a caller may rest on after a staged publication was refused, and what stays of its payloads.

use crate::publication_step::*;
use vstd::prelude::*;

verus! {

/// A payload that the installed root names stays, and so does one that a later writer claimed.
fn a_named_payload_stays(epoch: u64, through: u64, named: bool)
{
    let goes = lets_payload_go(epoch, through, named);
    assert(named || epoch > through ==> !goes);
}

/// A publication whose part was discarded could not be published any more. The record of the discard has the time `at`, which is
/// no earlier than `earliest`, later records have later times, and a Publish takes the earliest lease of its parts, `cutoff`.
fn a_discarded_part_is_published_by_nobody(until: i64, earliest: i64, at: i64, cutoff: i64, later: i64)
    requires
        earliest <= at,
        at <= later,
        cutoff <= until,
{
    let over = is_over(Some(until), earliest);
    let found = lapse(later, cutoff, at);
    assert(over ==> found is Recorded);
}

/// The parts of one key: the places that were ever staged, those that the directory holds, and the release that stands.
pub struct Parts {
    pub ever: Set<int>,
    pub held: Set<int>,
    pub released: Option<Released>,
}

/// While no release stands, nothing that was staged is gone.
pub open spec fn whole(parts: Parts) -> bool { parts.released is None ==> parts.held == parts.ever }

/// An applied publication has every part that was ever staged under its key, or nothing is applied: a Publish takes what the
/// directory holds, and a key that answers holds all of it. A Stage that is admitted keeps this.
fn a_publication_has_every_part_or_none(Ghost(parts): Ghost<Parts>, released: Option<Released>, Ghost(place): Ghost<int>)
    requires
        whole(parts),
        parts.released == released,
{
    let answer = key_answer(released);
    assert(answer is Open ==> parts.held == parts.ever);
    assert(answer is Open ==> whole(Parts {
        ever: parts.ever.insert(place), held: parts.held.insert(place), released,
    }));
}

/// A lapse, an erase and a restore take parts and close the key in one record. No later restore opens it again.
fn a_key_that_lost_a_part_stays_closed(same: bool, undone: bool)
{
    let stands = release_stands(false, undone);
    let answer = key_answer(Some(Released { by_caller: false, same }));
    assert(stands && answer is Gone);
}

/// No reply of a Stage that could still be live outlives the closing of its key. The Stage was admitted at a time `earliest`, which
/// is no later than the record that closed the key at `closed`: record times never fall. The key opens at a time `now` of the
/// keepers that lies `closed_for` after the closing, and by then its lease is over, however short the window `window` is.
fn no_live_stage_outlives_the_closing(until: i64, earliest: i64, closed: i64, window: u64, now: i64)
    requires
        earliest <= closed,
        until <= earliest + LONGEST_LEASE,
{
    let kept = closed_for(window);
    let over = is_over(Some(until), now);
    assert(closed + kept <= now ==> over);
}

/// A part whose lease still runs at `now` stays.
fn a_part_that_can_be_published_stays(until: i64, earliest: i64, now: i64)
    requires
        earliest <= now,
        now < until,
{
    let over = is_over(Some(until), earliest);
    assert(!over);
}

/// Once the log holds a time at or past the end of a lease, no later record finds the lease live: record times never fall.
fn a_recorded_lapse_stays(at: i64, later: i64, cutoff: i64, ordered: i64)
{
    let first = lapse(at, cutoff, ordered);
    let second = lapse(later, cutoff, ordered);
    assert(first is Recorded && later >= ordered ==> second is Recorded);
}

}
