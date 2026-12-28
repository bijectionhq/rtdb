use crate::counter::{follows, previous_or_first};
use crate::database::Version;
use crate::stretch::Stretch;
use crate::timestamp::Timestamp;
use vstd::prelude::*;

verus! {

/// NUMBERS-1: at most one number follows another, and it is the one that a line gives out next.
fn one_number_follows(version: Version, other: u64) -> (out: bool)
    ensures out ==> other == version.0 + 1,
{
    let follows_it = follows(other, version.0);
    match version.next() {
        Some(next) => { assert(follows_it == (next.0 == other)); },
        None => { assert(!follows_it); },
    }
    follows_it
}

/// NUMBERS-2: a bound just above a version admits that version and no later one, wherever a transaction can have the
/// later one. Transaction ids end at the greatest signed number.
fn a_bound_above_admits_no_later_version(version: Version, asked: Version) -> (out: bool)
    requires version.0 <= i64::MAX,
    ensures out == (asked.0 <= version.0),
{
    asked.0 < version.next_or_last().0
}

/// NUMBERS-3: what ends just below a position does not hold it. Position 0 holds no record.
fn the_end_below_leaves_the_position(at: u64) -> (end: u64)
    requires 0 < at,
    ensures end < at, end + 1 == at,
{
    previous_or_first(at)
}

/// NUMBERS-4: packs that join hold every position from the first base through the last end, so none is lost between them.
fn joined_packs_have_no_gap(first: Stretch, second: Stretch, at: u64) -> (out: Option<bool>)
    requires first.wf(), second.wf(),
    ensures out matches Some(held) ==> held == (first.edges().0 < at <= second.edges().1),
{
    match first.join(second) {
        Some(both) => Some(both.contains(at)),
        None => None,
    }
}

/// NUMBERS-5: a stretch that is read in chunks gives each position once. No chunk is longer than asked, and only an empty
/// stretch gives an empty chunk.
fn chunks_lose_nothing(all: Stretch, size: u64) -> (out: (Stretch, Stretch))
    requires all.wf(), 0 < size,
    ensures
        out.0.edges().1 - out.0.edges().0 <= size,
        out.0.edges().0 == out.0.edges().1 ==> all.edges().0 == all.edges().1,
        forall|at: int| !(#[trigger] out.0.holds(at) && #[trigger] out.1.holds(at)),
{
    all.cut(size)
}

/// NUMBERS-6: a deadline that the range holds is reached only once the whole time has passed. One that it does not hold is
/// reached never.
fn a_deadline_never_comes_early(start: Timestamp, micros: u64, seen: Timestamp) -> (out: bool)
    ensures out == (start.0 + micros <= seen.0),
{
    match start.after_or_never(micros) {
        Some(at) => at.0 <= seen.0,
        None => false,
    }
}

/// NUMBERS-7: a window that looks back passes over an instant only when the instant is older than the window is long.
fn a_window_keeps_what_it_covers(now: Timestamp, micros: u64, kept: Timestamp) -> (out: bool)
    ensures out == (kept.0 < now.0 - micros),
{
    kept.0 < now.before_at_the_earliest(micros).0
}

}
