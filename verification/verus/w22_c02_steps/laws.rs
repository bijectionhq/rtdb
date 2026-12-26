//! What the decisions of the six production callers give together.

use crate::{held_step, keepers_step, masks_step, scoped_path_step, text_sample_step, writer_step};
use crate::keepers_step::Form;
use vstd::prelude::*;

verus! {

fn exactly_one_reply_path(failed: bool, holders: Option<usize>, grouped: bool, pending: bool) {
    let stopped = writer_step::session_stopped(failed, holders);
    let direct = writer_step::permits_reply(writer_step::ReplyPath::Direct, grouped, stopped);
    let deferred = writer_step::permits_reply(writer_step::ReplyPath::Group, grouped, stopped);
    let settled = writer_step::turn_settled(stopped, pending);
    let owed = writer_step::owed::<u8>(pending, None);
    assert(!(direct && deferred));
    assert((direct || deferred) == (!failed && holders != Some(1usize)));
    assert((deferred && settled) == (grouped && !stopped && owed is Nothing));
    assert(holders == Some(1usize) ==> !settled);
}

fn advancing_preserves_the_prior_receipt(same: bool, previous: u64, time: i64, next: u64, stamp: i64) {
    let advance = writer_step::submission_advance(same, previous, time, next, stamp);
    let prior = writer_step::receipt_origin(same, previous, time, next, stamp);
    let current = writer_step::receipt_origin(same, next, stamp, next, stamp);
    let register = writer_step::register_advance(true, previous, next);
    assert(advance ==> current && (prior == (previous != 0)));
    assert(advance && register ==> previous < u64::MAX && next == previous + 1);
    assert(advance && !register ==> previous + 1 < next);
}

/// An empty roll promotes exactly its own matching roster. A delayed installation cannot
/// demote the resulting record, and a roll cannot recreate a handed-over entry.
fn empty_predecessor(base: u64, next: u64, id: u128, stored: u128, here: bool, agrees: bool) {
    let decision = keepers_step::preserve(next, base, id, stored);
    let opens = keepers_step::open_genesis(stored, id, here);
    assert((decision == Ok(true) && here) == (next == base && opens));
    let promote = keepers_step::change(Form::Genesis, Some((Form::Roster, agrees)));
    assert((promote is SaveGenesis) == agrees);
    assert((promote is Conflict) == !agrees);
    let retry = keepers_step::change(Form::Roster, Some((Form::Genesis, agrees)));
    let repeat = keepers_step::change(Form::Genesis, Some((Form::Genesis, agrees)));
    assert(retry == repeat);
    assert((retry is Keep) == agrees);
    assert(!(retry is NewRoster));
    let gone = keepers_step::change(Form::Genesis, None);
    assert(gone is Lost);
}

/// A turn that owes nothing leaves no clock behind that its answer was judged by.
proof fn no_answer_leaves_before_its_clock<T>(clock: bool, effect: Option<T>)
    requires writer_step::owed_by(clock, effect) is Nothing,
    ensures !clock, effect is None,
{
}

/// Once a decision took the clock, the next flush writes nothing.
proof fn a_clock_is_owed_once<T>()
    ensures writer_step::owed_by::<T>(false, None) is Nothing,
{
}

/// A clock that is pending without bytes would be carried as none at all.
proof fn an_absent_clock_is_the_empty_field(clock: Vec<u8>)
    requires clock@.len() == 0,
    ensures writer_step::clock_bytes(Some(clock)) == writer_step::clock_bytes(None),
{
    assert(clock@ =~= Seq::<u8>::empty());
}

/// Neighbours in order put every earlier correction before every later one.
proof fn ordered_corrections_ascend(pairs: Seq<(u64, u32)>, first: int, last: int)
    requires
        0 <= first < last < pairs.len(),
        forall|at: int| 1 <= at < pairs.len() ==> text_sample_step::before(pairs[at - 1], #[trigger] pairs[at]),
    ensures text_sample_step::before(pairs[first], pairs[last]),
    decreases last - first,
{
    assert(text_sample_step::before(pairs[last - 1], pairs[last]));
    if first < last - 1 {
        ordered_corrections_ascend(pairs, first, last - 1);
    }
}

/// So a record that a fold admits settles no correction of one decision and owner twice.
proof fn ordered_corrections_name_each_once(pairs: Seq<(u64, u32)>, first: int, last: int)
    requires
        0 <= first < last < pairs.len(),
        forall|at: int| 1 <= at < pairs.len() ==> text_sample_step::before(pairs[at - 1], #[trigger] pairs[at]),
    ensures pairs[first] != pairs[last],
{
    ordered_corrections_ascend(pairs, first, last);
}

/// A row that any read finds hidden was retracted for the question that asks of every version.
proof fn what_one_cut_hides_the_last_cut_hides(last: u64, cut: u64, mask: u64)
    requires
        forall|every: u64| #[trigger] masks_step::sees(last, every),
        masks_step::sees(cut, mask),
    ensures masks_step::sees(last, mask), cut <= last,
{
    assert(masks_step::sees(last, cut));
}

/// Where the starts ascend, a test of them leaves one last window, whichever way it is searched for.
proof fn the_last_window_is_one<F: Fn(usize) -> bool>(starts: F, count: usize, one: Option<usize>, other: Option<usize>)
    requires
        forall|at: usize, later: usize| at <= later < count && #[trigger] call_ensures(starts, (later,), true)
            ==> !(#[trigger] call_ensures(starts, (at,), false)),
        held_step::is_last(starts, count, one),
        held_step::is_last(starts, count, other),
    ensures one == other,
{
    match (one, other) {
        (Some(one), Some(other)) => {
            if one < other {
                assert(!call_ensures(starts, ((one + 1) as usize,), false));
            } else if other < one {
                assert(!call_ensures(starts, ((other + 1) as usize,), false));
            }
        }
        (Some(one), None) => { assert(!call_ensures(starts, (0usize,), false)); }
        (None, Some(other)) => { assert(!call_ensures(starts, (0usize,), false)); }
        (None, None) => {}
    }
}

/// The components of two databases have one length. So no key lies in the directories of both.
proof fn a_key_lies_in_one_directory(one: Seq<u8>, other: Seq<u8>, key: Seq<u8>)
    requires
        one.len() == other.len(),
        scoped_path_step::holds(one, key),
        scoped_path_step::holds(other, key),
    ensures one == other,
{
}

/// A directory does not hold itself, so a sweep of its objects never names the directory.
proof fn a_directory_is_no_object_of_its_own(directory: Seq<u8>)
    ensures !scoped_path_step::holds(directory, directory),
{
}

}
