//! What a declared loss never gives up without evidence.

use crate::evidence::*;
use crate::link::{Birth, Cut, Declared, Places, continues, cut_of, cut_told, link, names, same_place};
use vstd::prelude::*;

verus! {

/// Where no image reaches the End, an accepted record accounts for every position between the history that survives and
/// the End.
fn no_position_is_given_up_without_an_account(reach: Reach, from: u64, silent: usize, absent: usize, members: usize, position: u64)
    requires
        reach.unrooted,
        reach.accounted ==> reach.survivor + 1 == from && silent + absent == members,
        reach.survivor < position <= reach.end,
{
    let accepted = holds(reach);
    assert(accepted ==> from <= position && silent + absent == members);
}

/// A successor never starts above the End, so it claims no record that the lost log did not hold.
fn no_successor_starts_above_the_end(reach: Reach)
    requires
        reach.survivor > reach.end,
{
    let accepted = holds(reach);
    assert(!accepted);
}

/// A loss without its evidence ends a chain, whatever it names.
fn an_unread_loss_extends_no_chain(succeeds_itself: bool, named_before: bool) {
    let extended = extends(None, succeeds_itself, named_before);
    assert(!extended);
}

/// LOSS-LINK-1: whatever the birth of a new database says, a head without a declared loss admits nobody. It speaks of a lost
/// database whose head this Cell reads. A birth that names no lost one never asks ([`Linked::no_loss`]).
fn no_database_continues_a_history_without_its_declared_loss(child: u128, lost: u128, birth: Birth) {
    let admitted = link(child, lost, Declared::Nothing, birth);
    assert(!(admitted is Some));
}

/// LOSS-LINK-2: two databases that one declared loss admits are the same database. The End of a log is written once, so a lost
/// history goes on in one place.
proof fn a_loss_has_one_successor(declared: Declared, lost: u128, one: u128, other: u128)
    requires
        names(declared, lost, one),
        names(declared, lost, other),
    ensures
        one == other,
{
}

/// LOSS-LINK-3: a successor on the last checkpoint of the lost database starts exactly at its end, so it neither repeats a
/// position nor leaves one out.
fn the_successor_starts_where_the_history_ends(child: u128, lost: u128, declared: Declared, same_parent: bool, cap: u64)
    requires
        cut_of(declared) is Checkpoint,
{
    let ghost end = match cut_of(declared) { Cut::Checkpoint { through, .. } => through, _ => 0 };
    let admitted = link(child, lost, declared, Birth::Fork { same_parent, cap });
    assert(admitted is Some ==> cap == end && same_parent && names(declared, lost, child));
}

/// The basis of an End that stands above every image admits no successor. Only its control record does.
pub fn an_end_above_every_image_links_only_by_its_record(lost: u128, cut: Cut, recorded: Option<Places>, birth: Birth) -> (admitted: bool)
    ensures admitted ==> (recorded matches Some(places) && same_place(places.0, places.1)),
{
    match cut_told(true, cut, recorded) {
        Some(told) => continues(lost, &told, &birth),
        None => false,
    }
}

}
