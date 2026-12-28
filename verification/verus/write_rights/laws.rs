//! Write admission across the native, session and typed paths.

use crate::effect_use::{Does, EffectUse};
use crate::set::{Grant, Right, RightSet, WritePath, WriteUse};
use vstd::prelude::*;

verus! {

/// Project what a grant must hold onto the three rights in the transaction law.
// lean-link: write_rights
pub struct WriteNeeds {
    pub erase: bool,
    pub write: bool,
    pub read: bool,
}

// lean-link: write_rights = RTDB.Transaction.WriteRights.needs
pub open spec fn needs(path: WritePath, used: WriteUse) -> WriteNeeds {
    WriteNeeds {
        erase: used.erases,
        write: used.writes || path is Session,
        read: used.reads || (path is Native && !used.erases && !used.writes),
    }
}

fn a_write_needs_the_right_of_all_that_it_does(held: RightSet, path: WritePath, used: WriteUse) {
    let needed = RightSet::of_write(path, used);
    assert(held.covers(needed) ==> {
        &&& used.erases ==> held.holds(Right::Erase)
        &&& used.writes ==> held.holds(Right::Write)
        &&& used.reads ==> held.holds(Right::Read)
    });
}

fn no_effect_goes_without_a_right(path: WritePath, used: WriteUse)
    requires used.erases || used.writes || used.reads || !(path is Typed),
{
    let empty = RightSet::empty();
    let needed = RightSet::of_write(path, used);
    assert(!empty.covers(needed));
}

fn the_paths_agree_on_an_ordinary_write(held: RightSet, one: WritePath, other: WritePath, used: WriteUse)
    requires used.writes,
{
    let a = RightSet::of_write(one, used);
    let b = RightSet::of_write(other, used);
    assert(held.covers(a) <==> held.covers(b));
}

fn only_a_session_asks_write_of_an_erase_alone(held: RightSet, path: WritePath, reads: bool)
    requires held.holds(Right::Erase), reads ==> held.holds(Right::Read),
{
    let needed = RightSet::of_write(path, WriteUse { erases: true, writes: false, reads });
    assert(held.covers(needed) <==> !(path is Session) || held.holds(Right::Write));
}

fn erase_is_asked_only_of_an_erase(held: RightSet, path: WritePath, used: WriteUse)
    requires held.holds(Right::Read), held.holds(Right::Write), !held.holds(Right::Erase),
{
    let needed = RightSet::of_write(path, used);
    assert(held.covers(needed) <==> !used.erases);
}

fn an_admitted_request_holds_each_right(held: RightSet, needed: RightSet, right: Right)
    requires needed.holds(right),
{
    let answer = held.grant(needed);
    proof {
        if answer is Whole {
            held.covered_holds(needed, right);
            assert(held.holds(right));
        }
    }
}

fn a_request_without_a_right_is_refused(held: RightSet) {
    let answer = held.grant(RightSet::empty());
    assert(!(answer is Whole));
}

fn a_grant_is_told_as_read_only_to_a_writer_alone(held: RightSet, needed: RightSet) {
    let answer = held.grant(needed);
    proof {
        if answer is ReadOnly {
            assert(held.holds(Right::Read) && !held.holds(Right::Write) && needed.holds(Right::Write));
            if held.covers(needed) {
                held.covered_holds(needed, Right::Write);
            }
            assert(!held.covers(needed));
        }
    }
}

fn a_wider_grant_admits_no_less(held: RightSet, wider: RightSet, path: WritePath, used: WriteUse)
    requires wider.covers(held),
{
    let needed = RightSet::of_write(path, used);
    let first = held.grant(needed);
    let second = wider.grant(needed);
    proof {
        if first is Whole {
            if held.holds(Right::Erase) { wider.covered_holds(held, Right::Erase); }
            if held.holds(Right::Write) { wider.covered_holds(held, Right::Write); }
            if held.holds(Right::Read) { wider.covered_holds(held, Right::Read); }
            assert(wider.covers(needed));
            assert(second is Whole);
        }
    }
}

fn an_open_write_covers_all_but_an_erase(held: RightSet, used: WriteUse)
    requires !used.erases,
{
    let open = RightSet::of_write(WritePath::Session, WriteUse::unknown());
    let asked = RightSet::of_write(WritePath::Session, used);
    assert(held.covers(open) ==> held.covers(asked));
}

pub(crate) fn a_grant_admits_what_the_write_needs(held: RightSet, path: WritePath, used: WriteUse) {
    let needed = RightSet::of_write(path, used);
    let answer = held.grant(needed);
    let ghost asked = needs(path, used);
    assert(needed.mask() == 0 <==> !asked.erase && !asked.write && !asked.read);
    assert(held.covers(needed) <==> {
        &&& asked.erase ==> held.holds(Right::Erase)
        &&& asked.write ==> held.holds(Right::Write)
        &&& asked.read ==> held.holds(Right::Read)
    });
    assert(answer is Whole <==> needed.mask() != 0 && held.covers(needed));
}

/// A right alone admits its own work and no other: who may only read can neither write nor erase, who may only write learns
/// nothing of stored rows, and Erase does not follow from Write.
pub(crate) fn a_right_alone_admits_its_own_work(right: Right, path: WritePath, used: WriteUse) {
    let out = RightSet::only(right).grant(RightSet::of_write(path, used));
    assert(out is Whole ==> {
        &&& used.erases ==> right == Right::Erase
        &&& used.writes ==> right == Right::Write
        &&& used.reads ==> right == Right::Read
    });
}

/// A set that grows by one right gains that right and nothing else.
pub(crate) fn a_grant_grows_by_what_is_named(held: RightSet, right: Right, other: Right) {
    let before = held.contains(other);
    let after = held.with(right).contains(other);
    assert(after == (before || other == right));
}

/// An effect that was counted asks for its right on every path, whatever is counted after it and whatever the other branch does.
pub(crate) fn a_counted_effect_is_asked(
    held: RightSet, before: EffectUse, does: Does, later: Does, other: EffectUse, path: WritePath, reads: bool,
) {
    let used = before.with(does).with(later).and(other);
    let needed = RightSet::of_write(path, WriteUse { erases: used.erases, writes: used.writes, reads });
    assert(held.covers(needed) && does is Erases ==> held.holds(Right::Erase));
    assert(held.covers(needed) && does is Writes ==> held.holds(Right::Write));
}

}
