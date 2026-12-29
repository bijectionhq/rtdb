use vstd::prelude::*;

use crate::access_step::{AccessVerb, Reach, act};
use crate::bits::{Access, Asked, RoleRights};
use crate::rights::{Right, RightSet};

verus! {

/// An assigned role can exercise a held database act exactly over a single database.
fn a_held_act_still_requires_database_coverage(
    signed: RightSet, access: Option<Access>, reach: Reach, verb: AccessVerb,
)
    requires act(verb),
{
    let role = RoleRights::assigned(signed, access);
    let held = role.holds_lifecycle(verb);
    let allowed = role.admits_lifecycle(reach, verb);
    assert(allowed <==> held && reach is Database);
    assert(held ==> access is Some);
}

/// What a leaf holds at any birth, and on whatever is asked without one, was signed for it, and it held it at some birth.
fn no_question_adds_a_right(leaf: RoleRights, asked: Asked, erase: bool, export: bool, right: Right) {
    let ever = leaf.at_some_birth().contains(right);
    let at_birth = leaf.at_birth(erase, export).contains(right);
    let on = leaf.on(asked).contains(right);
    assert(at_birth ==> ever);
    assert(on && !(asked is Feed) ==> ever);
    assert(ever || on ==> leaf.signed.holds(right));
}

/// A birth that extends nothing to the key of the chain gives what the chain has without naming any birth.
fn a_birth_that_extends_nothing_is_no_birth(leaf: RoleRights, right: Right) {
    let named = leaf.at_birth(false, false).contains(right);
    let unnamed = leaf.on(Asked::Other).contains(right);
    assert(named == unnamed);
}

/// Erase at one birth says nothing of Export there, and the other way round.
fn the_extension_of_one_right_leaves_the_other(leaf: RoleRights)
    requires leaf.gated.holds(Right::Erase), leaf.gated.holds(Right::Export),
{
    let erase = leaf.at_birth(true, false).contains(Right::Export);
    let export = leaf.at_birth(false, true).contains(Right::Erase);
    assert(!erase && !export);
}

/// Without any of the six low access bits, lifecycle authority keeps no row right.
fn who_orders_acts_alone_reads_and_writes_nothing(access: Access, rights: RightSet, right: Right)
    requires access.mask() & 0x3fu16 == 0,
{
    let bits = access.bits();
    assert(bits & 1u16 == 0 && bits & 2u16 == 0 && bits & 0x10u16 == 0 && bits & 0x20u16 == 0 && bits & 0u16 == 0) by (bit_vector)
        requires bits & 0x3fu16 == 0;
    let kept = access.database_rights(rights).contains(right);
    assert(!kept);
}

} // verus!
