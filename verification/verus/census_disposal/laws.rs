// The disposal of one member of a census, over calls that repeat and cross.
use crate::{disposal_step::*, register::Ruling};
use vstd::prelude::*;

verus! {

/// CENSUS-DISPOSAL-1: the first receipt of a disposal stays, whatever is asked after it.
fn the_first_receipt_stays(own: bool, sound: bool, act: Act) {
    let ruling = disposing(Stage::Disposed, own, sound, act);
    assert(!(ruling is Write));
}

/// CENSUS-DISPOSAL-2: a member with a damaged head is never bound to a disposal, so no later act disposes of it.
fn a_damaged_member_is_never_disposed(own: bool, act: Act) {
    let ruling = disposing(Stage::Pending, own, false, act);
    assert(ruling is Refuse);
}

/// CENSUS-DISPOSAL-3: a hold decision about another epoch orders no Drop, and neither does one from before the freeze.
fn an_old_decision_orders_nothing(own: bool, sound: bool, ordered: bool) {
    let other = disposing(Stage::Frozen { same_epoch: false, ordered }, own, sound, Act::OrderDrop);
    let early = disposing(Stage::Disposing, own, sound, Act::OrderDrop);
    assert(!(other is Write) && !(other is Keep));
    assert(!(early is Write) && !(early is Keep));
}

/// CENSUS-DISPOSAL-4: a repeated order of a Drop keeps the first time, so both have one receipt.
fn a_repeated_order_keeps_its_time(own: bool, sound: bool) {
    let ruling = disposing(Stage::Frozen { same_epoch: true, ordered: true }, own, sound, Act::OrderDrop);
    assert(!(ruling is Write));
}

}
