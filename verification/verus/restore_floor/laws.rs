//! Below what no restore goes.

use crate::floor_step::{FloorSource, LossBirth, LossRoot, loss_floor, source};
use vstd::prelude::*;

verus! {

/// LAW: a history that began on another one always has somebody who tells its floor: the head or a birth record.
fn an_inherited_history_has_a_floor(raised: u64, succeeds_loss: bool, born: bool, unwoken: bool) -> (out: FloorSource)
    requires
        born || succeeds_loss,
    ensures
        !(out is Beginning),
{
    source(raised, succeeds_loss, born, unwoken)
}

/// LAW: the floor of a lost database's successor never lies above the cut that survived, so no floor takes history away that
/// the signed birth kept, and it never says "the beginning" of a history that survived from a later cut.
fn a_loss_floor_is_the_surviving_cut(birth: LossBirth, root: LossRoot) -> (out: Option<u64>)
    requires
        birth.cut is Some,
    ensures
        out matches Some(floor) ==> birth.cut == Some(floor),
{
    loss_floor(birth, root)
}

}
