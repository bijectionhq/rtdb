//! Below what no restore goes.

use crate::floor_step::{FloorSource, source};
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

}
