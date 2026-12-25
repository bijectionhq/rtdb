// What a run of answers leaves behind.

use vstd::prelude::*;

use crate::heard_step::{Doubt, Heard, Reply};

verus! {

/// CONTROL-HEARD-1: once a process stayed silent, no later refusal is told as sure, however many answer after it.
fn a_silent_process_stays_in_doubt(before: Doubt, next: Reply, last: Reply) {
    let (doubt, _) = before.hears(Reply::Silent);
    let (doubt, _) = doubt.hears(next);
    let (_, heard) = doubt.hears(last);
    assert(last is Refused || last is RefusedUnrecorded ==> heard == (Heard::Refused { doubted: true }));
}

/// CONTROL-HEARD-2: a request that every process answered is told without a doubt.
fn no_doubt_without_silence(reply: Reply)
    requires !(reply is Silent),
{
    let (doubt, heard) = Doubt(false).hears(reply);
    assert(doubt == Doubt(false));
    assert(heard != (Heard::Refused { doubted: true }));
}

}
