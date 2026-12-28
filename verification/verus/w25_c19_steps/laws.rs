//! Composition of the production steps at retry, counting, sealing and answer boundaries.

use crate::{act_sends_step, import_step, stages_step};
use vstd::prelude::*;

verus! {

proof fn uncertainty_survives_the_next_refusal(prior: bool, unknown: bool, marked: bool)
    requires prior || unknown,
    ensures
        marked || act_sends_step::mark(act_sends_step::outstanding(prior, unknown), marked),
        act_sends_step::outstanding(act_sends_step::outstanding(prior, unknown), false),
{
}

proof fn a_new_erase_needs_its_own_complete_closure(source: bool, position: bool, complete: bool)
    requires import_step::admitted(!import_step::inherited(0, false), import_step::identifies(source, position) && complete),
    ensures source && position && complete,
{
}

proof fn a_replay_never_waits(replayed: bool, above: bool)
    requires replayed,
    ensures !stages_step::deferred(if stages_step::consult(replayed) { Some(above) } else { None }),
{
}

}
