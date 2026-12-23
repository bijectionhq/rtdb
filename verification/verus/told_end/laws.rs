//! A reader deletes what it keeps of a database that is told as dropped, so only the proof of a drop is told as one.

use super::told_end::{AudienceRead, EndKind, EndRead, LossRead, NameRead, ToldEnd, hears_end, read_end, told_end};
use vstd::prelude::*;

verus! {

/// TOLD-1: without a recorded drop, no name, loss or other End is told as a drop.
fn a_drop_needs_its_proof(end: EndRead, loss: LossRead, name: NameRead)
    requires !(end is Dropped),
{
    let told = told_end(end, false, loss, name);
    assert(!(told is Dropped));
}

/// TOLD-2: a database whose data others carry on is never told as dropped, whatever its name says.
fn data_that_lives_on_is_no_drop(kind: EndKind, loss: LossRead, name: NameRead)
    requires kind != (EndKind::Terminal { named: false }),
{
    let told = told_end(read_end(kind), false, loss, name);
    assert(!(told is Dropped));
}

/// TOLD-3: a dropped head is told as dropped, so no reader keeps the data for ever.
fn a_dropped_head_is_told(kept: bool, loss: LossRead, name: NameRead) {
    let told = told_end(read_end(EndKind::Terminal { named: false }), kept, loss, name);
    assert(told is Dropped);
}

/// TOLD-4: a loss that is declared and not sealed ends nothing.
fn a_pending_loss_waits_for_its_seal(name: NameRead)
    requires !(name is Own), !(name is Successor),
{
    let told = told_end(EndRead::Silent, false, LossRead::Pending, name);
    assert(!(told is Lost));
}

/// TOLD-5: the birth key alone admits nobody. A caller that the birth did not admit, or whose grant does not cover the
/// database, hears nothing, whichever key it names.
fn the_birth_key_alone_admits_nobody(same_birth: bool, audience: AudienceRead, covered: bool)
    requires !(audience is Admits) || !covered,
{
    let heard = hears_end(same_birth, audience, covered);
    assert(!heard);
}

/// TOLD-6: a record that keeps no audience tells its end to nobody.
fn an_unrecorded_audience_hears_nothing(same_birth: bool, covered: bool) {
    let heard = hears_end(same_birth, AudienceRead::Unrecorded, covered);
    assert(!heard);
}

/// TOLD-7: whom the birth admitted still hears the end after disposal.
fn an_admitted_reader_hears_the_end() {
    let heard = hears_end(true, AudienceRead::Admits, true);
    assert(heard);
}

}
