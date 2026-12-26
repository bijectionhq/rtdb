// What the class of a gated arm promises its sources.
use crate::class_step::{SourceClass, arm_class, complete, retired_source};
use vstd::prelude::*;

verus! {

/// A complete authority answer has a decision at each recorded position and no decision outside that range.
fn authority_positions_agree(decided: usize, recorded: usize, at: usize) {
    if complete(decided, recorded) {
        assert((at < recorded) == (at < decided));
    }
}

/// An arm is retired only on what is known of every source, and only for a source that is to be retired.
fn an_arm_is_retired_only_for_a_retired_source(classes: &[SourceClass], at: usize)
    requires at < classes@.len(),
{
    let arm = arm_class(classes);
    let selected = retired_source(at, classes[at]);
    assert(selected is Some ==> arm is Retire || arm is Withhold);
    assert(selected matches Some(index) ==> index == at);
    assert(arm is Retire && selected is None ==> classes@[at as int] is Live);
    assert(arm is Retire ==> !(classes@[at as int] is Withhold));
    assert(arm is Live ==> classes@[at as int] is Live);
}

}
