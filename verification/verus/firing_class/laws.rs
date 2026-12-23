// What the class of a gated arm promises its sources.
use crate::class_step::{SourceClass, arm_class};
use vstd::prelude::*;

verus! {

/// An arm is retired only on what is known of every source, and only for a source that is to be retired.
fn an_arm_is_retired_only_for_a_retired_source(classes: &[SourceClass], at: usize)
    requires at < classes@.len(),
{
    let arm = arm_class(classes);
    assert(arm is Retire ==> !(classes@[at as int] is Withhold));
    assert(arm is Live ==> classes@[at as int] is Live);
}

}
