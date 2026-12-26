use crate::parameter_step::{Input, bind_value, covers_slots};
use vstd::prelude::*;

verus! {

/// Every value past the last declared slot survives binding, including an explicit absence.
fn untyped_tail<T>(slots: usize, values: usize, index: usize, input: Input<T>, null: T) -> (out: Option<T>)
    requires slots <= index < values,
    ensures out == match input {
        Input::Nullish(v) => Some(v),
        Input::Temporal(v) => Some(v),
        Input::Other(v) => Some(v),
    },
{
    if covers_slots(slots, values) { bind_value(None, input, null) } else { None }
}

}
