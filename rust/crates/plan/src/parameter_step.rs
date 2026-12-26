//! Slot coverage and normalization of statement arguments.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A position past the last declared slot has no constraint.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: plan_parameters
pub(crate) enum Slot { Ordinary, Endpoint }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: plan_parameters
pub(crate) enum Input<T> { Nullish(T), Temporal(T), Other(T) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (slots <= values),
))]
// lean-link: plan_parameters = RTDB.Query.Parameters.coversSlots
pub(crate) fn covers_slots(slots: usize, values: usize) -> bool {
    values >= slots
}

/// The one-based spelling of the last possible index needs one more bit than a slot index.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (index as nat) + 1))]
// lean-link: plan_parameters = RTDB.Query.Parameters.sqlNumber
pub(crate) fn parameter_number(index: usize) -> u128 {
    index as u128 + 1
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: plan_parameters = RTDB.Query.Parameters.lookup
pub(crate) open spec fn bound_value_spec<T>(values: Seq<T>, index: usize) -> Result<T, nat> {
    if index < values.len() { Ok(values[index as int]) } else { Err((index as nat) + 1) }
}

}

/// Read exactly the addressed value or report the missing parameter in SQL numbering.
#[allow(clippy::indexing_slicing, reason = "The branch bounds the index by the supplied values.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (match out { Ok(value) => Ok(*value), Err(number) => Err(number as nat) })
        == bound_value_spec(values@, index),
    out is Ok <==> index < values@.len(),
    out matches Ok(value) ==> (index < values@.len() && *value == values@[index as int]),
    out matches Err(number) ==> number == index + 1,
))]
pub(crate) fn bound_value<T>(values: &[T], index: usize) -> Result<&T, u128> {
    if index < values.len() {
        Ok(&values[index])
    } else {
        Err(parameter_number(index))
    }
}

/// Only ordinary slots normalize undefined values to SQL null.
/// A PATCH endpoint retains the supplied datetime or absence and refuses any other value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match input {
        Input::Nullish(value) => if slot == Some(Slot::Ordinary) { Some(null) } else { Some(value) },
        Input::Temporal(value) => Some(value),
        Input::Other(value) => if slot == Some(Slot::Endpoint) { None } else { Some(value) },
    },
))]
// lean-link: plan_parameters = RTDB.Query.Parameters.bindValue
pub(crate) fn bind_value<T>(slot: Option<Slot>, input: Input<T>, null: T) -> Option<T> {
    match (slot, input) {
        (Some(Slot::Ordinary), Input::Nullish(_)) => Some(null),
        (Some(Slot::Endpoint), Input::Other(_)) => None,
        (_, Input::Nullish(value)) | (_, Input::Temporal(value)) | (_, Input::Other(value)) => Some(value),
    }
}
