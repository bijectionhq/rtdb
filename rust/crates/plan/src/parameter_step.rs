//! Slot coverage and normalization of statement arguments.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A position past the last declared slot has no constraint.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Slot { Ordinary, Endpoint }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Input<T> { Nullish(T), Temporal(T), Other(T) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> slots <= values,
))]
pub(crate) fn covers_slots(slots: usize, values: usize) -> bool {
    values >= slots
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
pub(crate) fn bind_value<T>(slot: Option<Slot>, input: Input<T>, null: T) -> Option<T> {
    match (slot, input) {
        (Some(Slot::Ordinary), Input::Nullish(_)) => Some(null),
        (Some(Slot::Endpoint), Input::Other(_)) => None,
        (_, Input::Nullish(value)) | (_, Input::Temporal(value)) | (_, Input::Other(value)) => Some(value),
    }
}
