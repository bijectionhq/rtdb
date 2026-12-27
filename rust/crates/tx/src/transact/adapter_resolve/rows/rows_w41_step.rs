//! Which of two changes to a table a guard meets first.
//!
//! `verification/verus/w41_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The earlier of two positions. A change that did not happen has none.
pub(crate) open spec fn first(held: Option<u64>, other: Option<u64>) -> Option<u64> {
    match (held, other) {
        (Some(one), Some(two)) => if one <= two { Some(one) } else { Some(two) },
        (Some(one), None) => Some(one),
        (None, other) => other,
    }
}

}

/// Only selected erases need a recorded position to distinguish an edit ahead of the head from lost history.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (selected ==> positioned)))]
pub(crate) fn erase_known(selected: bool, positioned: bool) -> bool {
    !selected || positioned
}

/// Missing versions can be explained by an earlier generation or by an erase since the basis.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!superseded && !erased)))]
pub(crate) fn gap_covered(superseded: bool, erased: bool) -> bool {
    superseded || erased
}

/// A persisted redaction needs the masks to account for the original version.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (redacted ==> explained)))]
pub(crate) fn image_known(redacted: bool, explained: bool) -> bool {
    !redacted || explained
}

/// Only a version invisible at both ends may lack an edit position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    hidden ==> out == Ok(None),
    !hidden ==> out == Err(error),
))]
pub(crate) fn hidden_position<T, E>(hidden: bool, error: E) -> Result<Option<T>, E> {
    if hidden { Ok(None) } else { Err(error) }
}

/// The position of the first of two changes, or none where neither happened.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == first(held, other)))]
pub(crate) fn first_of(held: Option<u64>, other: Option<u64>) -> Option<u64> {
    let Some(left) = held else { return other; };
    let Some(right) = other else { return held; };
    if right < left { other } else { held }
}
