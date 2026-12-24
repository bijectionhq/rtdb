//! Which integer casts can refuse nothing.
//!
//! A plan may ask such a cast of a row that another predicate leaves out. `verification/verus/widening` mounts this file.

#![allow(unexpected_cfgs)]

use crate::coercion::Width;

#[cfg(verus_keep_ghost)]
use crate::coercion::{Entering, most, refused};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an integer type of the width `wide` holds each integer of the width `narrow`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> forall|value: i128| (#[trigger] refused(Entering::Integer { value, width: narrow })) is None
        ==> refused(Entering::Integer { value, width: wide }) is None,
    out == (most(narrow) <= most(wide)),
))]
pub fn widens(narrow: Width, wide: Width) -> bool {
    match narrow {
        Width::W8 => true,
        Width::W16 => matches!(wide, Width::W16 | Width::W32 | Width::W64),
        Width::W32 => matches!(wide, Width::W32 | Width::W64),
        Width::W64 => matches!(wide, Width::W64),
    }
}
