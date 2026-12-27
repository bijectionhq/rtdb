//! A missing minimum closes every generation.
//! The initial floor has no register entry, so a present zero is never canonical.

#![allow(unexpected_cfgs)]

use rtdb_typed_model::generation_floor::GenerationFloor;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> floor is Exhausted,
    out matches Some(minimum) ==> floor == GenerationFloor::AtLeast(minimum),
))]
pub(super) fn write(floor: GenerationFloor) -> Option<u64> {
    match floor {
        GenerationFloor::AtLeast(minimum) => Some(minimum),
        GenerationFloor::Exhausted => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> field == Some(0u64),
    out matches Some(floor) ==> floor == match field {
        Some(minimum) => GenerationFloor::AtLeast(minimum),
        None => GenerationFloor::Exhausted,
    },
))]
pub(super) fn read(field: Option<u64>) -> Option<GenerationFloor> {
    match field {
        Some(0) => None,
        Some(minimum) => Some(GenerationFloor::AtLeast(minimum)),
        None => Some(GenerationFloor::Exhausted),
    }
}
