//! The public refusal of an unavailable entropy source.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "Could not draw random bytes from the entropy source"@,
))]
pub(super) fn entropy_message() -> &'static str {
    "Could not draw random bytes from the entropy source"
}
