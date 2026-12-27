#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an encoded write-admission payload is non-empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (len > 0usize),
))]
pub fn event_admission_nonempty(len: usize) -> bool {
    len > 0
}
