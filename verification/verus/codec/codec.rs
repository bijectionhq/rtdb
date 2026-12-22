#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed == current || observed as int + 1 == current as int),
))]
// lean-link: codec = RTDB.Recovery.Image.supported
pub fn supported_codec(current: u64, observed: u64) -> bool {
    observed == current || (observed < current && current - observed == 1)
}
