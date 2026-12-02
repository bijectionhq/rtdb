use crate::codec::supported_codec;
use vstd::prelude::*;

verus! {

pub fn window_includes_current_and_previous(current: u64) {
    let current_supported = supported_codec(current, current);
    assert(current_supported);
    if current > 0 {
        let previous_supported = supported_codec(current, current - 1);
        assert(previous_supported);
    }
}

pub fn future_codec_refuses(current: u64, observed: u64)
    requires current < observed,
{
    let supported = supported_codec(current, observed);
    assert(!supported);
}

}
