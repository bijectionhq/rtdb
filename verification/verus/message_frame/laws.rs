// What a reader of a stream relies on.

use crate::message_frame::{least_multiple, placed_buffer, prefix_of, MessageFrame};
use vstd::prelude::*;
use vstd::std_specs::num::next_multiple_of;

verus! {

/// The body starts on the alignment, and the prefix states every byte before it.
fn a_body_starts_on_its_alignment(metadata: usize, continuation: bool, alignment: usize)
    requires alignment > 0,
{
    if let Some(frame) = MessageFrame::of(metadata, continuation, alignment) {
        proof { least_multiple(prefix_of(continuation) + metadata, alignment as int); }
        assert((frame.parts().0 + frame.parts().1) % alignment as int == 0);
        assert(frame.parts().1 == metadata + frame.parts().2);
        assert(frame.parts().2 < alignment);
    }
}

/// A buffer does not reach into the next one.
fn buffers_do_not_overlap(at: i64, first: usize, second: usize, alignment: usize)
    requires at >= 0, alignment > 0,
{
    proof {
        least_multiple(first as int, alignment as int);
        least_multiple(second as int, alignment as int);
    }
    if let Some((stated, next)) = placed_buffer(at, first, alignment) {
        assert(at + stated <= next);
        if let Some((_, end)) = placed_buffer(next, second, alignment) {
            assert(next + second <= end);
        }
    }
}

}
