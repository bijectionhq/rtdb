// What a stream of XORed floats relies on: the reader and the writer hold the same forms.

use crate::window_step::{coded, kept, open_sized, opened, step, Coded, Window};
use vstd::prelude::*;

verus! {

/// Every value reads back from the form in which it was written.
fn a_written_value_reads_back(open: Option<Window>, xor: u64)
    requires open_sized(open),
{
    let read = match step(open, xor) {
        Coded::Same => Some(0),
        Coded::Kept(window, bits) => kept(window, bits),
        Coded::Opened(window, bits) => opened(open, window, bits),
    };
    assert(read == Some(xor));
}

}
