// What a stream of XORed floats relies on: the reader and the writer hold the same forms.

use crate::window_step::{coded, kept, open_sized, opened, step, Coded, Window};
use crate::value_stream::{one_stored_form, read_values, stores, write_values};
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

/// Every stream of values reads back as it was written.
fn written_values_read_back(values: &[u64]) {
    let bytes = write_values(values);
    let read = read_values(bytes.as_slice(), values.len());
    assert(stores(bytes@, values@));
    assert(read matches Ok(again) && again@ == values@);
}

/// Bytes that are read as values are what a writer writes for them.
fn values_have_one_stored_form(bytes: &[u8], count: usize) {
    if let Ok(values) = read_values(bytes, count) {
        let again = write_values(values.as_slice());
        proof { one_stored_form(bytes@, again@, values@); }
        assert(again@ == bytes@);
    }
}

}
