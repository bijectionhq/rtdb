// What a view key relies on: the bytes of its overlay say what was written, and there are no other bytes for it.

use crate::byte_reader::{Misread, Reader};
use crate::overlay::{Entry, entry_bytes, one_entry, read, write};
use vstd::prelude::*;

verus! {

/// VIEW-OVERLAY-1: an entry reads back as it was written, and the bytes behind it are left.
fn a_written_entry_reads_back(entry: Entry, rest: &[u8]) {
    let mut out: Vec<u8> = Vec::new();
    entry.write(&mut out);
    out.extend_from_slice(rest);
    let mut input = Reader::new(out.as_slice());
    assert(input.rest() =~= entry_bytes(entry) + rest@);
    let again = Entry::read(&mut input);
    proof { one_entry(entry, entry, rest@, rest@); }
    assert(again is Ok);
    proof { one_entry(entry, again->Ok_0, rest@, input.rest()); }
    assert(again == Ok::<Entry, Misread>(entry) && input.rest() == rest@);
}

/// VIEW-OVERLAY-2: bytes that are read as an overlay are what is written for it.
fn an_overlay_has_one_stored_form(bytes: &[u8]) {
    if let Ok(overlay) = read(bytes) {
        let again = write(overlay.patches.as_slice(), overlay.entries.as_slice());
        assert(again is Ok);
        assert(again->Ok_0@ == bytes@);
    }
}

}
