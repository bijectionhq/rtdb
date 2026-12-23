// What a sketch's owner relies on: what one value writes can be read, and stays below what the reader allows.

use crate::register_step::{is_register, place, raise};
use vstd::prelude::*;

verus! {

/// Whatever two readable registers and one value make is readable.
fn a_written_register_is_read(hash: u32, bits: u32, held: i32, other: i32)
    requires 1 <= bits <= 20,
{
    if is_register(held, bits) && is_register(other, bits) {
        let (_, rank) = place(hash, bits);
        let merged = raise(raise(held, rank), other);
        let read = is_register(merged, bits);
        assert(read && merged >= held && merged >= other && merged >= rank);
    }
}

}
