// What the catalog relies on when it stores the declaration of a spatial index.

use crate::frame::{laid, read, write};
use vstd::prelude::*;

verus! {

/// Two names have different declarations.
proof fn bytes_name_one_encoding(a: Seq<u8>, b: Seq<u8>)
    requires laid(a) == laid(b),
    ensures a == b,
{
    assert(laid(a).skip(2) =~= a);
    assert(laid(b).skip(2) =~= b);
}

/// A name that is stored reads back.
fn a_name_reads_back(name: &[u8]) {
    if let Some(bytes) = write(name) {
        match read(bytes.as_slice()) {
            Ok(found) => {
                proof { bytes_name_one_encoding(found@, name@); }
                assert(found@ == name@);
            }
            Err(_) => { assert(false); }
        }
    }
}

}
