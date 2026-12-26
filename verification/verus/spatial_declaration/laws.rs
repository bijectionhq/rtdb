// What the catalog relies on when it stores the declaration of a spatial index.

use crate::frame::{laid, partition_column, partition_width, read, write};
use vstd::prelude::*;

verus! {

fn extending_a_partition_needs_a_slot_and_a_new_stored_name(
    prior: usize, bytes: usize, reserved: bool, fresh: bool,
)
    requires prior < usize::MAX,
{
    let fits = partition_width(prior + 1);
    let stored = partition_column(bytes, reserved, fresh);
    assert((fits && stored) <==> (prior < 16 && bytes != 0 && !reserved && fresh));
}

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

/// The other half of StoredRecords.spatialDeclaration_iff.
/// A successful read consumes exactly the only image the writer can emit.
fn accepted_bytes_write_back(bytes: &[u8]) {
    if let Ok(name) = read(bytes) {
        match write(name) {
            Some(image) => { assert(image@ == bytes@); }
            None => { assert(false); }
        }
    }
}

fn a_suffix_is_refused(name: &[u8], longer: &[u8])
    requires
        name@.len() <= 255,
        longer@.len() > laid(name@).len(),
        longer@.take(laid(name@).len() as int) == laid(name@),
{
    if let Ok(found) = read(longer) {
        assert(longer@[1] == laid(name@)[1]);
        assert(found@.len() == name@.len());
        assert(false);
    }
}

}
