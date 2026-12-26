// What a reader and a merger of stored sketches rely on.

use crate::register_step::{raised, union, unions_group, MAX_RANK};
use crate::registers::{check, register, registers, sketch, union_of};
use vstd::prelude::*;

verus! {

/// Merging the same catalog contribution twice reproduces its exact stored bytes.
fn merging_a_copy_preserves_every_byte(stored: &[u8]) {
    match union_of(stored, stored) {
        Ok(repeated) => { assert(repeated@ == stored@); }
        Err(reason) => { assert(reason is Uneven && stored@.len() % 4 != 0); }
    }
}

/// Combining pages before merging the catalog gives the same register values as merging one page at a time.
fn page_groups_preserve_registers(a: &[u8], b: &[u8], c: &[u8])
    requires a@.len() == b@.len() == c@.len(), a@.len() % 4 == 0,
{
    let Ok(ab) = union_of(a, b) else { assert(false); return; };
    let Ok(bc) = union_of(b, c) else { assert(false); return; };
    let Ok(left) = union_of(ab.as_slice(), c) else { assert(false); return; };
    let Ok(right) = union_of(a, bc.as_slice()) else { assert(false); return; };
    proof {
        unions_group(registers(a@), registers(b@), registers(c@));
        assert(registers(left@) == registers(right@));
    }
}

/// The union of two stored sketches of one size is a sketch of that size that a reader accepts.
fn a_union_of_sketches_is_read(left: &[u8], right: &[u8], Ghost(bits): Ghost<u32>)
    requires sketch(left@, bits), sketch(right@, bits),
{
    match union_of(left, right) {
        Ok(both) => {
            proof {
                assert forall|i: int| 0 <= i < both@.len() / 4 implies 0 <= #[trigger] register(both@, i) <= MAX_RANK - bits by {
                    assert(registers(both@)[i] == union(registers(left@), registers(right@))[i]);
                    assert(registers(left@)[i] == register(left@, i) && registers(right@)[i] == register(right@, i));
                    assert(register(both@, i) == raised(register(left@, i), register(right@, i)));
                }
                assert(sketch(both@, bits));
            }
            let read = check(both.as_slice());
            assert(read is Ok);
        }
        Err(_) => { assert(false); }
    }
}

}
