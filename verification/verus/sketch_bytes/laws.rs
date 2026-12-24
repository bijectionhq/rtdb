// What a reader and a merger of stored sketches rely on.

use crate::register_step::{raised, union, MAX_RANK};
use crate::registers::{check, register, registers, sketch, union_of};
use vstd::prelude::*;

verus! {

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
