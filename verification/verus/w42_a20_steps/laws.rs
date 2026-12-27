//! The tags compose without changing the order cursor or erasing any other octet.

use crate::timer_w42_step::stamped;
use vstd::prelude::*;

verus! {

proof fn timer_names_exclude_the_nil_cursor(bytes: Seq<u8>)
    requires bytes.len() == 16,
    ensures
        128 <= stamped(bytes)[6] < 144,
        128 <= stamped(bytes)[8] < 192,
        forall|i: int| 0 <= i < 16 && i != 6 && i != 8 ==> #[trigger] stamped(bytes)[i] == bytes[i],
{
}

proof fn stamping_a_timer_twice_preserves_its_name(bytes: Seq<u8>)
    requires bytes.len() == 16,
    ensures stamped(stamped(bytes)) == stamped(bytes),
{
    let name = stamped(bytes);
    assert(name[6] as int % 16 == bytes[6] as int % 16);
    assert(name[8] as int % 64 == bytes[8] as int % 64);
    assert(stamped(name) =~= name);
}

}
