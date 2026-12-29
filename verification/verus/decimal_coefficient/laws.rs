// What the bytes of a coefficient spell.

use crate::coefficient::{followed_by, spelled};
use vstd::prelude::*;

verus! {

// LAW: one byte is a signed byte.
pub proof fn one_byte_is_signed(byte: u8)
    ensures spelled(seq![byte]) == (if byte >= 128 { byte - 256 } else { byte as int }),
{
    let bytes = seq![byte];
    assert(bytes.drop_last().len() == 0);
    reveal_with_fuel(followed_by, 2);
}

// LAW: a byte appended to a coefficient multiplies it by 256 and is added.
pub proof fn a_byte_more(bytes: Seq<u8>, byte: u8)
    requires bytes.len() > 0,
    ensures spelled(bytes.push(byte)) == spelled(bytes) * 256 + byte,
{
    reveal(followed_by);
    assert(bytes.push(byte).drop_last() == bytes);
}

}
