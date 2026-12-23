use vstd::prelude::*;

use crate::part::{layout, split};

verus! {

/// What was written before `rest` is read back whole, and `rest` with it.
pub proof fn a_part_reads_back(part: Option<Seq<u8>>, rest: Seq<u8>)
    requires part matches Some(held) ==> held.len() <= 65535,
    ensures split(layout(part) + rest) == Some((part, rest)),
{
    let bytes = layout(part) + rest;
    match part {
        None => { assert(bytes.subrange(1, bytes.len() as int) =~= rest); }
        Some(held) => {
            let high = held.len() / 256;
            let low = held.len() % 256;
            assert(high <= 255 && low <= 255 && high * 256 + low == held.len());
            assert(bytes[0] == 1 && bytes[1] == high as u8 && bytes[2] == low as u8);
            let end = 3 + held.len();
            assert(bytes.subrange(3, end as int) =~= held);
            assert(bytes.subrange(end as int, bytes.len() as int) =~= rest);
        }
    }
}

/// Bytes that hold a part are the bytes of that part, so a part has one encoding.
pub proof fn a_part_has_one_encoding(bytes: Seq<u8>)
    requires split(bytes) is Some,
    ensures ({
        let (part, rest) = split(bytes).unwrap();
        bytes == layout(part) + rest
    }),
{
    let (part, rest) = split(bytes).unwrap();
    if bytes[0] == 0 {
        assert(bytes =~= layout(part) + rest);
    } else {
        let held = bytes[1] * 256 + bytes[2];
        assert(held / 256 == bytes[1] && held % 256 == bytes[2]);
        assert(part.unwrap().len() == held);
        assert(bytes =~= layout(part) + rest);
    }
}

}
