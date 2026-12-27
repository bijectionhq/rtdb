//! Composition laws for the image roots and the records of an embedded log.

use crate::record_step;
use vstd::prelude::*;

verus! {



/// Two records with the same bytes, each with the true length of its header, have the same header and the same body.
proof fn a_record_has_one_reading(
    salt: Seq<u8>, length: Seq<u8>, header: Seq<u8>, body: Seq<u8>,
    salt2: Seq<u8>, length2: Seq<u8>, header2: Seq<u8>, body2: Seq<u8>,
)
    requires
        salt.len() == 32, length.len() == 4, record_step::stated(length) == header.len(),
        salt2.len() == 32, length2.len() == 4, record_step::stated(length2) == header2.len(),
        record_step::laid(salt, length, header, body) == record_step::laid(salt2, length2, header2, body2),
    ensures salt == salt2, length == length2, header == header2, body == body2,
{
    let one = record_step::laid(salt, length, header, body);
    let other = record_step::laid(salt2, length2, header2, body2);
    assert(salt =~= one.subrange(0, 32) && salt2 =~= other.subrange(0, 32));
    assert(length =~= one.subrange(32, 36) && length2 =~= other.subrange(32, 36));
    let end: int = header.len() as int + 36;
    assert(header =~= one.subrange(36, end) && header2 =~= other.subrange(36, end));
    assert(body =~= one.subrange(end, one.len() as int) && body2 =~= other.subrange(end, other.len() as int));
}

/// The limit of a record is a limit of its header alone, whatever the body is.
proof fn the_overhead_bounds_the_header(header: nat, body: nat)
    ensures record_step::fits(header as int + body as int + 36, body as int, 292) <==> header <= 256,
{
}

}
