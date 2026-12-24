// What a reader of the log relies on when it carries an operation that it does not interpret.

use crate::operation::{framed, key, operation, placed, tag_of};
use crate::varint::{append, bytes};
use vstd::prelude::*;

verus! {

/// No two operations have the same bytes.
proof fn bytes_name_one_operation(a: int, x: Seq<u8>, b: int, y: Seq<u8>)
    requires
        placed(a), placed(b), x.len() <= u64::MAX, y.len() <= u64::MAX, operation(a, x) == operation(b, y),
    ensures a == b, x == y,
{
    framed(a, x);
    framed(b, y);
}

/// What a writer frames under a placed tag, a reader takes for an operation of that tag.
fn a_framed_operation_keeps_its_tag(tag: u32, body: &[u8])
    requires placed(tag as int),
{
    let mut out: Vec<u8> = Vec::new();
    append(&mut out, tag as u64 * 8 + 2);
    append(&mut out, body.len() as u64);
    out.extend_from_slice(body);
    assert(out@ =~= operation(tag as int, body@));
    match tag_of(out.as_slice()) {
        Ok(read) => {
            proof {
                let same = choose|other: Seq<u8>| other.len() <= u64::MAX && out@ == #[trigger] operation(read as int, other);
                bytes_name_one_operation(tag as int, body@, read as int, same);
            }
            assert(read == tag);
        }
        Err(_) => { assert(false); }
    }
}

}
