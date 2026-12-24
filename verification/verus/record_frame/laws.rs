// What the readers of the registers rely on: the lineage manifest, its indexes and the records beside it.

use crate::record_frame::*;
use vstd::prelude::*;

verus! {

// LAW: a record is read back whole in its own format, and refused in every other with the format that it has.
fn what_was_written_is_read_in_its_format_alone(format: u8, asked: u8, body: &[u8]) {
    let bytes = write(format, body);
    let answer = read(bytes.as_slice(), asked);
    proof {
        assert(bytes@[0] == format);
        assert(bytes@.skip(1) =~= body@);
        if answer is Ok {
            assert(record(asked, answer->Ok_0@)[0] == asked);
            assert(record(asked, answer->Ok_0@).skip(1) =~= answer->Ok_0@);
        }
        assert(asked == format ==> answer is Ok && answer->Ok_0@ == body@);
        assert(asked != format ==> answer == Err::<&[u8], Unread>(Unread::Foreign(format)));
    }
}

// LAW: one image is of one format and one body, so a compare of the stored bytes compares the records.
proof fn one_image_is_of_one_record(one: u8, a: Seq<u8>, other: u8, b: Seq<u8>)
    requires record(one, a) == record(other, b),
    ensures one == other, a == b,
{
    assert(record(one, a)[0] == one && record(other, b)[0] == other);
    assert(record(one, a).skip(1) =~= a);
    assert(record(other, b).skip(1) =~= b);
}

}
