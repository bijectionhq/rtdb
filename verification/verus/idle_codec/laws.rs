use crate::codec::{Image, image, image_exact, read_image};
use crate::stored::Body;
use vstd::prelude::*;

verus! {

// LAW: the rounds that a Beacon was sealed with are the ones that every later reader opens, field by field.
fn a_beacon_reads_back(written: &Body) {
    let bytes = image(written);
    let read = read_image::<Body>(bytes.as_slice());
    assert(read is Ok);
    match read {
        Ok(body) => {
            proof { image_exact(written, &body); }
            assert(written.same(&body));
        },
        Err(_) => {},
    }
}

// LAW: two bodies that differ in a field, such as one vote or one certificate, have different bytes. The seal of a frame
// covers the bytes, so it covers the fields.
fn one_image_is_of_one_beacon(one: &Body, other: &Body) {
    let (first, second) = (image(one), image(other));
    proof { if first@ == second@ { image_exact(one, other); } }
    assert(first@ == second@ ==> one.same(other));
}

// LAW: bytes behind the last round are refused.
fn a_longer_beacon_is_refused(written: &Body, stored: &[u8], Ghost(more): Ghost<Seq<u8>>)
    requires written.fits(), more.len() > 0, stored@ == written.ahead(more),
{
    let read = read_image::<Body>(stored);
    proof {
        if read is Ok {
            let body = read->Ok_0;
            written.exact(&body, more, Seq::empty());
            assert(false);
        }
    }
    assert(read is Err);
}

} // verus!
