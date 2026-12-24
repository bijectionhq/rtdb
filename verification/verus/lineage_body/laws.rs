use crate::codec::{Image, image_exact, image_spec};
use crate::stored::{Body, same_edges};
use vstd::prelude::*;

verus! {

// LAW: a manifest that was written is read, with every field as it was.
fn a_written_manifest_reads_back(written: &Body) {
    if let Some(bytes) = written.written() {
        let read = Body::read(bytes.as_slice());
        assert(read is Some) by {
            if read is None { assert(image_spec(written) != bytes@); }
        }
        if let Some(body) = read {
            proof { image_exact(written, &body); }
            assert(written.same(&body));
        }
    }
}

// LAW: two manifests that differ in a field have different bytes.
fn one_image_is_of_one_manifest(one: &Body, other: &Body) {
    if let (Some(first), Some(second)) = (one.written(), other.written()) {
        proof { if first@ == second@ { image_exact(one, other); } }
        assert(first@ == second@ ==> one.same(other));
    }
}

// LAW: a manifest that names no write is neither written nor read.
fn a_manifest_without_a_write_is_refused(body: &Body, stored: &[u8])
    requires body.write == 0, body.fits(), stored@ == image_spec(body),
{
    let written = body.written();
    assert(written is None);
    let read = Body::read(stored);
    proof {
        if read is Some {
            image_exact(body, &read->0);
            same_edges(*body, read->0);
        }
    }
    assert(read is None);
}

// LAW: a manifest with an edge behind one of a greater child, or of the same one, is neither written nor read.
fn an_edge_out_of_order_is_refused(body: &Body, stored: &[u8], Ghost(i): Ghost<int>, Ghost(j): Ghost<int>)
    requires
        0 <= i < j < body.edges@.len(), body.edges@[j].child <= body.edges@[i].child,
        body.fits(), stored@ == image_spec(body),
{
    proof { assert(!(body.edges@[i].child < body.edges@[j].child)); }
    let written = body.written();
    assert(written is None);
    let read = Body::read(stored);
    proof {
        if read is Some {
            image_exact(body, &read->0);
            same_edges(*body, read->0);
        }
    }
    assert(read is None);
}

} // verus!
