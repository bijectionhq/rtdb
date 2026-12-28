// What a reader of headers relies on (`rtdb_format::event`).
use crate::{operation::Operation, stored_op::told};
use rtdb_storage_encoding::time::EventOp;
use vstd::prelude::*;

verus! {

/// The header and the event answer alike: whether the history is erased, and whether there is a document to read.
fn the_header_agrees_with_the_event<Body, Units>(operation: &Operation<Body, Units>) {
    let op = told(operation);
    let erases = operation.erases_history();
    let document = operation.document();
    assert(erases == (op is Erase));
    assert(document is Some <==> op is Put);
}

}
