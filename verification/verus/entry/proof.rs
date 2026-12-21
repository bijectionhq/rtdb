#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/schema/frame.rs"]
pub mod schema;

use schema::{Framed, Mismatch, SchemaId};
use vstd::prelude::*;

verus! {

fn gate(family: String, id: [u8; 32], payload: Vec<u8>, requested: &str, wanted: [u8; 32]) {
    let frame = Framed::from_parts(family, SchemaId(id), payload);
    let own = frame.open_as(frame.family(), frame.schema());
    assert(own matches Ok(bytes) && bytes@ == payload@);

    let result = frame.open_as(requested, SchemaId(wanted));
    assert((result is Ok) == (family@ == requested@ && id == wanted));
    assert(result matches Ok(bytes) ==> bytes@ == payload@);
    assert((result == Err(Mismatch::Family)) == (family@ != requested@));
    assert((result == Err(Mismatch::Schema)) == (family@ == requested@ && id != wanted));
}

}

fn main() {}
