//! A name of the recovery history under racing copies and retirements.

use crate::ship_step::*;
use vstd::prelude::*;

verus! {

/// What stands under one name: nothing, an empty object, or a copy.
#[derive(Clone, Copy)]
pub enum Object {
    None,
    Empty,
    Copy(u64),
}

fn looked(object: Object, copy: u64) -> (out: Stands)
    ensures
        out is Nothing <==> object is None,
        out is Retired <==> object is Empty,
        out is Shipped <==> object == Object::Copy(copy),
{
    match object {
        Object::None => stands(None),
        Object::Empty => stands(Some((true, false))),
        Object::Copy(held) => stands(Some((false, held == copy))),
    }
}

/// A create of `copy` that arrives after the name was retired changes nothing and is not told as shipped. A create over an
/// empty place lands, and one over the same copy is told as shipped.
pub fn a_retired_name_takes_no_copy(object: Object, copy: u64) -> (out: (Object, bool))
    ensures
        object is Empty ==> out.0 is Empty && !out.1,
        out.1 ==> out.0 == Object::Copy(copy),
        object matches Object::Copy(held) ==> out.0 == object,
{
    match looked(object, copy) {
        Stands::Nothing => (Object::Copy(copy), true),
        Stands::Shipped => (object, true),
        Stands::Retired | Stands::Other => (object, false),
    }
}

}
