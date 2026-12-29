//! Plain put replay requires a stored image with the requested units.
use crate::replay_w49_step::accepts;
use vstd::prelude::*;

verus! {

proof fn put_requires_the_requested_units<T>(requested: T, stored: T)
    ensures
        accepts(Some(requested == stored)) <==> requested == stored,
        !accepts(None),
{
}

}
