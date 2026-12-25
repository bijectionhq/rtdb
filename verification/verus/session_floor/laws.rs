//! What an await token tells and what a restore undoes.

use crate::floor_step::{FloorNamed, Named, floor_named};
use vstd::prelude::*;

verus! {

/// SESSION-FLOOR-1. Whatever a token awaits in a database that the caller may not read, the session answers as if the node did
/// not hold it.
fn a_hidden_database_is_answered_as_an_absent_one(highest: Option<i64>) -> (out: (FloorNamed, FloorNamed))
    ensures out.0 == out.1,
{
    (floor_named(Named::Hidden, highest), floor_named(Named::Absent, highest))
}

}
