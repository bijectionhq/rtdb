//! What an await token tells and what a restore undoes.

use crate::floor_step::{FloorNamed, await_token_db_visibility, floor_named};
use vstd::prelude::*;

verus! {

/// SESSION-FLOOR-1. Whatever a token awaits in a database that the caller may not read, the session answers as if the node did
/// not hold it.
fn a_hidden_database_is_answered_as_an_absent_one(highest: Option<i64>) -> (out: (FloorNamed, FloorNamed))
    ensures out.0 == out.1,
{
    let absent = await_token_db_visibility(false, true, true);
    let hidden = await_token_db_visibility(true, false, false);
    let readable = await_token_db_visibility(true, false, true);
    assert(absent is Absent && hidden is Hidden && readable is Readable);
    (floor_named(hidden, highest), floor_named(absent, highest))
}

}
