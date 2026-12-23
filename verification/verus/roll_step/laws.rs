// What a roll that failed leaves its writer to do (`rtdb_writer` `roll_for`).
use crate::roll_step::{AfterFailure, after_failure};
use vstd::prelude::*;

verus! {

/// A writer stays on its segment only while it holds it, the head is not quarantined and nobody took it over.
pub fn a_writer_that_stays_may_write(holds: bool, quarantined: bool, overtaken: bool) {
    let after = after_failure(holds, quarantined, overtaken);
    assert(after is Stay ==> holds && !quarantined && !overtaken);
}

}
