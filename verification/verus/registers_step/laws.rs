//! After its registers are gone, nobody can say what became of the database or bring it back.

use vstd::prelude::*;

use crate::registers_step::*;

verus! {

/// A database without an End keeps its registers, whatever else is missing.
fn a_living_database_keeps_its_registers(forgotten: bool) {
    let next = registers_next(HeadProof::Unended { end: false, forgotten });
    assert(next is Keep);
}

/// A head that was not found proves nothing. It can be in another pool, or not yet born.
fn an_absent_head_keeps_the_registers() {
    let next = registers_next(HeadProof::Absent);
    assert(next is Keep);
}

/// An end that cannot be recorded would be lost with the registers.
fn an_end_that_nobody_can_tell_keeps_the_registers() {
    let next = registers_next(HeadProof::Ended { told: false });
    assert(next is Keep);
}

/// While one of the two that go last is left, no request is answered as if the disposal were complete.
fn a_disposal_under_way_is_not_done(end: bool) {
    let next = registers_next(HeadProof::Unended { end, forgotten: false });
    assert(next is Keep);
}

}
