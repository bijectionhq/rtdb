use crate::code::Code;
use vstd::prelude::*;

verus! {

// LAW: a check for one declared code never answers for another: codes of one name and different kinds stay apart.
pub fn a_code_answers_for_itself_alone(raised: &Code, declared: &Code, other: &Code)
    requires declared.name@ != other.name@ || declared.kind != other.kind,
{
    let is_declared = raised.is(declared);
    let is_other = raised.is(other);
    assert(!(is_declared && is_other));
}

}
