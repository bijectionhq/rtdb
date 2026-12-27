use crate::code::Code;
use crate::error::Kind;
use crate::same_kind::{one_kind, one_kind_of_a_third};
use vstd::prelude::*;

verus! {

// LAW: a check for one declared code never answers for another: codes of one name and different kinds stay apart.
pub fn a_code_answers_for_itself_alone(raised: &Code, declared: &Code, other: &Code)
    requires declared.name@ != other.name@ || declared.detail != other.detail || !one_kind(declared.kind, other.kind),
{
    let is_declared = raised.is(declared);
    let is_other = raised.is(other);
    proof {
        if is_declared && is_other { one_kind_of_a_third(raised.kind, declared.kind, other.kind); }
    }
    assert(!(is_declared && is_other));
}

// LAW: the codes of two kinds are never one code, whatever the kinds are named. What a caller is told to do follows
// from the kind that its code holds.
pub fn the_codes_of_two_kinds_stay_apart(raised: &Kind, other: &Kind) -> (out: bool)
    requires !one_kind(*raised, *other),
    ensures !out,
{
    let (ours, theirs) = (raised.code(), other.code());
    let one = ours.is(&theirs);
    proof {
        if one {
            assert(one_kind(theirs.kind, theirs.kind));
            assert(one_kind(theirs.kind, *other)) by { one_kind_of_a_third(*other, theirs.kind, *other); }
            assert(one_kind(ours.kind, *raised)) by { one_kind_of_a_third(*raised, ours.kind, *raised); }
            one_kind_of_a_third(ours.kind, *raised, theirs.kind);
            assert(one_kind(theirs.kind, *raised)) by { one_kind_of_a_third(*raised, theirs.kind, *raised); }
            one_kind_of_a_third(theirs.kind, *raised, *other);
        }
    }
    one
}

// LAW: a check against several codes answers for each of them.
pub fn a_code_is_among_those_that_name_it(raised: &Code, codes: &[Code], at: usize)
    requires at < codes@.len(),
{
    let among = raised.is_one_of(codes);
    let is_it = raised.is(&codes[at]);
    assert(is_it ==> among);
}

}
