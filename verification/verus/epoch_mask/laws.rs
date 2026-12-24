// What the fold of a commit relies on.

use crate::advance_step::{DomainAdvance, reaches};
use crate::declared::DomainName;
use crate::mask::StructuralMask;
use vstd::prelude::*;

verus! {

// LAW: a mask that a second domain is added to advances both, and no third.
pub fn both_domains_are_advanced(first: DomainName, second: &DomainName, one: DomainAdvance, two: DomainAdvance) -> (out: StructuralMask)
    requires first.text() != second.text(),
    ensures
        out.advances(first.text()) == Some(one),
        forall|at: u8| at < 64 ==> (#[trigger] reaches(out.advances(second.text()), at) <==> reaches(Some(two), at)),
        forall|name: Seq<char>| name != first.text() && name != second.text() ==> #[trigger] out.advances(name) is None,
{
    let mut out = StructuralMask::domain(first, one);
    out.add(second, two);
    out
}

// LAW: the mask of one domain is not empty.
pub fn a_domain_is_something(name: DomainName, advance: DomainAdvance) -> (out: bool)
    ensures !out,
{
    let ghost text = name.text();
    let mask = StructuralMask::domain(name, advance);
    proof { assert(mask.advances(text) is Some); }
    mask.is_empty()
}

}
