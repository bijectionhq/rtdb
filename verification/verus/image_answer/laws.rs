// Which open erases of a lost source's image its replacement answers for.
use crate::answer::{At, Closure, Named, first_unmasked, masks};
use vstd::{array::array_as_slice, prelude::*};

verus! {

// LAW: an image without an open erase is answered under any closures.
pub(crate) fn nothing_open_is_answered(closures: &[Closure]) {
    let resolved: [At; 0] = [];
    let own: [Named; 0] = [];
    let out = first_unmasked(array_as_slice(&resolved), array_as_slice(&own), closures);
    assert(out is None);
}

// LAW: a closure without a unit answers for no erase. So an image that names an open erase of whole rows is refused, whatever
// else the closure says.
pub(crate) fn an_erase_of_whole_rows_is_refused(erase: Named, closure: Closure)
    requires
        closure.units is None,
{
    refused_under(erase, closure);
}

// LAW: a closure of the same erase with other units answers for nothing. The replacement would show rows of the units left out.
pub(crate) fn an_erase_masked_for_other_units_is_refused(erase: Named, closure: Closure)
    requires
        closure.units is Some,
        closure.units->0@ != erase.units@,
{
    refused_under(erase, closure);
}

// LAW: a closure of another database at the same position answers for nothing.
pub(crate) fn a_closure_of_another_issuer_is_refused(erase: Named, closure: Closure)
    requires
        closure.at.issuer != erase.at.issuer,
{
    refused_under(erase, closure);
}

// LAW: an erase of another database that the source resolved is refused where only the source's own erases have closures.
pub(crate) fn a_resolved_erase_needs_its_own_closure(resolved: At, own: &[Named], closure: Closure)
    requires
        closure.at.issuer != resolved.issuer,
{
    let list = [resolved];
    let closures = [closure];
    let out = first_unmasked(array_as_slice(&list), own, array_as_slice(&closures));
    assert(list@[0] == resolved);
    assert(closures@[0] == closure);
    assert(out is Some);
}

fn refused_under(erase: Named, closure: Closure)
    requires
        !masks(closure, erase),
{
    let resolved: [At; 0] = [];
    let own = [erase];
    let closures = [closure];
    let out = first_unmasked(array_as_slice(&resolved), array_as_slice(&own), array_as_slice(&closures));
    assert(own@[0] == erase);
    assert(closures@[0] == closure);
    assert(out is Some);
}

}
