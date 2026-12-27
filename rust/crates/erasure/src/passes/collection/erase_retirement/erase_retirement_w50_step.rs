#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn reviews_named_departure_spec(retiring: bool, named: bool) -> bool {
    if retiring { named } else { false }
}

pub(super) open spec fn check_unit_survival_spec(closed: bool, retiring: bool) -> bool {
    if retiring { closed } else { false }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> reviews_named_departure_spec(retiring, named)))]
pub(super) fn reviews_named_departure(retiring: bool, named: bool) -> bool {
    retiring && named
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> check_unit_survival_spec(closed, retiring)))]
pub(super) fn check_unit_survival(closed: bool, retiring: bool) -> bool {
    closed && retiring
}
