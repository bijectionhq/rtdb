//! A prepared spatial predicate can refuse a row even during a successful disjunction.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum RowRoute {
    Direct,
    Refused,
    Score,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn evaluation(prepared: bool, refused: bool) -> RowRoute {
    if !prepared { RowRoute::Direct }
    else if refused { RowRoute::Refused }
    else { RowRoute::Score }
}

pub(super) open spec fn publishable(matched: bool, refused: bool) -> bool {
    matched && !refused
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == evaluation(prepared, refused)))]
pub(super) fn route(prepared: bool, refused: bool) -> RowRoute {
    match (prepared, refused) {
        (false, _) => RowRoute::Direct,
        (true, true) => RowRoute::Refused,
        (true, false) => RowRoute::Score,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> publishable(matched, refused)))]
pub(super) fn selected(matched: bool, refused: bool) -> bool {
    matched && !refused
}
