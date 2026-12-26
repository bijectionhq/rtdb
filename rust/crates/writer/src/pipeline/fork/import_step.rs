//! Evidence required for the source erases of a replacement image.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(crate) enum Obligation { Inherited, Own }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn inherited(resolves: usize, continuation: bool) -> bool {
    resolves > 0 || continuation
}

pub open spec fn admitted(own: bool, found: bool) -> bool { !own || found }

pub open spec fn identifies(source: bool, position: bool) -> bool { source && position }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match root { Some(value) => Ok(value), None => Err(()) },
))]
pub(crate) fn publication<T>(root: Option<T>) -> Result<T, ()> {
    match root {
        Some(value) => Ok(value),
        None => Err(()),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Inherited <==> inherited(resolves, continuation),
))]
pub(crate) fn obligation(resolves: usize, continuation: bool) -> Obligation {
    if resolves != 0 || continuation { Obligation::Inherited } else { Obligation::Own }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((need is Own) && units > 0),
))]
pub(crate) fn search(need: Obligation, units: usize) -> bool {
    matches!(need, Obligation::Own) && units != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (issued_by == source),
))]
pub(crate) fn issuer(source: u128, issued_by: u128) -> bool {
    issued_by == source
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (position == erase),
))]
pub(crate) fn at_erase(erase: u64, position: u64) -> bool {
    position == erase
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (identifies(source, position)),
))]
pub(crate) fn candidate(source: bool, position: bool) -> bool {
    source && position
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (missing is None),
))]
pub(crate) fn complete(missing: Option<usize>) -> bool {
    missing.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (admitted(need is Own, found)),
))]
pub(crate) fn accept(need: Obligation, found: bool) -> bool {
    matches!(need, Obligation::Inherited) || found
}
