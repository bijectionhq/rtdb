//! Evidence required for the source erases of a replacement image.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(crate) enum Obligation { Inherited, Own }

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: import_erase = RTDB.Writer.ImportErase.inherited
pub open spec fn inherited(resolves: usize, continuation: bool) -> bool {
    resolves > 0 || continuation
}

// lean-link: import_erase = RTDB.Writer.ImportErase.search
pub open spec fn search_spec(own: bool, units: usize) -> bool { own && units > 0 }

// lean-link: import_erase = RTDB.Writer.ImportErase.accept
pub open spec fn admitted(own: bool, found: bool) -> bool { !own || found }

// lean-link: import_erase = RTDB.Writer.ImportErase.sameIssuer
pub open spec fn issuer_spec(source: u128, issued_by: u128) -> bool { issued_by == source }

// lean-link: import_erase = RTDB.Writer.ImportErase.samePosition
pub open spec fn position_spec(erase: u64, position: u64) -> bool { position == erase }

// lean-link: import_erase = RTDB.Writer.ImportErase.identifies
pub open spec fn identifies(source: bool, position: bool) -> bool { source && position }

// lean-link: import_erase = RTDB.Writer.ImportErase.complete
pub open spec fn complete_spec(missing: Option<usize>) -> bool { missing == None }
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
    ensures out == search_spec(need is Own, units),
))]
pub(crate) fn search(need: Obligation, units: usize) -> bool {
    matches!(need, Obligation::Own) && units != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == issuer_spec(source, issued_by),
))]
pub(crate) fn issuer(source: u128, issued_by: u128) -> bool {
    issued_by == source
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == position_spec(erase, position),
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
    ensures out == complete_spec(missing),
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
