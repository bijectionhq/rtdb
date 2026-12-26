//! Evidence for fencing a placement and attributing an expiry to a request.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Evidence {
    Skip,
    Fenced,
    Witness,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn decidable(held: bool, live: bool) -> bool {
    !held && live
}

pub(crate) open spec fn route(refusal: bool, refused: bool, held: bool, live: bool) -> Evidence {
    if !refusal { Evidence::Skip }
    else if refused { Evidence::Fenced }
    else if decidable(held, live) { Evidence::Witness }
    else { Evidence::Skip }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == decidable(held, live),
))]
pub(crate) fn fresh(held: bool, live: bool) -> bool {
    !held && live
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if decidable(held, live) { Evidence::Witness } else { Evidence::Skip },
))]
pub(crate) fn pending(held: bool, live: bool) -> Evidence {
    if fresh(held, live) { Evidence::Witness } else { Evidence::Skip }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == route(true, refused, held, live),
))]
pub(crate) fn refusal_evidence(refused: bool, held: bool, live: bool) -> Evidence {
    if refused { Evidence::Fenced } else { pending(held, live) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == route(refusal, refused, held, live),
))]
pub(crate) fn evidence(refusal: bool, refused: bool, held: bool, live: bool) -> Evidence {
    if refusal { refusal_evidence(refused, held, live) } else { Evidence::Skip }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((*evidence) is Fenced),
))]
pub(crate) fn known(evidence: &Evidence) -> bool {
    matches!(evidence, Evidence::Fenced)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((*evidence) is Witness),
))]
pub(crate) fn consult_witness(evidence: &Evidence) -> bool {
    matches!(evidence, Evidence::Witness)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (refusal && same),
))]
pub(crate) fn released(refusal: bool, same: bool) -> bool {
    refusal && same
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (arm == Some((true, true))),
))]
pub(crate) fn contributes(arm: Option<(bool, bool)>) -> bool {
    match arm {
        Some((refusal, same)) => released(refusal, same),
        None => false,
    }
}
