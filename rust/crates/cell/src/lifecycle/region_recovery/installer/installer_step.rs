//! Regional import claim transitions and evidence required to reopen a birth.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Claim {
    Open,
    Vouched,
    Returned,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Take {
    OtherSource,
    TakenBack,
    Held,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Return {
    AlreadyBack,
    Keep,
    Release,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Lookup {
    Nothing,
    Elsewhere,
    Otherwise,
    Bound,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) open spec fn can_release(claim: Claim, elsewhere: bool) -> bool {
        claim is Open || (claim is Vouched && elsewhere)
    }

    pub(crate) open spec fn may_bind(released: bool, same: bool) -> bool {
        released && !same
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (database && cell),
))]
pub(crate) fn source_matches(database: bool, cell: bool) -> bool {
    database && cell
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (replacement && source && partner),
))]
pub(crate) fn binding_matches(replacement: bool, source: bool, partner: bool) -> bool {
    replacement && source && partner
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (database && version && root),
))]
pub(crate) fn cut_matches(database: bool, version: bool, root: bool) -> bool {
    database && version && root
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (source && version && time),
))]
pub(crate) fn origin_matches(source: bool, version: bool, time: bool) -> bool {
    source && version && time
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (digest && terms && named),
))]
pub(crate) fn birth_matches(digest: bool, terms: bool, named: bool) -> bool {
    digest && terms && named
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (pool && database && incarnation),
))]
pub(crate) fn route_matches(pool: bool, database: bool, incarnation: bool) -> bool {
    pool && database && incarnation
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (source && replacement && operation),
))]
pub(crate) fn release_matches(source: bool, replacement: bool, operation: bool) -> bool {
    source && replacement && operation
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if !ours { Take::OtherSource } else if claim is Returned { Take::TakenBack } else { Take::Held },
))]
pub(crate) fn take_claim(ours: bool, claim: Claim) -> Take {
    if !ours { return Take::OtherSource; }
    match claim {
        Claim::Returned => Take::TakenBack,
        Claim::Open | Claim::Vouched => Take::Held,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if can_release(claim, elsewhere) { Return::Release }
        else if claim is Returned { Return::AlreadyBack } else { Return::Keep },
))]
pub(crate) fn return_claim(claim: Claim, elsewhere: bool) -> Return {
    match claim {
        Claim::Returned => Return::AlreadyBack,
        Claim::Vouched if !elsewhere => Return::Keep,
        Claim::Open | Claim::Vouched => Return::Release,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == may_bind(true, same_replacement),
))]
pub(crate) fn rebind_allowed(same_replacement: bool) -> bool {
    !same_replacement
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if may_bind(released, same) { Lookup::Nothing }
        else if released || !same { Lookup::Elsewhere }
        else if !exact { Lookup::Otherwise } else { Lookup::Bound },
))]
pub(crate) fn lookup(released: bool, same: bool, exact: bool) -> Lookup {
    if released && !same { Lookup::Nothing }
    else if released || !same { Lookup::Elsewhere }
    else if exact { Lookup::Bound }
    else { Lookup::Otherwise }
}
