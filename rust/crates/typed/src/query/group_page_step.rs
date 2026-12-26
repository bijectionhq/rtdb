//! Refusal order, held bytes and paging of complete groups.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why groups are not ordered. A term is judged before any group, so it refuses an empty answer too.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Misshapen {
    Term,
    Arity,
}

/// How a later page is answered.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Resumption {
    Forbidden,
    Recomputes,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        None => terms_known && arity_shared,
        Some(Misshapen::Term) => !terms_known,
        Some(Misshapen::Arity) => terms_known && !arity_shared,
    },
))]
pub(crate) fn misshapen(terms_known: bool, arity_shared: bool) -> Option<Misshapen> {
    if !terms_known {
        Some(Misshapen::Term)
    } else if !arity_shared {
        Some(Misshapen::Arity)
    } else {
        None
    }
}

/// The bytes a budget is asked for. A size that overflows asks for more than any budget has.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures bytes matches Some(held) ==> out == held,
        bytes is None ==> out == u64::MAX,
))]
pub(crate) fn held_or_full(bytes: Option<u64>) -> u64 {
    match bytes {
        Some(held) => held,
        None => u64::MAX,
    }
}

/// Whether the answer is split into pages. An erase that is still owed could take a group between two of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !pending_erasure,
))]
pub(crate) fn pages(pending_erasure: bool) -> bool {
    !pending_erasure
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Recomputes <==> paged,
))]
pub(crate) fn resumption(paged: bool) -> Resumption {
    if paged { Resumption::Recomputes } else { Resumption::Forbidden }
}
