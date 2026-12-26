//! Refusal order, held bytes and paging of complete groups.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why groups are not ordered. A term is judged before any group, so it refuses an empty answer too.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: whole_answer
pub(crate) enum Misshapen {
    Term,
    Arity,
}

/// How a later page is answered.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: whole_answer
pub(crate) enum Resumption {
    Forbidden,
    Recomputes,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: whole_answer = RTDB.Query.Aggregates.groupIssue
pub(crate) open spec fn misshapen_spec(known: bool, shared: bool) -> Option<Misshapen> {
    if known {
        if shared { None } else { Some(Misshapen::Arity) }
    } else { Some(Misshapen::Term) }
}

// lean-link: whole_answer = RTDB.Query.Aggregates.groupCharge
pub(crate) open spec fn held_or_full_spec(bytes: Option<u64>) -> u64 {
    match bytes { None => u64::MAX as u64, Some(count) => count }
}

// lean-link: whole_answer = RTDB.Query.Aggregates.groupPaged
pub(crate) open spec fn pages_spec(pending: bool) -> bool {
    pending == false
}

// lean-link: whole_answer = RTDB.Query.Aggregates.groupResumption
pub(crate) open spec fn resumption_spec(paged: bool) -> Resumption {
    if !paged { Resumption::Forbidden } else { Resumption::Recomputes }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == misshapen_spec(terms_known, arity_shared),
    match out {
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
    ensures out == held_or_full_spec(bytes),
        bytes matches Some(held) ==> out == held,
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
    ensures out == pages_spec(pending_erasure), out <==> !pending_erasure,
))]
pub(crate) fn pages(pending_erasure: bool) -> bool {
    !pending_erasure
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == resumption_spec(paged), out is Recomputes <==> paged,
))]
pub(crate) fn resumption(paged: bool) -> Resumption {
    if paged { Resumption::Recomputes } else { Resumption::Forbidden }
}
