//! SID word boundaries and the denials required by a register's write discipline.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Denials {
    pub(crate) foreign_deletes: bool,
    pub(crate) swap: bool,
    pub(crate) removal: bool,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn deny_delete(deletable: bool) -> bool { !deletable }

pub open spec fn foreign_deletion(deletable: bool) -> bool { deletable }

pub(crate) open spec fn rules(control: bool, replace: bool, delete: bool) -> Option<Denials> {
    if control { Some(Denials { foreign_deletes: foreign_deletion(delete), swap: !replace, removal: deny_delete(delete) }) } else { None }
}

pub open spec fn letter(initial: bool, code: u32) -> Option<bool> {
    if code == 45 { None } else { Some(initial) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (code == 45),
))]
pub(crate) fn separator(code: u32) -> bool {
    code == 45
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == letter(initial, code),
))]
pub(crate) fn sid_letter(initial: bool, code: u32) -> Option<bool> {
    if separator(code) { None } else { Some(initial) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (code == 45, letter(initial, code)),
))]
pub(crate) fn sid_step(initial: bool, code: u32) -> (bool, Option<bool>) {
    match sid_letter(initial, code) {
        None => (true, None),
        Some(upper) => (false, Some(upper)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !replace,
))]
pub(crate) fn deny_swap(replace: bool) -> bool {
    !replace
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> deny_delete(delete),
))]
pub(crate) fn deny_removal(delete: bool) -> bool {
    !delete
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> foreign_deletion(delete),
))]
pub(crate) fn foreign_deletes(delete: bool) -> bool {
    !deny_removal(delete)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == rules(control, replace, delete),
))]
pub(crate) fn denials(control: bool, replace: bool, delete: bool) -> Option<Denials> {
    if control {
        Some(Denials { foreign_deletes: foreign_deletes(delete), swap: deny_swap(replace), removal: deny_removal(delete) })
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 1 + (if swap { 1int } else { 0int }) + (if removal { 1int } else { 0int }),
))]
pub(crate) fn statement_count(swap: bool, removal: bool) -> usize {
    match (swap, removal) {
        (true, true) => 3,
        (false, false) => 1,
        (true, false) | (false, true) => 2,
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum FamilyPolicy { Skip, AuthorityCut, Declared }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Skip <==> !control,
    out is AuthorityCut <==> control && authority,
    out is Declared <==> control && !authority,
))]
pub(super) fn family_policy(control: bool, authority: bool) -> FamilyPolicy {
    if !control { FamilyPolicy::Skip }
    else if authority { FamilyPolicy::AuthorityCut }
    else { FamilyPolicy::Declared }
}

/// The foreign denial includes removal only where no unconditional denial covers it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if removal { writes } else { writes_and_deletes },
))]
pub(super) fn foreign_actions<T>(removal: bool, writes: T, writes_and_deletes: T) -> T {
    if removal { writes } else { writes_and_deletes }
}
