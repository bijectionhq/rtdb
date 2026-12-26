//! What Control answers a node about the binding of a retry key. Verus area `key_answer`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How Control knows whose key the node asks about.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum KeyAsker {
    /// By the capability chain of the caller.
    Proved,
    /// By the word of the node.
    Stated,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum BindingRead {
    Absent,
    /// `here` says that the bound database is of the pool whose node asks.
    Bound { here: bool },
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum KeyAnswer {
    Unbound,
    Told,
    /// The key can have been used, and the node learns no more than that.
    Unknown,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: key_answer = RTDB.Cell.Receipts.mayTell
pub open spec fn discloses(proved: bool, here: bool) -> bool {
    proved || here
}

// lean-link: key_answer = RTDB.Cell.Receipts.readsPool
pub open spec fn reads_pool(proved: bool, bound: bool) -> bool {
    bound && !proved
}

// lean-link: key_answer = RTDB.Cell.Receipts.mayBind
pub open spec fn grant_permits(coverage: Option<bool>) -> bool {
    match coverage {
        Some(covered) => covered,
        None => true,
    }
}
}

/// A stated account has no chain restriction. A chain must cover this exact database and feed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == grant_permits(coverage),
    out <==> coverage != Some(false),
))]
pub fn may_bind(coverage: Option<bool>) -> bool {
    !matches!(coverage, Some(false))
}

/// A binding is never answered as an unused key. A node that only states its caller is told of its own pool alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    binding matches BindingRead::Bound { here } ==> (out is Told <==> discloses(asker is Proved, here)),
    out is Unbound <==> binding is Absent,
    out is Told <==> (asker is Proved && binding is Bound) || binding == (BindingRead::Bound { here: true }),
))]
pub fn key_answer(asker: KeyAsker, binding: BindingRead) -> KeyAnswer {
    match (binding, asker) {
        (BindingRead::Absent, _) => KeyAnswer::Unbound,
        (BindingRead::Bound { here: true }, _) | (BindingRead::Bound { .. }, KeyAsker::Proved) => KeyAnswer::Told,
        (BindingRead::Bound { here: false }, KeyAsker::Stated) => KeyAnswer::Unknown,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Inquiry<T> {
    Answer(KeyAnswer),
    LastPool(T),
}

/// Only a stated caller with an existing binding needs a pool read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Inquiry::Answer(KeyAnswer::Unbound) <==> birth is None,
    out == Inquiry::Answer(KeyAnswer::Told) <==> proved && birth is Some,
    out is LastPool <==> reads_pool(proved, birth is Some),
    out matches Inquiry::LastPool(bound) ==> birth == Some(bound),
))]
pub fn inquiry<T>(proved: bool, birth: Option<T>) -> Inquiry<T> {
    let asker = if proved { KeyAsker::Proved } else { KeyAsker::Stated };
    match (asker, birth) {
        (_, None) => Inquiry::Answer(key_answer(asker, BindingRead::Absent)),
        (KeyAsker::Proved, Some(_)) => Inquiry::Answer(key_answer(asker, BindingRead::Bound { here: false })),
        (KeyAsker::Stated, Some(bound)) => Inquiry::LastPool(bound),
    }
}
