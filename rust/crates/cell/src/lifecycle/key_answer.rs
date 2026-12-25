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

/// A binding is never answered as an unused key. A node that only states its caller is told of its own pool alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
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
