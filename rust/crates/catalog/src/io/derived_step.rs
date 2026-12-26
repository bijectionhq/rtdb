//! Which files a new derived file replaces, and what its publication adds.
//!
//! `verification/verus/w27_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a file of the trie is an earlier build of the new one: of its kind, its definition and the version of that.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_kind && same_artefact && same_version)))]
pub(super) fn is_replaced(same_kind: bool, same_artefact: bool, same_version: bool) -> bool {
    same_kind && same_artefact && same_version
}

/// The derivations of a publication that adds one file to one trie.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@.len() == 1,
    out@[0].0 == trie,
    out@[0].1@ == seq![file],
))]
pub(super) fn one_derivation<T, F>(trie: T, file: F) -> Vec<(T, Vec<F>)> {
    let mut files = Vec::with_capacity(1);
    files.push(file);
    #[cfg(verus_keep_ghost)]
    proof! { assert(files@ =~= seq![file]); }
    let mut derivations = Vec::with_capacity(1);
    derivations.push((trie, files));
    derivations
}
