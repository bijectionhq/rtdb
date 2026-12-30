//! What a frame header states of a recorded decision.
//!
//! [`rtdb_submit::submit::decision::commitment`] says what the commitment binds. This rule says of whom: the header states
//! that function's value at the binding, key and outcome of the one record it is given. The Verus area
//! `header_commitment` proves it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A record that carries a binding for no typed outcome, or for one that has no commitment.
pub(super) struct Uncommitted;

/// `commit` at the record's own binding, key and outcome. `Ok(None)` exactly where the record carries no binding.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        binding matches Some(binding) ==> (outcome matches Some(outcome) ==> call_requires(commit, (binding, key, &outcome))),
    ensures match out {
        Ok(None) => binding is None,
        Ok(Some(digest)) => binding is Some && outcome is Some
            && call_ensures(commit, (binding.unwrap(), key, &outcome.unwrap()), Some(digest)),
        Err(_) => binding is Some && (outcome is None
            || call_ensures(commit, (binding.unwrap(), key, &outcome.unwrap()), None)),
    },
))]
pub(super) fn stated<B, K, O, D, Commit: FnOnce(&B, &K, &O) -> Option<D>>(
    binding: Option<&B>, key: &K, outcome: Option<O>, commit: Commit,
) -> Result<Option<D>, Uncommitted> {
    match binding {
        None => Ok(None),
        Some(binding) => match outcome {
            None => Err(Uncommitted),
            Some(outcome) => match commit(binding, key, &outcome) {
                None => Err(Uncommitted),
                digest => Ok(digest),
            },
        },
    }
}
