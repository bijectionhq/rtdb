//! Staging an advertised section preserves the exact order of its runs.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn staged<T>(before: Seq<T>, run: Option<T>) -> Seq<T> {
    match run {
        Some(value) => before.push(value),
        None => before,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires old(runs)@.len() < usize::MAX,
    ensures
        out == run.is_some(),
        final(runs)@ == staged(old(runs)@, run),
))]
pub(super) fn stage_run<T>(runs: &mut Vec<T>, run: Option<T>) -> bool {
    match run {
        Some(value) => {
            runs.push(value);
            true
        }
        None => false,
    }
}
