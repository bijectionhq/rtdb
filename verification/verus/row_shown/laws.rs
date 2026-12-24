// What the callers of `row_shown` rely on.
use crate::row_shown::*;
use vstd::prelude::*;

verus! {

/// An erase takes every version below it, and none above it: what shows lies above every erase of the row.
pub(crate) fn nothing_below_an_erase_shows(versions: &[Stored], erase: usize) -> (out: Option<usize>)
    requires erase < versions@.len(), versions@[erase as int].did is Erase,
    ensures out matches Some(at) ==> at < erase,
{
    let read = |version: &Stored| -> (held: Stored) ensures held == *version { *version };
    let out = shown(versions, read);
    proof {
        if let Some(at) = out {
            if at > erase { assert(reads_passed(read, versions@[erase as int])); }
            if at == erase { assert(reads_seen(read, versions@[erase as int])); }
        }
    }
    out
}

/// A put that covers the instant shows, if every newer version is one that the reader looks past.
pub(crate) fn a_standing_put_shows(versions: &[Stored], put: usize) -> (out: Option<usize>)
    requires
        put < versions@.len(), seen(versions@[put as int]),
        forall|at: int| 0 <= at < put ==> passed(#[trigger] versions@[at]),
    ensures out == Some(put),
{
    let read = |version: &Stored| -> (held: Stored) ensures held == *version { *version };
    let out = shown(versions, read);
    proof {
        match out {
            Some(at) => {
                if at < put { assert(passed(versions@[at as int])); }
                if at > put { assert(reads_passed(read, versions@[put as int])); }
            },
            None => {
                let end = choose|end: int| hidden_from(read, versions@, end);
                if end < put { assert(passed(versions@[end])); }
                if end > put { assert(reads_passed(read, versions@[put as int])); }
            },
        }
    }
    out
}

}
