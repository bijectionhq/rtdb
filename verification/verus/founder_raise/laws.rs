// What the register's compare and swap relies on.
use crate::raise::*;
use vstd::prelude::*;

verus! {

/// After two raises in any order the bound is not below either one that was accepted, and each took a revision of its own.
pub(crate) fn two_raises_keep_the_highest_bound(first: u64, second: u64, revision: u64) -> (out: Option<(u64, u64)>)
    ensures out is Some ==> (out->0).0 >= first && (out->0).0 >= second && (out->0).1 > revision,
{
    match raise(None, first, revision) {
        Raise::To { revision: once } => match raise(Some(first), second, once) {
            Raise::To { revision: twice } => Some((second, twice)),
            Raise::Same | Raise::Lower => Some((first, once)),
            Raise::Exhausted => None,
        },
        _ => None,
    }
}

}
