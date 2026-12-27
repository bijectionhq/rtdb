//! What the last head of a database names, and which kept evidence a disposal deletes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// `Names` holds the evidence that the head names, if it names one.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum LastNames<T> { NotEnded, Unreadable, Names(Option<T>) }

/// `annex` is `None` where the annex does not decode. A head that did not end is refused as such, also with a damaged annex.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        LastNames::NotEnded => !ended,
        LastNames::Unreadable => ended && annex is None,
        LastNames::Names(named) => ended && annex == Some(named),
    },
))]
pub(crate) fn last_names<T>(ended: bool, annex: Option<Option<T>>) -> LastNames<T> {
    if !ended { return LastNames::NotEnded; }
    match annex {
        Some(named) => LastNames::Names(named),
        None => LastNames::Unreadable,
    }
}

/// `is_named` says whether the object is the one that the last head names, and is `None` if that head names none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> is_named != Some(true)))]
pub(crate) fn is_disposed(is_named: Option<bool>) -> bool {
    match is_named {
        Some(named) => !named,
        None => true,
    }
}
