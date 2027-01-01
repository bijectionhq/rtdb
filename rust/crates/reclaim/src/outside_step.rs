//! What a walk for outside readers notes of each database, and what an erase may take from an object after it.
//!
//! An erase of an issuer destroys pages for good. A database that it does not cover, such as the parent of the issuer, can read the
//! same file, so the walk asks each one that may ([`crate::outside::OutsideWalk`]). It has to end without an answer while a birth
//! is open, because nobody knows yet whether that database will read the file.
//!
//! Verus area `outside_readers`.
#![allow(unexpected_cfgs)]

use crate::reading_order::{Again, Word};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What was found of a visited database.
#[derive(Clone, Copy)]
pub(crate) enum Found {
    /// The erase covers it, so its roots are not asked. `under_way`: it bears a child that the erase does not cover.
    Covered { under_way: bool },
    /// Its roots name objects.
    Reads,
    /// It has no root, and an attempt can still bear it.
    Unborn,
    /// It has no root and gets none any more.
    Ended,
    ReadsNothing,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Who reads the objects is not decided yet.
pub(crate) open spec fn is_open(found: Found) -> bool { found is Unborn || found == (Found::Covered { under_way: true }) }

}

/// The word under which the walk goes on, or `None` where a birth is open. Whoever keeps no root for the walk counts as ended,
/// because a successor can have taken its files over since the births were listed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None == is_open(found),
        out matches Some(word) ==> !(word is Rootless) && (word is Rooted == found is Reads),
))]
pub(crate) fn noted(found: Found) -> Option<Word> {
    match found {
        Found::Covered { under_way: true } | Found::Unborn => None,
        Found::Reads => Some(Word::Rooted),
        Found::Covered { under_way: false } | Found::Ended | Found::ReadsNothing => Some(Word::Ended),
    }
}

/// What goes of an object.
pub(crate) enum Cut { Nothing, Pages, Whole }

/// `outside` says that a database reads the object that the erase does not cover. Then nothing of it goes, and the reader inside
/// follows the successor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        outside ==> out is Nothing,
        !outside && whole ==> out is Whole,
        !outside && !whole ==> out is Pages == pages && out is Nothing == !pages,
))]
pub(crate) fn cut(outside: bool, whole: bool, pages: bool) -> Cut {
    if outside { return Cut::Nothing; }
    if whole { return Cut::Whole; }
    if pages { Cut::Pages } else { Cut::Nothing }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> read < limit,
))]
pub(crate) fn visit_allowed(read: usize, limit: usize) -> bool {
    read < limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match round {
        Again::Settled => Ok(None),
        Again::List(owners) => Ok(Some(owners)),
        Again::Visit(due) | Again::Read(due) => Err(due),
    },
))]
pub(crate) fn outside_round<T>(round: Again<T>) -> Result<Option<Vec<T>>, Vec<T>> {
    match round {
        Again::Visit(due) | Again::Read(due) => Err(due),
        Again::List(owners) => Ok(Some(owners)),
        Again::Settled => Ok(None),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Err) == is_open(found),
        out matches Err(child) ==> child == database,
        out matches Ok(word) ==> !(word is Rootless) && ((word is Rooted) == (found is Reads)),
))]
pub(crate) fn outside_word<T>(found: Found, database: T) -> Result<Word, T> {
    match noted(found) { Some(word) => Ok(word), None => Err(database) }
}
