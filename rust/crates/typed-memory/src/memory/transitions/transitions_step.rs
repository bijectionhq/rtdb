//! When the rows that changed between two positions can be listed, and which edits name one of them.
//!
//! `verification/verus/w33_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one edit of the feed says of the rows of a place.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Told {
    /// It does not name each row that it reaches, so only a full comparison finds them.
    Unlisted,
    /// Its row is in the place.
    Here,
    Elsewhere,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn before(position: u64) -> Option<u64> {
    if position == 0 { None } else { Some((position - 1) as u64) }
}

pub(super) open spec fn told(schema: bool, erased: bool, here: bool) -> Told {
    if schema || erased { Told::Unlisted } else if here { Told::Here } else { Told::Elsewhere }
}

}

/// The position that a change is compared with. The first one has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == before(position)))]
pub(super) fn prior(position: u64) -> Option<u64> {
    if position > 0 { Some(position - 1) } else { None }
}

/// Whether two states hold one table: of one incarnation of the database, one generation and one definition.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> incarnation && generation && definition))]
pub(super) fn is_same_table(incarnation: bool, generation: bool, definition: bool) -> bool {
    incarnation && generation && definition
}

/// Whether a commit names each row of the table that it changed. An erased address, a change of the whole table and an image
/// that an erase removed each leave rows without a name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> erased || wholesale || redacted))]
pub(super) fn names_each_row(erased: bool, wholesale: bool, redacted: bool) -> bool {
    !erased && !wholesale && !redacted
}

/// How an edit of the feed is read for one place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == told(schema, erased, here)))]
pub(super) fn edit(schema: bool, erased: bool, here: bool) -> Told {
    if schema || erased {
        Told::Unlisted
    } else if here {
        Told::Here
    } else {
        Told::Elsewhere
    }
}
