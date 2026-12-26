//! How a record goes into a keeper append, and which groups one seat sent.
//!
//! `verification/verus/w29_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a record can be carried by one append.
pub(super) enum Carriage {
    /// It fits as it is.
    Whole,
    /// It fits only where compression makes it small enough.
    Compressed,
    /// It is longer than any record that a reader decodes.
    Never,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn one_sender(writer: bool, witness: bool, database: bool) -> bool { writer && witness && database }

pub open spec fn earlier(one: u64, other: u64) -> u64 { if one <= other { one } else { other } }

}

/// `stored` is the room of an append, and `decoded` that of a record before compression.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Whole <==> length <= stored,
    out is Never <==> length > stored && length > decoded,
    out is Compressed <==> stored < length <= decoded,
))]
pub(super) fn carriage(length: usize, stored: usize, decoded: usize) -> Carriage {
    if length <= stored {
        Carriage::Whole
    } else if length > decoded {
        Carriage::Never
    } else {
        Carriage::Compressed
    }
}

/// A Beacon states its witnesses in its own rounds, so its payload folds none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> beacon && !folds_none))]
pub(super) fn folds_twice(beacon: bool, folds_none: bool) -> bool {
    beacon && !folds_none
}

/// The last masking record that a head may name: none above the end that it names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == earlier(last, target)))]
pub(super) fn masking_end(last: u64, target: u64) -> u64 {
    if last <= target { last } else { target }
}

/// Groups follow one another only where one seat sent them: its writer, its witness and its database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> one_sender(writer, witness, database)))]
pub(super) fn same_sender(writer: bool, witness: bool, database: bool) -> bool {
    writer && witness && database
}
