//! How a query opens over an Arrow row of arguments, or that the row is read as values first.
//!
//! `verification/verus/statement_choices` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ArrowOpens {
    /// The arguments are read as values.
    Values,
    /// The query opens on the columns as they are.
    Direct,
    /// The query opens under the types of the row, and its reads are tracked or not as the caller asks.
    Row,
    /// The kinds of the columns decide, by [`arrow_binds`].
    Kinds,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ArrowBinds {
    Values,
    /// Under the types that the caller declared.
    Declared,
    /// Under the types of the values inside the runs, and without the mark that a value may be missing.
    Inner,
}

/// `plain` is a row of numbers and booleans, all present, that needs no admission. A tracked query records what it read, so
/// it never opens as `Direct`, and it needs one argument for each parameter.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Direct <==> !empty && plain && !track,
    out is Row <==> !empty && plain && track && all_given,
    out is Kinds <==> !empty && !plain && all_given,
))]
pub(super) fn arrow_opens(empty: bool, plain: bool, track: bool, all_given: bool) -> ArrowOpens {
    if empty {
        ArrowOpens::Values
    } else if plain && !track {
        ArrowOpens::Direct
    } else if !all_given {
        ArrowOpens::Values
    } else if plain {
        ArrowOpens::Row
    } else {
        ArrowOpens::Kinds
    }
}

/// For a row that the general rule does not bind. `collections` says that the caller admits arguments whose handling the
/// client may be told of, `bytes` that each column is plain text or bytes, `byte_runs` and `scalar_runs` that each one is a
/// run of such or of scalars.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Declared <==> (track && bytes) || (collections && byte_runs),
    out is Inner <==> !(track && bytes) && collections && !byte_runs && scalar_runs,
))]
pub(super) fn arrow_binds(track: bool, bytes: bool, collections: bool, byte_runs: bool, scalar_runs: bool) -> ArrowBinds {
    if track && bytes {
        ArrowBinds::Declared
    } else if !collections {
        ArrowBinds::Values
    } else if byte_runs {
        ArrowBinds::Declared
    } else if scalar_runs {
        ArrowBinds::Inner
    } else {
        ArrowBinds::Values
    }
}

#[cfg(test)]
#[test]
fn a_tracked_row_opens_only_with_all_its_arguments_and_never_directly() {
    for plain in [false, true] {
        assert_eq!(arrow_opens(true, plain, true, true), ArrowOpens::Values);
        assert_eq!(arrow_opens(false, plain, true, false), ArrowOpens::Values);
    }
    assert_eq!(arrow_opens(false, true, true, true), ArrowOpens::Row);
    assert_eq!(arrow_opens(false, true, false, false), ArrowOpens::Direct);
    assert_eq!(arrow_opens(false, false, false, true), ArrowOpens::Kinds);
}

#[cfg(test)]
#[test]
fn a_row_that_no_rule_binds_is_read_as_values() {
    assert_eq!(arrow_binds(true, false, true, false, false), ArrowBinds::Values);
    assert_eq!(arrow_binds(false, true, false, true, true), ArrowBinds::Values);
    assert_eq!(arrow_binds(true, true, true, false, false), ArrowBinds::Declared);
    assert_eq!(arrow_binds(false, false, true, true, true), ArrowBinds::Declared);
    assert_eq!(arrow_binds(false, false, true, false, true), ArrowBinds::Inner);
}
