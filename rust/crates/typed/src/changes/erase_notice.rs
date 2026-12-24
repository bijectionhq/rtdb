//! What a feed owes a reader when an erase removes a row.
//!
//! A reader who may hold the row must stop holding it: the feed shows the erase or ends. A reader who never could read
//! the row must not learn that it existed: the feed goes on as if the erase were not there. The hosted feed, the embedded
//! feed and the SQL session feeds decide here.
//!
//! `verification/verus/erase_notice` mounts this file; the link area `erase_notice` proves `shows` and `may_hold` equal to
//! those of Lean `RTDB.Read.EraseNotice`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EraseNotice {
    /// The feed delivers the erase.
    Show,
    /// The feed goes on and says nothing.
    Pass,
    /// The feed ends, and its answer names no row and no range. It tells a reader of every row alone that an erase was the
    /// cause (`feed_end`).
    End,
}

/// What a store knows about one reader and one erased row. The erase left no label of the row itself.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ErasedRow {
    /// The reader reads every row of the table, or a slice or an address of this row it can still be shown to read.
    pub reads: bool,
    /// Something still held names a label the reader reads, or nothing held can rule that out.
    pub may_read: bool,
    /// The reader cannot hold what the erase took: it follows from before the first commit, or its feed opened, holding
    /// nothing, at a head that had the erase already. No page or snapshot gave it the row.
    pub starts_empty: bool,
    /// The feed can name the row to a reader who reads it.
    pub named: bool,
}

/// The rows of a table that a reader reads.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Reader {
    Every,
    Nothing,
    /// The rows under its labels.
    Labels,
}

/// What the store still says of the label that an erased row carried.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Remains {
    /// The label is the place of the row. The reader reads that label or not.
    Place(bool),
    /// The commit of the erase recorded the labels that it took from readers. The reader reads one of them or none.
    Recorded(bool),
    Unknown,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn surely_reads(reader: Reader, remains: Remains) -> bool {
    match reader {
        Reader::Every => true,
        Reader::Nothing => false,
        Reader::Labels => remains == Remains::Place(true),
    }
}

pub open spec fn perhaps_read(reader: Reader, remains: Remains) -> bool {
    reader is Labels && (remains == Remains::Recorded(true) || remains is Unknown)
}

/// The feed can show the reader the erase.
// lean-link: erase_notice = RTDB.Read.EraseNotice.shows
pub open spec fn shows(reads: bool, named: bool) -> bool { reads && named }

/// The reader may hold a slice that the erase removed.
// lean-link: erase_notice = RTDB.Read.EraseNotice.mayHold
pub open spec fn may_hold(reads: bool, may_read: bool, starts_empty: bool) -> bool {
    (reads || may_read) && !starts_empty
}

/// An erase that closed its units before it named its rows can have taken a row of the table.
// lean-link: erase_notice = RTDB.Read.EraseNotice.mayReach
pub open spec fn may_reach(resolved: bool, names: bool) -> bool { !resolved || names }

}

/// Whether the reader reads an erased row, and whether it may have read it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == surely_reads(reader, remains), out.1 == perhaps_read(reader, remains),
))]
pub fn read_erased(reader: Reader, remains: Remains) -> (bool, bool) {
    match reader {
        Reader::Every => (true, false),
        Reader::Nothing => (false, false),
        Reader::Labels => match remains {
            Remains::Place(reads) => (reads, false),
            Remains::Recorded(names) => (false, names),
            Remains::Unknown => (false, true),
        },
    }
}

/// Whether an erase can have taken a row of a table, where it closed its units at its own record and left its rows to later
/// ones. `resolved`: they have named all of them. `names`: one of them names a row of the table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == may_reach(resolved, names)))]
pub fn reaches_table(resolved: bool, names: bool) -> bool { !resolved || names }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (if shows(row.reads, row.named) { EraseNotice::Show }
            else if may_hold(row.reads, row.may_read, row.starts_empty) { EraseNotice::End }
            else { EraseNotice::Pass }),
))]
pub fn erase_notice(row: ErasedRow) -> EraseNotice {
    if row.reads && row.named {
        EraseNotice::Show
    } else if (row.reads || row.may_read) && !row.starts_empty {
        EraseNotice::End
    } else {
        EraseNotice::Pass
    }
}
