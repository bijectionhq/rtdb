//! Which bases this build may open, decided by the fold encoder each base names.
//!
//! A decoder reaches a base's contents only through [`base`], which hands them back when the base names this build's
//! encoder. The Verus area `fold_encoder` proves what recovery takes from that: a build that opens a base folds the
//! records above it exactly as the builds that wrote them did, and a base of another encoder gives a build no state.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The fold this build runs: from one log prefix, which state it reaches and which bytes that state encodes to.
/// Every base a log is opened from names it. A `RootPublish` does, in the log and in a root object, and so does a birth
/// root that carries none. A writer appends only after it opened its log's base, so all records above a base were written
/// under the encoder the base names, and a build with another encoder refuses the base before it folds any of them.
/// Advance it with every change to either, also where no page or section format changes. Such a change replaces the stored
/// logs and roots.
/// Advance it too where this build stops reading a record that it keeps beside the log: the fork list, the archive index, the
/// custody of a staged payload. The log would still open, and a later erase of the database could never end.
/// `verification/preflight.py` (rule `fold`) asks each commit that changes code of the fold for a higher number, or for a line
/// `Fold: unchanged, <reason>` in its message.
/// Encoder 1 wrote receipt rows without the write admission their decision committed.
/// Encoder 2 wrote a last-write version, which no fold set apart from the flushed one, into each table of the top page.
/// Encoder 3 wrote a fork edge and a fork's birth root without the version of the inherited root.
/// Encoder 4 kept the text statistics of a named place after its last row had left, in some of its builds even after an erase.
/// Encoder 5 wrote the labels of a batch in the clear into its record and its row of `rtdb$batches`.
/// Encoder 6 kept the text statistics of a named place that a restore took back to a cut where it counted nothing.
/// Encoder 7 wrote the fork list, the archive index and the custody of a staged payload without the lengths of their lists.
/// Encoder 8 wrote the settled events and corrections, the held copies, the enrollment of a fence ledger, the kind of a fence
/// stamp and the issuer of a fence so that a zero there and a field that is lost were the same bytes.
/// Encoder 9 left out of a stored binding that it must exist, and that it only attaches, where that was not so.
/// Encoder 10 left out of a stored removal the bound that it did not have, out of a stored enrollment that it takes every
/// place, and out of the losses of a hold each number that was zero.
/// Encoder 11 left out of a stored erase that it spares no hold, out of a series removal and a valid time that they have no end,
/// out of a delete and a request that they run from the commit on, and out of a definition that rows are not placed by their key.
/// Encoder 12 left out of a stored definition that it names no label column, and out of a total that it has no bound, that it
/// keeps nothing of what was erased, and that it refuses an overflow.
/// Encoder 13 folded each definition of a record as a change from the catalog before the record. An index that a record dropped
/// and declared again was gone from the catalog, and a table that it dropped and declared again kept its oid.
/// Logs of encoder 13 were also written before a new schema took an id from the oid allocator, before the statistics of a flushed
/// table counted a segment that begins below its last file, and before the index of the held copies named the place of the source.
/// Encoder 14 left out of a stored version guard and of a stored count that they look at the time of the transaction, that a
/// count has no bound, and that a group is named by its whole value.
/// Encoder 15 filed stored shapes by spatial cell recipe v2. An area could lack a cell that it holds, and a read missed it there.
/// Encoder 16 wrote a publication without the erases that its files were masked under.
/// Encoder 17 filed stored shapes by recipe v3 with boxes of cells that could end below the highest point of a short side. A
/// shape that touched only that sliver was left out of the cell.
/// Encoder 18 left out of the summary of a cold manifest each bound that was zero.
/// Encoder 19 left out of a grouped expiry its generation, its time and its live erase where they were zero, and the version zero
/// of a custody dependency.
/// Encoder 20 left out each number, flag and empty value that was zero in the series, the versions of the tables, the owner
/// counters, a text record, a decimal and a kept refusal, and the scope of a derived file.
/// Encoder 21 stored a column of a page of puts by what the query declared for it, unless the page held only plain columns of
/// which none began with a null. The column beside it could so make the type of a column of nulls. It also named a file without its
/// ordinal, so one date of one merge had one file, whatever its size.
/// Encoder 22 wrote series blocks of the form `RTDBTS03`, which had room for null cells and for a mask of their own.
/// Encoder 23 kept coordinates of declared columns beside the signed address of a row.
/// Encoder 24 keyed typed spatial postings by a partition tuple instead of storing filter fields in the payload.
/// Encoder 25 encoded SQL spatial indexes as partition-keyed postings instead of inline payload filter fields.
/// Encoder 26 persisted typed transaction filters without spatial predicates in `outcome.proto`.
pub const FOLD_ENCODER: u64 = 27;

/// Gives a build that folds with `own` the body of a base that names encoder `named`. The error is the foreign encoder.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match out {
            Ok(released) => own == named && released == body,
            Err(foreign) => own != named && foreign == named,
        },
))]
pub(crate) fn admit<T>(own: u64, named: u64, body: T) -> Result<T, u64> {
    if own == named { Ok(body) } else { Err(named) }
}

/// [`admit`] for this build.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match out {
            Ok(released) => named == FOLD_ENCODER && released == body,
            Err(foreign) => named != FOLD_ENCODER && foreign == named,
        },
))]
pub(crate) fn base<T>(named: u64, body: T) -> Result<T, u64> {
    admit(FOLD_ENCODER, named, body)
}
