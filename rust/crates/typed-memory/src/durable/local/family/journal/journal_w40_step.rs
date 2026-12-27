//! The tags of the entries of a family journal, where each may stand, and how far a suffix grows before its root is replaced.
//!
//! `verification/verus/w40_c06_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an entry of the journal holds: the root, or a turn or a receipt, each as an edit or as a whole image.
pub(super) enum Record {
    Root,
    Turn,
    Replace,
    Receipt,
    FullReceipt,
}

/// What a replay does with the next entry.
pub(super) enum Place {
    /// It edits the image so far.
    Extends,
    /// It holds the whole image, and nothing may follow it.
    Replaces,
    /// A turn that does not follow the last one.
    SkipsTurn,
    /// A receipt that does not stand right behind the root that it dates.
    Misplaced,
    /// No entry of a suffix.
    Foreign,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn tag_of(record: Record) -> u8 {
    match record {
        Record::Root => 0, Record::Turn => 1, Record::Replace => 2, Record::Receipt => 3, Record::FullReceipt => 4,
    }
}

pub(super) open spec fn takes_turn(record: Record) -> bool { record is Turn || record is Replace }

pub(super) open spec fn is_dated(record: Record) -> bool { record is Receipt || record is FullReceipt }

pub(super) open spec fn is_whole(record: Record) -> bool { record is Root || record is Replace || record is FullReceipt }

/// An entry stands where its kind may: a turn follows the last one, and a receipt stands right behind the root.
pub(super) open spec fn stands(record: Record, follows: bool, beside_root: bool) -> bool {
    (takes_turn(record) && follows) || (is_dated(record) && beside_root)
}

pub(super) open spec fn within(replaces: bool, generation: bool, suffix: u64, limit: u64) -> bool {
    replaces || (generation && suffix <= limit)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tag_of(record)))]
pub(super) fn record_tag(record: Record) -> u8 {
    match record {
        Record::Root => 0,
        Record::Turn => 1,
        Record::Replace => 2,
        Record::Receipt => 3,
        Record::FullReceipt => 4,
    }
}

/// The entry that a tag announces. A tag that nothing writes announces none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(record) => tag_of(record) == tag,
        None => tag > 4,
    },
))]
pub(super) fn tagged_record(tag: u8) -> Option<Record> {
    if tag == 0 {
        Some(Record::Root)
    } else if tag == 1 {
        Some(Record::Turn)
    } else if tag == 2 {
        Some(Record::Replace)
    } else if tag == 3 {
        Some(Record::Receipt)
    } else if tag == 4 {
        Some(Record::FullReceipt)
    } else {
        None
    }
}

/// The entry of the same kind that holds the whole image.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    is_whole(out),
    takes_turn(out) == takes_turn(record),
    is_dated(out) == is_dated(record),
))]
pub(super) fn whole(record: Record) -> Record {
    match record {
        Record::Root => Record::Root,
        Record::Turn | Record::Replace => Record::Replace,
        Record::Receipt | Record::FullReceipt => Record::FullReceipt,
    }
}

/// Whether a journal can begin with this entry: a root behind nothing, at a sequence that was published.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> record == Some(Record::Root) && first && published))]
pub(super) fn begins(record: Option<Record>, first: bool, published: bool) -> bool {
    match record {
        Some(Record::Root) => first && published,
        _ => false,
    }
}

/// `follows` says that the entry takes the turn after the last one, and `beside_root` that nothing stands between it and the root
/// whose sequence it repeats.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match record {
        Some(record) => {
            &&& (out is Extends || out is Replaces) <==> stands(record, follows, beside_root)
            &&& out is Replaces ==> is_whole(record)
            &&& out is Extends ==> !is_whole(record)
            &&& out is SkipsTurn <==> takes_turn(record) && !follows
            &&& out is Misplaced <==> is_dated(record) && !beside_root
        },
        None => out is Foreign,
    },
))]
pub(super) fn place(record: Option<Record>, follows: bool, beside_root: bool) -> Place {
    match record {
        Some(Record::Turn) => if follows { Place::Extends } else { Place::SkipsTurn },
        Some(Record::Replace) => if follows { Place::Replaces } else { Place::SkipsTurn },
        Some(Record::Receipt) => if beside_root { Place::Extends } else { Place::Misplaced },
        Some(Record::FullReceipt) => if beside_root { Place::Replaces } else { Place::Misplaced },
        Some(Record::Root) | None => Place::Foreign,
    }
}

/// The bytes of a suffix with one more entry, unless no number holds them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(grown) => grown == suffix + entry,
        None => suffix + entry > u64::MAX,
    },
))]
pub(super) fn grown(suffix: u64, entry: u64) -> Option<u64> {
    if entry > u64::MAX - suffix { None } else { Some(suffix + entry) }
}

/// Whether a suffix is one that a writer leaves. An entry that replaces the root is let through whatever its size, since the root
/// that comes of it has no suffix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> within(replaces, generation, suffix, limit)))]
pub(super) fn is_bounded(replaces: bool, generation: bool, suffix: u64, limit: u64) -> bool {
    replaces || (generation && suffix <= limit)
}
