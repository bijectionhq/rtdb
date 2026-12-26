//! The shape of the canonical payloads: how many fields each message has, and which words stand for what.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a certificate says of the holds at its cut.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Rows {
    /// Nobody read them.
    NotKnown,
    /// They were read, and none stands.
    Free,
    /// One stands.
    Held,
}

/// A payload that is signed whole.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Message {
    /// What a writer certifies of its database.
    Certificate,
    /// The birth of a replacement.
    Birth,
}

/// A list of fields within a payload.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Part {
    /// A bucket.
    Bucket,
    /// The keys of both regions of a bucket.
    RegionalKeys,
    /// The key of one region.
    RegionalKey,
    /// A generation of a key.
    Generation,
    /// An object of the log.
    Object,
    /// A revision of a head and its digest.
    HeadIdentity,
    /// How far an issuer has come.
    IssuerMark,
    /// The fence of a writer.
    WriterFence,
    /// A declared loss.
    RegionLoss,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The word of what a certificate says of the holds.
pub(crate) open spec fn word_of(rows: Rows) -> int {
    match rows { Rows::NotKnown => 0, Rows::Free => 1, Rows::Held => 2 }
}

/// Some byte of an id is set, so it is not the nil one.
pub open spec fn some_set(id: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < id.len() && #[trigger] id[i] != 0
}

}

/// The word that stands for `rows`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == word_of(rows),
))]
pub(super) fn rows_word(rows: Rows) -> u64 {
    match rows {
        Rows::NotKnown => 0,
        Rows::Free => 1,
        Rows::Held => 2,
    }
}

/// What a word says of the holds, or none where it stands for nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(rows) ==> word_of(rows) == word,
        out is None <==> word > 2,
))]
pub(super) fn rows_of(word: u64) -> Option<Rows> {
    match word {
        0 => Some(Rows::NotKnown),
        1 => Some(Rows::Free),
        2 => Some(Rows::Held),
        _ => None,
    }
}

/// The fields of a payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == match message { Message::Certificate => 11u64, Message::Birth => 7u64 },
))]
pub(super) fn message_fields(message: Message) -> u64 {
    match message {
        Message::Certificate => 11,
        Message::Birth => 7,
    }
}

/// The fields of a part.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == match part {
            Part::Bucket => 9u64,
            Part::RegionalKeys => 2u64,
            Part::RegionalKey => 2u64,
            Part::Generation => 2u64,
            Part::Object => 5u64,
            Part::HeadIdentity => 2u64,
            Part::IssuerMark => 3u64,
            Part::WriterFence => 2u64,
            Part::RegionLoss => 6u64,
        },
))]
pub(super) fn part_fields(part: Part) -> u64 {
    match part {
        Part::Bucket => 9,
        Part::RegionalKeys => 2,
        Part::RegionalKey => 2,
        Part::Generation => 2,
        Part::Object => 5,
        Part::HeadIdentity => 2,
        Part::IssuerMark => 3,
        Part::WriterFence => 2,
        Part::RegionLoss => 6,
    }
}

/// Whether a list has the fields of what is read. One with more is refused as one with fewer is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> found == expected,
))]
pub(super) fn has_fields(found: u64, expected: u64) -> bool {
    found == expected
}

/// Whether another item of a list of `count` is read, where `read` were.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> read < count,
))]
pub(super) fn awaits_item(read: usize, count: u64) -> bool {
    (read as u64) < count
}

/// The number of items that a list is written with.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == items,
))]
pub(super) fn item_count(items: usize) -> u64 {
    items as u64
}

/// Whether an id names something. The nil one does not.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> some_set(id@),
))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(super) fn is_named(id: &[u8]) -> bool {
    let mut seen: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            seen <= id@.len(),
            forall|i: int| 0 <= i < seen ==> #[trigger] id@[i] == 0,
        decreases id@.len() - seen,
    ))]
    while seen < id.len() {
        if id[seen] != 0 {
            return true;
        }
        seen += 1;
    }
    false
}

/// Whether so many bytes fill a field of `width` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> found == width,
))]
pub(super) fn fills(found: usize, width: usize) -> bool {
    found == width
}

/// The open erase of a certificate: none where it says so, else the position that was read. The outer none is a field without either.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        absent ==> out == Some(None::<u64>),
        !absent ==> (out is None <==> read is None),
        !absent ==> (out matches Some(open) ==> open == read),
))]
pub(super) fn open_erase(absent: bool, read: Option<u64>) -> Option<Option<u64>> {
    if absent {
        return Some(None);
    }
    match read {
        Some(position) => Some(Some(position)),
        None => None,
    }
}
