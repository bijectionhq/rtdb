//! When the data key of a segment may be deleted in a sweep, and when it counts as gone.
//!
//! A key is gone only once both regions hold its tombstone. A key whose state nobody can read stops the sweep.
//!
//! `verification/verus/dead_key_sweep` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What both regions say of the key of one segment.
#[derive(Clone, Copy)]
pub(super) enum Key {
    Live,
    Missing,
    /// One region holds a tombstone and the other doesn't yet.
    Unsettled,
    Tombstoned,
    /// The state can't be read.
    Unread,
}

pub(super) enum After {
    Retired,
    Left,
    Refused,
}

/// What a deletion or a reconciliation left of a key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Retired <==> key is Tombstoned,
        out is Refused <==> key is Unread,
))]
pub(super) fn after(key: Key) -> After {
    match key {
        Key::Tombstoned => After::Retired,
        Key::Live | Key::Missing | Key::Unsettled => After::Left,
        Key::Unread => After::Refused,
    }
}

pub(super) enum Settle {
    /// Nothing is left to do.
    Gone,
    /// The key isn't in the list of live keys, so no admission speaks for it. This pass doesn't touch it.
    Left,
    /// Its tombstone is carried to the other region.
    Reconcile,
    Refused,
}

/// What a sweep does with a key that only the list of unretired keys names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Gone <==> key is Tombstoned,
        out is Reconcile <==> key is Unsettled,
        out is Refused <==> key is Unread,
))]
pub(super) fn settles(key: Key) -> Settle {
    match key {
        Key::Tombstoned => Settle::Gone,
        Key::Live | Key::Missing => Settle::Left,
        Key::Unsettled => Settle::Reconcile,
        Key::Unread => Settle::Refused,
    }
}

/// Whether a pass takes up a key that only the list of unretired keys names. `past_cut` says that the key comes after the
/// place where the shorter list ends. The next pass starts there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!past_cut && !protected && !listed_live)))]
pub(super) fn takes_up(past_cut: bool, protected: bool, listed_live: bool) -> bool {
    !past_cut && !protected && !listed_live
}

/// What a pass before the barrier leaves.
pub(super) struct Left {
    /// Every key of the page was settled in both regions.
    pub complete: bool,
    /// Another pass is needed.
    pub more: bool,
}

/// `follows` says that keys come after the place where the pass ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.complete == (both_regions && !unfinished),
        out.more == (unfinished || follows || !both_regions),
))]
pub(super) fn left(both_regions: bool, unfinished: bool, follows: bool) -> Left {
    Left { complete: both_regions && !unfinished, more: unfinished || follows || !both_regions }
}

/// Where the next pass starts: right after the last key that was tried if the pass stopped early, and otherwise where the
/// page ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (if stopped { tried } else { page_end })))]
pub(super) fn resumes_after<T>(stopped: bool, tried: Option<T>, page_end: Option<T>) -> Option<T> {
    if stopped { tried } else { page_end }
}

/// The last segment that a live database gave up, in front of the oldest one that it still has.
#[derive(Clone, Copy)]
pub(super) struct Barrier {
    pub base: u64,
    pub end: u64,
    /// The first position of the segment after it.
    pub next_base: u64,
}

/// Whether the keys of the segments through the barrier may go. `limit` is the last position that a checkpoint lets go,
/// `covered` says that this checkpoint covers it, and `accounted` that every record through the barrier has a pack or is
/// past every need.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (0 < barrier.base <= barrier.end + 1 && barrier.end + 1 == barrier.next_base
        && barrier.end <= limit && covered && accounted),
))]
pub(super) fn opens(barrier: Barrier, limit: u64, covered: bool, accounted: bool) -> bool {
    barrier.base > 0 && barrier.base - 1 <= barrier.end && barrier.next_base > 0 && barrier.next_base - 1 == barrier.end
        && barrier.end <= limit && covered && accounted
}

/// What the keepers answered of a segment whose key is not shown as gone.
#[derive(Clone, Copy)]
pub(super) enum Keepers {
    /// They were silent or busy. The same question may be answered later.
    Later,
    Other,
}

pub(super) enum Unresolved {
    /// The refusal of the key's own state.
    Key,
    Busy,
    /// The refusal of the keepers.
    Keepers,
    Unreachable,
}

/// Why nobody can say that a segment is dropped. A missing segment with a key is never told as an unknown database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Key <==> key is Unread,
        out is Busy <==> key is Unsettled,
        out is Keepers ==> keepers is Later,
        !(key is Unread) && !(key is Unsettled) && keepers is Later ==> out is Keepers,
))]
pub(super) fn unresolved(key: Key, keepers: Keepers) -> Unresolved {
    match key {
        Key::Unread => Unresolved::Key,
        Key::Unsettled => Unresolved::Busy,
        Key::Live | Key::Missing | Key::Tombstoned => match keepers {
            Keepers::Later => Unresolved::Keepers,
            Keepers::Other => Unresolved::Unreachable,
        },
    }
}

pub(super) enum Probe {
    Dropped,
    /// The segment is there, and its key too.
    Undropped,
    Unresolved,
}

/// `described` says that keepers still gave the segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Dropped <==> key is Tombstoned,
        out is Undropped <==> !(key is Tombstoned) && described,
))]
pub(super) fn probed(key: Key, described: bool) -> Probe {
    match key {
        Key::Tombstoned => Probe::Dropped,
        Key::Live | Key::Missing | Key::Unsettled | Key::Unread =>
            if described { Probe::Undropped } else { Probe::Unresolved },
    }
}

/// What the port that carries a tombstone to the other region answered.
#[derive(Clone, Copy)]
pub(super) enum Port {
    /// There is none, or the key has no tombstone that it could follow.
    NotAsked,
    Pending,
    Retired,
}

/// Whether the drop of one segment's key is done: both regions hold the permanent tombstone of that key. It says nothing of
/// the recovery slots, of the bytes that keepers store, or of a node that still has the key in memory.
pub(super) enum Done {
    Yes,
    NotYet,
    /// The state can't be read, which is never a no.
    Unread,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Yes <==> key is Tombstoned && !(port is Pending),
        out is Unread <==> key is Unread,
))]
pub(super) fn done(key: Key, port: Port) -> Done {
    match (key, port) {
        (Key::Unread, _) => Done::Unread,
        (Key::Tombstoned, Port::NotAsked | Port::Retired) => Done::Yes,
        (Key::Tombstoned, Port::Pending) | (Key::Live | Key::Missing | Key::Unsettled, _) => Done::NotYet,
    }
}

/// A segment whose data key is gone for good. Only [`gone`] makes one, so nothing but the key itself can give a segment up.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub struct GoneKey {
    segment: u128,
}

#[cfg(verus_keep_ghost)]
verus! {

impl GoneKey {
    pub closed spec fn names(self) -> u128 {
        self.segment
    }
}

} // verus!

impl GoneKey {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.names()))]
    pub fn segment(self) -> u128 {
        self.segment
    }
}

pub(super) enum Gone {
    Yes(GoneKey),
    /// The key can still be there, whatever a keeper or a checkpoint said of the segment.
    NotYet,
    /// The state can't be read, which is never a no.
    Unread,
}

/// Whether the key of `segment` is gone for good, by what both regions say of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Yes <==> key is Tombstoned,
        out matches Gone::Yes(gone) ==> gone.names() == segment,
        out is Unread <==> key is Unread,
))]
pub(super) fn gone(key: Key, segment: u128) -> Gone {
    match done(key, Port::NotAsked) {
        Done::Yes => Gone::Yes(GoneKey { segment }),
        Done::NotYet => Gone::NotYet,
        Done::Unread => Gone::Unread,
    }
}

/// What the keepers gave when they were asked to describe a segment.
#[derive(Clone, Copy)]
pub(super) enum Description {
    Segment {
        /// It has the id of its own genesis.
        consistent: bool,
        /// It has the id that was asked for.
        asked: bool,
        same_database: bool,
        /// Its writer is bound to it by a signature.
        bound: bool,
    },
    /// They don't have it, or can't tell now.
    Nothing,
    /// Any other refusal.
    Fault,
}

pub(super) enum Described {
    Opened,
    Nothing,
    /// The segment is another one, or nobody signed it.
    Foreign,
    Refused,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Opened <==> (description matches Description::Segment { consistent, asked, same_database, bound }
            && consistent && asked && same_database && bound),
        out is Foreign <==> description is Segment && !(out is Opened),
        out is Nothing <==> description is Nothing,
))]
pub(super) fn described(description: Description) -> Described {
    match description {
        Description::Segment { consistent, asked, same_database, bound } =>
            if consistent && asked && same_database && bound { Described::Opened } else { Described::Foreign },
        Description::Nothing => Described::Nothing,
        Description::Fault => Described::Refused,
    }
}

/// Whether a parked segment that keepers described and then didn't give is left undecided. `latest` is the state of its key,
/// read after they answered.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (missing && !(latest is Tombstoned))))]
pub(super) fn undecided(missing: bool, latest: Key) -> bool {
    missing && !matches!(latest, Key::Tombstoned)
}
