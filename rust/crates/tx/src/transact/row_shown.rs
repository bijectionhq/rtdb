//! Which stored version of a row a reader at one instant sees.
//!
//! The versions of a row are held newest first. The newest one whose valid time holds the instant decides: a put shows, and a
//! delete or a redaction shows nothing. A put of an earlier generation of the table is passed over. Nothing below an erase of
//! the row shows, whatever its valid time. `verification/verus/row_shown` mounts this file.

#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a stored version did to its row.
#[derive(Clone, Copy)]
pub(super) enum Did {
    /// It erased the row, over all of valid time.
    Erase,
    /// It put the row. `earlier` says that a drop of the table came after it. A put aside of the instant may leave that unsaid.
    Put { earlier: bool },
    /// It ended the row over its valid time, or an erase took its content.
    End,
}

/// One stored version, for a reader at one instant.
#[derive(Clone, Copy)]
pub(super) struct Stored {
    pub(super) did: Did,
    /// Whether its valid time holds the instant.
    pub(super) covers: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The reader looks past the version.
pub(super) open spec fn passed(version: Stored) -> bool {
    match version.did {
        Did::Erase => false,
        Did::Put { earlier } => !version.covers || earlier,
        Did::End => !version.covers,
    }
}

/// The reader sees the version, if it looked past every newer one.
pub(super) open spec fn seen(version: Stored) -> bool {
    version.covers && version.did == (Did::Put { earlier: false })
}

/// `read` reads `event` as a version that the reader looks past.
pub(super) open spec fn reads_passed<E, F: Fn(&E) -> Stored>(read: F, event: E) -> bool {
    exists|version: Stored| #[trigger] call_ensures(read, (&event,), version) && passed(version)
}

/// `read` reads `event` as a version that the reader sees.
pub(super) open spec fn reads_seen<E, F: Fn(&E) -> Stored>(read: F, event: E) -> bool {
    exists|version: Stored| #[trigger] call_ensures(read, (&event,), version) && seen(version)
}

/// `read` reads `event` as a version that shows nothing and hides every older one.
pub(super) open spec fn reads_end<E, F: Fn(&E) -> Stored>(read: F, event: E) -> bool {
    exists|version: Stored| #[trigger] call_ensures(read, (&event,), version) && !passed(version) && !seen(version)
}

/// The reader looks past the newest `count` of `events`.
pub(super) open spec fn all_passed<E, F: Fn(&E) -> Stored>(read: F, events: Seq<E>, count: int) -> bool {
    forall|at: int| 0 <= at < count ==> reads_passed(read, #[trigger] events[at])
}

/// Nothing shows: the reader looks past every version down to one that hides the rest, or past all of them.
pub(super) open spec fn hidden_from<E, F: Fn(&E) -> Stored>(read: F, events: Seq<E>, end: int) -> bool {
    &&& 0 <= end <= events.len()
    &&& all_passed(read, events, end)
    &&& end < events.len() ==> reads_end(read, events[end])
}

} // verus!

/// The place in `events`, newest first, of the version that the reader sees. `read` says what each of them is to the reader.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|at: int| 0 <= at < events@.len() ==> #[trigger] call_requires(read, (&events@[at],)),
    ensures
        out matches Some(at) ==> {
            &&& at < events@.len()
            &&& all_passed(read, events@, at as int)
            &&& reads_seen(read, events@[at as int])
        },
        out is None ==> exists|end: int| hidden_from(read, events@, end),
))]
pub(super) fn shown<E, F: Fn(&E) -> Stored>(events: &[E], read: F) -> Option<usize> {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= events@.len(),
            forall|i: int| 0 <= i < events@.len() ==> #[trigger] call_requires(read, (&events@[i],)),
            all_passed(read, events@, at as int),
        decreases events@.len() - at,
    ))]
    while at < events.len() {
        let version = read(&events[at]);
        #[cfg(verus_keep_ghost)]
        proof! { assert(call_ensures(read, (&events@[at as int],), version)); }
        let is_passed = match version.did {
            Did::Erase => false,
            Did::Put { earlier } => !version.covers || earlier,
            Did::End => !version.covers,
        };
        if !is_passed {
            #[cfg(verus_keep_ghost)]
            proof! {
                if version.did is Put {
                    assert(seen(version));
                    assert(reads_seen(read, events@[at as int]));
                } else {
                    assert(reads_end(read, events@[at as int]));
                    assert(hidden_from(read, events@, at as int));
                }
            }
            return if matches!(version.did, Did::Put { .. }) { Some(at) } else { None };
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(reads_passed(read, events@[at as int])); }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(hidden_from(read, events@, at as int)); }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_newest_version_at_the_instant_decides_and_nothing_below_an_erase_shows() {
        let put = |covers| Stored { did: Did::Put { earlier: false }, covers };
        let old = Stored { did: Did::Put { earlier: true }, covers: true };
        let end = |covers| Stored { did: Did::End, covers };
        let erase = |covers| Stored { did: Did::Erase, covers };
        let at = |versions: &[Stored]| shown(versions, |version| *version);
        assert_eq!(at(&[]), None);
        assert_eq!(at(&[put(false), end(false), old, put(true), put(true)]), Some(3));
        assert_eq!(at(&[end(true), put(true)]), None);
        assert_eq!(at(&[erase(false), put(true)]), None, "an erase hides whatever its valid time");
        assert_eq!(at(&[put(true), erase(true)]), Some(0), "an erase hides nothing above it");
    }
}
