//! What the entries of a directory say of the database in it, and who may go on with it.
//!
//! `verification/verus/w40_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(PartialEq, Eq))]
pub(super) enum Profile {
    Standalone,
    Family,
    Installation,
    Attachment,
}

/// The one file that tells which kind of storage a directory holds.
#[derive(Clone, Copy)]
pub(super) enum Mark {
    Creating(Profile),
    Ready(Profile),
}

/// An unrecognized layout is occupied. No creation can erase it and no opening can serve it.
#[derive(Clone, Copy)]
pub(super) enum Layout {
    Vacant,
    Creating(Profile),
    Ready(Profile),
    Foreign,
}

/// One entry of a directory.
#[derive(Clone, Copy)]
pub(super) enum Sighting {
    /// Nothing that any kind of storage makes.
    Foreign,
    /// Every kind makes it, and it says nothing.
    Shared,
    /// Only a standalone database makes it.
    Standalone,
    /// Every kind but a standalone database makes it.
    Journal,
    Marker(Mark),
}

/// What the entries up to here have shown.
#[derive(Clone, Copy)]
pub(super) struct Seen {
    pub(super) mark: Option<Mark>,
    pub(super) standalone: bool,
    pub(super) journal: bool,
}

/// What a creation finds.
#[derive(Clone, Copy)]
pub(super) enum Claiming {
    Fresh,
    /// A creation of the same kind was cut short here.
    Resumes,
    Occupied,
}

/// What an opening finds.
#[derive(Clone, Copy)]
pub(super) enum Opening {
    Serves,
    OtherKind,
    Absent,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What stands after one more entry, or none if no database of ours can lie here.
pub(super) open spec fn after(seen: Seen, entry: Sighting) -> Option<Seen> {
    match entry {
        Sighting::Foreign => None,
        Sighting::Shared => Some(seen),
        Sighting::Standalone => Some(Seen { mark: seen.mark, standalone: true, journal: seen.journal }),
        Sighting::Journal => Some(Seen { mark: seen.mark, standalone: seen.standalone, journal: true }),
        Sighting::Marker(mark) => if seen.mark is Some {
            None
        } else {
            Some(Seen { mark: Some(mark), standalone: seen.standalone, journal: seen.journal })
        },
    }
}

pub(super) open spec fn owner(mark: Mark) -> Profile {
    match mark { Mark::Creating(profile) => profile, Mark::Ready(profile) => profile }
}

/// The entries are not those of the kind that the marker names. Without a marker nothing but what every kind makes may lie here.
pub(super) open spec fn conflicts(seen: Seen) -> bool {
    match seen.mark {
        None => seen.standalone || seen.journal,
        Some(mark) => if owner(mark) is Standalone { seen.journal } else { seen.standalone },
    }
}

pub(super) open spec fn named(mark: Option<Mark>) -> Layout {
    match mark {
        None => Layout::Vacant,
        Some(Mark::Creating(profile)) => Layout::Creating(profile),
        Some(Mark::Ready(profile)) => Layout::Ready(profile),
    }
}

pub(super) open spec fn claims(layout: Layout, profile: Profile) -> Claiming {
    if layout is Vacant {
        Claiming::Fresh
    } else if layout == Layout::Creating(profile) {
        Claiming::Resumes
    } else {
        Claiming::Occupied
    }
}

pub(super) open spec fn opens(layout: Layout, profile: Profile) -> Opening {
    if layout == Layout::Ready(profile) {
        Opening::Serves
    } else if layout is Ready {
        Opening::OtherKind
    } else {
        Opening::Absent
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> one == other))]
pub(super) fn is_same(one: Profile, other: Profile) -> bool {
    match (one, other) {
        (Profile::Standalone, Profile::Standalone) => true,
        (Profile::Family, Profile::Family) => true,
        (Profile::Installation, Profile::Installation) => true,
        (Profile::Attachment, Profile::Attachment) => true,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.mark is None, !out.standalone, !out.journal))]
pub(super) fn nothing_seen() -> Seen {
    Seen { mark: None, standalone: false, journal: false }
}

/// A second marker is no database of ours, whatever the two say.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == after(seen, entry)))]
pub(super) fn observe(seen: Seen, entry: Sighting) -> Option<Seen> {
    match entry {
        Sighting::Foreign => None,
        Sighting::Shared => Some(seen),
        Sighting::Standalone => Some(Seen { mark: seen.mark, standalone: true, journal: seen.journal }),
        Sighting::Journal => Some(Seen { mark: seen.mark, standalone: seen.standalone, journal: true }),
        Sighting::Marker(mark) => match seen.mark {
            Some(_) => None,
            None => Some(Seen { mark: Some(mark), standalone: seen.standalone, journal: seen.journal }),
        },
    }
}

/// The layout, once every entry was seen.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Foreign <==> conflicts(seen),
    !conflicts(seen) ==> out == named(seen.mark),
))]
pub(super) fn layout_of(seen: Seen) -> Layout {
    match seen.mark {
        None => if seen.standalone || seen.journal { Layout::Foreign } else { Layout::Vacant },
        Some(Mark::Creating(profile)) => if fits(seen, profile) { Layout::Creating(profile) } else { Layout::Foreign },
        Some(Mark::Ready(profile)) => if fits(seen, profile) { Layout::Ready(profile) } else { Layout::Foreign },
    }
}

/// Whether nothing was seen that `profile` does not make.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    profile is Standalone ==> out == !seen.journal,
    !(profile is Standalone) ==> out == !seen.standalone,
))]
pub(super) fn fits(seen: Seen, profile: Profile) -> bool {
    match profile {
        Profile::Standalone => !seen.journal,
        Profile::Family | Profile::Installation | Profile::Attachment => !seen.standalone,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == claims(layout, profile)))]
pub(super) fn claiming(layout: Layout, profile: Profile) -> Claiming {
    match layout {
        Layout::Vacant => Claiming::Fresh,
        Layout::Creating(owner) => if is_same(owner, profile) { Claiming::Resumes } else { Claiming::Occupied },
        Layout::Ready(_) | Layout::Foreign => Claiming::Occupied,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == opens(layout, profile)))]
pub(super) fn opening(layout: Layout, profile: Profile) -> Opening {
    match layout {
        Layout::Ready(owner) => if is_same(owner, profile) { Opening::Serves } else { Opening::OtherKind },
        Layout::Creating(_) | Layout::Vacant | Layout::Foreign => Opening::Absent,
    }
}
