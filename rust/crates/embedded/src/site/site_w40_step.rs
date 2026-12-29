//! What the entries of a directory say of the database in it, and who may go on with it.
//!
//! `verification/verus/w40_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) const LOCK: &str = "session.lock";
pub(super) const IMAGE_LOCK: &str = "images.lock";
pub(super) const LOG: &str = "log";
pub(super) const IMAGES: &str = "images";
pub(super) const CACHE_LOCK: &str = "cache.lock";

/// The cache and directory ownership of a registered store.
#[derive(Clone, Copy)]
pub enum Kind {
    Family,
    Installation,
    Attachment,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
pub(crate) enum Profile {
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
    /// Every kind makes it, once its marker lies here.
    Contents,
    Marker(Mark),
}

/// What the entries up to here have shown.
#[derive(Clone, Copy)]
pub(super) struct Seen {
    pub(super) mark: Option<Mark>,
    pub(super) standalone: bool,
    pub(super) contents: bool,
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
        Sighting::Standalone => Some(Seen { mark: seen.mark, standalone: true, contents: seen.contents }),
        Sighting::Contents => Some(Seen { mark: seen.mark, standalone: seen.standalone, contents: true }),
        Sighting::Marker(mark) => if seen.mark is Some {
            None
        } else {
            Some(Seen { mark: Some(mark), standalone: seen.standalone, contents: seen.contents })
        },
    }
}

pub(super) open spec fn owner(mark: Mark) -> Profile {
    match mark { Mark::Creating(profile) => profile, Mark::Ready(profile) => profile }
}

/// The entries are not those of the kind that the marker names. Without a marker nothing but what every kind makes may lie here.
pub(super) open spec fn conflicts(seen: Seen) -> bool {
    match seen.mark {
        None => seen.standalone || seen.contents,
        Some(mark) => !(owner(mark) is Standalone) && seen.standalone,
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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Family <==> kind is Family,
    out is Installation <==> kind is Installation,
    out is Attachment <==> kind is Attachment,
))]
pub(crate) fn registered_profile(kind: Kind) -> Profile {
    match kind {
        Kind::Family => Profile::Family,
        Kind::Installation => Profile::Installation,
        Kind::Attachment => Profile::Attachment,
    }
}

/// Only a family releases the cache lock while the session is still live.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(kind is Family)))]
pub(super) fn exclusive(kind: Kind) -> bool {
    match kind {
        Kind::Family => false,
        Kind::Installation | Kind::Attachment => true,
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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.mark is None, !out.standalone, !out.contents))]
pub(super) fn nothing_seen() -> Seen {
    Seen { mark: None, standalone: false, contents: false }
}

/// A second marker is no database of ours, whatever the two say.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == after(seen, entry)))]
pub(super) fn observe(seen: Seen, entry: Sighting) -> Option<Seen> {
    match entry {
        Sighting::Foreign => None,
        Sighting::Shared => Some(seen),
        Sighting::Standalone => Some(Seen { mark: seen.mark, standalone: true, contents: seen.contents }),
        Sighting::Contents => Some(Seen { mark: seen.mark, standalone: seen.standalone, contents: true }),
        Sighting::Marker(mark) => match seen.mark {
            Some(_) => None,
            None => Some(Seen { mark: Some(mark), standalone: seen.standalone, contents: seen.contents }),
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
        None => if seen.standalone || seen.contents { Layout::Foreign } else { Layout::Vacant },
        Some(Mark::Creating(profile)) => if fits(seen, profile) { Layout::Creating(profile) } else { Layout::Foreign },
        Some(Mark::Ready(profile)) => if fits(seen, profile) { Layout::Ready(profile) } else { Layout::Foreign },
    }
}

/// Whether nothing was seen that `profile` does not make.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> profile is Standalone || !seen.standalone,
))]
pub(super) fn fits(seen: Seen, profile: Profile) -> bool {
    match profile {
        Profile::Standalone => true,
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

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn labels(profile: Profile) -> (Seq<char>, Seq<char>) {
    match profile {
        Profile::Standalone => ("creating.standalone"@, "ready.standalone"@),
        Profile::Family => ("creating.family"@, "ready.family"@),
        Profile::Installation => ("creating.installation"@, "ready.installation"@),
        Profile::Attachment => ("creating.attachment"@, "ready.attachment"@),
    }
}

pub(super) open spec fn recognized(name: Seq<char>) -> Option<Mark> {
    if name == labels(Profile::Standalone).0 { Some(Mark::Creating(Profile::Standalone)) }
    else if name == labels(Profile::Standalone).1 { Some(Mark::Ready(Profile::Standalone)) }
    else if name == labels(Profile::Family).0 { Some(Mark::Creating(Profile::Family)) }
    else if name == labels(Profile::Family).1 { Some(Mark::Ready(Profile::Family)) }
    else if name == labels(Profile::Installation).0 { Some(Mark::Creating(Profile::Installation)) }
    else if name == labels(Profile::Installation).1 { Some(Mark::Ready(Profile::Installation)) }
    else if name == labels(Profile::Attachment).0 { Some(Mark::Creating(Profile::Attachment)) }
    else if name == labels(Profile::Attachment).1 { Some(Mark::Ready(Profile::Attachment)) }
    else { None }
}

}

/// The file renamed at publication and its destination.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0@ == labels(profile).0,
    out.1@ == labels(profile).1,
))]
pub(crate) fn markers(profile: Profile) -> (&'static str, &'static str) {
    match profile {
        Profile::Standalone => ("creating.standalone", "ready.standalone"),
        Profile::Family => ("creating.family", "ready.family"),
        Profile::Installation => ("creating.installation", "ready.installation"),
        Profile::Attachment => ("creating.attachment", "ready.attachment"),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if name@ == labels(profile).0 { Some(Mark::Creating(profile)) }
        else if name@ == labels(profile).1 { Some(Mark::Ready(profile)) }
        else { None },
))]
fn marker_for(profile: Profile, name: &str) -> Option<Mark> {
    let (creating, ready) = markers(profile);
    if name == creating { return Some(Mark::Creating(profile)); }
    if name == ready { return Some(Mark::Ready(profile)); }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == recognized(name@)))]
pub(super) fn marker(name: &str) -> Option<Mark> {
    if let Some(mark) = marker_for(Profile::Standalone, name) { return Some(mark); }
    if let Some(mark) = marker_for(Profile::Family, name) { return Some(mark); }
    if let Some(mark) = marker_for(Profile::Installation, name) { return Some(mark); }
    marker_for(Profile::Attachment, name)
}

#[cfg(feature = "sim")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (recognized(name@) matches Some(Mark::Creating(_))),
))]
pub(crate) fn is_unfinished(name: &str) -> bool {
    matches!(marker(name), Some(Mark::Creating(_)))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if name@ == "log"@ || name@ == "images"@ { Sighting::Contents } else { Sighting::Foreign },
))]
pub(super) fn directory_named(name: &str) -> Sighting {
    if name == LOG || name == IMAGES { Sighting::Contents } else { Sighting::Foreign }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if name@ == "cache.lock"@ { Sighting::Shared }
        else if name@ == "session.lock"@ { Sighting::Standalone }
        else if name@ == "images.lock"@ { Sighting::Contents }
        else { match recognized(name@) {
            Some(mark) => Sighting::Marker(mark),
            None => Sighting::Foreign,
        } },
))]
pub(super) fn file_named(name: &str) -> Sighting {
    if name == CACHE_LOCK { return Sighting::Shared; }
    if name == LOCK { return Sighting::Standalone; }
    if name == IMAGE_LOCK { return Sighting::Contents; }
    match marker(name) {
        Some(mark) => Sighting::Marker(mark),
        None => Sighting::Foreign,
    }
}
