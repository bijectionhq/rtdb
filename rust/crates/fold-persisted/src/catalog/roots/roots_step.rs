//! Which cut a fork opens at, which refusals of an install are told as they are, and which catalogs a birth takes for its own.
//!
//! `verification/verus/w17_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !forked || end > 0,
))]
pub(super) fn starts_fork_line(forked: bool, end: u64) -> bool {
    forked && end == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> folded < stored || folded > stored,
))]
pub(super) fn depth_agrees(folded: u32, stored: u32) -> bool {
    folded == stored
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures micros <= u64::MAX ==> out == Some(micros as u64),
    micros > u64::MAX ==> out is None,
))]
pub(super) fn window_micros(micros: u128) -> Option<u64> {
    if micros <= u64::MAX as u128 { Some(micros as u64) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= lease,
    oldest is None ==> out == lease,
    oldest matches Some(pin) ==> out <= pin && (out == pin || out == lease),
))]
pub(super) fn reader_pin(oldest: Option<i64>, lease: i64) -> i64 {
    match oldest { Some(pin) if pin < lease => pin, _ => lease }
}

/// The cut of the parent that a fork asks for.
#[derive(Clone, Copy)]
pub(super) enum Request {
    Exact(u64),
    AsOf(i64),
    Head,
}

/// Only a fresh root can choose another page name after a collision.
#[derive(Clone, Copy)]
pub(super) enum RootWrite {
    Fresh,
    Published,
}

/// What a delta writes.
#[derive(Clone, Copy)]
pub(super) enum Writing {
    /// A root that no publication names yet.
    New,
    /// The published root once more.
    Again,
    /// Another root than the published one, so nothing is written.
    Other,
}

/// To whom the catalog of a birth belongs.
#[derive(Clone, Copy)]
pub(super) enum Owner {
    Own,
    /// A database that was lost, which this one succeeds.
    Lost,
    Foreign,
}

/// What the catalog of an import says beside its certificate. Each flag says that the two agree.
#[derive(Clone, Copy)]
pub(super) struct Imported {
    pub(super) database: bool,
    /// The catalog names a parent.
    pub(super) forked: bool,
    pub(super) depth: u32,
    pub(super) source: bool,
    pub(super) lineage: bool,
    pub(super) cut: bool,
    pub(super) time: bool,
    pub(super) version: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The catalog is the one of the certificate, and no fork.
pub(super) open spec fn certified(image: Imported) -> bool {
    &&& image.database && image.source && image.lineage
    &&& !image.forked && image.depth == 0
    &&& image.cut && image.time && image.version
}

}

/// The cut that a fork asks its parent for. A version is exact, so it goes before a time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match (exact, cap) {
        (Some(version), _) => Request::Exact(version),
        (None, Some(time)) => Request::AsOf(time),
        (None, None) => Request::Head,
    }),
))]
pub(super) fn request(exact: Option<u64>, cap: Option<i64>) -> Request {
    match (exact, cap) {
        (Some(version), _) => Request::Exact(version),
        (None, Some(time)) => Request::AsOf(time),
        (None, None) => Request::Head,
    }
}

/// Whether what was asked for holds. Nothing asked for holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> asked == Some(false)))]
pub(super) fn is_met(asked: Option<bool>) -> bool {
    match asked { Some(holds) => holds, None => true }
}

/// Whether a refusal of an install is told as it is. A store that did not answer refuses nothing for good, and a schema that
/// this node does not read sends the database to another node. Any other one condemns the root.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !unavailable && !busy && !behind && !unsupported))]
pub(super) fn is_told(unavailable: bool, busy: bool, behind: bool, unsupported: bool) -> bool {
    unavailable || busy || behind || unsupported
}

/// Whether a birth adds a cap to those of its parent. Then the parent counts rows that the child does not show.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> child <= parent))]
pub(super) fn adds_cap(child: usize, parent: usize) -> bool { child > parent }

/// The depth of a birth in its lineage. A filtered image has copies of its own, so it stands on no parent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        filtered ==> out == 0,
        !filtered ==> out == depth,
))]
pub(super) fn birth_depth(filtered: bool, depth: u32) -> u32 { if filtered { 0 } else { depth } }

/// Whether a fork stands on the lineage and the parent that its root names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !lineage || !parent))]
pub(super) fn belongs(lineage: bool, parent: bool) -> bool { lineage && parent }

/// Whether the census of a filtered birth is the one of its image: at its position and time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> counted == position && time))]
pub(super) fn census_fits(counted: u64, position: u64, time: bool) -> bool {
    counted == position && time
}

/// To whom the catalog of a birth belongs. A catalog of another database is taken only over a declared loss.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Own <==> same,
        out is Lost <==> !same && lost,
))]
pub(super) fn owner_of(same: bool, lost: bool) -> Owner {
    if same { Owner::Own } else if lost { Owner::Lost } else { Owner::Foreign }
}

/// Whether the catalog of an import is the one that its certificate was given for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> certified(image)))]
pub(super) fn is_certified(image: Imported) -> bool {
    image.database && image.source && image.lineage
        && !image.forked && image.depth == 0
        && image.cut && image.time && image.version
}

/// Whether the lineage records how an import came to its successor: only through losses, with a reference to the root.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !through_losses || !referred))]
pub(super) fn records_path(through_losses: bool, referred: bool) -> bool { through_losses && referred }

/// Retirement rules out the name on either path. A collision on a published page must reach the caller.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    write is Fresh ==> (out <==> (retired || conflict)),
    write is Published ==> (out <==> retired),
))]
pub(super) fn may_skip_name(write: RootWrite, retired: bool, conflict: bool) -> bool {
    match write {
        RootWrite::Fresh => retired || conflict,
        RootWrite::Published => retired,
    }
}

/// What a delta writes. `published` says whether its root is the published one, or is `None` where none is named.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is New <==> published is None,
        out is Again <==> published == Some(true),
))]
pub(super) fn writing(published: Option<bool>) -> Writing {
    match published {
        None => Writing::New,
        Some(true) => Writing::Again,
        Some(false) => Writing::Other,
    }
}
