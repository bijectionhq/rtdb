#![allow(unexpected_cfgs)]

//! Which roots a replay holds, and which publication a prefix shows it applied.
//!
//! A root is its `through` and its digest together ([`names`]): an equal image published at a later `through` is another
//! root. A replay holds at most two roots, the newest and the one before it ([`rotate`]). A publication that names the
//! newest root again replaces it and keeps the older one; any other publication demotes the newest to older. So the two
//! held roots never name one root, and the newest is always the last publication applied. A trim to `floor` forgets the
//! older root once it was applied below the floor ([`keeps_older`]). A publication is journalled in a prefix exactly when
//! a held root applied it at a position above its `through` and at or below the prefix head ([`journals`]).
//!
//! Replay applies a publication met at `applied` only where its root covers what replay folded ([`positioned`]): outside
//! a cut, the record right before it (`through + 1 == applied`, the `RootPublish` lands after the record it covers);
//! inside a cut, the cut's own position is the publication's frontier. Together with [`rotate`] this is the publication
//! step of the replay run (Lean `PublicationStep.step`; link area `fold`, `link_publication_positioned`). The rest of the
//! step's admission is [`refused`] over the publication's facts and [`lease_within`] over its reader lease floor, linked
//! to `PublicationStep.factsAdmit` and `leaseWithin` (`link_publication_facts_admit`, `link_publication_lease_within`).
//!
//! Reclamation keeps the objects of the roots a replay holds: `durable_roots::object_keys_at` lists the root objects at
//! one `through`, and the top page of each is `page_names::root_name(database, through)`, so the placement a release names
//! is a function of the database and the cut alone (Lean `HistoryReclamation.rootPlacement`).

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Two publications name one root.
pub open spec fn same_root(through: u64, root: [u8; 32], other_through: u64, other_root: [u8; 32]) -> bool {
    through == other_through && root@ == other_root@
}

/// The held pair after `newest` is applied. `renames` says whether `newest` names the current newest root.
pub open spec fn rotated<R>(held: Option<(Option<R>, R)>, newest: R, renames: bool) -> (Option<R>, R) {
    match held {
        None => (None, newest),
        Some((older, current)) => (if renames { older } else { Some(current) }, newest),
    }
}

// lean-link: fold = RTDB.System.Multi.PublicationStep.sameSlot
pub open spec fn publication_slot_spec(admitted: u64, requested: u64) -> bool {
    admitted == requested
}

// lean-link: fold = RTDB.System.Multi.PublicationStep.pendingMetadata
pub open spec fn pending_metadata_spec(change: Option<u64>, frontier: u64) -> Option<u64> {
    match change {
        Some(version) => if frontier < version { Some(version) } else { None },
        None => None,
    }
}

/// Whether a publication of `through` met at `applied` covers what replay folded: with no cut open, the record right
/// before it; inside a cut at `cut`, the cut's position is the publication's `frontier`.
// lean-link: fold = RTDB.System.Multi.PublicationStep.positioned
pub open spec fn publication_positioned(applied: u64, through: u64, frontier: u64, cut: Option<u64>) -> bool {
    match cut {
        None => through + 1 == applied,
        Some(at) => at == frontier,
    }
}

/// Whether a publication of `through` met at `applied` names a preceding cut on this stream: `through` lies before
/// `applied`, and the stream maps it to the publication's `frontier` (`version`, the replay stream's version of `through`).
// lean-link: fold = RTDB.System.Multi.NativeOpening.onStream
pub open spec fn publication_on_stream(through: u64, applied: u64, frontier: u64, version: Option<u64>) -> bool {
    through < applied && version == Some(frontier)
}

/// The held pair names two roots at most once each.
pub open spec fn distinct<R>(held: Option<(Option<R>, R)>, name: spec_fn(R) -> (u64, Seq<u8>)) -> bool {
    match held {
        Some((Some(older), newest)) => name(older) != name(newest),
        _ => true,
    }
}

/// Whether a publication's facts let replay install its root (Lean `PublicationStep.factsAdmit`): it covers what replay
/// folded, its cover holds no live rows, it changes no existing root's facts, it does not re-name the newest root over a
/// changed catalog, it names the frame chain replayed through its cut, and its time is the applied head's.
// lean-link: fold = RTDB.System.Multi.PublicationStep.factsAdmit
pub open spec fn publication_facts_admit(
    positioned: bool, rows_live: bool, conflicting: bool, renames_dirty: bool, chain_matches: bool, time_matches: bool,
) -> bool {
    positioned && !rows_live && !conflicting && !renames_dirty && chain_matches && time_matches
}

/// Whether a publication's reader lease floor lies within the history floor its fold leaves (Lean
/// `PublicationStep.leaseWithin`).
// lean-link: fold = RTDB.System.Multi.PublicationStep.leaseWithin
pub open spec fn publication_lease_within(lease: i64, floor: i64) -> bool {
    lease <= floor
}

} // verus!

/// Whether a publication at `(through, root)` names the held root at `(held_through, held_root)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == same_root(held_through, *held_root, through, *root),
))]
pub(crate) fn names(held_through: u64, held_root: &[u8; 32], through: u64, root: &[u8; 32]) -> bool {
    if held_through != through {
        return false;
    }
    let equal = *held_root == *root;
    #[cfg(verus_keep_ghost)]
    proof! {
        if equal { assert(held_root@ =~= root@); }
    }
    equal
}

/// The held pair once `newest` is applied: a re-named newest root is replaced and keeps the older one, any other is
/// demoted to older.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == rotated(held, newest, renames),
))]
pub(crate) fn rotate<R>(held: Option<(Option<R>, R)>, newest: R, renames: bool) -> (Option<R>, R) {
    match held {
        None => (None, newest),
        Some((older, current)) => (if renames { older } else { Some(current) }, newest),
    }
}

/// Release the admitted publication unchanged only for its own physical record.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if publication_slot_spec(admitted, requested) { Some(publication) } else { None },
))]
pub(crate) fn publication_slot<R>(admitted: u64, requested: u64, publication: R) -> Option<R> {
    if requested == admitted { Some(publication) } else { None }
}

/// Keep a metadata edit made while the image was uploading if the image does not cover it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == pending_metadata_spec(change, frontier),
))]
pub(crate) fn pending_metadata(change: Option<u64>, frontier: u64) -> Option<u64> {
    match change {
        Some(version) if version > frontier => Some(version),
        _ => None,
    }
}

/// Whether a publication of `through` met at `applied` covers what replay folded ([`publication_positioned`]).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == publication_positioned(applied, through, frontier, cut),
))]
pub(crate) fn positioned(applied: u64, through: u64, frontier: u64, cut: Option<u64>) -> bool {
    match cut {
        None => through < applied && through + 1 == applied,
        Some(at) => at == frontier,
    }
}

/// Whether a publication names a preceding cut on this stream ([`publication_on_stream`]). Every replayed `RootPublish`
/// passes it, so the frontier a root names is the stream's version of its cut (Lean `NativeOpening.mapped_of_onStream`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == publication_on_stream(through, applied, frontier, version),
))]
pub(crate) fn on_stream(through: u64, applied: u64, frontier: u64, version: Option<u64>) -> bool {
    through < applied && version == Some(frontier)
}

/// Whether the older root survives a trim to `floor`: only one applied at or above the floor does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (floor <= applied_at),
))]
pub(crate) fn keeps_older(applied_at: u64, floor: u64) -> bool {
    floor <= applied_at
}

/// Whether a held root applied at `applied_at` journals the publication of `through` in a prefix ending at `head`.
/// `same` says whether the root's publication is that one. The publication installed at the opening cut has no record
/// above its `through`, so it never counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (through < applied_at && applied_at <= head && same),
))]
pub(crate) fn journals(applied_at: u64, through: u64, head: u64, same: bool) -> bool {
    through < applied_at && applied_at <= head && same
}

/// Why replay refuses a publication's facts, in the order replay reports them.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Refused {
    Unpositioned,
    RowsLive,
    Conflicting,
    RenamesDirty,
    OtherChain,
    TimeMismatch,
}

/// The first refused fact of a publication, or none when its facts admit it ([`publication_facts_admit`]). The catalog
/// match and the lease floor ([`lease_within`]) are checked once the root's image exists.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.is_none() == publication_facts_admit(positioned, rows_live, conflicting, renames_dirty, chain_matches, time_matches),
))]
pub(crate) fn refused(
    positioned: bool, rows_live: bool, conflicting: bool, renames_dirty: bool, chain_matches: bool, time_matches: bool,
) -> Option<Refused> {
    if !positioned {
        Some(Refused::Unpositioned)
    } else if rows_live {
        Some(Refused::RowsLive)
    } else if conflicting {
        Some(Refused::Conflicting)
    } else if renames_dirty {
        Some(Refused::RenamesDirty)
    } else if !chain_matches {
        Some(Refused::OtherChain)
    } else if !time_matches {
        Some(Refused::TimeMismatch)
    } else {
        None
    }
}

/// Whether a publication's reader lease floor lies within the history floor ([`publication_lease_within`]).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == publication_lease_within(lease, floor),
))]
pub(crate) fn lease_within(lease: i64, floor: i64) -> bool {
    lease <= floor
}
