//! What a selection is told of one change.
//!
//! A follower keeps the rows that its feed gives it. So a change that ends a row which the selection held is told, whatever the
//! reader may see of the change, and a reader is told of nothing else (`RTDB.Read.FeedTold.told`).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a selection sees of a put.
#[derive(Clone, Copy)]
pub struct PutSeen {
    /// The reader may see the new row, the selection takes it and it has not expired.
    pub shown: bool,
    /// The selection takes an image that the put replaces and that the reader may see, expired or not.
    pub ended: bool,
    /// An erase hides an image that the put replaces, the reader reads every row, and the selection can take the row's id.
    pub masked: bool,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PutTold {
    Put,
    /// The row left the selection.
    Delete,
    /// The row may have been in the selection. It is named, and no image of it is shown.
    Erased,
    Nothing,
}

/// An edit of a series that shows no sample: a removal, or a put whose sample an erase took.
#[derive(Clone, Copy)]
pub struct RemovalSeen {
    /// An erase took the key of the edit, or takes the sample that it put.
    pub altered: bool,
    /// An erase took a sample that the edit removed, or a sample of the table since the edit.
    pub erased: bool,
    /// A sample that the edit removed is in the history, and no erase reached it.
    pub stands: bool,
}

#[cfg(verus_keep_ghost)]
verus! {
/// A put that shows no new row ends one that the selection held.
// lean-link: feed_told = RTDB.Read.FeedTold.deleted
pub open spec fn deleted(shown: bool, ended: bool) -> bool { !shown && ended }

/// A put shows no row and ends none that can be seen, and an erase hides an image that it replaced.
// lean-link: feed_told = RTDB.Read.FeedTold.erased
pub open spec fn erased(shown: bool, ended: bool, masked: bool) -> bool { !shown && !ended && masked }

/// An edit that shows no sample is told with its series.
// lean-link: feed_told = RTDB.Read.SeriesCopy.named
pub open spec fn series_named(altered: bool, erased: bool, stands: bool) -> bool { !altered && (stands || !erased) }

/// A change that leaves no image is told.
// lean-link: feed_told = RTDB.Read.FeedTold.endTold
pub open spec fn end_told(visible: bool, ended: bool, whole: bool) -> bool { ended || (visible && whole) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Put <==> seen.shown,
        out is Delete <==> deleted(seen.shown, seen.ended),
        out is Erased <==> erased(seen.shown, seen.ended, seen.masked),
))]
pub fn told_of_put(seen: PutSeen) -> PutTold {
    if seen.shown { PutTold::Put }
    else if seen.ended { PutTold::Delete }
    else if seen.masked { PutTold::Erased }
    else { PutTold::Nothing }
}

/// Whether a change that leaves no image is told. `visible` says that the reader may be told of the row, and `ended` that the
/// selection takes an image that the change ends. `whole` says that the change is no delete of some of the row's slices, whose
/// ended images would say whether the selection held one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == end_told(visible, ended, whole)))]
pub fn told_of_end(visible: bool, ended: bool, whole: bool) -> bool { ended || (visible && whole) }

/// Whether an edit that shows no sample is told with its series. Otherwise the reader is told that something in the table was
/// erased, and compares his copy with the table. An edit beside an erase is named only where a sample that stands has the same
/// key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == series_named(seen.altered, seen.erased, seen.stands)))]
pub fn names_series(seen: RemovalSeen) -> bool { !seen.altered && (seen.stands || !seen.erased) }

/// What a rewrite after an erase finds of an edit that shows no standing sample: a removal, or a put whose sample the erase took.
pub struct EditSeen<S> {
    /// The erase took the sample that the edit put, a sample of its series in its extent, or, where the edit ended no sample that
    /// stands, any sample of its series.
    pub reached: bool,
    /// Nothing that is stored shows what the edit removed.
    pub unseen: bool,
    /// The samples that stand and have its series: those that the edit ended where an erase `reached` it, and else any in its
    /// extent. None where no sample stands.
    pub standing: Option<S>,
}

/// What an edit keeps after an erase.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EditKeeps<S> {
    All,
    /// Its series, with the extent and the label of the samples that stand and that it ended.
    Series(S),
    /// Its commit and its table.
    Commit,
}

/// What an edit keeps after an erase, for the persisted history and for the embedded one. A place and the id of
/// a series can each name a person, so they stay only for a sample that stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is All <==> !seen.reached && (seen.standing is Some || !seen.unseen),
        out is Series <==> seen.reached && seen.standing is Some,
        out matches EditKeeps::Series(kept) ==> seen.standing == Some(kept),
        out is Commit <==> (seen.reached || seen.unseen) && seen.standing is None,
))]
pub fn edit_keeps<S>(seen: EditSeen<S>) -> EditKeeps<S> {
    match seen.standing {
        Some(standing) => if seen.reached { EditKeeps::Series(standing) } else { EditKeeps::All },
        None => if seen.reached || seen.unseen { EditKeeps::Commit } else { EditKeeps::All },
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Disclosure { Image, Touch, Delete, Erase }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match told {
    PutTold::Put => out == if ids { Some(Disclosure::Touch) } else { Some(Disclosure::Image) },
    PutTold::Delete => out == Some(Disclosure::Delete),
    PutTold::Erased => out == Some(Disclosure::Erase),
    PutTold::Nothing => out is None,
}))]
pub(super) fn disclosure(told: PutTold, ids: bool) -> Option<Disclosure> {
    match told {
        PutTold::Put if ids => Some(Disclosure::Touch),
        PutTold::Put => Some(Disclosure::Image),
        PutTold::Delete => Some(Disclosure::Delete),
        PutTold::Erased => Some(Disclosure::Erase),
        PutTold::Nothing => None,
    }
}
