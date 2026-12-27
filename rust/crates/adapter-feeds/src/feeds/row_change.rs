//! What a feed page tells of one stored version of a row, and of the erases of that row.
//!
//! The page reads the row under the newest head. An erase can hide the version itself, an image that it replaced, or both.
//! A reader of every row is told that an image was erased. A reader of some rows is told so only where he read an image that
//! the version ended. Nobody is shown an image that an erase hides. Verus area `row_change`.

#![allow(unexpected_cfgs)]

use super::row_commit::RowCommit;
#[cfg(verus_keep_ghost)]
use super::row_commit::settled;
use rtdb_typed_model::changes::PutOrigin;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the history stores of a version.
#[derive(Clone, Copy)]
pub(crate) enum Stored {
    Put,
    Delete,
    /// A put without its content.
    Redacted,
    Erase,
}

/// What the page tells of a version.
#[derive(Clone, Copy)]
pub(crate) enum Told {
    /// The row with its image.
    Put,
    Delete,
    /// An earlier write whose image is erased.
    ErasedImage,
    /// A removal that is erased, or that ended an erased image.
    ErasedRemoval,
    Erase,
}

/// What the history shows of the images that a version ended.
#[derive(Clone, Copy)]
pub(crate) struct Ended {
    /// The reader reads one of them.
    pub(crate) readable: bool,
    /// An erase hides one of them, and the reader may be told so (`RowCommit::replaced_hidden`).
    pub(crate) masked: bool,
}

#[derive(Clone, Copy)]
pub(crate) struct RowVersion {
    pub(crate) stored: Stored,
    /// An erase hides the version.
    pub(crate) hidden: bool,
    /// The erase that hides the version took it alone, so the older versions of the row stand beside it.
    pub(crate) alone: bool,
    pub(crate) commit: RowCommit,
}

/// The touch that the page makes of a version.
#[derive(Clone, Copy)]
pub(crate) struct Telling {
    pub(crate) told: Told,
    pub(crate) visible: bool,
    /// The readable images that the version ended go with it.
    pub(crate) shows_ended: bool,
    /// The admission that the writer stored goes with it.
    pub(crate) admitted: bool,
    pub(crate) origin: PutOrigin,
    /// It can be told as a transition, if the history around it is clear (`is_clear`).
    pub(crate) can_transit: bool,
    /// It names the row as erased, which ends each slice that a follower holds. The slices that the row still holds go after it.
    pub(crate) ends_row: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn names_erased(told: Told) -> bool { told is ErasedImage || told is ErasedRemoval }

/// The version holds nothing that a page may show.
pub(crate) open spec fn is_taken(version: RowVersion) -> bool { version.hidden || version.stored is Redacted }

/// A removal that a page tells as an erased one.
pub(crate) open spec fn erased_removal(version: RowVersion, ended: Ended) -> bool {
    version.stored is Delete && if version.hidden {
        version.commit.discloses || (version.alone && ended.readable)
    } else {
        ended.masked
    }
}

/// `out` is the later of what stood and `at`.
pub(crate) open spec fn is_later(out: Option<u64>, stood: Option<u64>, at: u64) -> bool {
    match out {
        Some(newest) => at <= newest && (newest == at || stood == Some(newest))
            && match stood { Some(stood) => stood <= newest, None => true },
        None => false,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RowVersion {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == is_taken(self)))]
    fn is_taken(self) -> bool { self.hidden || matches!(self.stored, Stored::Redacted) }

    /// What the version is told as before the page looks at the images that it ended.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Put <==> self.stored is Put && !self.hidden,
        out is Erase <==> self.stored is Erase,
        out is ErasedRemoval <==> self.stored is Delete && self.hidden && self.commit.discloses,
        out is ErasedImage <==> !(self.stored is Delete) && !(self.stored is Erase) && is_taken(self) && self.commit.discloses,
    ))]
    pub(super) fn told(self) -> Told {
        match self.stored {
            Stored::Erase => Told::Erase,
            Stored::Put if !self.hidden => Told::Put,
            Stored::Put if self.commit.discloses => Told::ErasedImage,
            Stored::Redacted if self.commit.discloses => Told::ErasedImage,
            Stored::Delete if self.hidden && self.commit.discloses => Told::ErasedRemoval,
            Stored::Put | Stored::Redacted | Stored::Delete => Told::Delete,
        }
    }

    /// Whether what the page tells can depend on the images that the version ended.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        !out <==> self.stored is Erase || (is_taken(self) && if self.stored is Delete { !self.alone } else { self.commit.discloses }),
    ))]
    pub(super) fn asks_ended(self) -> bool {
        match self.stored {
            Stored::Erase => false,
            Stored::Delete => !self.hidden || self.alone,
            Stored::Put | Stored::Redacted => !self.is_taken() || !self.commit.discloses,
        }
    }

    /// `visible` says that the reader may be told of the version by what it is, `marker` that he may be told of an erasure in
    /// the table, and `whole` that the version holds for all of valid time.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.told is Put <==> self.stored is Put && !self.hidden,
        out.told is Erase <==> self.stored is Erase,
        out.told is ErasedRemoval <==> erased_removal(self, ended),
        out.told is ErasedImage <==> !(self.stored is Delete) && !(self.stored is Erase) && is_taken(self) && self.commit.discloses,
        out.visible == if !(self.stored is Delete) { visible }
            else if self.hidden { visible || (self.alone && ended.readable) }
            else if ended.masked { ended.readable || marker }
            else { visible || ended.readable },
        out.shows_ended <==> (out.told is Put || out.told is Delete) && !(self.stored is Delete && self.hidden),
        out.admitted <==> out.visible && !is_taken(self) && !names_erased(out.told),
        out.origin == if out.told is Put && self.commit.discloses && (ended.masked || settled(self.commit.at, self.commit.newest_erase)) {
            PutOrigin::Written { masked: ended.masked }
        } else {
            PutOrigin::Unstated
        },
        out.can_transit <==> out.admitted && !(out.told is Erase) && self.commit.discloses && !ended.masked
            && settled(self.commit.at, self.commit.newest_erase),
        out.ends_row <==> out.visible && !whole && (names_erased(out.told) || (out.told is Put && ended.masked)),
    ))]
    pub(super) fn telling(self, ended: Ended, visible: bool, marker: bool, whole: bool) -> Telling {
        let taken = self.is_taken();
        let removal = matches!(self.stored, Stored::Delete);
        let (told, visible) = match self.told() {
            // Only a reader of an image that the removal ended needs to learn that it ended.
            Told::Delete if removal && self.hidden && self.alone && ended.readable => (Told::ErasedRemoval, true),
            Told::ErasedRemoval if removal && self.hidden && self.alone && ended.readable => (Told::ErasedRemoval, true),
            Told::Delete if removal && !self.hidden && ended.masked => (Told::ErasedRemoval, ended.readable || marker),
            Told::Delete if removal && !self.hidden => (Told::Delete, visible || ended.readable),
            told => (told, visible),
        };
        let erased = matches!(told, Told::ErasedImage | Told::ErasedRemoval);
        let put = matches!(told, Told::Put);
        let admitted = visible && !taken && !erased;
        Telling {
            told,
            visible,
            // An erase hides the image that a write left, and the write ended the images before it. Only here can their reader be
            // told: the erase names the labels of its own images alone, and a merge at a later floor drops the older ones. The
            // images alone say that the reader may be told, so a selection that takes none of them hears nothing.
            shows_ended: (put || matches!(told, Told::Delete)) && !(removal && self.hidden),
            admitted,
            origin: if put { self.commit.origin(ended.masked) } else { PutOrigin::Unstated },
            // What the page says must not distinguish hidden history from absence, so a version whose image is gone is told as a
            // plain change to a reader of some rows, and as no transition.
            can_transit: admitted && !matches!(told, Told::Erase) && self.commit.discloses && !ended.masked && self.commit.is_settled(),
            ends_row: visible && !whole && (erased || (put && ended.masked)),
        }
    }
}

/// The erases of one row, by the versions at which they apply.
#[derive(Clone, Copy)]
pub(crate) struct RowErases {
    /// The newest one anywhere on the line, also after the page.
    pub(crate) newest: Option<u64>,
    /// The newest one that the page reaches.
    pub(crate) reached: Option<u64>,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures is_later(out, stood, at)))]
fn later(stood: Option<u64>, at: u64) -> Option<u64> {
    match stood { Some(stood) if at < stood => Some(stood), _ => Some(at) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RowErases {
    /// With one more erase at `at`, for a page that reads up to `through`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        is_later(out.newest, self.newest, at),
        if at <= through { is_later(out.reached, self.reached, at) } else { out.reached == self.reached },
    ))]
    pub(super) fn with(self, at: u64, through: u64) -> Self {
        Self { newest: later(self.newest, at), reached: if at <= through { later(self.reached, at) } else { self.reached } }
    }
}

/// An erase that the ledger records for the row.
#[derive(Clone, Copy)]
pub(crate) struct LedgerErase {
    /// The row can hold images that the erase left, so they are put again.
    pub(crate) repair: bool,
    /// The history holds an erase of the row at the same version, and the page tells of that one.
    pub(crate) stored: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LedgerErase {
    /// Whether the page tells of the erase by its ledger entry.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out || self.stored,
        out && self.stored ==> self.repair,
        self.repair ==> out,
    ))]
    pub(super) fn is_told(self) -> bool { self.repair || !self.stored }

    /// Whether the images that the row still holds go after it. Its reader has to be one who is told of the erase.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> self.repair && visible))]
    pub(super) fn puts_again(self, visible: bool) -> bool { self.repair && visible }
}

/// Whether a time lies in the window of a page, for a version that records no position. A page that resumes inside a commit
/// takes the time of its cursor in.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> at <= through && (after < at || (resumes && after == at)),
))]
pub(super) fn within_time(at: i64, after: i64, through: i64, resumes: bool) -> bool {
    (after < at || (resumes && after == at)) && at <= through
}

#[cfg(test)]
mod tests {
    use super::*;

    const SETTLED: RowCommit = RowCommit { at: 7, newest_erase: None, discloses: true };

    fn told(version: RowVersion, ended: Ended) -> (&'static str, bool, bool, bool) {
        let telling = version.telling(ended, false, false, false);
        let told = match telling.told {
            Told::Put => "put", Told::Delete => "delete", Told::Erase => "erase",
            Told::ErasedImage => "erased image", Told::ErasedRemoval => "erased removal",
        };
        (told, telling.visible, telling.shows_ended, telling.ends_row)
    }

    #[test]
    fn a_removal_tells_an_erasure_only_to_a_reader_who_can_hear_of_it() {
        let removal = |hidden, alone, discloses| RowVersion { stored: Stored::Delete, hidden, alone, commit: RowCommit { discloses, ..SETTLED } };
        let (read, unread) = (Ended { readable: true, masked: false }, Ended { readable: false, masked: false });
        assert_eq!(told(removal(false, false, false), read), ("delete", true, true, false));
        assert_eq!(told(removal(false, false, false), unread), ("delete", false, true, false));
        assert_eq!(told(removal(true, true, false), read), ("erased removal", true, false, true));
        assert_eq!(told(removal(true, true, false), unread), ("delete", false, false, false));
        assert_eq!(told(removal(true, false, false), read), ("delete", false, false, false));
        assert_eq!(told(removal(false, false, true), Ended { readable: true, masked: true }), ("erased removal", true, false, true));
    }

    #[test]
    fn a_hidden_write_shows_the_images_that_it_ended_to_a_reader_of_some_rows() {
        let write = |stored, hidden, discloses| RowVersion { stored, hidden, alone: false, commit: RowCommit { discloses, ..SETTLED } };
        let read = Ended { readable: true, masked: false };
        for version in [write(Stored::Put, true, false), write(Stored::Redacted, false, false)] {
            assert!(version.asks_ended());
            assert_eq!(told(version, read), ("delete", false, true, false));
        }
        for version in [write(Stored::Put, true, true), write(Stored::Redacted, false, true)] {
            assert!(!version.asks_ended());
            assert_eq!(told(version, read), ("erased image", false, false, false));
        }
    }

    #[test]
    fn an_erase_after_the_page_is_the_newest_and_not_reached() {
        let erases = RowErases { newest: None, reached: None }.with(9, 8).with(4, 8).with(6, 8).with(5, 8);
        assert_eq!((erases.newest, erases.reached), (Some(9), Some(6)));
    }
}
