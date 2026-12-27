//! What the erases of a row leave one commit of it to say of the images that it replaced.
//!
//! A feed reads the row under the newest head, so an erase that came after the commit, also one after the page, can hide an
//! image or have taken it whole. An erase that came before the commit has told the row's end itself, with its marker.

#![allow(unexpected_cfgs)]

use rtdb_typed_model::changes::PutOrigin;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A commit at `at` replaced the image that the newest erase of its row hides.
// lean-link: feed_told = RTDB.Read.FeedCopy.replacedHidden
pub(crate) open spec fn hidden_there(at: u64, newest_erase: Option<u64>, redacted: bool) -> bool {
    match newest_erase { Some(erase) => at < erase, None => !redacted }
}

/// No erase after the commit at `at` can have taken an image that it replaced.
// lean-link: feed_told = RTDB.Read.FeedCopy.settled
pub(crate) open spec fn settled(at: u64, newest_erase: Option<u64>) -> bool {
    match newest_erase { Some(erase) => erase < at, None => true }
}

}

/// One commit of a row on a page.
#[derive(Clone, Copy)]
pub(crate) struct RowCommit {
    pub(crate) at: u64,
    /// The newest erase of the row anywhere on the line.
    pub(crate) newest_erase: Option<u64>,
    /// The reader reads every row of the table, so it is told that an erase hides an image.
    pub(crate) discloses: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RowCommit {
    /// Whether the commit replaced the older image that an erase hides. If not, the marker of that erase ended the image
    /// and put again what the row still held. To name the row as erased here would end those slices too, and no later
    /// marker puts them again. `redacted` says that the image is stored without its content. Where no ledger entry names the
    /// erase of such an image any more, the erase is older than every open cursor.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.discloses && hidden_there(self.at, self.newest_erase, redacted)),
    ))]
    pub(super) fn replaced_hidden(self, redacted: bool) -> bool {
        self.discloses && match self.newest_erase { Some(erase) => self.at < erase, None => !redacted }
    }

    /// Whether the history still has a trace of every image that the commit replaced.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == settled(self.at, self.newest_erase),
    ))]
    pub(super) fn is_settled(self) -> bool {
        match self.newest_erase { Some(erase) => erase < self.at, None => true }
    }

    /// What a put of the commit may state. `masked` says that it replaced an image that an erase hides. An image that
    /// the reader sees proves nothing: an erase can have taken the one that replaced it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (if self.discloses && (masked || settled(self.at, self.newest_erase)) {
            PutOrigin::Written { masked }
        } else {
            PutOrigin::Unstated
        }),
    ))]
    pub(super) fn origin(self, masked: bool) -> PutOrigin {
        if self.discloses && (masked || self.is_settled()) { PutOrigin::Written { masked } } else { PutOrigin::Unstated }
    }
}
