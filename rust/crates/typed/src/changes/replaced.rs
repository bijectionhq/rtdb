//! What a put says of the images that it replaces.
//!
//! A put shows a replaced image only where its interest may see one, so an empty list of images does not say that the row
//! is new. The feed says it, or says that it does not (`RTDB.Read.FeedReplaced`).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a put comes from, and what its reader may be told of the images it replaces. Each source of a put names one.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PutOrigin {
    /// The reader does not read every row of the table, or the history does not settle what the put replaced.
    Unstated,
    /// The commit wrote the row. `masked` says that an erase hides an image that the row had before.
    Written { masked: bool },
    /// An erase put the row again. The row and its content did not change.
    Again,
}

impl PutOrigin {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> self == (PutOrigin::Written { masked: true })))]
    pub fn masked(self) -> bool { matches!(self, Self::Written { masked: true }) }
}

/// What the feed says with a put of the images that it replaces.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Replaced {
    /// The feed does not say. No conclusion holds, whatever images the put shows.
    NotStated,
    /// The put replaced no image.
    Nothing,
    /// The put shows every image that it replaced.
    Shown,
    /// An erase hides at least one of the images.
    Masked,
    /// At least one of the images had expired and is not shown, and no erase hides one.
    Expired,
    /// The interest does not select at least one of the images, and it is told of every other one.
    Unselected,
    /// An erase put the row again. The row and its content did not change.
    PutAgain,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: feed_delivery = RTDB.Read.FeedReplaced.says
pub open spec fn replacement_complete(held: usize, live: usize) -> bool {
    held > 0 && live == held
}

// lean-link: feed_delivery = RTDB.Read.FeedReplaced.says
pub open spec fn replacement_empty(held: usize) -> bool {
    held == 0
}

// lean-link: feed_delivery = RTDB.Read.FeedReplaced.says
pub open spec fn selection_expired(selected: usize, live: usize) -> bool {
    live < selected
}

// lean-link: feed_delivery = RTDB.Read.FeedReplaced.says
pub open spec fn selection_omitted(held: usize, selected: usize, live: usize) -> bool {
    live == selected && selected < held
}
}

/// `held` images were replaced and can be read. The interest selects `selected` of them, and `live` of those had not expired.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires live <= selected <= held,
    ensures
        out is NotStated <==> origin is Unstated,
        out is PutAgain <==> origin is Again,
        out is Masked <==> origin == (PutOrigin::Written { masked: true }),
        out is Nothing <==> origin == (PutOrigin::Written { masked: false }) && replacement_empty(held),
        out is Shown <==> origin == (PutOrigin::Written { masked: false }) && replacement_complete(held, live),
        out is Expired <==> origin == (PutOrigin::Written { masked: false }) && selection_expired(selected, live),
        out is Unselected <==> origin == (PutOrigin::Written { masked: false }) && selection_omitted(held, selected, live),
))]
pub fn replaced(origin: PutOrigin, held: usize, selected: usize, live: usize) -> Replaced {
    match origin {
        PutOrigin::Unstated => Replaced::NotStated,
        PutOrigin::Again => Replaced::PutAgain,
        PutOrigin::Written { masked: true } => Replaced::Masked,
        PutOrigin::Written { masked: false } => {
            if live < selected { Replaced::Expired }
            else if selected < held { Replaced::Unselected }
            else if held == 0 { Replaced::Nothing }
            else { Replaced::Shown }
        }
    }
}
