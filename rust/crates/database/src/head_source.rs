//! Where a handle's reads take their head from. Verus area `read_selection`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::{Followed, UnopenedHead};
use rtdb_storage_encoding::coord::Version;

pub(super) struct Viewed<U> {
    pub(super) version: Version,
    pub(super) head: U,
}

/// Where a [`crate::DatabaseHandle`]'s reads take their head from. Each admits through the same floor in force and family
/// masks ([`rtdb_adapter_feeds::read::ReadAdmission`], `CutView` CV1 and CV5); they differ only in whether, and how, the head advances.
pub(crate) enum Source<F = Followed, U = UnopenedHead> {
    /// The handle's own seat: the writer's confirmed head, or a read-only seat's replayed head.
    Seat,
    /// A replica task folds the database's log as it grows, for a pool member's repeated bounded reads.
    Followed(F),
    /// A cut view: the head a read-only seat captured once at the head-register version it was opened at. It never
    /// advances and no task follows the log for it (`CutView` CV2).
    Viewed(Viewed<U>),
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<F, U> Source<F, U> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *self {
        Source::Viewed(viewed) => out == Some(viewed.version),
        Source::Seat | Source::Followed(_) => out is None,
    }))]
    pub(crate) fn replayed_version(&self) -> Option<Version> {
        match self {
            Self::Viewed(viewed) => Some(viewed.version),
            Self::Seat | Self::Followed(_) => None,
        }
    }

    /// Whether the handle reads its own seat: neither a followed replica nor a cut view, whose heads may lag the writer's.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self is Seat)))]
    pub(crate) fn is_seat(&self) -> bool { matches!(self, Self::Seat) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self is Followed)))]
    pub(crate) fn follows(&self) -> bool { matches!(self, Self::Followed(_)) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *self {
        Source::Followed(followed) => out == Some(&followed),
        Source::Seat | Source::Viewed(_) => out is None,
    }))]
    pub(crate) fn followed(&self) -> Option<&F> {
        match self {
            Self::Followed(followed) => Some(followed),
            Self::Seat | Self::Viewed(_) => None,
        }
    }
}
