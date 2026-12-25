//! Which versions of one `places` entry a filtered fork takes. The Verus area is `settled_values`.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The versions seen of one `places` entry.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct PlaceVersions {
    /// The oldest put that the fork selected at the place.
    pub(super) selected_from: Option<Timestamp>,
    /// The oldest version that names a selected row.
    pub(super) named: Option<Timestamp>,
    /// The oldest version, at or after the first selected put, that names another row.
    pub(super) standing: Option<Timestamp>,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn older(seen: Option<Timestamp>, at: Timestamp) -> Option<Timestamp> {
    match seen { Some(oldest) if oldest.0 <= at.0 => Some(oldest), _ => Some(at) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures Some(out) == older(seen, at)))]
fn oldest(seen: Option<Timestamp>, at: Timestamp) -> Timestamp {
    match seen {
        Some(oldest) => if oldest.0 <= at.0 { oldest } else { at },
        None => at,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PlaceVersions {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.selected_from == selected_from, !out.selects()))]
    pub(super) fn unseen(selected_from: Option<Timestamp>) -> Self { Self { selected_from, named: None, standing: None } }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).selected_from == old(self).selected_from,
        names_selected ==> final(self).named == older(old(self).named, at) && final(self).standing == old(self).standing,
        !names_selected ==> final(self).named == old(self).named && final(self).standing
            == if old(self).selected_from matches Some(from) && from.0 <= at.0 { older(old(self).standing, at) }
                else { old(self).standing },
    ))]
    pub(super) fn see(&mut self, at: Timestamp, names_selected: bool) {
        let stands = match self.selected_from { Some(from) => from.0 <= at.0, None => false };
        if names_selected {
            self.named = Some(oldest(self.named, at));
        } else if stands {
            self.standing = Some(oldest(self.standing, at));
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.selects()))]
    pub(super) fn is_selected(&self) -> bool { self.named.is_some() || self.standing.is_some() }

    /// Whether the fork takes the version at `at`: each one that names a selected row, and before the first of those the oldest
    /// that stands for a selected put. Every put wrote a version of its place's entry, and a cleanup keeps the newest one at
    /// each cut that can still be read. So the place is found at every such cut from its first selected put on. No other
    /// version is taken, because it would tell when a row was written that the filter excludes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (names_selected
        || self.standing == Some(at) && (self.named matches Some(named) ==> at.0 < named.0))))]
    pub(super) fn takes(&self, at: Timestamp, names_selected: bool) -> bool {
        if names_selected { return true; }
        let stands = match self.standing { Some(standing) => standing.0 == at.0, None => false };
        stands && match self.named { Some(named) => at.0 < named.0, None => true }
    }
}

#[cfg(verus_keep_ghost)]
verus! {
impl PlaceVersions {
    pub(super) open spec fn selects(self) -> bool { self.named is Some || self.standing is Some }
}
}
