//! Which commands of a feed or a watch session are formed, before anything of the database is read. Verus area
//! `feed_admission`.
//!
//! The feed that a command arrives on limits what it may register. What the feed cannot serve is refused, and never
//! registered as something less.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an interest follows.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum InterestKind {
    /// The command names no target, or one that this server does not know.
    Unnamed,
    Rows,
    LatestRows,
    KeyedRows,
    /// An answer that the reader holds and that a witness judges.
    Answer,
}

/// The feed that a registration arrives on.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct FeedForm {
    /// It follows the cells of one owner.
    pub(crate) of_owner: bool,
    /// Its reader said that it holds nothing yet.
    pub(crate) holds_nothing: bool,
    /// It splits a commit into events.
    pub(crate) positioned: bool,
}

/// Whether the feed can serve the interest. `live` says that the feed has an interest of the same id.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!live && !(kind is Unnamed)
        && ((form.of_owner || form.holds_nothing) ==> (kind is Rows || kind is LatestRows))
        && ((kind is LatestRows || kind is KeyedRows) ==> form.positioned)),
))]
pub(crate) fn registers(form: FeedForm, kind: InterestKind, live: bool) -> bool {
    !live && match kind {
        InterestKind::Unnamed => false,
        InterestKind::Rows => true,
        InterestKind::LatestRows => form.positioned,
        InterestKind::KeyedRows => form.positioned && !form.of_owner && !form.holds_nothing,
        InterestKind::Answer => !form.of_owner && !form.holds_nothing,
    }
}

/// Whether a command about the authority of a handle is formed: a renewal names one that the feed holds, and a registration
/// one that it does not hold, so no command replaces an authority unseen.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held == renews)))]
pub(crate) fn names_authority(held: bool, renews: bool) -> bool { held == renews }

/// Whether a subscription to one database is formed. `id` and `cursor` are sizes, and `cut_is_its_own` says that the starting
/// cut names the same database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (id == 16 && cut_is_its_own && cursor <= most_cursor),
))]
pub(crate) fn subscribes(id: usize, cut_is_its_own: bool, cursor: usize, most_cursor: usize) -> bool {
    id == 16 && cut_is_its_own && cursor <= most_cursor
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_feed_of_an_owner_serves_no_lane_and_no_answer() {
        let form = FeedForm { of_owner: true, holds_nothing: false, positioned: true };
        assert!(registers(form, InterestKind::Rows, false));
        for kind in [InterestKind::Unnamed, InterestKind::KeyedRows, InterestKind::Answer] {
            assert!(!registers(form, kind, false), "{kind:?}");
        }
    }
}
