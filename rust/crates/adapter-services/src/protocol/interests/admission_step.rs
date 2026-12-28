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
    Witness,
}

/// The feed that a registration arrives on.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct FeedForm {
    /// It follows the cells of one owner.
    pub(crate) of_owner: bool,
    /// It splits a commit into events.
    pub(crate) positioned: bool,
}

/// Whether the feed can serve the interest. `live` says that the feed has an interest of the same id.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!live && !(kind is Unnamed)
        && (form.of_owner ==> (kind is Rows || kind is LatestRows))
        && ((kind is LatestRows || kind is KeyedRows) ==> form.positioned)),
))]
pub(crate) fn registers(form: FeedForm, kind: InterestKind, live: bool) -> bool {
    !live && match kind {
        InterestKind::Unnamed => false,
        InterestKind::Rows => true,
        InterestKind::LatestRows => form.positioned,
        InterestKind::KeyedRows => form.positioned && !form.of_owner,
        InterestKind::Witness => !form.of_owner,
    }
}

/// Whether a command about the authority of a handle is formed: a renewal names one that the feed holds, and a registration
/// one that it does not hold, so no command replaces an authority unseen.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held == renews)))]
pub(crate) fn names_authority(held: bool, renews: bool) -> bool { held == renews }

/// Only a selection draws on the read envelope, including its registration framing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (kind is Rows ==> encoded <= limit),
))]
pub(crate) fn registration_fits(kind: InterestKind, encoded: usize, limit: usize) -> bool {
    !matches!(kind, InterestKind::Rows) || encoded <= limit
}

/// The feed retains four copies of the encoded entry and its 512 bytes of bookkeeping.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 4 * (encoded as int + 512) <= usize::MAX,
    out matches Some(bytes) ==> bytes as int == 4 * (encoded as int + 512),
))]
pub(crate) fn entry_charge(encoded: usize) -> Option<usize> {
    encoded.checked_add(512)?.checked_mul(4)
}

/// An event cursor has not delivered the whole commit at its position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    if partial && position > 0 { out as int + 1 == position } else { out == position },
))]
pub(crate) fn indexed_basis(position: u64, partial: bool) -> u64 {
    if partial { position.saturating_sub(1) } else { position }
}

/// The outer command and the nested cursor each carry a length delimiter.
/// Subtract each charge before the next, so even unrepresentable overhead cannot wrap.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    ({
        let overhead = id as int + subscribe_key + base + cursor_key + delimiter + delimiter;
        if overhead <= frame { out as int + overhead == frame } else { out == 0 }
    }),
))]
pub(crate) fn cursor_room(
    frame: usize, id: usize, subscribe_key: usize, base: usize, cursor_key: usize, delimiter: usize,
) -> usize {
    frame.saturating_sub(id)
        .saturating_sub(subscribe_key)
        .saturating_sub(delimiter)
        .saturating_sub(base)
        .saturating_sub(cursor_key)
        .saturating_sub(delimiter)
}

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
    fn only_a_selection_needs_room_in_the_read_envelope() {
        assert!(registration_fits(InterestKind::Rows, 8, 8));
        assert!(!registration_fits(InterestKind::Rows, 9, 8));
        for kind in [InterestKind::LatestRows, InterestKind::KeyedRows, InterestKind::Witness] {
            assert!(registration_fits(kind, 9, 8));
        }
    }

    #[test]
    fn retained_entries_cannot_wrap_to_a_smaller_charge() {
        let last = usize::MAX / 4 - 512;
        assert_eq!(entry_charge(0), Some(2048));
        assert_eq!(entry_charge(last), Some(usize::MAX - 3));
        assert_eq!(entry_charge(last + 1), None);
        assert_eq!(entry_charge(usize::MAX), None);
    }

    #[test]
    fn indexed_registration_starts_at_the_last_complete_commit() {
        assert_eq!(indexed_basis(0, true), 0);
        assert_eq!(indexed_basis(1, true), 0);
        assert_eq!(indexed_basis(u64::MAX, true), u64::MAX - 1);
        assert_eq!(indexed_basis(u64::MAX, false), u64::MAX);
    }

    #[test]
    fn both_message_lengths_and_the_full_subscribe_payload_consume_the_frame() {
        assert_eq!(cursor_room(96, 11, 1, 60, 1, 3), 17);
        assert_eq!(cursor_room(79, 11, 1, 60, 1, 3), 0);
        assert_eq!(cursor_room(78, 11, 1, 60, 1, 3), 0);
        assert_eq!(cursor_room(usize::MAX, 1, 1, usize::MAX, 1, usize::MAX), 0);
    }

    #[test]
    fn a_feed_of_an_owner_serves_no_lane_and_no_answer() {
        let form = FeedForm { of_owner: true, positioned: true };
        assert!(registers(form, InterestKind::Rows, false));
        for kind in [InterestKind::Unnamed, InterestKind::KeyedRows, InterestKind::Witness] {
            assert!(!registers(form, kind, false), "{kind:?}");
        }
    }
}
