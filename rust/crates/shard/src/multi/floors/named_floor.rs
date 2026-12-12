//! An owner's durable named floor (R76): the named history holds of the database, kept in each owner's own stream.
//!
//! Home's floor mail ([`crate::Home::post_named_floors`]) hands every owner the whole set of the database's live named holds. An owner
//! other than home takes it as control entries of its own stream ([`crate::ShardWriter::take_named_floors`]): a `HistoryPin` for each
//! hold its head does not keep as home recorded it, and a `HistoryPinReleased` for each it keeps that the set no longer names. Its head
//! folds them as home's did, at the position home recorded, so the owner's own pin register is the floor:
//!
//! - **trim:** no own-log trim drops a frame above the lowest cursor an admitted named hold keeps ([`named_floor_of`],
//!   [`crate::multi::sharded::clears_named_floor`]), at a seated owner as at one home's process runs, whatever home answers or how long ago
//!   the hold was taken;
//! - **compaction and collection:** the owner's compaction horizon, its catalog's readable window and the pins its roots carry read
//!   the same register (`oldest_pin`, `live_pins`), so no job and no collection of its own database passes the hold's time;
//! - **the data's custody:** a receiver takes the set before its `Adopted` ([`crate::multi::own::own_log::stage_adoption`]), so a moved place's
//!   history is held where it now lies before the giver lets it go, and a merge gives it back to home, whose record is the floor.
//!
//! Home's own stream is not folded here: the writer's record is home's floor, folded by home's writer as it always was.

use std::collections::BTreeSet;

use rtdb_fold_persisted::{history::DbHead, sections::{HistoryPin, HistoryPinReleased}};
use rtdb_format::log_record::shard::ShardId;
use rtdb_history::history_pin::HistoryPinState;
use rtdb_value::{coord::Version, error::{Anomaly, Result}, schema::Schema, timestamp::Timestamp};
use crate::NamedFloors;

/// Whether `section` is one an owner other than home folds as its named floor.
pub(crate) fn is_floor_section(section: &rtdb_history::Section) -> bool {
    let family = section.family();
    family == <HistoryPin as Schema>::NAME || family == <HistoryPinReleased as Schema>::NAME
}

/// The control sections of `own`'s own stream its head folds at the frame's version, in the entry's order: its staging-root edits
/// (SHARD-v2 R37), its purge logs (R60 RE5(a), [`crate::ShardWriter::log_purge_completions`]), so a log whose append's outcome was
/// unknown still raises the head's purge frontier as a replay of the stream does, and, at an owner other than home, its named floor
/// (R76).
pub(crate) fn owner_control_sections(sections: &rtdb_history::Entry, own: ShardId) -> impl Iterator<Item = &rtdb_history::Section> {
    sections.sections().iter().filter(move |section| {
        crate::staging::is_staging_section(section) || (own != ShardId::HOME && is_floor_section(section)) || is_purge_section(section)
    })
}

/// Whether `section` is an owner's log of a K11 completion (R60 RE5(a)).
fn is_purge_section(section: &rtdb_history::Section) -> bool {
    section.family() == <rtdb_fold_persisted::history::PurgeLogged as Schema>::NAME
}

/// The lowest version held by this owner's durable history pins, including R90 cursor copies.
/// A time pin keeps the whole log while it holds.
pub(crate) fn named_floor_of(meta: &DbHead, witnessed_lower: Timestamp) -> Option<Version> {
    meta.live_pins(Some(witnessed_lower)).map(|(_, pin)| Version(pin.after.unwrap_or(0))).min()
}

/// `horizon`, a compaction horizon planned for an owner, held at or below every pin `meta`, the owner's own head, keeps (R76): no job
/// planned or published at the owner's catalog passes the time of a named hold the owner keeps as its durable floor, whatever horizon
/// it was handed.
pub(crate) fn owner_horizon(meta: &DbHead, horizon: Timestamp) -> Timestamp {
    meta.oldest_pin().map_or(horizon, |pin| horizon.min(pin))
}

/// Whether the owner's `held` pin is `pin`, the hold home recorded: the same time, cursor and original position.
fn same_hold(held: HistoryPinState, pin: &HistoryPin) -> bool {
    held.time.0 == pin.time && held.after == pin.after.map(|after| after.0) && held.at == pin.original_at.map(|at| at.0)
}

/// The sections that make `meta`, an owner's head as of the keeper-witnessed lower bound `lo`, keep exactly `floors`: first the release
/// of each named hold it keeps that the set does not name as it keeps it, then each hold of the set it does not keep, or keeps with an
/// earlier expiry. Empty where it keeps the set already, which makes a delivery repeated after a lost reply land nothing. A hold the
/// owner's own witness already ended is not taken: it would hold nothing.
pub(crate) fn floor_sections(meta: &DbHead, floors: &NamedFloors, lo: Option<Timestamp>) -> Result<Vec<rtdb_history::Section>> {
    let mut sections = Vec::new();
    let mut released = BTreeSet::new();
    for (name, held) in meta.pins().filter(|(_, pin)| pin.cursor_started.is_none()) {
        if !floors.floors.iter().any(|pin| pin.name == *name && same_hold(held, pin)) {
            sections.push(rtdb_value::schema::Framed::encode(&HistoryPinReleased { name: name.clone() })?.into_untyped());
            released.insert(name.clone());
        }
    }
    for pin in &floors.floors {
        let kept = meta.pin(&pin.name).filter(|_| !released.contains(&pin.name))
            .is_some_and(|held| same_hold(held, pin) && held.expires.0 >= pin.expires);
        let live = HistoryPinState { time: Timestamp(pin.time), expires: Timestamp(pin.expires), at: None, after: None, cursor_started: None }.holds(lo);
        if !kept && live {
            // An owner never takes a hold below the history it already retired (R76): the admission is refused, never a floor that holds
            // nothing.
            if meta.raised_floor().is_some_and(|raised| Timestamp(pin.time) < raised.time) {
                return Err(Anomaly::from_code(rtdb_writer::errors::CUT_RETIRED, "The owner retired the history the named hold names"));
            }
            sections.push(rtdb_value::schema::Framed::encode(pin)?.into_untyped());
        }
    }
    Ok(sections)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_history::history_pin::CursorPinWindow;

    #[test]
    fn r90_owner_cursor_floor_follows_the_copy_and_its_fixed_deadline() -> Result<()> {
        let started = Timestamp(20);
        let time = Timestamp(10);
        let expires = CursorPinWindow::starting(started, Some(time))?.expires;
        let pin = HistoryPin {
            name: "cursor".into(), time: time.0, expires: expires.0, after: Some(Version(2)),
            original_at: None, cursor_started: Some(started.0),
        };
        let empty = DbHead::genesis([1; 16]);
        let enrolled = rtdb_value::schema::Framed::encode(&pin)?.into_untyped();
        let owner = empty.fold_control(&enrolled, 4)?;
        let advanced = HistoryPin { time: 30, after: Some(Version(6)), original_at: Some(Version(4)), ..pin };
        let moved = rtdb_value::schema::Framed::encode(&advanced)?.into_untyped();
        let moved = owner.fold_control(&moved, 7)?;

        assert_eq!(named_floor_of(&empty, started), None);
        assert_eq!(named_floor_of(&owner, started), Some(Version(2)));
        assert_eq!(named_floor_of(&moved, Timestamp(expires.0 - 1)), Some(Version(6)));
        assert_eq!(named_floor_of(&moved, expires), None);
        Ok(())
    }
}
