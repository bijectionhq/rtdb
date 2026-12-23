//! The held copies that records of their own wrote ahead of the erase that keeps them.
//!
//! One preparation is open at a time, because its records follow each other in one turn of the writer. A writer that finds
//! one open at its head has the whole answer here: the log holds no closing record, so the copies go.

use rtdb_value::{coord::Version, error::{Anomaly, Result}, id::TableRef};

use crate::{meta::Map, proto::erasure_snapshot::{self as wire, held_copies::State}};
use super::{DbHead, held_copies_step::{HeldCopies, HeldCopiesStep, cut_short, step}, snapshots::{invalid, SNAPSHOT}};

/// One preparation of held copies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeldPreparation {
    /// The digest of the unit that every copy of it carries beside its own.
    pub unit: [u8; 32],
    /// The first record that wrote copies of it.
    pub first: u64,
    pub state: HeldCopies,
    /// The record that ended it.
    pub ended: Option<u64>,
}

/// By the position of each preparation's first record. Those that ended stay as long as a fork can be cut before their end.
#[derive(Clone, Debug, Default)]
pub(crate) struct HeldCopiesRegister(Map<u64, HeldPreparation>);

impl PartialEq for HeldCopiesRegister {
    fn eq(&self, other: &Self) -> bool { self.0.values().eq(other.0.values()) }
}

fn false_record() -> Anomaly { invalid("A record of held copies does not follow the ones before it") }

impl HeldCopiesRegister {
    pub(super) fn open(&self) -> Option<&HeldPreparation> {
        self.0.get_max().map(|(_, newest)| newest).filter(|newest| newest.state.is_open())
    }

    /// Folds the step that the record at `position` makes in the preparation whose copies carry `unit`.
    pub(super) fn step(&mut self, position: u64, unit: [u8; 32], next: HeldCopiesStep) -> Result<()> {
        let before = self.open().copied();
        if before.is_some_and(|open| open.unit != unit || open.first >= position) { return Err(false_record()); }
        if before.is_none() && self.0.values().any(|earlier| earlier.unit == unit || earlier.ended.is_none_or(|end| end >= position)) {
            return Err(false_record());
        }
        let state = step(before.map(|open| open.state), next).ok_or_else(false_record)?;
        let first = before.map_or(position, |open| open.first);
        self.0.insert(first, HeldPreparation { unit, first, state, ended: (!state.is_open()).then_some(position) });
        Ok(())
    }

    /// What a history that ends at `cut` holds of it. One that `cut` parts from its closing record is open there for good.
    pub(super) fn through(&self, cut: Version) -> Self {
        Self(self.0.values().filter(|preparation| preparation.first <= cut.0).map(|preparation| {
            let ended = preparation.ended.filter(|&end| end <= cut.0);
            (preparation.first, HeldPreparation { state: cut_short(preparation.state, ended.is_some()), ended, ..*preparation })
        }).collect())
    }

    /// Drops the ones that ended below the raised floor, where no fork and no read is cut any more.
    pub(super) fn compact(&mut self, floor: Version) {
        if self.0.values().any(|preparation| preparation.ended.is_some_and(|end| end < floor.0)) {
            self.0 = std::mem::take(&mut self.0).into_iter()
                .filter(|(_, preparation)| preparation.ended.is_none_or(|end| end >= floor.0)).collect();
        }
    }

    pub(super) fn entries(&self) -> Vec<wire::HeldCopies> {
        self.0.values().map(|preparation| wire::HeldCopies {
            unit: preparation.unit.to_vec(), first: preparation.first, ended: preparation.ended,
            state: Some(match preparation.state {
                HeldCopies::Writing { copies } => State::Writing(copies),
                HeldCopies::Removing { parts } => State::Removing(parts),
                HeldCopies::Finished { copies } => State::Finished(copies),
                HeldCopies::Removed => State::Removed(true),
            }),
        }).collect()
    }

    /// The register that [`Self::entries`] stored: ascending, at most the last one open, and each end past its first record.
    pub(super) fn of_entries(entries: Vec<wire::HeldCopies>) -> Result<Self> {
        let malformed = || invalid("The held copies of an erasure snapshot are not in their one form");
        let mut register = Map::new();
        let mut through = Some(0);
        for entry in entries {
            let state = match entry.state.ok_or_else(malformed)? {
                State::Writing(copies) => HeldCopies::Writing { copies },
                State::Removing(parts) => HeldCopies::Removing { parts },
                State::Finished(copies) => HeldCopies::Finished { copies },
                State::Removed(true) => HeldCopies::Removed,
                _ => return Err(malformed()),
            };
            if through.is_none_or(|through| entry.first <= through) || state.is_open() != entry.ended.is_none()
                || entry.ended.is_some_and(|end| end <= entry.first)
            {
                return Err(malformed());
            }
            through = entry.ended;
            let unit = SNAPSHOT.fixed::<32>(Some(entry.unit), "the unit of held copies")?;
            register.insert(entry.first, HeldPreparation { unit, first: entry.first, state, ended: entry.ended });
        }
        Ok(Self(register))
    }
}

impl DbHead {
    /// The preparation whose copies no closing record keeps, which this database's next writer removes before it serves.
    pub fn open_held_copies(&self) -> Option<HeldPreparation> { self.index.erasure.held_copies.open().copied() }

    /// The last position whose reader has seen all of `sys.held` that it will ever show there: below it no copy was hidden.
    pub fn held_copies_settled(&self) -> u64 {
        let head = self.head().basis.position();
        self.open_held_copies().map_or(head, |open| open.first - 1)
    }

    /// The record that showed copies which a reader at `since` was not shown, although they were stored at or below it.
    pub fn held_copies_shown_after(&self, since: Version) -> Option<Version> {
        self.index.erasure.held_copies.0.values()
            .filter(|preparation| preparation.first <= since.0 && matches!(preparation.state, HeldCopies::Finished { .. }))
            .filter_map(|preparation| preparation.ended).filter(|&end| end > since.0).map(Version).min()
    }

    /// Refuses `rtdb/held-copies-later` a read at `cut` of one of `tables` that stores held copies, where an erase that has
    /// closed since wrote some of its copies at or below `cut` and closed above it. The sources of those copies are hidden
    /// at every cut, so an answer with a part of the copies, or with none, would read as the whole hold.
    ///
    /// A preparation that is still open is no such case: its sources stand, and its copies are hidden everywhere. Other
    /// tables are read at `cut` as before.
    pub fn check_held_copies_shown(&self, cut: Version, tables: &[TableRef]) -> Result<()> {
        if !tables.iter().any(TableRef::stores_legal_holds) { return Ok(()); }
        let Some(shown) = self.held_copies_shown_after(cut) else { return Ok(()) };
        Err(Anomaly::from_code(crate::errors::HELD_COPIES_LATER, format!(
            "Position {} lies inside an erase that wrote its held copies in several records. Some of the copies stand there and others \
            do not. All of them stand from position {} on: read the held copies there or later", cut.0, shown.0))
            .with_context("readable-from", shown.0.into()))
    }

    /// This head after its record made `next` in the preparation whose copies carry the unit with digest `unit`.
    pub fn step_held_copies(&self, unit: [u8; 32], next: HeldCopiesStep) -> Result<Self> {
        let mut head = self.clone();
        let position = self.head().basis.position();
        head.index_mut().erasure.held_copies.step(position, unit, next)?;
        Ok(head)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn written(copies: u64) -> HeldCopiesStep { HeldCopiesStep::Written { copies } }
    fn removed(part: u64, more: bool) -> HeldCopiesStep { HeldCopiesStep::Removed { part, more } }

    fn folded(steps: &[(u64, u8, HeldCopiesStep)]) -> Result<HeldCopiesRegister> {
        let mut register = HeldCopiesRegister::default();
        for (at, unit, next) in steps { register.step(*at, [*unit; 32], *next)?; }
        Ok(register)
    }

    #[test]
    fn a_record_that_does_not_follow_the_ones_before_it_is_refused() {
        let finished = HeldCopiesStep::Finished { copies: 5 };
        assert!(folded(&[(4, 1, written(2)), (5, 1, written(3)), (6, 1, finished)]).unwrap().open().is_none());
        for refused in [
            &[(4, 1, finished)][..],
            &[(4, 1, written(4)), (5, 1, finished)],
            &[(4, 1, written(5)), (5, 2, finished)],
            &[(4, 1, written(5)), (5, 2, written(1))],
            &[(4, 1, written(5)), (4, 1, finished)],
            &[(4, 1, written(5)), (5, 1, removed(0, true)), (6, 1, finished)],
            &[(4, 1, written(5)), (5, 1, removed(0, true)), (6, 1, written(1))],
            &[(4, 1, written(5)), (5, 1, removed(1, false))],
            &[(4, 1, written(5)), (5, 1, removed(0, false)), (6, 1, removed(1, false))],
            &[(4, 1, written(5)), (5, 1, removed(0, false)), (6, 1, written(5))],
        ] {
            assert!(folded(refused).is_err(), "{refused:?}");
        }
    }

    #[test]
    fn a_cut_between_the_parts_holds_an_open_preparation_that_its_own_history_ends() {
        let whole = folded(&[(4, 1, written(2)), (5, 1, written(3)), (6, 1, HeldCopiesStep::Finished { copies: 5 }), (8, 2, written(1))]).unwrap();
        assert!(whole.through(Version(3)).0.is_empty());
        assert_eq!(whole.through(Version(6)).open(), None, "the closing record is in this history");
        for cut in [4, 5] {
            let mut short = whole.through(Version(cut));
            let open = *short.open().unwrap();
            assert_eq!((open.unit, open.state, open.ended), ([1; 32], HeldCopies::Removing { parts: 0 }, None));
            assert!(short.clone().step(7, [1; 32], HeldCopiesStep::Finished { copies: 5 }).is_err());
            short.step(7, [1; 32], removed(0, true)).unwrap();
            short.step(8, [1; 32], removed(1, false)).unwrap();
            assert_eq!(short.open(), None);
            let grandchild = short.through(Version(7));
            assert_eq!(grandchild.open().unwrap().state, HeldCopies::Removing { parts: 0 }, "a fork counts its own parts");
        }
    }

    #[test]
    fn the_floor_drops_what_ended_below_it_and_never_what_is_open() {
        let mut register = folded(&[(4, 1, written(2)), (6, 1, HeldCopiesStep::Finished { copies: 2 }), (8, 2, written(1))]).unwrap();
        register.compact(Version(6));
        assert_eq!(register.0.len(), 2);
        register.compact(Version(20));
        assert_eq!(register.0.len(), 1);
        assert_eq!(register.open().unwrap().unit, [2; 32]);
    }

    #[test]
    fn a_stored_register_reads_back_and_a_malformed_one_is_refused() {
        let register = folded(&[(4, 1, written(2)), (6, 1, HeldCopiesStep::Finished { copies: 2 }), (8, 2, written(1)),
            (9, 2, removed(0, false)), (10, 3, written(1)), (11, 3, removed(0, true))]).unwrap();
        assert_eq!(HeldCopiesRegister::of_entries(register.entries()).unwrap(), register);
        let entries = register.entries();
        let with = |at: usize, change: fn(&mut wire::HeldCopies)| {
            let mut entries = entries.clone();
            change(&mut entries[at]);
            HeldCopiesRegister::of_entries(entries)
        };
        assert!(with(0, |entry| entry.ended = None).is_err());
        assert!(with(1, |entry| entry.first = 6).is_err());
        assert!(with(2, |entry| entry.ended = Some(12)).is_err());
        assert!(with(0, |entry| entry.state = None).is_err());
        assert!(with(1, |entry| entry.unit.truncate(4)).is_err());
    }
}
