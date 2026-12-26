//! One immutable opening across every interest of a whole-commit reader.
//! The caller stages its projections privately and publishes only a completed prefix.
use super::{MemoryDatabase, RegisteredWitness, WitnessChanges};
use rtdb_typed::{
    changes::{
        ChangeCursor, ChangeLimits, Changes, ExpiredFeed, LastRestore, RangeCompleteness, ReceiptedChange,
        assembly::{Refused, Work},
        page::{self, InvalidPage},
        whole::WholeWindow,
    },
    interest::Selection,
};
use rtdb_value::{
    coord::{TimedCut, Version}, error::Anomaly, labels::ReaderScope, timestamp::Timestamp,
};

pub enum Source<'a> {
    Rows(Selection),
    Witness(&'a RegisteredWitness, Timestamp),
}

#[derive(Clone, Copy)]
pub enum Holding {
    PreviousRows,
    Nothing,
}

pub struct Window {
    pub database: [u8; 16],
    pub after: Version,
    pub ceiling: Version,
    pub limits: ChangeLimits,
    pub holding: Holding,
    pub work: Work,
}

pub enum Outcome<T> {
    Prefix { groups: WholeWindow<T>, work: Work },
    Restored(LastRestore),
    Expired(ExpiredFeed),
}

#[derive(Debug)]
pub enum Error<E> {
    Engine(Anomaly),
    Admission(InvalidPage),
    Budget(Refused),
    Projection(E),
    InvalidSelection,
    ConflictingRestore,
}

impl MemoryDatabase {
    /// Judge the complete native response, including events beyond a caller's projection.
    /// The caller can additionally bind a returned cut to its own writer envelope.
    pub fn admit_change_page(
        &self, database: [u8; 16], after: ChangeCursor, ceiling: u64, limits: ChangeLimits, reply: &Changes,
    ) -> Result<Option<TimedCut>, InvalidPage> {
        if database != self.id { return Err(InvalidPage::Window); }
        match reply {
            Changes::Expired(_) => Ok(None),
            Changes::Restored { cap, at, .. } => {
                if cap.0 > after.version().0 || after.version().0 >= at.0 || at.0 > self.head {
                    return Err(InvalidPage::Window);
                }
                Ok(None)
            }
            Changes::Page { through, cursor, groups, range_completeness } => {
                page::native(database, after, ceiling.min(self.head), limits, through.basis, *cursor, groups, range_completeness)?;
                Ok(Some(*through))
            }
        }
    }

    /// The per-source bound tightens only to drain a fragmented commit.
    /// A witness can read to its invalidation, even past the requested ceiling.
    /// A restore is tentative until the last reader has passed erasure and retention.
    pub fn whole_changes<'a, K, T, E>(
        &self, window: Window, scope: &ReaderScope,
        interests: impl IntoIterator<Item = (K, Option<Source<'a>>)>,
        mut admit_cut: impl FnMut(TimedCut) -> Result<(), E>,
        mut bind: impl FnMut(&K, RangeCompleteness) -> Result<(), E>,
        mut project: impl FnMut(&K, Version, ReceiptedChange) -> Result<Option<T>, E>,
    ) -> Result<Outcome<T>, Error<E>> {
        let Window { database, after, ceiling, limits, holding, mut work } = window;
        if database != self.id || after.0 > ceiling.0 || ceiling.0 > self.head {
            return Err(Error::Admission(InvalidPage::Window));
        }
        let mut groups = WholeWindow::new(ceiling.0, limits);
        let mut restored = None;
        for (key, source) in interests {
            work.charge(0, 1).map_err(Error::Budget)?;
            let source = source.ok_or(Error::InvalidSelection)?;
            let mut cursor = ChangeCursor::Commit(after);
            let mut upper = ceiling.0;
            loop {
                let (reply, bound) = match &source {
                    Source::Witness(witness, now) => {
                        match self.positioned_witness_changes(witness, cursor, limits, scope, *now).map_err(Error::Engine)? {
                            WitnessChanges::Page(page) => (page, self.head),
                            WitnessChanges::Invalidated(at) => {
                                groups.cover(at.0.min(upper));
                                work.charge(0, 1).map_err(Error::Budget)?;
                                break;
                            }
                        }
                    }
                    Source::Rows(selection) => {
                        let page = match holding {
                            Holding::PreviousRows => self.changes(cursor, Some(upper), limits, selection, scope),
                            Holding::Nothing => self.changes_holding_nothing(Version(self.head), cursor, Some(upper), limits, selection, scope),
                        }.map_err(Error::Engine)?;
                        (page, upper)
                    }
                };
                if let Some(cut) = self.admit_change_page(database, cursor, bound, limits, &reply).map_err(Error::Admission)? {
                    admit_cut(cut).map_err(Error::Projection)?;
                }
                match reply {
                    Changes::Expired(feed) => return Ok(Outcome::Expired(feed)),
                    Changes::Restored { cap, at, cap_time } => {
                        let marker = LastRestore { cap, at, cap_time };
                        if restored.is_some_and(|prior| prior != marker) { return Err(Error::ConflictingRestore); }
                        restored = Some(marker);
                        break;
                    }
                    Changes::Page { through, cursor: next, groups: page, range_completeness } => {
                        work.native_page(&page, &range_completeness, std::mem::size_of::<T>()).map_err(Error::Budget)?;
                        for range in range_completeness {
                            bind(&key, range).map_err(Error::Projection)?;
                        }
                        for group in page.into_iter().take_while(|group| group.at.0 <= upper) {
                            for entry in group.events {
                                let bytes = page::change_bytes(&entry.change);
                                if let Some(event) = project(&key, group.at, entry).map_err(Error::Projection)? {
                                    groups.push(group.at.0, event, bytes);
                                }
                            }
                        }
                        let Some(drain) = groups.page(through.basis.position(), next.ordinal().is_some(), upper) else { break };
                        cursor = next;
                        upper = drain;
                    }
                }
            }
        }
        if let Some(marker) = restored { return Ok(Outcome::Restored(marker)); }
        if groups.through().is_none() { return Err(Error::InvalidSelection); }
        Ok(Outcome::Prefix { groups, work })
    }
}
