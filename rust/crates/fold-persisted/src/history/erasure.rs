//! The legal deadline of each erase whose deadline has not yet passed.

use rtdb_history::erasure_time::LEGAL_ERASURE_BOUND;
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_value::coord::EraseBy};
use rtdb_typed::index::section::SectionKey;
use rtdb_value::{error::Anomaly, id::TableRef};

use rtdb_value::coord::TimedCut as Cut;

use crate::{history::DbHead, meta::Map};

/// The kept counts of some logical places, keyed as a head holds them: projection section, place, admission time.
pub type KeptCarries = std::collections::BTreeMap<(SectionKey, Vec<u8>, Timestamp), u64>;

/// The most open erases the fold keeps apart; past it, a new erase lowers the newest one's deadline instead, which is
/// earlier for every erase it then stands for.
const OPEN_ERASURES: usize = 1024;

/// The legal deadline of each erase the fold has recorded and whose deadline the head has not passed.
#[derive(Clone, Debug, Default)]
pub(crate) struct Erasure {
    /// By the erase's position.
    pub(crate) deadlines: Map<u64, Timestamp>,
    /// The newest erase dropped from `deadlines` once the head passed its deadline.
    pub(crate) closed_through: Option<u64>,
    /// Highest ancestor erase ledger position acknowledged on this database's fold, by ancestor database id.
    pub(crate) applied_lineage_erases: Map<[u8; 16], u64>,
    /// The signed summary residue, indexed by projection, logical place and admission time.
    pub(crate) kept_counts: Map<(SectionKey, Vec<u8>, Timestamp), u64>,
}

impl DbHead {
    /// The record's removal and its payload-free summary take effect at one cut.
    pub fn keep_total_count(&self, table: &TableRef, place: &[u8], projection: [u8; 32], count: u64) -> Result<Self> {
        let definition = self.table(table).ok_or_else(|| Anomaly::from_code(
            rtdb_fold_core::errors::CORRUPT_SECTION, "A kept count names no table generation",
        ))?;
        let section = SectionKey { table: table.clone(), identity: projection, generation: definition.generation };
        let key = (section, place.to_vec(), self.head().system_time);
        let mut next = self.clone();
        let kept = &mut next.index_mut().erasure.kept_counts;
        let rows = kept.get(&key).copied().unwrap_or_default().checked_add(count).ok_or_else(kept_count_overflow)?;
        kept.insert(key, rows);
        Ok(next)
    }

    pub fn kept_erased_total(
        &self, section: &SectionKey, place: &[u8], through: Timestamp, valid_until: Timestamp,
    ) -> Result<rtdb_typed::total::KeptTotal> {
        let lo = (section.clone(), place.to_vec(), Timestamp::MIN);
        let hi = (section.clone(), place.to_vec(), through);
        rtdb_typed::total::kept_total(self.index.erasure.kept_counts.range(lo..=hi).map(|((_, _, at), count)| (*at, *count)), valid_until)
    }

    /// The count that transferred to the carry at this commit's exact system time.
    pub fn kept_count_at(&self, section: &SectionKey, place: &[u8], time: Timestamp) -> Option<u64> {
        self.index.erasure.kept_counts.get(&(section.clone(), place.to_vec(), time)).copied()
    }

    /// The kept counts at the logical places `keep` holds, as this head's root and tail hold them now (SHARD-v2 ix-guard,
    /// R28, SHARD-v1 V8): what a handoff of those places carries, whether the erase that counted them lies in the log tail
    /// or was trimmed below the giver's root. A logical place is named under its table, whose placement locates it.
    pub fn moved_carries(&self, keep: impl Fn(&TableRef, &[u8]) -> bool) -> KeptCarries {
        self.index.erasure.kept_counts.iter()
            .filter(|((section, place, _), _)| keep(&section.table, place))
            .map(|(key, rows)| (key.clone(), *rows)).collect()
    }

    /// This head with the kept counts at the places `keep` holds made exactly `carries`, the giver's: the receiver's state for
    /// the moved places equals the giver's. Idempotent: a handoff repeated changes nothing.
    pub fn with_handed_carries(&self, keep: impl Fn(&TableRef, &[u8]) -> bool, carries: &KeptCarries) -> Result<Self> {
        if self.moved_carries(&keep) == *carries {
            return Ok(self.clone());
        }
        let mut next = self.clone();
        let kept = &mut next.index_mut().erasure.kept_counts;
        let stale: Vec<_> = kept.iter().filter(|((section, place, _), _)| keep(&section.table, place)).map(|(key, _)| key.clone()).collect();
        for key in stale {
            kept.remove(&key);
        }
        for (key, rows) in carries {
            if keep(&key.0.table, &key.1) && *rows != 0 {
                kept.insert(key.clone(), *rows);
            }
        }
        Ok(next)
    }

    pub fn kept_erased_places<'a>(&'a self, section: &'a SectionKey, through: Timestamp) -> impl Iterator<Item = &'a [u8]> {
        let lo = (section.clone(), Vec::new(), Timestamp::MIN);
        self.index.erasure.kept_counts.range(lo..)
            .take_while(move |((key, _, _), _)| key == section)
            .filter_map(move |((_, place, time), _)| (*time <= through).then_some(place.as_slice()))
    }

    /// Records an erase committed at the head: its deadline is the head's system time plus [`LEGAL_ERASURE_BOUND`].
    /// Erases whose deadline the head has passed are dropped first, oldest first.
    pub fn record_erase(&self) -> Result<Self> {
        let mut next = self.clone();
        next.index_mut().erasure.record(self.index.cut);
        Ok(next)
    }

    /// Monotonically records ancestor erase ledger positions that have taken effect on this
    /// fold's head and logical census.
    pub fn record_lineage_masks(&self, erases: &[([u8; 16], u64)]) -> Self {
        let mut next = self.clone();
        let index = next.index_mut();
        index.erasure.record_lineage_masks(erases);
        index.text_epochs = super::TextEpochs::default();
        next
    }
}

fn kept_count_overflow() -> Anomaly {
    Anomaly::from_code(rtdb_fold_core::errors::CORRUPT_SECTION, "A kept count exceeds its section's count domain")
}

impl Erasure {
    /// Records each ancestor's erase ledger position as applied, never lowering one already recorded.
    pub(crate) fn record_lineage_masks(&mut self, erases: &[([u8; 16], u64)]) {
        for &(database, position) in erases {
            self.applied_lineage_erases = self.applied_lineage_erases.clone().update_with(database, position, std::cmp::max);
        }
    }

    fn record(&mut self, head: Cut) {
        let (position, now) = (head.basis.position(), head.system_time);
        if self.deadlines.contains_key(&position) { return; }
        while let Some((oldest, deadline)) = self.deadlines.get_min().map(|(at, deadline)| (*at, *deadline)) {
            if deadline >= now { break; }
            self.deadlines.remove(&oldest);
            self.closed_through = Some(self.closed_through.map_or(oldest, |closed| closed.max(oldest)));
        }
        let deadline = rtdb_history::erasure_time::legal_erase_by(now);
        if self.deadlines.len() >= OPEN_ERASURES && let Some(newest) = self.deadlines.get_max().map(|(at, _)| *at) {
            self.deadlines = self.deadlines.clone().update_with(newest, deadline, std::cmp::min);
        } else {
            self.deadlines.insert(position, deadline);
        }
    }

    /// The legal deadline of the erase at `position`, δ_e itself.
    pub fn erase_by(&self, position: u64) -> EraseBy {
        if self.closed_through.is_some_and(|closed| position <= closed) { return EraseBy::Passed; }
        match self.deadlines.range(..=position).next_back() {
            Some((_, deadline)) => EraseBy::Due(*deadline),
            None => EraseBy::Unknown,
        }
    }

    /// Each erase this database folded above `position`, by position, with its admission time: its deadline less
    /// [`LEGAL_ERASURE_BOUND`]. Where one above it has closed, the closed position at the earliest time there is.
    pub fn erases_above(&self, position: u64) -> Vec<(u64, Timestamp)> {
        if let Some(closed) = self.closed_through.filter(|closed| *closed > position) { return vec![(closed, Timestamp::MIN)]; }
        let bound = i64::try_from(LEGAL_ERASURE_BOUND.as_micros()).unwrap_or(i64::MAX);
        self.deadlines.range(position..).filter(|(at, _)| **at > position)
            .map(|(at, deadline)| (*at, Timestamp(deadline.0.saturating_sub(bound)))).collect()
    }

    /// The earliest legal deadline of the open erases before `position`, which caps the deadline of the rotation cut
    /// there.
    pub fn earliest_erase_by(&self, position: u64) -> Option<Timestamp> {
        self.deadlines.range(..position).map(|(_, deadline)| *deadline).min()
    }

    pub fn applied_erase_mask(&self, ancestor: [u8; 16]) -> Option<u64> {
        self.applied_lineage_erases.get(&ancestor).copied()
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::coord::Cut as Basis;

    use super::*;
    use rtdb_value::coord::TimedCut as Cut;

    const INC: [u8; 16] = [3; 16];

    fn erase(meta: &DbHead, position: u64, micros: i64) -> DbHead {
        meta.advance(Cut { basis: Basis::new(INC, position), system_time: Timestamp(micros) }).unwrap().record_erase().unwrap()
    }

    #[test]
    fn a_kept_count_snapshot_holds_the_admission_time_and_only_its_place_and_projection() {
        use rtdb_value::schema::Schema;
        let key = SectionKey { table: TableRef::new("app", "rows"), generation: 1, identity: [7; 32] };
        let mut meta = erase(&DbHead::genesis(INC), 5, 100);
        meta.index_mut().erasure.kept_counts.insert((key.clone(), b"home".to_vec(), Timestamp(100)), 2);
        let snapshot = meta.erasure().encode().unwrap();
        let restored = Erasure::try_decode(&snapshot).unwrap();
        meta.index_mut().erasure = restored;
        for (place, through, until, count) in [
            (b"home".as_slice(), 100, i64::MAX, 2),
            (b"home".as_slice(), 99, i64::MAX, 0),
            (b"home".as_slice(), 100, 100, 0),
            (b"away".as_slice(), 100, i64::MAX, 0),
        ] {
            assert_eq!(meta.kept_erased_total(&key, place, Timestamp(through), Timestamp(until)).unwrap().count, count);
        }
    }

    #[test]
    fn an_erase_is_due_its_system_time_plus_the_bound_until_the_head_passes_it() {
        let bound = i64::try_from(LEGAL_ERASURE_BOUND.as_micros()).unwrap();
        let first = erase(&DbHead::genesis(INC), 5, 100);
        assert_eq!(first.erasure().erase_by(5), EraseBy::Due(Timestamp(100 + bound)));
        assert_eq!(first.erasure().erase_by(4), EraseBy::Unknown, "an erase before the fold's own history");
        assert_eq!(first.erasure().earliest_erase_by(6), Some(Timestamp(100 + bound)));
        assert_eq!(first.erasure().earliest_erase_by(5), None, "a rotation cut at the erase does not retire it");

        let second = erase(&first, 9, 100 + bound + 1);
        assert_eq!(second.erasure().erase_by(5), EraseBy::Passed);
        assert_eq!(second.erasure().erase_by(9), EraseBy::Due(Timestamp(100 + 2 * bound + 1)));
    }

    #[test]
    fn work_opened_below_an_erase_learns_its_admission_time_until_the_erase_closes() {
        let bound = i64::try_from(LEGAL_ERASURE_BOUND.as_micros()).unwrap();
        let first = erase(&DbHead::genesis(INC), 5, 100);
        assert_eq!(first.erasure().erases_above(4), vec![(5, Timestamp(100))]);
        assert_eq!(first.erasure().erases_above(5), Vec::new(), "work opened at the erase holds it");
        let second = erase(&first, 9, 100 + bound + 1);
        assert_eq!(second.erasure().erases_above(6), vec![(9, Timestamp(100 + bound + 1))]);
        assert_eq!(second.erasure().erases_above(4), vec![(5, Timestamp::MIN)], "a closed erase is past every deadline");
    }

}
