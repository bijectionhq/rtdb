//! The legal deadline of each erase whose deadline has not yet passed.

mod told;

use told::{Above, Span, is_closed_above};
use rtdb_value::coord::HOME_OWNER;
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_value::coord::EraseBy};
use rtdb_index::{projection::Projection, section::SectionKey};
use rtdb_value::{error::Anomaly, id::TableRef};

use rtdb_value::coord::{TimedCut as Cut, Version};

use crate::{history::DbHead, meta::Map};

/// The kept counts of some logical places, keyed as a head holds them: projection section, place and admission coordinate.
pub type KeptCarries = std::collections::BTreeMap<(SectionKey, Vec<u8>, (Timestamp, u64)), u64>;

pub(super) const OPEN_ERASURES: usize = 1024;

/// A compacted span retains its last position, since readers inside it can miss later erases.
/// Its minimum legal deadline cannot supply the individual in-flight bounds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Observation {
    Admitted(Timestamp),
    CompactedThrough(u64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Due {
    pub(super) deadline: Timestamp,
    pub(super) observation: Observation,
}

impl Due {
    pub(super) fn through(self, start: u64) -> u64 {
        match self.observation {
            Observation::Admitted(_) => start,
            Observation::CompactedThrough(end) => end,
        }
    }

    fn span(self, start: u64) -> Span {
        Span { start, through: self.through(start), single: matches!(self.observation, Observation::Admitted(_)) }
    }

    /// Whether the erase is still named at `now`: until its deadline passed, and for as long as work that was in flight when
    /// it committed may be answered. The deadline of an erase that was asked for long ago can lie before that work ends, or
    /// before the commit itself.
    fn open(self, now: Timestamp) -> bool {
        const INFLIGHT: i64 = rtdb_fold_core::erasure::EraseInflight::MAX.as_micros() as i64;
        self.deadline >= now
            || matches!(self.observation, Observation::Admitted(at) if at.0.saturating_add(INFLIGHT) >= now.0)
    }
}

/// The legal deadline of each erase the fold has recorded and whose deadline the head has not passed.
#[derive(Clone, Debug, Default)]
pub(crate) struct Erasure {
    /// By the erase's position.
    pub(super) deadlines: Map<u64, Due>,
    /// The newest erase dropped from `deadlines` once the head passed its deadline.
    pub(crate) closed_through: Option<u64>,
    /// Each issuer's reflected ledger prefixes and the receiving log version that took each one.
    pub(crate) applied_lineage_erases: Map<([u8; 16], u64), Version>,
    /// The signed summary residue, indexed by projection, logical place and admission time.
    pub(crate) kept_counts: Map<(SectionKey, Vec<u8>, (Timestamp, u64)), u64>,
    /// The kept-count partials this head absorbed from the owners that handed it their last cell of a place (SHARD-v2 R57 §3.1),
    /// keyed by projection section, place, origin shard, the version of the `Place` that moved them, and admission time: the
    /// key is never the origin alone, so a G to S to G to S round trip never overwrites, and a replayed handoff sets the same
    /// entries. Summed with `kept_counts` at the place, never carried apart from it.
    /// The settle-once ledger (SHARD-v2 R44): each kept event this head's partial settled, keyed by projection section,
    /// logical place and the event's identity ([`rtdb_index::kept_total::KeptEvent::id`]), with the system time it was
    /// settled at. An event it holds is never counted again at the place: not by a replay, a repeated copy or share, nor
    /// after a handoff, which carries the entries of the places it moves ([`DbHead::with_carried_settlements`]).
    pub(crate) settled_events: Map<(SectionKey, Vec<u8>, [u8; 32]), (Timestamp, u64)>,
    /// The settle-once ledger of owner corrections (SHARD-v2 R51): each owner's numeric text-erase corrections this head
    /// applied, keyed by the version of the decision (the `Xact`'s, or the erase's own) and the owner whose evidence they
    /// are, with the system time they were applied at. A correction it holds is never applied again.
    pub(crate) settled_corrections: Map<(u64, u32), Timestamp>,
    /// The held copies that records of their own wrote ahead of the erase that keeps them.
    pub(crate) held_copies: super::held_copies::HeldCopiesRegister,
}

impl Erasure {
    /// The kept counts a fork that selects `filter` takes.
    pub(super) fn counts_admitted(
        &self, filter: &rtdb_history::fork_filter::ForkFilter,
    ) -> Result<Map<(SectionKey, Vec<u8>, (Timestamp, u64)), u64>> {
        let mut taken = Map::new();
        for (key, rows) in &self.kept_counts {
            if filter.admits_summary(&key.0.table, &key.1)? { taken.insert(key.clone(), *rows); }
        }
        Ok(taken)
    }

    /// Drops the settle records below the history floor `floor` (SHARD-v2 R44, R51): compaction only below the floor.
    ///
    /// A record's settle time is the system time of the cut that applied the event or the decision, which is never below
    /// the system time of the record itself. A record whose cut lies below the floor is retired: a replay, a copy, a
    /// repeated share or a handoff can never present it again (a cut below the floor is refused
    /// `rtdb.writer/cut-retired`, never re-applied), so what the ledger holds for it can never be consulted. A record at or
    /// above the floor may still be replayed, so its entry stays: the compaction never removes an entry at or above the
    /// floor, and the ledger is bounded by the history the head retains.
    pub(crate) fn compact_settlements(&mut self, floor: Timestamp) {
        if self.settled_events.values().any(|(time, _)| *time < floor) {
            self.settled_events = std::mem::take(&mut self.settled_events).into_iter().filter(|(_, (time, _))| *time >= floor).collect();
        }
        if self.settled_corrections.values().any(|time| *time < floor) {
            self.settled_corrections = std::mem::take(&mut self.settled_corrections).into_iter().filter(|(_, time)| *time >= floor).collect();
        }
    }
}

/// The settle-once ledger entries of some logical places, keyed as a head holds them: projection section, place, event identity.
pub type SettledEvents = std::collections::BTreeMap<(SectionKey, Vec<u8>, [u8; 32]), (Timestamp, u64)>;

/// What an inherited family mask ends of one counted row, captured at the row's owner **before** the mask makes the row's image
/// unreachable (SHARD-v2 R44): the identity of the counted event and its expiry evidence, with no content. A folded total's signed
/// entry keeps no real expiry (it is `i64::MAX` there), so the owner's own pre-mask head is the only place this evidence lives; the
/// mask's record carries it ([`crate::history::lineage_mask::LineageMask::rows`]) and every shard settles it with the reflected ancestor prefix,
/// once, under the cell-owner evidence of the record's cut.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct MaskedRow {
    pub table: TableRef,
    /// The table's generation at the cut the evidence was captured at.
    pub generation: u64,
    /// The row's logical place.
    pub place: Vec<u8>,
    /// The row's cell: the ownership key the settling owner is read from at the record's cut.
    pub cell: rtdb_value::cell::Cell,
    /// The row's iid.
    pub row: [u8; 16],
    /// The visible version the mask ends: its system time, transaction version and event ordinal.
    pub version: (i64, u64, u64),
    /// The row's admitted expiry deadline in microseconds, `None` for a row that does not expire.
    pub deadline: Option<i64>,
    /// The identity of each kept-total projection section counting the row.
    pub projections: Vec<[u8; 32]>,
    /// The payload-free group of each grouped projection among `projections` (SHARD-v2 R44): what the row contributes to its
    /// group and sums, derived at its owner from the fields its table's birth declaration leaves uncovered. A count-only
    /// projection has none. Distinct projections, in their order.
    pub groups: Vec<MaskedGroup>,
}

/// The payload-free contribution of a masked row to one grouped kept-total projection (SHARD-v2 R44): its ordered place and
/// group and its exact coefficients, no other field.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct MaskedGroup {
    /// The projection section counting the row.
    pub projection: [u8; 32],
    /// Whether the projection folds the row's contribution when it expires: a row the mask finds expired transfers its
    /// contribution to the expiry residue, never to the erase's.
    pub expiry_folded: bool,
    /// The ordered place and group, and the exact signed coefficients.
    pub group: rtdb_index::kept_total::KeptGroup,
}

impl MaskedRow {
    /// The group of the grouped projection `projection`, `None` where it counts the row alone.
    pub fn group(&self, projection: &[u8; 32]) -> Option<&MaskedGroup> {
        self.groups.iter().find(|group| group.projection == *projection)
    }

    /// The counted event of this row for `projection`, ended by the record at `ended_at` of `database`, owned by `owner`.
    pub fn event(&self, database: [u8; 16], ended_at: u64, owner: u32, projection: [u8; 32]) -> rtdb_index::kept_total::KeptEvent {
        rtdb_index::kept_total::KeptEvent {
            database, ended_at, owner, table: self.table.clone(), generation: self.generation, projection,
            place: self.place.clone(),
            version: rtdb_index::projection::VersionId {
                iid: self.row, system_from: self.version.0, version: self.version.1, ordinal: self.version.2,
            },
            deadline: self.deadline,
        }
    }
}

impl DbHead {
    /// Settles the expiry part of a payload-free inherited mask at the owner of the source cell.
    /// `erased_at` is the original admission time of the ancestor erase that reached this version.
    /// The caller already authenticated `row` as the evidence of the reflected `ending` record. The settlement is admitted at
    /// `applying`, the global coordinate the mask applies at, never at this owner's data head, which an idle owner leaves
    /// below it (SHARD-v2 V11, R70).
    pub fn settle_inherited_expiry(
        &self, shard: u32, ending: u64, erased_at: Timestamp, row: &MaskedRow, applying: Cut,
        floor: Timestamp,
    ) -> Result<Self> {
        if row.deadline.is_none_or(|deadline| deadline > erased_at.0)
            || self.table(&row.table).map(|definition| definition.generation) != Some(row.generation)
        {
            return Ok(self.clone());
        }
        let owner = HOME_OWNER;
        if owner != shard { return Ok(self.clone()); }

        let database = self.head().basis.database_id();
        let mut next = self.clone();
        for &projection in row.projections.iter().filter(|projection| Projection::is_expiry_folded_count(projection)) {
            let event = row.event(database, ending, owner, projection);
            next = next.settle_kept_event_at(&event, applying, floor)?;
        }
        Ok(next)
    }

    /// Applies `owner`'s numeric text-erase corrections `evidence` at this head's cut once (SHARD-v2 R51): the settle-once
    /// seam for an owner's authenticated evidence, keyed by (decision version, owner). Entries below `floor` are compacted
    /// ([`Erasure::compact_settlements`]). Evidence the ledger holds applies
    /// nothing, so a share folded again, or its copy after its `Xact`, is a no-op. The caller authenticated the evidence as
    /// `owner`'s for this decision ([`crate::sections::TextEraseCorrections::cut`] is the decision's).
    pub fn settle_owner_corrections(&self, owner: u32, evidence: crate::sections::TextEraseCorrections, floor: Timestamp) -> Result<Self> {
        let key = (evidence.cut().basis.position(), owner);
        if self.index.erasure.settled_corrections.contains_key(&key) {
            return Ok(self.clone());
        }
        let mut next = self.with_owner_text_erase_corrections(owner, evidence)?;
        let time = next.head().system_time;
        let erasure = &mut next.index_mut().erasure;
        erasure.settled_corrections.insert(key, time);
        erasure.compact_settlements(floor);
        Ok(next)
    }

    /// Whether this head applied `owner`'s corrections of the decision at `version`.
    #[cfg(test)]
    pub fn owner_corrections_settled(&self, version: u64, owner: u32) -> bool {
        self.index.erasure.settled_corrections.contains_key(&(version, owner))
    }

    /// Settles `event` into this head's partial once (SHARD-v2 R44): its kept count is added at its place, at this head's
    /// cut, and the event recorded in the settle-once ledger, keyed by (event, place). An event the ledger holds settles
    /// nothing, so applying it again is a no-op. The caller authenticated the event against the record ending it.
    pub fn settle_kept_event(&self, event: &rtdb_index::kept_total::KeptEvent, floor: Timestamp) -> Result<Self> {
        self.settle_kept_event_at(event, self.head(), floor)
    }

    /// [`Self::settle_kept_event`] admitted at `at`, the coordinate the ending applies at (SHARD-v2 V11, R70): an inherited mask
    /// applies at its global record's version and time, which an idle owner's data head can lie below. Both the kept count and
    /// the settle-once ledger entry name `at`, so a read at a cut between the data head and the mask sees neither.
    pub fn settle_kept_event_at(&self, event: &rtdb_index::kept_total::KeptEvent, at: Cut, floor: Timestamp) -> Result<Self> {
        self.settle_kept(event, at, floor, |_| self.keep_total_count_at(&event.table, &event.place, event.projection, 1, at, floor))
    }

    pub(super) fn settle_kept(
        &self, event: &rtdb_index::kept_total::KeptEvent, at: Cut, floor: Timestamp,
        admit: impl FnOnce(&SectionKey) -> Result<Self>,
    ) -> Result<Self> {
        let section = SectionKey { table: event.table.clone(), identity: event.projection, generation: event.generation };
        let key = (section, event.place.clone(), event.id());
        if self.index.erasure.settled_events.contains_key(&key) {
            return Ok(self.clone());
        }
        let mut next = admit(&key.0)?;
        let erasure = &mut next.index_mut().erasure;
        erasure.settled_events.insert(key, (at.system_time, at.basis.position()));
        erasure.compact_settlements(floor);
        Ok(next)
    }

    /// Whether this head's settle-once ledger holds `event` at its place.
    #[cfg(test)]
    pub fn kept_event_settled(&self, event: &rtdb_index::kept_total::KeptEvent) -> bool {
        self.kept_event_admitted_at(event).is_some()
    }

    pub fn kept_event_admitted_at(&self, event: &rtdb_index::kept_total::KeptEvent) -> Option<(Timestamp, u64)> {
        let section = SectionKey { table: event.table.clone(), identity: event.projection, generation: event.generation };
        self.index.erasure.settled_events.get(&(section, event.place.clone(), event.id())).copied()
    }

    /// The settle-once ledger entries at the logical places `keep` holds: what a handoff of those places carries with their
    /// partials (SHARD-v2 R44, R57 §3.1).
    pub fn moved_settlements(&self, keep: impl Fn(&TableRef, &[u8]) -> bool) -> SettledEvents {
        self.index.erasure.settled_events.iter()
            .filter(|((section, place, _), _)| keep(&section.table, place))
            .map(|(key, time)| (key.clone(), *time)).collect()
    }

    /// This head with a giver's settle-once ledger entries at the places `keep` holds joined to its own (SHARD-v2 R44): an
    /// event settled by any owner of a place is settled at it, so the join is a union, and a repeated handoff changes nothing.
    pub fn with_carried_settlements(&self, keep: impl Fn(&TableRef, &[u8]) -> bool, carried: &SettledEvents) -> Self {
        let fresh: Vec<_> = carried.iter()
            .filter(|((section, place, _), _)| keep(&section.table, place))
            .filter(|(key, _)| !self.index.erasure.settled_events.contains_key(*key))
            .collect();
        if fresh.is_empty() {
            return self.clone();
        }
        let mut next = self.clone();
        let settled = &mut next.index_mut().erasure.settled_events;
        for (key, time) in fresh {
            settled.insert(key.clone(), *time);
        }
        next
    }


    /// The record's removal and its payload-free summary take effect at one cut.
    pub fn keep_total_count(&self, table: &TableRef, place: &[u8], projection: [u8; 32], count: u64, floor: Timestamp) -> Result<Self> {
        self.keep_total_count_at(table, place, projection, count, self.head(), floor)
    }

    /// [`Self::keep_total_count`] admitted at `cut`, the coordinate the count's ending applies at (SHARD-v2 V11, R70).
    pub fn keep_total_count_at(
        &self, table: &TableRef, place: &[u8], projection: [u8; 32], count: u64, cut: Cut, floor: Timestamp,
    ) -> Result<Self> {
        let definition = self.table(table).ok_or_else(|| Anomaly::from_code(
            rtdb_index::errors::CORRUPT_SECTION, "A kept count names no table generation",
        ))?;
        let section = SectionKey { table: table.clone(), identity: projection, generation: definition.generation };
        let key = (section, place.to_vec(), (cut.system_time, cut.basis.position()));
        let mut next = self.clone();
        let kept = &mut next.index_mut().erasure.kept_counts;
        let rows = kept.get(&key).copied().unwrap_or_default().checked_add(count).ok_or_else(kept_count_overflow)?;
        if Projection::is_expiry_folded_count(&projection) {
            compact_folded_place(kept, &key.0, place, floor.min(key.2.0));
        }
        kept.insert(key, rows);
        Ok(next)
    }

    /// At a surviving cut, every older carry of an expiry-folded count is already admitted.
    /// These projections have no valid-time selector, so only their system-time history needs compaction.
    pub(crate) fn compact_expiry_carries(&self, floor: Timestamp) -> Self {
        let floor = floor.min(self.head().system_time);
        let places: std::collections::BTreeSet<_> = self.index.erasure.kept_counts.iter()
            .filter(|((section, _, at), _)| at.0 < floor && Projection::is_expiry_folded_count(&section.identity))
            .map(|((section, place, _), _)| (section.clone(), place.clone()))
            .collect();
        let mut next = self.clone();
        for (section, place) in places {
            compact_folded_place(&mut next.index_mut().erasure.kept_counts, &section, &place, floor);
        }
        if !self.index.grouped_expiry_carries.is_empty() {
            next.index_mut().grouped_expiry_carries.compact_below(floor);
        }
        next
    }




    pub fn kept_erased_total(
        &self, section: &SectionKey, place: &[u8], through: (Timestamp, u64), valid_until: Timestamp,
    ) -> Result<rtdb_index::total::KeptTotal> {
        rtdb_index::total::kept_total(self.kept_count_timeline(section, place, through), valid_until)
    }

    /// The kept counts of `place` up to `through`, in time order.
    pub fn kept_count_timeline(&self, section: &SectionKey, place: &[u8], through: (Timestamp, u64)) -> impl Iterator<Item = (Timestamp, u64)> + '_ {
        let lo = (section.clone(), place.to_vec(), (Timestamp::MIN, 0));
        let hi = (section.clone(), place.to_vec(), through);
        let mut merged: std::collections::BTreeMap<Timestamp, u64> = std::collections::BTreeMap::new();
        for ((_, _, at), count) in self.index.erasure.kept_counts.range(lo..=hi) {
            *merged.entry(at.0).or_default() += count;
        }
        merged.into_iter()
    }


    /// The count at the exact admission coordinate.
    pub fn kept_count_at(&self, section: &SectionKey, place: &[u8], at: (Timestamp, u64)) -> Option<u64> {
        self.index.erasure.kept_counts.get(&(section.clone(), place.to_vec(), at)).copied()
    }

    #[cfg(test)]
    pub fn moved_carries(&self, keep: impl Fn(&TableRef, &[u8]) -> bool) -> KeptCarries {
        self.kept_carries_as_of((Timestamp::MAX, u64::MAX), keep)
    }

    /// The kept counts at the selected logical places through the admission coordinate.
    pub fn kept_carries_as_of(&self, through: (Timestamp, u64), holds: impl Fn(&TableRef, &[u8]) -> bool) -> KeptCarries {
        self.index.erasure.kept_counts.iter()
            .filter(|((section, place, at), _)| *at <= through && holds(&section.table, place))
            .map(|(key, rows)| (key.clone(), *rows)).collect()
    }








    pub fn kept_erased_places<'a>(&'a self, section: &'a SectionKey, through: (Timestamp, u64)) -> impl Iterator<Item = &'a [u8]> {
        let lo = (section.clone(), Vec::new(), (Timestamp::MIN, 0));
        self.index.erasure.kept_counts.range(lo..)
            .take_while(move |((key, _, _), _)| key == section)
            .filter_map(move |((_, place, time), _)| (*time <= through).then_some(place.as_slice()))
    }

    /// Records an erase committed at the head with `erase_by`, the legal deadline its receipt stated: the head's system time,
    /// or the earlier one the erase was asked for at, plus the bound in force at its commit, which this ledger holds from then
    /// on. Erases whose deadline the head has passed are dropped first, oldest first.
    pub fn record_erase(&self, erase_by: Timestamp) -> Result<Self> {
        let mut next = self.clone();
        next.index_mut().erasure.record(self.index.cut, erase_by);
        Ok(next)
    }

    /// Monotonically records ancestor erase ledger positions that have taken effect on this
    /// fold's head and logical census.
    pub fn record_lineage_masks(&self, at: Version, erases: &[([u8; 16], u64)]) -> Self {
        let mut next = self.clone();
        let index = next.index_mut();
        index.decided_through.decide(at);
        index.erasure.record_lineage_masks(at, erases);
        index.text_epochs = super::TextEpochs::default();
        if !erases.is_empty() {
            index.structural_epochs.advance(at, super::StructuralMask::ERASURE_ONLY);
        }
        next
    }
}

/// Joins the own entries of an expiry-folded count of `place` below `floor` into the newest of them. `current` is the place's
/// latest replace carry (SHARD-v2 R60 P1 K2): an entry older than it is superseded and kept apart, so the fold never lifts a
/// stale entry into the head's view.
fn compact_folded_place(
    kept: &mut Map<(SectionKey, Vec<u8>, (Timestamp, u64)), u64>, section: &SectionKey, place: &[u8], floor: Timestamp,
) {
    let start = (section.clone(), place.to_vec(), (Timestamp::MIN, 0));
    let end = (section.clone(), place.to_vec(), (floor, 0));
    let mut keys = Vec::new();
    let mut total = 0u64;
    for (key, &rows) in kept.range(start..end) {
        // Keep separate contributions if their full count exceeds the supported result domain.
        let Some(sum) = total.checked_add(rows) else { return; };
        total = sum;
        keys.push(key.clone());
    }
    if keys.len() < 2 { return; }
    let Some(newest) = keys.pop() else { return; };
    for key in keys { kept.remove(&key); }
    kept.insert(newest, total);
}

fn kept_count_overflow() -> Anomaly {
    Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "A kept count exceeds its section's count domain")
}

impl Erasure {
    /// Extends each issuer's reflected prefix at the applying record's version.
    pub(crate) fn record_lineage_masks(&mut self, at: Version, erases: &[([u8; 16], u64)]) {
        for &(issuer, through) in erases {
            if Some(through) > self.applied_erase_mask(issuer) {
                self.applied_lineage_erases.insert((issuer, through), at);
            }
        }
    }

    /// Keep a baseline below the retired version and every reflection a surviving read can still cross.
    pub(crate) fn compact_reflections(&mut self, floor: Version) {
        let baseline: std::collections::BTreeMap<_, _> = self.applied_lineage_erases.iter()
            .filter(|(_, at)| **at < floor)
            .map(|((issuer, through), _)| (*issuer, *through))
            .collect();
        self.applied_lineage_erases = self.applied_lineage_erases.iter()
            .filter(|((issuer, through), at)| **at >= floor || baseline.get(issuer) == Some(through))
            .map(|(key, at)| (*key, *at))
            .collect();
    }

    fn record(&mut self, head: Cut, erase_by: Timestamp) {
        let (position, now) = (head.basis.position(), head.system_time);
        if self.last_erase().is_some_and(|last| position <= last) { return; }
        while let Some((oldest, due)) = self.deadlines.get_min().map(|(at, due)| (*at, *due)) {
            if due.open(now) { break; }
            self.deadlines.remove(&oldest);
            self.closed_through = Some(due.through(oldest));
        }
        if self.deadlines.len() >= OPEN_ERASURES && let Some(&(newest, previous)) = self.deadlines.get_max() {
            self.deadlines.insert(newest, Due {
                deadline: previous.deadline.min(erase_by),
                observation: Observation::CompactedThrough(position),
            });
        } else {
            self.deadlines.insert(position, Due { deadline: erase_by, observation: Observation::Admitted(now) });
        }
    }

    pub(crate) fn last_erase(&self) -> Option<u64> {
        self.deadlines.get_max().map(|(start, due)| due.through(*start)).or(self.closed_through)
    }

    /// The erases above `after` and through `through` that are still named: not the ones whose deadline has passed, nor those
    /// inside a compacted span.
    pub fn named_erases(&self, after: u64, through: u64) -> Vec<u64> {
        let mut named: Vec<u64> = self.deadlines.iter()
            .flat_map(|(&start, due)| [start, due.through(start)])
            .filter(|&at| after < at && at <= through).collect();
        named.dedup();
        named
    }

    /// Include the closed prefix and every live observation, even after the first closure.
    pub(crate) fn fingerprint_into(&self, digest: &mut sha2::Sha256) {
        use sha2::Digest;
        digest.update(self.closed_through.unwrap_or(0).to_be_bytes());
        for (start, due) in self.deadlines.iter() {
            digest.update(start.to_be_bytes());
            match due.observation {
                Observation::Admitted(time) => {
                    digest.update([0]);
                    digest.update(time.0.to_be_bytes());
                }
                Observation::CompactedThrough(end) => {
                    digest.update([1]);
                    digest.update(end.to_be_bytes());
                }
            }
        }
    }

    /// The legal deadline, tightened to the earliest in a compacted span.
    pub fn erase_by(&self, position: u64) -> EraseBy {
        if self.closed_through.is_some_and(|closed| position <= closed) { return EraseBy::Passed; }
        match self.deadlines.range(..=position).next_back() {
            Some((_, due)) => EraseBy::Due(due.deadline),
            None => EraseBy::Unknown,
        }
    }

    /// One predecessor can straddle the held position. Never issue a partial list of admissions.
    pub(crate) fn erases_above(&self, position: u64) -> Result<Vec<(u64, Timestamp)>> {
        let incomplete = || Anomaly::from_code(rtdb_fold_core::errors::ERASED_SINCE_BASIS,
            "The held read predates a closed or compacted erase. Re-open it");
        if is_closed_above(self.closed_through, position) { return Err(incomplete()); }
        let mut own = Vec::new();
        for (&start, &due) in self.deadlines.range(..position).next_back().into_iter().chain(self.deadlines.range(position..)) {
            match (due.span(start).above(position), due.observation) {
                (Above::Nothing, _) => {}
                (Above::One(erase), Observation::Admitted(time)) => own.push((erase, time)),
                (Above::One(_) | Above::Unnamed, _) => return Err(incomplete()),
            }
        }
        Ok(own)
    }

    /// The earliest legal deadline of the open erases before `position`, which caps the deadline of the rotation cut
    /// there.
    pub fn earliest_erase_by(&self, position: u64) -> Option<Timestamp> {
        self.deadlines.range(..position).map(|(_, due)| due.deadline).min()
    }

    pub fn applied_erase_mask(&self, issuer: [u8; 16]) -> Option<u64> {
        self.applied_lineage_erases.range((issuer, 0)..=(issuer, u64::MAX)).next_back()
            .map(|((_, through), _)| *through)
    }

    /// Whether an issuer's erase was first reflected above `position`. Exact at every position from the history floor up
    /// ([`Self::compact_reflections`]).
    pub(crate) fn reflects_lineage_erase_above(&self, position: u64) -> bool {
        self.applied_lineage_erases.values().any(|at| at.0 > position)
    }

    /// The last version whose record reflected an issuer's erase.
    pub(crate) fn last_reflection(&self) -> Option<Version> { self.applied_lineage_erases.values().max().copied() }

    /// The receiving version that first reflected the issuer's erase.
    pub(crate) fn reflected_erase_at(&self, issuer: [u8; 16], position: u64) -> Option<Version> {
        self.applied_lineage_erases.range((issuer, position)..=(issuer, u64::MAX)).next()
            .map(|(_, at)| *at)
    }
}

#[cfg(test)]
#[test]
fn a_head_names_its_open_erases_between_two_positions() {
    use rtdb_value::coord::Cut as Basis;

    let mut erasure = Erasure::default();
    for (at, time) in [(3, 10), (5, 20), (9, 30)] {
        erasure.record(Cut { basis: Basis::new([1; 16], at), system_time: Timestamp(time) }, Timestamp(15 * time));
    }
    assert_eq!(erasure.named_erases(0, u64::MAX), [3, 5, 9]);
    assert_eq!(erasure.named_erases(3, 8), [5], "an erase at the lower bound belongs to the parent");
}

#[cfg(test)]
mod tests {
    use rtdb_value::coord::Cut as Basis;

    use super::*;
    use rtdb_history::erasure_time::LEGAL_ERASURE_BOUND;
    use rtdb_value::coord::{TimedCut as Cut, Version};

    const INC: [u8; 16] = [3; 16];

    #[test]
    fn raised_floor_keeps_the_reflected_prefix_and_each_surviving_admission() {
        let issuer = [3; 16];
        let mut erasure = Erasure::default();
        for (prefix, at) in [(2, 10), (4, 12), (6, 14), (8, 16)] {
            erasure.record_lineage_masks(Version(at), &[(issuer, prefix)]);
        }
        erasure.compact_reflections(Version(14));
        assert_eq!(erasure.applied_lineage_erases.len(), 3);
        assert_eq!(erasure.reflected_erase_at(issuer, 1), Some(Version(12)));
        assert_eq!(erasure.reflected_erase_at(issuer, 5), Some(Version(14)));
        assert_eq!(erasure.reflected_erase_at(issuer, 7), Some(Version(16)));
        assert!(erasure.reflects_lineage_erase_above(15) && !erasure.reflects_lineage_erase_above(16));
        assert_eq!(erasure.last_reflection(), Some(Version(16)));
    }

    fn erase(meta: &DbHead, position: u64, micros: i64) -> DbHead { erase_bounded(meta, position, micros, LEGAL_ERASURE_BOUND) }

    fn erase_bounded(meta: &DbHead, position: u64, micros: i64, bound: std::time::Duration) -> DbHead {
        meta.advance(Cut { basis: Basis::new(INC, position), system_time: Timestamp(micros) }).unwrap()
            .record_erase(rtdb_history::erasure_time::legal_erase_by_bound(Timestamp(micros), bound).unwrap()).unwrap()
    }

    #[test]
    fn a_kept_count_snapshot_holds_the_admission_time_and_only_its_place_and_projection() {
        use rtdb_value::schema::Schema;
        let key = SectionKey { table: TableRef::new("app", "rows"), generation: 1, identity: [7; 32] };
        let mut meta = erase(&DbHead::genesis(INC), 5, 100);
        meta.index_mut().erasure.kept_counts.insert((key.clone(), b"home".to_vec(), (Timestamp(100), 0)), 2);
        let snapshot = meta.erasure().encode().unwrap();
        let restored = Erasure::try_decode(&snapshot).unwrap();
        meta.index_mut().erasure = restored;
        for (place, through, until, count) in [
            (b"home".as_slice(), 100, i64::MAX, 2),
            (b"home".as_slice(), 99, i64::MAX, 0),
            (b"home".as_slice(), 100, 100, 0),
            (b"away".as_slice(), 100, i64::MAX, 0),
        ] {
            assert_eq!(meta.kept_erased_total(&key, place, (Timestamp(through), u64::MAX), Timestamp(until)).unwrap().count, count);
        }
    }

    #[test]
    fn exact_kept_counts_exclude_later_admissions_at_the_same_time() {
        let key = SectionKey { table: TableRef::new("app", "rows"), generation: 1, identity: [7; 32] };
        let mut head = erase(&DbHead::genesis(INC), 5, 100);
        for (version, rows) in [(4, 2), (5, 3)] {
            head.index_mut().erasure.kept_counts.insert((key.clone(), b"home".to_vec(), (Timestamp(100), version)), rows);
        }
        let total = |version| head.kept_erased_total(&key, b"home", (Timestamp(100), version), Timestamp::MAX).unwrap().count;
        assert_eq!(total(4), 2);
        assert_eq!(total(5), 5);
        assert_eq!(head.kept_count_at(&key, b"home", (Timestamp(100), 5)), Some(3));
    }




    /// SHARD-v2 R60 P1 K2 (unrun): the as-of view takes only entries at or below the birth's cut C, so an absorb and a replace
    /// above C leave the partial at C as it was.
    #[test]
    fn a_cut_keeps_only_counts_admitted_through_its_coordinate() {
        let key = SectionKey { table: TableRef::new("app", "rows"), generation: 1, identity: [7; 32] };
        let first = (key.clone(), b"home".to_vec(), (Timestamp(100), 5));
        let next = (key, b"home".to_vec(), (Timestamp(100), 6));
        let mut meta = DbHead::genesis(INC);
        meta.index_mut().erasure.kept_counts.extend([(first.clone(), 2u64), (next, 7)]);
        assert_eq!(meta.kept_carries_as_of((Timestamp(100), 5), |_, _| true), KeptCarries::from([(first, 2)]));
    }

    /// SHARD-v2 R60 P1 K-b (unrun): a listing's entries of a place count only where the listing held a cell of it at u: a giver
    /// that handed the place away and is still a listing for other places keeps stale entries of it, which are excluded.
    #[test]
    fn the_holder_filter_drops_a_place_the_listing_did_not_hold_at_u() {
        let key = SectionKey { table: TableRef::new("app", "rows"), generation: 1, identity: [7; 32] };
        let at = |place: &[u8]| (key.clone(), place.to_vec(), (Timestamp(100), 1));
        let mut giver = erase(&DbHead::genesis(INC), 5, 100);
        giver.index_mut().erasure.kept_counts.insert(at(b"kept"), 2);
        giver.index_mut().erasure.kept_counts.insert(at(b"handed"), 3);
        let holds = |_: &TableRef, place: &[u8]| place == b"kept";
        assert_eq!(giver.kept_carries_as_of((Timestamp::MAX, u64::MAX), holds), KeptCarries::from([(at(b"kept"), 2)]));
        assert_eq!(giver.kept_carries_as_of((Timestamp::MAX, u64::MAX), |_, _| true).len(), 2, "without the filter both count");
    }





    #[test]
    fn expiry_folded_counts_compact_only_below_the_retained_floor() {
        use rtdb_typed::model::{IndexDef, IndexKind, OnExpire, TableDef, TableName};
        use rtdb_value::schema::Schema;

        let section = |on_expire, keeps_erased| {
            let def = TableDef {
                table: TableName::new("app", "events").unwrap(), columns: Vec::new(), valid_mode: false.into(),
                place_by: None, domain: None, expires: true,
                indexes: vec![IndexDef { name: "events".into(), kind: IndexKind::Total {
                    group_by: Vec::new(), sums: Vec::new(), overflow: Default::default(), keeps_erased, on_expire, bound: None,
                } }],
            };
            rtdb_typed::index_projection::section_key(&def, "events", 1).unwrap()
        };
        let folded = section(OnExpire::Fold, false);
        let folded_kept = section(OnExpire::Fold, true);
        let ordinary = section(OnExpire::Drop, true);
        let mut meta = erase(&DbHead::genesis(INC), 5, 50);
        for section in [&folded, &folded_kept, &ordinary] {
            for place in [b"home".as_slice(), b"away".as_slice()] {
                for (time, rows) in [(10, 1), (20, 2), (30, 4), (40, 8)] {
                    meta.index_mut().erasure.kept_counts.insert((section.clone(), place.to_vec(), (Timestamp(time), 0)), rows);
                }
            }
        }
        let floor = Timestamp(30);
        let compact = meta.compact_expiry_carries(floor);
        let image = compact.erasure().encode().unwrap();
        let mut restored = compact.clone();
        restored.index_mut().erasure = Erasure::try_decode(&image).unwrap();
        assert_eq!(restored.compact_expiry_carries(floor).erasure().encode().unwrap(), image);
        assert_eq!(restored.moved_carries(|_, _| true).len(), 20);
        for section in [&folded, &folded_kept] {
            for place in [b"home".as_slice(), b"away".as_slice()] {
                assert_eq!(restored.kept_count_at(section, place, (Timestamp(10), 0)), None);
                assert_eq!(restored.kept_count_at(section, place, (Timestamp(20), 0)), Some(3));
                assert_eq!(restored.kept_count_at(section, place, (floor, 0)), Some(4));
                assert_eq!(restored.kept_count_at(section, place, (Timestamp(40), 0)), Some(8));
                for through in [floor, Timestamp(39), Timestamp(40), Timestamp(50)] {
                    let old = meta.kept_erased_total(section, place, (through, u64::MAX), Timestamp::MAX).unwrap().count;
                    assert_eq!(restored.kept_erased_total(section, place, (through, u64::MAX), Timestamp::MAX).unwrap().count, old);
                }
            }
        }
        assert_eq!(restored.kept_erased_total(&ordinary, b"home", (floor, u64::MAX), Timestamp(20)).unwrap().count, 1);
    }

    #[test]
    fn an_inherited_expiry_carry_uses_the_original_erase_time_and_the_home_ordinal() {
        use rtdb_format::log_record::scope::{PlaceRange};
        use rtdb_index::projection::{Kind, Ordered};
        use rtdb_value::cell::Cell;

        let table = TableRef::new("app", "events");
        let projection = |kind| Projection {
            kind: Kind::Ordered(kind), filters: vec![], partitions: vec![], sums: vec![], typed_recipe: None,
        }.identity();
        let folded = projection(Ordered::ExpiryFoldedTotal { group_by: vec![], keeps_erased: true });
        let drops_expiry = projection(Ordered::KeptTotal { group_by: vec![] });
        let cell = 1u64 << 32;
        let meta = erase(&DbHead::genesis(INC), 5, 120)
            .define(table.clone(), crate::meta::BranchTable::default(), Timestamp::MIN).unwrap();
        let generation = meta.table(&table).unwrap().generation;
        let mut iid = [7; 16];
        iid[..8].copy_from_slice(&cell.to_be_bytes());
        let row = MaskedRow {
            table: table.clone(), generation, place: b"one".to_vec(), cell: Cell::At(cell), row: iid,
            version: (80, 3, 2), deadline: Some(100), projections: vec![folded, drops_expiry], groups: Vec::new(),
        };
        let count = |head: &DbHead, identity| head.kept_erased_total(
            &SectionKey { table: table.clone(), generation, identity }, &row.place, (Timestamp::MAX, u64::MAX), Timestamp::MAX,
        ).unwrap().count;
        // SHARD-v2 R70: the mask applies at its global record (version 7, time 130), above this idle owner's data head (6, 120).
        let applying = Cut { basis: Basis::new(INC, 7), system_time: Timestamp(130) };
        let early = meta.settle_inherited_expiry(HOME_OWNER, 7, Timestamp(99), &row, applying, Timestamp::MIN).unwrap();
        assert_eq!(count(&early, folded), 0);
        let foreign = meta.settle_inherited_expiry(1, 7, Timestamp(100), &row, applying, Timestamp::MIN).unwrap();
        assert_eq!(count(&foreign, folded), 0);
        let settled = meta.settle_inherited_expiry(HOME_OWNER, 7, Timestamp(100), &row, applying, Timestamp::MIN).unwrap();
        assert_eq!(count(&settled, folded), 1);
        assert_eq!(count(&settled, drops_expiry), 0);
        let replayed = settled.settle_inherited_expiry(HOME_OWNER, 7, Timestamp(100), &row, applying, Timestamp::MIN).unwrap();
        assert_eq!(count(&replayed, folded), 1);
        let section = SectionKey { table: table.clone(), generation, identity: folded };
        let at = |head: &DbHead, through: (Timestamp, u64)| head.kept_erased_total(&section, &row.place, through, Timestamp::MAX).unwrap().count;
        assert_eq!(at(&settled, (Timestamp(120), 6)), 0, "a read at the owner's data head, below the mask, sees no settlement");
        assert_eq!(at(&settled, (Timestamp(130), 7)), 1, "a read at the mask's applying coordinate sees it");
        assert_eq!(settled.kept_event_admitted_at(&row.event(INC, 7, HOME_OWNER, folded)), Some((Timestamp(130), 7)),
            "the settle-once ledger names the applying coordinate, not the data head's");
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

    /// SHARD-v2 §5.1 K11: an erase's deadline is the bound in force at its commit; a later erase under another bound never
    /// moves it, and its admission time is recorded, not derived from a bound.
    #[test]
    fn an_erase_keeps_the_bound_in_force_at_its_commit() {
        let short = std::time::Duration::from_secs(60);
        let first = erase_bounded(&DbHead::genesis(INC), 5, 100, short);
        assert_eq!(first.erasure().erase_by(5), EraseBy::Due(Timestamp(100 + 60_000_000)));
        let second = erase_bounded(&first, 9, 200, std::time::Duration::from_secs(3_600));
        assert_eq!(second.erasure().erase_by(5), EraseBy::Due(Timestamp(100 + 60_000_000)), "a later, longer bound leaves the first deadline");
        assert_eq!(second.erasure().erase_by(9), EraseBy::Due(Timestamp(200 + 3_600_000_000)));
        assert_eq!(second.erasure().erases_above(4).unwrap(), vec![(5, Timestamp(100)), (9, Timestamp(200))], "admission times are recorded, never derived from the default bound");
    }

    #[test]
    fn unchanged_deadline_cannot_cover_a_missed_erase_or_advance_the_floor() -> Result<()> {
        use rtdb_value::schema::Schema;

        let mut history = Erasure::default();
        let at = |position| Cut { basis: Basis::new(INC, position), system_time: Timestamp(position as i64) };
        let deadline = Timestamp(5000);
        for position in 1..=1024 { history.record(at(position), deadline); }
        let held = at(1024);
        let next = at(1025);
        assert!(history.erases_above(held.basis.position())?.is_empty());
        history.record(next, deadline);
        let reopened = Erasure::try_decode(&history.encode()?)?;
        assert_eq!(reopened.erase_by(1024), reopened.erase_by(1025));
        assert_eq!(reopened.erases_above(held.basis.position()).unwrap_err().code,
            rtdb_fold_core::errors::ERASED_SINCE_BASIS);
        assert_eq!(held.require_floor(next.basis).unwrap_err().code, crate::errors::BASIS_AHEAD);
        assert!(reopened.erases_above(next.basis.position())?.is_empty());
        Ok(())
    }

    #[test]
    fn a_full_fold_refuses_every_reader_inside_a_compacted_span_after_restore() -> Result<()> {
        use rtdb_value::schema::Schema;
        use sha2::Digest;

        let mut history = Erasure::default();
        let cut = |position| Cut { basis: Basis::new(INC, position), system_time: Timestamp(position as i64) };
        let fingerprint = |history: &Erasure| {
            let mut digest = sha2::Sha256::new();
            history.fingerprint_into(&mut digest);
            digest.finalize()
        };
        let held = OPEN_ERASURES as u64;
        for at in 1..=held { history.record(cut(at), Timestamp(5000)); }
        let retained = history.clone();
        let before = fingerprint(&history);
        history.record(cut(held + 1), Timestamp(4900));
        assert_ne!(before, fingerprint(&history));
        assert!(retained.erases_above(held)?.is_empty());
        assert!(history.erases_above(held).is_err());
        let next = fingerprint(&history);
        history.record(cut(held + 3), Timestamp(5100));
        assert_ne!(next, fingerprint(&history));
        let mut restored = Erasure::try_decode(&history.encode()?)?;
        assert_eq!(restored.deadlines.len(), OPEN_ERASURES);
        assert_eq!(fingerprint(&restored), fingerprint(&history));
        for position in [0, held - 1, held, held + 1, held + 2] {
            assert_eq!(restored.erases_above(position).unwrap_err().code, rtdb_fold_core::errors::ERASED_SINCE_BASIS);
        }
        assert!(restored.erases_above(held + 3)?.is_empty());
        assert_eq!(restored.erase_by(held + 3), EraseBy::Due(Timestamp(4900)));
        let day = i64::try_from(rtdb_fold_core::erasure::EraseInflight::MAX.as_micros()).unwrap();
        restored.record(Cut { basis: Basis::new(INC, 6000), system_time: Timestamp(2 * day) }, Timestamp(3 * day));
        assert_eq!(restored.closed_through, Some(held + 3));
        assert!(restored.erases_above(held).is_err());
        assert_eq!(restored.erases_above(held + 3)?, vec![(6000, Timestamp(2 * day))]);
        Ok(())
    }

    /// An erase that was asked for too long ago is late when it commits. The next erase does not close it, or work that was
    /// opened before it would be refused at once.
    #[test]
    fn an_erase_late_at_its_commit_stays_named_while_work_opened_before_it_may_be_answered() {
        let day = i64::try_from(rtdb_fold_core::erasure::EraseInflight::MAX.as_micros()).unwrap();
        let at = |position, micros| Cut { basis: Basis::new(INC, position), system_time: Timestamp(micros) };
        let late = DbHead::genesis(INC).advance(at(5, 100)).unwrap().record_erase(Timestamp(-7)).unwrap();
        let soon = erase(&late, 9, 100 + day);
        assert_eq!(soon.erasure().erase_by(5), EraseBy::Due(Timestamp(-7)));
        assert_eq!(soon.erasure().erases_above(4).unwrap(), vec![(5, Timestamp(100)), (9, Timestamp(100 + day))]);
        assert_eq!(erase(&soon, 11, 101 + day).erasure().erase_by(5), EraseBy::Passed);
    }

    /// A deadline soon after the commit passes while work that was opened before the erase may still be answered.
    #[test]
    fn an_erase_nearly_late_at_its_commit_stays_named_as_long() {
        let day = i64::try_from(rtdb_fold_core::erasure::EraseInflight::MAX.as_micros()).unwrap();
        let at = |position, micros| Cut { basis: Basis::new(INC, position), system_time: Timestamp(micros) };
        let nearly = DbHead::genesis(INC).advance(at(5, 100)).unwrap().record_erase(Timestamp(200)).unwrap();
        let soon = erase(&nearly, 9, 300);
        assert_eq!(soon.erasure().erases_above(4).unwrap(), vec![(5, Timestamp(100)), (9, Timestamp(300))]);
        assert_eq!(erase(&soon, 11, 101 + day).erasure().erase_by(5), EraseBy::Passed);
    }

    #[test]
    fn work_opened_below_an_erase_learns_its_admission_time_until_the_erase_closes() {
        let bound = i64::try_from(LEGAL_ERASURE_BOUND.as_micros()).unwrap();
        let first = erase(&DbHead::genesis(INC), 5, 100);
        assert_eq!(first.erasure().erases_above(4).unwrap(), vec![(5, Timestamp(100))]);
        assert_eq!(first.erasure().erases_above(5).unwrap(), Vec::new(), "work opened at the erase holds it");
        let second = erase(&first, 9, 100 + bound + 1);
        assert_eq!(second.erasure().erases_above(6).unwrap(), vec![(9, Timestamp(100 + bound + 1))]);
        assert_eq!(second.erasure().erases_above(4).unwrap_err().code, rtdb_fold_core::errors::ERASED_SINCE_BASIS);
    }

    /// SHARD-v2 R44: a kept event settles its count once per place; settling it again (a replay, a repeated share, another
    /// ending of the same event) is a no-op; the ledger is durable, and a handoff carries it with the place, so a receiver
    /// that is presented the event again settles nothing.
    #[test]
    fn a_kept_event_settles_once_per_place_and_its_ledger_is_durable_and_carried_with_the_place() {
        use rtdb_index::kept_total::KeptEvent;
        use rtdb_value::schema::Schema;
        let table = TableRef::new("app", "rows");
        let meta = erase(&DbHead::genesis(INC), 5, 100)
            .define(table.clone(), crate::meta::BranchTable::default(), Timestamp::MIN).unwrap();
        let generation = meta.table(&table).unwrap().generation;
        let event = KeptEvent {
            database: INC, ended_at: 5, owner: 1, table: table.clone(), generation, projection: [7; 32], place: b"eu".to_vec(),
            version: rtdb_index::projection::VersionId { iid: [5; 16], system_from: 90, version: 0, ordinal: 0 }, deadline: None,
        };
        let section = SectionKey { table: table.clone(), generation, identity: [7; 32] };
        let total = |head: &DbHead| head.kept_erased_total(&section, b"eu", (Timestamp::MAX, u64::MAX), Timestamp::MAX).unwrap().count;

        let settled = meta.settle_kept_event(&event, Timestamp::MIN).unwrap();
        assert_eq!(total(&settled), 1);
        assert!(settled.kept_event_settled(&event));
        let again = settled.settle_kept_event(&KeptEvent { ended_at: 8, owner: 2, ..event.clone() }, Timestamp::MIN).unwrap();
        assert_eq!(total(&again), 1, "the same event ended again, or replayed, settles nothing");
        let other = again.settle_kept_event(&KeptEvent { version: rtdb_index::projection::VersionId { iid: [6; 16], ..event.version }, ..event.clone() }, Timestamp::MIN).unwrap();
        assert_eq!(total(&other), 2, "another event settles");

        let restored = Erasure::try_decode(&other.erasure().encode().unwrap()).unwrap();
        assert_eq!(restored.settled_events, other.erasure().settled_events, "the ledger is durable");

        let moved = |_: &TableRef, place: &[u8]| place == b"eu";
        let carried = other.moved_settlements(moved);
        assert_eq!(carried.len(), 2);
        let receiver = meta.with_carried_settlements(moved, &carried);
        assert!(receiver.kept_event_settled(&event));
        assert_eq!(total(&receiver.settle_kept_event(&event, Timestamp::MIN).unwrap()), 0, "a receiver never settles a carried event");
        assert_eq!(receiver.with_carried_settlements(moved, &carried).erasure().settled_events, receiver.erasure().settled_events,
            "a repeated handoff changes nothing");
        assert!(meta.with_carried_settlements(|_, place| place == b"us", &carried).erasure().settled_events.is_empty());
    }

    /// SHARD-v2 R51: an owner's corrections apply once per (decision version, owner): applying them again is a no-op, another
    /// owner's of the same decision apply on their own, and the ledger is durable. GUESSED fixture (unrun): evidence naming no
    /// place applies no epoch change, so only the ledger moves.
    #[test]
    fn an_owners_corrections_settle_once_per_decision_and_owner() {
        use rtdb_value::schema::Schema;
        let meta = erase(&DbHead::genesis(INC), 5, 100);
        let evidence = || crate::sections::TextEraseCorrections::new(meta.head(), Default::default()).unwrap();
        let once = meta.settle_owner_corrections(1, evidence(), Timestamp::MIN).unwrap();
        assert!(once.owner_corrections_settled(5, 1));
        assert!(!once.owner_corrections_settled(5, 2));
        let twice = once.settle_owner_corrections(1, evidence(), Timestamp::MIN).unwrap();
        assert_eq!(twice.erasure().settled_corrections, once.erasure().settled_corrections, "a second application is a no-op");
        let other = twice.settle_owner_corrections(2, evidence(), Timestamp::MIN).unwrap();
        assert!(other.owner_corrections_settled(5, 2));
        let restored = Erasure::try_decode(&other.erasure().encode().unwrap()).unwrap();
        assert_eq!(restored.settled_corrections, other.erasure().settled_corrections, "the ledger is durable");
    }

    /// SHARD-v2 R44, R51: compaction only below the floor. Entries settled before the floor go; every entry at or above it
    /// stays, so an event or decision that can still be replayed still settles nothing. GUESSED fixture (unrun): the settle
    /// time of each entry is the head's system time when it settled.
    #[test]
    fn compaction_drops_settle_records_below_the_floor_and_keeps_everything_at_or_above_it() {
        let mut erasure = Erasure::default();
        let section = |n: u8| SectionKey { table: TableRef::new("app", "rows"), generation: 1, identity: [n; 32] };
        for (n, time) in [(1u8, 10i64), (2, 20), (3, 30)] {
            erasure.settled_events.insert((section(n), b"eu".to_vec(), [n; 32]), (Timestamp(time), u64::from(n)));
            erasure.settled_corrections.insert((u64::from(n), 1), Timestamp(time));
        }
        erasure.compact_settlements(Timestamp(20));
        let kept: Vec<_> = erasure.settled_events.values().map(|(time, _)| *time).collect();
        assert_eq!(kept, vec![Timestamp(20), Timestamp(30)], "an entry at the floor stays, one below it goes");
        assert_eq!(erasure.settled_corrections.keys().copied().collect::<Vec<_>>(), vec![(2, 1), (3, 1)]);
        erasure.compact_settlements(Timestamp(20));
        assert_eq!(erasure.settled_events.len(), 2, "compaction is idempotent");
        erasure.compact_settlements(Timestamp::MIN);
        assert_eq!(erasure.settled_events.len(), 2, "a lower floor removes nothing");
    }
}
