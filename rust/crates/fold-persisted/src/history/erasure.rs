//! The legal deadline of each erase whose deadline has not yet passed.

use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_value::coord::EraseBy};
use rtdb_index::{projection::Projection, section::SectionKey};
use rtdb_value::{error::Anomaly, id::TableRef};

use rtdb_value::coord::{TimedCut as Cut, Version};

use crate::{history::DbHead, meta::Map};

/// The kept counts of some logical places, keyed as a head holds them: projection section, place and admission coordinate.
pub type KeptCarries = std::collections::BTreeMap<(SectionKey, Vec<u8>, (Timestamp, u64)), u64>;

/// The most open erases the fold keeps apart; past it, a new erase lowers the newest one's deadline instead, which is
/// earlier for every erase it then stands for.
const OPEN_ERASURES: usize = 1024;

/// One open erase's recorded due: the legal deadline its receipt stated, which stamps the bound in force at its commit, and its
/// admission time. A later change of the deployment's bound never moves either (SHARD-v2 §5.1 K11).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Due {
    pub(crate) deadline: Timestamp,
    pub(crate) admitted: Timestamp,
}

/// The legal deadline of each erase the fold has recorded and whose deadline the head has not passed.
#[derive(Clone, Debug, Default)]
pub(crate) struct Erasure {
    /// By the erase's position.
    pub(crate) deadlines: Map<u64, Due>,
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
    pub(crate) absorbed_counts: Map<(SectionKey, Vec<u8>, u32, u64, (Timestamp, u64)), u64>,
    /// The settle-once ledger (SHARD-v2 R44): each kept event this head's partial settled, keyed by projection section,
    /// logical place and the event's identity ([`rtdb_index::kept_total::KeptEvent::id`]), with the system time it was
    /// settled at. An event it holds is never counted again at the place: not by a replay, a repeated copy or share, nor
    /// after a handoff, which carries the entries of the places it moves ([`DbHead::with_carried_settlements`]).
    pub(crate) settled_events: Map<(SectionKey, Vec<u8>, [u8; 32]), (Timestamp, u64)>,
    /// The settle-once ledger of owner corrections (SHARD-v2 R51): each owner's numeric text-erase corrections this head
    /// applied, keyed by the version of the decision (the `Xact`'s, or the erase's own) and the owner whose evidence they
    /// are, with the system time they were applied at. A correction it holds is never applied again.
    pub(crate) settled_corrections: Map<(u64, u32), Timestamp>,
}

impl Erasure {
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
/// mask's record carries it ([`crate::sections::LineageMask::rows`]) and every shard settles it with the reflected ancestor prefix,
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
            place: self.place.clone(), row: self.row, version: self.version, deadline: self.deadline,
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
        &self, shard: rtdb_format::log_record::shard::ShardId, ending: u64, erased_at: Timestamp, row: &MaskedRow, applying: Cut,
        floor: Timestamp,
    ) -> Result<Self> {
        if row.deadline.is_none_or(|deadline| deadline > erased_at.0)
            || self.table(&row.table).map(|definition| definition.generation) != Some(row.generation)
        {
            return Ok(self.clone());
        }
        let owner = self.shard_placement().owner_at(row.cell, ending)?.shard;
        if owner != shard { return Ok(self.clone()); }

        let database = self.head().basis.database_id();
        let mut next = self.clone();
        for &projection in row.projections.iter().filter(|projection| Projection::is_expiry_folded_count(projection)) {
            let event = row.event(database, ending, owner.0, projection);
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
        let current = self.superseded_through(&key.0, place, u64::MAX);
        let mut next = self.clone();
        let kept = &mut next.index_mut().erasure.kept_counts;
        let rows = kept.get(&key).copied().unwrap_or_default().checked_add(count).ok_or_else(kept_count_overflow)?;
        if Projection::is_expiry_folded_count(&projection) {
            compact_folded_place(kept, &key.0, place, floor.min(key.2.0), current);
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
            .map(|((section, place, _), _)| (section.clone(), place.clone(), self.superseded_through(section, place, u64::MAX)))
            .collect();
        let mut next = self.clone();
        for (section, place, current) in places {
            compact_folded_place(&mut next.index_mut().erasure.kept_counts, &section, &place, floor, current);
        }
        if !self.index.grouped_expiry_carries.is_empty() {
            next.index_mut().grouped_expiry_carries.compact_below(floor);
        }
        next
    }

    /// The version of the latest replace carry of `place` at or below `u` (SHARD-v2 R60 P1 K2), `None` where no carry replaced
    /// the place by then: entries of the place older than it are stale copies of an earlier ownership. `None` at N = 1.
    fn superseded_through(&self, section: &SectionKey, place: &[u8], u: u64) -> Option<u64> {
        let superseded = &self.index.versioned_carries.superseded;
        if superseded.is_empty() {
            return None;
        }
        let lo = (section.clone(), place.to_vec(), 0u64);
        let hi = (section.clone(), place.to_vec(), u);
        superseded.range(lo..=hi).next_back().map(|((_, _, version), _)| *version)
    }

    /// Whether the partial as of `u` (the head's with `u64::MAX`) counts the own entry of `place` admitted at log position `at`
    /// (SHARD-v2 R60 P1 K2): unless a replace carry of the place at or below `u` superseded it, being older.
    fn own_counts(&self, section: &SectionKey, place: &[u8], at: u64, u: u64) -> bool {
        self.superseded_through(section, place, u).is_none_or(|replaced| at >= replaced)
    }

    /// Whether the partial as of `u` (the head's with `u64::MAX`) counts the entry of `place` absorbed under the `Place` at
    /// `version` (SHARD-v2 R60 P1 K2): that `Place` lies at or below `u`, and no later replace carry of the place at or below
    /// `u` superseded it. A replace carry's own entries lie under its own version, and count.
    fn absorbed_counts_at(&self, section: &SectionKey, place: &[u8], version: u64, u: u64) -> bool {
        version <= u && self.superseded_through(section, place, u).is_none_or(|replaced| version >= replaced)
    }

    pub fn kept_erased_total(
        &self, section: &SectionKey, place: &[u8], through: (Timestamp, u64), valid_until: Timestamp,
    ) -> Result<rtdb_index::total::KeptTotal> {
        rtdb_index::total::kept_total(self.kept_count_timeline(section, place, through), valid_until)
    }

    /// The kept counts of `place` up to `through`, own and absorbed, in time order: this owner's partial of the place, whole
    /// (SHARD-v2 R57 §3.1), less what a replace carry superseded (R60 P1 K2). A reader sums the partials of every owner of the
    /// place at the cut, never one owner's alone.
    pub fn kept_count_timeline(&self, section: &SectionKey, place: &[u8], through: (Timestamp, u64)) -> impl Iterator<Item = (Timestamp, u64)> + '_ {
        let lo = (section.clone(), place.to_vec(), (Timestamp::MIN, 0));
        let hi = (section.clone(), place.to_vec(), through);
        let mut merged: std::collections::BTreeMap<Timestamp, u64> = std::collections::BTreeMap::new();
        for ((_, _, at), count) in self.index.erasure.kept_counts.range(lo..=hi) {
            if self.own_counts(section, place, at.1, u64::MAX) {
                *merged.entry(at.0).or_default() += count;
            }
        }
        for ((_, _, _, version, at), count) in self.absorbed_in(section, place) {
            if *at <= through && self.absorbed_counts_at(section, place, *version, u64::MAX) {
                *merged.entry(at.0).or_default() += count;
            }
        }
        merged.into_iter()
    }

    /// The partials absorbed at `place` of `section`, whatever their origin.
    fn absorbed_in<'a>(&'a self, section: &SectionKey, place: &[u8]) -> impl Iterator<Item = (&'a (SectionKey, Vec<u8>, u32, u64, (Timestamp, u64)), &'a u64)> + 'a {
        let lo = (section.clone(), place.to_vec(), 0u32, 0u64, (Timestamp::MIN, 0));
        let hi = (section.clone(), place.to_vec(), u32::MAX, u64::MAX, (Timestamp::MAX, u64::MAX));
        self.index.erasure.absorbed_counts.range(lo..=hi)
    }

    /// The count that transferred to the carry at this commit's exact system time: own and absorbed, as the head counts them.
    pub fn kept_count_at(&self, section: &SectionKey, place: &[u8], at: (Timestamp, u64)) -> Option<u64> {
        let own = self.index.erasure.kept_counts.get(&(section.clone(), place.to_vec(), at)).copied()
            .filter(|_| self.own_counts(section, place, at.1, u64::MAX));
        let absorbed: u64 = self.absorbed_in(section, place)
            .filter(|((_, _, _, version, coordinate), _)| *coordinate == at && self.absorbed_counts_at(section, place, *version, u64::MAX))
            .map(|(_, count)| *count).sum();
        match (own, absorbed) {
            (None, 0) => None,
            (own, absorbed) => Some(own.unwrap_or_default() + absorbed),
        }
    }

    /// The kept counts at the logical places `keep` holds, as this head's root and tail hold them now (SHARD-v2 ix-guard,
    /// R28, SHARD-v1 V8): what a handoff of those places carries, whether the erase that counted them lies in the log tail
    /// or was trimmed below the giver's root. A logical place is named under its table, whose placement locates it. The
    /// head's view: what a replace carry superseded is not carried (R60 P1 K2).
    pub fn moved_carries(&self, keep: impl Fn(&TableRef, &[u8]) -> bool) -> KeptCarries {
        self.carries_as_of(u64::MAX, None, keep)
    }

    /// The partial at the logical places `holds` names as it stood at version `u` (SHARD-v2 R60 P1 K2), each entry admitted at or
    /// below `through` (a birth's cut C, as its `(time, version)` coordinate): the own entries no replace carry at or below `u`
    /// superseded, and the entries absorbed under a `Place` at or below `u` that no later replace carry at or below `u`
    /// superseded. Keyed as a carry is: own and absorbed joined at each admission coordinate.
    ///
    /// K-b: `holds` is the caller's holder filter, whether this listing held a cell of the place at `u` (`owners_at(P, u)`): a
    /// giver still listed for other places keeps stale entries of a place it handed away, and they are not its partial at `u`.
    /// The sum of every holder's partial at `u` is the place's total at `u` (R57 §3.1): a partial moves with the last cell, and
    /// every carry after `u` is versioned above it. At N = 1 this is the head's own entries through `through`.
    pub fn kept_carries_as_of(&self, u: Version, through: (Timestamp, u64), holds: impl Fn(&TableRef, &[u8]) -> bool) -> KeptCarries {
        self.carries_as_of(u.0, Some(through), holds)
    }

    /// A birth's child (SHARD-v2 R60 P1 §4, K2) with its kept counts made the sum over `listings` of each listing's partial as of
    /// `u` through `through` ([`Self::kept_carries_as_of`]), each listing read only at the places its holder filter names (K-b):
    /// home's image and every `P*` owner's root, each with whether it held a cell of the place at `u`. The child holds the sum as
    /// its own, nothing absorbed and nothing superseded, as a fork child of one root holds its parent's as-of view.
    pub fn with_birth_kept_counts(
        &self, listings: &[(&DbHead, &dyn Fn(&TableRef, &[u8]) -> bool)], u: Version, through: (Timestamp, u64),
    ) -> Self {
        let mut counts = KeptCarries::new();
        for (listing, holds) in listings {
            for (key, rows) in listing.kept_carries_as_of(u, through, |table, place| holds(table, place)) {
                *counts.entry(key).or_default() += rows;
            }
        }
        let mut next = self.clone();
        next.index_mut().erasure.kept_counts = counts.into_iter().collect();
        next
    }

    fn carries_as_of(&self, u: u64, through: Option<(Timestamp, u64)>, holds: impl Fn(&TableRef, &[u8]) -> bool) -> KeptCarries {
        let within = |at: &(Timestamp, u64)| through.is_none_or(|through| *at <= through);
        let mut carries: KeptCarries = self.index.erasure.kept_counts.iter()
            .filter(|((section, place, at), _)| holds(&section.table, place) && within(at) && self.own_counts(section, place, at.1, u))
            .map(|(key, rows)| (key.clone(), *rows)).collect();
        for ((section, place, _, _, at), rows) in self.index.erasure.absorbed_counts.iter()
            .filter(|((section, place, _, version, at), _)| holds(&section.table, place) && within(at) && self.absorbed_counts_at(section, place, *version, u))
        {
            *carries.entry((section.clone(), place.clone(), *at)).or_default() += rows;
        }
        carries
    }

    /// This head with the kept counts at the places `keep` holds made exactly `carries`, the giver's, handed by the `Place` that
    /// `origin` names (giver shard, `Place` version): the receiver's state for the moved places equals the giver's. For a
    /// receiver that held no cell of the place before its `Place`, its own and its absorbed partials of the place are stale
    /// copies of an earlier ownership.
    ///
    /// SHARD-v2 R60 P1 K2: the carry is **versioned**, never destructive. The giver's partial is absorbed under `origin`, as an
    /// absorb is, and each place it touches is recorded superseded at the `Place`'s version, so the head view (own entries not
    /// superseded and every absorbed entry not superseded) is exactly `carries`, today's answer, while the partial as of a
    /// version below the `Place` keeps the entries it held then ([`Self::kept_carries_as_of`]). Idempotent: a handoff repeated
    /// changes nothing. A receiver that already holds other cells of the place absorbs instead ([`Self::with_absorbed_carries`]).
    pub fn with_handed_carries(&self, keep: impl Fn(&TableRef, &[u8]) -> bool, origin: (u32, u64), carries: &KeptCarries) -> Result<Self> {
        if self.moved_carries(&keep) == *carries {
            return Ok(self.clone());
        }
        let mut next = self.clone();
        let index = next.index_mut();
        let (erasure, versions) = (&mut index.erasure, &mut index.versioned_carries);
        let mut places: std::collections::BTreeSet<(SectionKey, Vec<u8>)> = erasure.kept_counts.keys()
            .filter(|(section, place, _)| keep(&section.table, place))
            .map(|(section, place, _)| (section.clone(), place.clone())).collect();
        places.extend(erasure.absorbed_counts.keys()
            .filter(|(section, place, ..)| keep(&section.table, place))
            .map(|(section, place, ..)| (section.clone(), place.clone())));
        places.extend(carries.iter()
            .filter(|(key, rows)| keep(&key.0.table, &key.1) && **rows != 0)
            .map(|((section, place, _), _)| (section.clone(), place.clone())));
        for (section, place) in places {
            versions.superseded.insert((section, place, origin.1), ());
        }
        let stale: Vec<_> = erasure.absorbed_counts.keys()
            .filter(|(section, place, shard, version, _)| keep(&section.table, place) && (*shard, *version) == origin)
            .cloned().collect();
        for key in stale {
            erasure.absorbed_counts.remove(&key);
        }
        for ((section, place, at), rows) in carries {
            if keep(&section.table, place) && *rows != 0 {
                erasure.absorbed_counts.insert((section.clone(), place.clone(), origin.0, origin.1, *at), *rows);
            }
        }
        versions.since.get_or_insert(Version(origin.1));
        Ok(next)
    }

    /// This head with the giver's partial at the places `keep` holds absorbed under `(origin, version)`, the giver's shard and
    /// the version of the `Place` that moved it (SHARD-v2 R57 §3.1): added to the partial this head already holds at the place,
    /// which is the receiver's own because it owns other cells of it. The entries under that key are **set** to `carries`, so a
    /// replayed handoff changes nothing, and an absorption under another `Place` version never overwrites this one.
    pub fn with_absorbed_carries(
        &self, keep: impl Fn(&TableRef, &[u8]) -> bool, origin: (u32, u64), carries: &KeptCarries,
    ) -> Self {
        let held = |head: &Self| head.index.erasure.absorbed_counts.iter()
            .filter(|((section, place, shard, version, _), _)| keep(&section.table, place) && (*shard, *version) == origin)
            .map(|((section, place, _, _, at), rows)| ((section.clone(), place.clone(), *at), *rows)).collect::<KeptCarries>();
        let carries: KeptCarries = carries.iter().filter(|(key, rows)| keep(&key.0.table, &key.1) && **rows != 0).map(|(key, rows)| (key.clone(), *rows)).collect();
        if held(self) == carries {
            return self.clone();
        }
        let mut next = self.clone();
        let index = next.index_mut();
        let (erasure, versions) = (&mut index.erasure, &mut index.versioned_carries);
        let stale: Vec<_> = erasure.absorbed_counts.iter()
            .filter(|((section, place, shard, version, _), _)| keep(&section.table, place) && (*shard, *version) == origin)
            .map(|(key, _)| key.clone()).collect();
        for key in stale {
            erasure.absorbed_counts.remove(&key);
        }
        for ((section, place, at), rows) in carries {
            erasure.absorbed_counts.insert((section, place, origin.0, origin.1, at), rows);
        }
        versions.since.get_or_insert(Version(origin.1));
        next
    }

    /// This head with every carry of a `Place` at or below `version` folded (SHARD-v2 R60 P1 K-a), once P2′ holds at `version`⁺
    /// (every owner's durable root frontier at or above the first version whose time exceeds `version`'s): no D′ cut can lie
    /// below `version` any more, so its partial need not stay exact there. Each place's own entries older than its latest
    /// replace at or below `version` are deleted, and so are its entries absorbed under an earlier `Place`; every other entry
    /// absorbed under a `Place` at or below `version` is **folded** into the own entry at its admission coordinate, never
    /// pruned; the replaces at or below `version` are forgotten. The head view is unchanged, and so is the as-of view at or
    /// above `version`. The caller decides P2′. Nothing to fold at N = 1.
    pub fn fold_versioned_carries(&self, version: Version) -> Result<Self> {
        if !self.index.carries_through(version) {
            return Ok(self.clone());
        }
        let mut next = self.clone();
        next.index_mut().fold_versioned_carries(version)?;
        Ok(next)
    }

    /// Refuses `rtdb.shard/carry-unversioned` (SHARD-v2 R60 P1 K-c) for a D′ birth at `u` when one of `replaces`, the versions of
    /// the `Place` records of this owner's trail that handed it a place, lies above `u` and below the first carry made under K2
    /// ([`Self::versioned_carries_since`]): that carry overwrote the partial as of `u`. The refusal names the `Place`.
    pub fn require_versioned_carries(&self, u: Version, replaces: impl IntoIterator<Item = Version>) -> Result<()> {
        let since = self.index.versioned_carries.since;
        match replaces.into_iter().find(|place| *place > u && since.is_none_or(|since| *place < since)) {
            None => Ok(()),
            Some(place) => Err(Anomaly::from_code(
                crate::errors::CARRY_UNVERSIONED,
                format!("A kept-count carry of the Place at version {} predates versioned carries, so the partial at version {} is gone", place.0, u.0),
            ).with_context("place", place.0.into())),
        }
    }

    /// The version of the first carry this head made under K2 (SHARD-v2 R60 P1 K-c), `None` before any.
    pub fn versioned_carries_since(&self) -> Option<Version> { self.index.versioned_carries.since }

    pub fn kept_erased_places<'a>(&'a self, section: &'a SectionKey, through: (Timestamp, u64)) -> impl Iterator<Item = &'a [u8]> {
        let lo = (section.clone(), Vec::new(), (Timestamp::MIN, 0));
        let absorbed_lo = (section.clone(), Vec::new(), 0u32, 0u64, (Timestamp::MIN, 0));
        let own = self.index.erasure.kept_counts.range(lo..)
            .take_while(move |((key, _, _), _)| key == section)
            .filter_map(move |((_, place, time), _)| (*time <= through && self.own_counts(section, place, time.1, u64::MAX)).then_some(place.as_slice()));
        let absorbed = self.index.erasure.absorbed_counts.range(absorbed_lo..)
            .take_while(move |((key, ..), _)| key == section)
            .filter_map(move |((_, place, _, version, time), _)| {
                (*time <= through && self.absorbed_counts_at(section, place, *version, u64::MAX)).then_some(place.as_slice())
            });
        own.chain(absorbed)
    }

    /// Records an erase committed at the head with `erase_by`, the legal deadline its receipt stated: the head's system time
    /// plus the bound in force at its commit, which this ledger holds from then on. Erases whose deadline the head has passed
    /// are dropped first, oldest first.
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
        index.erasure.record_lineage_masks(at, erases);
        index.text_epochs = super::TextEpochs::default();
        next
    }
}

/// Joins the own entries of an expiry-folded count of `place` below `floor` into the newest of them. `current` is the place's
/// latest replace carry (SHARD-v2 R60 P1 K2): an entry older than it is superseded and kept apart, so the fold never lifts a
/// stale entry into the head's view.
fn compact_folded_place(
    kept: &mut Map<(SectionKey, Vec<u8>, (Timestamp, u64)), u64>, section: &SectionKey, place: &[u8], floor: Timestamp, current: Option<u64>,
) {
    let start = (section.clone(), place.to_vec(), (Timestamp::MIN, 0));
    let end = (section.clone(), place.to_vec(), (floor, 0));
    let mut keys = Vec::new();
    let mut total = 0u64;
    for (key, &rows) in kept.range(start..end).filter(|((_, _, at), _)| current.is_none_or(|replaced| at.1 >= replaced)) {
        // Keep separate contributions if their full count exceeds the supported result domain.
        let Some(sum) = total.checked_add(rows) else { return; };
        total = sum;
        keys.push(key.clone());
    }
    if keys.len() < 2 { return; }
    let newest = keys.pop().expect("there are multiple carry entries");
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
        if self.deadlines.contains_key(&position) { return; }
        while let Some((oldest, due)) = self.deadlines.get_min().map(|(at, due)| (*at, *due)) {
            if due.deadline >= now { break; }
            self.deadlines.remove(&oldest);
            self.closed_through = Some(self.closed_through.map_or(oldest, |closed| closed.max(oldest)));
        }
        let deadline = Due { deadline: erase_by, admitted: now };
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
            Some((_, due)) => EraseBy::Due(due.deadline),
            None => EraseBy::Unknown,
        }
    }

    /// Each erase this database folded above `position`, by position, with its admission time as recorded. Where one above it
    /// has closed, the closed position at the earliest time there is.
    pub fn erases_above(&self, position: u64) -> Vec<(u64, Timestamp)> {
        if let Some(closed) = self.closed_through.filter(|closed| *closed > position) { return vec![(closed, Timestamp::MIN)]; }
        self.deadlines.range(position..).filter(|(at, _)| **at > position).map(|(at, due)| (*at, due.admitted)).collect()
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

    /// The receiving version that first reflected the issuer's erase.
    pub(crate) fn reflected_erase_at(&self, issuer: [u8; 16], position: u64) -> Option<Version> {
        self.applied_lineage_erases.range((issuer, position)..=(issuer, u64::MAX)).next()
            .map(|(_, at)| *at)
    }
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
    }

    fn erase(meta: &DbHead, position: u64, micros: i64) -> DbHead { erase_bounded(meta, position, micros, LEGAL_ERASURE_BOUND) }

    fn erase_bounded(meta: &DbHead, position: u64, micros: i64, bound: std::time::Duration) -> DbHead {
        meta.advance(Cut { basis: Basis::new(INC, position), system_time: Timestamp(micros) }).unwrap()
            .record_erase(rtdb_history::erasure_time::legal_erase_by_bound(Timestamp(micros), bound)).unwrap()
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

    /// SHARD-v2 R57 §3.1: a receiver that owns other cells of a place absorbs the giver's partial beside its own, keyed by
    /// (origin shard, Place version); a replayed absorption sets the same entries, and the owner's total is the sum of both.
    #[test]
    fn an_absorbed_partial_is_added_to_the_owners_own_and_is_set_not_added_by_a_replay() {
        use rtdb_value::schema::Schema;
        let key = SectionKey { table: TableRef::new("app", "rows"), generation: 1, identity: [7; 32] };
        let at = |place: &[u8], time: i64| (key.clone(), place.to_vec(), (Timestamp(time), 0));
        let mut meta = erase(&DbHead::genesis(INC), 5, 100);
        meta.index_mut().erasure.kept_counts.insert(at(b"home", 100), 2);
        let everywhere = |_: &TableRef, _: &[u8]| true;
        let giver = KeptCarries::from([(at(b"home", 100), 3), (at(b"home", 150), 1)]);

        let absorbed = meta.with_absorbed_carries(everywhere, (1, 10), &giver);
        let total = |head: &DbHead| head.kept_erased_total(&key, b"home", (Timestamp(200), u64::MAX), Timestamp::MAX).unwrap().count;
        assert_eq!(total(&meta), 2);
        assert_eq!(total(&absorbed), 2 + 3 + 1, "the owner's total is its own partial and the absorbed one");
        assert_eq!(absorbed.kept_count_at(&key, b"home", (Timestamp(100), 0)), Some(5));
        assert_eq!(total(&absorbed.with_absorbed_carries(everywhere, (1, 10), &giver)), 6, "a replayed absorption sets the same entries");
        assert_eq!(total(&absorbed.with_absorbed_carries(everywhere, (1, 20), &giver)), 10, "another Place version of the same shards adds, never overwrites");
        assert_eq!(total(&absorbed.with_absorbed_carries(everywhere, (1, 10), &KeptCarries::new())), 2, "an absorption under its own key is set to what the giver holds");

        let restored = Erasure::try_decode(&absorbed.erasure().encode().unwrap()).unwrap();
        assert_eq!(restored.absorbed_counts, absorbed.erasure().absorbed_counts, "an absorbed partial is durable with its origin");
        assert_eq!(absorbed.moved_carries(everywhere), KeptCarries::from([(at(b"home", 100), 5), (at(b"home", 150), 1)]),
            "a head's carries of a place are its partial, absorbed included");
    }

    /// SHARD-v2 R60 P1 §4, K2, K-b (unrun; guessed fixture: kept-count entries inserted directly, as the test above does): a birth's
    /// child holds the sum of every listing's partial as of u, each listing read only at the places its holder filter names, so a
    /// giver's stale entry of a place it handed away is not counted.
    #[test]
    fn a_birth_sums_each_listing_s_partial_at_the_places_it_held() {
        let key = SectionKey { table: TableRef::new("app", "rows"), generation: 1, identity: [7; 32] };
        let at = |place: &[u8], time: i64, position: u64| (key.clone(), place.to_vec(), (Timestamp(time), position));
        let mut home = erase(&DbHead::genesis(INC), 5, 100);
        home.index_mut().erasure.kept_counts.insert(at(b"p", 100, 0), 2);
        home.index_mut().erasure.kept_counts.insert(at(b"q", 100, 0), 9);
        let mut owner = DbHead::genesis(INC);
        owner.index_mut().erasure.kept_counts.insert(at(b"p", 100, 0), 3);
        let everywhere = |_: &TableRef, _: &[u8]| true;
        let only_p = |_: &TableRef, place: &[u8]| place == b"p";
        let through = (Timestamp::MAX, u64::MAX);
        let (all, p): (&dyn Fn(&TableRef, &[u8]) -> bool, &dyn Fn(&TableRef, &[u8]) -> bool) = (&everywhere, &only_p);
        let child = DbHead::genesis(INC).with_birth_kept_counts(&[(&home, all), (&owner, p)], Version(5), through);
        assert_eq!(child.moved_carries(everywhere), KeptCarries::from([(at(b"p", 100, 0), 5), (at(b"q", 100, 0), 9)]),
            "a place two listings held sums their partials");
        let filtered = DbHead::genesis(INC).with_birth_kept_counts(&[(&home, p), (&owner, p)], Version(5), through);
        assert_eq!(filtered.moved_carries(everywhere), KeptCarries::from([(at(b"p", 100, 0), 5)]),
            "a listing's entries of a place it did not hold at u are not counted (K-b)");
    }

    /// SHARD-v2 R60 P1 K2 (unrun): a receiver that held no cell of the place takes the giver's partial as its own in the head
    /// view, dropping what it held of the place before, absorbed copies included; the carry is versioned, so the partial as of
    /// a version below the `Place` keeps what it held then. Guessed fixture: positions 0 and 7 for the receiver's own erases.
    #[test]
    fn a_handed_carry_is_versioned_its_head_view_is_the_givers_partial_and_its_past_stays_exact() {
        let key = SectionKey { table: TableRef::new("app", "rows"), generation: 1, identity: [7; 32] };
        let at = |place: &[u8], time: i64, position: u64| (key.clone(), place.to_vec(), (Timestamp(time), position));
        let mut meta = erase(&DbHead::genesis(INC), 5, 100);
        meta.index_mut().erasure.kept_counts.insert(at(b"home", 100, 0), 2);
        let everywhere = |_: &TableRef, _: &[u8]| true;
        let stale = meta.with_absorbed_carries(everywhere, (4, 3), &KeptCarries::from([(at(b"home", 100, 0), 7)]));
        let giver = KeptCarries::from([(at(b"home", 100, 0), 3)]);
        let replaced = stale.with_handed_carries(everywhere, (1, 6), &giver).unwrap();
        assert_eq!(replaced.moved_carries(everywhere), giver, "the head view is the giver's partial, today's answer");
        assert_eq!(replaced.with_handed_carries(everywhere, (1, 6), &giver).unwrap().moved_carries(everywhere), giver, "a repeat changes nothing");
        assert!(!replaced.erasure().kept_counts.is_empty(), "the replace deletes nothing");
        let through = (Timestamp::MAX, u64::MAX);
        assert_eq!(replaced.kept_carries_as_of(Version(5), through, everywhere), KeptCarries::from([(at(b"home", 100, 0), 9)]),
            "as of a version below the Place, the receiver's own and absorbed entries count");
        assert_eq!(replaced.kept_carries_as_of(Version(2), through, everywhere), KeptCarries::from([(at(b"home", 100, 0), 2)]),
            "an absorb under a Place above the version does not count yet");
        assert_eq!(replaced.kept_carries_as_of(Version(6), through, everywhere), giver, "from the Place on, the giver's partial");
        let mut later = replaced.clone();
        later.index_mut().erasure.kept_counts.insert(at(b"home", 120, 7), 4);
        assert_eq!(later.moved_carries(everywhere), KeptCarries::from([(at(b"home", 100, 0), 3), (at(b"home", 120, 7), 4)]),
            "an own entry admitted after the replace counts in the head view");
        assert_eq!(later.versioned_carries_since(), Some(Version(3)), "the first carry under K2 is the absorb at version 3");
    }

    /// SHARD-v2 R60 P1 K2 (unrun): the as-of view takes only entries at or below the birth's cut C, so an absorb and a replace
    /// above C leave the partial at C as it was.
    #[test]
    fn the_partial_as_of_a_cut_ignores_an_absorb_and_a_replace_above_it() {
        let key = SectionKey { table: TableRef::new("app", "rows"), generation: 1, identity: [7; 32] };
        let at = |place: &[u8], time: i64, position: u64| (key.clone(), place.to_vec(), (Timestamp(time), position));
        let mut meta = erase(&DbHead::genesis(INC), 5, 100);
        meta.index_mut().erasure.kept_counts.insert(at(b"home", 100, 2), 2);
        let everywhere = |_: &TableRef, _: &[u8]| true;
        let c = (Timestamp(110), 4);
        let absorbed = meta.with_absorbed_carries(everywhere, (2, 8), &KeptCarries::from([(at(b"home", 130, 7), 5)]));
        let replaced = absorbed.with_handed_carries(everywhere, (3, 9), &KeptCarries::from([(at(b"home", 140, 8), 1)])).unwrap();
        let expected = KeptCarries::from([(at(b"home", 100, 2), 2)]);
        assert_eq!(replaced.kept_carries_as_of(Version(4), c, everywhere), expected, "nothing carried above C counts at C");
        assert_eq!(meta.kept_carries_as_of(Version(4), c, everywhere), expected, "N = 1: the own entries through C, as before");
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
        assert_eq!(giver.kept_carries_as_of(Version(5), (Timestamp::MAX, u64::MAX), holds), KeptCarries::from([(at(b"kept"), 2)]));
        assert_eq!(giver.kept_carries_as_of(Version(5), (Timestamp::MAX, u64::MAX), |_, _| true).len(), 2, "without the filter both count");
    }

    /// SHARD-v2 R60 P1 K-a (unrun): once P2′ holds at a version, the carries at or below it are folded into own entries, never
    /// pruned: the head view is unchanged, absorbed and superseded entries at or below it are gone, and those above it stay.
    #[test]
    fn folding_versioned_carries_keeps_the_head_view_and_never_prunes() {
        let key = SectionKey { table: TableRef::new("app", "rows"), generation: 1, identity: [7; 32] };
        let at = |place: &[u8], time: i64, position: u64| (key.clone(), place.to_vec(), (Timestamp(time), position));
        let mut meta = erase(&DbHead::genesis(INC), 5, 100);
        meta.index_mut().erasure.kept_counts.insert(at(b"home", 100, 0), 2);
        meta.index_mut().erasure.kept_counts.insert(at(b"other", 100, 0), 1);
        let everywhere = |_: &TableRef, _: &[u8]| true;
        let home = |_: &TableRef, place: &[u8]| place == b"home";
        let other = |_: &TableRef, place: &[u8]| place == b"other";
        let carried = meta.with_absorbed_carries(other, (4, 3), &KeptCarries::from([(at(b"other", 90, 0), 7)]))
            .with_handed_carries(home, (1, 6), &KeptCarries::from([(at(b"home", 100, 0), 3)])).unwrap()
            .with_absorbed_carries(other, (2, 9), &KeptCarries::from([(at(b"other", 95, 0), 4)]));
        let head = carried.moved_carries(everywhere);
        for version in [2, 3, 6, 8, 9, 12] {
            let folded = carried.fold_versioned_carries(Version(version)).unwrap();
            assert_eq!(folded.moved_carries(everywhere), head, "folding at {version} keeps the head view");
            assert!(folded.erasure().absorbed_counts.keys().all(|(_, _, _, at, _)| *at > version), "folding at {version} leaves no carry at or below it");
            assert!(folded.index.versioned_carries.superseded.keys().all(|(_, _, at)| *at > version));
            let total: u64 = folded.moved_carries(everywhere).values().sum();
            assert_eq!(total, 3 + 1 + 7 + 4, "nothing is pruned");
        }
        let folded = carried.fold_versioned_carries(Version(6)).unwrap();
        assert_eq!(folded.kept_carries_as_of(Version(8), (Timestamp::MAX, u64::MAX), everywhere),
            carried.kept_carries_as_of(Version(8), (Timestamp::MAX, u64::MAX), everywhere), "the as-of view above the fold is unchanged");
        assert_eq!(meta.fold_versioned_carries(Version(12)).unwrap().moved_carries(everywhere), meta.moved_carries(everywhere), "nothing to fold at N = 1");
    }

    /// SHARD-v2 R60 P1 K-a (unrun): home's `CarriesFolded` control section folds an owner's carries exactly as the direct fold does, so
    /// the live owner and every replay of its stream reach the same head; folded again it changes nothing.
    #[test]
    fn a_carries_folded_control_section_folds_as_the_direct_fold_does() {
        use rtdb_value::schema::Framed;
        let key = SectionKey { table: TableRef::new("app", "rows"), generation: 1, identity: [7; 32] };
        let at = |place: &[u8], time: i64, position: u64| (key.clone(), place.to_vec(), (Timestamp(time), position));
        let everywhere = |_: &TableRef, _: &[u8]| true;
        let mut meta = erase(&DbHead::genesis(INC), 5, 100);
        meta.index_mut().erasure.kept_counts.insert(at(b"home", 100, 0), 2);
        let carried = meta.with_absorbed_carries(everywhere, (4, 3), &KeptCarries::from([(at(b"home", 90, 0), 7)]));
        let section = Framed::encode(&super::super::CarriesFolded { through: Version(3) }).unwrap().into_untyped();
        let logged = carried.fold_control(&section, 20).unwrap();
        let direct = carried.fold_versioned_carries(Version(3)).unwrap();
        assert_eq!(logged.erasure().kept_counts, direct.erasure().kept_counts, "the record folds as the direct fold");
        assert!(logged.erasure().absorbed_counts.is_empty(), "the absorbed entry at the settled Place is folded");
        assert_eq!(logged.moved_carries(everywhere), carried.moved_carries(everywhere), "the head view is unchanged");
        assert_eq!(logged.fold_control(&section, 21).unwrap().erasure().kept_counts, logged.erasure().kept_counts, "a repeat folds nothing more");
    }

    /// SHARD-v2 R60 P1 K-c (unrun): a D′ at u below a replace carry made before the first carry under K2 is refused
    /// `rtdb.shard/carry-unversioned`, naming the Place; one at or above it, or below a versioned carry only, is not.
    #[test]
    fn a_birth_below_an_unversioned_replace_carry_is_refused() {
        let key = SectionKey { table: TableRef::new("app", "rows"), generation: 1, identity: [7; 32] };
        let at = (key, b"home".to_vec(), (Timestamp(100), 0));
        let meta = erase(&DbHead::genesis(INC), 5, 100);
        let refused = meta.require_versioned_carries(Version(3), [Version(4)]).unwrap_err();
        assert_eq!(refused.code.name, crate::errors::CARRY_UNVERSIONED.name, "no carry was ever versioned: the Place at 4 overwrote");
        let versioned = meta.with_handed_carries(|_, _| true, (1, 6), &KeptCarries::from([(at, 1)])).unwrap();
        assert_eq!(versioned.versioned_carries_since(), Some(Version(6)));
        assert!(versioned.require_versioned_carries(Version(3), [Version(4)]).is_err(), "a carry below the first versioned one");
        assert!(versioned.require_versioned_carries(Version(4), [Version(4)]).is_ok(), "u at the carry's Place");
        assert!(versioned.require_versioned_carries(Version(3), [Version(6), Version(8)]).is_ok(), "only versioned carries above u");
    }

    /// SHARD-v2 R60 P1 K2, §8 (unrun): a head that never carried writes no versioned-carries snapshot, so N = 1 bytes are
    /// unchanged; one that carried writes it, and a restored head reads it back.
    #[test]
    fn a_head_that_never_carried_writes_no_versioned_carries_snapshot() {
        use rtdb_value::schema::Schema;
        let key = SectionKey { table: TableRef::new("app", "rows"), generation: 1, identity: [7; 32] };
        let meta = erase(&DbHead::genesis(INC), 5, 100);
        let families = |head: &DbHead| head.index.snapshots().unwrap().iter().map(|section| section.family().to_owned()).collect::<Vec<_>>();
        assert!(!families(&meta).contains(&super::super::VersionedCarries::NAME.to_owned()));
        let carried = meta.with_handed_carries(|_, _| true, (1, 5), &KeptCarries::from([((key, b"home".to_vec(), (Timestamp(100), 0)), 1)])).unwrap();
        assert!(families(&carried).contains(&super::super::VersionedCarries::NAME.to_owned()));
        let restored = super::super::VersionedCarries::try_decode(&carried.index.versioned_carries.encode().unwrap()).unwrap();
        assert_eq!(restored, carried.index.versioned_carries);
    }

    #[test]
    fn expiry_folded_counts_compact_only_below_the_retained_floor() {
        use rtdb_typed::model::{IndexDef, IndexKind, OnExpire, TableDef, TableName};
        use rtdb_value::schema::Schema;

        let section = |on_expire, keeps_erased| {
            let def = TableDef {
                table: TableName::new("app", "events").unwrap(), columns: Vec::new(), valid_time: false,
                place_by: None, expires: true,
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
    fn an_inherited_expiry_carry_uses_the_original_erase_time_and_the_owner_of_its_cell() {
        use rtdb_format::log_record::shard::{PlaceRange, ShardId, ShardRecord};
        use rtdb_index::projection::{Kind, Ordered};
        use rtdb_value::cell::Cell;

        let table = TableRef::new("app", "events");
        let projection = |kind| Projection {
            kind: Kind::Ordered(kind), filters: vec![], partitions: vec![], sums: vec![], backfills: None,
        }.identity();
        let folded = projection(Ordered::ExpiryFoldedTotal { group_by: vec![], keeps_erased: true });
        let drops_expiry = projection(Ordered::KeptTotal { group_by: vec![] });
        let cell = 1u64 << 32;
        let meta = erase(&DbHead::genesis(INC), 5, 120)
            .define(table.clone(), crate::meta::BranchTable::default(), Timestamp::MIN).unwrap()
            .fold_shard_record(&ShardRecord::Place {
                places: vec![PlaceRange::of_cells(cell, u128::from(cell) + 1)], shard: ShardId(1), epoch: 1, seat: None,
            }, 6).unwrap();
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
        let early = meta.settle_inherited_expiry(ShardId(1), 7, Timestamp(99), &row, applying, Timestamp::MIN).unwrap();
        assert_eq!(count(&early, folded), 0);
        let foreign = meta.settle_inherited_expiry(ShardId::HOME, 7, Timestamp(100), &row, applying, Timestamp::MIN).unwrap();
        assert_eq!(count(&foreign, folded), 0);
        let settled = meta.settle_inherited_expiry(ShardId(1), 7, Timestamp(100), &row, applying, Timestamp::MIN).unwrap();
        assert_eq!(count(&settled, folded), 1);
        assert_eq!(count(&settled, drops_expiry), 0);
        let replayed = settled.settle_inherited_expiry(ShardId(1), 7, Timestamp(100), &row, applying, Timestamp::MIN).unwrap();
        assert_eq!(count(&replayed, folded), 1);
        let section = SectionKey { table: table.clone(), generation, identity: folded };
        let at = |head: &DbHead, through: (Timestamp, u64)| head.kept_erased_total(&section, &row.place, through, Timestamp::MAX).unwrap().count;
        assert_eq!(at(&settled, (Timestamp(120), 6)), 0, "a read at the owner's data head, below the mask, sees no settlement");
        assert_eq!(at(&settled, (Timestamp(130), 7)), 1, "a read at the mask's applying coordinate sees it");
        assert_eq!(settled.kept_event_admitted_at(&row.event(INC, 7, 1, folded)), Some((Timestamp(130), 7)),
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
        assert_eq!(second.erasure().erases_above(4), vec![(5, Timestamp(100)), (9, Timestamp(200))], "admission times are recorded, never derived from the default bound");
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
            row: [5; 16], version: (90, 0, 0), deadline: None,
        };
        let section = SectionKey { table: table.clone(), generation, identity: [7; 32] };
        let total = |head: &DbHead| head.kept_erased_total(&section, b"eu", (Timestamp::MAX, u64::MAX), Timestamp::MAX).unwrap().count;

        let settled = meta.settle_kept_event(&event, Timestamp::MIN).unwrap();
        assert_eq!(total(&settled), 1);
        assert!(settled.kept_event_settled(&event));
        let again = settled.settle_kept_event(&KeptEvent { ended_at: 8, owner: 2, ..event.clone() }, Timestamp::MIN).unwrap();
        assert_eq!(total(&again), 1, "the same event ended again, or replayed, settles nothing");
        let other = again.settle_kept_event(&KeptEvent { row: [6; 16], ..event.clone() }, Timestamp::MIN).unwrap();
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

impl super::IndexHead {
    /// Whether this head holds a carry of a `Place` at or below `version` (SHARD-v2 R60 P1 K-a): an absorbed entry or a replace.
    pub(crate) fn carries_through(&self, version: Version) -> bool {
        self.erasure.absorbed_counts.keys().any(|(_, _, _, at, _)| *at <= version.0)
            || self.versioned_carries.superseded.keys().any(|(_, _, at)| *at <= version.0)
    }

    /// [`DbHead::fold_versioned_carries`] on this register set: what a [`super::CarriesFolded`] control section folds at every owner,
    /// on the live head and on every replay alike.
    pub(crate) fn fold_versioned_carries(&mut self, version: Version) -> Result<()> {
        if !self.carries_through(version) {
            return Ok(());
        }
        let replaced: std::collections::BTreeMap<(SectionKey, Vec<u8>), u64> = self.versioned_carries.superseded.keys()
            .filter(|(_, _, at)| *at <= version.0)
            .map(|(section, place, at)| ((section.clone(), place.clone()), *at))
            .collect();
        let through = |section: &SectionKey, place: &[u8]| replaced.get(&(section.clone(), place.to_vec())).copied();
        let (erasure, versions) = (&mut self.erasure, &mut self.versioned_carries);
        let stale_own: Vec<_> = erasure.kept_counts.keys()
            .filter(|(section, place, at)| through(section, place).is_some_and(|replaced| at.1 < replaced))
            .cloned().collect();
        for key in stale_own {
            erasure.kept_counts.remove(&key);
        }
        let folded: Vec<_> = erasure.absorbed_counts.iter()
            .filter(|((_, _, _, at, _), _)| *at <= version.0)
            .map(|(key, rows)| (key.clone(), *rows)).collect();
        for (key, rows) in folded {
            erasure.absorbed_counts.remove(&key);
            let (section, place, _, at, coordinate) = key;
            if through(&section, &place).is_some_and(|replaced| at < replaced) {
                continue;
            }
            let own = (section, place, coordinate);
            let total = erasure.kept_counts.get(&own).copied().unwrap_or_default().checked_add(rows).ok_or_else(kept_count_overflow)?;
            erasure.kept_counts.insert(own, total);
        }
        let forgotten: Vec<_> = versions.superseded.keys().filter(|(_, _, at)| *at <= version.0).cloned().collect();
        for key in forgotten {
            versions.superseded.remove(&key);
        }
        Ok(())
    }
}
