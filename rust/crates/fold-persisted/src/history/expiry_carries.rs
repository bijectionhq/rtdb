use std::collections::{BTreeMap, BTreeSet};

use arrow_buffer::i256;
use prost::Message;
use rtdb_index::{
    kept_total::{KeptContribution, KeptEvent},
    projection::Projection,
    section::{SectionKey, WideSummary},
};
use rtdb_value::{
    coord::{TimedCut, Version},
    error::{Anomaly, Result},
    id::TableRef,
    index_key::{split_ordered_field, split_ordered_place},
    schema::{Schema, SchemaId},
    timestamp::Timestamp,
};

use super::DbHead;
use crate::{
    meta::Map, proto,
    schemas::{GROUPED_EXPIRY_CARRIES_ID, GROUPED_EXPIRY_CARRIES_NAME},
};

/// The shard and `Place` version a grouped partial was absorbed from (SHARD-v2 R44, R57 §3.1); `None` for this owner's own.
pub type GroupedOrigin = Option<(u32, u64)>;

type Admission = (SectionKey, Vec<u8>, (Timestamp, Version), bool, GroupedOrigin);

/// The payload-free grouped residues of some logical places, keyed as a head holds them: projection section, ordered
/// place-and-group, admission coordinate and whether a live erase admitted it, own and absorbed summed under one key. What a
/// handoff of those places carries (SHARD-v2 R44, R57 §3.1).
pub type GroupedCarries = BTreeMap<(SectionKey, Vec<u8>, (Timestamp, Version), bool), WideSummary>;

/// Payload-free residues, indexed by section, ordered place-and-group, settlement coordinate and origin: this owner's own
/// partial under `None`, and the partials it absorbed from the owners that handed it their last cell of a place under the
/// giver's shard and the `Place` version that moved them (SHARD-v2 R57 §3.1), so a repeated handoff sets the same entries and
/// a round trip never overwrites another.
#[derive(Clone, Debug, Default)]
pub(crate) struct GroupedExpiryCarries(Map<Admission, WideSummary>);

impl GroupedExpiryCarries {
    pub(crate) fn is_empty(&self) -> bool { self.0.is_empty() }

    fn admit(&mut self, section: SectionKey, carry: &KeptContribution, at: TimedCut, live_erase: bool) -> Result<()> {
        let key = (section, carry.group().to_vec(), (at.system_time, at.basis.version()), live_erase, None);
        let added = carry.summary().widen();
        let summary = match self.0.get(&key) {
            Some(held) => held.add_expiry(&added)?,
            None => added,
        };
        self.0.insert(key, summary);
        Ok(())
    }

    /// The residues a fork that selects `filter` takes.
    pub(super) fn admitted(&self, filter: &rtdb_history::fork_filter::ForkFilter) -> Result<Self> {
        let mut taken = Map::new();
        for (key, summary) in &self.0 {
            let (place, _) = split_ordered_place(&key.1).ok_or_else(|| invalid("Invalid ordered expiry place"))?;
            if filter.admits_summary(&key.0.table, &place)? { taken.insert(key.clone(), summary.clone()); }
        }
        Ok(Self(taken))
    }

    pub(crate) fn through(&self, cut: TimedCut) -> Self {
        let through = (cut.system_time, cut.basis.version());
        Self(self.0.iter().filter(|((_, _, at, _, _), _)| *at <= through)
            .map(|(key, summary)| (key.clone(), summary.clone())).collect())
    }

    /// Folds the admissions below `floor` of each section, group and origin into its newest one. A live erase admission keeps
    /// its valid-time boundary and is never folded.
    pub(crate) fn compact_below(&mut self, floor: Timestamp) {
        let mut runs: BTreeMap<(SectionKey, Vec<u8>, GroupedOrigin), Vec<Admission>> = BTreeMap::new();
        for (key, _) in self.0.iter().filter(|((_, _, at, live_erase, _), _)| !live_erase && at.0 < floor) {
            runs.entry((key.0.clone(), key.1.clone(), key.4)).or_default().push(key.clone());
        }
        for (_, mut keys) in runs {
            // A run that is not folded keeps its separate admissions, which read the same.
            let Some(held) = keys.iter().map(|key| self.0.get(key)).collect::<Option<Vec<_>>>() else { continue; };
            let [first, rest @ ..] = held.as_slice() else { continue; };
            if rest.is_empty() { continue; }
            let Ok(summary) = rest.iter().try_fold(WideSummary::clone(first), |total, summary| total.add_expiry(summary)) else { continue; };
            let Some(newest) = keys.pop() else { continue; };
            for key in keys { self.0.remove(&key); }
            self.0.insert(newest, summary);
        }
    }

    pub(crate) fn validate(&self, cut: TimedCut) -> Result<()> {
        let through = (cut.system_time, cut.basis.version());
        if self.is_empty() || self.0.iter().any(|((_, _, at, _, _), _)| *at > through) {
            return Err(invalid("Grouped expiry carry admissions must belong to the checkpoint's cut"));
        }
        Ok(())
    }

    /// The admissions, own and absorbed, at the logical places `keep` holds, summed by coordinate.
    fn moved(&self, keep: &dyn Fn(&TableRef, &[u8]) -> bool) -> Result<GroupedCarries> {
        let mut moved = GroupedCarries::new();
        for ((section, group, at, live_erase, _), summary) in self.0.iter().filter(|(key, _)| kept_at(keep, &key.0, &key.1)) {
            let key = (section.clone(), group.clone(), *at, *live_erase);
            let total = match moved.get(&key) {
                Some(held) => held.add_expiry(summary)?,
                None => summary.clone(),
            };
            moved.insert(key, total);
        }
        Ok(moved)
    }

    /// The entries absorbed under `origin` at the places `keep` holds.
    fn absorbed_from(&self, keep: &dyn Fn(&TableRef, &[u8]) -> bool, origin: (u32, u64)) -> GroupedCarries {
        self.0.iter().filter(|(key, _)| key.4 == Some(origin) && kept_at(keep, &key.0, &key.1))
            .map(|((section, group, at, live_erase, _), summary)| ((section.clone(), group.clone(), *at, *live_erase), summary.clone()))
            .collect()
    }

    /// Drops the entries at the places `keep` holds whose origin `stale` selects.
    fn drop_at(&mut self, keep: &dyn Fn(&TableRef, &[u8]) -> bool, stale: impl Fn(GroupedOrigin) -> bool) {
        let dropped: Vec<Admission> = self.0.keys().filter(|key| kept_at(keep, &key.0, &key.1) && stale(key.4)).cloned().collect();
        for key in dropped { self.0.remove(&key); }
    }

    /// Installs `carries` at the places `keep` holds under `origin`.
    fn install(&mut self, keep: &dyn Fn(&TableRef, &[u8]) -> bool, origin: GroupedOrigin, carries: &GroupedCarries) {
        for ((section, group, at, live_erase), summary) in carries {
            if summary.rows != 0 && kept_at(keep, section, group) {
                self.0.insert((section.clone(), group.clone(), *at, *live_erase, origin), summary.clone());
            }
        }
    }
}

/// Whether the ordered group `group` of `section` lies at a logical place `keep` holds: its place is the group's leading
/// ordered field.
fn kept_at(keep: &dyn Fn(&TableRef, &[u8]) -> bool, section: &SectionKey, group: &[u8]) -> bool {
    split_ordered_place(group).is_some_and(|(place, _)| keep(&section.table, &place))
}

fn invalid(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, message)
}

impl Schema for GroupedExpiryCarries {
    const NAME: &'static str = GROUPED_EXPIRY_CARRIES_NAME;
    const ID: SchemaId = GROUPED_EXPIRY_CARRIES_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let admissions = self.0.iter().map(|((section, group, (time, version), live_erase, origin), summary)| Ok(proto::grouped_expiry_carries::Admission {
            schema: section.table.schema.clone(),
            table: section.table.table.clone(),
            projection: section.identity.to_vec(),
            generation: section.generation,
            ordered_group: group.clone(),
            admitted_micros: time.0,
            admitted_version: Some(version.0),
            rows: u64::try_from(summary.rows).ok().filter(|rows| (1..=i64::MAX as u64).contains(rows))
                .ok_or_else(|| invalid("Invalid grouped expiry row count"))?,
            sums: summary.sums.iter().map(|sum| sum.to_be_bytes().to_vec()).collect(),
            live_erase: *live_erase,
            absorbed_shard: origin.map(|(shard, _)| shard),
            absorbed_place: origin.map(|(_, place)| place),
        })).collect::<Result<Vec<_>>>()?;
        Ok(proto::GroupedExpiryCarries { admissions }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let frame = proto::GroupedExpiryCarries::decode(bytes).map_err(|_| invalid("Invalid grouped expiry checkpoint"))?;
        let mut carries = Self::default();
        let mut widths = BTreeMap::new();
        for admission in frame.admissions {
            let section = SectionKey {
                table: TableRef::new(admission.schema, admission.table),
                identity: admission.projection.try_into().map_err(|_| invalid("Invalid grouped expiry projection identity"))?,
                generation: admission.generation,
            };
            let (_, mut group) = split_ordered_place(&admission.ordered_group).ok_or_else(|| invalid("Invalid ordered expiry place"))?;
            while !group.is_empty() {
                let (_, rest) = split_ordered_field(group).ok_or_else(|| invalid("Invalid ordered expiry group"))?;
                group = rest;
            }
            let rows = i64::try_from(admission.rows).ok().filter(|rows| *rows > 0)
                .ok_or_else(|| invalid("Invalid grouped expiry row count"))?;
            let sum_min = i256::from_i128(i128::MIN) * i256::from_i128(i128::from(rows));
            let sum_max = i256::from_i128(i128::MAX) * i256::from_i128(i128::from(rows));
            let sums: Vec<_> = admission.sums.into_iter().map(|sum| {
                let coefficient = i256::from_be_bytes(sum.try_into().map_err(|_| invalid("Invalid grouped expiry coefficient width"))?);
                (sum_min..=sum_max).contains(&coefficient).then_some(coefficient)
                    .ok_or_else(|| invalid("Invalid grouped expiry coefficient magnitude"))
            }).collect::<Result<_>>()?;
            if widths.insert(section.clone(), sums.len()).is_some_and(|width| width != sums.len()) {
                return Err(invalid("A grouped expiry checkpoint changes a section's measure width"));
            }
            let version = Version(admission.admitted_version.ok_or_else(|| invalid("A grouped expiry admission must name its version"))?);
            let origin = match (admission.absorbed_shard, admission.absorbed_place) {
                (None, None) => None,
                (Some(shard), Some(place)) => Some((shard, place)),
                _ => return Err(invalid("A grouped expiry absorption must name its giver and its Place version")),
            };
            let key = (section, admission.ordered_group, (Timestamp(admission.admitted_micros), version), admission.live_erase, origin);
            if carries.0.insert(key, WideSummary { rows: i128::from(rows), length: 0, sums }).is_some() {
                return Err(invalid("A grouped expiry checkpoint admits the same group and coordinate twice"));
            }
        }
        Ok(carries)
    }
}

impl DbHead {
    /// Settle the admitted summary derived from an authenticated predecessor event into this owner's partial.
    pub fn settle_expiry_contribution(
        &self, event: &KeptEvent, carry: &KeptContribution, ended_at: Timestamp, floor: Timestamp,
    ) -> Result<Self> {
        self.settle_expiry_contribution_at(event, carry, ended_at, self.head(), floor)
    }

    /// [`Self::settle_expiry_contribution`] admitted at `applying`, the coordinate the ending applies at, which an idle owner's
    /// data head can lie below (SHARD-v2 V11, R70): the carry is judged against it and keyed at it.
    pub fn settle_expiry_contribution_at(
        &self, event: &KeptEvent, carry: &KeptContribution, ended_at: Timestamp, applying: TimedCut, floor: Timestamp,
    ) -> Result<Self> {
        let at = applying.system_time;
        if ended_at > at || (event.version.system_from, event.version.version) >= (ended_at.0, event.ended_at) || event.unexpired_at(ended_at.0)
            || !carry.expiry_folded()
            || Projection::is_expiry_folded_count(&event.projection)
        {
            return Err(invalid("An expiry carry must name an elapsed predecessor and a grouped expiry projection"));
        }
        self.settle_grouped_contribution(event, carry, applying, floor, false)
    }

    pub fn settle_erased_contribution(&self, event: &KeptEvent, carry: &KeptContribution, floor: Timestamp) -> Result<Self> {
        self.settle_erased_contribution_at(event, carry, self.head(), floor)
    }

    /// [`Self::settle_erased_contribution`] judged and admitted at `at`, the coordinate the erase applies at (SHARD-v2 V11, R70).
    pub fn settle_erased_contribution_at(&self, event: &KeptEvent, carry: &KeptContribution, at: TimedCut, floor: Timestamp) -> Result<Self> {
        if (event.version.system_from, event.version.version) >= (at.system_time.0, event.ended_at) || !event.unexpired_at(at.system_time.0) || carry.expiry_folded() {
            return Err(invalid("A live erase carry must name an unexpired predecessor"));
        }
        self.settle_grouped_contribution(event, carry, at, floor, true)
    }

    fn settle_grouped_contribution(
        &self, event: &KeptEvent, carry: &KeptContribution, at: TimedCut, floor: Timestamp, live_erase: bool,
    ) -> Result<Self> {
        if carry.projection() != event.projection
            || !split_ordered_place(carry.group()).is_some_and(|(place, _)| place == event.place)
            || !self.table(&event.table).is_some_and(|definition| definition.generation == event.generation)
        {
            return Err(invalid("A grouped carry does not match its event's admitted section and place"));
        }
        self.settle_kept(event, at, floor, |section| {
            let mut next = self.clone();
            next.index_mut().grouped_expiry_carries.admit(section.clone(), carry, at, live_erase)?;
            Ok(next)
        })
    }

    /// This owner's visible residue in one section and ordered prefix at a retained cut.
    pub fn grouped_carries_at(
        &self, section: &SectionKey, prefix: &[u8], cut: TimedCut, valid_until: Timestamp, measure_count: usize,
    ) -> Result<(WideSummary, Option<Timestamp>)> {
        let through = (cut.system_time, cut.basis.version());
        let start = (section.clone(), prefix.to_vec(), (Timestamp::MIN, Version(0)), false, None);
        self.index.grouped_expiry_carries.0.range(start..)
            .take_while(|((held, group, _, _, _), _)| held == section && group.starts_with(prefix))
            .filter(|((_, _, at, _, _), _)| *at <= through)
            .try_fold((WideSummary::zero(measure_count), None), |(total, boundary), ((_, _, at, _, _), next)| {
                if at.0 < valid_until {
                    Ok((total.add_expiry(next)?, boundary))
                } else {
                    Ok((total, boundary.into_iter().chain([at.0]).min()))
                }
            })
    }
}

impl DbHead {
    /// The grouped residues at the logical places `keep` holds, own and absorbed, as this head's root and tail hold them now
    /// (SHARD-v2 R44, R57 §3.1): what a handoff of those places carries, beside the scalar kept counts
    /// ([`Self::moved_carries`]) and the settle-once ledger ([`Self::moved_settlements`]) that keeps each carried event
    /// settled once. A residue is named under its table and the ordered group whose leading field is its place.
    pub fn moved_grouped_carries(&self, keep: impl Fn(&TableRef, &[u8]) -> bool) -> Result<GroupedCarries> {
        self.index.grouped_expiry_carries.moved(&keep)
    }

    /// This head with the grouped residues at the places `keep` holds made exactly `carries`, the giver's (SHARD-v2 R44, R57
    /// §3.1): a receiver that held no cell of the place takes the giver's partial as its own, and drops its own and absorbed
    /// entries there, stale copies of an earlier ownership. Idempotent: a repeated handoff changes nothing.
    pub fn with_handed_grouped_carries(&self, keep: impl Fn(&TableRef, &[u8]) -> bool, carries: &GroupedCarries) -> Result<Self> {
        if self.moved_grouped_carries(&keep)? == *carries {
            return Ok(self.clone());
        }
        let mut next = self.clone();
        let held = &mut next.index_mut().grouped_expiry_carries;
        held.drop_at(&keep, |_| true);
        held.install(&keep, None, carries);
        Ok(next)
    }

    /// This head, a birth's child (SHARD-v2 R60 P1 §4, "Other head-meta at birth"), with `listing`'s grouped residues at the
    /// logical places `keep` holds, its share, through `through`, the birth's cut, joined into its own: each admission keeps
    /// its coordinate and origin, and one the child already holds under the same key, another listing's partial of the same
    /// place, is summed with it, since a place's total is the sum of its holders' partials. A partial absorbed under a
    /// `Place` above `u` came after the cut and is not taken. The child's own head starts with none, so folding home's image
    /// and every `P*` owner's root in turn gives the child the residues of every place at the cut.
    pub fn with_birth_grouped_carries(
        &self, listing: &DbHead, keep: impl Fn(&TableRef, &[u8]) -> bool, through: TimedCut, u: Version,
    ) -> Result<Self> {
        let cut = (through.system_time, through.basis.version());
        let taken: Vec<(Admission, WideSummary)> = listing.index.grouped_expiry_carries.0.iter()
            .filter(|((section, group, at, _, origin), summary)| summary.rows != 0 && *at <= cut
                && origin.is_none_or(|(_, place)| place <= u.0) && kept_at(&keep, section, group))
            .map(|(key, summary)| (key.clone(), summary.clone()))
            .collect();
        if taken.is_empty() { return Ok(self.clone()); }
        let mut next = self.clone();
        let held = &mut next.index_mut().grouped_expiry_carries.0;
        for (key, summary) in taken {
            let total = match held.get(&key) {
                Some(already) => already.add_expiry(&summary)?,
                None => summary,
            };
            held.insert(key, total);
        }
        Ok(next)
    }

    /// This head with the giver's grouped partial at the places `keep` holds absorbed under `origin`, the giver's shard and the
    /// version of the `Place` that moved it (SHARD-v2 R44, R57 §3.1): beside this receiver's own partial of the place, which a
    /// read sums with it before overflow applies. The entries under `origin` are **set** to `carries`, so a replayed handoff
    /// changes nothing and an absorption under another `Place` version never overwrites this one.
    pub fn with_absorbed_grouped_carries(
        &self, keep: impl Fn(&TableRef, &[u8]) -> bool, origin: (u32, u64), carries: &GroupedCarries,
    ) -> Self {
        let carries: GroupedCarries = carries.iter()
            .filter(|((section, group, _, _), summary)| summary.rows != 0 && kept_at(&keep, section, group))
            .map(|(key, summary)| (key.clone(), summary.clone())).collect();
        if self.index.grouped_expiry_carries.absorbed_from(&keep, origin) == carries {
            return self.clone();
        }
        let mut next = self.clone();
        let held = &mut next.index_mut().grouped_expiry_carries;
        held.drop_at(&keep, |held| held == Some(origin));
        held.install(&keep, Some(origin), &carries);
        next
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_index::{
        kept_total::{AdmittedKeptTotal, ErasedColumns},
        projection::{Kind, Ordered, Projection, RowImage, SumColumn, VersionId},
    };
    use rtdb_value::{
        coord::Cut,
        index_key::{FieldValue, ordered_field, ordered_place},
    };

    struct EventRow<'a> {
        place: &'a [u8],
        group: i64,
        amount: i128,
    }

    impl RowImage for EventRow<'_> {
        fn place(&self) -> &[u8] { self.place }
        fn id(&self) -> &[u8] { panic!("expiry summaries do not read row identities") }
        fn version(&self) -> VersionId { panic!("expiry summaries do not read row versions") }
        fn field(&self, column: &str) -> FieldValue<'_> {
            match column {
                "group" => FieldValue::Int64(self.group),
                "amount" => FieldValue::Decimal(self.amount),
                _ => panic!("expiry summary read a covered field"),
            }
        }
    }

    #[test]
    fn grouped_live_admissions_retain_their_valid_boundary_at_checkpoint() {
        let database = [4; 16];
        let table = TableRef::new("app", "events");
        let projection = Projection {
            kind: Kind::Ordered(Ordered::KeptTotal { group_by: vec!["group".into()] }),
            partitions: Vec::new(), filters: Vec::new(), typed_recipe: None, sums: Vec::new(),
        };
        let covered = BTreeSet::from(["subject".into()]);
        let admitted = AdmittedKeptTotal::admit(&projection, ErasedColumns::Columns(&covered)).unwrap();
        let mut head = DbHead::genesis(database)
            .define(table.clone(), crate::meta::BranchTable::default(), Timestamp::MIN).unwrap();
        let section = SectionKey { table: table.clone(), generation: head.table(&table).unwrap().generation, identity: projection.identity() };
        let carry = admitted.contribution(&EventRow { place: b"home", group: 7, amount: 0 }).unwrap();
        for (position, time, row) in [(1, 10, [1; 16]), (2, 20, [2; 16]), (3, 30, [3; 16])] {
            head = head.advance(TimedCut { basis: Cut::new(database, position), system_time: Timestamp(time) }).unwrap();
            let event = KeptEvent {
                database, ended_at: position, owner: 0, table: table.clone(), generation: section.generation,
                projection: section.identity, place: b"home".to_vec(), version: VersionId { iid: row, system_from: 1, version: 0, ordinal: 0 }, deadline: None,
            };
            head = head.settle_erased_contribution(&event, &carry, Timestamp::MIN).unwrap()
                .settle_erased_contribution(&event, &carry, Timestamp::MIN).unwrap();
        }
        let checkpoint = head.compact_expiry_carries(Timestamp(30)).snapshots().unwrap();
        let reopened = DbHead::restore(&checkpoint, &crate::catalog::roots::base_inventory()).unwrap();
        let (total, boundary) = reopened.grouped_carries_at(&section, carry.group(), reopened.head(), Timestamp(15), 0).unwrap();
        assert_eq!((total.rows, boundary), (1, Some(Timestamp(20))));
        assert_eq!(reopened.grouped_carries_at(&section, carry.group(), reopened.head(), Timestamp::MAX, 0).unwrap().0.rows, 3);
    }

    #[test]
    fn grouped_expiry_admissions_are_wide_once_and_survive_checkpoint_compaction() {
        let database = [4; 16];
        let table = TableRef::new("app", "events");
        let projection = Projection {
            kind: Kind::Ordered(Ordered::ExpiryFoldedTotal { group_by: vec!["group".into()], keeps_erased: true }),
            partitions: Vec::new(), filters: Vec::new(), typed_recipe: None,
            sums: vec![SumColumn::Decimal { column: "amount".into(), precision: 38, scale: 0 }],
        };
        assert!(AdmittedKeptTotal::admit(&projection, ErasedColumns::WholeRow).is_err());
        let covered = BTreeSet::from(["subject".into()]);
        let admitted = AdmittedKeptTotal::admit(&projection, ErasedColumns::Columns(&covered)).unwrap();
        let mut head = DbHead::genesis(database)
            .define(table.clone(), crate::meta::BranchTable::default(), Timestamp::MIN).unwrap();
        let section = SectionKey { table: table.clone(), generation: head.table(&table).unwrap().generation, identity: projection.identity() };
        let event = |position, group| KeptEvent {
            database, ended_at: position, owner: 0, table: table.clone(), generation: section.generation,
            projection: section.identity, place: b"home".to_vec(),
            version: VersionId { iid: [group; 16], system_from: 1, version: 0, ordinal: 0 }, deadline: Some(5),
        };
        let max = 10_i128.pow(38) - 1;
        let old = admitted.contribution(&EventRow { place: b"home", group: 7, amount: max }).unwrap();
        let refund = admitted.contribution(&EventRow { place: b"home", group: 7, amount: -max }).unwrap();
        let other_place = admitted.contribution(&EventRow { place: b"away", group: 7, amount: max }).unwrap();
        let other_group = admitted.contribution(&EventRow { place: b"home", group: 8, amount: max }).unwrap();
        let advance = |head: &DbHead, pos, time| head.advance(TimedCut { basis: Cut::new(database, pos), system_time: Timestamp(time) }).unwrap();
        head = advance(&head, 1, 20).settle_expiry_contribution(&event(1, 1), &old, Timestamp(10), Timestamp::MIN).unwrap();
        assert!(head.settle_expiry_contribution(&event(1, 2), &other_place, Timestamp(10), Timestamp::MIN).is_err());
        let future = KeptEvent { deadline: Some(11), ..event(1, 2) };
        assert!(head.settle_expiry_contribution(&future, &old, Timestamp(10), Timestamp::MIN).is_err());
        head = advance(&head, 2, 20).settle_expiry_contribution(&event(2, 2), &old, Timestamp(20), Timestamp::MIN).unwrap();
        head = advance(&head, 3, 30).settle_expiry_contribution(&event(3, 3), &refund, Timestamp(30), Timestamp::MIN).unwrap()
            .settle_expiry_contribution(&event(3, 4), &other_group, Timestamp(30), Timestamp::MIN).unwrap();
        assert!(head.settle_expiry_contribution(&future, &old, Timestamp(10), Timestamp::MIN).is_err());

        let prefix = |group| {
            let mut prefix = ordered_place(b"home");
            assert!(ordered_field(&FieldValue::Int64(group), &mut prefix));
            prefix
        };
        let cut = |position, time| TimedCut { basis: Cut::new(database, position), system_time: Timestamp(time) };
        let read = |head: &DbHead, group, cut| head.grouped_carries_at(&section, &prefix(group), cut, Timestamp::MAX, 1).unwrap().0;
        assert_eq!(read(&head, 7, cut(1, 20)).sums, vec![i256::from_i128(max)]);
        let wide = read(&head, 7, cut(2, 20));
        assert_eq!(wide.rows, 2);
        assert_eq!(wide.sums, vec![i256::from_i128(max) + i256::from_i128(max)]);
        assert_eq!(read(&head, 7, cut(3, 30)).sums, vec![i256::from_i128(max)]);
        assert_eq!(read(&head, 8, cut(2, 29)).rows, 0);

        let child_id = [5; 16];
        let child = DbHead::fork_child(&head, database, child_id, 3, Some(cut(1, 20)), rtdb_catalog::publish::ForkEdge {
            predecessor: rtdb_value::coord::SpaceId([6; 32]), through: rtdb_value::coord::Lsn(3), frontier: rtdb_value::coord::Version(3), evidence: [7; 32],
        }, crate::meta::HeadLimits::default()).unwrap();
        let inherited_cut = TimedCut { basis: Cut::new(child_id, 1), system_time: Timestamp(20) };
        assert_eq!(read(&child, 7, inherited_cut).rows, 1);
        assert_eq!(read(&child, 7, child.head()).sums, vec![i256::from_i128(max)]);
        let compacted = head.compact_expiry_carries(Timestamp(30));
        assert_eq!(compacted.index.grouped_expiry_carries.0.len(), 3);
        assert_eq!(read(&compacted, 7, cut(2, 20)), wide);
        let checkpoint = compacted.snapshots().unwrap();
        let reopened = DbHead::restore(&checkpoint, &crate::catalog::roots::base_inventory()).unwrap();
        let replayed = reopened.settle_expiry_contribution(&event(4, 3), &refund, Timestamp(30), Timestamp(30)).unwrap();
        assert_eq!(read(&replayed, 7, cut(3, 30)), read(&head, 7, cut(3, 30)));
        assert_eq!(read(&replayed, 8, cut(3, 30)).rows, 1);
    }

    /// SHARD-v2 R44, R57 §3.1 (unrun): a placed grouped residue moves with its place. A receiver that held no cell of the
    /// place takes the giver's partial whole, one that did absorbs it under (giver, `Place` version) beside its own, a
    /// replayed handoff changes nothing, another place stays, and the absorbed entry survives a checkpoint.
    #[test]
    fn grouped_residues_hand_off_and_absorb_by_place_once() {
        let database = [4; 16];
        let table = TableRef::new("app", "events");
        let projection = Projection {
            kind: Kind::Ordered(Ordered::KeptTotal { group_by: vec!["group".into()] }),
            partitions: Vec::new(), filters: Vec::new(), typed_recipe: None,
            sums: vec![SumColumn::Decimal { column: "amount".into(), precision: 38, scale: 0 }],
        };
        let covered = BTreeSet::from(["subject".into()]);
        let admitted = AdmittedKeptTotal::admit(&projection, ErasedColumns::Columns(&covered)).unwrap();
        let fresh = |time| DbHead::genesis(database)
            .define(table.clone(), crate::meta::BranchTable::default(), Timestamp::MIN).unwrap()
            .advance(TimedCut { basis: Cut::new(database, 1), system_time: Timestamp(time) }).unwrap();
        let giver = fresh(10);
        let section = SectionKey { table: table.clone(), generation: giver.table(&table).unwrap().generation, identity: projection.identity() };
        let settle = |head: DbHead, place: &'static [u8], row: u8, amount: i128| {
            let carry = admitted.contribution(&EventRow { place, group: 7, amount }).unwrap();
            let event = KeptEvent {
                database, ended_at: 1, owner: 1, table: table.clone(), generation: section.generation,
                projection: section.identity, place: place.to_vec(), version: VersionId { iid: [row; 16], system_from: 1, version: 0, ordinal: 0 }, deadline: None,
            };
            head.settle_erased_contribution(&event, &carry, Timestamp::MIN).unwrap()
        };
        let giver = settle(settle(giver, b"eu", 1, 5), b"us", 2, 9);
        let eu = |_: &TableRef, place: &[u8]| place == b"eu";
        let moved = giver.moved_grouped_carries(eu).unwrap();
        assert_eq!(moved.len(), 1, "only the moved place's residue travels");

        let prefix = { let mut prefix = ordered_place(b"eu"); assert!(ordered_field(&FieldValue::Int64(7), &mut prefix)); prefix };
        let read = |head: &DbHead| head.grouped_carries_at(&section, &prefix, head.head(), Timestamp::MAX, 1).unwrap().0;

        let receiver = fresh(10).with_handed_grouped_carries(eu, &moved).unwrap();
        assert_eq!(read(&receiver), read(&giver), "a receiver new to the place holds the giver's partial whole");
        assert_eq!(receiver.with_handed_grouped_carries(eu, &moved).unwrap().moved_grouped_carries(eu).unwrap(), moved,
            "a replayed handoff changes nothing");

        let holder = settle(fresh(10), b"eu", 3, 2);
        let absorbed = holder.with_absorbed_grouped_carries(eu, (1, 6), &moved);
        assert_eq!(read(&absorbed).rows, 2, "the absorbed partial sums beside the receiver's own");
        assert_eq!(read(&absorbed).sums, vec![i256::from_i128(7)]);
        let again = absorbed.with_absorbed_grouped_carries(eu, (1, 6), &moved);
        assert_eq!(read(&again), read(&absorbed), "the same Place absorbed again sets the same entries");
        let round_trip = again.with_absorbed_grouped_carries(eu, (1, 9), &moved);
        assert_eq!(read(&round_trip).rows, 3, "another Place version never overwrites an earlier absorption");

        let reopened = DbHead::restore(&absorbed.snapshots().unwrap(), &crate::catalog::roots::base_inventory()).unwrap();
        assert_eq!(read(&reopened), read(&absorbed), "an absorbed residue survives its checkpoint");

        // SHARD-v2 R60 P1 §4 (unrun): a birth folds each listing's residues at its share, summing two holders of one place,
        // and takes no partial absorbed under a Place above u.
        let child = fresh(10);
        let at = child.head();
        let all = |_: &TableRef, _: &[u8]| true;
        let born = child.with_birth_grouped_carries(&giver, eu, at, Version(1)).unwrap()
            .with_birth_grouped_carries(&holder, eu, at, Version(1)).unwrap();
        assert_eq!(read(&born).rows, 2, "the giver's and the holder's partials of the place sum");
        let us = |_: &TableRef, place: &[u8]| place == b"us";
        assert_eq!(child.with_birth_grouped_carries(&giver, us, at, Version(1)).unwrap().moved_grouped_carries(eu).unwrap().len(), 0,
            "a place outside the listing's share is not taken");
        assert_eq!(read(&child.with_birth_grouped_carries(&absorbed, all, at, Version(5)).unwrap()).rows, 1,
            "a partial absorbed under the Place at 6, above u, came after the cut");
        assert_eq!(read(&child.with_birth_grouped_carries(&absorbed, all, at, Version(6)).unwrap()).rows, 2);
    }
}
