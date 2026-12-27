#[path = "expiry_carries_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod expiry_carries_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod checkpoint;

use std::collections::{BTreeMap, BTreeSet};

use arrow_buffer::i256;
use prost::Message;
use rtdb_index::{
    kept_total::{Ending, KeptContribution, KeptEvent},
    projection::Projection,
    section::{SectionKey, WideSummary},
};
use rtdb_value::{
    coord::{TimedCut, Version},
    error::{Anomaly, Result},
    id::TableRef,
    index_key::{split_ordered_place, split_retained_field},
    schema::{Schema, SchemaId},
    timestamp::Timestamp,
};

use super::{folded_fields::{carry, carry_message, CarryFields, CarryRow}, snapshots::SNAPSHOT, DbHead};
use crate::{
    meta::Map, proto,
    schemas::{GROUPED_EXPIRY_CARRIES_ID, GROUPED_EXPIRY_CARRIES_NAME},
};

/// The shard and `Place` version a grouped partial was absorbed from (SHARD-v2 R44, R57 §3.1); `None` for this owner's own.
type GroupedOrigin = Option<(u32, u64)>;

type Admission = (SectionKey, Vec<u8>, (Timestamp, Version), bool, GroupedOrigin);

/// Payload-free residues, indexed by section, ordered place-and-group, settlement coordinate and origin: this owner's own
/// partial under `None`, and the partials it absorbed from the owners that handed it their last cell of a place under the
/// giver's shard and the `Place` version that moved them (SHARD-v2 R57 §3.1), so a repeated handoff sets the same entries and
/// a round trip never overwrites another.
#[derive(Clone, Debug, Default)]
pub(crate) struct GroupedExpiryCarries(Map<Admission, WideSummary>);

impl GroupedExpiryCarries {
    pub(crate) fn is_empty(&self) -> bool { expiry_carries_step::empty(self.0.len()) }

    fn admit(&mut self, section: SectionKey, carry: &KeptContribution, at: TimedCut, live_erase: bool) -> Result<()> {
        let key = expiry_carries_step::local_key(section, carry.group().to_vec(), (at.system_time, at.basis.version()), live_erase);
        let added = carry.summary().widen();
        let merged = self.0.get(&key).map(|held| held.add_expiry(&added));
        let summary = expiry_carries_step::accumulated(merged, added)?;
        self.0.insert(key, summary);
        Ok(())
    }

    /// The residues a fork that selects `filter` takes.
    pub(super) fn admitted(&self, filter: &rtdb_history::fork_scope::ForkScopeFilter) -> Result<Self> {
        let mut taken = Map::new();
        for (key, summary) in &self.0 {
            let place = expiry_carries_step::fork_place(split_ordered_place(&key.1))
                .map_err(|()| invalid("Invalid ordered expiry place"))?;
            let admitted = filter.admits_summary(&key.0.table, &place)?;
            if let Some((key, summary)) = expiry_carries_step::selected(admitted, (key, summary)) {
                taken.insert(key.clone(), summary.clone());
            }
        }
        Ok(Self(taken))
    }

    pub(crate) fn through(&self, cut: TimedCut) -> Self {
        let through = expiry_carries_step::coordinate(cut.system_time.0, cut.basis.version().0);
        Self(self.0.iter().filter_map(|(key, summary)| {
            let (time, version) = key.2;
            expiry_carries_step::at_cut((time.0, version.0), through, (key, summary))
        }).map(|(key, summary)| (key.clone(), summary.clone())).collect())
    }

    /// Folds the admissions below `floor` of each section, group and origin into its newest one. A live erase admission keeps
    /// its valid-time boundary and is never folded.
    pub(crate) fn compact_below(&mut self, floor: Timestamp) {
        let mut runs: BTreeMap<(SectionKey, Vec<u8>, GroupedOrigin), Vec<Admission>> = BTreeMap::new();
        for (key, _) in self.0.iter().filter(|((_, _, at, live_erase, _), _)| checkpoint::folds(*live_erase, at.0.0, floor.0)) {
            runs.entry((key.0.clone(), key.1.clone(), key.4)).or_default().push(key.clone());
        }
        for keys in runs.values() {
            let Some((older, newest)) = checkpoint::fold_run(keys) else { continue; };
            // Keep every original admission until the whole run fits in one checkpoint entry.
            let mut held = keys.iter().map(|key| self.0.get(key));
            let Some(first) = held.next().flatten() else { continue; };
            let Some(summary) = held.try_fold(first.clone(), |total, next| total.add_expiry(next?).ok()) else { continue; };
            for key in older { self.0.remove(key); }
            self.0.insert(newest.clone(), summary);
        }
    }

    pub(crate) fn validate(&self, cut: TimedCut) -> Result<()> {
        let through = expiry_carries_step::coordinate(cut.system_time.0, cut.basis.version().0);
        let all_included = self.0.iter().all(|((_, _, (time, version), _, _), _)| checkpoint::included((time.0, version.0), through));
        expiry_carries_step::validate_checkpoint(self.0.len(), all_included)
            .map_err(|()| invalid("Grouped expiry carry admissions must belong to the checkpoint's cut"))
    }
}

fn invalid(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, message)
}

impl Schema for GroupedExpiryCarries {
    const NAME: &'static str = GROUPED_EXPIRY_CARRIES_NAME;
    const ID: SchemaId = GROUPED_EXPIRY_CARRIES_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let admissions = self.0.iter().map(|((section, group, (time, version), live_erase, origin), summary)| {
            let (absorbed_shard, absorbed_place) = checkpoint::write_origin(*origin);
            Ok(carry_message(CarryRow {
                schema: section.table.schema.clone(),
                table: section.table.table.clone(),
                projection: section.identity.to_vec(),
                generation: section.generation,
                ordered_group: group.clone(),
                admitted_micros: time.0,
                admitted_version: version.0,
                rows: checkpoint::write_rows(summary.rows).ok_or_else(|| invalid("Invalid grouped expiry row count"))?,
                sums: summary.sums.iter().map(|sum| checkpoint::write_coefficient(sum.to_be_bytes())).collect(),
                live_erase: *live_erase,
                absorbed_shard,
                absorbed_place,
            }))
        }).collect::<Result<Vec<_>>>()?;
        Ok(proto::GroupedExpiryCarries { admissions }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let frame = proto::GroupedExpiryCarries::decode(bytes).map_err(|_| invalid("Invalid grouped expiry checkpoint"))?;
        let mut carries = Self::default();
        let mut widths = BTreeMap::new();
        for admission in frame.admissions {
            let CarryFields {
                schema, table, projection, generation, ordered_group, admitted_micros, admitted_version, rows, sums, live_erase,
                absorbed_shard, absorbed_place,
            } = carry(admission);
            let section = SectionKey {
                table: TableRef::new(
                    SNAPSHOT.required(schema, "the schema of a grouped expiry")?, SNAPSHOT.required(table, "the table of a grouped expiry")?,
                ),
                identity: SNAPSHOT.fixed::<32>(projection, "the projection of a grouped expiry")?,
                generation: SNAPSHOT.required(generation, "the generation of a grouped expiry")?,
            };
            let ordered_group = SNAPSHOT.required(ordered_group, "the group of a grouped expiry")?;
            let admitted = (
                Timestamp(SNAPSHOT.required(admitted_micros, "the time of a grouped expiry")?),
                Version(SNAPSHOT.required(admitted_version, "the version of a grouped expiry")?),
            );
            let live_erase = SNAPSHOT.required(live_erase, "whether a grouped expiry came by a live erase")?;
            let rows = SNAPSHOT.required(rows, "the row count of a grouped expiry")?;
            let (_, mut group) = split_ordered_place(&ordered_group).ok_or_else(|| invalid("Invalid ordered expiry place"))?;
            while !group.is_empty() {
                let (_, rest) = split_retained_field(group).ok_or_else(|| invalid("Invalid ordered expiry group"))?;
                group = rest;
            }
            let rows = checkpoint::read_rows(rows).ok_or_else(|| invalid("Invalid grouped expiry row count"))?;
            let sum_min = i256::from_i128(i128::MIN) * i256::from_i128(i128::from(rows));
            let sum_max = i256::from_i128(i128::MAX) * i256::from_i128(i128::from(rows));
            let sums: Vec<_> = sums.into_iter().map(|sum| {
                let bytes = rtdb_value::record_field::fixed::<32>(&sum).ok_or_else(|| invalid("Invalid grouped expiry coefficient width"))?;
                let coefficient = i256::from_be_bytes(bytes);
                checkpoint::coefficient(coefficient, coefficient < sum_min, coefficient > sum_max)
                    .ok_or_else(|| invalid("Invalid grouped expiry coefficient magnitude"))
            }).collect::<Result<_>>()?;
            let previous = widths.insert(section.clone(), sums.len());
            let key = checkpoint::read_slot(
                (section, ordered_group, admitted, live_erase), previous, sums.len(), absorbed_shard, absorbed_place,
            ).map_err(|fault| invalid(match fault {
                checkpoint::SlotFault::Width => "A grouped expiry checkpoint changes a section's measure width",
                checkpoint::SlotFault::Origin => "A grouped expiry absorption must name its giver and its Place version",
            }))?;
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
        if ended_at > at || event.ending(ended_at.0) != Ending::Expiry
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
        if event.ending(at.system_time.0) != Ending::Erase || carry.expiry_folded() {
            return Err(invalid("A live erase carry must name an unexpired predecessor"));
        }
        self.settle_grouped_contribution(event, carry, at, floor, true)
    }

    pub(super) fn settle_grouped_contribution(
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
        let through = (cut.system_time.0, cut.basis.version().0);
        let start = (section.clone(), prefix.to_vec(), (Timestamp::MIN, Version(0)), false, None);
        self.index.grouped_expiry_carries.0.range(start..)
            .take_while(|((held, group, _, _, _), _)| held == section && group.starts_with(prefix))
            .filter(|((_, _, (time, version), _, _), _)| checkpoint::included((time.0, version.0), through))
            .try_fold((WideSummary::zero(measure_count), None), |(total, boundary), ((_, _, at, _, _), next)| {
                if checkpoint::contributes(at.0.0, valid_until.0) {
                    Ok((total.add_expiry(next)?, boundary))
                } else {
                    let first = checkpoint::boundary(boundary.map(|time: Timestamp| time.0), at.0.0);
                    Ok((total, Some(Timestamp(first))))
                }
            })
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
    fn a_checkpoint_keeps_zero_origin_fields_and_refuses_a_partial_origin_or_an_invalid_count() {
        let section = SectionKey { table: TableRef::new("app", "events"), generation: 1, identity: [1; 32] };
        let mut carries = GroupedExpiryCarries::default();
        for origin in [None, Some((0, 0))] {
            let key = (section.clone(), ordered_place(b"home"), (Timestamp(4), Version(2)), false, origin);
            carries.0.insert(key, WideSummary { rows: i128::from(i64::MAX), ..WideSummary::zero(0) });
        }
        let bytes = carries.encode().unwrap();
        let restored = GroupedExpiryCarries::try_decode(&bytes).unwrap();
        assert_eq!(restored.0, carries.0);
        let cut = |position| TimedCut { basis: Cut::new([1; 16], position), system_time: Timestamp(4) };
        assert!(restored.validate(cut(1)).is_err());
        assert!(restored.through(cut(1)).is_empty());
        assert!(restored.validate(cut(2)).is_ok());
        let mut wire = proto::GroupedExpiryCarries::decode(bytes.as_slice()).unwrap();
        let absorbed = wire.admissions.iter().position(|row| row.absorbed_shard == Some(0)).unwrap();
        wire.admissions[absorbed].absorbed_place = None;
        assert!(GroupedExpiryCarries::try_decode(&wire.encode_to_vec()).is_err());
        wire.admissions[absorbed].absorbed_place = Some(0);
        for count in [0, i64::MAX as u64 + 1] {
            wire.admissions[absorbed].rows = Some(count);
            assert!(GroupedExpiryCarries::try_decode(&wire.encode_to_vec()).is_err());
        }
    }

    #[test]
    fn grouped_measures_preserve_both_signed_extrema_and_reject_bad_widths_and_magnitudes() {
        let section = SectionKey { table: TableRef::new("app", "events"), generation: 1, identity: [2; 32] };
        let mut carries = GroupedExpiryCarries::default();
        let lower = i256::from_i128(i128::MIN);
        let upper = i256::from_i128(i128::MAX);
        for at in [0, 1] {
            let key = (section.clone(), ordered_place(b"home"), (Timestamp(-1), Version(at)), at == 1, None);
            carries.0.insert(key, WideSummary { rows: 1, length: 0, sums: vec![lower, upper] });
        }
        let bytes = carries.encode().unwrap();
        assert_eq!(GroupedExpiryCarries::try_decode(&bytes).unwrap().0, carries.0);
        let mut wire = proto::GroupedExpiryCarries::decode(bytes.as_slice()).unwrap();
        let one = i256::from_i128(1);
        for broken in [vec![0; 31], vec![0; 33], (lower - one).to_be_bytes().to_vec(), (upper + one).to_be_bytes().to_vec()] {
            wire.admissions[1].sums[0] = broken;
            assert!(GroupedExpiryCarries::try_decode(&wire.encode_to_vec()).is_err());
        }
        wire.admissions[1].sums = vec![upper.to_be_bytes().to_vec()];
        assert!(GroupedExpiryCarries::try_decode(&wire.encode_to_vec()).is_err());
        wire.admissions[1] = wire.admissions[0].clone();
        assert!(GroupedExpiryCarries::try_decode(&wire.encode_to_vec()).is_err());
    }

    #[test]
    fn grouped_compaction_keeps_each_origin_and_leaves_an_overflowing_run_intact() {
        let section = SectionKey { table: TableRef::new("app", "events"), generation: 1, identity: [2; 32] };
        let key = |version, origin| (section.clone(), ordered_place(b"home"), (Timestamp(5), Version(version)), false, origin);
        let absorbed = Some((0, 0));
        let mut carries = GroupedExpiryCarries::default();
        for (origin, first) in [(None, 2), (absorbed, i64::MAX)] {
            for (at, count) in [(1, first), (2, 1), (3, 1)] {
                carries.0.insert(key(at, origin), WideSummary { rows: i128::from(count), ..WideSummary::zero(0) });
            }
        }
        let original = carries.0.clone();
        carries.compact_below(Timestamp(5));
        assert_eq!(carries.0, original);
        carries.compact_below(Timestamp(6));
        assert_eq!(carries.0.len(), 4);
        assert_eq!(carries.0.get(&key(3, None)).unwrap().rows, 4);
        for at in 1..=3 {
            assert_eq!(carries.0.get(&key(at, absorbed)), original.get(&key(at, absorbed)));
        }
        let reopened = GroupedExpiryCarries::try_decode(&carries.encode().unwrap()).unwrap();
        assert_eq!(reopened.0, carries.0);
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

    /// A group keeps the bits of a NaN. The ordered form refuses most of them, so the checkpoint reads the retained form.
    #[test]
    fn a_checkpoint_keeps_the_group_of_every_nan() {
        struct Reading(u64);
        impl RowImage for Reading {
            fn place(&self) -> &[u8] { b"home" }
            fn id(&self) -> &[u8] { panic!("expiry summaries do not read row identities") }
            fn version(&self) -> VersionId { panic!("expiry summaries do not read row versions") }
            fn field(&self, _: &str) -> FieldValue<'_> { FieldValue::Float64(f64::from_bits(self.0)) }
        }
        let projection = Projection {
            kind: Kind::Ordered(Ordered::KeptTotal { group_by: vec!["group".into()] }),
            partitions: Vec::new(), filters: Vec::new(), typed_recipe: None, sums: Vec::new(),
        };
        let covered = BTreeSet::from(["subject".into()]);
        let admitted = AdmittedKeptTotal::admit(&projection, ErasedColumns::Columns(&covered)).unwrap();
        let section = SectionKey { table: TableRef::new("app", "events"), generation: 0, identity: projection.identity() };
        let mut carries = GroupedExpiryCarries::default();
        for bits in [0x7fff_ffff_ffff_ffff, 0x7ff0_0000_0000_0001, u64::MAX, f64::NAN.to_bits(), 1 << 63, 0] {
            let carry = admitted.contribution(&Reading(bits)).unwrap();
            let at = TimedCut { basis: Cut::new([4; 16], 1), system_time: Timestamp(10) };
            carries.admit(section.clone(), &carry, at, false).unwrap();
        }
        let read = GroupedExpiryCarries::try_decode(&carries.encode().unwrap()).unwrap();
        assert_eq!(read.0.len(), 6);
        assert_eq!(read.0, carries.0);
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

    /// No build hands a place over any more, but a stored head can name the origin of a residue.
    #[test]
    fn a_stored_residue_of_another_origin_is_summed_with_the_own_one() {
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
        let prefix = { let mut prefix = ordered_place(b"eu"); assert!(ordered_field(&FieldValue::Int64(7), &mut prefix)); prefix };
        let read = |head: &DbHead| head.grouped_carries_at(&section, &prefix, head.head(), Timestamp::MAX, 1).unwrap().0;

        let mut held = settle(settle(giver, b"eu", 1, 5), b"us", 2, 9);
        let ((of, group, at, live_erase, _), summary) = held.index.grouped_expiry_carries.0.iter()
            .find(|(key, _)| key.1.starts_with(&prefix)).map(|(key, summary)| (key.clone(), summary.clone())).unwrap();
        for place in [6, 9] {
            held.index_mut().grouped_expiry_carries.0.insert((of.clone(), group.clone(), at, live_erase, Some((1, place))), summary.clone());
        }
        assert_eq!((read(&held).rows, read(&held).sums), (3, vec![i256::from_i128(15)]), "each partial of the place counts");
        let reopened = DbHead::restore(&held.snapshots().unwrap(), &crate::catalog::roots::base_inventory()).unwrap();
        assert_eq!(read(&reopened), read(&held), "an absorbed residue survives its checkpoint");
    }
}
