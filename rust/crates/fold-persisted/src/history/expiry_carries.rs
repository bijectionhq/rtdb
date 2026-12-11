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

type Admission = (SectionKey, Vec<u8>, (Timestamp, Version), bool);

/// Payload-free residues, indexed by section, ordered place-and-group, and settlement coordinate.
#[derive(Clone, Debug, Default)]
pub(crate) struct GroupedExpiryCarries(Map<Admission, WideSummary>);

impl GroupedExpiryCarries {
    pub(crate) fn is_empty(&self) -> bool { self.0.is_empty() }

    fn admit(&mut self, section: SectionKey, carry: &KeptContribution, at: TimedCut, live_erase: bool) -> Result<()> {
        let key = (section, carry.group().to_vec(), (at.system_time, at.basis.version()), live_erase);
        let sum = carry.summary();
        let added = WideSummary { rows: sum.rows, length: 0, sums: sum.sums.iter().copied().map(i256::from_i128).collect() };
        let summary = match self.0.get(&key) {
            Some(held) => held.add_expiry(&added)?,
            None => added,
        };
        self.0.insert(key, summary);
        Ok(())
    }

    pub(crate) fn through(&self, cut: TimedCut) -> Self {
        let through = (cut.system_time, cut.basis.version());
        Self(self.0.iter().filter(|((_, _, at, _), _)| *at <= through)
            .map(|(key, summary)| (key.clone(), summary.clone())).collect())
    }

    pub(crate) fn compact_below(&mut self, floor: Timestamp) {
        let groups: BTreeSet<_> = self.0.iter().filter(|((_, _, at, live_erase), _)| !live_erase && at.0 < floor)
            .map(|((section, group, _, _), _)| (section.clone(), group.clone())).collect();
        for (section, group) in groups {
            let start = (section.clone(), group.clone(), (Timestamp::MIN, Version(0)), false);
            let end = (section, group, (floor, Version(0)), false);
            let mut admissions = self.0.range(start..end).filter(|((_, _, _, live_erase), _)| !live_erase);
            let Some((first_key, first)) = admissions.next() else { continue; };
            let mut keys = vec![first_key.clone()];
            let Ok(summary) = admissions.try_fold(first.clone(), |total, (key, next)| {
                keys.push(key.clone());
                total.add_expiry(next)
            })
            else { continue; };
            if keys.len() < 2 { continue; }
            let newest = keys.pop().expect("multiple group admissions");
            for key in keys { self.0.remove(&key); }
            self.0.insert(newest, summary);
        }
    }

    pub(crate) fn validate(&self, cut: TimedCut) -> Result<()> {
        let through = (cut.system_time, cut.basis.version());
        if self.is_empty() || self.0.iter().any(|((_, _, at, _), _)| *at > through) {
            return Err(invalid("Grouped expiry carry admissions must belong to the checkpoint's cut"));
        }
        Ok(())
    }
}

fn invalid(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, message)
}

impl Schema for GroupedExpiryCarries {
    const NAME: &'static str = GROUPED_EXPIRY_CARRIES_NAME;
    const ID: SchemaId = GROUPED_EXPIRY_CARRIES_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let admissions = self.0.iter().map(|((section, group, (time, version), live_erase), summary)| proto::grouped_expiry_carries::Admission {
            schema: section.table.schema.clone(),
            table: section.table.table.clone(),
            projection: section.identity.to_vec(),
            generation: section.generation,
            ordered_group: group.clone(),
            admitted_micros: time.0,
            admitted_version: Some(version.0),
            rows: summary.rows as u64,
            sums: summary.sums.iter().map(|sum| sum.to_be_bytes().to_vec()).collect(),
            live_erase: *live_erase,
        }).collect();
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
            let key = (section, admission.ordered_group, (Timestamp(admission.admitted_micros), version), admission.live_erase);
            if carries.0.insert(key, WideSummary { rows, length: 0, sums }).is_some() {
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
        let at = self.head().system_time;
        if ended_at > at || event.version.0 >= ended_at.0 || event.unexpired_at(ended_at.0)
            || !carry.expiry_folded()
            || Projection::is_expiry_folded_count(&event.projection)
        {
            return Err(invalid("An expiry carry must name an elapsed predecessor and a grouped expiry projection"));
        }
        self.settle_grouped_contribution(event, carry, floor, false)
    }

    pub fn settle_erased_contribution(&self, event: &KeptEvent, carry: &KeptContribution, floor: Timestamp) -> Result<Self> {
        let at = self.head().system_time;
        if event.version.0 >= at.0 || !event.unexpired_at(at.0) || carry.expiry_folded() {
            return Err(invalid("A live erase carry must name an unexpired predecessor"));
        }
        self.settle_grouped_contribution(event, carry, floor, true)
    }

    fn settle_grouped_contribution(
        &self, event: &KeptEvent, carry: &KeptContribution, floor: Timestamp, live_erase: bool,
    ) -> Result<Self> {
        if carry.projection() != event.projection
            || !split_ordered_place(carry.group()).is_some_and(|(place, _)| place == event.place)
            || !self.table(&event.table).is_some_and(|definition| definition.generation == event.generation)
        {
            return Err(invalid("A grouped carry does not match its event's admitted section and place"));
        }
        let at = self.head();
        self.settle_kept(event, floor, |section| {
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
        let start = (section.clone(), prefix.to_vec(), (Timestamp::MIN, Version(0)), false);
        self.index.grouped_expiry_carries.0.range(start..)
            .take_while(|((held, group, _, _), _)| held == section && group.starts_with(prefix))
            .filter(|((_, _, at, _), _)| *at <= through)
            .try_fold((WideSummary::zero(measure_count), None), |(total, boundary), ((_, _, at, _), next)| {
                if at.0 < valid_until {
                    Ok((total.add_expiry(next)?, boundary))
                } else {
                    Ok((total, boundary.into_iter().chain([at.0]).min()))
                }
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_index::{
        kept_total::{ErasedColumns, KeptTotal},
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
            partitions: Vec::new(), filters: Vec::new(), backfills: None, sums: Vec::new(),
        };
        let covered = BTreeSet::from(["subject".into()]);
        let admitted = KeptTotal::admit(&projection, ErasedColumns::Columns(&covered)).unwrap();
        let mut head = DbHead::genesis(database)
            .define(table.clone(), crate::meta::BranchTable::default(), Timestamp::MIN).unwrap();
        let section = SectionKey { table: table.clone(), generation: head.table(&table).unwrap().generation, identity: projection.identity() };
        let carry = admitted.contribution(&EventRow { place: b"home", group: 7, amount: 0 }).unwrap();
        for (position, time, row) in [(1, 10, [1; 16]), (2, 20, [2; 16]), (3, 30, [3; 16])] {
            head = head.advance(TimedCut { basis: Cut::new(database, position), system_time: Timestamp(time) }).unwrap();
            let event = KeptEvent {
                database, ended_at: position, owner: 0, table: table.clone(), generation: section.generation,
                projection: section.identity, place: b"home".to_vec(), row, version: (1, 0), deadline: None,
            };
            head = head.settle_erased_contribution(&event, &carry, Timestamp::MIN).unwrap()
                .settle_erased_contribution(&event, &carry, Timestamp::MIN).unwrap();
        }
        let checkpoint = head.compact_expiry_carries(Timestamp(30)).snapshots().unwrap();
        let reopened = DbHead::restore(&checkpoint, &crate::catalog::roots::host_inventory()).unwrap();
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
            partitions: Vec::new(), filters: Vec::new(), backfills: None,
            sums: vec![SumColumn::Decimal { column: "amount".into(), precision: 38, scale: 0 }],
        };
        assert!(KeptTotal::admit(&projection, ErasedColumns::WholeRow).is_err());
        let covered = BTreeSet::from(["subject".into()]);
        let admitted = KeptTotal::admit(&projection, ErasedColumns::Columns(&covered)).unwrap();
        let mut head = DbHead::genesis(database)
            .define(table.clone(), crate::meta::BranchTable::default(), Timestamp::MIN).unwrap();
        let section = SectionKey { table: table.clone(), generation: head.table(&table).unwrap().generation, identity: projection.identity() };
        let event = |position, group| KeptEvent {
            database, ended_at: position, owner: 0, table: table.clone(), generation: section.generation,
            projection: section.identity, place: b"home".to_vec(), row: [group; 16],
            version: (1, 0), deadline: Some(5),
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
        let child = DbHead::fork_child(&head, database, child_id, 3, Some(cut(1, 20)), crate::catalog::publish::ForkEdge {
            predecessor: rtdb_value::coord::SpaceId([6; 32]), through: Version(3), evidence: [7; 32],
        }, crate::meta::HeadLimits::default()).unwrap();
        let inherited_cut = TimedCut { basis: Cut::new(child_id, 1), system_time: Timestamp(20) };
        assert_eq!(read(&child, 7, inherited_cut).rows, 1);
        assert_eq!(read(&child, 7, child.head()).sums, vec![i256::from_i128(max)]);
        let compacted = head.compact_expiry_carries(Timestamp(30));
        assert_eq!(compacted.index.grouped_expiry_carries.0.len(), 3);
        assert_eq!(read(&compacted, 7, cut(2, 20)), wide);
        let checkpoint = compacted.snapshots().unwrap();
        let reopened = DbHead::restore(&checkpoint, &crate::catalog::roots::host_inventory()).unwrap();
        let replayed = reopened.settle_expiry_contribution(&event(4, 3), &refund, Timestamp(30), Timestamp(30)).unwrap();
        assert_eq!(read(&replayed, 7, cut(3, 30)), read(&head, 7, cut(3, 30)));
        assert_eq!(read(&replayed, 8, cut(3, 30)).rows, 1);
    }
}
