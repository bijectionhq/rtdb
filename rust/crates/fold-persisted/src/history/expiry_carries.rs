use std::collections::{BTreeMap, BTreeSet};

use arrow_buffer::i256;
use prost::Message;
use rtdb_index::{
    kept_total::{KeptContribution, KeptEvent},
    projection::Projection,
    section::{SectionKey, WideSummary},
};
use rtdb_value::{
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

type Admission = (SectionKey, Vec<u8>, Timestamp);

/// Payload-free expiry residues, indexed by section, ordered place-and-group, and settlement time.
#[derive(Clone, Debug, Default)]
pub(crate) struct GroupedExpiryCarries(Map<Admission, WideSummary>);

impl GroupedExpiryCarries {
    pub(crate) fn is_empty(&self) -> bool { self.0.is_empty() }

    fn admit(&mut self, section: SectionKey, carry: &KeptContribution, at: Timestamp) -> Result<()> {
        let key = (section, carry.group().to_vec(), at);
        let sum = carry.summary();
        let added = WideSummary { rows: sum.rows, length: 0, sums: sum.sums.iter().copied().map(i256::from_i128).collect() };
        let summary = match self.0.get(&key) {
            Some(held) => combine(held, &added)?,
            None => added,
        };
        self.0.insert(key, summary);
        Ok(())
    }

    pub(crate) fn through(&self, through: Timestamp) -> Self {
        Self(self.0.iter().filter(|((_, _, at), _)| *at <= through)
            .map(|(key, summary)| (key.clone(), summary.clone())).collect())
    }

    pub(crate) fn compact_below(&mut self, floor: Timestamp) {
        let groups: BTreeSet<_> = self.0.iter().filter(|((_, _, at), _)| *at < floor)
            .map(|((section, group, _), _)| (section.clone(), group.clone())).collect();
        for (section, group) in groups {
            let start = (section.clone(), group.clone(), Timestamp::MIN);
            let end = (section, group, floor);
            let mut admissions = self.0.range(start..end);
            let Some((first_key, first)) = admissions.next() else { continue; };
            let mut keys = vec![first_key.clone()];
            let Ok(summary) = admissions.try_fold(first.clone(), |total, (key, next)| {
                keys.push(key.clone());
                combine(&total, next)
            })
            else { continue; };
            if keys.len() < 2 { continue; }
            let newest = keys.pop().expect("multiple group admissions");
            for key in keys { self.0.remove(&key); }
            self.0.insert(newest, summary);
        }
    }

    pub(crate) fn validate(&self, through: Timestamp) -> Result<()> {
        if self.is_empty() || self.0.iter().any(|((_, _, at), _)| *at > through) {
            return Err(invalid("Grouped expiry carry admissions must belong to the checkpoint's cut"));
        }
        Ok(())
    }
}

fn combine(left: &WideSummary, right: &WideSummary) -> Result<WideSummary> {
    if left.sums.len() != right.sums.len() {
        return Err(invalid("A grouped expiry carry changes its section's measure width"));
    }
    let rows = left.rows.checked_add(right.rows).ok_or_else(|| invalid("Grouped expiry count overflow"))?;
    // Both sides are sums of signed 128-bit coefficients from at most rows input events.
    Ok(WideSummary { rows, length: 0, sums: left.sums.iter().zip(&right.sums).map(|(a, b)| *a + *b).collect() })
}

fn invalid(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, message)
}

impl Schema for GroupedExpiryCarries {
    const NAME: &'static str = GROUPED_EXPIRY_CARRIES_NAME;
    const ID: SchemaId = GROUPED_EXPIRY_CARRIES_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let admissions = self.0.iter().map(|((section, group, at), summary)| proto::grouped_expiry_carries::Admission {
            schema: section.table.schema.clone(),
            table: section.table.table.clone(),
            projection: section.identity.to_vec(),
            generation: section.generation,
            ordered_group: group.clone(),
            admitted_micros: at.0,
            rows: summary.rows as u64,
            sums: summary.sums.iter().map(|sum| sum.to_be_bytes().to_vec()).collect(),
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
            let key = (section, admission.ordered_group, Timestamp(admission.admitted_micros));
            if carries.0.insert(key, WideSummary { rows, length: 0, sums }).is_some() {
                return Err(invalid("A grouped expiry checkpoint admits the same group and time twice"));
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
            || !carry.expiry_folded() || carry.projection() != event.projection
            || Projection::is_expiry_folded_count(&event.projection)
            || !split_ordered_place(carry.group()).is_some_and(|(place, _)| place == event.place)
            || !self.table(&event.table).is_some_and(|definition| definition.generation == event.generation)
        {
            return Err(invalid("An expiry carry does not match its event's admitted section and place"));
        }
        self.settle_kept(event, floor, |section| {
            let mut next = self.clone();
            next.index_mut().grouped_expiry_carries.admit(section.clone(), carry, at)?;
            Ok(next)
        })
    }

    /// This owner's visible residue in one section and ordered prefix at a retained cut.
    pub fn grouped_expiry_summary(
        &self, section: &SectionKey, prefix: &[u8], through: Timestamp, measure_count: usize,
    ) -> Result<WideSummary> {
        let start = (section.clone(), prefix.to_vec(), Timestamp::MIN);
        self.index.grouped_expiry_carries.0.range(start..)
            .take_while(|((held, group, _), _)| held == section && group.starts_with(prefix))
            .filter(|((_, _, at), _)| *at <= through)
            .try_fold(WideSummary::zero(measure_count), |total, (_, next)| combine(&total, next))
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
        coord::{Cut, TimedCut},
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
        head = advance(&head, 1, 10).settle_expiry_contribution(&event(1, 1), &old, Timestamp(10), Timestamp::MIN).unwrap();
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
        let read = |head: &DbHead, group, at| head.grouped_expiry_summary(&section, &prefix(group), Timestamp(at), 1).unwrap();
        let wide = read(&head, 7, 20);
        assert_eq!(wide.rows, 2);
        assert_eq!(wide.sums, vec![i256::from_i128(max) + i256::from_i128(max)]);
        assert_eq!(read(&head, 7, 30).sums, vec![i256::from_i128(max)]);
        assert_eq!(read(&head, 8, 29).rows, 0);

        let capped = head.index.grouped_expiry_carries.through(Timestamp(20));
        assert_eq!(capped.0.len(), 2);
        let compacted = head.compact_expiry_carries(Timestamp(30));
        assert_eq!(compacted.index.grouped_expiry_carries.0.len(), 3);
        assert_eq!(read(&compacted, 7, 20), wide);
        let checkpoint = compacted.snapshots().unwrap();
        let reopened = DbHead::restore(&checkpoint, &crate::catalog::roots::host_inventory()).unwrap();
        let replayed = reopened.settle_expiry_contribution(&event(4, 3), &refund, Timestamp(30), Timestamp(30)).unwrap();
        assert_eq!(read(&replayed, 7, 30), read(&head, 7, 30));
        assert_eq!(read(&replayed, 8, 30).rows, 1);
    }
}
