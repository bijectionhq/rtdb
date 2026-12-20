//! Transaction blocks live inside the sealed head. Rebuild a replacement off to the
//! side so a failed decode or encode never installs a prefix of a rewrite.

use super::{InstantSeriesKey, InstantSeriesManifest, PersistedTimeSeriesBlock, invalid};
use rtdb_format::timeseries::{RoaringBitmap, VersionedRetractions};
use rtdb_typed::instant::Sample;
use rtdb_value::{coord::Version, error::Result, unit_digest::UnitDigest};
use std::collections::{BTreeMap, BTreeSet};

impl InstantSeriesManifest {
    /// The caller admits the cut and applies row labels before predecessor or horizon selection.
    /// A page summary never establishes that an individual attachment is closed.
    pub fn live_samples(
        &self, key: &InstantSeriesKey, at: Version, closed: impl Fn(&UnitDigest) -> bool,
    ) -> Result<BTreeMap<i64, (Version, Sample)>> {
        let mut live = BTreeMap::new();
        let Some(store) = self.series_store(key) else { return Ok(live) };
        for block in store.blocks().iter().filter(|block| block.created_at <= at) {
            for (slot, sample) in block.checked_samples()?.into_iter().enumerate() {
                if block.retractions.is_retracted_at(slot as u32, at) || sample.is_erased(&closed) {
                    continue;
                }
                if live.insert(sample.at_micros, (block.created_at, sample)).is_some() {
                    return Err(invalid("Two live samples share an instant in one series"));
                }
            }
        }
        Ok(live)
    }

    /// Legal holds read retained history, including masked starts (but
    /// never already erased data). A block outlives its feed interval.
    pub fn retained_samples(
        &self, units: &BTreeSet<Vec<u8>>, closed: impl Fn(&UnitDigest) -> bool, admission: &mut rtdb_catalog::Admission,
    ) -> Result<Vec<(Version, InstantSeriesKey, u64, Sample)>> {
        use rtdb_typed::instant::Op;
        let selected = |sample: &Sample| !sample.units.is_disjoint(units) && !sample.is_erased(&closed);
        let mut found = Vec::new();
        let mut blocks = BTreeMap::new();
        for (key, store) in &self.series {
            for block in store.blocks() {
                admission.charge(block.encoded_bytes.saturating_mul(3)
                    .saturating_add((block.row_count as u64).saturating_mul(256)))?;
                for sample in block.checked_samples()?.into_iter().filter(&selected) {
                    admission.charge(2 * (128 + key.place.len() + key.series_id.len()) as u64)?;
                    let address = (block.created_at, key.clone(), sample.at_micros);
                    if blocks.insert(address, found.len()).is_some() {
                        return Err(invalid("Duplicate retained series start at one version"));
                    }
                    found.push((block.created_at, key.clone(), 0, sample));
                }
            }
        }
        // Only the last Put of a surviving start is represented by its
        // block. Earlier identical Puts still have distinct edit identities.
        for (&version, edits) in &self.events {
            for (ordinal, edit) in edits.iter().rev() {
                let Op::Put(sample) = &edit.op else { continue };
                if !selected(sample) { continue; }
                let bytes = sample.units.iter().fold(256 + edit.place.len() + edit.series_id.len()
                    + sample.value.len() + sample.label.len(), |sum, unit| sum.saturating_add(64 + unit.len()));
                admission.charge(bytes as u64)?;
                let key = InstantSeriesKey::new(edit.table.table_ref(), edit.place.clone(), edit.series_id.clone());
                if let Some(index) = blocks.remove(&(version, key.clone(), sample.at_micros)) {
                    if &found[index].3 != sample {
                        return Err(invalid("Retained series event disagrees with its block"));
                    }
                    continue;
                }
                let ordinal = ordinal.checked_add(1).ok_or_else(|| invalid("Series hold ordinal overflow"))?;
                found.push((version, key, ordinal, sample.clone()));
            }
        }
        Ok(found)
    }

    pub fn rewrite_excluding(&self, closed: &BTreeSet<UnitDigest>) -> Result<Self> {
        if closed.is_empty() { return Ok(self.clone()); }
        let mut next = self.retain_samples(|sample| !sample.is_erased(|unit| closed.contains(unit)))?;
        next.purge_events(|unit| closed.contains(unit));
        Ok(next)
    }

    pub(crate) fn capped_valid_time(&self, limit: i64) -> Result<Self> {
        use rtdb_typed::instant::Op;
        let mut next = self.retain_samples(|sample| sample.at_micros <= limit)?;
        next.events.retain(|_, edits| {
            edits.retain_mut(|(_, edit)| match &mut edit.op {
                Op::Put(sample) => sample.at_micros <= limit,
                Op::Point(at) => *at <= limit,
                Op::Span { from, to } => {
                    if let Some(end) = limit.checked_add(1) {
                        *to = Some(to.unwrap_or(end).min(end));
                    }
                    *from <= limit
                }
            });
            !edits.is_empty()
        });
        Ok(next)
    }

    fn retain_samples(&self, keep: impl Fn(&Sample) -> bool) -> Result<Self> {
        let mut next = self.clone();
        for store in next.series.values_mut() {
            let mut retained = Vec::with_capacity(store.blocks.len());
            for block in std::mem::take(&mut store.blocks) {
                let samples = block.checked_samples()?;
                let mut slots = Vec::new();
                let mut survivors = Vec::new();
                for (slot, sample) in samples.into_iter().enumerate() {
                    if keep(&sample) {
                        slots.push(slot as u32);
                        survivors.push(sample);
                    }
                }
                if survivors.is_empty() { continue; }
                if survivors.len() == block.row_count {
                    retained.push(block);
                    continue;
                }
                let mut replacement = PersistedTimeSeriesBlock::from_samples(block.created_at, &survivors)?;
                // Deleting an earlier row moves every later bit, including sealed floor bits.
                let project = |bits: &RoaringBitmap| -> RoaringBitmap {
                    slots.iter().enumerate().filter_map(|(new, old)| bits.contains(*old).then_some(new as u32)).collect()
                };
                let mut masks = VersionedRetractions::new(project(block.retractions.base()));
                for (version, bits) in block.retractions.deltas() {
                    masks.record_delta(*version, project(bits));
                }
                replacement.retractions = masks;
                replacement.validate()?;
                retained.push(replacement);
            }
            store.blocks = retained;
        }
        next.series.retain(|_, store| !store.is_empty());
        Ok(next)
    }
}

impl PersistedTimeSeriesBlock {
    fn checked_samples(&self) -> Result<Vec<Sample>> {
        self.validate()?;
        let rows = self.samples()?;
        if rows.len() != self.row_count {
            return Err(invalid("Instant series row count differs from the decoded block"));
        }
        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::{InstantSeriesKey, InstantSeriesManifest, PersistedTimeSeriesBlock, Sample, UnitDigest, Version};
    use crate::{history::DbHead, persisted::timeseries_store::InstantSeriesDelta};
    use rtdb_typed::{instant::{Edit, Op}, model::TableName};
    use rtdb_value::{coord::{Cut, TimedCut}, error::Result, schema::Schema, timestamp::Timestamp};

    fn put(at: i64, byte: u8) -> Edit {
        let label = vec![byte];
        Edit {
            table: TableName::new("app", "samples").unwrap(), place: vec![1], series_id: vec![2],
            key_payload: vec![2], label: label.clone(),
            op: Op::Put(Sample {
                at_micros: at, value: vec![byte; 20], label,
                accepted_micros: Some(1), expires_micros: None, expires_after_micros: None,
                units: [vec![byte; 8], vec![99; 8]].into(),
            }),
        }
    }

    #[test]
    fn held_series_history_unifies_blocks_with_events_and_keeps_each_distinct_put() -> Result<()> {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_typed::{judge::held_copy, submit::{Hold, HoldAt}};
        use rtdb_value::coord::DatabaseId;

        let first = put(1, 1);
        let mut history = InstantSeriesManifest::replay(&[
            InstantSeriesDelta::Transaction {
                version: Version(1), registrations: vec![first.table.table_ref()],
                edits: vec![first.clone(), first.clone(), put(2, 1), put(3, 2)], closed_units: Default::default(),
            },
            InstantSeriesDelta::Transaction {
                version: Version(2), registrations: vec![], edits: vec![put(1, 3)], closed_units: Default::default(),
            },
        ])?;
        let mut admission = rtdb_catalog::Admission::read(&MemoryBudget::new(1 << 20))?;
        let units = [vec![99; 8]].into();
        let held = history.retained_samples(&units, |unit| *unit == UnitDigest::of(&[2; 8]), &mut admission)?;
        assert_eq!(held.len(), 4);
        let hold = Hold { id: vec![4], at: HoldAt::Source };
        let mut ids = std::collections::BTreeSet::new();
        for (version, key, ordinal, sample) in held {
            let item = sample.hold_version(&first.table, &key.place, &key.series_id, version.0, ordinal,
                DatabaseId([7; 16]), Some("label".into())).unwrap();
            let row = item.source.row.as_ref().unwrap();
            assert_eq!(row.valid.from, sample.at_micros);
            assert_eq!(row.units, sample.units);
            let copy = held_copy(&hold, &item.source, row, &units, Some(item.database));
            assert!(ids.insert(copy.id));
        }
        // The feed may forget the earlier same-turn Put. The retracted
        // block at version one still belongs to this retained history.
        history.compact_through(Version(2));
        let retained = history.retained_samples(&[vec![1; 8]].into(), |_| false, &mut admission)?;
        assert_eq!(retained.len(), 2);
        let mut corrupt = history;
        corrupt.series.values_mut().next().unwrap().blocks[0].row_count += 1;
        assert!(corrupt.retained_samples(&units, |_| false, &mut admission).is_err());
        Ok(())
    }

    #[test]
    fn erased_replacement_keeps_its_point_retraction_across_checkpoint_and_fork() -> Result<()> {
        let a = put(1, 1);
        let key = InstantSeriesKey::new(a.table.table_ref(), a.place.clone(), a.series_id.clone());
        let closed = [UnitDigest::of(&[4; 8])].into();
        let log = [
            InstantSeriesDelta::Transaction {
                version: Version(1), registrations: vec![key.table.clone()],
                edits: vec![a, put(2, 2), put(3, 3)], closed_units: Default::default(),
            },
            InstantSeriesDelta::Transaction {
                version: Version(2), registrations: vec![], edits: vec![put(2, 4)], closed_units: Default::default(),
            },
            InstantSeriesDelta::Transaction {
                version: Version(3), registrations: vec![], edits: vec![], closed_units: closed,
            },
        ];
        let before = InstantSeriesManifest::replay(&log[..2])?;
        let visible = before.live_samples(&key, Version(2), |unit| *unit == UnitDigest::of(&[4; 8]))?;
        assert_eq!(visible.range(..=2).next_back().unwrap().0, &1);
        assert_eq!(visible[&3].1.label, vec![3]);
        let mut replica = InstantSeriesManifest::decode_standalone(&before.encode_standalone()?)?;
        replica.apply_delta(&InstantSeriesDelta::try_decode(&log[2].encode()?)?)?;
        assert_eq!(replica, InstantSeriesManifest::replay(&log)?);
        assert_eq!(replica.live_samples(&key, Version(1), |_| false)?[&2].1.label, vec![2]);
        replica.compact_through(Version(2));
        let head = DbHead::genesis([1; 16]).advance(TimedCut {
            basis: Cut::new([1; 16], 3), system_time: Timestamp(3),
        })?.with_instant_series(replica);
        let reopened = DbHead::restore(&head.snapshots()?, &crate::catalog::roots::base_inventory())?;
        let mut child = reopened.instant_series().through(Version(2));
        child.rewind(Version(2));
        assert_eq!(child.live_samples(&key, Version(2), |_| false)?, visible);
        assert_eq!(child.series[&key].blocks().len(), 1);
        Ok(())
    }

    #[test]
    fn partial_rewrite_moves_floor_and_suffix_bits_and_fails_atomically() -> Result<()> {
        let edit = put(0, 0);
        let key = InstantSeriesKey::new(edit.table.table_ref(), edit.place, edit.series_id);
        let samples: Vec<_> = (1..=4).map(|i| match put(i, i as u8).op {
            Op::Put(sample) => sample,
            _ => unreachable!(),
        }).collect();
        let mut block = PersistedTimeSeriesBlock::from_samples(Version(1), &samples)?;
        block.retractions.record_delta(Version(2), [1].into_iter().collect());
        block.retractions.record_delta(Version(3), [3].into_iter().collect());
        block.compact_through(Version(2));
        let mut source = InstantSeriesManifest::default();
        source.series.entry(key.clone()).or_default().append_entry(block)?;
        let closed = [UnitDigest::of(&[1; 8])].into();
        let clean = source.rewrite_excluding(&closed)?;
        assert_eq!(clean.series[&key].blocks()[0].samples()?, samples[1..]);
        for cut in [Version(2), Version(3)] {
            assert_eq!(clean.live_samples(&key, cut, |_| false)?,
                source.live_samples(&key, cut, |unit| closed.contains(unit))?);
        }
        assert_eq!(clean.live_samples(&key, Version(3), |_| false)?.keys().copied().collect::<Vec<_>>(), [3]);
        assert_eq!(clean.rewrite_excluding(&closed)?, clean);
        let mut broken = source.series[&key].blocks()[0].clone();
        broken.row_count += 1;
        source.series.get_mut(&key).unwrap().blocks.push(broken);
        let original = source.clone();
        assert!(source.rewrite_excluding(&closed).is_err());
        assert_eq!(source, original);
        Ok(())
    }
}
