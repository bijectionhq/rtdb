//! Random histories of a table's series, folded by production and by the Lean model side by side.
//!
//! The model is `RTDB.Erase.SeriesInstant` as Lean writes it: `reduce`, `write`, `seal`, `rewind` and `scan`, with no
//! bitmap, block or index. This is the test of the owed premise X-33 of `spec/rtdb.allium`: after every step both show the
//! same samples at every retained cut, by the masks of each block and by the cursor that reads use.

use super::{InstantSeriesDelta, InstantSeriesKey, InstantSeriesManifest, sample_retention::Cursor};
use rtdb_format::zone_map::ZoneMapQuery;
use rtdb_schema::instant::Sample;
use rtdb_series::instant::{Edit, Op, Reduction};
use rtdb_typed_model::read::series::Seek;
use rtdb_budget::workspace::Workspace;
use rtdb_schema::model::TableName;
use rtdb_storage_encoding::coord::Version;
use rtdb_value::error::Result;
use std::collections::BTreeMap;

const SERIES: [u8; 2] = [2, 3];
const STARTS: [i64; 9] = [i64::MIN, -3, -2, -1, 0, 1, 2, 3, i64::MAX];

/// Lean `Slot`. The row carries the version that created it, as `Packed.stamp` does.
struct Slot {
    row: (Version, Sample),
    born: u64,
    base: bool,
    bits: Vec<u64>,
}

impl Slot {
    /// Lean `Slot.openAt`.
    fn open_at(&self, cut: u64) -> bool { self.born <= cut && !self.base && !self.bits.iter().any(|at| *at <= cut) }
}

/// Lean `covers`.
fn covers(start: i64, op: &Op) -> bool {
    match op {
        Op::Put(row) => row.at_micros == start,
        Op::Point(at) => *at == start,
        Op::Span { from, to } => *from <= start && to.is_none_or(|end| start < end),
    }
}

/// The slots of each start of each series.
#[derive(Default)]
struct Model(BTreeMap<(u8, i64), Vec<Slot>>);

impl Model {
    /// Lean `write`: a commit that covers the start hides the slots there, and what it leaves there becomes a new one.
    fn write(&mut self, version: u64, edits: &[(u8, Op)]) {
        for series in SERIES {
            for start in STARTS {
                let ops = || edits.iter().filter(|(of, op)| *of == series && covers(start, op)).map(|(_, op)| op);
                let Some(last) = ops().last() else { continue };
                let slots = self.0.entry((series, start)).or_default();
                for slot in slots.iter_mut() { slot.bits.push(version); }
                if let Op::Put(row) = last {
                    slots.push(Slot { row: (Version(version), row.clone()), born: version, base: false, bits: Vec::new() });
                }
            }
        }
    }

    /// Lean `seal`.
    fn seal(&mut self, floor: u64) {
        for slot in self.0.values_mut().flatten() {
            slot.base |= slot.bits.iter().any(|at| *at <= floor);
            slot.bits.retain(|at| *at > floor);
        }
    }

    /// Lean `rewind`.
    fn rewind(&mut self, cap: u64) {
        for slots in self.0.values_mut() {
            slots.retain(|slot| slot.born <= cap);
            for slot in slots { slot.bits.retain(|at| *at <= cap); }
        }
    }

    /// Lean `scan` at every start of one series.
    fn scan(&self, series: u8, cut: u64) -> Vec<(Version, Sample)> {
        STARTS.iter().flat_map(|start| self.0.get(&(series, *start)))
            .flat_map(|slots| slots.iter().filter(move |slot| slot.open_at(cut)).map(|slot| slot.row.clone()))
            .collect()
    }
}

struct Random(u64);

impl Random {
    fn below(&mut self, bound: usize) -> usize {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        ((self.0 >> 33) % bound as u64) as usize
    }

    /// A position in `low..=high`.
    fn between(&mut self, low: u64, high: u64) -> u64 { low + self.below((high - low + 1) as usize) as u64 }

    fn op(&mut self, version: u64, ordinal: usize) -> Op {
        let start = STARTS[self.below(STARTS.len())];
        match self.below(8) {
            0..5 => Op::Put(Sample {
                at_micros: start, value: [&version.to_be_bytes()[..], &[ordinal as u8]].concat(), label: vec![7],
                accepted_micros: Some(version as i64), expires_micros: None, expires_after_micros: None,
                units: [vec![1; 8]].into(),
            }),
            5 | 6 => Op::Point(start),
            _ => {
                let end = STARTS[self.below(STARTS.len())];
                Op::Span { from: start, to: (start < end).then_some(end) }
            }
        }
    }
}

fn table() -> TableName { TableName::new("app", "samples").unwrap() }

fn commit(version: u64, edits: &[(u8, Op)]) -> InstantSeriesDelta {
    InstantSeriesDelta {
        version: Version(version), registrations: vec![table().table_ref()],
        edits: edits.iter().map(|(series, op)| Edit {
            table: table(), place: vec![1], series_id: vec![*series], op: op.clone(), key_payload: vec![1], label: vec![7],
        }).collect(),
    }
}

/// What the masks of the blocks leave open at `cut`, in the order of the starts.
fn by_masks(manifest: &InstantSeriesManifest, key: &InstantSeriesKey, cut: Version) -> Result<Vec<(Version, Sample)>> {
    let mut open = Vec::new();
    let admitted = manifest.check_retained_version(cut)?;
    for block in manifest.series_store(key).into_iter().flat_map(|store| store.blocks().iter()) {
        if block.created_at > cut { continue; }
        let mask = block.retractions.at(admitted).all();
        for (slot, row) in (0u32..).zip(block.versioned_samples(|_| Ok(()))?) {
            assert_eq!(mask.contains(slot), block.retractions.at(admitted).hides(slot), "one row and the whole mask");
            if !mask.contains(slot) { open.push(row); }
        }
    }
    open.sort_by_key(|(_, row)| row.at_micros);
    Ok(open)
}

/// What the cursor of a read finds at each start and on a walk over all of them.
fn by_cursor(manifest: &InstantSeriesManifest, key: &InstantSeriesKey, cut: Version) -> Result<[Vec<(Version, Sample)>; 3]> {
    let mut found = [Vec::new(), Vec::new(), Vec::new()];
    let Some(store) = manifest.series_store(key) else { return Ok(found) };
    let (zones, none) = (ZoneMapQuery::unrestricted(), Reduction::default());
    let (mut scratch, mut budget) = (0, Workspace::unlimited());
    let mut cursor = Cursor::new(store, manifest.check_retained_version(cut)?, &zones);
    let [forward, backward, walk] = &mut found;
    for start in STARTS {
        for (reverse, rows) in [(false, &mut *forward), (true, &mut *backward)] {
            let row = cursor.seek(&none, start, start, reverse, &mut scratch, &mut budget)?;
            rows.extend(row.map(|(version, row)| (version, row.clone())));
        }
    }
    let mut from = Some(i64::MIN);
    while let Some(low) = from {
        let row = cursor.seek(&none, low, i64::MAX, false, &mut scratch, &mut budget)?.map(|(version, row)| (version, row.clone()));
        from = row.as_ref().and_then(|(_, row)| row.at_micros.checked_add(1));
        walk.extend(row);
    }
    Ok(found)
}

fn agree(manifest: &InstantSeriesManifest, model: &Model, floor: u64, head: u64, seed: u64) -> Result<()> {
    for series in SERIES {
        let key = InstantSeriesKey::new(table().table_ref(), vec![1], vec![series]);
        for cut in floor..=head {
            let expected = model.scan(series, cut);
            assert!(expected.is_sorted_by(|a, b| a.1.at_micros < b.1.at_micros), "one sample stands at a start");
            assert_eq!(by_masks(manifest, &key, Version(cut))?, expected, "seed {seed}, series {series}, cut {cut}");
            for found in by_cursor(manifest, &key, Version(cut))? {
                assert_eq!(found, expected, "seed {seed}, series {series}, cut {cut}");
            }
        }
    }
    Ok(())
}

#[test]
fn the_fold_of_a_series_shows_what_the_model_shows_at_every_retained_cut() -> Result<()> {
    for seed in 0..48 {
        let mut random = Random(seed);
        let (mut manifest, mut model) = (InstantSeriesManifest::new(), Model::default());
        let (mut floor, mut head) = (0, 0);
        let mut log = Vec::new();
        for _ in 0..20 {
            match random.below(10) {
                0..7 => {
                    head += random.between(1, 2);
                    let edits = (0..random.between(1, 4) as usize)
                        .map(|ordinal| (SERIES[random.below(SERIES.len())], random.op(head, ordinal))).collect::<Vec<_>>();
                    let delta = commit(head, &edits);
                    manifest.apply_delta(&delta)?;
                    model.write(head, &edits);
                    log.push((head, Some(delta)));
                }
                7 => {
                    floor = random.between(floor, head);
                    manifest.compact_through(Version(floor))?;
                    model.seal(floor);
                    log.push((floor, None));
                }
                8 => {
                    head = random.between(floor, head);
                    manifest.rewind(Version(head))?;
                    model.rewind(head);
                    log.retain(|(at, _)| *at <= head);
                }
                _ if manifest.is_empty() => {}
                _ => manifest = InstantSeriesManifest::decode_standalone(&manifest.encode_standalone()?)?,
            }
            agree(&manifest, &model, floor, head, seed)?;
        }
        // The log without what a restore undid gives the same history.
        let mut replayed = InstantSeriesManifest::new();
        for (at, delta) in &log {
            match delta {
                Some(delta) => replayed.apply_delta(delta)?,
                None => replayed.compact_through(Version(*at))?,
            }
        }
        agree(&replayed, &model, floor, head, seed)?;
    }
    Ok(())
}
