//! A guard decides over the rows that an index seek finds. A row that a seek misses lets two conflicting commits both stand.
//!
//! Each schedule writes a random history: puts with units, expiries and valid times, deletes, erases of a unit, sweeps,
//! flushes, compactions and restores. Between them it asks random guards. The answer of each guard is compared with the
//! same predicate over a scan of the whole table, which reads every stored key and no index.
//!
//! What it leaves out: tables with a scope label or a placement, guards over a registry, sealed witnesses,
//! forks, and two submissions decided in one batch.

use std::collections::BTreeMap;

use rtdb_read::filter::{Column, Compare, Filter, Predicate, ValidSelect};
use rtdb_schema::model::{Defined, IndexDef, IndexKind, Row, TableDef, Value as CellValue};

use super::*;

/// Every expiry and valid time is a multiple of this. The clock stands between two of them, so no answer turns on a tie.
const TICK: i64 = 1_000_000;
const PLACES: [&[u8]; 5] = [ADAPTER_PLACE, b"team", b"team\0east", b"team\0west", b"teams"];
const IDS: [&[u8]; 4] = [b"a", b"b", b"c", b"d"];
const VALUES: [&[u8]; 3] = [b"red", b"green", b"blue"];

struct Draw(u64);

impl Draw {
    fn below(&mut self, bound: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((mixed ^ (mixed >> 31)) % bound as u64) as usize
    }

    fn one<T: Copy>(&mut self, of: &[T]) -> T { of[self.below(of.len())] }
}

/// The rows a scan shows at one commit, and the time a guard with this basis reads them at.
struct Shown {
    position: u64,
    time: i64,
    rows: Vec<Row>,
}

impl Shown {
    fn selected(&self, predicate: &Predicate, live_at: Option<i64>) -> Vec<&Row> {
        self.rows.iter().filter(|row| live_at.is_none_or(|time| row.live_at(time)) && predicate.matches(row)).collect()
    }
}

fn differ(before: &[&Row], after: &[&Row]) -> bool {
    before.iter().any(|row| !after.contains(row)) || after.iter().any(|row| !before.contains(row))
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Verdict {
    Holds,
    Fails,
    Unjudged,
}

struct Schedule {
    cell: Cell,
    writer: WriterCore,
    epoch: u64,
    definition: TableDef,
    draw: Draw,
    retry: u128,
    serial: i64,
    clock: i64,
    /// How often each unit was erased. An erased unit is closed, so a put carries its next name.
    erased: [u32; 3],
    shown: Vec<Shown>,
    /// A guard with an older basis may fail for an erase, a sweep, a compaction or a restore that no predicate names.
    settled: u64,
    /// The commits a restore can go back to.
    kept: Vec<Timestamp>,
    asked: BTreeMap<String, [usize; 3]>,
}

impl Schedule {
    async fn new(seed: u64, valid_time: bool) -> Self {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let mut definition = adapter_definition();
        definition.expires = true;
        definition.valid_mode = valid_time.into();
        definition.indexes.push(IndexDef { name: "by_value".into(), kind: IndexKind::Ordered { columns: vec!["value".into()] } });
        let clock = TICK / 2;
        cell.at(clock);
        let mut schedule = Self {
            cell, writer, epoch, definition: definition.clone(), draw: Draw(seed), retry: 0, serial: 0, clock, erased: [0; 3],
            shown: Vec::new(), settled: 0, kept: Vec::new(), asked: BTreeMap::new(),
        };
        schedule.write(vec![adapter::Mutation::Define(definition)]).await;
        schedule
    }

    fn request(&mut self, guards: Vec<Guard>, ops: Vec<adapter::Mutation>) -> adapter::Submit {
        self.retry += 1;
        let mut request = submission(&self.cell, &self.writer, 1, guards, ops);
        request.retry_key = rtdb_domain::retry_identity::RetryIdentity::perpetual(self.retry.to_be_bytes()).unwrap();
        request
    }

    async fn write(&mut self, ops: Vec<adapter::Mutation>) {
        let request = self.request(Vec::new(), ops);
        let applied = submit(&mut self.writer, self.epoch, request).await;
        assert!(matches!(applied.adapter, Some(Evidence::Applied { .. } | Evidence::Validated { .. })), "{applied:?}");
        if matches!(applied.adapter, Some(Evidence::Applied { .. })) {
            self.kept.push(applied.system_time);
        }
        self.look().await;
    }

    /// Every version the table shows at the head, by a scan of all its stored keys.
    async fn scan(&self) -> Vec<Row> {
        use rtdb_catalog::{Limits, UnpublishedBudget};
        use rtdb_fold_core::erasure::Slot;
        use rtdb_fold_persisted::persisted::ReadKey;
        use rtdb_format::event::StoredOperation;

        let table = adapter_table().table_ref();
        let head = self.writer.head();
        let whole = ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() };
        let budget = UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 }).unwrap();
        let mut admission = budget.admit(0, 0).unwrap();
        let read = rtdb_fold_persisted::persisted::prefetch(&head, &self.writer.buffers, &BTreeSet::from([whole]), head.cut(), &mut admission)
            .await.unwrap();
        let masks = head.snapshot().lineage_erasures();
        let defined = Defined::fresh(self.definition.clone());
        read.range(&table, &[], &[]).unwrap().iter().flat_map(|(key, versions)| {
            let left: Vec<_> = versions.iter().filter_map(|stored| {
                let header = stored.header();
                let slot = masks.slot(&table, stored.iid, stored.system_from, header.version().transaction_version().0, header.ordinal());
                let mut event = stored.clone();
                match slot {
                    Some(Slot::Erased) => return None,
                    Some(Slot::Tombstone) => event.operation = StoredOperation::DELETE,
                    None => {}
                }
                Some(event)
            }).collect();
            rtdb_tx::typed::cells::visible_rows(&defined, key, left.iter()).unwrap()
        }).collect()
    }

    /// Records what the head shows, where a commit moved it.
    async fn look(&mut self) {
        let cut = self.writer.head().cut();
        if self.shown.last().is_none_or(|last| last.position < cut.basis.position()) {
            let rows = self.scan().await;
            self.shown.push(Shown { position: cut.basis.position(), time: cut.system_time.0, rows });
        }
    }

    fn unit(&self, unit: usize) -> Vec<u8> { format!("unit/{unit}/{}", self.erased[unit]).into_bytes() }

    /// An instant on the grid, up to four ticks after the clock.
    fn later(&mut self) -> i64 { (self.clock / TICK + 1 + self.draw.below(4) as i64) * TICK }

    /// The serial tells a version from an equal one put later.
    fn put(&mut self, place: &[u8], id: &[u8], value: &[u8]) -> (rtdb_schema::model::TableName, adapter::PutRow) {
        let adapter::Mutation::Put { table, mut row } = put_value(id, value) else { unreachable!() };
        self.serial += 1;
        row.key.prefix = place.to_vec();
        row.columns.insert(COUNT.into(), adapter::Term::Value(CellValue::Int64(self.serial)));
        (table, row)
    }

    fn random_put(&mut self) -> adapter::Mutation {
        let (place, id, value) = (self.draw.one(&PLACES), self.draw.one(&IDS), self.draw.one(&VALUES));
        let (table, mut row) = self.put(place, id, value);
        for unit in 0..self.erased.len() {
            if self.draw.below(3) == 0 { row.units.insert(self.unit(unit)); }
        }
        if self.draw.below(2) == 0 { row.expires = Some(adapter::Instant::At(self.later())); }
        if self.definition.valid_time() && self.draw.below(3) > 0 {
            let from = (self.clock / TICK - 2 + self.draw.below(5) as i64) * TICK;
            row.valid_from = Some(adapter::Instant::At(from));
            if self.draw.below(2) == 0 {
                row.valid_to = Some(adapter::Instant::At(from + (1 + self.draw.below(4) as i64) * TICK));
            }
        }
        adapter::Mutation::Put { table, row }
    }

    async fn step(&mut self) {
        match self.draw.below(20) {
            0..=9 => {
                let put = self.random_put();
                self.write(vec![put]).await;
            }
            10 | 11 => {
                let (place, id) = (self.draw.one(&PLACES), self.draw.one(&IDS));
                self.write(vec![adapter::Mutation::Delete {
                    table: adapter_table(), key: rtdb_schema::model::PrimaryKey { prefix: place.to_vec(), suffix: id.to_vec() }, units: Default::default(),
                }]).await;
            }
            12 => {
                let unit = self.draw.below(self.erased.len());
                let erase = erase_unit(&self.unit(unit));
                self.write(vec![erase]).await;
                self.erased[unit] += 1;
                self.settle();
            }
            13 | 14 => {
                self.clock += TICK;
                self.cell.at(self.clock);
            }
            15 => {
                while self.writer.sweep_row_expiry_page().await.unwrap() {}
                self.look().await;
                self.settle();
            }
            16 | 17 => { self.writer.flush_writer().flush().await.unwrap(); }
            18 => {
                self.writer.flush_writer().flush().await.unwrap();
                compact_until_done(&self.cell, DATABASE, &mut self.writer).await;
                self.settle();
            }
            _ => self.restore().await,
        }
    }

    fn settle(&mut self) { self.settled = self.writer.head().cut().basis.position(); }

    /// Goes back by at least one commit. A guard that starts at the marker reads its rows at the time that was restored.
    async fn restore(&mut self) {
        if self.kept.len() < 3 { return; }
        let to = self.kept[self.draw.below(self.kept.len() - 1)];
        self.clock += TICK;
        self.cell.at(self.clock);
        self.writer.forks().restore_to(to).await.unwrap();
        let rows = self.scan().await;
        let marker = self.writer.head().meta.last_restore_marker().unwrap();
        self.shown.push(Shown { position: marker.0, time: to.0, rows });
        self.kept.clear();
        self.settle();
    }

    /// The seek its filter leads to, the places it selects, and the predicate.
    fn predicate(&mut self) -> (&'static str, &'static str, Predicate) {
        let compare = |column, op, value| Filter::Compare { column, op, value };
        let value = compare(Column::Field("value".into()), Compare::Eq, CellValue::Binary(self.draw.one(&VALUES).to_vec()));
        let (unit, before) = (self.draw.below(self.erased.len()), self.later());
        let unit = Filter::Contains { column: Column::Units, value: CellValue::Binary(self.unit(unit)) };
        let expires = compare(Column::Expires, self.draw.one(&[Compare::Lt, Compare::Le]), CellValue::Timestamp(before));
        let after = compare(Column::Expires, Compare::Ge, CellValue::Timestamp(before - 2 * TICK));
        let (sought, filter) = match self.draw.below(6) {
            0 => ("none", None),
            1 => ("unit", Some(unit)),
            2 => ("unit", Some(Filter::And(vec![value, unit]))),
            3 => ("expiry", Some(expires)),
            4 => ("expiry", Some(Filter::And(vec![expires, value, after]))),
            _ => ("id", Some(compare(Column::Id, Compare::Eq, CellValue::Id(self.draw.one(&IDS).to_vec())))),
        };
        let (scope, places, families) = match self.draw.below(4) {
            0 => ("every", BTreeSet::new(), BTreeSet::new()),
            1 => ("family", BTreeSet::new(), [b"team".to_vec()].into()),
            2 => ("both", [ADAPTER_PLACE.to_vec()].into(), [b"team".to_vec()].into()),
            _ => ("place", [self.draw.one(&PLACES).to_vec()].into(), BTreeSet::new()),
        };
        (sought, scope, Predicate { table: adapter_table(), partition_in: places, partition_prefixes: families, valid: ValidSelect::All, filter })
    }

    /// Asks one guard or condition, beside a write at a place of its own.
    async fn verdict(&mut self, guards: Vec<Guard>, condition: Option<adapter::Mutation>) -> Verdict {
        let (table, row) = self.put(b"probe", b"probe", b"probe");
        let request = self.request(guards, condition.into_iter().chain([adapter::Mutation::Put { table, row }]).collect());
        let answer = self.writer.writes()
            .adapter_submit_as(self.epoch, PRINCIPAL, Some(COUNTER_ACTOR), request, DecisionScope::unrestricted()).await;
        let verdict = match answer {
            Ok(receipt) => match receipt.adapter {
                Some(Evidence::Applied { .. }) => {
                    self.kept.push(receipt.system_time);
                    Verdict::Holds
                }
                Some(Evidence::Unrecorded(Refusal::AssertFailed { .. } | Refusal::Duplicate { .. })
                    | Evidence::Refused(Refusal::AssertFailed { .. } | Refusal::Duplicate { .. })) => Verdict::Fails,
                _ => Verdict::Unjudged,
            },
            Err(_) => Verdict::Unjudged,
        };
        self.look().await;
        verdict
    }

    /// `conflict` says that the scan refutes the claim, `held` that nothing the claim names has happened.
    fn judge(&mut self, asked: [String; 2], verdict: Verdict, conflict: bool, held: bool, claim: String) {
        for name in asked { self.asked.entry(name).or_default()[verdict as usize] += 1; }
        assert!(!(conflict && verdict == Verdict::Holds), "a scan finds a conflict that the seek missed: {claim}");
        assert!(!(held && verdict == Verdict::Fails), "the seek finds a conflict that no scan shows: {claim}");
    }

    async fn absent(&mut self) {
        let (sought, scope, predicate) = self.predicate();
        let found = self.scan().await.iter().any(|row| row.live_at(self.clock) && predicate.matches(row));
        let claim = format!("absent {predicate:?}");
        let verdict = self.verdict(vec![Guard::Absent { predicate }], None).await;
        self.judge([format!("absent/{sought}"), format!("absent/{scope}")], verdict, found, !found, claim);
    }

    async fn unchanged(&mut self) {
        let (sought, scope, predicate) = self.predicate();
        let recent = if self.draw.below(2) == 0 { self.shown.len().min(4) } else { self.shown.len() };
        let from = self.shown.len() - 1 - self.draw.below(recent);
        let (basis, head) = (&self.shown[from], &self.shown[self.shown.len() - 1]);
        let since = basis.position;
        let conflict = differ(&basis.selected(&predicate, Some(basis.time)), &head.selected(&predicate, Some(self.clock)));
        let touched = self.shown[from..].windows(2)
            .any(|pair| differ(&pair[0].selected(&predicate, None), &pair[1].selected(&predicate, None)));
        let held = !conflict && !touched && since >= self.settled;
        let claim = format!("unchanged since {since} {predicate:?}");
        let verdict = self.verdict(vec![Guard::Unchanged { predicate, since }], None).await;
        self.judge([format!("unchanged/{sought}"), format!("unchanged/{scope}")], verdict, conflict, held, claim);
    }

    async fn unique(&mut self) {
        let (place, value) = (self.draw.one(&PLACES), self.draw.one(&VALUES));
        let wanted = CellValue::Binary(value.to_vec());
        let holders: BTreeSet<Vec<u8>> = self.scan().await.into_iter().filter(|row| {
            row.key.prefix == place && row.live_at(self.clock) && row.valid.from <= self.clock && row.valid.to.is_none_or(|to| self.clock < to)
                && row.columns.get("value") == Some(&wanted)
        }).map(|row| row.key.suffix).collect();
        let condition = adapter::Mutation::RequireUnique(adapter::UniqueCondition {
            table: adapter_table(), index: "by_value".into(), partition_key: place.to_vec(), values: vec![wanted],
        });
        let verdict = self.verdict(Vec::new(), Some(condition)).await;
        let claim = format!("one {value:?} at {place:?}, held by {holders:?}");
        let time = if self.definition.valid_time() { "valid" } else { "plain" };
        self.judge(["unique".into(), format!("unique/{time}")], verdict, holders.len() > 1, holders.len() <= 1, claim);
    }
}

#[tokio::test]
async fn every_seek_a_guard_rests_on_answers_as_a_scan_does_over_random_histories() {
    let mut asked = BTreeMap::<String, [usize; 3]>::new();
    for (seed, valid_time) in (0..3).flat_map(|seed| [(seed, false), (seed, true)]) {
        let mut schedule = Schedule::new(seed, valid_time).await;
        for _ in 0..60 {
            schedule.step().await;
            schedule.absent().await;
            schedule.unchanged().await;
            schedule.unique().await;
        }
        for (name, counts) in schedule.asked {
            for (total, count) in asked.entry(name).or_default().iter_mut().zip(counts) { *total += count; }
        }
    }
    let both_ways = |name: &str| asked.get(name).is_some_and(|[holds, fails, _]| *holds > 0 && *fails > 0);
    for name in ["none", "unit", "expiry", "id", "every", "family", "both", "place"] {
        for guard in ["absent", "unchanged"] {
            assert!(both_ways(&format!("{guard}/{name}")), "{guard}/{name} was not answered both ways: {asked:?}");
        }
    }
    assert!(both_ways("unique/plain") && both_ways("unique/valid"), "{asked:?}");
}
